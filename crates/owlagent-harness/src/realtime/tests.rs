use std::sync::Arc;

use super::{
    DesktopController, DesktopError, DesktopMode, LiveDesktopConfig, OverlayItem, OverlayUpdate,
    OverlayView, Point,
};

#[tokio::test(start_paused = true)]
async fn overlay_replacement_retains_the_watermark_after_clear_and_ttl() {
    let desktop = DesktopController::new(LiveDesktopConfig::new(DesktopMode::Guide));
    let target = desktop.target();
    let mut receiver = desktop.subscribe_overlays(Arc::new(move |candidate| candidate == target));
    let point = OverlayItem::Point {
        at: Point { x: 500, y: 1000 },
    };
    let update = |count| OverlayUpdate {
        items: vec![point.clone(); count],
        virtual_cursor: None,
    };
    assert_eq!(
        desktop.overlay().overlay_set(target, update(17)),
        Err(DesktopError::InvalidOverlay)
    );
    desktop.overlay().overlay_set(target, update(16)).unwrap();
    let old = receiver.changed().await.unwrap();
    let mut view = OverlayView::default();
    view.select(target);
    assert!(view.apply(old.clone()));
    assert_eq!(view.visible().unwrap().items.len(), 16);
    tokio::time::advance(std::time::Duration::from_secs(3)).await;
    assert!(view.visible().is_none());
    assert!(!view.apply(old.clone()));
    desktop.overlay().overlay_set(target, update(1)).unwrap();
    desktop.pause();
    let clear = receiver.changed().await.unwrap();
    assert!(view.apply(clear));
    assert!(view.visible().is_none());
    assert!(!view.apply(old.clone()));
    desktop.select_share(None);
    assert!(receiver.latest().is_none());
    assert!(!view.apply(old));
    let other = DesktopController::new(LiveDesktopConfig::new(DesktopMode::Guide));
    assert_eq!(
        other.overlay().overlay_set(target, update(1)),
        Err(DesktopError::StaleMount)
    );
}

pub(super) fn native_capture_fixture() -> (crate::environment::MountCatalog, super::DesktopShare) {
    let fixture = native::NativeFixture::new();
    (fixture.catalog, fixture.share)
}

mod native {
    use std::{
        collections::BTreeMap,
        sync::{
            Arc, Mutex,
            atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst},
        },
        time::Duration,
    };

    use bytes::Bytes;
    use owlagent_model::{CancellationToken, ModelFuture, realtime::InputReceipt};
    use tokio::{
        sync::{Semaphore, mpsc},
        time::{Instant, advance, timeout},
    };

    use super::super::{
        DesktopController, DesktopError, DesktopMode, DesktopShare, InputBatch, InputStep,
        LiveDesktopConfig, Point,
    };
    use crate::{
        checkpoint::PortableState,
        environment::{
            Action, Environment, EnvironmentBinding, EnvironmentConnector, EnvironmentDescriptor,
            EnvironmentError, EnvironmentExecution, EnvironmentMount, EnvironmentOwner,
            EnvironmentSource, MountCatalog, PathStyle, Result, TargetEvidence,
            desktop::{
                ComputerObservation, DesktopFrame, DisplayGeometry, InputPermit, NativeInput,
                ScreenCapture, ScreenStream,
            },
        },
        run::EgressPolicy,
    };

    pub(super) struct Native {
        pub(super) geometry: Mutex<DisplayGeometry>,
        frames: tokio::sync::Mutex<mpsc::Receiver<DesktopFrame>>,
        pub(super) dispatched: Mutex<Vec<(u32, u32)>>,
        expiry: Mutex<Option<Instant>>,
        evicted: AtomicBool,
        pub(super) hold: AtomicBool,
        pub(super) panic_after_commit: AtomicBool,
        uncertain: AtomicBool,
        cleanup_failed: AtomicBool,
        pub(super) hold_cleanup: AtomicBool,
        pub(super) cleanups: AtomicUsize,
        pub(super) first: Semaphore,
        pub(super) release: Semaphore,
        pub(super) observing: Semaphore,
        pub(super) hold_observe: AtomicBool,
        pub(super) step_attempts: AtomicUsize,
        pub(super) hold_before_step: AtomicUsize,
        pub(super) before_step: Semaphore,
        frame_requests: Semaphore,
    }

    #[derive(Clone)]
    struct Provider(Arc<Native>);

    impl EnvironmentSource for Provider {
        fn descriptor(&self) -> EnvironmentDescriptor {
            EnvironmentDescriptor {
                target: TargetEvidence {
                    namespace: "test".into(),
                    target: "desktop".into(),
                    generation: "execution".into(),
                },
                root: "/native".into(),
                cwd: "/native".into(),
                style: PathStyle::Posix,
                actions: [
                    Action::DesktopObserve,
                    Action::DesktopPointer,
                    Action::DesktopKeyboard,
                ]
                .into(),
                shell_egress: EgressPolicy::Unrestricted,
                hard_deadline: false,
            }
        }
        fn validate_state(&self, _: &EnvironmentBinding, _: Option<&PortableState>) -> Result<()> {
            Ok(())
        }
        fn ensure_ready(
            &self,
            _: Option<PortableState>,
            _: CancellationToken,
        ) -> ModelFuture<'_, Result<Box<dyn EnvironmentConnector>>> {
            Box::pin(async { Ok(Box::new(self.clone()) as _) })
        }
    }

    impl EnvironmentConnector for Provider {
        fn open(
            self: Box<Self>,
            _: CancellationToken,
        ) -> ModelFuture<'static, Result<Box<dyn EnvironmentExecution>>> {
            Box::pin(async { Ok(self as _) })
        }
    }

    impl EnvironmentExecution for Provider {
        fn descriptor(&self) -> EnvironmentDescriptor {
            EnvironmentSource::descriptor(self)
        }
        fn open_screen_stream<'a>(
            &'a self,
            _: &'a str,
            capture: ScreenCapture,
            _: CancellationToken,
        ) -> ModelFuture<'a, Result<Box<dyn ScreenStream>>> {
            Box::pin(async move {
                assert_eq!(
                    (
                        capture.max_fps,
                        capture.max_long_edge,
                        capture.suppress_unchanged
                    ),
                    (1, 1280, true)
                );
                Ok(Box::new(self.clone()) as _)
            })
        }
        fn computer_observe<'a>(
            &'a self,
            _: &'a str,
            _: CancellationToken,
        ) -> ModelFuture<'a, Result<ComputerObservation>> {
            Box::pin(async {
                if self.0.hold_observe.swap(false, SeqCst) {
                    self.0.observing.add_permits(1);
                    self.0.release.acquire().await.unwrap().forget();
                }
                Ok(ComputerObservation {
                    id: "opaque-observation".into(),
                    geometry: self.0.geometry.lock().unwrap().clone(),
                })
            })
        }
        fn computer_step<'a>(
            &'a self,
            observation: &'a ComputerObservation,
            input: &'a NativeInput,
            permit: InputPermit<'a>,
            _: CancellationToken,
        ) -> ModelFuture<'a, Result<()>> {
            Box::pin(async move {
                let step = self.0.step_attempts.fetch_add(1, SeqCst) + 1;
                if step == self.0.hold_before_step.load(SeqCst) {
                    self.0.before_step.add_permits(1);
                    self.0.release.acquire().await.unwrap().forget();
                }
                if self.0.evicted.load(SeqCst)
                    || self
                        .0
                        .expiry
                        .lock()
                        .unwrap()
                        .is_some_and(|expiry| expiry <= Instant::now())
                    || observation.geometry != *self.0.geometry.lock().unwrap()
                {
                    return Err(EnvironmentError::Stale);
                }
                permit.commit(|| {
                    let NativeInput::Click { x, y } = input else {
                        panic!("expected a click")
                    };
                    self.0.dispatched.lock().unwrap().push((*x, *y));
                    Ok(())
                })?;
                assert!(
                    !self.0.panic_after_commit.load(SeqCst),
                    "fixture panic after native dispatch"
                );
                if self.0.hold.swap(false, SeqCst) {
                    self.0.first.add_permits(1);
                    self.0.release.acquire().await.unwrap().forget();
                }
                if self.0.uncertain.load(SeqCst) {
                    Err(EnvironmentError::Io)
                } else {
                    Ok(())
                }
            })
        }
        fn computer_cleanup<'a>(
            &'a self,
            _: &'a ComputerObservation,
        ) -> ModelFuture<'a, Result<()>> {
            Box::pin(async {
                self.0.cleanups.fetch_add(1, SeqCst);
                if self.0.hold_cleanup.load(SeqCst) {
                    std::future::pending::<()>().await;
                }
                if self.0.cleanup_failed.load(SeqCst) {
                    Err(EnvironmentError::Io)
                } else {
                    Ok(())
                }
            })
        }
    }

    impl ScreenStream for Provider {
        fn next(&mut self, _: CancellationToken) -> ModelFuture<'_, Result<Option<DesktopFrame>>> {
            Box::pin(async {
                self.0.frame_requests.add_permits(1);
                Ok(self.0.frames.lock().await.recv().await)
            })
        }
        fn close(&mut self) -> ModelFuture<'_, Result<()>> {
            Box::pin(async { Ok(()) })
        }
    }

    struct Fixture {
        provider: Arc<Native>,
        frames: mpsc::Sender<DesktopFrame>,
        share: DesktopShare,
        permission: Arc<AtomicBool>,
        delivery: Arc<AtomicBool>,
        desktop: DesktopController,
        owner: EnvironmentOwner,
        screen: tokio::task::JoinHandle<std::result::Result<(), DesktopError>>,
    }

    pub(super) struct NativeFixture {
        pub(super) provider: Arc<Native>,
        pub(super) frames: mpsc::Sender<DesktopFrame>,
        pub(super) share: DesktopShare,
        pub(super) catalog: MountCatalog,
    }

    impl NativeFixture {
        pub(super) fn new() -> Self {
            let (frames, rx) = mpsc::channel(2);
            let provider = Arc::new(Native {
                geometry: Mutex::new(DisplayGeometry {
                    display: "main".into(),
                    origin: [-500, 10],
                    extent: [2000, 1000],
                    image_size: [20, 10],
                }),
                frames: tokio::sync::Mutex::new(rx),
                dispatched: Mutex::default(),
                expiry: Mutex::default(),
                evicted: AtomicBool::new(false),
                hold: AtomicBool::new(false),
                panic_after_commit: AtomicBool::new(false),
                uncertain: AtomicBool::new(false),
                cleanup_failed: AtomicBool::new(false),
                hold_cleanup: AtomicBool::new(false),
                cleanups: AtomicUsize::new(0),
                first: Semaphore::new(0),
                release: Semaphore::new(0),
                observing: Semaphore::new(0),
                hold_observe: AtomicBool::new(false),
                step_attempts: AtomicUsize::new(0),
                hold_before_step: AtomicUsize::new(0),
                before_step: Semaphore::new(0),
                frame_requests: Semaphore::new(0),
            });
            let source = Provider(provider.clone());
            let descriptor = EnvironmentSource::descriptor(&source);
            let catalog = MountCatalog::new(
                [EnvironmentMount {
                    alias: "desktop".into(),
                    logical_root: "/desktop".into(),
                    native_root: descriptor.root,
                    cwd: "/desktop".into(),
                    style: descriptor.style,
                    ceiling: descriptor.actions,
                    binding: EnvironmentBinding {
                        target: descriptor.target,
                        configuration_revision: "cfg".into(),
                        authority_revision: "grant".into(),
                        authority: Arc::new(|_| true),
                    },
                    source: Arc::new(source),
                }],
                None,
            )
            .unwrap();
            let share = DesktopShare {
                mount: catalog.mount_id("desktop").unwrap(),
                display: "main".into(),
            };
            Self {
                provider,
                frames,
                share,
                catalog,
            }
        }
    }

    impl Fixture {
        fn new() -> Self {
            let NativeFixture {
                provider,
                frames,
                share,
                catalog,
            } = NativeFixture::new();
            let (owner, _) = catalog.bind();
            owner.stage(&BTreeMap::new()).unwrap();
            owner.activate();
            let permission = Arc::new(AtomicBool::new(true));
            let delivery = Arc::new(AtomicBool::new(true));
            let desktop = DesktopController::new(
                LiveDesktopConfig::new(DesktopMode::Control)
                    .native_share(share.clone(), {
                        let permission = permission.clone();
                        Arc::new(move |_, action| {
                            action == Action::DesktopObserve || permission.load(SeqCst)
                        })
                    })
                    .frame_delivery({
                        let delivery = delivery.clone();
                        Arc::new(move |_, _| delivery.load(SeqCst))
                    }),
            );
            let screen = tokio::spawn({
                let desktop = desktop.clone();
                let environment = owner.view();
                async move {
                    desktop
                        .screen(Some(environment), CancellationToken::new())
                        .await
                }
            });
            Self {
                provider,
                frames,
                share,
                permission,
                delivery,
                desktop,
                owner,
                screen,
            }
        }

        fn env(&self) -> Environment {
            self.owner.view()
        }

        async fn queue(&self, marker: u8) {
            let geometry = self.provider.geometry.lock().unwrap().clone();
            self.frames
                .send(DesktopFrame {
                    jpeg: jpeg(marker),
                    geometry,
                })
                .await
                .unwrap();
        }

        async fn prepare_frame(&self, id: &str) -> InputReceipt {
            let frame = timeout(Duration::from_secs(12), self.desktop.next_frame())
                .await
                .unwrap();
            let stamp = frame.stamp;
            let receipt = InputReceipt::Item(id.into());
            let mut written = false;
            self.desktop
                .commit_frame(Some(&self.env()), frame, &receipt, &mut || {
                    written = true;
                    true
                });
            assert!(written, "the pending frame must actually be written");
            self.desktop.frame_finished(stamp, false);
            receipt
        }

        async fn batch(
            &self,
            steps: Vec<InputStep>,
        ) -> std::result::Result<super::super::ComputerBatch, DesktopError> {
            self.desktop
                .batch(
                    self.env(),
                    self.desktop.response_basis().1,
                    batch(steps),
                    CancellationToken::new(),
                    Arc::new(|| true),
                )
                .await
        }

        async fn finish(self) {
            self.desktop.close();
            self.screen.await.unwrap().unwrap();
            self.owner.freeze();
            assert_eq!(
                self.owner
                    .close(Instant::now() + Duration::from_secs(1))
                    .await,
                []
            );
        }
    }

    pub(super) fn jpeg(marker: u8) -> Bytes {
        // SOI and SOF0 with a 20x10 image; the guard needs dimensions, not decompression.
        Bytes::copy_from_slice(&[0xff, 0xd8, 0xff, 0xc0, 0, 8, 8, 0, 10, 0, 20, marker])
    }

    fn click(x: u16) -> InputStep {
        InputStep::Click {
            at: Point { x, y: 500 },
        }
    }

    fn batch(steps: Vec<InputStep>) -> InputBatch {
        InputBatch {
            observation_id: "live".into(),
            steps,
        }
    }

    #[tokio::test(start_paused = true)]
    async fn native_input_requires_exact_confirmed_frame_and_validates_the_whole_batch() {
        let desktop = Fixture::new();
        let click_once = || vec![click(1000)];
        assert_eq!(
            desktop.batch(click_once()).await,
            Err(DesktopError::FrameRequired)
        );
        desktop.desktop.offer_frame(jpeg(1), 20, 10).unwrap();
        let hint = desktop.prepare_frame("hint").await;
        desktop.desktop.acknowledge(&hint);
        assert_eq!(
            desktop.batch(click_once()).await,
            Err(DesktopError::FrameRequired)
        );
        desktop.queue(2).await;
        let trusted = desktop.prepare_frame("trusted").await;
        desktop.desktop.acknowledge(&hint);
        assert_eq!(
            desktop.batch(click_once()).await,
            Err(DesktopError::FrameRequired)
        );
        desktop.desktop.acknowledge(&trusted);
        desktop.permission.store(false, SeqCst);
        assert_eq!(desktop.batch(click_once()).await, Err(DesktopError::Denied));
        desktop.permission.store(true, SeqCst);
        assert_eq!(
            desktop.batch(vec![click(500), click(1001)]).await,
            Err(DesktopError::InvalidInput)
        );
        assert!(desktop.provider.dispatched.lock().unwrap().is_empty());
        assert_eq!(
            desktop.batch(click_once()).await.unwrap().completed_steps,
            1
        );
        assert_eq!(*desktop.provider.dispatched.lock().unwrap(), [(19, 5)]);

        let old_epoch = desktop.desktop.response_basis().1;
        desktop.desktop.pause();
        desktop.desktop.resume_control();
        desktop.desktop.acknowledge(&trusted);
        assert_eq!(
            desktop
                .desktop
                .batch(
                    desktop.env(),
                    old_epoch,
                    batch(click_once()),
                    CancellationToken::new(),
                    Arc::new(|| true)
                )
                .await,
            Err(DesktopError::StaleMount)
        );
        assert_eq!(
            desktop.batch(click_once()).await,
            Err(DesktopError::FrameRequired)
        );
        desktop.queue(3).await;
        let fresh = desktop.prepare_frame("new-epoch").await;
        desktop.desktop.acknowledge(&fresh);
        let old_share = desktop.desktop.response_basis().1;
        desktop.desktop.select_share(Some(desktop.share.clone()));
        assert_eq!(
            desktop
                .desktop
                .batch(
                    desktop.env(),
                    old_share,
                    batch(click_once()),
                    CancellationToken::new(),
                    Arc::new(|| true)
                )
                .await,
            Err(DesktopError::StaleMount)
        );

        for (index, change_display) in [false, true].into_iter().enumerate() {
            desktop.queue(4 + u8::try_from(index).unwrap()).await;
            let fresh = desktop.prepare_frame(&format!("new-share-{index}")).await;
            desktop.desktop.acknowledge(&fresh);
            let original = desktop.provider.geometry.lock().unwrap().clone();
            {
                let mut geometry = desktop.provider.geometry.lock().unwrap();
                if change_display {
                    geometry.display = "other".into();
                } else {
                    geometry.origin[0] += 1;
                }
            }
            assert_eq!(
                desktop.batch(click_once()).await,
                Err(DesktopError::StaleMount)
            );
            *desktop.provider.geometry.lock().unwrap() = original;
        }
        assert_eq!(desktop.provider.dispatched.lock().unwrap().len(), 1);
        desktop.finish().await;
    }

    #[tokio::test(start_paused = true)]
    async fn fresh_ack_after_delivery_gap_does_not_reinstate_an_old_basis() {
        let desktop = Fixture::new();
        desktop.queue(1).await;
        let receipt = desktop.prepare_frame("initial").await;
        desktop.desktop.acknowledge(&receipt);
        let admitted = desktop.desktop.response_basis().1;
        desktop.queue(2).await;
        let unconfirmed = desktop.prepare_frame("gap").await;
        advance(Duration::from_secs(10)).await;
        desktop.desktop.acknowledge(&unconfirmed);
        desktop.queue(3).await;
        let fresh = desktop.prepare_frame("fresh").await;
        desktop.desktop.acknowledge(&fresh);
        assert_eq!(
            desktop
                .desktop
                .batch(
                    desktop.env(),
                    admitted,
                    batch(vec![click(500)]),
                    CancellationToken::new(),
                    Arc::new(|| true)
                )
                .await,
            Err(DesktopError::StaleMount)
        );
        assert!(desktop.provider.dispatched.lock().unwrap().is_empty());
        assert_eq!(
            desktop
                .batch(vec![click(500)])
                .await
                .unwrap()
                .completed_steps,
            1
        );
        desktop.finish().await;
    }

    #[tokio::test(start_paused = true)]
    async fn queued_capture_survives_the_previous_frames_ack_timeout() {
        let desktop = Fixture::new();
        desktop.queue(1).await;
        let initial = desktop.prepare_frame("initial").await;
        desktop.desktop.acknowledge(&initial);
        let old_response = desktop
            .desktop
            .response_basis()
            .1
            .expect("trusted initial frame");
        desktop.queue(2).await;
        let lost = desktop.prepare_frame("lost-ack").await;
        let sent_at = Instant::now();
        // The third request is for the capture after `lost`. After it yields another
        // frame, entering `next` once more proves the screen task has queued that frame.
        desktop
            .provider
            .frame_requests
            .acquire_many(3)
            .await
            .unwrap()
            .forget();
        desktop.queue(3).await;
        desktop
            .provider
            .frame_requests
            .acquire()
            .await
            .unwrap()
            .forget();
        assert!(sent_at.elapsed() < Duration::from_secs(10));

        advance(Duration::from_secs(10)).await;
        let recovered = desktop.prepare_frame("recovered").await;
        desktop.desktop.acknowledge(&lost);
        assert!(desktop.desktop.response_basis().1.is_none());
        desktop.desktop.acknowledge(&recovered);
        assert_eq!(
            desktop
                .desktop
                .batch(
                    desktop.env(),
                    Some(old_response),
                    batch(vec![click(500)]),
                    CancellationToken::new(),
                    Arc::new(|| true)
                )
                .await,
            Err(DesktopError::StaleMount)
        );
        assert!(desktop.provider.dispatched.lock().unwrap().is_empty());
        assert_eq!(
            desktop
                .batch(vec![click(500)])
                .await
                .unwrap()
                .completed_steps,
            1
        );
        desktop.finish().await;
    }

    #[tokio::test(start_paused = true)]
    async fn batch_revokes_remaining_steps_and_blocks_after_uncertain_cleanup() {
        let desktop = Fixture::new();
        desktop.queue(1).await;
        let receipt = desktop.prepare_frame("before-pause").await;
        desktop.desktop.acknowledge(&receipt);
        desktop.provider.hold.store(true, SeqCst);
        let running = tokio::spawn({
            let control = desktop.desktop.clone();
            let environment = desktop.env();
            async move {
                control
                    .batch(
                        environment,
                        control.response_basis().1,
                        batch(vec![click(500); 4]),
                        CancellationToken::new(),
                        Arc::new(|| true),
                    )
                    .await
            }
        });
        desktop.provider.first.acquire().await.unwrap().forget();
        desktop.desktop.pause();
        desktop.provider.release.add_permits(1);
        let report = running.await.unwrap().unwrap();
        assert_eq!(
            (
                report.completed_steps,
                report.stopped_before_step,
                report.uncertain_step,
                report.input_cleanup_complete
            ),
            (1, Some(1), None, true)
        );
        assert_eq!(desktop.provider.cleanups.load(SeqCst), 1);
        desktop.desktop.resume_control();
        assert_eq!(
            desktop.batch(vec![click(500)]).await,
            Err(DesktopError::FrameRequired)
        );
        desktop.queue(2).await;
        let receipt = desktop.prepare_frame("after-pause").await;
        desktop.desktop.acknowledge(&receipt);
        desktop.provider.uncertain.store(true, SeqCst);
        desktop.provider.cleanup_failed.store(true, SeqCst);
        let report = desktop.batch(vec![click(500); 2]).await.unwrap();
        assert_eq!(
            (
                report.completed_steps,
                report.stopped_before_step,
                report.uncertain_step,
                report.input_cleanup_complete
            ),
            (0, Some(1), Some(0), false)
        );
        desktop.desktop.resume_control();
        assert_eq!(
            desktop.batch(vec![click(500)]).await,
            Err(DesktopError::InputBlocked)
        );
        assert_eq!(desktop.provider.dispatched.lock().unwrap().len(), 2);
        desktop.finish().await;
    }

    #[tokio::test]
    async fn input_report_can_be_reconciled_as_soon_as_it_is_observed() {
        let desktop = Fixture::new();
        desktop.queue(1).await;
        let receipt = desktop.prepare_frame("before-reconcile").await;
        desktop.desktop.acknowledge(&receipt);
        desktop.provider.uncertain.store(true, SeqCst);
        desktop.provider.cleanup_failed.store(true, SeqCst);
        let observer = tokio::task::spawn_blocking({
            let controller = desktop.desktop.clone();
            let mut reports = controller.subscribe_input_reports();
            let runtime = tokio::runtime::Handle::current();
            move || {
                let report = runtime.block_on(reports.changed()).unwrap();
                assert_eq!(report.uncertain_step, Some(0));
                assert!(!report.input_cleanup_complete);
                controller.reconcile_input();
            }
        });
        desktop.batch(vec![click(500)]).await.unwrap();
        tokio::time::timeout(Duration::from_secs(2), observer)
            .await
            .unwrap()
            .unwrap();
        desktop.desktop.resume_control();
        assert_eq!(
            desktop.batch(vec![click(500)]).await,
            Err(DesktopError::FrameRequired)
        );
        desktop.finish().await;
    }

    #[test]
    fn input_debug_redacts_keyboard_payloads() {
        let input = InputBatch {
            observation_id: "raw-observation".into(),
            steps: vec![
                InputStep::Text {
                    text: "raw-text".into(),
                },
                InputStep::Key {
                    key: "raw-key".into(),
                },
            ],
        };
        let debug = format!("{input:?}");
        assert!(!debug.contains("raw-"));
        assert!(debug.contains("Text([REDACTED])") && debug.contains("Key([REDACTED])"));
    }

    #[tokio::test(start_paused = true)]
    async fn coalesces_frames_and_fences_delivery_and_provider_anchor_eviction() {
        let desktop = Fixture::new();
        desktop.queue(1).await;
        let first = desktop.prepare_frame("first").await;
        desktop.queue(2).await;
        desktop.queue(3).await;
        tokio::task::yield_now().await;
        desktop.desktop.acknowledge(&first);
        let frame = desktop.desktop.next_frame().await;
        assert_eq!(frame.jpeg, jpeg(3));
        desktop.delivery.store(false, SeqCst);
        let stamp = frame.stamp;
        let never = InputReceipt::Item("not-delivered".into());
        desktop
            .desktop
            .commit_frame(Some(&desktop.env()), frame, &never, &mut || {
                panic!("frame authorization revoked")
            });
        desktop.desktop.frame_finished(stamp, false);
        desktop.desktop.acknowledge(&never);
        desktop.delivery.store(true, SeqCst);
        desktop.provider.evicted.store(true, SeqCst);
        let report = desktop.batch(vec![click(500)]).await.unwrap();
        assert_eq!(
            (
                report.completed_steps,
                report.stopped_before_step,
                report.reason
            ),
            (0, Some(0), Some("stale_mount"))
        );
        desktop.provider.evicted.store(false, SeqCst);
        desktop.queue(4).await;
        let receipt = desktop.prepare_frame("expires").await;
        desktop.desktop.acknowledge(&receipt);
        *desktop.provider.expiry.lock().unwrap() = Some(Instant::now() + Duration::from_secs(90));
        advance(Duration::from_secs(90)).await;
        let report = desktop.batch(vec![click(500)]).await.unwrap();
        assert_eq!(report.stopped_before_step, Some(0));
        assert!(desktop.provider.dispatched.lock().unwrap().is_empty());
        desktop.finish().await;
    }
}

mod loopback;
