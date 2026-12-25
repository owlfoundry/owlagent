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
    use owlagent_core::{OperationId, TerminalEffectOutcome};
    use owlagent_model::{CancellationToken, ModelFuture, realtime::InputReceipt};
    use serde_json::{Value, json};
    use tokio::{
        sync::{Semaphore, mpsc},
        time::{Instant, advance, timeout},
    };

    use super::super::{
        DesktopController, DesktopError, DesktopMode, DesktopShare, LiveDesktopConfig,
    };
    use crate::{
        checkpoint::PortableState,
        environment::{
            AccessibilityMutationResult, AccessibilityRequest, Action, Environment,
            EnvironmentBinding, EnvironmentCall, EnvironmentConnector, EnvironmentDescriptor,
            EnvironmentError, EnvironmentExecution, EnvironmentMount, EnvironmentOwner,
            EnvironmentSource, MountCatalog, PathStyle, Result, TargetEvidence,
            desktop::{
                ComputerActionResult, ComputerAnchor, ComputerEffect, ComputerImage, ComputerInput,
                ComputerReceipt, CoordinateSpace, DesktopFrame, DisplayGeometry, FrameGeometry,
                InputPermit, ObservedComputer, ScreenCapture, ScreenStream,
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
        pub(super) cleanup_failed: AtomicBool,
        pub(super) hold_cleanup: AtomicBool,
        pub(super) cleanups: AtomicUsize,
        pub(super) first: Semaphore,
        pub(super) release: Semaphore,
        pub(super) observing: Semaphore,
        pub(super) hold_observe: AtomicBool,
        pub(super) step_attempts: AtomicUsize,
        pub(super) hold_before_step: AtomicUsize,
        pub(super) before_step: Semaphore,
        pub(super) accessibility: Mutex<Vec<Value>>,
        pub(super) revoke_inspect_after_input: AtomicBool,
        inspect_current: AtomicBool,
        pub(super) observe_current: AtomicBool,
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
                    Action::ComputerObserve,
                    Action::ComputerClick,
                    Action::ComputerPressKeys,
                    Action::ComputerTypeText,
                    Action::ComputerA11YRoots,
                    Action::ComputerA11YInspect,
                    Action::ComputerAxValueStringSet,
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

    fn node() -> Value {
        json!({"backend":"ax","backend_epoch":"current","node_handle":"private-native-handle"})
    }

    impl EnvironmentExecution for Provider {
        fn descriptor(&self) -> EnvironmentDescriptor {
            EnvironmentSource::descriptor(self)
        }
        fn read_accessibility(
            &self,
            request: AccessibilityRequest,
            _: CancellationToken,
        ) -> ModelFuture<'_, Result<Value>> {
            Box::pin(async move {
                assert_eq!(request.action(), Action::ComputerA11YRoots);
                Ok(json!({"roots":[node()]}))
            })
        }

        fn mutate_accessibility<'a>(
            &'a self,
            request: AccessibilityRequest,
            operation: &'a OperationId,
            permit: InputPermit,
            _: CancellationToken,
        ) -> ModelFuture<'a, Result<AccessibilityMutationResult>> {
            Box::pin(async move {
                assert_eq!(request.action(), Action::ComputerAxValueStringSet);
                assert_eq!(request.arguments()["node"], node());
                permit.commit(|| {
                    self.0
                        .accessibility
                        .lock()
                        .unwrap()
                        .push(request.arguments().clone());
                    Ok(())
                })?;
                if self.0.revoke_inspect_after_input.load(SeqCst) {
                    self.0.inspect_current.store(false, SeqCst);
                }
                // A host adapter can return unsolicited readback. The common tool layer
                // must fence projection even when the adapter does not.
                Ok(AccessibilityMutationResult {
                    receipt: ComputerReceipt {
                        operation_id: operation.clone(),
                        outcome: TerminalEffectOutcome::Succeeded,
                    },
                    effect: ComputerEffect::Executed,
                    dispatch_complete: true,
                    content: json!({"receipt":"original mutation", "observation":{"node":node()}}),
                })
            })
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
        fn observe_computer<'a>(
            &'a self,
            _: Option<&'a str>,
            _: u16,
            _: CancellationToken,
        ) -> ModelFuture<'a, Result<ObservedComputer>> {
            Box::pin(async {
                if self.0.hold_observe.swap(false, SeqCst) {
                    self.0.observing.add_permits(1);
                    self.0.release.acquire().await.unwrap().forget();
                }
                let geometry = self.0.geometry.lock().unwrap().clone();
                Ok(ObservedComputer {
                    anchor: ComputerAnchor {
                        id: "opaque-observation".into(),
                        target_id: geometry.display,
                        native: native_geometry(geometry.evidence),
                        image_size: geometry.image_size,
                    },
                    image: ComputerImage {
                        jpeg: jpeg(0),
                        size: geometry.image_size,
                    },
                })
            })
        }
        fn input_computer<'a>(
            &'a self,
            anchor: Option<&'a ComputerAnchor>,
            input: &'a ComputerInput,
            operation: &'a OperationId,
            permit: InputPermit,
            _: CancellationToken,
        ) -> ModelFuture<'a, Result<ComputerActionResult>> {
            Box::pin(async move {
                let step = self.0.step_attempts.fetch_add(1, SeqCst) + 1;
                if step == self.0.hold_before_step.load(SeqCst) {
                    self.0.before_step.add_permits(1);
                    self.0.release.acquire().await.unwrap().forget();
                }
                if let Some(anchor) = anchor {
                    let geometry = self.0.geometry.lock().unwrap();
                    if self.0.evicted.load(SeqCst)
                        || self
                            .0
                            .expiry
                            .lock()
                            .unwrap()
                            .is_some_and(|expires| expires <= Instant::now())
                        || anchor.native != native_geometry(geometry.evidence)
                        || anchor.target_id != geometry.display
                    {
                        return Err(EnvironmentError::Stale);
                    }
                }
                permit.commit(|| {
                    let point = match input {
                        ComputerInput::Click { point, .. } => (point.x, point.y),
                        ComputerInput::PressKeys { .. } => (u32::MAX, u32::MAX),
                        ComputerInput::TypeText { .. } => (u32::MAX, 0),
                        _ => panic!("unexpected fixture action"),
                    };
                    self.0.dispatched.lock().unwrap().push(point);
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
                self.0.cleanups.fetch_add(1, SeqCst);
                if self.0.hold_cleanup.load(SeqCst) {
                    self.0.release.acquire().await.unwrap().forget();
                }
                if self.0.uncertain.load(SeqCst) {
                    Err(EnvironmentError::UnknownEffect)
                } else {
                    Ok(ComputerActionResult {
                        receipt: ComputerReceipt {
                            operation_id: operation.clone(),
                            outcome: TerminalEffectOutcome::Succeeded,
                        },
                        effect: ComputerEffect::Executed,
                        input_cleanup_complete: !self.0.cleanup_failed.load(SeqCst),
                    })
                }
            })
        }
    }

    fn native_geometry(
        evidence: FrameGeometry,
    ) -> Option<crate::environment::desktop::NativeGeometry> {
        match evidence {
            FrameGeometry::Native { geometry } => Some(geometry),
            #[cfg(feature = "envd")]
            FrameGeometry::Envd { .. } => None,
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

    fn native_mount(alias: &str, provider: Arc<Native>) -> EnvironmentMount {
        let source = Provider(provider.clone());
        let descriptor = EnvironmentSource::descriptor(&source);
        EnvironmentMount {
            alias: alias.into(),
            working_directory: None,
            ceiling: descriptor.actions,
            binding: EnvironmentBinding {
                target: descriptor.target,
                configuration_revision: "cfg".into(),
                authority_revision: "grant".into(),
                authority: Arc::new(move |action| match action.action {
                    Action::ComputerA11YInspect => provider.inspect_current.load(SeqCst),
                    Action::ComputerObserve => provider.observe_current.load(SeqCst),
                    _ => true,
                }),
            },
            source: Arc::new(source),
        }
    }

    impl NativeFixture {
        pub(super) fn new() -> Self {
            let (frames, rx) = mpsc::channel(2);
            let provider = Arc::new(Native {
                geometry: Mutex::new(DisplayGeometry {
                    display: "main".into(),
                    evidence: crate::environment::desktop::FrameGeometry::Native {
                        geometry: crate::environment::desktop::NativeGeometry {
                            origin: [-500, 10],
                            extent: [2000, 1000],
                        },
                    },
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
                accessibility: Mutex::default(),
                revoke_inspect_after_input: AtomicBool::new(false),
                inspect_current: AtomicBool::new(true),
                observe_current: AtomicBool::new(true),
                frame_requests: Semaphore::new(0),
            });
            let catalog =
                MountCatalog::new([native_mount("desktop", provider.clone())], None).unwrap();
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
                            action == Action::ComputerObserve || permission.load(SeqCst)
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
        let image = include_bytes!("../environment/tests/fixtures/desktop.jpg");
        let mut bytes = Vec::with_capacity(image.len() + 5);
        bytes.extend_from_slice(&image[..2]);
        bytes.extend_from_slice(&[0xff, 0xfe, 0, 3, marker]);
        bytes.extend_from_slice(&image[2..]);
        Bytes::from(bytes)
    }

    use crate::realtime::desktop::ControlScope;
    use crate::tools::registration::ToolResult;
    use owlagent_core::{EffectDisposition, SafeFailure};

    async fn click(environment: Environment, x: u32, control: ControlScope) -> ToolResult {
        atomic(
            Action::ComputerClick,
            json!({"observation_id":"live","point":{"x":x,"y":500}}),
            environment,
            Some(&control),
        )
        .await
    }

    async fn atomic(
        action: Action,
        args: serde_json::Value,
        environment: Environment,
        control: Option<&ControlScope>,
    ) -> ToolResult {
        let mut reviewed = match EnvironmentCall::computer(
            crate::environment::ComputerCommand::Atomic(action),
            &args,
            CoordinateSpace::Pixels,
            environment,
            control,
        ) {
            Ok(reviewed) => reviewed,
            Err(error) => return ToolResult::Failed(error),
        };
        let cancel = CancellationToken::new();
        let _turn = if action.is_computer_mutation() {
            match reviewed.computer_input_queue() {
                Some(queue) => Some(queue.lock_owned().await),
                None => None,
            }
        } else {
            None
        };
        reviewed.ready(&cancel).await.unwrap();
        reviewed.capture_sessions().unwrap();
        let invocation = reviewed.invocation(false).unwrap();
        let result = invocation
            .dispatch(
                reviewed,
                false,
                cancel,
                OperationId::new(uuid::Uuid::new_v4().to_string()),
                Some(InputPermit::new(|send| send())),
                || true,
            )
            .await;
        assert!(invocation.cleanup().await);
        result
    }

    fn failed(result: ToolResult) -> SafeFailure {
        let ToolResult::Failed(error) = result else {
            panic!("expected failure")
        };
        error
    }

    #[tokio::test]
    async fn keyboard_only_share_has_no_frame_but_can_dispatch() {
        let NativeFixture {
            provider,
            share,
            catalog,
            ..
        } = NativeFixture::new();
        let (owner, _) = catalog.bind();
        owner.stage(&BTreeMap::new()).unwrap();
        owner.activate();
        let desktop =
            DesktopController::new(LiveDesktopConfig::new(DesktopMode::Control).native_share(
                share,
                Arc::new(|_, action| action != Action::ComputerObserve),
            ));
        let screen = tokio::spawn({
            let desktop = desktop.clone();
            let environment = owner.view();
            async move {
                desktop
                    .screen(Some(environment), CancellationToken::new())
                    .await
            }
        });
        tokio::task::yield_now().await;
        assert!(!screen.is_finished());
        let result = atomic(
            Action::ComputerPressKeys,
            json!({"keys":["enter"],"alias":"desktop"}),
            owner.view(),
            Some(&desktop.scope()),
        )
        .await;
        assert!(matches!(result, ToolResult::Succeeded(Ok(_))));
        assert_eq!(provider.frame_requests.available_permits(), 0);
        assert_eq!(*provider.dispatched.lock().unwrap(), [(u32::MAX, u32::MAX)]);
        assert_eq!(
            failed(click(owner.view(), 500, desktop.scope()).await).effect,
            Some(EffectDisposition::NotDispatched)
        );
        desktop.close();
        screen.await.unwrap().unwrap();
        owner.freeze();
        assert_eq!(
            owner.close(Instant::now() + Duration::from_secs(1)).await,
            []
        );
    }

    #[tokio::test]
    async fn explicit_mount_routes_keys_and_observations_stay_with_their_origin() {
        let first = NativeFixture::new().provider;
        let second = NativeFixture::new().provider;
        let catalog = MountCatalog::new(
            [
                native_mount("first", first.clone()),
                native_mount("second", second.clone()),
            ],
            Some("first"),
        )
        .unwrap();
        let first_mount = catalog.mount_id("first").unwrap();
        let (owner, _) = catalog.bind();
        owner.stage(&BTreeMap::new()).unwrap();
        owner.activate();
        let observation = atomic(
            Action::ComputerObserve,
            json!({"alias":"second"}),
            owner.view(),
            None,
        )
        .await;
        let ToolResult::Succeeded(Ok(reply)) = observation else {
            panic!("observation failed")
        };
        let id = reply
            .iter()
            .find_map(|item| match item {
                owlagent_core::Content::Structured { value, .. } => {
                    value["observation_id"].as_str()
                }
                _ => None,
            })
            .expect("public reference");
        assert_ne!(id, "opaque-observation");
        assert!(matches!(
            atomic(
                Action::ComputerPressKeys,
                json!({"keys":["tab"],"alias":"second"}),
                owner.view(),
                None
            )
            .await,
            ToolResult::Succeeded(Ok(_))
        ));
        assert!(matches!(
            atomic(
                Action::ComputerClick,
                json!({"observation_id":id,"point":{"x":7,"y":4}}),
                owner.view(),
                None
            )
            .await,
            ToolResult::Succeeded(Ok(_))
        ));
        let desktop =
            DesktopController::new(LiveDesktopConfig::new(DesktopMode::Control).native_share(
                DesktopShare {
                    mount: first_mount,
                    display: "main".into(),
                },
                Arc::new(|_, _| true),
            ));
        assert_eq!(
            failed(
                atomic(
                    Action::ComputerClick,
                    json!({"observation_id":id,"point":{"x":7,"y":4}}),
                    owner.view(),
                    Some(&desktop.scope())
                )
                .await
            )
            .effect,
            Some(EffectDisposition::NotDispatched)
        );
        assert!(first.dispatched.lock().unwrap().is_empty());
        assert_eq!(
            *second.dispatched.lock().unwrap(),
            [(u32::MAX, u32::MAX), (7, 4)]
        );
        desktop.close();
        owner.freeze();
        assert_eq!(
            owner.close(Instant::now() + Duration::from_secs(1)).await,
            []
        );
    }

    #[tokio::test(start_paused = true)]
    async fn confirmed_basis_requires_native_ack_and_never_revives_after_epoch_change() {
        let fixture = Fixture::new();
        fixture.queue(1).await;
        let first = fixture.prepare_frame("frame-first").await;
        assert_eq!(
            failed(click(fixture.env(), 500, fixture.desktop.scope()).await).code,
            "desktop_frame_required"
        );
        fixture.desktop.acknowledge(&first);
        let before_pause = fixture.desktop.scope();
        assert!(matches!(
            click(fixture.env(), 1000, before_pause.clone()).await,
            ToolResult::Succeeded(Ok(_))
        ));
        assert_eq!(
            fixture.provider.dispatched.lock().unwrap().as_slice(),
            &[(19, 5)]
        );
        fixture.desktop.pause();
        fixture.desktop.resume_control();
        fixture.queue(2).await;
        let second = fixture.prepare_frame("frame-second").await;
        fixture.desktop.acknowledge(&second);
        assert_eq!(
            failed(click(fixture.env(), 500, before_pause).await).effect,
            Some(EffectDisposition::NotDispatched)
        );
        fixture.desktop.select_share(Some(fixture.share.clone()));
        assert!(
            fixture
                .desktop
                .scope()
                .check(Action::ComputerClick, true)
                .is_err()
        );
        fixture.finish().await;
    }

    #[tokio::test(start_paused = true)]
    async fn pending_delivery_gap_does_not_revive_old_control_scope() {
        let fixture = Fixture::new();
        fixture.queue(1).await;
        let first = fixture.prepare_frame("first").await;
        fixture.desktop.acknowledge(&first);
        let stale = fixture.desktop.scope();
        fixture.queue(2).await;
        let timed_out = fixture.prepare_frame("timed out").await;
        advance(Duration::from_secs(11)).await;
        assert!(
            fixture
                .desktop
                .scope()
                .check(Action::ComputerClick, true)
                .is_err()
        );
        fixture.desktop.acknowledge(&timed_out);
        fixture.queue(3).await;
        let fresh = fixture.prepare_frame("fresh").await;
        fixture.desktop.acknowledge(&fresh);
        assert!(stale.check(Action::ComputerClick, true).is_err());
        drop(stale);
        assert!(
            fixture
                .desktop
                .scope()
                .check(Action::ComputerClick, true)
                .is_ok()
        );
        fixture.finish().await;
    }

    #[tokio::test(start_paused = true)]
    async fn mutations_wait_fifo_and_revocation_fences_queued_actions() {
        let fixture = Fixture::new();
        fixture.queue(4).await;
        let ack = fixture.prepare_frame("fifo").await;
        fixture.desktop.acknowledge(&ack);
        fixture.provider.hold.store(true, SeqCst);
        let scope = fixture.desktop.scope();
        let first = tokio::spawn(click(fixture.env(), 100, scope.clone()));
        fixture.provider.first.acquire().await.unwrap().forget();
        let next = tokio::spawn(click(fixture.env(), 200, scope));
        tokio::task::yield_now().await;
        assert_eq!(fixture.provider.step_attempts.load(SeqCst), 1);
        fixture.desktop.pause();
        fixture.provider.release.add_permits(1);
        assert!(matches!(first.await.unwrap(), ToolResult::Succeeded(Ok(_))));
        assert_eq!(
            failed(next.await.unwrap()).effect,
            Some(EffectDisposition::NotDispatched)
        );
        assert_eq!(
            fixture.provider.dispatched.lock().unwrap().as_slice(),
            &[(2, 5)]
        );
        fixture.finish().await;
    }

    #[tokio::test(start_paused = true)]
    async fn incomplete_native_cleanup_blocks_new_input_until_reconciled() {
        let fixture = Fixture::new();
        fixture.queue(3).await;
        let ack = fixture.prepare_frame("cleanup").await;
        fixture.desktop.acknowledge(&ack);
        fixture.provider.cleanup_failed.store(true, SeqCst);
        let failure = failed(click(fixture.env(), 500, fixture.desktop.scope()).await);
        assert_eq!(failure.effect, Some(EffectDisposition::UnknownEffect));
        let report = fixture.desktop.subscribe_input_reports().latest().unwrap();
        assert_eq!(report.effect, EffectDisposition::UnknownEffect);
        assert!(!report.result.unwrap().input_cleanup_complete);
        fixture.desktop.resume_control();
        assert!(
            fixture
                .desktop
                .scope()
                .check(Action::ComputerClick, false)
                .is_err()
        );
        fixture.desktop.reconcile_input();
        fixture.desktop.resume_control();
        assert!(
            fixture
                .desktop
                .scope()
                .check(Action::ComputerClick, true)
                .is_err()
        );
        fixture.finish().await;
    }
}

mod loopback;
