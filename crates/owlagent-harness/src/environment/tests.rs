use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst},
    },
    time::Duration,
};

use owlagent_core::BoxFuture;
use owlagent_core::{BytesValue, OperationId};
use owlagent_model::CancellationToken;
use serde_json::{Value, json};
use tokio::sync::Semaphore;

use super::*;

mod model;
use crate::{checkpoint::PortableState, run::EgressPolicy};

struct Pause {
    reached: Semaphore,
    release: Semaphore,
}

impl Pause {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            reached: Semaphore::new(0),
            release: Semaphore::new(0),
        })
    }
    async fn stop(&self) {
        self.reached.add_permits(1);
        self.release.acquire().await.unwrap().forget();
    }
    async fn reached(&self) {
        self.reached.acquire().await.unwrap().forget();
    }
    fn resume(&self) {
        self.release.add_permits(1);
    }
}

#[derive(Default)]
struct Record {
    starts: AtomicUsize,
    opens: AtomicUsize,
    reads: AtomicUsize,
    writes: AtomicUsize,
    write_operations: Mutex<Vec<OperationId>>,
    shells: AtomicUsize,
    releases: AtomicUsize,
    polls: AtomicUsize,
    open_cancellations: AtomicUsize,
    snapshots: AtomicUsize,
    closes: Mutex<Vec<String>>,
}

#[derive(Clone)]
struct Provider {
    descriptor: EnvironmentDescriptor,
    effect_session: Option<String>,
    record: Arc<Record>,
    opening: Option<Arc<Pause>>,
    await_open_cancel: Option<Arc<Semaphore>>,
    reading: Option<Arc<Pause>>,
    shelling: Option<Arc<Pause>>,
    shell_error: Option<EnvironmentError>,
    release_error: Option<EnvironmentError>,
    closing: Option<Arc<Pause>>,
    shell_process: bool,
    fail_close: bool,
    fail_open: bool,
    state_error: Option<EnvironmentError>,
    write_error: Option<EnvironmentError>,
    portable: Option<PortableState>,
    exporting: Option<Arc<ExportPause>>,
}

struct ExportPause {
    reached: Semaphore,
    released: Mutex<std::sync::mpsc::Receiver<()>>,
}

impl Provider {
    fn new(target: &str, actions: &[Action]) -> Self {
        Self {
            descriptor: EnvironmentDescriptor {
                target: TargetEvidence {
                    namespace: "test".into(),
                    target: target.into(),
                    generation: "target-epoch".into(),
                },
                root: "/native".into(),
                cwd: "/native".into(),
                style: PathStyle::Posix,
                actions: actions.iter().copied().collect(),
                shell_egress: EgressPolicy::Unrestricted,
                hard_deadline: false,
            },
            effect_session: None,
            record: Arc::default(),
            opening: None,
            await_open_cancel: None,
            reading: None,
            shelling: None,
            shell_error: None,
            release_error: None,
            closing: None,
            shell_process: false,
            fail_close: false,
            fail_open: false,
            state_error: None,
            write_error: None,
            portable: None,
            exporting: None,
        }
    }

    fn mount(&self, alias: &str) -> EnvironmentMount {
        mount(Arc::new(self.clone()), alias)
    }
}

fn mount(source: Arc<dyn EnvironmentSource>, alias: &str) -> EnvironmentMount {
    let descriptor = source.descriptor();
    EnvironmentMount {
        alias: alias.into(),
        working_directory: None,
        ceiling: descriptor.actions,
        binding: EnvironmentBinding {
            target: descriptor.target,
            configuration_revision: "cfg".into(),
            authority_revision: "grant".into(),
            authority: Arc::new(|_| true),
        },
        source,
    }
}

impl EnvironmentSource for Provider {
    fn descriptor(&self) -> EnvironmentDescriptor {
        self.descriptor.clone()
    }
    fn validate_state(&self, _: &EnvironmentBinding, state: Option<&PortableState>) -> Result<()> {
        if let Some(error) = &self.state_error {
            return Err(error.clone());
        }
        if state.is_none_or(|state| state.version == 7) {
            Ok(())
        } else {
            Err(EnvironmentError::State)
        }
    }
    fn ensure_ready(
        &self,
        _: Option<PortableState>,
        _: CancellationToken,
    ) -> BoxFuture<'_, Result<Box<dyn EnvironmentConnector>>> {
        Box::pin(async {
            self.record.starts.fetch_add(1, SeqCst);
            Ok(Box::new(self.clone()) as Box<dyn EnvironmentConnector>)
        })
    }
}

impl EnvironmentConnector for Provider {
    fn open(
        self: Box<Self>,
        cancel: CancellationToken,
    ) -> BoxFuture<'static, Result<Box<dyn EnvironmentExecution>>> {
        Box::pin(async move {
            self.record.opens.fetch_add(1, SeqCst);
            if let Some(started) = &self.await_open_cancel {
                started.add_permits(1);
                cancel.cancelled().await;
                self.record.open_cancellations.fetch_add(1, SeqCst);
                return Err(EnvironmentError::Cancelled);
            }
            if let Some(pause) = &self.opening {
                pause.stop().await;
            }
            if self.fail_open {
                Err(EnvironmentError::Unavailable)
            } else {
                Ok(self as Box<dyn EnvironmentExecution>)
            }
        })
    }
}

fn desktop_jpeg() -> bytes::Bytes {
    let mut bytes = Vec::new();
    image::codecs::jpeg::JpegEncoder::new(&mut bytes)
        .encode_image(&image::RgbImage::new(320, 200))
        .unwrap();
    bytes.into()
}

impl EnvironmentExecution for Provider {
    fn descriptor(&self) -> EnvironmentDescriptor {
        self.descriptor.clone()
    }
    fn observe_computer<'a>(
        &'a self,
        target: Option<&'a str>,
        _: u16,
        _: CancellationToken,
    ) -> BoxFuture<'a, Result<desktop::ObservedComputer>> {
        Box::pin(async move {
            let target_id = self.descriptor.target.target.clone();
            assert!(target.is_none_or(|target| target == target_id));
            let image = desktop::ComputerImage {
                jpeg: desktop_jpeg(),
                size: [320, 200],
            };
            Ok(desktop::ObservedComputer {
                anchor: desktop::ComputerAnchor {
                    id: "capture".into(),
                    target_id,
                    image_size: image.size,
                    native: None,
                },
                image,
            })
        })
    }
    fn input_computer<'a>(
        &'a self,
        anchor: Option<&'a desktop::ComputerAnchor>,
        input: &'a desktop::ComputerInput,
        operation: &'a OperationId,
        permit: desktop::InputPermit,
        _: CancellationToken,
    ) -> BoxFuture<'a, Result<desktop::ComputerActionResult>> {
        Box::pin(async move {
            assert!(anchor.is_none());
            assert!(
                matches!(input, desktop::ComputerInput::PressKeys { keys } if keys == &["enter"])
            );
            permit.commit(|| Ok(()))?;
            Ok(desktop::ComputerActionResult {
                receipt: desktop::ComputerReceipt {
                    operation_id: operation.clone(),
                    outcome: owlagent_core::TerminalEffectOutcome::Succeeded,
                },
                effect: desktop::ComputerEffect::Executed,
                input_cleanup_complete: true,
            })
        })
    }
    fn read_computer_clipboard(
        &self,
        _: usize,
        _: CancellationToken,
    ) -> BoxFuture<'_, Result<desktop::ClipboardRead>> {
        Box::pin(async {
            Ok(desktop::ClipboardRead::Text {
                text: self.descriptor.target.target.clone(),
            })
        })
    }
    fn read_accessibility(
        &self,
        request: AccessibilityRequest,
        _: CancellationToken,
    ) -> BoxFuture<'_, Result<Value>> {
        Box::pin(async move {
            assert!(request.arguments().get("alias").is_none());
            assert!(matches!(
                request.action(),
                Action::ComputerA11YDescribe | Action::ComputerA11YRoots
            ));
            Ok(json!({"target": self.descriptor.target.target}))
        })
    }
    fn effect_session(&self) -> Option<&str> {
        self.effect_session.as_deref()
    }
    fn files_for<'a>(
        &'a self,
        request: FileRequest,
        cancel: CancellationToken,
        effect: EffectContext<'a>,
    ) -> BoxFuture<'a, Result<FileResponse>> {
        if matches!(request.operation, FileOperation::Write { .. }) {
            self.record
                .write_operations
                .lock()
                .unwrap()
                .push(effect.operation.clone());
        }
        self.files(request, cancel)
    }
    fn portable_state(&self) -> Result<Option<PortableState>> {
        self.record.snapshots.fetch_add(1, SeqCst);
        if let Some(pause) = &self.exporting {
            pause.reached.add_permits(1);
            pause.released.lock().unwrap().recv().unwrap();
        }
        Ok(self.portable.clone())
    }
    fn files(
        &self,
        request: FileRequest,
        _: CancellationToken,
    ) -> BoxFuture<'_, Result<FileResponse>> {
        Box::pin(async move {
            match request.operation {
                FileOperation::Stream { .. } | FileOperation::Read { .. } => {
                    self.record.reads.fetch_add(1, SeqCst);
                    if let Some(pause) = &self.reading {
                        pause.stop().await;
                    }
                    Ok(FileResponse::Bytes {
                        data: "abc".into(),
                        next_offset: 3,
                        has_more: false,
                    })
                }
                FileOperation::Write { bytes, .. } => {
                    self.record.writes.fetch_add(1, SeqCst);
                    if let Some(error) = &self.write_error {
                        return Err(error.clone());
                    }
                    Ok(FileResponse::Changed {
                        bytes_written: Some(bytes.len() as u64),
                    })
                }
                FileOperation::Stat => Ok(FileResponse::Stat(FileEntry {
                    path: request.path,
                    size: 9,
                    kind: FileKind::File,
                })),
                _ => Err(EnvironmentError::Unsupported),
            }
        })
    }
    fn shell(
        &self,
        request: ShellRequest,
        _: CancellationToken,
    ) -> BoxFuture<'_, Result<ProcessResult>> {
        Box::pin(async move {
            assert_eq!(request.foreground_wait.is_some(), self.shell_process);
            self.record.shells.fetch_add(1, SeqCst);
            if let Some(pause) = &self.shelling {
                pause.stop().await;
            }
            if let Some(error) = &self.shell_error {
                return Err(error.clone());
            }
            Ok(ProcessResult {
                process: self.shell_process.then(|| "provider-handle".into()),
                observation: None,
                accepted: true,
            })
        })
    }
    fn process(
        &self,
        request: ProcessControl,
        _: CancellationToken,
    ) -> BoxFuture<'_, Result<ProcessResult>> {
        Box::pin(async move {
            assert_eq!(request.process, "provider-handle");
            match request.operation {
                ProcessOperation::Release => {
                    self.record.releases.fetch_add(1, SeqCst);
                    if let Some(error) = &self.release_error {
                        return Err(error.clone());
                    }
                }
                ProcessOperation::Inspect | ProcessOperation::Wait { .. } => {
                    self.record.polls.fetch_add(1, SeqCst);
                }
                _ => return Err(EnvironmentError::Unsupported),
            }
            Ok(ProcessResult {
                process: None,
                observation: None,
                accepted: true,
            })
        })
    }
    fn inspect_port(
        &self,
        request: PortRequest,
        _: CancellationToken,
    ) -> BoxFuture<'_, Result<PortObservation>> {
        Box::pin(async move {
            Ok(PortObservation {
                port: request.port,
                listening: true,
                timed_out: false,
            })
        })
    }
    fn wait_port(
        &self,
        request: PortRequest,
        _: CancellationToken,
    ) -> BoxFuture<'_, Result<PortObservation>> {
        Box::pin(async move {
            Ok(PortObservation {
                port: request.port,
                listening: false,
                timed_out: true,
            })
        })
    }
    fn close(&self) -> BoxFuture<'_, Result<()>> {
        Box::pin(async {
            self.record
                .closes
                .lock()
                .unwrap()
                .push(self.descriptor.target.target.clone());
            if let Some(pause) = &self.closing {
                pause.stop().await;
            }
            if self.fail_close {
                Err(EnvironmentError::Io)
            } else {
                Ok(())
            }
        })
    }
}

fn catalog(
    mounts: impl IntoIterator<Item = EnvironmentMount>,
    default: Option<&str>,
) -> (EnvironmentOwner, EnvironmentController) {
    MountCatalog::new(mounts, default).unwrap().bind()
}

fn live(
    mounts: impl IntoIterator<Item = EnvironmentMount>,
    default: Option<&str>,
) -> (EnvironmentOwner, EnvironmentController) {
    let (owner, controller) = catalog(mounts, default);
    owner.stage(&BTreeMap::new()).unwrap();
    owner.activate();
    (owner, controller)
}

async fn close(owner: &EnvironmentOwner) {
    owner.freeze();
    assert_eq!(
        owner
            .close(tokio::time::Instant::now() + Duration::from_secs(5))
            .await,
        []
    );
}

async fn prepare(view: Environment, action: Action, operands: Value) -> Result<ReviewedOperation> {
    let mut call = EnvironmentCall::decode(action, &operands)?.review(view)?;
    call.ready(&CancellationToken::new()).await?;
    call.capture_sessions()?;
    Ok(call)
}

async fn call(view: Environment, action: Action, operands: Value) -> Result<Value> {
    prepare(view, action, operands)
        .await?
        .pin(false)?
        .run(CancellationToken::new())
        .await
}

#[tokio::test(start_paused = true)]
async fn standalone_session_revokes_cloned_views_before_cleanup_finishes() {
    let mut provider = Provider::new("work", &[Action::Stat]);
    let cleanup = Pause::new();
    provider.closing = Some(cleanup.clone());
    let session = MountCatalog::new([], None).unwrap().open_session();
    session.controller().mount(provider.mount("work")).unwrap();
    session.controller().set_default(Some("work")).unwrap();
    let view = session.environment();
    let stat = || call(view.clone(), Action::Stat, json!({"path":"file"}));
    assert!(stat().await.is_ok());

    let (issues, ()) = tokio::join!(
        session.close(tokio::time::Instant::now() + Duration::from_secs(5)),
        async {
            cleanup.reached().await;
            assert_eq!(stat().await, Err(EnvironmentError::Stale));
            cleanup.resume();
        },
    );
    assert_eq!(issues, []);
    assert_eq!(stat().await, Err(EnvironmentError::Stale));
    assert_eq!(*provider.record.closes.lock().unwrap(), ["work"]);
    assert_eq!(provider.record.snapshots.load(SeqCst), 0);
}

#[tokio::test]
async fn standalone_session_surfaces_validation_failure_without_opening_the_mount() {
    let mut provider = Provider::new("work", &[Action::Stat]);
    provider.state_error = Some(EnvironmentError::State);
    let session = MountCatalog::new([provider.mount("work")], None)
        .unwrap()
        .open_session();
    assert_eq!(
        call(session.environment(), Action::Stat, json!({"path":"file"})).await,
        Err(EnvironmentError::State)
    );
    assert_eq!(provider.record.starts.load(SeqCst), 0);
    assert_eq!(
        session
            .close(tokio::time::Instant::now() + Duration::from_secs(5))
            .await,
        []
    );
}

#[tokio::test(start_paused = true)]
async fn standalone_session_close_and_drop_cancel_inflight_preparation() {
    for close_explicitly in [true, false] {
        let mut provider = Provider::new("work", &[Action::Stat]);
        let started = Arc::new(Semaphore::new(0));
        provider.await_open_cancel = Some(started.clone());
        let session = MountCatalog::new([provider.mount("work")], None)
            .unwrap()
            .open_session();
        let view = session.environment();
        let pending = tokio::spawn(call(view.clone(), Action::Stat, json!({"path":"file"})));
        tokio::time::timeout(Duration::from_secs(5), started.acquire())
            .await
            .expect("initial mount must enter preparation")
            .unwrap()
            .forget();

        if close_explicitly {
            assert_eq!(
                session
                    .close(tokio::time::Instant::now() + Duration::from_secs(5))
                    .await,
                []
            );
        } else {
            drop(session);
        }
        assert_eq!(
            call(view, Action::Stat, json!({"path":"file"})).await,
            Err(EnvironmentError::Stale)
        );
        assert!(
            tokio::time::timeout(Duration::from_secs(5), pending)
                .await
                .unwrap()
                .unwrap()
                .is_err()
        );
        assert_eq!(provider.record.open_cancellations.load(SeqCst), 1);
    }
}

#[tokio::test]
async fn native_address_selects_only_the_explicit_alias_or_current_default() {
    let a = Provider::new("a", &[Action::Stat]);
    let b = Provider::new("b", &[Action::Stat]);
    let (owner, control) = live([a.mount("a"), b.mount("b")], None);
    let view = owner.view();
    let path = "/native/shared/item";
    for alias in [None, Some(""), Some("unknown")] {
        assert_eq!(
            call(
                view.clone(),
                Action::Stat,
                json!({"path":path,"alias":alias})
            )
            .await,
            Err(EnvironmentError::Selection)
        );
    }
    let selected = call(view.clone(), Action::Stat, json!({"path":path,"alias":"b"}))
        .await
        .unwrap();
    assert_eq!(selected["alias"], "b");
    assert_eq!(selected["path"], path);
    assert_eq!(a.record.opens.load(SeqCst), 0);
    let a_id = view.outline().mounts[0].id;
    let borrowed = view
        .borrow(
            BTreeSet::from([a_id]),
            Some(a_id),
            BTreeSet::from([Action::Stat]),
        )
        .unwrap();
    assert_eq!(
        call(
            borrowed.clone(),
            Action::Stat,
            json!({"path":path,"alias":"b"})
        )
        .await,
        Err(EnvironmentError::Selection)
    );
    assert_eq!(
        call(borrowed.clone(), Action::Stat, json!({"path":path}))
            .await
            .unwrap()["alias"],
        "a"
    );
    assert_eq!(
        call(borrowed.clone(), Action::Stat, json!({"path":"/outside"})).await,
        Err(EnvironmentError::InvalidPath)
    );
    control.set_default(Some("b")).unwrap();
    let reviewed = prepare(view.clone(), Action::Stat, json!({"path":path}))
        .await
        .unwrap();
    control.set_default(Some("a")).unwrap();
    assert!(matches!(reviewed.pin(false), Err(EnvironmentError::Stale)));
    control.unmount("a").unwrap();
    assert!(view.outline().default_mount.is_none());
    assert_eq!(
        call(view, Action::Stat, json!({"path":path})).await,
        Err(EnvironmentError::Selection)
    );
    assert_eq!(
        call(borrowed, Action::Stat, json!({"path":path})).await,
        Err(EnvironmentError::Selection)
    );
    close(&owner).await;
}

#[tokio::test]
async fn skill_files_are_bound_to_the_captured_mount_even_with_same_named_siblings() {
    let a = tempfile::tempdir().unwrap();
    let b = tempfile::tempdir().unwrap();
    for (root, marker) in [(&a, b"first"), (&b, b"other")] {
        let dir = root.path().join(".agents/skills/example");
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("SKILL.md"), marker).unwrap();
    }
    let (owner, control) = live([local_mount(&a, "a"), local_mount(&b, "b")], Some("a"));
    let view = owner.view();
    let cancel = CancellationToken::new();
    let mut files = view
        .skill_files(
            Selector {
                path: Some(".agents/skills".into()),
                ..Selector::default()
            },
            12,
            &cancel,
        )
        .await
        .unwrap();
    let (address, mount) = files.pop().unwrap();
    assert_eq!(address.alias, "a");
    let file = view.capture_skill_file(address, Some(mount)).unwrap();
    file.stat(&view, &cancel).await.unwrap();
    assert_eq!(
        file.read(&view, &[], 64, &cancel, || true).await.unwrap(),
        &b"first"[..]
    );
    control.replace(local_mount(&b, "a")).unwrap();
    assert_eq!(
        file.read(&view, &[], 64, &cancel, || true).await,
        Err(EnvironmentError::Stale)
    );
    close(&owner).await;
}

#[tokio::test]
async fn outline_revision_tracks_visible_content_not_hidden_catalog_mutations() {
    let provider = Provider::new("target", &[Action::Stat]);
    let (owner, controller) = live([provider.mount("work")], None);
    let parent = owner.view();
    let id = parent.outline().mounts[0].id;
    let borrowed = parent
        .borrow(
            BTreeSet::from([id]),
            Some(id),
            BTreeSet::from([Action::Stat]),
        )
        .unwrap();
    let configured = borrowed.outline();
    assert_eq!(configured.mounts[0].status, "configured");
    call(borrowed.clone(), Action::Stat, json!({"path":"f"}))
        .await
        .unwrap();
    let ready = borrowed.outline();
    assert_eq!(ready.mounts[0].status, "live");
    assert_ne!(ready.revision, configured.revision);
    let parent_revision = parent.outline().revision;
    controller.mount(provider.mount("hidden")).unwrap();
    assert_ne!(parent.outline().revision, parent_revision);
    assert_eq!(borrowed.outline().revision, ready.revision);
    controller.replace(provider.mount("hidden")).unwrap();
    controller.set_default(Some("hidden")).unwrap();
    assert_eq!(borrowed.outline().revision, ready.revision);
    assert_eq!(
        serde_json::to_string(&borrowed.outline()).unwrap(),
        serde_json::to_string(&ready).unwrap()
    );
    close(&owner).await;
}

#[tokio::test]
async fn retirement_cancels_the_flight_not_each_waiter() {
    for replace in [true, false] {
        let mut provider = Provider::new("cancellable", &[Action::Stat]);
        let started = Arc::new(Semaphore::new(0));
        provider.await_open_cancel = Some(started.clone());
        let (owner, controller) = live([provider.mount("work")], None);
        let mut reviewed = EnvironmentCall::decode(Action::Stat, &json!({"path":"x"}))
            .unwrap()
            .review(owner.view())
            .unwrap();
        let waiter = CancellationToken::new();
        let mut use_mount = Box::pin(reviewed.ready(&waiter));
        assert!(futures_util::poll!(&mut use_mount).is_pending());
        started.acquire().await.unwrap().forget();
        waiter.cancel();
        assert_eq!(use_mount.await, Err(EnvironmentError::Cancelled));
        assert_eq!(provider.record.open_cancellations.load(SeqCst), 0);
        if replace {
            let next = Provider::new("next", &[Action::Stat]);
            controller.replace(next.mount("work")).unwrap();
        }
        close(&owner).await;
        assert_eq!(provider.record.open_cancellations.load(SeqCst), 1);
    }
}

#[tokio::test(start_paused = true)]
async fn retirement_waits_for_ordinary_work_but_hands_off_to_retained_work() {
    let provider = Provider::new("target", &[Action::Shell]);
    let (owner, _) = live([provider.mount("work")], None);
    let view = owner.view();
    let prepare_shell = || prepare(view.clone(), Action::Shell, json!({"command":"run"}));
    let ordinary = prepare_shell().await.unwrap().pin(false).unwrap();
    let retained = prepare_shell().await.unwrap().pin(true).unwrap();
    let finalizer = retained.retained_lease().unwrap();
    owner.freeze();
    let mut closing = Box::pin(owner.close(tokio::time::Instant::now() + Duration::from_secs(5)));
    assert!(futures_util::poll!(&mut closing).is_pending());
    drop(ordinary);
    assert_eq!(closing.await, []);
    assert_eq!(*provider.record.closes.lock().unwrap(), [] as [String; 0]);
    drop(retained);
    finalizer.finish().await.unwrap();
    assert_eq!(*provider.record.closes.lock().unwrap(), ["target"]);
}

#[tokio::test(start_paused = true)]
async fn a_retired_mount_releases_run_processes_before_its_retained_execution_closes() {
    let mut provider = Provider::new("prior", &[Action::Shell, Action::Release]);
    provider.shell_process = true;
    let (owner, controller) = live([provider.mount("work")], None);
    let view = owner.view();
    let args = json!({"command":"fixture"});
    call(view.clone(), Action::Shell, args.clone())
        .await
        .unwrap();
    let retained = prepare(view, Action::Shell, args)
        .await
        .unwrap()
        .pin(true)
        .unwrap();
    let finalizer = retained.retained_lease().unwrap();
    controller
        .replace(Provider::new("new", &[Action::Shell]).mount("work"))
        .unwrap();
    close(&owner).await;
    assert_eq!(provider.record.releases.load(SeqCst), 1);
    assert_eq!(*provider.record.closes.lock().unwrap(), [] as [String; 0]);
    drop(retained);
    finalizer.finish().await.unwrap();
    assert_eq!(*provider.record.closes.lock().unwrap(), ["prior"]);
}

#[tokio::test]
async fn readiness_survives_all_cancelled_waiters_and_caches_failure() {
    let mut provider = Provider::new("target", &[Action::Stat]);
    let pause = Pause::new();
    provider.opening = Some(pause.clone());
    let (owner, control) = live([provider.mount("work")], None);
    let view = owner.view();
    let tokens = [CancellationToken::new(), CancellationToken::new()];
    let arguments = json!({"path":"x"});
    let mut calls = tokens
        .iter()
        .map(|token| {
            let mut call = EnvironmentCall::decode(Action::Stat, &arguments)
                .unwrap()
                .review(view.clone())
                .unwrap();
            Box::pin(async move { call.ready(token).await })
        })
        .collect::<Vec<_>>();
    for call in &mut calls {
        assert!(futures_util::poll!(call).is_pending());
    }
    pause.reached().await;
    tokens[0].cancel();
    assert!(matches!(
        calls.remove(0).await,
        Err(EnvironmentError::Cancelled)
    ));
    assert!(futures_util::poll!(&mut calls[0]).is_pending());
    tokens[1].cancel();
    assert!(matches!(
        calls.remove(0).await,
        Err(EnvironmentError::Cancelled)
    ));
    pause.resume();
    assert!(
        call(view.clone(), Action::Stat, arguments.clone())
            .await
            .is_ok()
    );
    assert_eq!(
        (
            provider.record.starts.load(SeqCst),
            provider.record.opens.load(SeqCst)
        ),
        (1, 1)
    );
    let mut failed = Provider::new("broken", &[Action::Stat]);
    failed.fail_open = true;
    control.replace(failed.mount("work")).unwrap();
    for _ in 0..2 {
        assert_eq!(
            call(view.clone(), Action::Stat, arguments.clone()).await,
            Err(EnvironmentError::Unavailable)
        );
    }
    assert_eq!(failed.record.opens.load(SeqCst), 1);
    close(&owner).await;
    assert_eq!(*provider.record.closes.lock().unwrap(), ["target"]);
}

#[tokio::test]
async fn replacing_an_opening_mount_closes_the_late_execution_without_publishing() {
    let mut old = Provider::new("old", &[Action::Read]);
    let pause = Pause::new();
    old.opening = Some(pause.clone());
    let (owner, control) = live([old.mount("work")], None);
    let view = owner.view();
    let task = tokio::spawn(call(view.clone(), Action::Read, json!({"path":"x"})));
    pause.reached().await;
    let new = Provider::new("new", &[Action::Read]);
    control.replace(new.mount("work")).unwrap();
    pause.resume();
    assert_eq!(task.await.unwrap(), Err(EnvironmentError::Stale));
    assert_eq!(old.record.reads.load(SeqCst), 0);
    assert_eq!(new.record.opens.load(SeqCst), 0);
    close(&owner).await;
    assert_eq!(*old.record.closes.lock().unwrap(), ["old"]);
}

#[tokio::test]
async fn copy_checks_both_roles_before_read_and_pins_the_original_destination() {
    let mut source = Provider::new("source", &[Action::CopySource]);
    let read = Pause::new();
    source.reading = Some(read.clone());
    let old = Provider::new("old", &[Action::CopyDestination]);
    let new = Provider::new("new", &[Action::CopyDestination]);
    let (owner, control) = live([source.mount("src"), old.mount("dst")], None);
    let view = owner.view();
    let args = json!({"src":"/native/f", "src_alias":"src", "dst":"/native/f", "dst_alias":"dst"});
    let checked = prepare(view.clone(), Action::CopyDestination, args.clone())
        .await
        .unwrap();
    control.replace(new.mount("dst")).unwrap();
    assert!(matches!(checked.pin(false), Err(EnvironmentError::Stale)));
    assert_eq!(source.record.reads.load(SeqCst), 0);
    control.replace(old.mount("dst")).unwrap();
    let task = tokio::spawn(call(view, Action::CopyDestination, args));
    read.reached().await;
    control.replace(new.mount("dst")).unwrap();
    read.resume();
    assert_eq!(task.await.unwrap().unwrap()["bytes_written"], 3);
    assert_eq!(old.record.writes.load(SeqCst), 1);
    assert_eq!(new.record.writes.load(SeqCst), 0);
    close(&owner).await;
}

#[tokio::test]
async fn copy_reports_source_only_on_revocation_and_partial_destination_on_write_failure() {
    let mut source = Provider::new("source", &[Action::CopySource]);
    let read = Pause::new();
    source.reading = Some(read.clone());
    let mut dest = Provider::new("destination", &[Action::CopyDestination]);
    dest.write_error = Some(EnvironmentError::PartialWrite);
    let allowed = Arc::new(AtomicBool::new(true));
    let mut mount = dest.mount("dst");
    let grant = allowed.clone();
    mount.binding.authority = Arc::new(move |_| grant.load(SeqCst));
    let (owner, _) = live([source.mount("src"), mount], None);
    let view = owner.view();
    let args = json!({"src":"/native/f", "src_alias":"src", "dst":"/native/f", "dst_alias":"dst"});
    let task = tokio::spawn(call(view.clone(), Action::CopyDestination, args.clone()));
    read.reached().await;
    allowed.store(false, SeqCst);
    read.resume();
    assert_eq!(task.await.unwrap(), Err(EnvironmentError::CopyNotWritten));
    assert_eq!(dest.record.writes.load(SeqCst), 0);
    allowed.store(true, SeqCst);
    read.resume();
    assert_eq!(
        call(view, Action::CopyDestination, args).await,
        Err(EnvironmentError::PartialWrite)
    );
    assert_eq!(dest.record.writes.load(SeqCst), 1);
    close(&owner).await;
}

#[tokio::test]
async fn portable_snapshots_stay_inert_until_open_and_terminal_freezes_live_values() {
    let mut provider = Provider::new("stateful", &[Action::Stat]);
    provider.portable = Some(PortableState {
        version: 7,
        payload: BytesValue::Inline("opened".into()),
        refs: Vec::new(),
    });
    let (owner, _) = live([provider.mount("store")], None);
    assert!(owner.snapshot().unwrap().is_empty());
    call(owner.view(), Action::Stat, json!({"path":"one"}))
        .await
        .unwrap();
    let opened = owner.snapshot().unwrap();
    close(&owner).await;
    assert_eq!(owner.snapshot().unwrap(), opened);
    let (restored, controller) = catalog([provider.mount("store")], None);
    let mut bad = opened.clone();
    bad.get_mut("store").unwrap().version = 1;
    assert_eq!(restored.stage(&bad), Err(EnvironmentError::State));
    let (other, _) = catalog([provider.mount("other")], None);
    assert_eq!(
        other.stage(&BTreeMap::from([("other".into(), opened["store"].clone())])),
        Err(EnvironmentError::State)
    );
    let mut override_cwd = provider.mount("store");
    override_cwd.working_directory = Some("/native/elsewhere".into());
    let (changed, _) = catalog([override_cwd], None);
    assert_eq!(changed.stage(&opened), Err(EnvironmentError::State));
    assert!(restored.snapshot().unwrap().is_empty());
    restored.stage(&opened).unwrap();
    restored.activate();
    assert_eq!(restored.snapshot().unwrap(), opened);
    assert_eq!(provider.record.opens.load(SeqCst), 1);
    controller.replace(provider.mount("store")).unwrap();
    assert!(restored.snapshot().unwrap().is_empty());
    close(&restored).await;
}

#[tokio::test]
async fn late_export_cannot_follow_the_alias_to_its_replacement() {
    let (release, released) = std::sync::mpsc::channel();
    let pause = Arc::new(ExportPause {
        reached: Semaphore::new(0),
        released: Mutex::new(released),
    });
    let mut original = Provider::new("old", &[Action::Stat]);
    original.portable = Some(PortableState {
        version: 7,
        payload: BytesValue::Inline("old-value".into()),
        refs: Vec::new(),
    });
    original.exporting = Some(pause.clone());
    let replacement = Provider::new("replacement", &[Action::Stat]);
    let (owner, control) = live([original.mount("work")], None);
    call(owner.view(), Action::Stat, json!({"path":"one"}))
        .await
        .unwrap();
    let source = owner.clone();
    let export = tokio::task::spawn_blocking(move || source.snapshot());
    pause.reached.acquire().await.unwrap().forget();
    control.replace(replacement.mount("work")).unwrap();
    release.send(()).unwrap();
    assert_eq!(export.await.unwrap().unwrap(), BTreeMap::new());
    assert_eq!(replacement.record.snapshots.load(SeqCst), 0);
    close(&owner).await;
}

#[tokio::test]
async fn process_reference_is_invalid_in_another_run_and_after_replacement() {
    let mut provider = Provider::new(
        "same-target",
        &[Action::Shell, Action::Inspect, Action::Release],
    );
    provider.shell_process = true;
    let (owner, control) = live([provider.mount("work")], None);
    let view = owner.view();
    let started = call(view.clone(), Action::Shell, json!({"command":"fixture"}))
        .await
        .unwrap();
    let reference = &started["process_id"];
    let args = json!({"process_id": reference});
    let inspect = EnvironmentCall::decode(Action::Inspect, &args).unwrap();
    assert!(inspect.review(view.clone()).is_ok());
    let (successor, _) = live([provider.mount("work")], None);
    assert!(matches!(
        EnvironmentCall::decode(Action::Inspect, &args)
            .unwrap()
            .review(successor.view()),
        Err(EnvironmentError::Stale)
    ));
    control.replace(provider.mount("work")).unwrap();
    assert!(matches!(
        EnvironmentCall::decode(Action::Inspect, &args)
            .unwrap()
            .review(view),
        Err(EnvironmentError::Stale)
    ));
    close(&owner).await;
    close(&successor).await;
}

#[tokio::test]
async fn port_reads_are_neutral_and_separately_supported() {
    let provider = Provider::new("ports", &[Action::PortInspect, Action::PortWait]);
    let (owner, _) = live([provider.mount("service")], None);
    let view = owner.view();
    assert_eq!(
        call(view.clone(), Action::PortInspect, json!({"port":8080}))
            .await
            .unwrap(),
        json!({"alias":"service","port":8080,"listening":true,"timed_out":false})
    );
    assert_eq!(
        call(
            view.clone(),
            Action::PortWait,
            json!({"port":8080,"wait_ms":50})
        )
        .await
        .unwrap(),
        json!({"alias":"service","port":8080,"listening":false,"timed_out":true})
    );
    assert_eq!(
        call(view, Action::Shell, json!({"command":"echo x"})).await,
        Err(EnvironmentError::Denied)
    );
    close(&owner).await;
}

#[tokio::test]
async fn native_files_never_traverse_links() {
    use std::fs;
    let parent = tempfile::tempdir().unwrap();
    let outside = tempfile::tempdir().unwrap();
    fs::write(outside.path().join("sensitive"), "needle").unwrap();
    let root = parent.path().to_str().unwrap();
    let native = Arc::new(direct_local::LocalEnvironmentSource::new(root, root, None).unwrap());
    let (owner, _) = live([mount(native, "work")], None);
    let link = parent.path().join("link");
    #[cfg(unix)]
    std::os::unix::fs::symlink(outside.path(), &link).unwrap();
    #[cfg(windows)]
    assert!(
        std::process::Command::new(std::env::var_os("COMSPEC").unwrap())
            .args(["/d", "/c", "mklink", "/J"])
            .arg(&link)
            .arg(outside.path())
            .output()
            .unwrap()
            .status
            .success()
    );
    fs::write(parent.path().join("MixedCase"), "actual name").unwrap();
    let case_variant = call(owner.view(), Action::Stat, json!({"path":"mixedcase"})).await;
    if cfg!(windows) {
        assert_eq!(case_variant.unwrap()["size"], 11);
    } else {
        assert!(matches!(
            case_variant,
            Err(EnvironmentError::NotFound | EnvironmentError::InvalidPath)
        ));
    }
    assert_eq!(
        call(owner.view(), Action::Read, json!({"path":"link/sensitive"})).await,
        Err(EnvironmentError::InvalidPath)
    );
    fs::write(parent.path().join("binary"), b"needle\xff").unwrap();
    fs::write(parent.path().join("text"), b"needle").unwrap();
    let listing = call(owner.view(), Action::List, json!({"recursive":true}))
        .await
        .unwrap();
    assert!(listing["entries"].as_array().unwrap().iter().any(|entry| {
        entry["kind"] == "other" && entry["path"].as_str().unwrap().ends_with("link")
    }));
    let search = call(owner.view(), Action::Search, json!({"literal":"needle"}))
        .await
        .unwrap();
    let hits = search["matches"].as_array().unwrap();
    assert_eq!(hits.len(), 1);
    assert!(hits[0]["path"].as_str().unwrap().ends_with("text"));
    #[cfg(unix)]
    fs::remove_file(&link).unwrap();
    #[cfg(windows)]
    fs::remove_dir(link).unwrap();
    close(&owner).await;
}

fn local_mount(dir: &tempfile::TempDir, alias: &str) -> EnvironmentMount {
    let root = dir.path().to_str().unwrap();
    let source = Arc::new(direct_local::LocalEnvironmentSource::new(root, root, None).unwrap());
    mount(source, alias)
}

pub(super) fn assert_search_boundaries(
    directory: &std::path::Path,
    search: impl Fn(usize) -> Result<FileResponse>,
) {
    use std::fs;
    fs::write(directory.join("01-nul"), b"needle\ntrailing NUL\0").unwrap();
    fs::write(directory.join("02-utf8"), b"needle\ninvalid UTF-8 \xff").unwrap();
    fs::write(directory.join("03-text"), "needle one\nneedle two\n").unwrap();
    let first = search(0).unwrap();
    assert!(
        matches!(first, FileResponse::Matches { matches, has_more: true }
        if matches.len() == 1 && matches[0].text == "needle one")
    );
    let second = search(1).unwrap();
    assert!(
        matches!(second, FileResponse::Matches { matches, has_more: false }
        if matches.len() == 1 && matches[0].text == "needle two")
    );
    fs::write(directory.join("01-nul"), vec![0; 1024 * 1024]).unwrap();
    fs::write(directory.join("02-utf8"), b"").unwrap();
    fs::write(directory.join("03-text"), b"").unwrap();
    assert!(
        matches!(search(0).unwrap(), FileResponse::Matches { matches, has_more: false } if matches.is_empty())
    );
    fs::write(directory.join("03-text"), b"a").unwrap();
    assert!(matches!(search(0), Err(EnvironmentError::Limit)));
}

#[tokio::test]
async fn protected_files_apply_to_live_mounts_and_unregister_independently() {
    use direct_local::{LocalEnvironmentSource, ProtectedFilesGuard, protect_local_files};
    use std::fs;

    fn send_sync<T: Send + Sync>() {}
    send_sync::<ProtectedFilesGuard>();
    let dir = tempfile::tempdir().unwrap();
    let other = tempfile::tempdir().unwrap();
    let db = dir.path().join("metadata.db");
    fs::write(&db, "private").unwrap();
    let root = other.path().to_str().unwrap();
    let host = LocalEnvironmentSource::new(root, root, None)
        .unwrap()
        .with_filesystem_scope(FilesystemScope::Host);
    let (owner, _) = live(
        [local_mount(&dir, "work"), mount(Arc::new(host), "host")],
        Some("work"),
    );
    let view = owner.view();
    let read = || call(view.clone(), Action::Read, json!({"path":"metadata.db"}));
    let host_read = || {
        call(
            view.clone(),
            Action::Read,
            json!({"alias":"host", "path":db}),
        )
    };
    read().await.unwrap();
    host_read().await.unwrap();
    // An open followed by a denied read would still release POSIX record locks on close.
    #[cfg(target_os = "linux")]
    let opens = {
        use rustix::fs::inotify::{self, CreateFlags, WatchFlags};
        let fd = inotify::init(CreateFlags::NONBLOCK | CreateFlags::CLOEXEC).unwrap();
        inotify::add_watch(&fd, &db, WatchFlags::OPEN).unwrap();
        fd
    };
    let first = protect_local_files([db.clone()]);
    let second = protect_local_files([db.clone()]);
    assert_eq!(host_read().await, Err(EnvironmentError::Denied));
    for (action, args) in [
        (Action::Read, json!({"path":"metadata.db"})),
        (Action::Stream, json!({"path":"metadata.db"})),
        (
            Action::Search,
            json!({"path":"metadata.db","literal":"private"}),
        ),
        (
            Action::Patch,
            json!({"path":"metadata.db","old":"private","new":"private extra"}),
        ),
        (
            Action::CopyDestination,
            json!({"src":"metadata.db","dst_alias":"host","dst":"copy"}),
        ),
    ] {
        assert_eq!(
            call(view.clone(), action, args).await,
            Err(EnvironmentError::Denied),
            "{action:?}"
        );
    }
    assert!(!other.path().join("copy").exists());
    let stat = call(view.clone(), Action::Stat, json!({"path":"metadata.db"}))
        .await
        .unwrap();
    assert_eq!(stat["size"], 7);
    let list = call(view.clone(), Action::List, json!({})).await.unwrap();
    assert_eq!(list["entries"][0]["size"], 7);
    assert_eq!(
        call(
            view.clone(),
            Action::Read,
            json!({"path":"metadata.db", "offset":8})
        )
        .await,
        Err(EnvironmentError::InvalidOffset)
    );
    drop(first);
    assert_eq!(read().await, Err(EnvironmentError::Denied));
    #[cfg(target_os = "linux")]
    assert_eq!(
        rustix::io::read(&opens, &mut [0_u8; 512][..]),
        Err(rustix::io::Errno::WOULDBLOCK)
    );
    drop(second);
    read().await.unwrap();
    #[cfg(target_os = "linux")]
    assert!(rustix::io::read(&opens, &mut [0_u8; 512][..]).unwrap() > 0);
    host_read().await.unwrap();
    assert_eq!(fs::read_to_string(db).unwrap(), "private");
    close(&owner).await;
}

#[tokio::test]
async fn protected_directory_trees_cover_late_files_and_symlink_targets() {
    use std::fs;

    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().to_str().unwrap();
    let host = direct_local::LocalEnvironmentSource::new(root, root, None)
        .unwrap()
        .with_filesystem_scope(FilesystemScope::Host);
    let (owner, _) = live(
        [local_mount(&dir, "work"), mount(Arc::new(host), "host")],
        Some("work"),
    );
    let guard = direct_local::protect_local_dirs([dir.path().join("data/auth")]);
    let private = dir.path().join("data/auth/accounts/new.json");
    fs::create_dir_all(private.parent().unwrap()).unwrap();
    fs::write(&private, "private").unwrap();
    let public = dir.path().join("data/authors.txt");
    fs::write(&public, "public").unwrap();
    let read = |path: &str| call(owner.view(), Action::Read, json!({"path":path}));

    assert_eq!(
        read("data/auth/accounts/new.json").await,
        Err(EnvironmentError::Denied)
    );
    read("data/authors.txt").await.unwrap();
    #[cfg(unix)]
    let read_alias = || {
        call(
            owner.view(),
            Action::Read,
            json!({"alias":"host","path":"alias.json"}),
        )
    };
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(&private, dir.path().join("alias.json")).unwrap();
        assert_eq!(read_alias().await, Err(EnvironmentError::Denied));
    }
    drop(guard);
    read("data/auth/accounts/new.json").await.unwrap();
    #[cfg(unix)]
    read_alias().await.unwrap();
    close(&owner).await;
}

#[tokio::test]
async fn protected_files_skip_late_sidecars_and_gitignore_before_search_paging() {
    use std::fs;
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("data");
    fs::create_dir(&data).unwrap();
    let wal = data.join("metadata.db-wal");
    let shm = data.join("metadata.db-shm");
    let ignore = dir.path().join(".gitignore");
    let _guard = direct_local::protect_local_files([wal.clone(), shm.clone(), ignore.clone()]);
    fs::write(&wal, "needle private").unwrap();
    fs::write(shm, vec![0; 1024 * 1024 + 1]).unwrap();
    fs::write(ignore, "needle ignore").unwrap();
    fs::write(dir.path().join("public"), "needle public").unwrap();
    let (owner, _) = live([local_mount(&dir, "work")], None);
    for path in ["data/metadata.db-wal", "data/metadata.db-shm", ".gitignore"] {
        assert_eq!(
            call(owner.view(), Action::Read, json!({"path":path})).await,
            Err(EnvironmentError::Denied)
        );
    }
    let search = call(
        owner.view(),
        Action::Search,
        json!({"literal":"needle","limit":1}),
    )
    .await
    .unwrap();
    assert_eq!(search["matches"][0]["text"], "needle public");
    assert_eq!(search["has_more"], false);
    close(&owner).await;
}

#[cfg(unix)]
#[tokio::test]
async fn protected_files_follow_symlinks_and_current_hard_link_identities() {
    use std::{fs, os::unix::fs::symlink};
    let dir = tempfile::tempdir().unwrap();
    let wal = dir.path().join("metadata.db-wal");
    let ignore = dir.path().join(".gitignore");
    let _guard = direct_local::protect_local_files([wal.clone()]);
    fs::write(&wal, "needle private").unwrap();
    symlink(&wal, dir.path().join("link")).unwrap();
    fs::hard_link(&wal, &ignore).unwrap();
    let root = dir.path().to_str().unwrap();
    let host = direct_local::LocalEnvironmentSource::new(root, root, None)
        .unwrap()
        .with_filesystem_scope(FilesystemScope::Host);
    let (owner, _) = live([mount(Arc::new(host), "host")], None);
    for alias in ["link", ".gitignore"] {
        assert_eq!(
            call(owner.view(), Action::Read, json!({"path":alias})).await,
            Err(EnvironmentError::Denied)
        );
    }
    let search = call(owner.view(), Action::Search, json!({"literal":"needle"}))
        .await
        .unwrap();
    assert_eq!(search["matches"], json!([]));
    fs::remove_file(&wal).unwrap();
    fs::write(&wal, "replacement").unwrap();
    fs::hard_link(&wal, dir.path().join("new-alias")).unwrap();
    call(owner.view(), Action::Read, json!({"path":".gitignore"}))
        .await
        .unwrap();
    assert_eq!(
        call(owner.view(), Action::Read, json!({"path":"new-alias"})).await,
        Err(EnvironmentError::Denied)
    );
    close(&owner).await;
}

#[tokio::test]
async fn native_files_write_patch_move_and_copy_without_overwriting_by_default() {
    use std::fs;
    let source = tempfile::tempdir().unwrap();
    let destination = tempfile::tempdir().unwrap();
    fs::create_dir(source.path().join("dir")).unwrap();
    let (owner, _) = live(
        [
            local_mount(&source, "source"),
            local_mount(&destination, "destination"),
        ],
        Some("source"),
    );
    let view = owner.view();
    let write = || {
        call(
            view.clone(),
            Action::Write,
            json!({"path":"original","text":"before"}),
        )
    };
    write().await.unwrap();
    assert_eq!(write().await, Err(EnvironmentError::Conflict));
    call(
        view.clone(),
        Action::Patch,
        json!({"path":"original","old":"before","new":"after"}),
    )
    .await
    .unwrap();
    call(
        view.clone(),
        Action::Move,
        json!({"src":"original","dst":"dir/moved"}),
    )
    .await
    .unwrap();
    assert!(!source.path().join("original").exists());
    assert_eq!(
        call(
            view.clone(),
            Action::Move,
            json!({"src":"dir","dst":"dir/child","recursive":true})
        )
        .await,
        Err(EnvironmentError::InvalidPath)
    );
    call(
        view,
        Action::CopyDestination,
        json!({"src":"dir/moved","dst_alias":"destination","dst":"copy"}),
    )
    .await
    .unwrap();
    assert_eq!(fs::read(source.path().join("dir/moved")).unwrap(), b"after");
    assert_eq!(fs::read(destination.path().join("copy")).unwrap(), b"after");
    close(&owner).await;
}

#[tokio::test]
async fn competing_native_moves_preserve_the_first_destination() {
    use std::fs;
    let dir = tempfile::tempdir().unwrap();
    fs::write(dir.path().join("a"), b"a").unwrap();
    fs::write(dir.path().join("b"), b"b").unwrap();
    let (owner, _) = live([local_mount(&dir, "work")], None);
    let move_to_same_destination =
        |name| call(owner.view(), Action::Move, json!({"src":name,"dst":"out"}));
    let (left, right) = tokio::join!(move_to_same_destination("a"), move_to_same_destination("b"));
    let (winner, loser) = if left.is_ok() {
        assert_eq!(right, Err(EnvironmentError::Conflict));
        ("a", "b")
    } else {
        assert_eq!(left, Err(EnvironmentError::Conflict));
        assert!(right.is_ok());
        ("b", "a")
    };
    assert_eq!(fs::read(dir.path().join("out")).unwrap(), winner.as_bytes());
    assert_eq!(fs::read(dir.path().join(loser)).unwrap(), loser.as_bytes());
    close(&owner).await;
}

#[cfg(unix)]
#[tokio::test]
async fn native_write_rejects_fifo_before_opening_it_for_overwrite() {
    let dir = tempfile::tempdir().unwrap();
    assert!(
        std::process::Command::new("mkfifo")
            .arg(dir.path().join("fifo"))
            .status()
            .unwrap()
            .success()
    );
    let (owner, _) = live([local_mount(&dir, "work")], None);
    assert_eq!(
        tokio::time::timeout(
            Duration::from_secs(5),
            call(
                owner.view(),
                Action::Write,
                json!({"path":"fifo","text":"test","overwrite":true})
            )
        )
        .await
        .unwrap(),
        Err(EnvironmentError::InvalidPath)
    );
    close(&owner).await;
}

#[cfg(unix)]
#[tokio::test]
async fn native_list_rejects_unrepresentable_names() {
    use std::{fs, os::unix::ffi::OsStrExt as _};
    // The default temp filesystem may enforce UTF-8, for example ZFS with utf8only.
    #[cfg(target_os = "linux")]
    let invalid_parent = tempfile::tempdir_in("/dev/shm").unwrap();
    #[cfg(not(target_os = "linux"))]
    let invalid_parent = tempfile::tempdir().unwrap();
    let name = invalid_parent
        .path()
        .join(std::ffi::OsStr::from_bytes(b"not-utf8-\xff"));
    let created = fs::write(name, b"x");
    // Native macOS filesystems can reject invalid UTF-8 before a tool sees it.
    #[cfg(target_os = "macos")]
    if created.is_err() {
        return;
    }
    created.unwrap();
    let root = invalid_parent.path().to_str().unwrap();
    let native = Arc::new(direct_local::LocalEnvironmentSource::new(root, root, None).unwrap());
    let (owner, _) = live([mount(native, "invalid")], None);
    assert_eq!(
        call(owner.view(), Action::List, json!({"path":"."})).await,
        Err(EnvironmentError::Unrepresentable)
    );
    close(&owner).await;
}

#[tokio::test]
async fn direct_local_rejects_restrictive_egress_initially_and_on_dynamic_mount() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().to_str().unwrap();
    let shell = direct_local::NativeShell {
        executable: std::env::current_exe().unwrap(),
        argv: Vec::new(),
    };
    let local =
        Arc::new(direct_local::LocalEnvironmentSource::new(root, root, Some(shell)).unwrap());
    let mount = mount(local, "native");
    let (initial, _) = catalog([mount.clone()], None);
    let restrictive = BTreeSet::new();
    assert_eq!(
        initial.check_egress(Some(&restrictive)),
        Err(EnvironmentError::Denied)
    );
    let (dynamic, controller) = catalog([], None);
    dynamic.check_egress(Some(&restrictive)).unwrap();
    dynamic.activate();
    assert_eq!(controller.mount(mount), Err(EnvironmentError::Denied));
    assert!(dynamic.view().outline().mounts.is_empty());
    close(&dynamic).await;
}

#[cfg(unix)]
#[tokio::test]
async fn host_files_are_explicit_but_skill_traversal_stays_inside_the_root() {
    use std::{fs, os::unix::fs::symlink};

    let parent = tempfile::tempdir().unwrap();
    let root = parent.path().join("root");
    let skills = parent.path().join("outside/example");
    fs::create_dir_all(&skills).unwrap();
    fs::create_dir_all(root.join(".agents")).unwrap();
    symlink(parent.path().join("outside"), root.join(".agents/skills")).unwrap();
    fs::write(skills.join("SKILL.md"), "outside").unwrap();
    symlink(parent.path().join("outside"), root.join("linked-dir")).unwrap();
    symlink(skills.join("SKILL.md"), root.join("linked-file")).unwrap();
    let root = root.to_str().unwrap();
    let provider = direct_local::LocalEnvironmentSource::new(root, root, None)
        .unwrap()
        .with_filesystem_scope(FilesystemScope::Host);
    let (owner, _) = live([mount(Arc::new(provider), "native")], None);
    let view = owner.view();
    for path in [
        "../outside/example/SKILL.md",
        "linked-file",
        skills.join("SKILL.md").to_str().unwrap(),
    ] {
        let read = call(view.clone(), Action::Read, json!({"path":path}))
            .await
            .unwrap();
        assert!(read.to_string().contains("b3V0c2lkZQ"));
    }
    let selector = Selector {
        path: Some("linked-dir/example".into()),
        ..Selector::default()
    };
    let id = view.outline().mounts[0].id;
    let cancel = CancellationToken::new();
    let (entries, _) = view
        .list(selector.clone(), id, 0, 8, ReadScope::Mount, &cancel)
        .await
        .unwrap();
    assert!(entries.iter().any(|entry| entry.path.ends_with("SKILL.md")));
    assert!(
        view.list(selector, id, 0, 8, ReadScope::Confined, &cancel)
            .await
            .is_err()
    );
    for path in ["linked-file", ".", "..", "file/", "file/."] {
        assert!(
            call(
                view.clone(),
                Action::Write,
                json!({"path":path,"text":"replacement","overwrite":true})
            )
            .await
            .is_err(),
            "{path}"
        );
    }
    for path in ["/", root, parent.path().to_str().unwrap()] {
        assert_eq!(
            call(
                view.clone(),
                Action::Remove,
                json!({"path":path,"recursive":true})
            )
            .await,
            Err(EnvironmentError::Denied)
        );
    }
    assert!(
        view.skill_files(
            Selector {
                path: Some(".agents/skills".into()),
                ..Selector::default()
            },
            8,
            &CancellationToken::new()
        )
        .await
        .is_err()
    );
    assert_eq!(fs::read(skills.join("SKILL.md")).unwrap(), b"outside");
    close(&owner).await;
}

#[tokio::test]
async fn host_file_operands_with_a_trailing_separator_require_a_directory() {
    use std::fs;
    let root = tempfile::tempdir().unwrap();
    fs::write(root.path().join("regular.txt"), "needle").unwrap();
    fs::create_dir(root.path().join("folder")).unwrap();
    fs::write(root.path().join("folder/child.txt"), "needle").unwrap();
    let native = root.path().to_str().unwrap();
    let provider = direct_local::LocalEnvironmentSource::new(native, native, None)
        .unwrap()
        .with_filesystem_scope(FilesystemScope::Host);
    let (owner, _) = live([mount(Arc::new(provider), "work")], None);
    let view = owner.view();
    let endings = if cfg!(windows) {
        &["/", "\\"][..]
    } else {
        &["/"][..]
    };
    for ending in endings {
        let file = format!("regular.txt{ending}");
        let directory = format!("folder{ending}");
        for (action, args) in [
            (Action::Stat, json!({"path":file})),
            (Action::Read, json!({"path":file})),
            (Action::Search, json!({"path":file,"literal":"needle"})),
            (Action::Move, json!({"src":file,"dst":"renamed"})),
            (
                Action::Move,
                json!({"src":"regular.txt","dst":format!("missing{ending}")}),
            ),
            (Action::Remove, json!({"path":file})),
        ] {
            assert!(
                call(view.clone(), action, args).await.is_err(),
                "{action:?} {ending:?}"
            );
        }
        assert!(
            call(view.clone(), Action::Stat, json!({"path":directory}))
                .await
                .is_ok()
        );
        let hits = call(
            view.clone(),
            Action::Search,
            json!({"path":directory,"literal":"needle"}),
        )
        .await
        .unwrap();
        assert_eq!(hits["matches"].as_array().unwrap().len(), 1);
        assert_eq!(
            fs::read(root.path().join("regular.txt")).unwrap(),
            b"needle"
        );
    }
    call(
        view,
        Action::Remove,
        json!({"path":"folder/","recursive":true}),
    )
    .await
    .unwrap();
    assert!(!root.path().join("folder").exists());
    close(&owner).await;
}

#[cfg(unix)]
#[tokio::test]
async fn host_file_parent_components_follow_native_directory_lookup() {
    use std::{fs, os::unix::fs::symlink};
    let workspace = tempfile::tempdir().unwrap();
    let root = workspace.path().join("workspace");
    fs::create_dir(&root).unwrap();
    let sibling = workspace.path().join("sibling");
    fs::create_dir_all(sibling.join("child")).unwrap();
    symlink(sibling.join("child"), root.join("linked")).unwrap();
    symlink(&root, sibling.join("root-link")).unwrap();
    fs::write(root.join("regular.txt"), "file").unwrap();
    fs::write(root.join("target.txt"), "local").unwrap();
    fs::write(sibling.join("target.txt"), "native").unwrap();
    let native = root.to_str().unwrap();
    let provider = direct_local::LocalEnvironmentSource::new(native, native, None)
        .unwrap()
        .with_filesystem_scope(FilesystemScope::Host);
    let (owner, _) = live([mount(Arc::new(provider), "work")], None);
    let view = owner.view();
    for (action, args) in [
        (Action::Stat, json!({"path":"regular.txt/../target.txt"})),
        (Action::Remove, json!({"path":"regular.txt/../target.txt"})),
        (
            Action::Write,
            json!({"path":"regular.txt/../target.txt","text":"bad","overwrite":true}),
        ),
        (
            Action::Move,
            json!({"src":"target.txt","dst":"regular.txt/../renamed"}),
        ),
        (
            Action::Remove,
            json!({"path":"linked/../root-link/","recursive":true}),
        ),
    ] {
        assert_eq!(
            call(view.clone(), action, args).await,
            Err(EnvironmentError::InvalidPath)
        );
    }
    let native = call(
        view.clone(),
        Action::Read,
        json!({"path":"linked/../target.txt"}),
    )
    .await
    .unwrap();
    assert_eq!(native["base64"], "bmF0aXZl");
    call(
        view.clone(),
        Action::Write,
        json!({"path":"linked/../target.txt","text":"changed","overwrite":true}),
    )
    .await
    .unwrap();
    assert_eq!(fs::read(sibling.join("target.txt")).unwrap(), b"changed");
    call(
        view.clone(),
        Action::Move,
        json!({"src":"linked/../target.txt","dst":"linked/../moved.txt"}),
    )
    .await
    .unwrap();
    assert_eq!(fs::read(root.join("target.txt")).unwrap(), b"local");
    assert_eq!(fs::read(sibling.join("moved.txt")).unwrap(), b"changed");
    assert_eq!(
        call(
            view,
            Action::Remove,
            json!({"path":"linked/../../workspace","recursive":true})
        )
        .await,
        Err(EnvironmentError::Denied),
    );
    assert!(workspace.path().is_dir());
    close(&owner).await;
}

#[tokio::test]
async fn host_shell_uses_existing_absolute_and_parent_working_directories() {
    use std::{fs, path::PathBuf};
    let parent = tempfile::tempdir().unwrap();
    let root = parent.path().join("workspace");
    fs::create_dir(&root).unwrap();
    fs::write(parent.path().join("marker.txt"), "host cwd marker").unwrap();
    #[cfg(unix)]
    let (shell, command) = (
        direct_local::NativeShell {
            executable: PathBuf::from("/bin/sh"),
            argv: vec!["-c".into()],
        },
        "cat marker.txt",
    );
    #[cfg(windows)]
    let (shell, command) = (
        direct_local::NativeShell {
            executable: PathBuf::from(std::env::var_os("COMSPEC").unwrap()),
            argv: vec!["/d".into(), "/c".into()],
        },
        "type marker.txt",
    );
    let native = root.to_str().unwrap();
    let provider = direct_local::LocalEnvironmentSource::new(native, native, Some(shell)).unwrap();
    for scope in [FilesystemScope::Directory, FilesystemScope::Host] {
        let provider = provider.clone().with_filesystem_scope(scope);
        let (owner, _) = live([mount(Arc::new(provider), "work")], None);
        let view = owner.view();
        for cwd in ["..", parent.path().to_str().unwrap()] {
            let result = call(
                view.clone(),
                Action::Shell,
                json!({"cwd":cwd,"command":command}),
            )
            .await;
            if scope == FilesystemScope::Host {
                let result = result.unwrap();
                assert_eq!(
                    result["observation"]["stdout"]["text"]
                        .as_str()
                        .unwrap()
                        .trim(),
                    "host cwd marker"
                );
            } else {
                assert_eq!(result, Err(EnvironmentError::InvalidPath));
            }
        }
        assert!(
            call(
                view,
                Action::Shell,
                json!({"cwd":"../marker.txt","command":command})
            )
            .await
            .is_err()
        );
        close(&owner).await;
    }
}
