use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst},
    },
    time::Duration,
};

use owlagent_core::{BytesValue, OperationId};
use owlagent_model::{CancellationToken, ModelFuture};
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
            write_error: None,
            portable: None,
            exporting: None,
        }
    }

    fn mount(&self, alias: &str, logical: &str) -> EnvironmentMount {
        mount(Arc::new(self.clone()), alias, logical, logical)
    }
}

fn mount(
    source: Arc<dyn EnvironmentSource>,
    alias: &str,
    logical: &str,
    cwd: &str,
) -> EnvironmentMount {
    let descriptor = source.descriptor();
    EnvironmentMount {
        alias: alias.into(),
        logical_root: logical.into(),
        native_root: descriptor.root,
        cwd: cwd.into(),
        style: descriptor.style,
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
    ) -> ModelFuture<'_, Result<Box<dyn EnvironmentConnector>>> {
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
    ) -> ModelFuture<'static, Result<Box<dyn EnvironmentExecution>>> {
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

impl EnvironmentExecution for Provider {
    fn descriptor(&self) -> EnvironmentDescriptor {
        self.descriptor.clone()
    }
    fn effect_session(&self) -> Option<&str> {
        self.effect_session.as_deref()
    }
    fn files_for<'a>(
        &'a self,
        request: FileRequest,
        cancel: CancellationToken,
        effect: EffectContext<'a>,
    ) -> ModelFuture<'a, Result<FileResponse>> {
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
    ) -> ModelFuture<'_, Result<FileResponse>> {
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
    ) -> ModelFuture<'_, Result<ProcessResult>> {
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
    ) -> ModelFuture<'_, Result<ProcessResult>> {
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
    ) -> ModelFuture<'_, Result<PortObservation>> {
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
    ) -> ModelFuture<'_, Result<PortObservation>> {
        Box::pin(async move {
            Ok(PortObservation {
                port: request.port,
                listening: false,
                timed_out: true,
            })
        })
    }
    fn close(&self) -> ModelFuture<'_, Result<()>> {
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

#[tokio::test]
async fn outline_revision_tracks_visible_content_not_hidden_catalog_mutations() {
    let provider = Provider::new("target", &[Action::Stat]);
    let (owner, controller) = live([provider.mount("work", "/work")], None);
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
    controller
        .mount(provider.mount("hidden", "/hidden"))
        .unwrap();
    assert_ne!(parent.outline().revision, parent_revision);
    assert_eq!(borrowed.outline().revision, ready.revision);
    controller
        .replace(provider.mount("hidden", "/other"))
        .unwrap();
    controller.set_default(Some("hidden")).unwrap();
    assert_eq!(borrowed.outline().revision, ready.revision);
    assert_eq!(
        serde_json::to_string(&borrowed.outline()).unwrap(),
        serde_json::to_string(&ready).unwrap()
    );
    close(&owner).await;
}

#[tokio::test]
async fn defaults_shadow_and_exact_borrow_are_incarnation_scoped() {
    let provider = Provider::new("target", &[Action::Stat]);
    let (owner, control) = live([], None);
    let view = owner.view();
    let parent = control.mount(provider.mount("parent", "/work")).unwrap();
    assert!(view.outline().default_mount.is_none());
    control.set_default(Some("parent")).unwrap();
    let child = control.mount(provider.mount("child", "/work/app")).unwrap();
    let narrowed = view
        .borrow(
            BTreeSet::from([parent]),
            Some(parent),
            BTreeSet::from([Action::Stat]),
        )
        .unwrap();
    assert_eq!(
        call(narrowed.clone(), Action::Stat, json!({"path":"app2/file"}))
            .await
            .unwrap()["path"],
        "/work/app2/file"
    );
    for path in ["/work/app/hidden", "app/hidden"] {
        assert_eq!(
            call(narrowed.clone(), Action::Stat, json!({"path":path})).await,
            Err(EnvironmentError::Selection)
        );
    }
    assert_eq!(
        call(
            view.clone(),
            Action::Stat,
            json!({"path":"/work/app/file","cwd":"/work","alias":"child"})
        )
        .await,
        Err(EnvironmentError::Selection)
    );
    assert!(control.replace(provider.mount("child", "/work")).is_err());
    control.unmount("child").unwrap();
    assert_eq!(
        call(
            narrowed.clone(),
            Action::Stat,
            json!({"path":"/work/app/hidden"})
        )
        .await,
        Err(EnvironmentError::Selection)
    );
    assert_eq!(
        call(
            view.clone(),
            Action::Stat,
            json!({"path":"/work/app/visible"})
        )
        .await
        .unwrap()["path"],
        "/work/app/visible"
    );
    let replacement = control.replace(provider.mount("parent", "/work")).unwrap();
    assert_ne!(replacement, parent);
    assert_ne!(replacement, child);
    assert!(narrowed.outline().mounts.is_empty());
    assert_eq!(view.outline().default_mount.as_deref(), Some("parent"));
    control.set_default(None).unwrap();
    assert_eq!(
        call(view, Action::Stat, json!({"path":"file"})).await,
        Err(EnvironmentError::Selection)
    );
    close(&owner).await;
}

#[test]
fn initial_defaults_and_equivalent_windows_roots_are_validated_without_io() {
    let mut provider = Provider::new("target", &[Action::Stat]);
    provider.descriptor.style = PathStyle::Windows;
    provider.descriptor.root = r"C:\Native".into();
    provider.descriptor.cwd = "c:/native/".into();
    let (owner, _) = catalog([provider.mount("one", "D:/Work")], None);
    assert_eq!(owner.view().outline().default_mount.as_deref(), Some("one"));
    let (owner, _) = catalog(
        [
            provider.mount("one", "D:/Work"),
            provider.mount("two", "D:/Work2"),
        ],
        None,
    );
    assert!(owner.view().outline().default_mount.is_none());
    assert!(
        MountCatalog::new(
            [
                provider.mount("one", "d:/work/."),
                provider.mount("two", r"D:\Work")
            ],
            None
        )
        .is_err()
    );
    assert!(
        MountCatalog::new(
            [
                provider.mount("one", "//Server/Share/work"),
                provider.mount("two", r"\\server\share\WORK")
            ],
            None
        )
        .is_err()
    );
    assert_eq!(provider.record.starts.load(SeqCst), 0);
}

#[tokio::test]
async fn a_prospective_mount_cannot_shadow_an_existing_configured_cwd() {
    let provider = Provider::new("target", &[Action::Stat]);
    let mut parent_source = provider.clone();
    parent_source.descriptor.cwd = "/native/core/src".into();
    let mut parent = parent_source.mount("work", "/work");
    parent.cwd = "/work/core/src".into();
    let child = provider.mount("core", "/work/core");
    assert!(matches!(
        MountCatalog::new([parent.clone(), child.clone()], None),
        Err(EnvironmentError::InvalidCatalog)
    ));
    let (owner, controller) = live([parent], None);
    let revision = owner.view().outline().revision;
    assert_eq!(
        controller.mount(child),
        Err(EnvironmentError::InvalidCatalog)
    );
    assert_eq!(owner.view().outline().revision, revision);
    let extra = controller
        .mount(provider.mount("elsewhere", "/other"))
        .unwrap();
    assert_ne!(owner.view().outline().revision, revision);
    assert!(
        owner
            .view()
            .outline()
            .mounts
            .iter()
            .any(|mount| mount.id == extra)
    );
    assert_eq!(
        call(owner.view(), Action::Stat, json!({"path":"x"}))
            .await
            .unwrap()["path"],
        "/work/core/src/x"
    );
    close(&owner).await;
}

#[tokio::test]
async fn retirement_cancels_the_flight_not_each_waiter() {
    for replace in [true, false] {
        let mut provider = Provider::new("cancellable", &[Action::Stat]);
        let started = Arc::new(Semaphore::new(0));
        provider.await_open_cancel = Some(started.clone());
        let (owner, controller) = live([provider.mount("work", "/work")], None);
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
            controller.replace(next.mount("work", "/work")).unwrap();
        }
        close(&owner).await;
        assert_eq!(provider.record.open_cancellations.load(SeqCst), 1);
    }
}

#[tokio::test(start_paused = true)]
async fn retirement_waits_for_ordinary_work_but_hands_off_to_retained_work() {
    let provider = Provider::new("target", &[Action::Shell]);
    let (owner, _) = live([provider.mount("work", "/work")], None);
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
    let (owner, controller) = live([provider.mount("work", "/work")], None);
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
        .replace(Provider::new("new", &[Action::Shell]).mount("work", "/work"))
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
    let (owner, control) = live([provider.mount("work", "/work")], None);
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
    control.replace(failed.mount("work", "/work")).unwrap();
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
    let (owner, control) = live([old.mount("work", "/work")], None);
    let view = owner.view();
    let task = tokio::spawn(call(view.clone(), Action::Read, json!({"path":"x"})));
    pause.reached().await;
    let new = Provider::new("new", &[Action::Read]);
    control.replace(new.mount("work", "/work")).unwrap();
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
    let (owner, control) = live(
        [source.mount("src", "/src"), old.mount("dst", "/dst")],
        None,
    );
    let view = owner.view();
    let args = json!({"path":"/src/f", "destination":{"path":"/dst/f"}});
    let checked = prepare(view.clone(), Action::CopyDestination, args.clone())
        .await
        .unwrap();
    control.replace(new.mount("dst", "/dst")).unwrap();
    assert!(matches!(checked.pin(false), Err(EnvironmentError::Stale)));
    assert_eq!(source.record.reads.load(SeqCst), 0);
    control.replace(old.mount("dst", "/dst")).unwrap();
    let task = tokio::spawn(call(view, Action::CopyDestination, args));
    read.reached().await;
    control.replace(new.mount("dst", "/dst")).unwrap();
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
    let mut mount = dest.mount("dst", "/dst");
    let grant = allowed.clone();
    mount.binding.authority = Arc::new(move |_| grant.load(SeqCst));
    let (owner, _) = live([source.mount("src", "/src"), mount], None);
    let view = owner.view();
    let args = json!({"path":"/src/f", "destination":{"path":"/dst/f"}});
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
    let (owner, _) = live([provider.mount("store", "/store")], None);
    assert!(owner.snapshot().unwrap().is_empty());
    call(owner.view(), Action::Stat, json!({"path":"one"}))
        .await
        .unwrap();
    let opened = owner.snapshot().unwrap();
    close(&owner).await;
    assert_eq!(owner.snapshot().unwrap(), opened);
    let (restored, controller) = catalog([provider.mount("store", "/store")], None);
    let mut bad = opened.clone();
    bad.get_mut("store").unwrap().version = 99;
    assert_eq!(restored.stage(&bad), Err(EnvironmentError::State));
    assert!(restored.snapshot().unwrap().is_empty());
    restored.stage(&opened).unwrap();
    restored.activate();
    assert_eq!(restored.snapshot().unwrap(), opened);
    assert_eq!(provider.record.opens.load(SeqCst), 1);
    controller
        .replace(provider.mount("store", "/store"))
        .unwrap();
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
    let (owner, control) = live([original.mount("work", "/work")], None);
    call(owner.view(), Action::Stat, json!({"path":"one"}))
        .await
        .unwrap();
    let source = owner.clone();
    let export = tokio::task::spawn_blocking(move || source.snapshot());
    pause.reached.acquire().await.unwrap().forget();
    control.replace(replacement.mount("work", "/work")).unwrap();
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
    let (owner, control) = live([provider.mount("work", "/work")], None);
    let view = owner.view();
    let started = call(view.clone(), Action::Shell, json!({"command":"fixture"}))
        .await
        .unwrap();
    let reference = &started["process_id"];
    let args = json!({"process_id": reference});
    let inspect = EnvironmentCall::decode(Action::Inspect, &args).unwrap();
    assert!(inspect.review(view.clone()).is_ok());
    let (successor, _) = live([provider.mount("work", "/work")], None);
    assert!(matches!(
        EnvironmentCall::decode(Action::Inspect, &args)
            .unwrap()
            .review(successor.view()),
        Err(EnvironmentError::Stale)
    ));
    control.replace(provider.mount("work", "/work")).unwrap();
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
    let (owner, _) = live([provider.mount("service", "/service")], None);
    let view = owner.view();
    assert_eq!(
        call(view.clone(), Action::PortInspect, json!({"port":8080}))
            .await
            .unwrap(),
        json!({"port":8080,"listening":true,"timed_out":false})
    );
    assert_eq!(
        call(
            view.clone(),
            Action::PortWait,
            json!({"port":8080,"wait_ms":50})
        )
        .await
        .unwrap(),
        json!({"port":8080,"listening":false,"timed_out":true})
    );
    assert_eq!(
        call(view, Action::Shell, json!({"command":"echo x"})).await,
        Err(EnvironmentError::Denied)
    );
    close(&owner).await;
}

fn logical_native(path: &str) -> String {
    if cfg!(windows) {
        format!("Z:/{path}")
    } else {
        format!("/{path}")
    }
}

#[tokio::test]
async fn native_files_prune_shadowed_routes() {
    use std::fs;
    let parent = tempfile::tempdir().unwrap();
    let child = tempfile::tempdir().unwrap();
    fs::create_dir(parent.path().join("private")).unwrap();
    fs::create_dir(parent.path().join("open")).unwrap();
    fs::write(parent.path().join("open/a"), "a needle on one long line\n").unwrap();
    fs::write(parent.path().join("private/deceptive"), "needle").unwrap();
    fs::write(child.path().join("secret"), "needle").unwrap();
    let root = parent.path().to_str().unwrap();
    let child_root = child.path().to_str().unwrap();
    let local = |root| Arc::new(direct_local::DirectLocal::new(root, root, None).unwrap());
    let logical = logical_native("work");
    let child_logical = format!("{logical}/private");
    let (owner, _) = live(
        [
            mount(local(root), "main", &logical, &logical),
            mount(local(child_root), "child", &child_logical, &child_logical),
        ],
        Some("main"),
    );
    let view = owner.view();
    let parent_id = view
        .outline()
        .mounts
        .iter()
        .find(|m| m.alias == "main")
        .unwrap()
        .id;
    let narrowed = view
        .borrow(
            BTreeSet::from([parent_id]),
            Some(parent_id),
            Action::ALL.iter().copied().collect(),
        )
        .unwrap();
    assert_eq!(
        call(
            view.clone(),
            Action::Stat,
            json!({"path":format!("{child_logical}/secret")})
        )
        .await
        .unwrap()["size"],
        6
    );
    assert_eq!(
        call(
            narrowed.clone(),
            Action::Stat,
            json!({"path":"private/deceptive"})
        )
        .await,
        Err(EnvironmentError::Selection)
    );
    assert_eq!(
        call(
            narrowed.clone(),
            Action::Stat,
            json!({"path":format!("{child_logical}/secret")})
        )
        .await,
        Err(EnvironmentError::Selection)
    );
    let listing = call(narrowed.clone(), Action::List, json!({"recursive":true}))
        .await
        .unwrap();
    assert_eq!(listing["entries"].as_array().unwrap().len(), 2);
    let hits = call(
        narrowed.clone(),
        Action::Search,
        json!({"literal":"needle","line_bytes":5,"limit":1}),
    )
    .await
    .unwrap();
    assert_eq!(hits["has_more"], false);
    assert_eq!(hits["matches"][0]["truncated"], true);
    assert_eq!(
        call(
            narrowed.clone(),
            Action::Search,
            json!({"literal":"needle","regex":true})
        )
        .await,
        Err(EnvironmentError::Unsupported)
    );
    assert_eq!(
        call(
            narrowed.clone(),
            Action::Remove,
            json!({"path": ".", "recursive":true})
        )
        .await,
        Err(EnvironmentError::Denied)
    );
    call(narrowed.clone(), Action::Remove, json!({"path":"open/a"}))
        .await
        .unwrap();
    assert!(!parent.path().join("open/a").exists());
    assert!(parent.path().join("private/deceptive").exists());
    close(&owner).await;
}

#[tokio::test]
async fn native_files_never_traverse_links() {
    use std::fs;
    let parent = tempfile::tempdir().unwrap();
    let outside = tempfile::tempdir().unwrap();
    fs::write(outside.path().join("sensitive"), "needle").unwrap();
    let root = parent.path().to_str().unwrap();
    let native = Arc::new(direct_local::DirectLocal::new(root, root, None).unwrap());
    let logical = logical_native("work");
    let (owner, _) = live([mount(native, "work", &logical, &logical)], None);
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
    let source = Arc::new(direct_local::DirectLocal::new(root, root, None).unwrap());
    let logical = logical_native(alias);
    mount(source, alias, &logical, &logical)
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
        json!({"path":"original","destination":{"path":"dir/moved"}}),
    )
    .await
    .unwrap();
    assert!(!source.path().join("original").exists());
    assert_eq!(
        call(
            view.clone(),
            Action::Move,
            json!({"path":"dir","destination":{"path":"dir/child"},"recursive":true})
        )
        .await,
        Err(EnvironmentError::InvalidPath)
    );
    call(
        view,
        Action::CopyDestination,
        json!({"path":"dir/moved","destination":{"alias":"destination","path":"copy"}}),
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
    let move_to_same_destination = |name| {
        call(
            owner.view(),
            Action::Move,
            json!({"path":name,"destination":{"path":"out"}}),
        )
    };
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
    let native = Arc::new(direct_local::DirectLocal::new(root, root, None).unwrap());
    let (owner, _) = live([mount(native, "invalid", "/invalid", "/invalid")], None);
    assert_eq!(
        call(owner.view(), Action::List, json!({"path":"/invalid"})).await,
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
    let local = Arc::new(direct_local::DirectLocal::new(root, root, Some(shell)).unwrap());
    let logical = logical_native("work");
    let mount = mount(local, "native", &logical, &logical);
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
