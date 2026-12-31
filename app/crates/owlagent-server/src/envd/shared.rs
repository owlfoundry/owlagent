//! Aliases in one catalog share an initialized execution; they keep their own
//! SDK routing, working directory and action ceiling.
use super::{Arc, AsyncMutex, BoxFuture, CancellationToken};
use owlagent::{
    core::OperationId,
    harness::{
        checkpoint::PortableState,
        environment::{
            self as env, AccessibilityMutationResult, AccessibilityRequest, EffectContext,
            EnvironmentBinding, EnvironmentConnector, EnvironmentDescriptor, EnvironmentError,
            EnvironmentExecution, EnvironmentSource, FileRequest, FileResponse, PortObservation,
            PortRequest, ProcessControl, ProcessResult, ShellRequest,
            desktop::{
                ClipboardRead, ComputerActionResult, ComputerAnchor, ComputerDescription,
                ComputerImage, ComputerInput, InputPermit, ObservedComputer, Region, ScreenCapture,
                ScreenStream,
            },
        },
    },
};
use std::sync::{
    Weak,
    atomic::{AtomicUsize, Ordering},
};

pub(super) struct Source {
    inner: Arc<dyn EnvironmentSource>,
    active: Arc<AsyncMutex<Weak<Execution>>>,
}

impl Source {
    pub(super) fn new(inner: Arc<dyn EnvironmentSource>) -> Self {
        Self {
            inner,
            active: Arc::default(),
        }
    }
}

impl EnvironmentSource for Source {
    fn descriptor(&self) -> EnvironmentDescriptor {
        self.inner.descriptor()
    }
    fn native_paths_pending(&self) -> bool {
        self.inner.native_paths_pending()
    }
    fn validate_state(
        &self,
        binding: &EnvironmentBinding,
        state: Option<&PortableState>,
    ) -> env::Result<()> {
        self.inner.validate_state(binding, state)
    }
    fn ensure_ready(
        &self,
        restored: Option<PortableState>,
        _: CancellationToken,
    ) -> BoxFuture<'_, env::Result<Box<dyn EnvironmentConnector>>> {
        Box::pin(async move {
            Ok(Box::new(Connector {
                source: self.inner.clone(),
                active: self.active.clone(),
                restored,
            }) as Box<dyn EnvironmentConnector>)
        })
    }
}

struct Connector {
    source: Arc<dyn EnvironmentSource>,
    active: Arc<AsyncMutex<Weak<Execution>>>,
    restored: Option<PortableState>,
}

impl EnvironmentConnector for Connector {
    fn open(
        self: Box<Self>,
        stop: CancellationToken,
    ) -> BoxFuture<'static, env::Result<Box<dyn EnvironmentExecution>>> {
        Box::pin(async move {
            let mut slot = tokio::select! {
                biased;
                () = stop.cancelled() => return Err(EnvironmentError::Cancelled),
                slot = self.active.lock() => slot,
            };
            let linked = slot
                .upgrade()
                .filter(|existing| existing.users.load(Ordering::Acquire) > 0);
            let active = if let Some(active) = linked {
                if self.restored.is_some() && active.inner.portable_state()? != self.restored {
                    return Err(EnvironmentError::State);
                }
                active.users.fetch_add(1, Ordering::AcqRel);
                active
            } else {
                let inner = self
                    .source
                    .ensure_ready(self.restored, stop.clone())
                    .await?
                    .open(stop)
                    .await?;
                let active = Arc::new(Execution {
                    inner,
                    users: AtomicUsize::new(1),
                });
                *slot = Arc::downgrade(&active);
                active
            };
            Ok(Box::new(Mount {
                active,
                slot: self.active.clone(),
                closed: std::sync::atomic::AtomicBool::new(false),
            }) as Box<dyn EnvironmentExecution>)
        })
    }
}

struct Execution {
    inner: Box<dyn EnvironmentExecution>,
    users: AtomicUsize,
}
struct Mount {
    active: Arc<Execution>,
    slot: Arc<AsyncMutex<Weak<Execution>>>,
    closed: std::sync::atomic::AtomicBool,
}

macro_rules! delegate {
    ($(fn $name:ident $(<$lt:lifetime>)? (&$($this:lifetime)? self, $($arg:ident: $ty:ty),* $(,)?) -> $ret:ty;)*) => {$ (
        fn $name $(<$lt>)? (&$($this)? self, $($arg: $ty),*) -> $ret {
            self.active.inner.$name($($arg),*)
        }
    )*};
}

impl EnvironmentExecution for Mount {
    fn descriptor(&self) -> EnvironmentDescriptor {
        self.active.inner.descriptor()
    }
    fn effect_session(&self) -> Option<&str> {
        self.active.inner.effect_session()
    }
    fn portable_state(&self) -> env::Result<Option<PortableState>> {
        self.active.inner.portable_state()
    }

    delegate! {
        fn files(&self, request: FileRequest, stop: CancellationToken) -> BoxFuture<'_, env::Result<FileResponse>>;
        fn files_for<'a>(&'a self, request: FileRequest, stop: CancellationToken, effect: EffectContext<'a>) -> BoxFuture<'a, env::Result<FileResponse>>;
        fn shell(&self, request: ShellRequest, stop: CancellationToken) -> BoxFuture<'_, env::Result<ProcessResult>>;
        fn shell_for<'a>(&'a self, request: ShellRequest, stop: CancellationToken, effect: EffectContext<'a>) -> BoxFuture<'a, env::Result<ProcessResult>>;
        fn process(&self, request: ProcessControl, stop: CancellationToken) -> BoxFuture<'_, env::Result<ProcessResult>>;
        fn process_for<'a>(&'a self, request: ProcessControl, stop: CancellationToken, effect: EffectContext<'a>) -> BoxFuture<'a, env::Result<ProcessResult>>;
        fn inspect_port(&self, request: PortRequest, stop: CancellationToken) -> BoxFuture<'_, env::Result<PortObservation>>;
        fn wait_port(&self, request: PortRequest, stop: CancellationToken) -> BoxFuture<'_, env::Result<PortObservation>>;
        fn read_accessibility(&self, req: AccessibilityRequest, stop: CancellationToken) -> BoxFuture<'_, env::Result<serde_json::Value>>;
        fn mutate_accessibility<'a>(&'a self, req: AccessibilityRequest, operation: &'a OperationId, permit: InputPermit, stop: CancellationToken) -> BoxFuture<'a, env::Result<AccessibilityMutationResult>>;
        fn describe_computer(&self, stop: CancellationToken) -> BoxFuture<'_, env::Result<ComputerDescription>>;
        fn observe_computer<'a>(&'a self, target: Option<&'a str>, dimension: u16, stop: CancellationToken) -> BoxFuture<'a, env::Result<ObservedComputer>>;
        fn zoom_computer<'a>(&'a self, anchor: &'a ComputerAnchor, region: Region, dimension: u16, stop: CancellationToken) -> BoxFuture<'a, env::Result<ComputerImage>>;
        fn input_computer<'a>(&'a self, anchor: Option<&'a ComputerAnchor>, input: &'a ComputerInput, operation: &'a OperationId, permit: InputPermit, stop: CancellationToken) -> BoxFuture<'a, env::Result<ComputerActionResult>>;
        fn read_computer_clipboard(&self, max: usize, stop: CancellationToken) -> BoxFuture<'_, env::Result<ClipboardRead>>;
        fn write_computer_clipboard<'a>(&'a self, text: &'a str, operation: &'a OperationId, permit: InputPermit, stop: CancellationToken) -> BoxFuture<'a, env::Result<ComputerActionResult>>;
        fn open_screen_stream<'a>(&'a self, display: &'a str, capture: ScreenCapture, stop: CancellationToken) -> BoxFuture<'a, env::Result<Box<dyn ScreenStream>>>;
    }

    fn close(&self) -> BoxFuture<'_, env::Result<()>> {
        Box::pin(async move {
            let _slot = self.slot.lock().await;
            if !self.closed.swap(true, Ordering::AcqRel)
                && self.active.users.fetch_sub(1, Ordering::AcqRel) == 1
            {
                self.active.inner.close().await?;
            }
            Ok(())
        })
    }
}

impl Drop for Mount {
    fn drop(&mut self) {
        if !*self.closed.get_mut() {
            self.active.users.fetch_sub(1, Ordering::AcqRel);
        }
    }
}
