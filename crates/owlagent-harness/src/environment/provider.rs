use std::{collections::BTreeSet, sync::Arc, time::Duration};

use owlagent_core::OperationId;
use owlagent_model::{CancellationToken, ModelFuture};
use serde::{Deserialize, Serialize};

use crate::{checkpoint::PortableState, run::EgressPolicy};

use super::{
    DiscoveredProcess, EnvironmentError, FileRequest, FileResponse, PathStyle, ProcessControl,
    ProcessResult, Result, ShellRequest,
};

macro_rules! actions {
    ($($variant:ident => $name:literal),+ $(,)?) => {
        #[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, Serialize, Deserialize)]
        pub enum Action {
            $(#[serde(rename = $name)] $variant),+,
            #[cfg(feature = "realtime")]
            #[serde(rename = "desktop_observe")]
            DesktopObserve,
            #[cfg(feature = "realtime")]
            #[serde(rename = "desktop_pointer")]
            DesktopPointer,
            #[cfg(feature = "realtime")]
            #[serde(rename = "desktop_keyboard")]
            DesktopKeyboard,
        }

        impl Action {
            pub const ALL: &'static [Self] = &[$(Self::$variant),+];

            #[must_use]
            pub const fn name(self) -> &'static str {
                match self {
                    $(Self::$variant => $name),+,
                    #[cfg(feature = "realtime")]
                    Self::DesktopObserve => "desktop_observe",
                    #[cfg(feature = "realtime")]
                    Self::DesktopPointer => "desktop_pointer",
                    #[cfg(feature = "realtime")]
                    Self::DesktopKeyboard => "desktop_keyboard",
                }
            }
        }
    };
}

actions! {
    Stat => "file_stat", Read => "file_read", Stream => "file_stream", List => "file_list",
    Search => "file_search", Write => "file_write", Patch => "file_patch", Move => "file_move",
    Remove => "file_remove", CopySource => "file_copy_source", CopyDestination => "file_copy_destination",
    Shell => "shell_exec", Inspect => "process_inspect", Wait => "process_wait", Input => "process_input",
    Eof => "process_eof", Kill => "process_kill", Release => "process_release", Interrupt => "process_interrupt",
    Terminate => "process_terminate", Discover => "process_discover", PortInspect => "port_inspect", PortWait => "port_wait",
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TargetEvidence {
    pub namespace: String,
    pub target: String,
    pub generation: String,
}

impl TargetEvidence {
    pub(crate) fn valid(&self) -> bool {
        [&self.namespace, &self.target, &self.generation]
            .iter()
            .all(|v| !v.is_empty())
    }
}

/// The Host must independently authorize this exact binding. A generation is not a Host grant.
#[derive(Clone)]
pub struct EnvironmentBinding {
    pub target: TargetEvidence,
    pub configuration_revision: String,
    pub authority_revision: String,
    pub authority: Arc<EnvironmentAuthority>,
}

pub struct EnvironmentUse<'a> {
    pub action: Action,
    /// Absent while checking selection and action for a deferred path, before preparation.
    pub alias: &'a str,
    pub path: Option<&'a str>,
    pub cwd: Option<&'a str>,
    pub target: &'a TargetEvidence,
}

/// A synchronous Host check. Called outside catalog locks; authorize this exact action and target.
pub type EnvironmentAuthority = dyn for<'a> Fn(EnvironmentUse<'a>) -> bool + Send + Sync;

/// The configured descriptor is inert. The execution descriptor reports verified live features.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct EnvironmentDescriptor {
    pub target: TargetEvidence,
    pub style: PathStyle,
    pub root: String,
    /// Canonical absolute in a live descriptor; empty only for an unknown inert default.
    pub cwd: String,
    pub actions: BTreeSet<Action>,
    pub shell_egress: EgressPolicy,
    pub hard_deadline: bool,
}

pub trait EnvironmentSource: Send + Sync {
    fn descriptor(&self) -> EnvironmentDescriptor;

    /// Pure validation of already hydrated state, including whether absence is compatible.
    ///
    /// # Errors
    /// Reject version, target, binding or payload evidence this provider cannot restore.
    fn validate_state(
        &self,
        binding: &EnvironmentBinding,
        state: Option<&PortableState>,
    ) -> Result<()>;

    fn ensure_ready(
        &self,
        restored: Option<PortableState>,
        cancellation: CancellationToken,
    ) -> ModelFuture<'_, Result<Box<dyn EnvironmentConnector>>>;
}

pub trait EnvironmentConnector: Send + Sync {
    fn open(
        self: Box<Self>,
        cancellation: CancellationToken,
    ) -> ModelFuture<'static, Result<Box<dyn EnvironmentExecution>>>;
}

#[derive(Clone, Debug)]
pub struct PortRequest {
    pub port: u16,
    /// Optional provider-owned process identity, recovered from the pinned Run reference.
    pub process: Option<String>,
    pub wait: Duration,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct PortObservation {
    pub port: u16,
    pub listening: bool,
    pub timed_out: bool,
}

/// The gate's original effect identity and a synchronous check for the next native effect.
#[derive(Clone, Copy)]
pub struct EffectContext<'a> {
    pub operation: &'a OperationId,
    pub authorized: &'a (dyn Fn() -> bool + Send + Sync),
}

pub(super) fn check_effect(
    cancel: &CancellationToken,
    authorized: &(dyn Fn() -> bool + Send + Sync),
) -> Result<()> {
    if cancel.is_cancelled() {
        Err(EnvironmentError::Cancelled)
    } else if !authorized() {
        Err(EnvironmentError::Denied)
    } else {
        Ok(())
    }
}

/// One fixed-target execution. Only the Harness owns close; calls use its captured leases.
pub trait EnvironmentExecution: Send + Sync {
    fn descriptor(&self) -> EnvironmentDescriptor;

    /// An opaque Host recovery reference, not a native selector or credential.
    fn effect_session(&self) -> Option<&str> {
        None
    }

    /// Synchronous detached state. A provider updates this snapshot as its state changes.
    ///
    /// # Errors
    /// Return a state error if a required portable snapshot cannot be exported.
    fn portable_state(&self) -> Result<Option<PortableState>> {
        Ok(None)
    }

    fn files(
        &self,
        _request: FileRequest,
        _cancel: CancellationToken,
    ) -> ModelFuture<'_, Result<FileResponse>> {
        unsupported()
    }

    fn shell(
        &self,
        _request: ShellRequest,
        _cancel: CancellationToken,
    ) -> ModelFuture<'_, Result<ProcessResult>> {
        unsupported()
    }

    fn process(
        &self,
        _request: ProcessControl,
        _cancel: CancellationToken,
    ) -> ModelFuture<'_, Result<ProcessResult>> {
        unsupported()
    }

    fn files_for<'a>(
        &'a self,
        request: FileRequest,
        cancel: CancellationToken,
        effect: EffectContext<'a>,
    ) -> ModelFuture<'a, Result<FileResponse>> {
        Box::pin(async move {
            check_effect(&cancel, effect.authorized)?;
            self.files(request, cancel).await
        })
    }

    /// Owned equivalent of `files_for` for providers that dispatch on a blocking worker.
    #[doc(hidden)]
    fn files_for_owned<'a>(
        &'a self,
        request: FileRequest,
        cancel: CancellationToken,
        operation: &'a OperationId,
        authorized: Arc<dyn Fn() -> bool + Send + Sync>,
    ) -> ModelFuture<'a, Result<FileResponse>> {
        Box::pin(async move {
            self.files_for(
                request,
                cancel,
                EffectContext {
                    operation,
                    authorized: &*authorized,
                },
            )
            .await
        })
    }

    fn shell_for<'a>(
        &'a self,
        request: ShellRequest,
        cancel: CancellationToken,
        effect: EffectContext<'a>,
    ) -> ModelFuture<'a, Result<ProcessResult>> {
        Box::pin(async move {
            check_effect(&cancel, effect.authorized)?;
            self.shell(request, cancel).await
        })
    }

    fn process_for<'a>(
        &'a self,
        request: ProcessControl,
        cancel: CancellationToken,
        effect: EffectContext<'a>,
    ) -> ModelFuture<'a, Result<ProcessResult>> {
        Box::pin(async move {
            check_effect(&cancel, effect.authorized)?;
            self.process(request, cancel).await
        })
    }

    fn discover_processes(
        &self,
        _limit: usize,
        _cancel: CancellationToken,
    ) -> ModelFuture<'_, Result<Vec<DiscoveredProcess>>> {
        unsupported()
    }

    fn inspect_port(
        &self,
        _request: PortRequest,
        _cancel: CancellationToken,
    ) -> ModelFuture<'_, Result<PortObservation>> {
        unsupported()
    }

    fn wait_port(
        &self,
        _request: PortRequest,
        _cancel: CancellationToken,
    ) -> ModelFuture<'_, Result<PortObservation>> {
        unsupported()
    }

    #[cfg(feature = "realtime")]
    fn open_screen_stream<'a>(
        &'a self,
        _display: &'a str,
        _capture: super::desktop::ScreenCapture,
        _cancel: CancellationToken,
    ) -> ModelFuture<'a, Result<Box<dyn super::desktop::ScreenStream>>> {
        unsupported()
    }

    #[cfg(feature = "realtime")]
    fn computer_observe<'a>(
        &'a self,
        _display: &'a str,
        _cancel: CancellationToken,
    ) -> ModelFuture<'a, Result<super::desktop::ComputerObservation>> {
        unsupported()
    }

    /// Recheck the provider's native observation and dispatch exactly one input via `permit`.
    #[cfg(feature = "realtime")]
    fn computer_step<'a>(
        &'a self,
        _observation: &'a super::desktop::ComputerObservation,
        _input: &'a super::desktop::NativeInput,
        _permit: super::desktop::InputPermit<'a>,
        _cancel: CancellationToken,
    ) -> ModelFuture<'a, Result<()>> {
        unsupported()
    }

    /// Release inputs owned by the captured batch, even after its authority was revoked.
    #[cfg(feature = "realtime")]
    fn computer_cleanup<'a>(
        &'a self,
        _observation: &'a super::desktop::ComputerObservation,
    ) -> ModelFuture<'a, Result<()>> {
        unsupported()
    }

    /// Retire access and finish owned cleanup, without destroying a Host-managed target.
    fn close(&self) -> ModelFuture<'_, Result<()>> {
        Box::pin(async { Ok(()) })
    }
}

fn unsupported<T>() -> ModelFuture<'static, Result<T>> {
    Box::pin(async { Err(EnvironmentError::Unsupported) })
}
