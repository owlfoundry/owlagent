//! Run-scoped environment routing and fixed-target execution.

#[cfg(feature = "envd")]
pub mod envd;

pub(crate) mod accessibility;
mod catalog;
mod computer;
pub mod desktop;
pub mod direct_local;
#[cfg(feature = "docker")]
pub mod docker;
#[cfg(feature = "e2b")]
pub mod e2b;
mod files;
mod output;
mod path;
mod provider;
mod readiness;
#[cfg(any(feature = "docker", feature = "e2b"))]
mod remote_posix;
mod shell;
mod tools;

pub use accessibility::{AccessibilityMutationResult, AccessibilityRequest};
pub use catalog::{
    Environment, EnvironmentController, EnvironmentMount, EnvironmentOutline, EnvironmentSession,
    MountCatalog, MountId, MountOutline, Selector,
};
pub use computer::ComputerCapability;
pub use direct_local::FilesystemScope;
pub use files::{
    AppliedFileChange, EnvironmentFileRef, FileChangeAction, FileEntry, FileKind, FileOperation,
    FileRequest, FileResponse, SearchHit,
};
pub use output::{OutputBuffer, OutputPage};
pub(crate) use path::AbsolutePath;
pub use path::PathStyle;
pub use provider::{
    Action, EffectContext, EnvironmentAuthority, EnvironmentBinding, EnvironmentConnector,
    EnvironmentDescriptor, EnvironmentExecution, EnvironmentSource, EnvironmentUse,
    PortObservation, PortRequest, TargetEvidence,
};
pub use shell::{
    DiscoveredProcess, NativeExit, ProcessControl, ProcessObservation, ProcessOperation,
    ProcessResult, ProcessTreeCleanup, ShellRequest,
};
pub use tools::{EnvironmentCapability, ReadScope};

pub(crate) use catalog::EnvironmentOwner;
#[cfg(feature = "realtime")]
pub(crate) use catalog::{DesktopExecution, DesktopLease};
pub(crate) use computer::ComputerCommand;
#[cfg(feature = "acp")]
pub(crate) use tools::EnvironmentInvocation;
pub(crate) use tools::{
    CapturedSkillFile, EnvironmentCall, ReviewedOperation, ShellReviewProjection,
};
// Public opaque type used by DeferredBinding; only the Harness produces it.
pub use tools::{DurableEnvironmentEvidence, DurableOperand, DurableRole};

use owlagent_core::{EffectDisposition, ErrorKind, SafeFailure, TerminalEffectOutcome};

pub(crate) const INPUT_FROZEN: &str = "computer_input_frozen";

#[cfg(feature = "realtime")]
pub(crate) fn input_frozen_failure() -> SafeFailure {
    let mut failure = SafeFailure::new(
        ErrorKind::ToolOrExecution,
        INPUT_FROZEN,
        "The input effect is uncertain. The Host must reconcile the original input before resuming control.",
    );
    failure.effect = Some(EffectDisposition::UnknownEffect);
    failure
}

pub type Result<T> = std::result::Result<T, EnvironmentError>;

/// Safe errors never include native paths, raw provider messages or credentials.
#[derive(Clone, Debug, Eq, PartialEq, thiserror::Error)]
pub enum EnvironmentError {
    #[error("The environment catalog is invalid.")]
    InvalidCatalog,
    #[error("Select one environment mount using matching selectors.")]
    Selection,
    #[error("The arguments are outside the supported bounds.")]
    InvalidArguments,
    #[error("The path is empty, ambiguous or outside the selected route.")]
    InvalidPath,
    #[error("This file name cannot be represented under the logical route.")]
    Unrepresentable,
    #[error("The environment action is not authorized.")]
    Denied,
    #[error("The selected mount does not support this action or argument.")]
    Unsupported,
    #[error("The selected environment target, route or reference is no longer current.")]
    Stale,
    #[error("The environment target could not be prepared.")]
    Unavailable,
    #[error("The environment operation was cancelled.")]
    Cancelled,
    #[error("The environment binding cannot accept this portable state.")]
    State,
    #[error("The requested entry does not exist.")]
    NotFound,
    #[error("The destination exists or the patch does not match uniquely.")]
    Conflict,
    #[error("The operation exceeds its bounded observation or transfer limit.")]
    Limit,
    #[error("The output offset is beyond the observed stream.")]
    InvalidOffset,
    #[error("The provider did not complete the requested I/O.")]
    Io,
    #[error("The source was read; the destination write was not dispatched.")]
    CopyNotWritten,
    #[error("The destination write began and may have left partial bytes.")]
    PartialWrite,
    #[error("The removal deleted some entries before stopping.")]
    PartialRemoval,
    #[error("The provider confirmed a terminal operation failure.")]
    EffectFailed,
    #[error("The requested effect could have been dispatched; its outcome is unknown.")]
    UnknownEffect,
    #[error("The environment owner did not settle all cleanup before its deadline.")]
    Cleanup,
}

impl EnvironmentError {
    pub(crate) fn safe(&self) -> SafeFailure {
        let (code, effect) = match self {
            Self::InvalidCatalog => ("environment_catalog_invalid", None),
            Self::Selection => ("environment_select_mount", None),
            Self::InvalidArguments => ("environment_invalid_arguments", None),
            Self::InvalidPath => ("environment_path_invalid", None),
            Self::Unrepresentable => ("environment_name_unrepresentable", None),
            Self::Denied => ("environment_action_denied", None),
            Self::Unsupported => ("environment_action_unsupported", None),
            Self::Stale => ("environment_target_stale", None),
            Self::Unavailable => ("environment_unavailable", None),
            Self::Cancelled => ("environment_cancelled", None),
            Self::State => ("environment_state_incompatible", None),
            Self::NotFound => ("environment_not_found", None),
            Self::Conflict => ("environment_conflict", None),
            Self::Limit => ("environment_limit", None),
            Self::InvalidOffset => ("environment_offset_invalid", None),
            Self::Io => ("environment_io", None),
            Self::CopyNotWritten => ("environment_copy_not_written", None),
            Self::PartialWrite => (
                "environment_partial_write",
                Some(EffectDisposition::Terminal {
                    outcome: TerminalEffectOutcome::Failed,
                }),
            ),
            Self::PartialRemoval => (
                "environment_partial_removal",
                Some(EffectDisposition::Terminal {
                    outcome: TerminalEffectOutcome::Failed,
                }),
            ),
            Self::EffectFailed => (
                "environment_effect_failed",
                Some(EffectDisposition::Terminal {
                    outcome: TerminalEffectOutcome::Failed,
                }),
            ),
            Self::UnknownEffect => (
                "environment_unknown_effect",
                Some(EffectDisposition::UnknownEffect),
            ),
            Self::Cleanup => (
                "environment_cleanup_unsettled",
                Some(EffectDisposition::UnknownEffect),
            ),
        };
        let mut error = crate::failure(ErrorKind::ToolOrExecution, code, &self.to_string());
        error.effect = Some(effect.unwrap_or(EffectDisposition::NotDispatched));
        error
    }
}

#[cfg(test)]
mod tests;
