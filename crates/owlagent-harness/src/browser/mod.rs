//! Process-local browser scopes over Host-authorized CDP channels.

mod catalog;
mod cdp;
#[cfg(all(feature = "browser", feature = "envd"))]
mod envd;
mod human_control;
mod scope;
#[cfg(test)]
mod tests;
#[cfg(all(test, feature = "codeact"))]
pub(crate) use tests::screenshot_fixture;
mod tools;
mod transport;
mod uploads;

pub use catalog::{
    BrowserBinding, BrowserCatalog, BrowserRuntime, BrowserSource, WebSocketBrowserSource,
};
#[cfg(all(feature = "browser", feature = "envd"))]
pub use envd::EnvdBrowserSource;
pub use human_control::{ControlState, HandbackNotice, HandbackRegistration, HumanControlPolicy};
pub use scope::{BrowserScope, BrowserScopeSnapshot, TabAccess};
pub use tools::BrowserTool;
pub(crate) use tools::{
    Approve, BeginEffect, BrowserObservation, BrowserOutput, BrowserRun, BrowserWait, CallPolicy,
    Current, EffectFence, EffectPlan, WaitPhase,
};
pub use transport::{CdpSendPermit, CdpTransport, WebSocketTransport};
pub use uploads::{
    BrowserFilePolicy, BrowserHostFileAccess, StagedUpload, StagingAdapter, UploadObject,
};
pub(crate) use uploads::{PlanObjects, PreparedObjects};

use serde::Serialize;
use std::time::Duration;

const REQUEST_BYTES: usize = 128 * 1024;
pub(crate) const RESULT_BYTES: usize = 256 * 1024;
const CDP_BYTES: usize = 16 * 1024 * 1024;
pub(crate) const JPEG_BYTES: usize = 8 * 1024 * 1024;
const COMMAND_TIMEOUT: Duration = Duration::from_secs(15);

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Dispatch {
    NotDispatched,
    Dispatched,
    Unknown,
}

/// Sanitized failure. CDP messages, URLs, and native paths are not included.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
#[error("{reason}")]
pub struct BrowserError {
    pub reason: &'static str,
    pub dispatch: Dispatch,
}

impl BrowserError {
    #[must_use]
    pub const fn refused(reason: &'static str) -> Self {
        Self {
            reason,
            dispatch: Dispatch::NotDispatched,
        }
    }

    const fn dispatched(reason: &'static str) -> Self {
        Self {
            reason,
            dispatch: Dispatch::Dispatched,
        }
    }

    const fn unknown(reason: &'static str) -> Self {
        Self {
            reason,
            dispatch: Dispatch::Unknown,
        }
    }
}
