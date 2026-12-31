use std::time::Duration;

use serde::Serialize;

use super::OutputPage;

/// Shell syntax is interpreted by the Host-selected executable, not by the Harness.
#[derive(Clone, Debug)]
pub struct ShellRequest {
    pub cwd: String,
    pub command: String,
    pub hard_deadline: Option<Duration>,
    /// None requests settlement; Some bounds only the initial observation.
    pub foreground_wait: Option<Duration>,
}

#[derive(Clone, Debug)]
pub struct ProcessControl {
    pub process: String,
    pub operation: ProcessOperation,
}

#[derive(Clone, Debug)]
pub enum ProcessOperation {
    Inspect,
    Wait {
        stdout_offset: u64,
        stderr_offset: u64,
        max_bytes: usize,
        wait: Duration,
    },
    Input(String),
    Eof,
    Kill,
    Release,
    Interrupt,
    Terminate,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct NativeExit {
    pub success: bool,
    pub code: Option<i32>,
    pub signal: Option<i32>,
    /// Native semantic signal when the provider does not report a platform number.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub signal_name: Option<String>,
    /// Native terminal phase when the backend distinguishes outcomes without an exit code.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub phase: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub termination_reason: Option<String>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ProcessTreeCleanup {
    Verified,
    Unverified,
    Unknown,
    Failed,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct ProcessObservation {
    pub exit: Option<NativeExit>,
    pub stdout: Option<OutputPage>,
    pub stderr: Option<OutputPage>,
    pub stdin_open: bool,
    pub settled: bool,
    pub child_reaped: bool,
    pub process_tree_cleanup: ProcessTreeCleanup,
}

/// `process` belongs to the provider. The Harness replaces it with an opaque scoped reference.
#[derive(Clone, Debug)]
pub struct ProcessResult {
    pub process: Option<String>,
    pub observation: Option<ProcessObservation>,
    pub accepted: bool,
}

/// A provider-owned observation discovered on this execution. Successful discovery opens an
/// observation that the provider can release independently of its process lifetime.
pub struct DiscoveredProcess {
    pub handle: String,
    pub cwd: Option<String>,
    pub observation: ProcessObservation,
}
