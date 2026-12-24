//! Process-local agent execution and host embedding boundaries for OwlAgent.

/// Host-authorized CDP transports, browser runtimes and tab scopes.
#[cfg(feature = "browser")]
pub mod browser;
pub mod capability;
/// Boundary for `HarnessState` snapshots, resume, and compaction.
pub mod checkpoint;
pub mod composition;
mod json_size;
#[cfg(feature = "realtime")]
pub mod realtime;
pub mod run;
#[cfg(any(test, feature = "testing"))]
pub mod testing;
pub mod usage;

pub use composition::{Agent, AgentDefinition, HarnessBuilder};
pub use run::{
    HarnessRunEvent, HarnessRunResult, HarnessRunResultEvent, HarnessRunStream, RunInput,
    StreamTruncated,
};

/// Boundary for structured output, deferred tools, approval, and `ToolExecutionRuntime`.
pub mod tools;

/// Boundary for strict Immediate Steering and its `before_accept` guard.
pub mod steering;

/// Boundary for child runs and subagent snapshots.
pub mod subagents {}

/// Boundary for the multi-mount `EnvironmentConnector` and `EnvironmentExecution` facade.
pub mod environment;

fn failure(
    kind: owlagent_core::ErrorKind,
    code: &str,
    message: &str,
) -> owlagent_core::SafeFailure {
    owlagent_core::SafeFailure {
        kind,
        code: code.into(),
        message: message.into(),
        correlation: None,
        retry_hint: None,
        effect: None,
    }
}
