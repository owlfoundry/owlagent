//! Process-local agent execution and host embedding boundaries for OwlAgent.

/// Host-authorized CDP transports, browser runtimes and tab scopes.
#[cfg(feature = "browser")]
pub mod browser;
pub mod capability;
/// Boundary for `HarnessState` snapshots, resume, and compaction.
pub mod checkpoint;
pub mod composition;
pub mod connector;
mod egress;
mod json_size;
#[cfg(feature = "mcp")]
pub mod mcp;
#[cfg(feature = "otel")]
pub mod otel;
#[cfg(feature = "realtime")]
pub mod realtime;
pub mod run;
pub mod schema;
#[cfg(any(test, feature = "testing"))]
pub mod testing;
pub mod usage;
pub mod web;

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
pub mod subagents;

#[cfg(any(feature = "mcp", feature = "acp"))]
mod rpc_stdio;

/// Boundary for the multi-mount `EnvironmentConnector` and `EnvironmentExecution` facade.
pub mod environment;

use owlagent_core::{ErrorKind, SafeFailure};

fn failure(kind: ErrorKind, code: &str, message: &str) -> SafeFailure {
    SafeFailure::new(kind, code, message)
}
