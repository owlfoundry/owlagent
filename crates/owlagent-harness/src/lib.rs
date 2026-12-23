//! Process-local agent execution and host embedding boundaries for OwlAgent.

pub mod capability;
pub mod checkpoint;
pub mod composition;
pub mod run;
pub mod testing;
pub mod usage;

pub use composition::{Agent, AgentDefinition, HarnessBuilder};
pub use run::{
    HarnessRunEvent, HarnessRunResult, HarnessRunResultEvent, HarnessRunStream, RunInput,
    StreamTruncated,
};

/// Boundary for structured output, deferred tools, approval, and `ToolExecutionRuntime`.
pub mod tools {}

/// Boundary for strict Immediate Steering and its `before_accept` guard.
pub mod steering {}

/// Boundary for `HarnessState` snapshots, resume, and compaction.
pub mod state {
    pub use crate::checkpoint::*;
}

/// Boundary for child runs and subagent snapshots.
pub mod subagents {}

/// Boundary for the multi-mount `EnvironmentConnector` and `EnvironmentExecution` facade.
pub mod environment {
    /// EIP client API available to hosts enabling the `envd` environment connector.
    #[cfg(feature = "envd")]
    pub use owlagent_envd_client as envd;
}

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
