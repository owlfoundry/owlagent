//! Process-local agent execution and host embedding boundaries for OwlAgent.

/// Boundary for `AgentDefinition`, `Capability`, `Toolset`, and `HarnessBuilder`.
pub mod composition {}

/// Boundary for outer `Plugin` middleware and its run lifecycle hooks.
pub mod plugin {}

/// Boundary for `RunBindings`, `AgentContext`, `HarnessRunStream`, and `ModelAttempt` recovery.
pub mod run {}

/// Boundary for structured output, deferred tools, approval, and `ToolExecutionRuntime`.
pub mod tools {}

/// Boundary for strict Immediate Steering and its `before_accept` guard.
pub mod steering {}

/// Boundary for `HarnessState` snapshots, resume, and compaction.
pub mod state {}

/// Boundary for child runs and subagent snapshots.
pub mod subagents {}

/// Boundary for the multi-mount `EnvironmentConnector` and `EnvironmentExecution` facade.
pub mod environment {
    /// EIP client API available to hosts enabling the `envd` environment connector.
    #[cfg(feature = "envd")]
    pub use owlagent_envd_client as envd;
}
