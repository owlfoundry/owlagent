use serde::{Deserialize, Serialize};

use crate::{
    CallKey, ExecutionId, InputKey, ModelAttemptId, ModelCallId, OperationId, RunId, SubmissionId,
};

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ErrorKind {
    InputOrBinding,
    StateOrIntegrity,
    ModelOrTransport,
    OutputOrLimit,
    ToolOrExecution,
    CapabilityOrLifecycle,
    Internal,
}

/// Advisory evidence for a caller. It does not grant replay authority.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RetryHint {
    Never,
    Retry,
    DependencyChange,
    Reconcile,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TerminalEffectOutcome {
    Succeeded,
    Failed,
    Cancelled,
}

/// Effect evidence, independent of task status. Failure and cancellation do not establish rollback.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum EffectDisposition {
    NotDispatched,
    Dispatched,
    Terminal { outcome: TerminalEffectOutcome },
    UnknownEffect,
}

/// Allowlisted correlation domains for a safe failure.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum FailureCorrelation {
    Run(RunId),
    Attempt(ModelAttemptId),
    Input(InputKey),
    Submission(SubmissionId),
    Generation(ModelCallId),
    Call(CallKey),
    Execution(ExecutionId),
    Operation(OperationId),
}

/// Public failure evidence. The producer supplies a stable code and safe explanatory text;
/// raw provider bodies, private reasoning, credentials and arguments belong in private diagnostics.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SafeFailure {
    pub kind: ErrorKind,
    pub code: String,
    pub message: String,
    pub correlation: Option<FailureCorrelation>,
    pub retry_hint: Option<RetryHint>,
    pub effect: Option<EffectDisposition>,
}
