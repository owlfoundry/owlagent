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

impl SafeFailure {
    /// Construct failure evidence from a stable code and safe explanatory text.
    #[must_use]
    pub fn new(kind: ErrorKind, code: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            kind,
            code: code.into(),
            message: message.into(),
            correlation: None,
            retry_hint: None,
            effect: None,
        }
    }
}

impl std::fmt::Display for SafeFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.code, self.message)
    }
}

impl std::error::Error for SafeFailure {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn safe_failure_is_a_standard_error() {
        fn run() -> Result<(), Box<dyn std::error::Error>> {
            Err(SafeFailure::new(
                ErrorKind::Internal,
                "safe",
                "Public message.",
            ))?;
            Ok(())
        }

        let error = run().unwrap_err();
        assert_eq!(error.to_string(), "safe: Public message.");
        assert!(error.downcast_ref::<SafeFailure>().is_some());
        assert!(error.source().is_none());
    }
}
