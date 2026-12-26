use std::time::Instant;

use owlagent_core::{
    Content, EffectDisposition, ErrorKind, OperationId, SafeFailure, TargetOccurrence,
    TerminalEffectOutcome,
};
use owlagent_model::CancellationToken;
use serde::Serialize;

/// Correlation and lifetime of one admitted local invocation. These values grant no authority.
#[derive(Clone)]
pub struct ToolCallContext {
    pub(crate) operation_id: OperationId,
    pub(crate) occurrence: TargetOccurrence,
    pub(crate) cancellation: CancellationToken,
    pub(crate) deadline: Option<Instant>,
}

impl ToolCallContext {
    #[must_use]
    pub fn operation_id(&self) -> &OperationId {
        &self.operation_id
    }

    #[must_use]
    pub fn occurrence(&self) -> &TargetOccurrence {
        &self.occurrence
    }

    #[must_use]
    pub fn is_cancelled(&self) -> bool {
        self.cancellation.is_cancelled()
    }

    /// Wait until the invocation is cancelled by its owner.
    pub async fn cancelled(&self) {
        self.cancellation.cancelled().await;
    }

    #[must_use]
    pub fn deadline(&self) -> Option<Instant> {
        self.deadline
    }

    pub(crate) fn into_cancellation(self) -> CancellationToken {
        self.cancellation
    }
}

/// Convert one local tool return value into canonical content or a safe failure.
pub trait IntoToolOutput {
    /// # Errors
    /// Returns the supplied tool failure or a safe result conversion error.
    fn into_tool_output(self) -> Result<Vec<Content>, SafeFailure>;
}

/// Deliberately serialize the given value as tool-result content.
pub struct Json<T>(pub T);

impl<T: Serialize> IntoToolOutput for Json<T> {
    fn into_tool_output(self) -> Result<Vec<Content>, SafeFailure> {
        let value = serde_json::to_value(self.0).map_err(|_| {
            let mut error = SafeFailure::new(
                ErrorKind::ToolOrExecution,
                "tool_result_encoding_failed",
                "The tool result could not be encoded.",
            );
            error.effect = Some(EffectDisposition::Terminal {
                outcome: TerminalEffectOutcome::Succeeded,
            });
            error
        })?;
        Ok(vec![Content::Structured {
            role: "tool_result".into(),
            value,
        }])
    }
}

impl IntoToolOutput for &str {
    fn into_tool_output(self) -> Result<Vec<Content>, SafeFailure> {
        self.to_owned().into_tool_output()
    }
}

impl IntoToolOutput for String {
    fn into_tool_output(self) -> Result<Vec<Content>, SafeFailure> {
        Content::Text(self).into_tool_output()
    }
}

impl IntoToolOutput for () {
    fn into_tool_output(self) -> Result<Vec<Content>, SafeFailure> {
        Ok(Vec::new())
    }
}

impl IntoToolOutput for Content {
    fn into_tool_output(self) -> Result<Vec<Content>, SafeFailure> {
        Ok(vec![self])
    }
}

impl IntoToolOutput for Vec<Content> {
    fn into_tool_output(self) -> Result<Vec<Content>, SafeFailure> {
        Ok(self)
    }
}

impl<T: IntoToolOutput, E: Into<SafeFailure>> IntoToolOutput for Result<T, E> {
    fn into_tool_output(self) -> Result<Vec<Content>, SafeFailure> {
        self.map_err(Into::into)?.into_tool_output()
    }
}
