use owlagent_core::{ContextBreakdown, ModelAttemptId, ModelCallId, ResponseId, Usage};
use owlagent_model::{FinishReason, NewGenerationReason, Transport};

use super::RunDisposition;

#[derive(Clone, Debug)]
pub struct StepFacts {
    pub ordinal: u32,
    pub reason: NewGenerationReason,
    pub disposition: Option<RunDisposition>,
}

#[derive(Clone, Debug)]
pub struct AttemptFacts {
    pub step: u32,
    pub attempt: ModelAttemptId,
    pub response: ResponseId,
    pub reason: NewGenerationReason,
    pub disposition: Option<RunDisposition>,
}

#[derive(Clone, Debug)]
pub struct ModelRequestFacts {
    pub attempt: ModelAttemptId,
    pub response: ResponseId,
    pub selected_model_id: String,
    pub context: Option<ContextBreakdown>,
}

#[derive(Clone, Debug)]
pub struct ModelResponseFacts {
    pub attempt: ModelAttemptId,
    pub response: ResponseId,
    pub call_id: ModelCallId,
    pub transport: Transport,
    pub finish: FinishReason,
    pub usage: Usage,
}

pub(super) enum Entry<'a> {
    Step(&'a StepFacts),
    Attempt(&'a AttemptFacts),
    Request(&'a ModelRequestFacts),
    Response(&'a ModelResponseFacts),
}

pub(super) enum Exit<'a> {
    Step(&'a StepFacts),
    Attempt(&'a AttemptFacts),
}
