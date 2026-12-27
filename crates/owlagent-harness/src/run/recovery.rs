//! Primary failure classification, retry timing, and recovery evidence.

use std::{collections::BTreeMap, sync::Arc, time::Duration};

use owlagent_core::BoxFuture;
use owlagent_core::{
    CanonicalHistory, Content, ContinuationSource, ErrorKind, Message, RequestPart, ResponsePart,
    SafeFailure, UsageAccumulatorState,
};
use owlagent_model::{
    DispatchEvidence, GenerationEvidence, PrimaryFailureCause, PrimaryFailureKind, Rejection,
};

use super::{
    RunIdentity,
    bindings::{LiveRun, check_running, interrupted},
};
use crate::failure;

/// Authorizes a fresh continuation only after verifying the exact old generation's
/// observation and native effect evidence. It never grants permission to replay the old request.
pub type VerifyModelRecovery = Arc<
    dyn for<'a> Fn(
            &'a RunIdentity,
            &'a GenerationEvidence,
        ) -> BoxFuture<'a, Result<(), SafeFailure>>
        + Send
        + Sync,
>;
pub type ModelContinuationFactory = Arc<
    dyn Fn(ModelRecoveryContext) -> BoxFuture<'static, Result<Vec<Content>, SafeFailure>>
        + Send
        + Sync,
>;

#[derive(Clone)]
pub enum ModelContinuation {
    Prompt(Vec<Content>),
    Factory(ModelContinuationFactory),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ModelRecoveryReason {
    Transient,
    OutputLimit,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ModelRecoveryContext {
    pub retry: u32,
    pub cause: ModelRecoveryReason,
}

/// Opt-in Run-local replacement generation policy. The attempt limit includes the first failure.
#[derive(Clone)]
pub struct ModelRecoveryPolicy {
    pub max_attempts: u32,
    pub initial_delay: Duration,
    pub max_delay: Duration,
    pub retry_output_limit: bool,
    pub continuation: Option<ModelContinuation>,
    pub verify_effects: Option<VerifyModelRecovery>,
}

impl Default for ModelRecoveryPolicy {
    fn default() -> Self {
        Self {
            max_attempts: 5,
            initial_delay: Duration::from_secs(1),
            max_delay: Duration::from_secs(30),
            retry_output_limit: false,
            continuation: None,
            verify_effects: None,
        }
    }
}

#[derive(Default)]
#[allow(clippy::struct_excessive_bools)] // Independent facts, not mutually exclusive phases.
pub(super) struct PrimaryWork {
    pub(super) proposal: Option<owlagent_model::RecoveryProposal>,
    pub(super) entered: bool,
    pub(super) accepted: bool,
    pub(super) failed: bool,
    pub(super) cause: Option<PrimaryFailureCause>,
    pub(super) rejection: Option<Rejection>,
    pub(super) evidence: Option<GenerationEvidence>,
    pub(super) producer_settled: bool,
    pub(super) plain: bool,
    pub(super) has_native_tools: bool,
    pub(super) output_limit: bool,
    pub(super) context_exhausted: bool,
    pub(super) continued: bool,
    pub(super) input_count_repair: bool,
}

pub(super) struct ModelFailure {
    pub(super) failure: SafeFailure,
    pub(super) work: PrimaryWork,
}

pub(super) fn classify(primary: &ModelFailure) -> Option<ModelRecoveryReason> {
    use PrimaryFailureKind as Kind;
    let work = &primary.work;
    if work.input_count_repair || matches!(work.rejection, Some(Rejection::InputCount { .. })) {
        return None;
    }
    if let Some(cause) = work.cause {
        if matches!(
            cause.kind,
            Kind::Auth
                | Kind::Quota
                | Kind::Billing
                | Kind::ContentFilter
                | Kind::InvalidRequest
                | Kind::ContextLength
                | Kind::Tls
        ) {
            return None;
        }
        if let Some(status) = cause.http_status {
            return matches!(status, 408 | 429 | 500 | 502 | 503 | 504 | 529)
                .then_some(ModelRecoveryReason::Transient);
        }
        if matches!(
            cause.kind,
            Kind::Timeout
                | Kind::Connect
                | Kind::ReadWrite
                | Kind::Closed
                | Kind::EmptyOrMissingTerminalFrame
                | Kind::Availability
        ) {
            return Some(ModelRecoveryReason::Transient);
        }
    }
    if work.output_limit {
        return Some(ModelRecoveryReason::OutputLimit);
    }
    if work.rejection == Some(Rejection::Availability)
        || matches!(
            primary.failure.code.as_str(),
            "provider_deadline_exceeded" | "missing_terminal_frame" | "empty_model_stream"
        )
    {
        return Some(ModelRecoveryReason::Transient);
    }
    None
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Replacement {
    Undispatched,
    Continue,
    Fresh,
}

impl PrimaryWork {
    pub(super) fn native_context_limit(&self) -> bool {
        !self.continued
            && !self.input_count_repair
            && !matches!(self.rejection, Some(Rejection::InputCount { .. }))
            && (self.context_exhausted
                || self
                    .cause
                    .is_some_and(|cause| cause.kind == PrimaryFailureKind::ContextLength))
    }

    pub(super) fn settled_context_limit(&self) -> bool {
        self.native_context_limit()
            && self.producer_settled
            && !self.has_native_tools
            && self.evidence.as_ref().is_some_and(|evidence| {
                evidence.dispatch != DispatchEvidence::Possible
                    && evidence.native_effects.is_empty()
            })
    }

    pub(super) fn proved_undispatched(&self) -> bool {
        self.producer_settled
            && self.evidence.as_ref().is_some_and(|evidence| {
                evidence.dispatch == DispatchEvidence::NotDispatched
                    && evidence.usage == UsageAccumulatorState::default()
                    && evidence.provider_response_id.is_none()
                    && evidence.native_effects.is_empty()
            })
    }

    pub(super) async fn replacement(
        &self,
        run: &LiveRun,
        plain_continuation: bool,
    ) -> Result<Replacement, SafeFailure> {
        if !self.entered || self.proved_undispatched() {
            return Ok(Replacement::Undispatched);
        }
        let Some(evidence) = self.evidence.as_ref().filter(|_| self.producer_settled) else {
            return Err(unresolved());
        };
        if plain_continuation
            && self.plain
            && !self.has_native_tools
            && evidence.dispatch == DispatchEvidence::Dispatched
            && evidence.native_effects.is_empty()
        {
            return Ok(Replacement::Continue);
        }
        verify(run, evidence).await?;
        Ok(Replacement::Fresh)
    }
}

pub(crate) async fn verify(
    run: &LiveRun,
    evidence: &GenerationEvidence,
) -> Result<(), SafeFailure> {
    let token = &run.cancellation;
    let deadline = run.configuration.limits().deadline;
    let Some(verify) = run
        .model_recovery
        .as_ref()
        .and_then(|policy| policy.verify_effects.as_ref())
    else {
        return Err(unresolved());
    };
    if !run.model_authorized() {
        return Err(unresolved());
    }
    tokio::select! {
        biased;
        error = interrupted(token, deadline) => Err(error),
        result = verify(&run.identity, evidence) => result,
    }?;
    check_running(token, deadline)
}

pub(super) fn plain_prefix(parts: &[ResponsePart]) -> bool {
    parts.iter().all(|part| {
        matches!(
            part,
            ResponsePart::Content(Content::Text(_))
                | ResponsePart::ToolCall(_)
                | ResponsePart::OutputCall(_)
        )
    })
}

/// Equal jitter without overflow for any representable Duration and one-based streak.
fn jitter(initial: Duration, maximum: Duration, index: u32, sample: u64) -> Duration {
    let cap = initial
        .as_nanos()
        .saturating_mul(
            1_u128
                .checked_shl(index.saturating_sub(1))
                .unwrap_or(u128::MAX),
        )
        .min(maximum.as_nanos());
    let half = cap / 2;
    let range = cap - half;
    // Split before multiplication: the full nanosecond range of Duration exceeds u64.
    let scale = u128::from(u64::MAX);
    let ns =
        half + (range / scale) * u128::from(sample) + (range % scale) * u128::from(sample) / scale;
    let seconds = u64::try_from(ns / 1_000_000_000).expect("bounded by maximum Duration");
    Duration::new(
        seconds,
        u32::try_from(ns % 1_000_000_000).expect("less than one second"),
    )
}

pub(super) fn sample_delay(policy: &ModelRecoveryPolicy, retry: ModelRecoveryContext) -> Duration {
    if retry.cause != ModelRecoveryReason::Transient {
        return Duration::ZERO;
    }
    let random = *uuid::Uuid::new_v4().as_bytes();
    let sample = u64::from_le_bytes([
        random[0], random[1], random[2], random[3], random[4], random[5], random[14], random[15],
    ]);
    jitter(policy.initial_delay, policy.max_delay, retry.retry, sample)
}

pub(super) async fn continuation(
    run: &LiveRun,
    policy: &ModelRecoveryPolicy,
    retry: ModelRecoveryContext,
    delay: Duration,
) -> Result<Vec<Content>, SafeFailure> {
    let token = &run.cancellation;
    let deadline = run.configuration.limits().deadline;
    if !delay.is_zero() {
        tokio::select! {
            biased;
            error = interrupted(token, deadline) => return Err(error),
            () = tokio::time::sleep(delay) => (),
        }
    }
    let content = match &policy.continuation {
        Some(ModelContinuation::Prompt(content)) => content.clone(),
        Some(ModelContinuation::Factory(factory)) => tokio::select! {
            biased;
            error = interrupted(token, deadline) => return Err(error),
            content = factory(retry) => content?,
        },
        None => vec![Content::Text("Continue unfinished text without repetition. Produce a complete replacement for an incomplete structured value or call, and verify previous work before repeating an operation.".into())],
    };
    check_running(token, deadline)?;
    Ok(content)
}

const FRESH: &str = "primary_recovery_after_disclosure";

pub(super) fn prompt(replacement: Replacement, context: Vec<Content>) -> RequestPart {
    RequestPart::Continuation {
        source: ContinuationSource::Driver,
        reason: match replacement {
            Replacement::Undispatched => "primary_recovery",
            Replacement::Continue => "primary_continuation",
            Replacement::Fresh => FRESH,
        }
        .into(),
        context,
        annotations: BTreeMap::new(),
    }
}

/// Source request and continuation indices for each Fresh recovery.
pub(crate) fn fresh_links(history: &CanonicalHistory) -> impl Iterator<Item = (usize, usize)> + '_ {
    history.messages.iter().enumerate().filter_map(|(index, message)| {
        let Message::Request(request) = message else { return None; };
        Some((index, request))
    }).scan(None, |previous, (index, request)| {
        let source = previous.replace(index);
        let fresh = request.parts.iter().any(|part| matches!(part, RequestPart::Continuation { source: ContinuationSource::Driver, reason, .. } if reason == FRESH));
        Some(source.filter(|_| fresh).map(|source| (source, index)))
    }).flatten()
}

/// Canonical history retains the semantic input and its delivery evidence. Fresh recovery
/// projects a new prompt and the safe prefix without resending the failed request's user parts.
pub(crate) fn projected(history: &CanonicalHistory) -> Option<CanonicalHistory> {
    let mut suppress = fresh_links(history).map(|(source, _)| source).peekable();
    suppress.peek()?;
    let mut projection = history.clone();
    for index in suppress {
        let Message::Request(request) = &mut projection.messages[index] else {
            unreachable!("matched request")
        };
        request
            .parts
            .retain(|part| !matches!(part, RequestPart::UserInput { .. }));
        if request.parts.is_empty() {
            request.parts.push(RequestPart::Continuation {
                source: ContinuationSource::Driver,
                reason: "input_already_observed".into(),
                context: vec![Content::Text(
                    "The previous user input was already delivered.".into(),
                )],
                annotations: BTreeMap::new(),
            });
        }
    }
    Some(projection)
}

fn unresolved() -> SafeFailure {
    failure(
        ErrorKind::ModelOrTransport,
        "model_recovery_unresolved",
        "The old generation lacks evidence for a safe replacement.",
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn equal_jitter_is_bounded_and_saturates() {
        let initial = Duration::from_secs(1);
        let maximum = Duration::from_secs(30);
        assert_eq!(jitter(initial, maximum, 1, 0), Duration::from_millis(500));
        assert_eq!(
            jitter(initial, maximum, 1, u64::MAX),
            Duration::from_secs(1)
        );
        assert_eq!(
            jitter(initial, maximum, 3, u64::MAX),
            Duration::from_secs(4)
        );
        assert_eq!(jitter(initial, maximum, u32::MAX, u64::MAX), maximum);
        assert_eq!(
            jitter(Duration::ZERO, maximum, u32::MAX, u64::MAX),
            Duration::ZERO
        );
    }
}
