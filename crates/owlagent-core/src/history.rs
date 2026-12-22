use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
};

use serde::{Deserialize, Serialize};

use crate::{
    BatchId, BytesValue, CallDisposition, CallKey, Content, HistoryScope, Message, ModelCallId,
    ModelRequest, ModelResponse, OutputSettlement, PartRange, ProviderOrigin, RequestPart,
    ResponseId, ResponsePart, ResponseStatus, RetryPromptSource, ToolReturnPart, UsageId,
};

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CanonicalHistory {
    pub scope: HistoryScope,
    pub messages: Vec<Message>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CallSlotKind {
    Function,
    Output,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CallSlot {
    pub key: CallKey,
    pub kind: CallSlotKind,
}

/// Only returns and call-bound corrections settle a slot.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum CallReply {
    Return(ToolReturnPart),
    Retry {
        call: CallKey,
        source: RetryPromptSource,
        content: Vec<Content>,
        #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
        annotations: crate::Annotations,
    },
}

impl CallReply {
    #[must_use]
    pub fn call(&self) -> &CallKey {
        match self {
            Self::Return(part) => &part.call,
            Self::Retry { call, .. } => call,
        }
    }

    fn from_part(part: &RequestPart) -> Option<Self> {
        match part {
            RequestPart::ToolReturn(part) => Some(Self::Return(part.clone())),
            RequestPart::RetryPrompt {
                call: Some(call),
                source,
                content,
                annotations,
            } => Some(Self::Retry {
                call: call.clone(),
                source: *source,
                content: content.clone(),
                annotations: annotations.clone(),
            }),
            _ => None,
        }
    }
}

/// Validated local slots in original emission order; native calls consume ordinals, not slots.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CallBatch {
    scope: HistoryScope,
    response_id: ResponseId,
    slots: Vec<CallSlot>,
    completed_replies: Vec<CallReply>,
}

impl CallBatch {
    /// Builds a batch from an accepted response.
    ///
    /// # Errors
    /// Returns an error for an interrupted prefix or invalid response structure.
    pub fn from_response(
        scope: HistoryScope,
        response: &ModelResponse,
    ) -> Result<Self, HistoryError> {
        if response.status != ResponseStatus::Accepted {
            return Err(HistoryError::InvalidPrefix);
        }
        Ok(Self::new(
            scope,
            response.id.clone(),
            response_slots(response)?,
        ))
    }

    fn new(scope: HistoryScope, response_id: ResponseId, slots: Vec<CallSlot>) -> Self {
        Self {
            scope,
            response_id,
            slots,
            completed_replies: Vec::new(),
        }
    }

    #[must_use]
    pub fn scope(&self) -> &HistoryScope {
        &self.scope
    }
    #[must_use]
    pub fn response_id(&self) -> &ResponseId {
        &self.response_id
    }
    #[must_use]
    pub fn slots(&self) -> &[CallSlot] {
        &self.slots
    }
    #[must_use]
    pub fn completed_replies(&self) -> &[CallReply] {
        &self.completed_replies
    }

    /// Records known replies, which may be a noncontiguous subset in emission order.
    ///
    /// # Errors
    /// Rejects incorrect correlations, kinds, order, or changes to previously completed slots.
    pub fn with_completed_replies(mut self, replies: Vec<CallReply>) -> Result<Self, HistoryError> {
        check_replies(&self, &replies, false)?;
        self.completed_replies = replies;
        Ok(self)
    }
}

/// Evidence kept beside history at an unresolved continuation boundary.
#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum FrontierEvidence {
    PendingBatch {
        scope: HistoryScope,
        response_id: ResponseId,
        batch_id: BatchId,
        completed_replies: Vec<CallReply>,
        pending_slots: Vec<CallKey>,
    },
    ProviderSuspended {
        scope: HistoryScope,
        call_id: ModelCallId,
        origin: ProviderOrigin,
        continuation_token_or_ref: BytesValue,
        usage_id: UsageId,
    },
    Interrupted {
        scope: HistoryScope,
        response_id: ResponseId,
        completed_replies: Vec<CallReply>,
        unanswered: Vec<CallKey>,
    },
}

impl FrontierEvidence {
    fn scope(&self) -> &HistoryScope {
        match self {
            Self::PendingBatch { scope, .. }
            | Self::ProviderSuspended { scope, .. }
            | Self::Interrupted { scope, .. } => scope,
        }
    }
}

impl fmt::Debug for FrontierEvidence {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let kind = match self {
            Self::PendingBatch { .. } => "PendingBatch",
            Self::ProviderSuspended { .. } => "ProviderSuspended",
            Self::Interrupted { .. } => "Interrupted",
        };
        f.debug_struct(kind)
            .field("scope", self.scope())
            .finish_non_exhaustive()
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum HistoryFrontier {
    Empty,
    Complete,
    PendingBatch { batch_id: BatchId, batch: CallBatch },
    ProviderSuspended(FrontierEvidence),
    Interrupted(CallBatch),
    InterruptedPrefix(ResponseId),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum HistoryError {
    #[error("history scope does not match the expected scope")]
    ScopeMismatch,
    #[error("response identity occurs more than once")]
    DuplicateResponse,
    #[error("response identity was retired")]
    RetiredResponse,
    #[error("input identity occurs more than once")]
    DuplicateInput,
    #[error("response has too many call parts for the ordinal domain")]
    OrdinalOverflow,
    #[error("part provenance is missing or inconsistent")]
    InvalidProvenance,
    #[error("provider attachment range or origin is invalid")]
    InvalidAttachment,
    #[error("native call and result do not form a complete, ordered group")]
    InvalidNativeGroup,
    #[error("the response is not a valid prefix for this boundary")]
    InvalidPrefix,
    #[error("request contains a reply without an open batch")]
    OrphanReply,
    #[error("reply or ordinal refers to a different call")]
    ForeignCall,
    #[error("slot has more than one reply")]
    DuplicateReply,
    #[error("reply kind does not match its slot")]
    WrongReplyKind,
    #[error("replies do not form a leading group in emission order")]
    ReplyOutOfOrder,
    #[error("request omits required replies")]
    MissingReply,
    #[error("a new response crosses an outstanding batch")]
    OutstandingBatch,
    #[error("output settlement does not follow batch selection rules")]
    InvalidOutputSettlement,
    #[error("outstanding slots require continuation evidence")]
    MissingEvidence,
    #[error("continuation evidence does not describe the exact frontier")]
    EvidenceMismatch,
    #[error("a completed slot cannot be settled differently")]
    ConflictingSettlement,
}

/// Validates the exact leading reply group for a request following an accepted response.
///
/// # Errors
/// Rejects scope mismatches and incomplete or incompatible replies.
pub fn validate_batch_for_request(
    expected: &HistoryScope,
    batch: &CallBatch,
    request: &ModelRequest,
) -> Result<(), HistoryError> {
    if expected != batch.scope() {
        return Err(HistoryError::ScopeMismatch);
    }
    let mut replies = Vec::new();
    let mut leading = true;
    for part in &request.parts {
        if let Some(reply) = CallReply::from_part(part) {
            if !leading {
                return Err(HistoryError::ReplyOutOfOrder);
            }
            replies.push(reply);
        } else {
            leading = false;
        }
    }
    check_replies(batch, &replies, true)
}

/// Checks visible history, retired identity allocation evidence, and the exact final frontier.
///
/// # Errors
/// Rejects scope, identity, provenance, attachment, batch, and frontier violations.
pub fn validate_history(
    expected: &HistoryScope,
    history: &CanonicalHistory,
    retired: &BTreeSet<ResponseId>,
    tail: Option<&FrontierEvidence>,
) -> Result<HistoryFrontier, HistoryError> {
    if expected != &history.scope || tail.is_some_and(|evidence| evidence.scope() != expected) {
        return Err(HistoryError::ScopeMismatch);
    }
    let mut responses = BTreeSet::new();
    let mut inputs = BTreeSet::new();
    let mut open = None;
    let mut last_prefix = None;
    for message in &history.messages {
        match message {
            Message::Request(request) => {
                if let Some(batch) = open.take() {
                    validate_batch_for_request(expected, &batch, request)?;
                } else if request.parts.iter().any(is_reply) {
                    return Err(HistoryError::OrphanReply);
                }
                for part in &request.parts {
                    if let RequestPart::UserInput { input, .. } = part
                        && !inputs.insert(input)
                    {
                        return Err(HistoryError::DuplicateInput);
                    }
                    check_request_part(part)?;
                }
                last_prefix = None;
            }
            Message::Response(response) => {
                if open.is_some() {
                    return Err(HistoryError::OutstandingBatch);
                }
                if retired.contains(&response.id) {
                    return Err(HistoryError::RetiredResponse);
                }
                if !responses.insert(&response.id) {
                    return Err(HistoryError::DuplicateResponse);
                }
                let slots = response_slots(response)?;
                last_prefix = None;
                if response.status == ResponseStatus::InterruptedPrefix {
                    last_prefix = Some(&response.id);
                } else if !slots.is_empty() {
                    open = Some(CallBatch::new(expected.clone(), response.id.clone(), slots));
                }
            }
        }
    }
    match tail {
        Some(FrontierEvidence::PendingBatch {
            response_id,
            batch_id,
            completed_replies,
            pending_slots,
            ..
        }) => {
            let batch = verify_frontier(open, response_id, completed_replies, pending_slots)?;
            Ok(HistoryFrontier::PendingBatch {
                batch_id: batch_id.clone(),
                batch,
            })
        }
        Some(FrontierEvidence::Interrupted {
            response_id,
            completed_replies,
            unanswered,
            ..
        }) => {
            if last_prefix == Some(response_id)
                && completed_replies.is_empty()
                && unanswered.is_empty()
            {
                return Ok(HistoryFrontier::InterruptedPrefix(response_id.clone()));
            }
            verify_frontier(open, response_id, completed_replies, unanswered)
                .map(HistoryFrontier::Interrupted)
        }
        Some(
            evidence @ FrontierEvidence::ProviderSuspended {
                origin,
                continuation_token_or_ref,
                ..
            },
        ) => {
            if open.is_some()
                || last_prefix.is_some()
                || !origin.is_known()
                || matches!(continuation_token_or_ref, BytesValue::Inline(bytes) if bytes.is_empty())
            {
                return Err(HistoryError::EvidenceMismatch);
            }
            Ok(HistoryFrontier::ProviderSuspended(evidence.clone()))
        }
        None if open.is_some() => Err(HistoryError::MissingEvidence),
        None if history.messages.is_empty() => Ok(HistoryFrontier::Empty),
        None => Ok(last_prefix.map_or(HistoryFrontier::Complete, |id| {
            HistoryFrontier::InterruptedPrefix(id.clone())
        })),
    }
}

fn is_reply(part: &RequestPart) -> bool {
    matches!(
        part,
        RequestPart::ToolReturn(_) | RequestPart::RetryPrompt { call: Some(_), .. }
    )
}

fn check_request_part(part: &RequestPart) -> Result<(), HistoryError> {
    let content = match part {
        RequestPart::Instructions {
            source: crate::InstructionSource::Capability(name),
            ..
        } if name.is_empty() => return Err(HistoryError::InvalidProvenance),
        RequestPart::Instructions { content, .. }
        | RequestPart::UserInput { content, .. }
        | RequestPart::RetryPrompt { content, .. }
        | RequestPart::ToolReturn(ToolReturnPart { content, .. }) => content,
        RequestPart::Continuation { context, .. } => context,
    };
    content.iter().try_for_each(check_content)
}

fn check_content(content: &Content) -> Result<(), HistoryError> {
    if matches!(content, Content::ProviderFile { origin, .. } if !origin.is_known()) {
        return Err(HistoryError::InvalidProvenance);
    }
    Ok(())
}

fn verify_frontier(
    batch: Option<CallBatch>,
    id: &ResponseId,
    completed: &[CallReply],
    pending: &[CallKey],
) -> Result<CallBatch, HistoryError> {
    let batch = batch
        .filter(|batch| batch.response_id() == id)
        .ok_or(HistoryError::EvidenceMismatch)?;
    let batch = batch.with_completed_replies(completed.to_vec())?;
    let done: BTreeSet<_> = completed.iter().map(CallReply::call).collect();
    if pending.is_empty()
        || !batch
            .slots
            .iter()
            .map(|slot| &slot.key)
            .filter(|key| !done.contains(key))
            .eq(pending)
    {
        return Err(HistoryError::EvidenceMismatch);
    }
    Ok(batch)
}

fn check_replies(
    batch: &CallBatch,
    replies: &[CallReply],
    complete: bool,
) -> Result<(), HistoryError> {
    let slots: BTreeMap<_, _> = batch
        .slots
        .iter()
        .map(|slot| (&slot.key, slot.kind))
        .collect();
    let mut seen = BTreeMap::new();
    let mut previous = None;
    for reply in replies {
        let key = reply.call();
        let kind = slots.get(key).ok_or(HistoryError::ForeignCall)?;
        if seen.insert(key, reply).is_some() {
            return Err(HistoryError::DuplicateReply);
        }
        if previous.is_some_and(|ordinal| ordinal >= key.ordinal) {
            return Err(HistoryError::ReplyOutOfOrder);
        }
        previous = Some(key.ordinal);
        if let CallReply::Return(part) = reply
            && matches!(part.disposition, CallDisposition::Output(_))
                != (*kind == CallSlotKind::Output)
        {
            return Err(HistoryError::WrongReplyKind);
        }
        let content = match reply {
            CallReply::Return(part) => &part.content,
            CallReply::Retry { content, .. } => content,
        };
        content.iter().try_for_each(check_content)?;
    }
    for prior in batch.completed_replies() {
        match seen.get(prior.call()) {
            Some(&reply) if reply == prior => (),
            _ => return Err(HistoryError::ConflictingSettlement),
        }
    }
    if complete && seen.len() != slots.len() {
        return Err(HistoryError::MissingReply);
    }
    check_outputs(batch.slots(), &seen)
}

fn check_outputs(
    slots: &[CallSlot],
    replies: &BTreeMap<&CallKey, &CallReply>,
) -> Result<(), HistoryError> {
    let functions = slots
        .iter()
        .filter(|slot| slot.kind == CallSlotKind::Function);
    let correcting = functions
        .clone()
        .any(|slot| matches!(replies.get(&slot.key), Some(CallReply::Retry { .. })));
    let pending_function = functions
        .clone()
        .any(|slot| !replies.contains_key(&slot.key));
    let unknown_effect = functions.clone().any(|slot| {
        let Some(CallReply::Return(part)) = replies.get(&slot.key) else {
            return false;
        };
        match &part.disposition {
            CallDisposition::Interrupted { effect, .. } => {
                *effect == crate::EffectDisposition::UnknownEffect
            }
            CallDisposition::Failed(failure) => {
                failure.effect == Some(crate::EffectDisposition::UnknownEffect)
            }
            _ => false,
        }
    });
    let mut selection_suppressed = false;
    let mut missing_output = false;
    for (index, slot) in slots
        .iter()
        .filter(|slot| slot.kind == CallSlotKind::Output)
        .enumerate()
    {
        let Some(reply) = replies.get(&slot.key) else {
            missing_output = true;
            continue;
        };
        let suppressed = matches!(
            reply,
            CallReply::Return(ToolReturnPart {
                disposition: CallDisposition::Output(OutputSettlement::Suppressed),
                ..
            })
        );
        let unused = matches!(
            reply,
            CallReply::Return(ToolReturnPart {
                disposition: CallDisposition::Output(OutputSettlement::Unused),
                ..
            })
        );
        if index == 0 {
            selection_suppressed = suppressed;
        }
        let valid = if correcting || unknown_effect {
            suppressed
        } else if index == 0 {
            !unused
        } else {
            unused || (selection_suppressed && suppressed)
        };
        if pending_function || missing_output || !valid {
            return Err(HistoryError::InvalidOutputSettlement);
        }
    }
    Ok(())
}

fn response_slots(response: &ModelResponse) -> Result<Vec<CallSlot>, HistoryError> {
    if response.status == ResponseStatus::InterruptedPrefix
        && response.parts.iter().all(|part| {
            matches!(
                part,
                ResponsePart::ToolCall(_) | ResponsePart::OutputCall(_)
            )
        })
    {
        return Err(HistoryError::InvalidPrefix);
    }
    let mut ordinal = 0_u64;
    let mut slots = Vec::new();
    let mut native = BTreeMap::new();
    let mut native_labels = std::collections::HashSet::new();
    for (index, part) in response.parts.iter().enumerate() {
        let local = match part {
            ResponsePart::ToolCall(call) => Some((&call.key, CallSlotKind::Function)),
            ResponsePart::OutputCall(call) => Some((&call.key, CallSlotKind::Output)),
            _ => None,
        };
        if let Some((key, kind)) = local {
            check_ordinal(&response.id, key, &mut ordinal)?;
            if response.status == ResponseStatus::Accepted {
                slots.push(CallSlot {
                    key: key.clone(),
                    kind,
                });
            }
            continue;
        }
        match part {
            ResponsePart::NativeToolCall(call) => {
                check_ordinal(&response.id, &call.key, &mut ordinal)?;
                if !call.origin.is_known()
                    || !native_labels.insert((&call.origin, &call.provider_call_id))
                {
                    return Err(HistoryError::InvalidNativeGroup);
                }
                native.insert(&call.key, call);
            }
            ResponsePart::NativeToolResult(result) => {
                let call = native
                    .remove(&result.call_key)
                    .ok_or(HistoryError::InvalidNativeGroup)?;
                if !call.origin.is_compatible_with(&result.origin)
                    || call.provider_call_id != result.provider_call_id
                {
                    return Err(HistoryError::InvalidNativeGroup);
                }
            }
            ResponsePart::PrivateReasoning(part) if !part.origin.is_known() => {
                return Err(HistoryError::InvalidProvenance);
            }
            ResponsePart::ThoughtSignature(part) => {
                check_attachment(&response.parts, index, part.associated_parts, &part.origin)?;
            }
            ResponsePart::OpaqueReplayArtifact(part) => {
                check_attachment(&response.parts, index, part.associated_parts, &part.origin)?;
            }
            ResponsePart::PublicEncryptedReasoning(part)
                if !part.origin.is_known() || part.disclosure_designation.is_empty() =>
            {
                return Err(HistoryError::InvalidProvenance);
            }
            ResponsePart::ReasoningSummary { provenance, .. } if provenance.is_empty() => {
                return Err(HistoryError::InvalidProvenance);
            }
            ResponsePart::Content(content) => check_content(content)?,
            _ => (),
        }
    }
    if !native.is_empty() {
        return Err(HistoryError::InvalidNativeGroup);
    }
    Ok(slots)
}

fn check_ordinal(id: &ResponseId, key: &CallKey, ordinal: &mut u64) -> Result<(), HistoryError> {
    let expected = u32::try_from(*ordinal).map_err(|_| HistoryError::OrdinalOverflow)?;
    if &key.response_id != id || key.ordinal != expected {
        return Err(HistoryError::ForeignCall);
    }
    *ordinal += 1;
    Ok(())
}

fn check_attachment(
    parts: &[ResponsePart],
    index: usize,
    range: PartRange,
    origin: &ProviderOrigin,
) -> Result<(), HistoryError> {
    let range = range.start as usize..range.end as usize;
    if range.is_empty() || range.contains(&index) || !origin.is_known() {
        return Err(HistoryError::InvalidAttachment);
    }
    for part in parts.get(range).ok_or(HistoryError::InvalidAttachment)? {
        let attachment_origin = match part {
            ResponsePart::Content(Content::ProviderFile { origin, .. }) => Some(origin),
            ResponsePart::PrivateReasoning(part) => Some(&part.origin),
            ResponsePart::ThoughtSignature(part) => Some(&part.origin),
            ResponsePart::OpaqueReplayArtifact(part) => Some(&part.origin),
            ResponsePart::PublicEncryptedReasoning(part) => Some(&part.origin),
            ResponsePart::NativeToolCall(part) => Some(&part.origin),
            ResponsePart::NativeToolResult(part) => Some(&part.origin),
            _ => None,
        };
        if attachment_origin.is_some_and(|other| !origin.is_compatible_with(other)) {
            return Err(HistoryError::InvalidAttachment);
        }
    }
    Ok(())
}
