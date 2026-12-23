use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
};

use bytes::Bytes;
use owlagent_core::{
    Annotations, BytesValue, CallArguments, CallKey, Content, ErrorKind, MediaSource,
    NativeToolCallPart, NativeToolResultPart, OpaqueReplayArtifact, OutputCallPart, PartRange,
    PrivateReasoningPart, ProviderOrigin, PublicEncryptedReasoning, ResponseId, ResponsePart,
    SafeFailure, ThoughtSignaturePart, ToolCallPart,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::{
    ModelStreamEvent, PartDelta, PartId, PartKind, PartValue, REPLAY_BINDING, ReplayBytes,
};
use crate::{
    failure,
    projection::{Groups, remap_range, restricted_origin, restricted_range, retained_offsets},
};

#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
enum Buffer {
    Empty,
    Text(String),
    Json(String),
    Arguments(String),
    Private(Vec<u8>),
    Media(Box<MediaBuffer>),
}

#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
struct MediaBuffer {
    content: Content,
    bytes: Option<Vec<u8>>,
}

impl MediaBuffer {
    fn ingest(content: &Content) -> Self {
        let mut content = content.clone();
        let bytes = inline_media(&mut content)
            .map(std::mem::take)
            .map(|bytes| bytes.to_vec());
        Self { content, bytes }
    }

    fn value(&self, origin: &ProviderOrigin) -> Result<Content, SafeFailure> {
        let mut value = self.content.clone();
        match (inline_media(&mut value), &self.bytes) {
            (Some(target), Some(bytes)) if target.is_empty() => {
                *target = Bytes::copy_from_slice(bytes);
            }
            (None, None) => (),
            _ => return Err(protocol("invalid_media_buffer")),
        }
        validate_media(&value, origin)?;
        Ok(value)
    }
}

#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
enum SlotValue {
    Open(Buffer),
    Closed(Box<ResponsePart>),
}

#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
struct Slot {
    id: PartId,
    kind: PartKind,
    ordinal: Option<u32>,
    value: SlotValue,
}

/// Serializable private adapter state. This is checkpoint material, not display data.
#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct DetachedAssemblerState {
    response_id: ResponseId,
    origin: ProviderOrigin,
    slots: Vec<Slot>,
}

impl fmt::Debug for DetachedAssemblerState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DetachedAssemblerState")
            .field("response_id", &self.response_id)
            .field("part_count", &self.slots.len())
            .finish_non_exhaustive()
    }
}

impl DetachedAssemblerState {
    #[must_use]
    pub fn response_id(&self) -> &ResponseId {
        &self.response_id
    }
    #[must_use]
    pub fn origin(&self) -> &ProviderOrigin {
        &self.origin
    }
}

/// Observed native activity retained even if the surrounding group cannot be replayed.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct NativeEffectEvidence {
    pub key: CallKey,
    pub kind: String,
    pub provider_call_id: String,
    pub result_observed: bool,
}

/// Folds parts in first-start order. No provider I/O, polling or output validation occurs here.
#[derive(Debug)]
pub struct StreamAssembler {
    state: DetachedAssemblerState,
    index: BTreeMap<PartId, usize>,
    next_ordinal: u64,
    terminal: bool,
}

impl StreamAssembler {
    #[must_use]
    pub fn new(response_id: ResponseId, origin: ProviderOrigin) -> Self {
        Self {
            state: DetachedAssemblerState {
                response_id,
                origin,
                slots: Vec::new(),
            },
            index: BTreeMap::new(),
            next_ordinal: 0,
            terminal: false,
        }
    }

    /// Rebuilds the live indices from a detached prefix.
    ///
    /// # Errors
    /// Rejects duplicate slots, invalid call order or inconsistent normalized parts.
    pub fn from_state(state: DetachedAssemblerState) -> Result<Self, SafeFailure> {
        let mut assembler = Self::new(state.response_id, state.origin);
        for slot in state.slots {
            assembler.start(slot.id, slot.kind)?;
            let index = assembler.lookup(slot.id)?;
            let fresh = &assembler.state.slots[index];
            let compatible = match &slot.value {
                SlotValue::Open(buffer) => {
                    compatible_buffer(&fresh.kind, buffer, &assembler.state.origin)
                }
                SlotValue::Closed(part) => {
                    let value = checkpoint_value(part)?;
                    assembler
                        .normalize(fresh, &Buffer::Empty, value.as_ref())
                        .as_ref()
                        == Ok(part.as_ref())
                }
            };
            if fresh.ordinal != slot.ordinal || !compatible {
                return Err(protocol("invalid_assembler_state"));
            }
            assembler.state.slots[index].value = slot.value;
        }
        Ok(assembler)
    }

    #[must_use]
    pub fn export_state(&self) -> DetachedAssemblerState {
        self.state.clone()
    }

    /// Applies one event and rejects invalid transitions, including any event after a terminal.
    ///
    /// # Errors
    /// Returns a safe protocol failure when a part or terminal transition is inconsistent.
    pub fn push<S>(&mut self, event: &ModelStreamEvent<S>) -> Result<(), SafeFailure> {
        if self.terminal {
            return Err(protocol("event_after_terminal"));
        }
        match event {
            ModelStreamEvent::PartStart { id, kind } => self.start(*id, kind.clone()),
            ModelStreamEvent::PartDelta { id, delta } => self.delta(*id, delta),
            ModelStreamEvent::PartEnd { id, value } => self.end(*id, value.as_ref()),
            ModelStreamEvent::Finished { reason, .. } => {
                if !reason.truncated() {
                    self.validate_complete()?;
                }
                self.terminal = true;
                Ok(())
            }
            ModelStreamEvent::Suspended(_) | ModelStreamEvent::Interrupted(_) => {
                self.terminal = true;
                Ok(())
            }
            ModelStreamEvent::Usage(_) | ModelStreamEvent::Metadata { .. } => Ok(()),
        }
    }

    fn start(&mut self, id: PartId, kind: PartKind) -> Result<(), SafeFailure> {
        if self.index.contains_key(&id) {
            return Err(protocol("duplicate_part_id"));
        }
        self.validate_start(&kind)?;
        let ordinal = if kind.is_call() {
            let ordinal =
                u32::try_from(self.next_ordinal).map_err(|_| protocol("call_ordinal_overflow"))?;
            self.next_ordinal += 1;
            Some(ordinal)
        } else {
            None
        };
        self.index.insert(id, self.state.slots.len());
        self.state.slots.push(Slot {
            id,
            kind,
            ordinal,
            value: SlotValue::Open(Buffer::Empty),
        });
        Ok(())
    }

    fn validate_start(&self, kind: &PartKind) -> Result<(), SafeFailure> {
        match kind {
            PartKind::NativeCall { kind, provider_call_id } if kind.is_empty() || provider_call_id.is_empty()
                || self.state.slots.iter().any(|slot| matches!(&slot.kind, PartKind::NativeCall { provider_call_id: prior, .. } if prior == provider_call_id)) => return Err(protocol("invalid_native_call")),
            PartKind::NativeResult { call, provider_call_id } => {
                let slot = &self.state.slots[self.lookup(*call)?];
                if !matches!(&slot.kind, PartKind::NativeCall { provider_call_id: expected, .. } if expected == provider_call_id)
                    || self.state.slots.iter().any(|slot| matches!(&slot.kind, PartKind::NativeResult { call: prior, .. } if prior == call)) {
                    return Err(protocol("invalid_native_result"));
                }
            }
            PartKind::PublicEncryptedReasoning { disclosure_designation, .. } if disclosure_designation.is_empty() => return Err(protocol("missing_disclosure_designation")),
            PartKind::ReasoningSummary { provenance, .. } if provenance.is_empty() => return Err(protocol("missing_reasoning_provenance")),
            PartKind::FunctionCall { name, .. } | PartKind::OutputCall { name, .. } if name.is_empty() => return Err(protocol("missing_call_name")),
            _ => (),
        }
        Ok(())
    }

    fn lookup(&self, id: PartId) -> Result<usize, SafeFailure> {
        self.index
            .get(&id)
            .copied()
            .ok_or_else(|| protocol("unknown_part_id"))
    }

    fn delta(&mut self, id: PartId, delta: &PartDelta) -> Result<(), SafeFailure> {
        let index = self.lookup(id)?;
        let slot = &mut self.state.slots[index];
        let SlotValue::Open(buffer) = &mut slot.value else {
            return Err(protocol("closed_part"));
        };
        match delta {
            PartDelta::Text(value) if text_kind(&slot.kind) => {
                append(buffer, value, Buffer::Text, |buf| {
                    if let Buffer::Text(s) = buf {
                        Some(s)
                    } else {
                        None
                    }
                })
            }
            PartDelta::Json(value) if json_kind(&slot.kind) => {
                append(buffer, value, Buffer::Json, |buf| {
                    if let Buffer::Json(s) = buf {
                        Some(s)
                    } else {
                        None
                    }
                })
            }
            PartDelta::Arguments(value) if args_kind(&slot.kind) => {
                append(buffer, value, Buffer::Arguments, |buf| {
                    if let Buffer::Arguments(s) = buf {
                        Some(s)
                    } else {
                        None
                    }
                })
            }
            PartDelta::Media(content) if matches!(slot.kind, PartKind::Media) => {
                validate_media(content, &self.state.origin)?;
                let fragment = MediaBuffer::ingest(content);
                match buffer {
                    Buffer::Empty => *buffer = Buffer::Media(Box::new(fragment)),
                    Buffer::Media(previous) if previous.content == fragment.content => {
                        let Some((previous, fragment)) =
                            previous.bytes.as_mut().zip(fragment.bytes)
                        else {
                            return Err(protocol("duplicate_media_locator"));
                        };
                        previous.extend(fragment);
                    }
                    _ => return Err(protocol("conflicting_media_metadata")),
                }
                Ok(())
            }
            PartDelta::Private(ReplayBytes(Some(bytes), None)) if private_kind(&slot.kind) => {
                match buffer {
                    Buffer::Empty => *buffer = Buffer::Private(bytes.to_vec()),
                    Buffer::Private(prior) => prior.extend_from_slice(bytes),
                    _ => return Err(protocol("mismatched_part_delta")),
                }
                Ok(())
            }
            _ => Err(protocol("mismatched_part_delta")),
        }
    }

    fn end(&mut self, id: PartId, value: Option<&PartValue>) -> Result<(), SafeFailure> {
        let index = self.lookup(id)?;
        let slot = &self.state.slots[index];
        let SlotValue::Open(buffer) = &slot.value else {
            return Err(protocol("closed_part"));
        };
        let part = self.normalize(slot, buffer, value)?;
        self.state.slots[index].value = SlotValue::Closed(Box::new(part));
        Ok(())
    }

    fn key(&self, slot: &Slot) -> CallKey {
        CallKey {
            response_id: self.state.response_id.clone(),
            ordinal: slot.ordinal.expect("call slot has an ordinal"),
        }
    }

    #[expect(
        clippy::too_many_lines,
        reason = "exhaustive mapping to canonical response variants"
    )]
    fn normalize(
        &self,
        slot: &Slot,
        buffer: &Buffer,
        value: Option<&PartValue>,
    ) -> Result<ResponsePart, SafeFailure> {
        let annotations = Annotations::new;
        let origin = || self.state.origin.clone();
        Ok(match &slot.kind {
            PartKind::Text => ResponsePart::Content(Content::Text(read_text(buffer, value)?)),
            PartKind::Speech { timing } => ResponsePart::Content(Content::Speech {
                transcript: read_text(buffer, value)?,
                timing: *timing,
            }),
            PartKind::Structured { role } => ResponsePart::Content(Content::Structured {
                role: role.clone(),
                value: read_json(buffer, value)?,
            }),
            PartKind::Media => {
                let streamed = if let Buffer::Media(media) = buffer {
                    Some(media.value(&self.state.origin)?)
                } else {
                    None
                };
                let final_value = match value {
                    Some(PartValue::Content(content)) => {
                        validate_media(content, &self.state.origin)?;
                        Some(content.clone())
                    }
                    None => None,
                    _ => return Err(protocol("mismatched_part_final")),
                };
                ResponsePart::Content(
                    agree(streamed, final_value)?.ok_or_else(|| protocol("missing_media_value"))?,
                )
            }
            PartKind::PrivateReasoning | PartKind::PrivateReasoningItem { .. } => {
                ResponsePart::PrivateReasoning(PrivateReasoningPart {
                    origin: origin(),
                    payload: read_private(buffer, value)?,
                    annotations: replay_annotations(
                        value,
                        reasoning_annotations(
                            match slot.kind {
                                PartKind::PrivateReasoningItem { item } => Some(item),
                                _ => None,
                            },
                            None,
                        ),
                    ),
                })
            }
            PartKind::ThoughtSignature { associated_parts } => {
                ResponsePart::ThoughtSignature(ThoughtSignaturePart {
                    origin: origin(),
                    associated_parts: *associated_parts,
                    signature: read_private(buffer, value)?,
                    annotations: replay_annotations(value, annotations()),
                })
            }
            PartKind::OpaqueReplayArtifact {
                kind,
                associated_parts,
            } => ResponsePart::OpaqueReplayArtifact(OpaqueReplayArtifact {
                origin: origin(),
                kind: kind.clone(),
                associated_parts: *associated_parts,
                payload: read_private(buffer, value)?,
                annotations: annotations(),
            }),
            PartKind::PublicEncryptedReasoning {
                disclosure_designation,
                item,
            } => ResponsePart::PublicEncryptedReasoning(PublicEncryptedReasoning {
                origin: origin(),
                disclosure_designation: disclosure_designation.clone(),
                encrypted_value: read_text(buffer, value)?,
                annotations: reasoning_annotations(*item, None),
            }),
            PartKind::ReasoningSummary {
                provenance,
                item,
                summary_index,
            } => ResponsePart::ReasoningSummary {
                text: read_text(buffer, value)?,
                provenance: provenance.clone(),
                annotations: reasoning_annotations(*item, *summary_index),
            },
            PartKind::FunctionCall {
                name,
                provider_call_id,
            } => ResponsePart::ToolCall(ToolCallPart {
                key: self.key(slot),
                provider_call_id: provider_call_id.clone(),
                tool_name: name.clone(),
                arguments: read_arguments(buffer, value)?,
                annotations: annotations(),
            }),
            PartKind::OutputCall {
                name,
                provider_call_id,
            } => ResponsePart::OutputCall(OutputCallPart {
                key: self.key(slot),
                provider_call_id: provider_call_id.clone(),
                output_name: name.clone(),
                arguments: read_arguments(buffer, value)?,
                annotations: annotations(),
            }),
            PartKind::NativeCall {
                kind,
                provider_call_id,
            } => ResponsePart::NativeToolCall(NativeToolCallPart {
                key: self.key(slot),
                origin: origin(),
                provider_call_id: provider_call_id.clone(),
                kind: kind.clone(),
                payload: read_json(buffer, value)?,
                annotations: annotations(),
            }),
            PartKind::NativeResult {
                call,
                provider_call_id,
            } => ResponsePart::NativeToolResult(NativeToolResultPart {
                call_key: self.key(&self.state.slots[self.lookup(*call)?]),
                origin: origin(),
                provider_call_id: provider_call_id.clone(),
                payload: read_json(buffer, value)?,
                annotations: annotations(),
            }),
        })
    }

    fn validate_complete(&self) -> Result<(), SafeFailure> {
        let calls = self.native_effects();
        if self
            .state
            .slots
            .iter()
            .any(|slot| matches!(slot.value, SlotValue::Open(_)))
        {
            return Err(protocol("unclosed_parts"));
        }
        if calls.iter().any(|call| !call.result_observed) {
            return Err(protocol("dangling_native_call"));
        }
        for (index, slot) in self.state.slots.iter().enumerate() {
            if let SlotValue::Closed(part) = &slot.value
                && let Some(range) = restricted_range(part)
                && !valid_range(range, index, self.state.slots.len())
            {
                return Err(protocol("invalid_attachment_range"));
            }
        }
        Ok(())
    }

    /// Returns complete canonical parts in emission order, independent of closing order.
    ///
    /// # Errors
    /// Rejects unclosed parts and incomplete attachment or native groups.
    pub fn complete_parts(&self) -> Result<Vec<ResponsePart>, SafeFailure> {
        self.validate_complete()?;
        Ok(self
            .state
            .slots
            .iter()
            .filter_map(|slot| match &slot.value {
                SlotValue::Closed(part) => Some(part.as_ref().clone()),
                SlotValue::Open(_) => None,
            })
            .collect())
    }

    #[must_use]
    pub fn native_effects(&self) -> Vec<NativeEffectEvidence> {
        let results: BTreeSet<_> = self
            .state
            .slots
            .iter()
            .filter_map(|slot| match (&slot.kind, &slot.value) {
                (PartKind::NativeResult { call, .. }, SlotValue::Closed(_)) => Some(*call),
                _ => None,
            })
            .collect();
        self.state
            .slots
            .iter()
            .filter_map(|slot| {
                if let PartKind::NativeCall {
                    kind,
                    provider_call_id,
                } = &slot.kind
                {
                    Some(NativeEffectEvidence {
                        key: self.key(slot),
                        kind: kind.clone(),
                        provider_call_id: provider_call_id.clone(),
                        result_observed: results.contains(&slot.id),
                    })
                } else {
                    None
                }
            })
            .collect()
    }

    pub(crate) fn is_native_part(&self, id: PartId) -> bool {
        self.index.get(&id).is_some_and(|&index| {
            matches!(
                self.state.slots[index].kind,
                PartKind::NativeCall { .. } | PartKind::NativeResult { .. }
            )
        })
    }

    /// A best-effort, independently valid prefix. Complete native pairs retain their original keys.
    #[must_use]
    pub fn interrupted_parts(&self) -> Vec<ResponsePart> {
        let mut parts: Vec<_> = self
            .state
            .slots
            .iter()
            .map(|slot| match &slot.value {
                SlotValue::Closed(part)
                    if !matches!(
                        part.as_ref(),
                        ResponsePart::ToolCall(_) | ResponsePart::OutputCall(_)
                    ) =>
                {
                    Some(part.as_ref().clone())
                }
                SlotValue::Open(buffer @ Buffer::Text(_))
                    if matches!(slot.kind, PartKind::Text | PartKind::Speech { .. }) =>
                {
                    self.normalize(slot, buffer, None).ok()
                }
                _ => None,
            })
            .collect();
        self.prune_interrupted_groups(&mut parts);
        let offsets = retained_offsets(parts.iter().map(Option::is_some));
        parts
            .into_iter()
            .flatten()
            .map(|mut part| {
                remap_range(&mut part, &offsets);
                part
            })
            .collect()
    }

    fn prune_interrupted_groups(&self, parts: &mut [Option<ResponsePart>]) {
        let slots = &self.state.slots;
        let mut groups = Groups::new(slots.len());
        let mut invalid = Vec::new();
        let mut native_calls = Vec::new();
        let mut native_results = BTreeSet::new();
        for (i, slot) in slots.iter().enumerate() {
            if parts[i].is_none() || matches!(slot.value, SlotValue::Open(_)) {
                invalid.push(i);
            }
            match slot.kind {
                PartKind::ThoughtSignature { associated_parts }
                | PartKind::OpaqueReplayArtifact {
                    associated_parts, ..
                } => {
                    if !valid_range(associated_parts, i, slots.len()) {
                        invalid.push(i);
                    }
                    for neighbor in associated_parts.start as usize
                        ..(associated_parts.end as usize).min(slots.len())
                    {
                        groups.join(i, neighbor);
                    }
                }
                PartKind::NativeCall { .. } => {
                    native_calls.push((i, slot.ordinal.expect("native call ordinal")));
                }
                PartKind::NativeResult { call, .. } => {
                    let call_index = self.index[&call];
                    groups.join(i, call_index);
                    native_results.insert(call_index);
                }
                _ => (),
            }
        }
        invalid.extend(
            native_calls
                .iter()
                .filter_map(|&(i, _)| (!native_results.contains(&i)).then_some(i)),
        );
        let roots: Vec<_> = (0..slots.len()).map(|i| groups.root(i)).collect();
        let mut invalid: BTreeSet<_> = invalid.into_iter().map(|i| roots[i]).collect();
        // Canonical prefixes require consecutive ordinals without changing call identities.
        // Dropping a pair after a gap may also invalidate a group containing an earlier pair.
        loop {
            let count = invalid.len();
            let first_gap =
                native_calls
                    .iter()
                    .enumerate()
                    .position(|(expected, &(i, ordinal))| {
                        ordinal as usize != expected || invalid.contains(&roots[i])
                    });
            if let Some(gap) = first_gap {
                invalid.extend(native_calls[gap..].iter().map(|&(i, _)| roots[i]));
            }
            if invalid.len() == count {
                break;
            }
        }
        for (part, root) in parts.iter_mut().zip(roots) {
            if part.as_ref().and_then(restricted_origin).is_some() && invalid.contains(&root) {
                *part = None;
            }
        }
    }
}

fn compatible_buffer(kind: &PartKind, buffer: &Buffer, origin: &ProviderOrigin) -> bool {
    match buffer {
        Buffer::Empty => true,
        Buffer::Text(_) => text_kind(kind),
        Buffer::Json(_) => json_kind(kind),
        Buffer::Arguments(_) => args_kind(kind),
        Buffer::Private(_) => private_kind(kind),
        Buffer::Media(media) => matches!(kind, PartKind::Media) && media.value(origin).is_ok(),
    }
}

fn checkpoint_value(part: &ResponsePart) -> Result<Option<PartValue>, SafeFailure> {
    let arguments = |args: &Option<CallArguments>| {
        args.as_ref().map(|arg| {
            PartValue::Arguments(match arg {
                CallArguments::Json(value) => value.to_string(),
                CallArguments::InvalidRaw(raw) => raw.clone(),
            })
        })
    };
    let private = |value: &BytesValue, annotations: &Annotations| match value {
        BytesValue::Inline(bytes) => Ok(PartValue::Private(ReplayBytes(
            Some(bytes.clone()),
            annotations.get(REPLAY_BINDING).cloned(),
        ))),
        BytesValue::Ref(_) => Err(protocol("invalid_assembler_state")),
    };
    let value = match part {
        ResponsePart::Content(
            Content::Text(text)
            | Content::Speech {
                transcript: text, ..
            },
        )
        | ResponsePart::ReasoningSummary { text, .. } => PartValue::Text(text.clone()),
        ResponsePart::Content(Content::Structured { value, .. }) => PartValue::Json(value.clone()),
        ResponsePart::Content(media) => PartValue::Content(media.clone()),
        ResponsePart::PrivateReasoning(part) => private(&part.payload, &part.annotations)?,
        ResponsePart::ThoughtSignature(part) => private(&part.signature, &part.annotations)?,
        ResponsePart::OpaqueReplayArtifact(part) => private(&part.payload, &part.annotations)?,
        ResponsePart::PublicEncryptedReasoning(part) => {
            PartValue::Text(part.encrypted_value.clone())
        }
        ResponsePart::ToolCall(part) => return Ok(arguments(&part.arguments)),
        ResponsePart::OutputCall(part) => return Ok(arguments(&part.arguments)),
        ResponsePart::NativeToolCall(part) => PartValue::Json(part.payload.clone()),
        ResponsePart::NativeToolResult(part) => PartValue::Json(part.payload.clone()),
    };
    Ok(Some(value))
}

fn valid_range(range: PartRange, index: usize, len: usize) -> bool {
    let range = range.start as usize..range.end as usize;
    !range.is_empty() && range.end <= len && !range.contains(&index)
}

fn reasoning_annotations(item: Option<u32>, summary: Option<u32>) -> Annotations {
    let mut annotations = Annotations::new();
    if let Some(item) = item {
        annotations.insert(super::REASONING_ITEM.into(), item.into());
    }
    if let Some(index) = summary {
        annotations.insert(super::REASONING_SUMMARY_INDEX.into(), index.into());
    }
    annotations
}

const fn text_kind(kind: &PartKind) -> bool {
    matches!(
        kind,
        PartKind::Text
            | PartKind::Speech { .. }
            | PartKind::PublicEncryptedReasoning { .. }
            | PartKind::ReasoningSummary { .. }
    )
}
const fn json_kind(kind: &PartKind) -> bool {
    matches!(
        kind,
        PartKind::Structured { .. } | PartKind::NativeCall { .. } | PartKind::NativeResult { .. }
    )
}
const fn args_kind(kind: &PartKind) -> bool {
    matches!(
        kind,
        PartKind::FunctionCall { .. } | PartKind::OutputCall { .. }
    )
}
const fn private_kind(kind: &PartKind) -> bool {
    matches!(
        kind,
        PartKind::PrivateReasoning
            | PartKind::PrivateReasoningItem { .. }
            | PartKind::ThoughtSignature { .. }
            | PartKind::OpaqueReplayArtifact { .. }
    )
}

fn append(
    buffer: &mut Buffer,
    value: &str,
    start: impl FnOnce(String) -> Buffer,
    get: impl FnOnce(&mut Buffer) -> Option<&mut String>,
) -> Result<(), SafeFailure> {
    if matches!(buffer, Buffer::Empty) {
        *buffer = start(value.to_owned());
    } else {
        get(buffer)
            .ok_or_else(|| protocol("mismatched_part_delta"))?
            .push_str(value);
    }
    Ok(())
}

fn agree<T: PartialEq>(
    streamed: Option<T>,
    final_value: Option<T>,
) -> Result<Option<T>, SafeFailure> {
    if streamed
        .as_ref()
        .zip(final_value.as_ref())
        .is_some_and(|(a, b)| a != b)
    {
        return Err(protocol("conflicting_part_final"));
    }
    Ok(final_value.or(streamed))
}

fn read_text(buffer: &Buffer, value: Option<&PartValue>) -> Result<String, SafeFailure> {
    let streamed = if let Buffer::Text(value) = buffer {
        Some(value.as_str())
    } else {
        None
    };
    let final_value = match value {
        Some(PartValue::Text(value)) => Some(value.as_str()),
        None => None,
        _ => return Err(protocol("mismatched_part_final")),
    };
    Ok(agree(streamed, final_value)?.unwrap_or_default().to_owned())
}

fn read_json(buffer: &Buffer, value: Option<&PartValue>) -> Result<Value, SafeFailure> {
    let streamed = if let Buffer::Json(value) = buffer {
        Some(serde_json::from_str(value).map_err(|_| protocol("invalid_structured_part"))?)
    } else {
        None
    };
    let final_value = match value {
        Some(PartValue::Json(value)) => Some(value.clone()),
        None => None,
        _ => return Err(protocol("mismatched_part_final")),
    };
    agree(streamed, final_value)?.ok_or_else(|| protocol("missing_structured_value"))
}

fn read_arguments(
    buffer: &Buffer,
    value: Option<&PartValue>,
) -> Result<Option<CallArguments>, SafeFailure> {
    let streamed = if let Buffer::Arguments(value) = buffer {
        Some(value.as_str())
    } else {
        None
    };
    let final_value = match value {
        Some(PartValue::Arguments(value)) => Some(value.as_str()),
        None => None,
        _ => return Err(protocol("mismatched_part_final")),
    };
    Ok(agree(streamed, final_value)?.map(|raw| {
        serde_json::from_str(raw).map_or_else(
            |_| CallArguments::InvalidRaw(raw.to_owned()),
            CallArguments::Json,
        )
    }))
}

fn replay_annotations(value: Option<&PartValue>, mut annotations: Annotations) -> Annotations {
    if let Some(PartValue::Private(ReplayBytes(_, Some(binding)))) = value {
        annotations.insert(REPLAY_BINDING.into(), binding.clone());
    }
    annotations
}

fn read_private(buffer: &Buffer, value: Option<&PartValue>) -> Result<BytesValue, SafeFailure> {
    let streamed = if let Buffer::Private(value) = buffer {
        Some(value.as_slice())
    } else {
        None
    };
    let final_value = match value {
        Some(PartValue::Private(ReplayBytes(Some(value), _))) => Some(value.as_ref()),
        None => None,
        _ => return Err(protocol("mismatched_part_final")),
    };
    Ok(BytesValue::Inline(Bytes::copy_from_slice(
        agree(streamed, final_value)?.unwrap_or_default(),
    )))
}

fn inline_media(value: &mut Content) -> Option<&mut Bytes> {
    match value {
        Content::Image { source, .. }
        | Content::Audio { source, .. }
        | Content::Video { source, .. }
        | Content::Document { source, .. } => {
            if let MediaSource::Bytes(BytesValue::Inline(bytes)) = source {
                Some(bytes)
            } else {
                None
            }
        }
        _ => None,
    }
}

fn validate_media(value: &Content, origin: &ProviderOrigin) -> Result<(), SafeFailure> {
    match value {
        Content::Image { source, .. }
        | Content::Audio { source, .. }
        | Content::Video { source, .. }
        | Content::Document { source, .. }
            if !matches!(source, MediaSource::Bytes(BytesValue::Ref(_))) =>
        {
            Ok(())
        }
        Content::ProviderFile { origin: issuer, .. } if issuer.is_compatible_with(origin) => Ok(()),
        _ => Err(protocol("invalid_media_value")),
    }
}

pub(crate) fn protocol(code: &str) -> SafeFailure {
    failure(
        ErrorKind::ModelOrTransport,
        code,
        "Invalid or incomplete Model stream.",
    )
}
