use std::collections::BTreeMap;

use bytes::Bytes;
use owlagent_core::{
    CallKey, PartRange, RawUsageReport, ResponseId, SafeFailure, SubsetInclusion, Usage,
    UsageAccumulator, UsageAccumulatorState, UsageCounter, UsageUpdate, UsageUpdateMode,
};
use serde_json::{Value, json};

use crate::{
    DispatchRequest, FinishReason, NativeEffectEvidence, PartDelta, PartId, PartKind, PartValue,
    ProviderEvent, ProviderMetadataUpdate, ReplayBytes, SuspensionRequirements, stream::protocol,
};

use super::super::{
    generate::{
        Decoder, Events, JsonAnswer, Parts, count, identity, metadata, optional_text,
        price_context, terminal, text,
    },
    output::OutputKinds,
};
use super::{PublicEncryptedBlock, lower::group_binding};

pub(super) struct MessagesDecoder {
    phase: Phase,
    next_block: usize,
    active: Option<Block>,
    parts: Parts,
    output: OutputKinds,
    answer: Option<JsonAnswer>,
    unsigned_thinking: bool,
    private: Vec<PrivateBlock>,
    public_encrypted: Option<PublicEncryptedBlock>,
    response: ResponseId,
    call_ordinal: u32,
    observed_native: BTreeMap<String, NativeEffectEvidence>,
    native_parts: BTreeMap<String, PartId>,
    usage: Usage,
    usage_position: u64,
    missing_cache_write: bool,
    baseline: UsageAccumulatorState,
    message_id: String,
    container: Option<String>,
    replay_blocks: Vec<Value>,
    block_json: String,
    replay_safe: bool,
    checkpoint_limit: usize,
}

#[derive(Default)]
enum Phase {
    #[default]
    Start,
    Content,
    Delta(Stop),
    Done,
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum Stop {
    Finish(FinishReason),
    Pause,
}

#[derive(serde::Serialize, serde::Deserialize)]
pub(super) struct PausedTurn {
    pub(super) blocks: Vec<Value>,
    pub(super) container: Option<String>,
    answer: Option<JsonAnswer>,
}

impl PausedTurn {
    pub(super) fn load(
        requirements: &SuspensionRequirements,
        limit: usize,
    ) -> Result<Self, SafeFailure> {
        let invalid = || protocol("anthropic_invalid_pause_state");
        if requirements.continuation.len() > limit || requirements.predecessor.is_empty() {
            return Err(invalid());
        }
        let state: Self =
            serde_json::from_str(&requirements.continuation).map_err(|_| invalid())?;
        if state.blocks.is_empty()
            || state.blocks.iter().any(|block| !block.is_object())
            || state
                .container
                .as_deref()
                .is_some_and(|id| !valid_container(id))
        {
            return Err(invalid());
        }
        Ok(state)
    }
}

fn valid_container(id: &str) -> bool {
    !id.is_empty() && id.len() <= 512 && id.bytes().all(|byte| byte.is_ascii_graphic())
}

struct PrivateBlock {
    index: usize,
    value: Value,
    deltas: Vec<String>,
}

enum Block {
    Text(PartId),
    Answer,
    Tool {
        part: PartId,
        input: Value,
        incremental: bool,
    },
    Thinking {
        initial: String,
        deltas: Vec<String>,
        signature: String,
    },
    Redacted(String),
    Native {
        part: PartId,
        value: Value,
        arguments: String,
    },
    ClosedValue,
}

impl MessagesDecoder {
    pub(super) fn new(
        dispatch: &DispatchRequest,
        public_encrypted: Option<PublicEncryptedBlock>,
        paused: Option<PausedTurn>,
        checkpoint_limit: usize,
    ) -> Result<Self, SafeFailure> {
        let mut decoder = Self {
            phase: Phase::Start,
            next_block: 0,
            active: None,
            parts: Parts::default(),
            private: Vec::new(),
            output: OutputKinds::new(dispatch.prepared.output()),
            answer: JsonAnswer::new(dispatch.prepared.output()),
            unsigned_thinking: false,
            public_encrypted,
            response: dispatch.binding.response.clone(),
            call_ordinal: 0,
            observed_native: BTreeMap::new(),
            native_parts: BTreeMap::new(),
            usage: Usage::default(),
            usage_position: 0,
            missing_cache_write: false,
            baseline: UsageAccumulatorState::default(),
            message_id: String::new(),
            container: None,
            replay_blocks: Vec::new(),
            block_json: String::new(),
            replay_safe: true,
            checkpoint_limit,
        };
        if let (Some(paused), Some(suspension)) = (paused, &dispatch.continuation) {
            let invalid = || protocol("anthropic_invalid_pause_state");
            let assembler = suspension.assembler();
            decoder.parts = Parts::at(assembler.next_part_id().ok_or_else(invalid)?);
            decoder.call_ordinal = assembler.next_call_ordinal().ok_or_else(invalid)?;
            decoder.native_parts = assembler.native_call_parts();
            decoder.observed_native = suspension
                .native_effects
                .iter()
                .cloned()
                .map(|effect| (effect.provider_call_id.clone(), effect))
                .collect();
            decoder.baseline = suspension.usage().clone();
            decoder.usage_position = decoder.baseline.last_position.unwrap_or_default();
            decoder.replay_blocks = paused.blocks;
            decoder.container = paused.container;
            decoder.answer = paused.answer;
        }
        Ok(decoder)
    }

    fn pause(&mut self, events: &mut Events) -> Result<(), SafeFailure> {
        if self.replay_blocks.is_empty() || !self.replay_safe {
            return Err(protocol("anthropic_invalid_pause_state"));
        }
        let continuation = serde_json::to_string(&PausedTurn {
            blocks: std::mem::take(&mut self.replay_blocks),
            container: self.container.take(),
            answer: self.answer.take(),
        })
        .map_err(|_| protocol("anthropic_invalid_pause_state"))?;
        if continuation.len() > self.checkpoint_limit {
            return Err(protocol("anthropic_pause_size_limit"));
        }
        events.push_back(ProviderEvent::Suspended(SuspensionRequirements {
            predecessor: self.message_id.clone(),
            continuation,
        }));
        Ok(())
    }

    fn replay_delta(&mut self, value: &Value) -> Result<(), SafeFailure> {
        let block = self
            .replay_blocks
            .last_mut()
            .ok_or_else(|| protocol("anthropic_block_out_of_order"))?;
        let key = match identity(value, "type")? {
            "input_json_delta" => {
                self.block_json.push_str(text(value, "partial_json")?);
                return Ok(());
            }
            "text_delta" => "text",
            "thinking_delta" => "thinking",
            "signature_delta" => "signature",
            "citations_delta" => {
                if block["citations"].is_null() {
                    block["citations"] = json!([]);
                }
                block["citations"]
                    .as_array_mut()
                    .ok_or_else(|| protocol("anthropic_invalid_citation"))?
                    .push(value["citation"].clone());
                return Ok(());
            }
            _ => return Ok(()),
        };
        let mut accumulated = block[key].as_str().unwrap_or_default().to_owned();
        accumulated.push_str(text(value, key)?);
        block[key] = json!(accumulated);
        Ok(())
    }

    fn usage(&mut self, usage: &Value) -> Result<RawUsageReport, SafeFailure> {
        if !usage.is_object() {
            return Err(protocol("provider_invalid_usage"));
        }
        let mut next = self.usage;
        next.input_tokens = count(usage, "input_tokens")?.or(next.input_tokens);
        next.output_tokens = count(usage, "output_tokens")?.or(next.output_tokens);
        next.cache_read_tokens =
            count(usage, "cache_read_input_tokens")?.or(next.cache_read_tokens);
        next.cache_write_tokens =
            count(usage, "cache_creation_input_tokens")?.or(next.cache_write_tokens);
        let cache = &usage["cache_creation"];
        if !cache.is_null() && !cache.is_object() {
            return Err(protocol("provider_invalid_usage"));
        }
        next.cache_write_5m_tokens =
            count(cache, "ephemeral_5m_input_tokens")?.or(next.cache_write_5m_tokens);
        next.cache_write_1h_tokens =
            count(cache, "ephemeral_1h_input_tokens")?.or(next.cache_write_1h_tokens);
        next.reasoning_tokens =
            count(&usage["output_tokens_details"], "thinking_tokens")?.or(next.reasoning_tokens);
        self.missing_cache_write |= usage["cache_creation"].as_object().is_some_and(|details| {
            details
                .values()
                .any(|value| value.as_u64().is_some_and(|n| n > 0))
        });
        self.usage = next;
        let mut report = RawUsageReport {
            counts: next,
            ..RawUsageReport::default()
        };
        // A known split can supply the missing aggregate. A partial split indicates an
        // excluded write count whose full size remains unknown.
        if self.missing_cache_write
            || (next.cache_write_5m_tokens.is_some() && next.cache_write_1h_tokens.is_some())
        {
            report
                .inclusion
                .insert(UsageCounter::CacheWrite, SubsetInclusion::Excluded);
        }
        for (counter, inclusion) in [
            (UsageCounter::CacheRead, SubsetInclusion::Excluded),
            (UsageCounter::CacheWrite, SubsetInclusion::Excluded),
            (UsageCounter::Reasoning, SubsetInclusion::Inclusive),
        ] {
            if next.count(counter).is_some() {
                report.inclusion.insert(counter, inclusion);
            }
        }
        Ok(report)
    }

    fn observe_block(&mut self, block: &Value, native: &mut Vec<NativeEffectEvidence>) {
        let kind = block["type"].as_str().unwrap_or_default();
        match kind {
            "tool_use" => self.call_ordinal += 1,
            "server_tool_use" => {
                if let Ok(id) = identity(block, "id")
                    && let Ok(name) = identity(block, "name")
                    && !self.observed_native.contains_key(id)
                {
                    let evidence = NativeEffectEvidence {
                        key: CallKey {
                            response_id: self.response.clone(),
                            ordinal: self.call_ordinal,
                        },
                        provider_call_id: id.into(),
                        kind: name.into(),
                        result_observed: false,
                    };
                    self.observed_native.insert(id.into(), evidence.clone());
                    native.push(evidence);
                }
                self.call_ordinal += 1;
            }
            kind if kind.ends_with("_tool_result") => {
                if let Ok(id) = identity(block, "tool_use_id")
                    && let Some(evidence) = self.observed_native.get_mut(id)
                {
                    evidence.result_observed = true;
                    native.push(evidence.clone());
                }
            }
            _ => (),
        }
    }

    fn begin_block<'a>(
        &mut self,
        index: usize,
        value: &'a Value,
        events: &mut Events,
    ) -> Result<&'a str, SafeFailure> {
        if !matches!(self.phase, Phase::Content)
            || index != self.next_block
            || self.active.is_some()
        {
            return Err(protocol("anthropic_block_out_of_order"));
        }
        if self.unsigned_thinking {
            return Err(protocol("anthropic_thinking_missing_signature"));
        }
        let kind = identity(value, "type")?;
        if kind != "text"
            && let Some(answer) = &mut self.answer
        {
            answer.cut(&mut self.parts, events);
        }
        if !matches!(kind, "thinking" | "redacted_thinking") {
            self.flush_private(events)?;
        }
        Ok(kind)
    }

    fn start(
        &mut self,
        index: usize,
        value: &Value,
        events: &mut Events,
    ) -> Result<(), SafeFailure> {
        let kind = self.begin_block(index, value, events)?;
        let block = match kind {
            "text" if self.answer.is_some() => {
                self.answer.as_mut().expect("answer mode").push(
                    text(value, "text")?,
                    &mut self.parts,
                    events,
                );
                Block::Answer
            }
            "text" => {
                let initial = text(value, "text")?;
                let id = self.parts.start(PartKind::Text, events);
                if !initial.is_empty() {
                    delta(events, id, PartDelta::Text(initial.into()));
                }
                Block::Text(id)
            }
            "tool_use" => {
                let input = &value["input"];
                if !input.is_object() {
                    return Err(protocol("anthropic_invalid_tool_input"));
                }
                let kind = self
                    .output
                    .call(identity(value, "name")?, Some(identity(value, "id")?));
                let part = self.parts.start(kind, events);
                Block::Tool {
                    part,
                    input: input.clone(),
                    incremental: false,
                }
            }
            "thinking" => Block::Thinking {
                initial: text(value, "thinking")?.into(),
                deltas: Vec::new(),
                signature: optional_text(value, "signature")?
                    .unwrap_or_default()
                    .into(),
            },
            "redacted_thinking" => Block::Redacted(identity(value, "data")?.into()),
            "server_tool_use" => {
                let id = identity(value, "id")?;
                let kind = identity(value, "name")?;
                if !value["input"].is_object() || self.native_parts.contains_key(id) {
                    return Err(protocol("anthropic_invalid_native_call"));
                }
                let part = self.parts.start(
                    PartKind::NativeCall {
                        kind: kind.into(),
                        provider_call_id: id.into(),
                    },
                    events,
                );
                self.native_parts.insert(id.into(), part);
                Block::Native {
                    part,
                    value: value.clone(),
                    arguments: String::new(),
                }
            }
            "web_search_tool_result" => {
                // Search results carry private encrypted content. Keep only the evidence
                // recorded before decoding content until private replay is supported.
                return Err(protocol("anthropic_web_search_result_unsupported"));
            }
            kind if kind.ends_with("_tool_result") => {
                let id = identity(value, "tool_use_id")?;
                let &call = self
                    .native_parts
                    .get(id)
                    .ok_or_else(|| protocol("anthropic_orphan_native_result"))?;
                self.parts.complete(
                    PartKind::NativeResult {
                        call,
                        provider_call_id: id.into(),
                    },
                    PartValue::Json(value.clone()),
                    events,
                );
                Block::ClosedValue
            }
            _ => return Err(protocol("anthropic_unsupported_content_block")),
        };
        self.replay_safe &= !matches!(block, Block::Tool { .. });
        self.replay_blocks.push(value.clone());
        self.active = Some(block);
        Ok(())
    }

    fn delta(
        &mut self,
        index: usize,
        value: &Value,
        events: &mut Events,
    ) -> Result<(), SafeFailure> {
        if index != self.next_block {
            return Err(protocol("anthropic_block_out_of_order"));
        }
        let active = self
            .active
            .as_mut()
            .ok_or_else(|| protocol("anthropic_block_out_of_order"))?;
        match (active, identity(value, "type")?) {
            (Block::Text(id), "text_delta") => {
                delta(events, *id, PartDelta::Text(text(value, "text")?.into()));
            }
            (Block::Answer, "text_delta") => {
                self.answer.as_mut().expect("answer mode").push(
                    text(value, "text")?,
                    &mut self.parts,
                    events,
                );
            }
            (Block::Text(_) | Block::Answer, "citations_delta") => (),
            (
                Block::Tool {
                    part,
                    input,
                    incremental,
                },
                "input_json_delta",
            ) => {
                if input.as_object().is_some_and(|input| !input.is_empty()) {
                    return Err(protocol("anthropic_conflicting_tool_input"));
                }
                *incremental = true;
                delta(
                    events,
                    *part,
                    PartDelta::Arguments(text(value, "partial_json")?.into()),
                );
            }
            (
                Block::Native {
                    value: base,
                    arguments,
                    ..
                },
                "input_json_delta",
            ) => {
                if base["input"]
                    .as_object()
                    .is_some_and(|input| !input.is_empty())
                {
                    return Err(protocol("anthropic_conflicting_tool_input"));
                }
                arguments.push_str(text(value, "partial_json")?);
            }
            (
                Block::Thinking {
                    deltas, signature, ..
                },
                "thinking_delta",
            ) if signature.is_empty() => deltas.push(text(value, "thinking")?.into()),
            (Block::Thinking { signature, .. }, "signature_delta") => {
                signature.push_str(text(value, "signature")?);
            }
            _ => return Err(protocol("anthropic_mismatched_content_delta")),
        }
        self.replay_delta(value)
    }

    fn stop(&mut self, index: usize, events: &mut Events) -> Result<(), SafeFailure> {
        if index != self.next_block {
            return Err(protocol("anthropic_block_out_of_order"));
        }
        let part = self
            .active
            .take()
            .ok_or_else(|| protocol("anthropic_block_out_of_order"))?;
        self.next_block += 1;
        if !self.block_json.is_empty() {
            let raw = std::mem::take(&mut self.block_json);
            if let Ok(Value::Object(input)) = serde_json::from_str(&raw) {
                self.replay_blocks.last_mut().expect("started block")["input"] =
                    Value::Object(input);
            } else {
                self.replay_safe = false;
            }
        }
        match part {
            Block::Text(id) => end(events, id, None),
            Block::Tool {
                part,
                input,
                incremental,
            } => end(
                events,
                part,
                (!incremental).then(|| PartValue::Arguments(input.to_string())),
            ),
            Block::Thinking {
                initial,
                deltas,
                signature,
            } => {
                if signature.is_empty() {
                    self.unsigned_thinking = true;
                    return Ok(());
                }
                let thinking = std::iter::once(initial.as_str())
                    .chain(deltas.iter().map(String::as_str))
                    .collect::<String>();
                let mut all_deltas = vec![initial];
                all_deltas.extend(deltas);
                self.private.push(PrivateBlock {
                    index,
                    value: json!({"type":"thinking", "thinking":thinking, "signature":signature}),
                    deltas: all_deltas,
                });
            }
            Block::Redacted(data) => self.private.push(PrivateBlock {
                index,
                value: json!({"type":"redacted_thinking", "data":data}),
                deltas: Vec::new(),
            }),
            Block::Native {
                part,
                mut value,
                arguments,
            } => {
                if !arguments.is_empty() {
                    value["input"] = serde_json::from_str::<Value>(&arguments)
                        .ok()
                        .filter(Value::is_object)
                        .ok_or_else(|| protocol("anthropic_invalid_native_call"))?;
                }
                end(events, part, Some(PartValue::Json(value)));
            }
            Block::Answer | Block::ClosedValue => (),
        }
        Ok(())
    }

    fn flush_private(&mut self, events: &mut Events) -> Result<(), SafeFailure> {
        let Some(first) = self.private.first() else {
            return Ok(());
        };
        let digest = group_binding(
            first.index,
            &self
                .private
                .iter()
                .map(|item| item.value.clone())
                .collect::<Vec<_>>(),
        )?;
        for item in self.private.drain(..) {
            if item.value["type"] == "thinking" {
                let id = self.parts.start(PartKind::PrivateReasoning, events);
                for piece in item.deltas {
                    delta(
                        events,
                        id,
                        PartDelta::Private(ReplayBytes::new(Bytes::from(piece))),
                    );
                }
                end(
                    events,
                    id,
                    Some(replay(
                        text(&item.value, "thinking")?,
                        json!({"kind":"thinking", "group":digest}),
                    )),
                );
                self.parts.complete(
                    PartKind::ThoughtSignature {
                        associated_parts: PartRange {
                            start: id,
                            end: id + 1,
                        },
                    },
                    replay(text(&item.value, "signature")?, json!({"group":digest})),
                    events,
                );
            } else {
                let data = text(&item.value, "data")?;
                if let Some(grant) = self
                    .public_encrypted
                    .as_ref()
                    .filter(|grant| grant.value == data)
                {
                    self.parts.complete(
                        PartKind::PublicEncryptedReasoning {
                            disclosure_designation: grant.designation.clone(),
                            item: None,
                        },
                        PartValue::Text(data.into()),
                        events,
                    );
                } else {
                    self.parts.complete(
                        PartKind::PrivateReasoning,
                        replay(data, json!({"kind":"redacted", "group":digest})),
                        events,
                    );
                }
            }
        }
        Ok(())
    }
}

impl Decoder for MessagesDecoder {
    fn evidence(&mut self, value: &Value, events: &mut Events) -> Result<(), SafeFailure> {
        if !matches!(
            value["type"].as_str(),
            Some(
                "message_start"
                    | "message_delta"
                    | "message_stop"
                    | "content_block_start"
                    | "content_block_delta"
                    | "content_block_stop"
                    | "error"
            )
        ) {
            return Ok(());
        }
        let mut native = Vec::new();
        if let Some(blocks) = value["message"]["content"].as_array() {
            for block in blocks {
                self.observe_block(block, &mut native);
            }
        }
        if value["content_block"].is_object() {
            self.observe_block(&value["content_block"], &mut native);
        }
        let mut usage = None;
        let mut invalid = None;
        for report in [&value["message"]["usage"], &value["usage"]] {
            if !report.is_null() {
                match self.usage(report) {
                    Ok(report) => usage = Some(report),
                    Err(failure) => invalid = Some(failure),
                }
            }
        }
        let observed = |key| {
            value["usage"][key]
                .as_str()
                .or_else(|| value["message"]["usage"][key].as_str())
        };
        let update = ProviderMetadataUpdate {
            served_id: value["message"]["model"].as_str().map(str::to_owned),
            provider_response_id: value["message"]["id"].as_str().map(str::to_owned),
            price_context: price_context(
                observed("service_tier"),
                observed("speed"),
                observed("processing"),
            ),
        };
        let usage = usage
            .map(|report| -> Result<_, SafeFailure> {
                let usage = report.normalize();
                if self.baseline.last_position.is_none() {
                    return Ok(usage);
                }
                let mut accumulator = UsageAccumulator::from_state(self.baseline.clone())
                    .map_err(|_| protocol("anthropic_invalid_pause_usage"))?;
                accumulator
                    .apply(UsageUpdate {
                        position: self
                            .usage_position
                            .checked_add(1)
                            .ok_or_else(|| protocol("provider_invalid_usage"))?,
                        mode: UsageUpdateMode::Incremental,
                        usage,
                    })
                    .map_err(|_| protocol("provider_invalid_usage"))?;
                Ok(accumulator.usage().clone())
            })
            .transpose()?;
        metadata(events, update, usage, &mut self.usage_position, native);
        invalid.map_or(Ok(()), Err)
    }

    fn frame(
        &mut self,
        event: Option<&str>,
        value: &Value,
        events: &mut Events,
    ) -> Result<(), SafeFailure> {
        let kind = identity(value, "type")?;
        if event.is_some_and(|event| event != kind) {
            return Err(protocol("anthropic_conflicting_event_type"));
        }
        match kind {
            "ping" => (),
            "error" => return Err(protocol("anthropic_stream_error")),
            "message_start" if matches!(self.phase, Phase::Start) => {
                let message = &value["message"];
                identity(message, "id")?.clone_into(&mut self.message_id);
                if !message["container"].is_null() {
                    let id = identity(&message["container"], "id")?;
                    if !valid_container(id)
                        || self
                            .container
                            .as_deref()
                            .is_some_and(|previous| previous != id)
                    {
                        return Err(protocol("anthropic_conflicting_container"));
                    }
                    self.container = Some(id.to_owned());
                }
                if optional_text(message, "role")?.is_some_and(|role| role != "assistant") {
                    return Err(protocol("anthropic_invalid_message_start"));
                }
                self.phase = Phase::Content;
                if let Some(blocks) = message["content"].as_array() {
                    for (index, block) in blocks.iter().enumerate() {
                        self.start(index, block, events)?;
                        self.stop(index, events)?;
                    }
                } else if !message["content"].is_null() {
                    return Err(protocol("anthropic_invalid_message_start"));
                }
            }
            "content_block_start" => self.start(index(value)?, &value["content_block"], events)?,
            "content_block_delta" => self.delta(index(value)?, &value["delta"], events)?,
            "content_block_stop" => self.stop(index(value)?, events)?,
            "message_delta" if matches!(self.phase, Phase::Content | Phase::Delta(_)) => {
                let reason = optional_text(&value["delta"], "stop_reason")?
                    .map(finish)
                    .transpose()?;
                if self.active.is_some() {
                    if reason == Some(Stop::Finish(FinishReason::OutputLimit))
                        && matches!(&self.active, Some(Block::Thinking { signature, .. }) if signature.is_empty())
                    {
                        self.stop(self.next_block, events)?;
                    } else {
                        return Err(protocol("anthropic_event_out_of_order"));
                    }
                }
                self.flush_private(events)?;
                if let Some(reason) = reason {
                    if self.unsigned_thinking && reason != Stop::Finish(FinishReason::OutputLimit) {
                        return Err(protocol("anthropic_thinking_missing_signature"));
                    }
                    if matches!(self.phase, Phase::Delta(previous) if previous != reason) {
                        return Err(protocol("anthropic_conflicting_stop_reason"));
                    }
                    self.phase = Phase::Delta(reason);
                }
            }
            "message_stop" => {
                let Phase::Delta(reason) = self.phase else {
                    return Err(protocol("anthropic_missing_stop_reason"));
                };
                self.phase = Phase::Done;
                match reason {
                    Stop::Pause => self.pause(events)?,
                    Stop::Finish(reason) => {
                        if let Some(answer) = &mut self.answer {
                            answer.finish(reason, &mut self.parts, events)?;
                        }
                        terminal(events, reason);
                    }
                }
            }
            "message_start" | "message_delta" => {
                return Err(protocol("anthropic_event_out_of_order"));
            }
            _ if ["message", "content_block", "delta", "usage", "error"]
                .into_iter()
                .any(|field| !value[field].is_null()) =>
            {
                return Err(protocol("anthropic_event_out_of_order"));
            }
            _ => (),
        }
        Ok(())
    }

    fn eof(&mut self, _: &mut Events) -> Result<(), SafeFailure> {
        Err(protocol("anthropic_missing_message_stop"))
    }
}

fn index(value: &Value) -> Result<usize, SafeFailure> {
    value["index"]
        .as_u64()
        .and_then(|index| usize::try_from(index).ok())
        .ok_or_else(|| protocol("anthropic_invalid_content_index"))
}

fn delta(events: &mut Events, id: PartId, delta: PartDelta) {
    events.push_back(ProviderEvent::PartDelta { id, delta });
}

fn end(events: &mut Events, id: PartId, value: Option<PartValue>) {
    events.push_back(ProviderEvent::PartEnd { id, value });
}

fn replay(bytes: &str, binding: Value) -> PartValue {
    PartValue::Private(ReplayBytes::with_binding(
        Bytes::copy_from_slice(bytes.as_bytes()),
        binding,
    ))
}

fn finish(reason: &str) -> Result<Stop, SafeFailure> {
    Ok(Stop::Finish(match reason {
        "end_turn" | "stop_sequence" => FinishReason::Stop,
        "tool_use" => FinishReason::ToolRequest,
        "max_tokens" => FinishReason::OutputLimit,
        "model_context_window_exceeded" | "context_limit" => FinishReason::ContextExhausted,
        "refusal" => FinishReason::Filtered,
        "pause_turn" => return Ok(Stop::Pause),
        _ => return Err(protocol("anthropic_unknown_stop_reason")),
    }))
}
