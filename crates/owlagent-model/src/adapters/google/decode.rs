use std::collections::{BTreeMap, BTreeSet, VecDeque};

use base64::{
    Engine as _,
    engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD},
};
use bytes::Bytes;
use owlagent_core::{
    BytesValue, CallKey, Content, MediaSource, PartRange, RawUsageReport, RequestUsage, ResponseId,
    SafeFailure, ServiceTier, SubsetInclusion, Usage, UsageCounter, UsageIssue, UsageIssueKind,
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::{
    DispatchRequest, FinishReason, NativeEffectEvidence, PartId, PartKind, PartValue,
    ProviderEvent, ProviderMetadataUpdate, ReplayBytes, stream::protocol,
};

use super::super::{
    generate::{
        Decoder, Events, JsonAnswer, Parts, count, identity, metadata, optional_text, terminal,
        text,
    },
    output::OutputKinds,
};
use super::lower::{AnswerFragment, answer_binding, media_class, signature_binding};

pub(super) struct GoogleDecoder {
    parts: Parts,
    wire_part: usize,
    replay_slot: usize,
    output: OutputKinds,
    answer: Option<JsonAnswer>,
    answer_fragments: Vec<AnswerFragment>,
    vertex: bool,
    finish: Option<Result<FinishReason, &'static str>>,
    local_call: bool,
    thought: bool,
    response_id: Option<String>,
    function_ids: BTreeSet<String>,
    response: ResponseId,
    ordinal: u32,
    observed_code: VecDeque<NativeEffectEvidence>,
    code: VecDeque<(PartId, String)>,
    code_count: u32,
    observed_code_count: u32,
    usage: GoogleUsage,
    usage_position: u64,
    native_metadata: BTreeMap<&'static str, Value>,
}

impl GoogleDecoder {
    pub(super) fn new(dispatch: &DispatchRequest, vertex: bool) -> Self {
        Self {
            parts: Parts::default(),
            wire_part: 0,
            replay_slot: 0,
            output: OutputKinds::new(dispatch.prepared.output()),
            answer: JsonAnswer::new(dispatch.prepared.output()),
            answer_fragments: Vec::new(),
            vertex,
            finish: None,
            local_call: false,
            thought: false,
            response_id: None,
            function_ids: BTreeSet::new(),
            response: dispatch.binding.response.clone(),
            ordinal: 0,
            observed_code: VecDeque::new(),
            code: VecDeque::new(),
            code_count: 0,
            observed_code_count: 0,
            usage: GoogleUsage::default(),
            usage_position: 0,
            native_metadata: BTreeMap::new(),
        }
    }

    pub(super) fn part(&mut self, part: &Value, events: &mut Events) -> Result<(), SafeFailure> {
        let thought = match &part["thought"] {
            Value::Null => false,
            Value::Bool(value) => *value,
            _ => return Err(protocol("google_invalid_thought_flag")),
        };
        let signature = optional_text(part, "thoughtSignature")?;
        let keys = [
            "text",
            "functionCall",
            "inlineData",
            "executableCode",
            "codeExecutionResult",
            "fileData",
            "functionResponse",
        ];
        let data_fields = keys.into_iter().filter(|key| !part[key].is_null()).count();
        if data_fields > 1 || !part.is_object() {
            return Err(protocol("google_unsupported_part"));
        }
        if self.answer.is_some()
            && !thought
            && (part["text"].is_string() || (data_fields == 0 && signature.is_some()))
        {
            return self.answer_text(part, signature, events);
        }
        let id = self
            .answer
            .as_mut()
            .and_then(|answer| answer.cut(&mut self.parts, events));
        self.close_answer(id, events)?;
        let mut native_call_id = None;
        let (kind, value) = if !part["functionCall"].is_null() {
            if thought {
                return Err(protocol("google_unsupported_thought_part"));
            }
            self.function_call(&part["functionCall"])?
        } else if !part["inlineData"].is_null() {
            if thought {
                return Err(protocol("google_unsupported_thought_part"));
            }
            (
                PartKind::Media,
                Some(PartValue::Content(media(&part["inlineData"])?)),
            )
        } else if part["executableCode"].is_object() {
            if thought {
                return Err(protocol("google_unsupported_thought_part"));
            }
            // GenerateContent sends code and its result in order without a wire call ID.
            let id = code_id(self.code_count);
            self.code_count += 1;
            native_call_id = Some(id.clone());
            (
                PartKind::NativeCall {
                    kind: "code_execution".into(),
                    provider_call_id: id,
                },
                Some(PartValue::Json(native_value(part)?)),
            )
        } else if part["codeExecutionResult"].is_object() {
            if thought {
                return Err(protocol("google_unsupported_thought_part"));
            }
            let (call, id) = self
                .code
                .pop_front()
                .ok_or_else(|| protocol("google_orphan_native_result"))?;
            (
                PartKind::NativeResult {
                    call,
                    provider_call_id: id,
                },
                Some(PartValue::Json(native_value(part)?)),
            )
        } else if part["text"].is_string() || (data_fields == 0 && signature.is_some()) {
            let content = optional_text(part, "text")?.unwrap_or_default();
            if thought {
                (
                    PartKind::PrivateReasoning,
                    Some(PartValue::Private(ReplayBytes::new(
                        Bytes::copy_from_slice(content.as_bytes()),
                    ))),
                )
            } else {
                (PartKind::Text, Some(PartValue::Text(content.to_owned())))
            }
        } else {
            return Err(protocol("google_unsupported_part"));
        };
        let id = self.parts.start(kind, events);
        events.push_back(ProviderEvent::PartEnd { id, value });
        if let Some(native) = native_call_id {
            self.code.push_back((id, native));
        }
        self.signature(id, signature, part, events)?;
        self.wire_part += 1;
        self.replay_slot += 1;
        Ok(())
    }

    fn answer_text(
        &mut self,
        part: &Value,
        signature: Option<&str>,
        events: &mut Events,
    ) -> Result<(), SafeFailure> {
        let content = optional_text(part, "text")?;
        if signature == Some("") {
            return Err(protocol("google_empty_thought_signature"));
        }
        self.answer_fragments.push(AnswerFragment {
            text: content.map(str::to_owned),
            thought: (part["thought"] == false).then_some(false),
            signature: signature.map(str::to_owned),
        });
        self.wire_part += 1;
        self.answer.as_mut().expect("answer mode").push(
            content.unwrap_or_default(),
            &mut self.parts,
            events,
        );
        Ok(())
    }

    fn close_answer(&mut self, id: Option<PartId>, events: &mut Events) -> Result<(), SafeFailure> {
        let fragments = &mut self.answer_fragments;
        let signed = fragments
            .iter()
            .any(|fragment| fragment.signature.is_some());
        if let Some(id) = id {
            if signed {
                let content = match events.back() {
                    Some(ProviderEvent::PartEnd {
                        value: Some(PartValue::Json(value)),
                        ..
                    }) => Content::Structured {
                        role: "output".into(),
                        value: value.clone(),
                    },
                    _ => Content::Text(AnswerFragment::text(fragments)),
                };
                let count = fragments.len();
                let raw = serde_json::to_vec(fragments)
                    .map_err(|_| protocol("google_invalid_answer_replay"))?;
                let binding = answer_binding(
                    self.wire_part - count,
                    self.replay_slot,
                    count,
                    &content,
                    &raw,
                )?;
                attach_signature(
                    &mut self.parts,
                    id,
                    ReplayBytes::with_binding(Bytes::from(raw), binding),
                    events,
                );
                self.replay_slot += count;
            } else {
                // Unsigned groups need no replay artifact and lower to one ordinary part.
                self.replay_slot += 1;
            }
        }
        fragments.clear();
        Ok(())
    }

    fn function_call(
        &mut self,
        call: &Value,
    ) -> Result<(PartKind, Option<PartValue>), SafeFailure> {
        let name = identity(call, "name")?;
        let id = optional_text(call, "id")?;
        let args = call.get("args");
        if id.is_some_and(|id| id.is_empty() || !self.function_ids.insert(id.to_owned()))
            || args.is_some_and(|args| !args.is_object())
            || !call.is_object()
        {
            return Err(protocol("google_invalid_function_call"));
        }
        self.local_call = true;
        Ok((
            self.output.call(name, id),
            args.map(|args| PartValue::Arguments(args.to_string())),
        ))
    }

    fn signature(
        &mut self,
        id: PartId,
        signature: Option<&str>,
        part: &Value,
        events: &mut Events,
    ) -> Result<(), SafeFailure> {
        if let Some(signature) = signature {
            attach_signature(
                &mut self.parts,
                id,
                signed(self.wire_part, self.replay_slot, signature, part)?,
                events,
            );
        }
        Ok(())
    }

    fn candidate(&mut self, candidate: &Value, events: &mut Events) -> Result<(), SafeFailure> {
        if !candidate.is_object()
            || (!candidate["index"].is_null() && candidate["index"].as_u64() != Some(0))
        {
            return Err(protocol("google_multiple_candidates_unsupported"));
        }
        for (field, tool) in [
            ("groundingMetadata", "google_search"),
            ("urlContextMetadata", "url_context"),
        ] {
            if let Some(metadata) = candidate.get(field).filter(|value| !value.is_null()) {
                if !metadata.is_object() {
                    return Err(protocol("google_invalid_native_metadata"));
                }
                self.native_metadata.insert(tool, metadata.clone());
            }
        }
        let reason = optional_text(candidate, "finishReason")?
            .filter(|reason| !matches!(*reason, "" | "FINISH_REASON_UNSPECIFIED"));
        // A provider failure may precede the last usage frame. Do not project any calls
        // from that failed candidate, but wait for the same clean EOF as a successful finish.
        let disposition = reason.map(|reason| finish(reason, self.local_call));
        if !matches!(disposition, Some(Err(_))) {
            if let Some(role) = optional_text(&candidate["content"], "role")?
                && role != "model"
            {
                return Err(protocol("google_invalid_candidate_role"));
            }
            if let Some(parts) = candidate["content"]["parts"].as_array() {
                if !parts.is_empty() && self.finish.is_some() {
                    return Err(protocol("google_content_after_finish"));
                }
                for part in parts {
                    self.part(part, events)?;
                }
            } else if !candidate["content"]["parts"].is_null() {
                return Err(protocol("google_unsupported_part"));
            }
        }
        if let Some(reason) = reason {
            let disposition = finish(reason, self.local_call);
            if self.finish.is_some_and(|prior| prior != disposition) {
                return Err(protocol("google_conflicting_finish_reason"));
            }
            self.finish = Some(disposition);
        }
        Ok(())
    }

    fn observe_parts(
        &mut self,
        parts: &[Value],
        pending: &mut VecDeque<NativeEffectEvidence>,
        native: &mut Vec<NativeEffectEvidence>,
    ) {
        for part in parts {
            self.thought |= part["thought"] == true;
            if part["functionCall"].is_object() {
                self.ordinal += 1;
            } else if part["executableCode"].is_object() {
                let index = self.observed_code_count;
                self.observed_code_count += 1;
                let evidence = NativeEffectEvidence {
                    key: CallKey {
                        response_id: self.response.clone(),
                        ordinal: self.ordinal,
                    },
                    kind: "code_execution".into(),
                    provider_call_id: code_id(index),
                    result_observed: false,
                };
                self.ordinal += 1;
                pending.push_back(evidence.clone());
                native.push(evidence);
            } else if part["codeExecutionResult"].is_object()
                && let Some(mut call) = pending.pop_front()
            {
                call.result_observed = true;
                native.push(call);
            }
        }
    }
}

impl Decoder for GoogleDecoder {
    fn evidence(&mut self, value: &Value, events: &mut Events) -> Result<(), SafeFailure> {
        let response_id = value["responseId"].as_str();
        if let Some(id) = response_id {
            if self.response_id.as_deref().is_some_and(|prior| prior != id) {
                return Err(protocol("google_conflicting_response_id"));
            }
            self.response_id = Some(id.into());
        }
        let had_thought = self.thought;
        let mut native = Vec::new();
        if let Some(candidates) = value["candidates"].as_array() {
            let mut primary = std::mem::take(&mut self.observed_code);
            let unique_zero = candidates
                .iter()
                .filter(|candidate| candidate["index"].as_u64() == Some(0))
                .count()
                == 1;
            for candidate in candidates {
                if let Some(parts) = candidate["content"]["parts"].as_array() {
                    let index = &candidate["index"];
                    let mut isolated = VecDeque::new();
                    let pending = if (unique_zero && index.as_u64() == Some(0))
                        || (candidates.len() == 1 && index.is_null())
                    {
                        &mut primary
                    } else {
                        &mut isolated
                    };
                    self.observe_parts(parts, pending, &mut native);
                }
            }
            self.observed_code = primary;
        }
        let raw = &value["usageMetadata"];
        let usage = if !raw.is_null() {
            self.usage.update(raw, self.thought).map(Some)
        } else if !had_thought
            && self.thought
            && self.usage.candidates.is_some()
            && self.usage.thoughts.is_none()
        {
            Ok(Some(self.usage.report(true)))
        } else {
            Ok(None)
        };
        let tier = if self.vertex {
            raw["trafficType"]
                .as_str()
                .or_else(|| raw["traffic_type"].as_str())
                .and_then(service_tier)
        } else {
            raw["serviceTier"]
                .as_str()
                .or_else(|| raw["service_tier"].as_str())
                .and_then(gla_service_tier)
        };
        let update = ProviderMetadataUpdate {
            served_id: value["modelVersion"].as_str().map(str::to_owned),
            provider_response_id: response_id.map(str::to_owned),
            price_context: super::super::generate::price_context(
                tier.as_ref().map(ServiceTier::as_str),
                raw["speed"].as_str().or_else(|| value["speed"].as_str()),
                raw["processing"]
                    .as_str()
                    .or_else(|| value["processing"].as_str()),
            ),
        };
        metadata(
            events,
            update,
            usage.as_ref().ok().and_then(Clone::clone),
            &mut self.usage_position,
            native,
        );
        usage.map(|_| ())
    }

    fn frame(
        &mut self,
        event: Option<&str>,
        value: &Value,
        events: &mut Events,
    ) -> Result<(), SafeFailure> {
        if event == Some("error") || !value["error"].is_null() {
            return Err(protocol("google_stream_error"));
        }
        if optional_text(&value["promptFeedback"], "blockReason")?
            .is_some_and(|reason| !matches!(reason, "" | "BLOCK_REASON_UNSPECIFIED"))
        {
            if self.wire_part != 0
                || self
                    .finish
                    .is_some_and(|prior| prior != Ok(FinishReason::Filtered))
                || value["candidates"]
                    .as_array()
                    .is_some_and(|candidates| !candidates.is_empty())
            {
                return Err(protocol("google_conflicting_prompt_feedback"));
            }
            self.finish = Some(Ok(FinishReason::Filtered));
        }
        if let Some(candidates) = value["candidates"].as_array() {
            match candidates.as_slice() {
                [] => (),
                [candidate] => self.candidate(candidate, events)?,
                _ => return Err(protocol("google_multiple_candidates_unsupported")),
            }
        } else if !value["candidates"].is_null() {
            return Err(protocol("google_invalid_candidates"));
        }
        Ok(())
    }

    fn eof(&mut self, events: &mut Events) -> Result<(), SafeFailure> {
        let reason = self
            .finish
            .ok_or_else(|| protocol("google_missing_finish_reason"))?
            .map_err(protocol)?;
        let id = match &mut self.answer {
            Some(answer) => answer.finish(reason, &mut self.parts, events)?,
            None => None,
        };
        self.close_answer(id, events)?;
        for (tool, result) in std::mem::take(&mut self.native_metadata) {
            let id = format!("google:{tool}");
            let args = match tool {
                "google_search" => json!({"queries":result["webSearchQueries"]}),
                "url_context" => json!({"urls":result["urlMetadata"]}),
                _ => unreachable!("closed metadata mapping"),
            };
            let call = self.parts.complete(
                PartKind::NativeCall {
                    kind: tool.into(),
                    provider_call_id: id.clone(),
                },
                PartValue::Json(args),
                events,
            );
            self.parts.complete(
                PartKind::NativeResult {
                    call,
                    provider_call_id: id,
                },
                PartValue::Json(result),
                events,
            );
        }
        terminal(events, reason);
        Ok(())
    }
}

fn signed(
    wire: usize,
    slot: usize,
    signature: &str,
    part: &Value,
) -> Result<ReplayBytes, SafeFailure> {
    if signature.is_empty() {
        return Err(protocol("google_empty_thought_signature"));
    }
    Ok(ReplayBytes::with_binding(
        Bytes::copy_from_slice(signature.as_bytes()),
        signature_binding(wire, slot, part)?,
    ))
}

fn attach_signature(parts: &mut Parts, id: PartId, signature: ReplayBytes, events: &mut Events) {
    parts.complete(
        PartKind::ThoughtSignature {
            associated_parts: PartRange {
                start: id,
                end: id + 1,
            },
        },
        PartValue::Private(signature),
        events,
    );
}

fn native_value(part: &Value) -> Result<Value, SafeFailure> {
    let mut value = part
        .as_object()
        .cloned()
        .ok_or_else(|| protocol("google_unsupported_part"))?;
    value.remove("thoughtSignature");
    Ok(Value::Object(value))
}

fn code_id(index: u32) -> String {
    format!("code_{index}")
}

fn finish(reason: &str, local_call: bool) -> Result<FinishReason, &'static str> {
    Ok(match reason {
        "STOP" if local_call => FinishReason::ToolRequest,
        "STOP" => FinishReason::Stop,
        "MAX_TOKENS" => FinishReason::OutputLimit,
        "CONTEXT_LENGTH_EXCEEDED" => FinishReason::ContextExhausted,
        "SAFETY"
        | "RECITATION"
        | "BLOCKLIST"
        | "PROHIBITED_CONTENT"
        | "SPII"
        | "IMAGE_SAFETY"
        | "IMAGE_PROHIBITED_CONTENT"
        | "IMAGE_RECITATION"
        | "MODEL_ARMOR" => FinishReason::Filtered,
        "MALFORMED_FUNCTION_CALL" | "UNEXPECTED_TOOL_CALL" | "TOO_MANY_TOOL_CALLS" => {
            return Err("google_invalid_function_call");
        }
        _ => return Err("google_unsuccessful_finish_reason"),
    })
}

fn media(value: &Value) -> Result<Content, SafeFailure> {
    let mime = identity(value, "mimeType")?;
    let data = STANDARD
        .decode(text(value, "data")?)
        .ok()
        .filter(|data| !data.is_empty())
        .ok_or_else(|| protocol("google_invalid_media"))?;
    let source = MediaSource::Bytes(BytesValue::Inline(Bytes::from(data)));
    let media_type = mime.to_owned();
    Ok(match media_class(mime) {
        Some("image") => Content::Image {
            media_type,
            source,
            detail: None,
        },
        Some("audio") => Content::Audio {
            media_type,
            source,
            format: None,
            channels: None,
        },
        Some("video") => Content::Video {
            media_type,
            source,
            timing: None,
        },
        Some("document") => Content::Document {
            media_type,
            source,
            display_name: None,
        },
        _ => return Err(protocol("google_invalid_media")),
    })
}

fn service_tier(traffic: &str) -> Option<ServiceTier> {
    let tier = match traffic {
        "" | "UNSPECIFIED" | "TRAFFIC_TYPE_UNSPECIFIED" => return None,
        "ON_DEMAND" => "on_demand",
        "ON_DEMAND_PRIORITY" => "priority",
        "ON_DEMAND_FLEX" => "flex",
        "PROVISIONED_THROUGHPUT" => "provisioned_throughput",
        other => {
            return Some(ServiceTier::new(format!(
                "vertex_unknown_{}",
                URL_SAFE_NO_PAD.encode(Sha256::digest(other.as_bytes()))
            )));
        }
    };
    Some(ServiceTier::new(tier))
}

fn gla_service_tier(label: &str) -> Option<ServiceTier> {
    let normalized = label.to_ascii_lowercase();
    let tier = match normalized
        .strip_prefix("service_tier_")
        .unwrap_or(&normalized)
    {
        "" | "unspecified" => return None,
        tier @ ("standard" | "flex" | "priority") => tier,
        _ => return Some(ServiceTier::new(label)),
    };
    Some(ServiceTier::new(tier))
}

#[derive(Clone, Default)]
pub(super) struct GoogleUsage {
    prompt: Option<u64>,
    cache: Option<u64>,
    tool: Option<u64>,
    candidates: Option<u64>,
    thoughts: Option<u64>,
    total: Option<u64>,
    prompt_modalities: BTreeMap<String, u64>,
    tool_modalities: BTreeMap<String, u64>,
    cache_modalities: BTreeMap<String, u64>,
    output_modalities: BTreeMap<String, u64>,
}

impl GoogleUsage {
    pub(super) fn update(
        &mut self,
        value: &Value,
        thought: bool,
    ) -> Result<RequestUsage, SafeFailure> {
        if !value.is_object() {
            return Err(protocol("provider_invalid_usage"));
        }
        let mut next = self.clone();
        next.prompt = count(value, "promptTokenCount")?.or(next.prompt);
        next.cache = count(value, "cachedContentTokenCount")?.or(next.cache);
        next.tool = count(value, "toolUsePromptTokenCount")?.or(next.tool);
        next.candidates = count(value, "candidatesTokenCount")?.or(next.candidates);
        next.thoughts = count(value, "thoughtsTokenCount")?.or(next.thoughts);
        let changed = [
            (self.prompt, next.prompt),
            (self.tool, next.tool),
            (self.candidates, next.candidates),
            (self.thoughts, next.thoughts),
        ]
        .into_iter()
        .any(|(prior, next)| prior != next);
        next.total = count(value, "totalTokenCount")?.or(if changed { None } else { self.total });
        for (map, key) in [
            (&mut next.prompt_modalities, "promptTokensDetails"),
            (&mut next.tool_modalities, "toolUsePromptTokensDetails"),
            (&mut next.output_modalities, "candidatesTokensDetails"),
            (&mut next.cache_modalities, "cacheTokensDetails"),
        ] {
            if let Some(items) = value[key].as_array() {
                let mut seen = BTreeSet::new();
                for item in items {
                    let modality = identity(item, "modality")?;
                    let n = count(item, "tokenCount")?
                        .ok_or_else(|| protocol("provider_invalid_usage"))?;
                    if !seen.insert(modality) {
                        return Err(protocol("provider_invalid_usage"));
                    }
                    map.insert(modality.into(), n);
                }
            } else if !value[key].is_null() {
                return Err(protocol("provider_invalid_usage"));
            }
        }
        let report = next.report(thought);
        *self = next;
        Ok(report)
    }

    fn report(&self, thought: bool) -> RequestUsage {
        let mut input = add_observed(self.prompt, self.tool);
        let mut candidates = self.candidates;
        if self.tool.is_none() && self.tool_modalities.values().any(|&n| n > 0) {
            input = None;
        }
        if self.thoughts.is_none() && thought {
            candidates = None;
        }
        let audio = |modalities: &BTreeMap<String, u64>| modalities.get("AUDIO").copied();
        let other = |modalities: &BTreeMap<String, u64>| {
            let mut counts = modalities
                .iter()
                .filter(|(key, _)| matches!(key.as_str(), "IMAGE" | "VIDEO" | "DOCUMENT"))
                .map(|(_, &count)| count);
            counts
                .next()
                .and_then(|first| counts.try_fold(first, u64::checked_add))
        };
        let with_tool = |prompt, tool| match (prompt, tool, self.tool) {
            (Some(prompt), Some(tool), _) => u64::checked_add(prompt, tool),
            (_, None, Some(0)) => prompt,
            (_, None, None) if !self.tool_modalities.values().any(|&n| n > 0) => prompt,
            _ => None,
        };
        let mut report = RawUsageReport {
            counts: Usage {
                input_tokens: input,
                output_tokens: candidates,
                cache_read_tokens: self.cache,
                reasoning_tokens: self.thoughts,
                input_modalities: owlagent_core::ModalityUsage {
                    audio_tokens: with_tool(
                        audio(&self.prompt_modalities),
                        audio(&self.tool_modalities),
                    ),
                    other_tokens: with_tool(
                        other(&self.prompt_modalities),
                        other(&self.tool_modalities),
                    ),
                },
                output_modalities: owlagent_core::ModalityUsage {
                    audio_tokens: audio(&self.output_modalities),
                    other_tokens: other(&self.output_modalities),
                },
                intersections: owlagent_core::UsageIntersections {
                    cache_read_audio: audio(&self.cache_modalities),
                    cache_read_other: other(&self.cache_modalities),
                    ..Default::default()
                },
                ..Usage::default()
            },
            ..RawUsageReport::default()
        };
        for (counter, inclusion) in [
            (UsageCounter::CacheRead, SubsetInclusion::Inclusive),
            (UsageCounter::Reasoning, SubsetInclusion::Excluded),
            (UsageCounter::InputAudio, SubsetInclusion::Inclusive),
            (UsageCounter::InputOther, SubsetInclusion::Inclusive),
            (UsageCounter::OutputAudio, SubsetInclusion::Inclusive),
            (UsageCounter::OutputOther, SubsetInclusion::Inclusive),
            (UsageCounter::CacheReadAudio, SubsetInclusion::Inclusive),
            (UsageCounter::CacheReadOther, SubsetInclusion::Inclusive),
        ] {
            if report.counts.count(counter).is_some() {
                report.inclusion.insert(counter, inclusion);
            }
        }
        let mut normalized = report.normalize();
        self.check_total(&report, &mut normalized);
        normalized
    }

    fn check_total(&self, report: &RawUsageReport, normalized: &mut RequestUsage) {
        let Some(total) = self.total else { return };
        for (counter, count) in [
            (UsageCounter::Input, &mut normalized.counts.input_tokens),
            (UsageCounter::Output, &mut normalized.counts.output_tokens),
        ] {
            if count.is_some_and(|count| count > total) {
                *count = None;
                normalized.issues.push(UsageIssue {
                    counter,
                    kind: UsageIssueKind::ConflictingCounts,
                    evidence: Some(report.clone()),
                });
            }
        }
        let (Some(input), Some(output)) = (
            normalized.counts.input_tokens,
            normalized.counts.output_tokens,
        ) else {
            return;
        };
        let sum = input.checked_add(output);
        if sum == Some(total) {
            return;
        }
        // A short sum may be missing an additive count. Never infer either from the aggregate.
        let definite =
            sum.is_none_or(|sum| sum > total) || (self.tool.is_some() && self.thoughts.is_some());
        for (conflicting, counter, count) in [
            (
                definite || self.tool.is_none(),
                UsageCounter::Input,
                &mut normalized.counts.input_tokens,
            ),
            (
                definite || self.thoughts.is_none(),
                UsageCounter::Output,
                &mut normalized.counts.output_tokens,
            ),
        ] {
            if conflicting {
                *count = None;
                normalized.issues.push(UsageIssue {
                    counter,
                    kind: UsageIssueKind::ConflictingCounts,
                    evidence: Some(report.clone()),
                });
            }
        }
    }
}

fn add_observed(base: Option<u64>, supplement: Option<u64>) -> Option<u64> {
    match supplement {
        Some(supplement) => base?.checked_add(supplement),
        None => base,
    }
}
