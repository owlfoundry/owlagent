use std::collections::{BTreeMap, BTreeSet};

use base64::{Engine as _, engine::general_purpose::STANDARD};
use bytes::Bytes;
use owlagent_core::{BytesValue, CallKey, Content, MediaSource, PartRange, ResponseId};
use serde_json::Value;

use crate::{
    FinishReason, NativeEffectEvidence, OutputRequirement, PartId, PartKind, PartValue,
    ProviderEvent, ReplayBytes, SuspensionRequirements, stream::protocol,
};

use super::super::output::OutputKinds;
use super::{REASONING_REPLAY_ARTIFACT, rejection};

use super::events::{
    DecodeResult, EventState, Events, Fragment, FragmentKind, field, finish, index, invalid,
    nonempty,
};

#[derive(serde::Serialize, serde::Deserialize)]
pub(super) struct ResponsesDecoder {
    state: EventState,
    response: ResponseId,
    #[serde(skip)]
    frame_native: Vec<NativeEffectEvidence>,
    kinds: OutputKinds,
    items: BTreeMap<usize, Item>,
    item_ids: BTreeSet<String>,
    call_ids: BTreeSet<String>,
    public_encrypted: Option<String>,
    refusal: bool,
    resume_endpoint: Option<[u8; 32]>,
    cursor: Option<u64>,
}

#[derive(serde::Serialize, serde::Deserialize)]
struct Item {
    index: u32,
    id: String,
    kind: String,
    fragments: BTreeMap<usize, Fragment>,
    call: Option<Function>,
    native: Option<Native>,
    reasoning: Option<Value>,
    complete: bool,
    closed_snapshot: Option<Value>,
}

#[derive(serde::Serialize, serde::Deserialize)]
struct Function {
    id: String,
    name: String,
    arguments: Fragment,
}
#[derive(serde::Serialize, serde::Deserialize)]
struct Native {
    part: PartId,
    observed: NativeEffectEvidence,
    completed: Option<Value>,
}

impl ResponsesDecoder {
    pub(super) fn response_id(&self) -> Option<&str> {
        self.state.response_id()
    }
    pub(super) fn take_native_evidence(&mut self) -> Vec<NativeEffectEvidence> {
        std::mem::take(&mut self.frame_native)
    }
    pub(super) fn new(
        output: &OutputRequirement,
        public_encrypted: Option<String>,
        response: ResponseId,
        resume_endpoint: Option<[u8; 32]>,
    ) -> Self {
        Self {
            state: EventState::default(),
            response,
            frame_native: Vec::new(),
            kinds: OutputKinds::new(output),
            items: BTreeMap::new(),
            item_ids: BTreeSet::new(),
            call_ids: BTreeSet::new(),
            public_encrypted,
            refusal: false,
            resume_endpoint,
            cursor: None,
        }
    }

    pub(super) fn resume(
        requirements: &SuspensionRequirements,
        response: &ResponseId,
        disclosure: Option<&str>,
        endpoint: [u8; 32],
        limit: usize,
    ) -> DecodeResult<(Self, u64)> {
        let denied = || protocol("openai_invalid_resume_state");
        if requirements.continuation.len() > limit {
            return Err(denied());
        }
        let state: Self = serde_json::from_str(&requirements.continuation).map_err(|_| denied())?;
        let cursor = state.cursor.ok_or_else(denied)?;
        if state.resume_endpoint != Some(endpoint)
            || &state.response != response
            || state.public_encrypted.as_deref() != disclosure
            || state.response_id() != Some(requirements.predecessor.as_str())
            || !valid_response_id(&requirements.predecessor)
        {
            return Err(denied());
        }
        Ok((state, cursor))
    }

    pub(super) fn suspension(&self, limit: usize) -> Option<SuspensionRequirements> {
        self.cursor?;
        let predecessor = self
            .response_id()
            .filter(|id| valid_response_id(id))?
            .to_owned();
        let continuation = serde_json::to_string(self).ok()?;
        (continuation.len() <= limit).then_some(SuspensionRequirements {
            predecessor,
            continuation,
        })
    }

    #[expect(
        clippy::too_many_lines,
        reason = "one closed mapping for the provider event vocabulary"
    )]
    pub(super) fn step(&mut self, wire: &Value, events: &mut Events) -> DecodeResult {
        let kind = field(wire, "type")?;
        if kind == "keepalive" {
            return Ok(());
        }
        if self.resume_endpoint.is_some() {
            let cursor = wire["sequence_number"].as_u64().ok_or_else(invalid)?;
            if self.cursor.is_some_and(|previous| previous >= cursor) {
                return Err(protocol("openai_conflicting_sequence_number"));
            }
            self.cursor = Some(cursor);
        }
        let action = kind.rsplit('.').next();
        if let Some(response) = wire.get("response").filter(|value| value.is_object()) {
            self.state.observe(response, false, events)?;
        } else {
            // A compatible gateway may attach counters directly to an event.
            self.state.observe(wire, false, events)?;
        }
        match kind {
            "response.created" | "response.in_progress" | "response.queued" => {
                if let Some(output) = wire["response"]["output"].as_array() {
                    for (index, item) in output.iter().enumerate() {
                        self.item(index, item, Closure::Added, events)?;
                    }
                }
            }
            "response.output_item.added" | "response.output_item.done" => {
                let closure = if action == Some("done") {
                    Closure::Explicit
                } else {
                    Closure::Added
                };
                self.item(index(wire, "output_index")?, &wire["item"], closure, events)?;
            }
            "response.content_part.added" | "response.content_part.done" => {
                let child = &wire["part"];
                let fragment_kind = self.text_kind(field(child, "type")?)?;
                let closure = if action == Some("done") {
                    Closure::Explicit
                } else {
                    Closure::Added
                };
                let position = index(wire, "content_index")?;
                self.text(
                    wire,
                    position,
                    fragment_kind,
                    child.get(text_field(fragment_kind)).and_then(Value::as_str),
                    closure,
                    events,
                )?;
            }
            "response.output_text.delta"
            | "response.output_text.done"
            | "response.refusal.delta"
            | "response.refusal.done" => {
                let fragment = if kind.starts_with("response.refusal.") {
                    self.refusal = true;
                    FragmentKind::Refusal
                } else {
                    FragmentKind::answer(&self.kinds)
                };
                let closure = if action == Some("done") {
                    Closure::Explicit
                } else {
                    Closure::Delta
                };
                let value = field(
                    wire,
                    if closure == Closure::Delta {
                        "delta"
                    } else {
                        text_field(fragment)
                    },
                )?;
                self.text(
                    wire,
                    index(wire, "content_index")?,
                    fragment,
                    Some(value),
                    closure,
                    events,
                )?;
            }
            "response.reasoning_summary_part.added" | "response.reasoning_summary_part.done" => {
                let closure = if action == Some("done") {
                    Closure::Explicit
                } else {
                    Closure::Added
                };
                let part = &wire["part"];
                if field(part, "type")? != "summary_text" {
                    return Err(invalid());
                }
                self.text(
                    wire,
                    index(wire, "summary_index")?,
                    FragmentKind::Summary,
                    Some(field(part, "text")?),
                    closure,
                    events,
                )?;
            }
            "response.reasoning_summary_text.delta"
            | "response.reasoning_summary_text.done"
            | "response.reasoning_text.delta"
            | "response.reasoning_text.done" => {
                let raw = kind.starts_with("response.reasoning_text.");
                let closure = if action == Some("done") {
                    Closure::Explicit
                } else {
                    Closure::Delta
                };
                let value = field(
                    wire,
                    if closure == Closure::Delta {
                        "delta"
                    } else {
                        "text"
                    },
                )?;
                self.text(
                    wire,
                    index(
                        wire,
                        if raw {
                            "content_index"
                        } else {
                            "summary_index"
                        },
                    )?,
                    if raw {
                        FragmentKind::Raw
                    } else {
                        FragmentKind::Summary
                    },
                    Some(value),
                    closure,
                    events,
                )?;
            }
            "response.function_call_arguments.delta" | "response.function_call_arguments.done" => {
                let item = find_item(&mut self.items, wire)?;
                let function = item.call.as_mut().ok_or_else(invalid)?;
                if action == Some("delta") {
                    function.arguments.delta(field(wire, "delta")?, events)?;
                } else {
                    function
                        .arguments
                        .close(Some(field(wire, "arguments")?), events)?;
                }
            }
            "response.completed" | "response.incomplete" | "response.failed" => {
                self.terminal(wire, kind, events)?;
            }
            "error" => {
                // Some providers include native observations in a structured error frame.
                if let Some(output) = wire["response"]["output"]
                    .as_array()
                    .or_else(|| wire["output"].as_array())
                {
                    for (index, item) in output.iter().enumerate() {
                        self.item(index, item, Closure::Incomplete, events)?;
                    }
                }
                let code = wire["response"]["error"]["code"]
                    .as_str()
                    .or_else(|| wire["error"]["code"].as_str())
                    .or_else(|| wire["code"].as_str());
                return Err(rejection::failure(None, code, "openai_provider_error"));
            }
            // Activity notifications never establish success or a second native call.
            "response.web_search_call.in_progress"
            | "response.web_search_call.searching"
            | "response.web_search_call.completed"
            | "response.file_search_call.in_progress"
            | "response.file_search_call.searching"
            | "response.file_search_call.completed"
            | "response.code_interpreter_call.in_progress"
            | "response.code_interpreter_call.interpreting"
            | "response.code_interpreter_call.completed"
            | "response.code_interpreter_call_code.delta"
            | "response.code_interpreter_call_code.done" => {
                if wire["output_index"].is_null() || wire["item_id"].is_null() {
                    return Ok(());
                }
                let index = index(wire, "output_index")?;
                let id = nonempty(wire, "item_id")?;
                let expected = if kind.contains("web_search") {
                    "web_search_call"
                } else if kind.contains("file_search") {
                    "file_search_call"
                } else {
                    "code_interpreter_call"
                };
                self.ensure_item(index, id, expected, events)?;
            }
            _ if ["response", "item", "part", "delta", "error", "output"]
                .iter()
                .any(|key| wire.get(key).is_some()) =>
            {
                return Err(protocol("openai_unknown_stream_event"));
            }
            _ => (),
        }
        Ok(())
    }

    fn terminal(&mut self, wire: &Value, kind: &str, events: &mut Events) -> DecodeResult {
        let response = &wire["response"];
        let completed = kind == "response.completed";
        let status = kind.strip_prefix("response.").ok_or_else(invalid)?;
        if completed {
            nonempty(response, "id")?;
            if response["status"] != "completed" || !response["output"].is_array() {
                return Err(protocol("openai_incomplete_output_snapshot"));
            }
        } else if response.get("status").is_some_and(|value| value != status) {
            return Err(protocol("openai_conflicting_terminal_status"));
        }
        let closure = if completed {
            Closure::Complete
        } else {
            Closure::Incomplete
        };
        let failed_context = kind == "response.failed"
            && rejection::context_limit(response["error"]["code"].as_str());
        if let Some(output) = response["output"].as_array() {
            let mut error = None;
            for (index, item) in output.iter().enumerate() {
                if let Err(failure) = self.item(index, item, closure, events) {
                    error.get_or_insert(failure);
                }
            }
            if let Some(error) = error
                && !failed_context
            {
                return Err(error);
            }
            if completed && self.items.keys().any(|&index| index >= output.len()) {
                return Err(protocol("openai_incomplete_output_snapshot"));
            }
        }
        match kind {
            "response.failed" => Err(rejection::failure(
                None,
                response["error"]["code"].as_str(),
                "openai_provider_failed",
            )),
            "response.incomplete" => {
                let detail = response["incomplete_details"]["reason"].as_str();
                let code = response["error"]["code"].as_str();
                let reason = if rejection::context_limit(detail) || rejection::context_limit(code) {
                    FinishReason::ContextExhausted
                } else if matches!(detail, Some("max_output_tokens")) {
                    FinishReason::OutputLimit
                } else if matches!(detail, Some("content_filter")) {
                    FinishReason::Filtered
                } else {
                    return Err(protocol("openai_unknown_incomplete_reason"));
                };
                finish(events, reason);
                Ok(())
            }
            "response.completed" => {
                if self.items.values().any(|item| !item.complete) {
                    return Err(protocol("openai_incomplete_output_snapshot"));
                }
                let reason = if self.refusal {
                    FinishReason::Filtered
                } else if self.items.values().any(|item| item.call.is_some()) {
                    FinishReason::ToolRequest
                } else {
                    FinishReason::Stop
                };
                finish(events, reason);
                Ok(())
            }
            _ => Err(invalid()),
        }
    }

    fn text_kind(&mut self, raw: &str) -> DecodeResult<FragmentKind> {
        match raw {
            "output_text" => Ok(FragmentKind::answer(&self.kinds)),
            "refusal" => {
                self.refusal = true;
                Ok(FragmentKind::Refusal)
            }
            _ => Err(protocol("openai_unknown_message_content")),
        }
    }

    fn text(
        &mut self,
        wire: &Value,
        index: usize,
        kind: FragmentKind,
        value: Option<&str>,
        closure: Closure,
        events: &mut Events,
    ) -> DecodeResult {
        let item = find_item(&mut self.items, wire)?;
        let reasoning = matches!(kind, FragmentKind::Summary | FragmentKind::Raw);
        if (reasoning && item.kind != "reasoning") || (!reasoning && item.kind != "message") {
            return Err(invalid());
        }
        update_fragment(item, index, kind, value, closure, &mut self.state, events)
    }

    fn ensure_item(
        &mut self,
        index: usize,
        id: &str,
        kind: &str,
        events: &mut Events,
    ) -> DecodeResult {
        if let Some(item) = self.items.get(&index) {
            if item.id != id || item.kind != kind {
                return Err(protocol("openai_conflicting_item_id"));
            }
            return Ok(());
        }
        if !self.item_ids.insert(id.to_owned()) {
            return Err(protocol("openai_duplicate_item_id"));
        }
        let native = match kind {
            "message" | "reasoning" | "function_call" | "tool_search_output" => None,
            _ if native_kind(kind).is_some() => {
                let tool = native_kind(kind).ok_or_else(invalid)?;
                let observed = NativeEffectEvidence {
                    key: CallKey {
                        response_id: self.response.clone(),
                        ordinal: self.state.next_call,
                    },
                    kind: tool.into(),
                    provider_call_id: id.into(),
                    result_observed: false,
                };
                let part = self.state.start(
                    PartKind::NativeCall {
                        kind: tool.into(),
                        provider_call_id: id.into(),
                    },
                    events,
                )?;
                self.frame_native.push(observed.clone());
                Some(Native {
                    part,
                    observed,
                    completed: None,
                })
            }
            _ => return Err(protocol("openai_unknown_output_item")),
        };
        self.items.insert(
            index,
            Item {
                index: u32::try_from(index).map_err(|_| invalid())?,
                id: id.into(),
                kind: kind.into(),
                fragments: BTreeMap::new(),
                call: None,
                native,
                reasoning: None,
                complete: false,
                closed_snapshot: None,
            },
        );
        Ok(())
    }

    fn item(
        &mut self,
        index: usize,
        raw: &Value,
        closure: Closure,
        events: &mut Events,
    ) -> DecodeResult {
        let kind = field(raw, "type")?;
        let synthetic;
        let id = if matches!(kind, "tool_search_call" | "tool_search_output") && raw["id"].is_null()
        {
            synthetic = format!("hosted-search:{index}");
            &synthetic
        } else {
            nonempty(raw, "id")?
        };
        self.ensure_item(index, id, kind, events)?;
        let done = matches!(closure, Closure::Explicit | Closure::Complete);
        let exact_done = done && raw.get("status").is_none_or(|value| value == "completed");
        if closure != Closure::Added
            && self.items[&index]
                .closed_snapshot
                .as_ref()
                .is_some_and(|snapshot| !same_snapshot(snapshot, raw))
        {
            return Err(protocol("openai_conflicting_item_snapshot"));
        }
        if closure == Closure::Complete && !exact_done {
            return Err(protocol("openai_unfinished_item"));
        }
        let closure = if closure == Closure::Explicit && !exact_done {
            if !matches!(
                raw["status"].as_str(),
                Some("incomplete" | "in_progress" | "failed" | "searching" | "interpreting")
            ) {
                return Err(protocol("openai_unfinished_item"));
            }
            Closure::Incomplete
        } else {
            closure
        };
        match kind {
            "message" | "reasoning" => self.message_item(index, raw, closure, events)?,
            "function_call" => self.function_item(index, raw, closure, events)?,
            "tool_search_output" => self.search_output(index, raw, closure, events)?,
            _ => self.native_item(index, raw, closure, events)?,
        }
        let item = self.items.get_mut(&index).ok_or_else(invalid)?;
        if native_kind(kind).is_none() && exact_done {
            item.complete = true;
        }
        if done {
            item.closed_snapshot = Some(raw.clone());
        }
        Ok(())
    }

    fn message_item(
        &mut self,
        index: usize,
        raw: &Value,
        closure: Closure,
        events: &mut Events,
    ) -> DecodeResult {
        let reasoning = raw["type"] == "reasoning";
        if !reasoning && raw.get("role").is_some_and(|role| role != "assistant") {
            return Err(invalid());
        }
        let keys: &[_] = if reasoning {
            &["summary", "content"]
        } else {
            &["content"]
        };
        for &key in keys {
            let raw_reasoning = reasoning && key == "content";
            let parts = raw[key].as_array();
            let closing = matches!(closure, Closure::Explicit | Closure::Complete);
            if (closing && !raw_reasoning || !raw[key].is_null()) && parts.is_none() {
                return Err(protocol("openai_incomplete_output_snapshot"));
            }
            let parts = parts.map_or(&[][..], Vec::as_slice);
            for (position, part) in parts.iter().enumerate() {
                let kind = if reasoning {
                    match (raw_reasoning, field(part, "type")?) {
                        (true, "reasoning_text") => FragmentKind::Raw,
                        (false, "summary_text") => FragmentKind::Summary,
                        _ => return Err(invalid()),
                    }
                } else {
                    self.text_kind(field(part, "type")?)?
                };
                update_fragment(
                    self.items.get_mut(&index).ok_or_else(invalid)?,
                    position,
                    kind,
                    if closing {
                        Some(field(part, text_field(kind))?)
                    } else {
                        part.get(text_field(kind)).and_then(Value::as_str)
                    },
                    closure,
                    &mut self.state,
                    events,
                )?;
            }
            if closing
                && self.items[&index]
                    .fragments
                    .keys()
                    .any(|&key| (key % 2 == 1) == raw_reasoning && key / 2 >= parts.len())
            {
                return Err(protocol("openai_incomplete_output_snapshot"));
            }
        }
        if reasoning
            && closure != Closure::Added
            && let Some(encrypted) = raw["encrypted_content"].as_str()
        {
            if encrypted.is_empty() {
                return Err(invalid());
            }
            let item = self.items.get_mut(&index).ok_or_else(invalid)?;
            if let Some(previous) = &item.reasoning {
                if !same_snapshot(previous, raw) {
                    return Err(protocol("openai_conflicting_reasoning_snapshot"));
                }
                return Ok(());
            }
            let bytes = Bytes::from(serde_json::to_vec(raw).map_err(|_| invalid())?);
            let kind = if let Some(disclosure_designation) = &self.public_encrypted {
                let public = self.state.start(
                    PartKind::PublicEncryptedReasoning {
                        disclosure_designation: disclosure_designation.clone(),
                        item: Some(item.index),
                    },
                    events,
                )?;
                events.push_back(ProviderEvent::PartEnd {
                    id: public,
                    value: Some(PartValue::Text(encrypted.into())),
                });
                // The exact provider locator and item stay private even when its encrypted value is public.
                PartKind::OpaqueReplayArtifact {
                    kind: REASONING_REPLAY_ARTIFACT.into(),
                    associated_parts: PartRange {
                        start: public,
                        end: public.checked_add(1).ok_or_else(invalid)?,
                    },
                }
            } else {
                PartKind::PrivateReasoningItem { item: item.index }
            };
            let part = self.state.start(kind, events)?;
            events.push_back(ProviderEvent::PartEnd {
                id: part,
                value: Some(PartValue::Private(ReplayBytes::new(bytes))),
            });
            item.reasoning = Some(raw.clone());
        }
        Ok(())
    }

    fn function_item(
        &mut self,
        index: usize,
        raw: &Value,
        closure: Closure,
        events: &mut Events,
    ) -> DecodeResult {
        let item = self.items.get_mut(&index).ok_or_else(invalid)?;
        let id = nonempty(raw, "call_id")?;
        let name = nonempty(raw, "name")?;
        let arguments = raw
            .get("arguments")
            .filter(|value| !value.is_null())
            .map(|_| field(raw, "arguments"))
            .transpose()?;
        if item.call.is_none() {
            if !self.call_ids.insert(id.to_owned()) {
                return Err(protocol("openai_duplicate_call_id"));
            }
            let part = self.state.start(self.kinds.call(name, Some(id)), events)?;
            item.call = Some(Function {
                id: id.into(),
                name: name.into(),
                arguments: Fragment::new(part, FragmentKind::Arguments),
            });
        }
        let call = item.call.as_mut().ok_or_else(invalid)?;
        if call.id != id || call.name != name {
            return Err(protocol("openai_conflicting_call_metadata"));
        }
        if closure == Closure::Complete {
            call.arguments.require_present_final(arguments)?;
        }
        if matches!(closure, Closure::Explicit | Closure::Complete)
            || (closure == Closure::Incomplete && raw["status"] == "completed")
        {
            call.arguments.close(arguments, events)?;
        } else if closure == Closure::Added
            && let Some(arguments) = arguments
        {
            call.arguments.delta(arguments, events)?;
        }
        Ok(())
    }

    fn search_output(
        &mut self,
        index: usize,
        raw: &Value,
        closure: Closure,
        events: &mut Events,
    ) -> DecodeResult {
        if closure == Closure::Added
            || closure == Closure::Incomplete
            || self.items[&index].complete
        {
            return Ok(());
        }
        if !raw["tools"].is_array() || !server_search(raw) {
            return Err(invalid());
        }
        // Hosted searches normally have null call IDs. Match in output order, never
        // fabricate a result from a completed call without its distinct output item.
        let native = self
            .items
            .range_mut(..index)
            .find_map(|(_, item)| {
                let native = item.native.as_mut()?;
                let call = native.completed.as_ref()?;
                (item.kind == "tool_search_call"
                    && !native.observed.result_observed
                    && call["call_id"] == raw["call_id"])
                    .then_some(native)
            })
            .ok_or_else(invalid)?;
        let part = self.state.start(
            PartKind::NativeResult {
                call: native.part,
                provider_call_id: native.observed.provider_call_id.clone(),
            },
            events,
        )?;
        events.push_back(ProviderEvent::PartEnd {
            id: part,
            value: Some(PartValue::Json(raw.clone())),
        });
        native.observed.result_observed = true;
        self.frame_native.push(native.observed.clone());
        Ok(())
    }

    fn native_item(
        &mut self,
        index: usize,
        raw: &Value,
        closure: Closure,
        events: &mut Events,
    ) -> DecodeResult {
        let item = self.items.get_mut(&index).ok_or_else(invalid)?;
        let native = item.native.as_mut().ok_or_else(invalid)?;
        if closure == Closure::Added
            || closure == Closure::Incomplete && raw["status"] != "completed"
        {
            return Ok(());
        }
        if item.kind == "tool_search_call" && !server_search(raw)
            || item.kind == "mcp_list_tools" && !raw["tools"].is_array()
            || raw["status"] != "completed"
                && !matches!(item.kind.as_str(), "mcp_list_tools" | "mcp_call")
        {
            return Err(invalid());
        }
        if let Some(previous) = &native.completed {
            if !same_snapshot(previous, raw) {
                return Err(protocol("openai_conflicting_native_snapshot"));
            }
            return Ok(());
        }
        let image = (item.kind == "image_generation_call")
            .then(|| generated_image(raw))
            .transpose()?;
        let mut payload = raw.clone();
        if image.is_some() {
            payload
                .as_object_mut()
                .ok_or_else(invalid)?
                .remove("result");
        }
        events.push_back(ProviderEvent::PartEnd {
            id: native.part,
            value: Some(PartValue::Json(raw.clone())),
        });
        native.completed = Some(raw.clone());
        item.complete = true;
        if item.kind == "tool_search_call" {
            return Ok(());
        }
        let part = self.state.start(
            PartKind::NativeResult {
                call: native.part,
                provider_call_id: item.id.clone(),
            },
            events,
        )?;
        events.push_back(ProviderEvent::PartEnd {
            id: part,
            value: Some(PartValue::Json(payload)),
        });
        if let Some(image) = image {
            let id = self.state.start(PartKind::Media, events)?;
            events.push_back(ProviderEvent::PartEnd {
                id,
                value: Some(PartValue::Content(image)),
            });
        }
        native.observed.result_observed = true;
        self.frame_native.push(native.observed.clone());
        Ok(())
    }
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum Closure {
    Added,
    Delta,
    Explicit,
    Complete,
    Incomplete,
}

fn same_snapshot(left: &Value, right: &Value) -> bool {
    // The final envelope can add transport metadata such as annotations or logprobs.
    // Compare facts used for output, replay and native effects, including their order.
    let same_fields = |fields: &[&str]| fields.iter().all(|&key| left[key] == right[key]);
    let same_status = match (left.get("status"), right.get("status")) {
        (None, Some(status)) | (Some(status), None) => status == "completed",
        (left, right) => left == right,
    };
    if !same_fields(&[
        "id",
        "type",
        "call_id",
        "name",
        "arguments",
        "encrypted_content",
        "text",
        "refusal",
        "action",
        "queries",
        "results",
        "outputs",
        "code",
        "container_id",
        "result",
        "output_format",
        "tools",
        "execution",
        "server_label",
        "output",
        "error",
    ]) || !same_status
    {
        return false;
    }
    let keys: &[_] = match left["type"].as_str() {
        Some("message") => &["content"],
        Some("reasoning") => &["summary", "content"],
        _ => return true,
    };
    keys.iter()
        .all(|&key| match (left[key].as_array(), right[key].as_array()) {
            (Some(a), Some(b)) => {
                a.len() == b.len()
                    && a.iter().zip(b).all(|(a, b)| {
                        ["type", "text", "refusal"]
                            .into_iter()
                            .all(|field| a[field] == b[field])
                    })
            }
            (None, Some(parts)) | (Some(parts), None)
                if key == "content" && left["type"] == "reasoning" =>
            {
                parts.is_empty() && (left[key].is_null() || right[key].is_null())
            }
            _ => left[key] == right[key],
        })
}

fn valid_response_id(id: &str) -> bool {
    id.starts_with("resp_")
        && id.len() > 5
        && id.len() <= 256
        && id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-')
}

pub(super) fn native_kind(kind: &str) -> Option<&'static str> {
    Some(match kind {
        "web_search_call" => "web_search",
        "file_search_call" => "file_search",
        "code_interpreter_call" => "code_interpreter",
        "tool_search_call" => "tool_search",
        "mcp_call" | "mcp_list_tools" => "mcp",
        "image_generation_call" => "image_generation",
        _ => return None,
    })
}

pub(super) fn server_search(item: &Value) -> bool {
    item.get("execution").is_none_or(|mode| mode == "server")
        && (item["call_id"].is_null() || item["call_id"].as_str().is_some_and(|id| !id.is_empty()))
}

fn generated_image(item: &Value) -> DecodeResult<Content> {
    const MAX_BYTES: usize = 16 * 1024 * 1024;
    let encoded = field(item, "result")?;
    if encoded.is_empty() || encoded.len() > MAX_BYTES.div_ceil(3) * 4 {
        return Err(invalid());
    }
    let bytes = STANDARD.decode(encoded).map_err(|_| invalid())?;
    if bytes.len() > MAX_BYTES {
        return Err(invalid());
    }
    let mime = match item.get("output_format").and_then(Value::as_str) {
        Some("jpeg" | "jpg") => "image/jpeg",
        Some("webp") => "image/webp",
        Some("png") | None => "image/png",
        _ => return Err(invalid()),
    };
    Ok(Content::Image {
        media_type: mime.into(),
        source: MediaSource::Bytes(BytesValue::Inline(Bytes::from(bytes))),
        detail: None,
    })
}

fn text_field(kind: FragmentKind) -> &'static str {
    if kind == FragmentKind::Refusal {
        "refusal"
    } else {
        "text"
    }
}

fn find_item<'a>(items: &'a mut BTreeMap<usize, Item>, wire: &Value) -> DecodeResult<&'a mut Item> {
    let item = items
        .get_mut(&index(wire, "output_index")?)
        .ok_or_else(invalid)?;
    if item.id != nonempty(wire, "item_id")? {
        return Err(protocol("openai_conflicting_item_id"));
    }
    Ok(item)
}

fn update_fragment(
    item: &mut Item,
    index: usize,
    kind: FragmentKind,
    value: Option<&str>,
    closure: Closure,
    state: &mut EventState,
    events: &mut Events,
) -> DecodeResult {
    use std::collections::btree_map::Entry;
    let key = index
        .checked_mul(2)
        .and_then(|index| index.checked_add(usize::from(kind == FragmentKind::Raw)))
        .ok_or_else(invalid)?;
    let fragment = match item.fragments.entry(key) {
        Entry::Occupied(value) => value.into_mut(),
        Entry::Vacant(entry) => {
            let source = if matches!(kind, FragmentKind::Summary | FragmentKind::Raw) {
                Some((item.index, u32::try_from(index).map_err(|_| invalid())?))
            } else {
                None
            };
            entry.insert(Fragment::start(state, kind, source, events)?)
        }
    };
    if fragment.kind() != kind {
        return Err(protocol("openai_conflicting_content_type"));
    }
    match closure {
        Closure::Explicit if kind == FragmentKind::Json => fragment.defer_json(value),
        Closure::Explicit | Closure::Complete => fragment.close(value, events),
        Closure::Added | Closure::Delta => {
            value.map_or(Ok(()), |value| fragment.delta(value, events))
        }
        Closure::Incomplete if fragment.closed() => fragment.close(value, events),
        Closure::Incomplete => {
            // Truncation never turns a partial JSON value into a complete product output.
            if kind == FragmentKind::Json {
                return Ok(());
            }
            fragment.close(value, events)
        }
    }
}
