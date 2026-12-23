use std::collections::{BTreeMap, BTreeSet};

use bytes::Bytes;
use owlagent_core::{CallKey, PartRange, ResponseId};
use serde_json::Value;

use crate::{
    FinishReason, NativeEffectEvidence, OutputRequirement, PartId, PartKind, PartValue,
    ProviderEvent, ReplayBytes, stream::protocol,
};

use super::super::output::OutputKinds;
use super::{REASONING_REPLAY_ARTIFACT, rejection};

use super::events::{
    DecodeResult, EventState, Events, Fragment, FragmentKind, field, finish, index, invalid,
    nonempty,
};

pub(super) struct ResponsesDecoder {
    state: EventState,
    response: ResponseId,
    frame_native: Vec<NativeEffectEvidence>,
    kinds: OutputKinds,
    items: BTreeMap<usize, Item>,
    item_ids: BTreeSet<String>,
    call_ids: BTreeSet<String>,
    public_encrypted: Option<String>,
    refusal: bool,
}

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

struct Function {
    id: String,
    name: String,
    arguments: Fragment,
}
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
        }
    }

    #[expect(
        clippy::too_many_lines,
        reason = "one closed mapping for the provider event vocabulary"
    )]
    pub(super) fn step(&mut self, wire: &Value, events: &mut Events) -> DecodeResult {
        let kind = field(wire, "type")?;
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
            "response.reasoning_summary_text.delta" | "response.reasoning_summary_text.done" => {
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
                    index(wire, "summary_index")?,
                    FragmentKind::Summary,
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
        if (kind == FragmentKind::Summary && item.kind != "reasoning")
            || (kind != FragmentKind::Summary && item.kind != "message")
        {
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
            "message" | "reasoning" | "function_call" => None,
            "web_search_call" | "file_search_call" | "code_interpreter_call" => {
                let tool = kind.strip_suffix("_call").ok_or_else(invalid)?;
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
        let id = nonempty(raw, "id")?;
        let kind = field(raw, "type")?;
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
            _ => self.native_item(index, raw, closure, events)?,
        }
        let item = self.items.get_mut(&index).ok_or_else(invalid)?;
        if !is_native(kind) && exact_done {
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
        let summary = raw["type"] == "reasoning";
        let key = if summary { "summary" } else { "content" };
        if !summary && raw.get("role").is_some_and(|role| role != "assistant") {
            return Err(invalid());
        }
        if matches!(closure, Closure::Explicit | Closure::Complete) && !raw[key].is_array() {
            return Err(protocol("openai_incomplete_output_snapshot"));
        }
        if let Some(parts) = raw[key].as_array() {
            for (position, part) in parts.iter().enumerate() {
                let kind = if summary {
                    if part["type"] != "summary_text" {
                        return Err(invalid());
                    }
                    FragmentKind::Summary
                } else {
                    self.text_kind(field(part, "type")?)?
                };
                update_fragment(
                    self.items.get_mut(&index).ok_or_else(invalid)?,
                    position,
                    kind,
                    if matches!(closure, Closure::Explicit | Closure::Complete) {
                        Some(field(part, text_field(kind))?)
                    } else {
                        part.get(text_field(kind)).and_then(Value::as_str)
                    },
                    closure,
                    &mut self.state,
                    events,
                )?;
            }
            if matches!(closure, Closure::Explicit | Closure::Complete)
                && self.items[&index]
                    .fragments
                    .keys()
                    .any(|&part| part >= parts.len())
            {
                return Err(protocol("openai_incomplete_output_snapshot"));
            }
        }
        if summary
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

    fn native_item(
        &mut self,
        index: usize,
        raw: &Value,
        closure: Closure,
        events: &mut Events,
    ) -> DecodeResult {
        let item = self.items.get_mut(&index).ok_or_else(invalid)?;
        let native = item.native.as_mut().ok_or_else(invalid)?;
        if closure == Closure::Added || raw["status"] != "completed" {
            return Ok(());
        }
        if let Some(previous) = &native.completed {
            if !same_snapshot(previous, raw) {
                return Err(protocol("openai_conflicting_native_snapshot"));
            }
            return Ok(());
        }
        let payload = PartValue::Json(raw.clone());
        events.push_back(ProviderEvent::PartEnd {
            id: native.part,
            value: Some(payload.clone()),
        });
        let part = self.state.start(
            PartKind::NativeResult {
                call: native.part,
                provider_call_id: item.id.clone(),
            },
            events,
        )?;
        events.push_back(ProviderEvent::PartEnd {
            id: part,
            value: Some(payload),
        });
        native.observed.result_observed = true;
        self.frame_native.push(native.observed.clone());
        native.completed = Some(raw.clone());
        item.complete = true;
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
    ]) || !same_status
    {
        return false;
    }
    let key = match left["type"].as_str() {
        Some("message") => "content",
        Some("reasoning") => "summary",
        _ => return true,
    };
    match (left[key].as_array(), right[key].as_array()) {
        (Some(a), Some(b)) => {
            a.len() == b.len()
                && a.iter().zip(b).all(|(a, b)| {
                    ["type", "text", "refusal"]
                        .into_iter()
                        .all(|field| a[field] == b[field])
                })
        }
        _ => left[key] == right[key],
    }
}

fn is_native(kind: &str) -> bool {
    matches!(
        kind,
        "web_search_call" | "file_search_call" | "code_interpreter_call"
    )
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
    let fragment = match item.fragments.entry(index) {
        Entry::Occupied(value) => value.into_mut(),
        Entry::Vacant(entry) => {
            let source = if kind == FragmentKind::Summary {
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
