use std::collections::{BTreeMap, BTreeSet};

use bytes::Bytes;
use serde_json::Value;

use crate::{
    FinishReason, OutputRequirement, PartDelta, PartId, PartKind, ProviderEvent, ReplayBytes,
    stream::protocol,
};

use super::super::output::OutputKinds;
use super::events::{
    DecodeResult, EventState, Events, Fragment, FragmentKind, field, finish, index, invalid, list,
};

pub(super) struct ChatDecoder {
    state: EventState,
    kinds: OutputKinds,
    reasoning_field: Option<String>,
    reasoning: Option<PartId>,
    text: Option<Fragment>,
    refusal: bool,
    tools_by_index: BTreeMap<usize, usize>,
    tools: Vec<Tool>,
    finish: Option<FinishReason>,
}

#[derive(Default)]
struct Tool {
    id: String,
    name: String,
    pending_arguments: String,
    has_arguments: bool,
}

impl ChatDecoder {
    pub(super) fn new(output: &OutputRequirement, reasoning_field: Option<String>) -> Self {
        Self {
            state: EventState::default(),
            kinds: OutputKinds::new(output),
            reasoning_field,
            reasoning: None,
            text: None,
            refusal: false,
            tools_by_index: BTreeMap::new(),
            tools: Vec::new(),
            finish: None,
        }
    }

    pub(super) fn step(&mut self, value: &Value, events: &mut Events) -> DecodeResult {
        self.state.observe(value, true, events)?;
        if value["type"].as_str() == Some("error")
            || value.get("error").is_some_and(Value::is_object)
        {
            return Err(protocol("openai_provider_error"));
        }
        let choices = list(value, "choices")?;
        if choices.is_empty() {
            return Ok(());
        }
        if choices.len() != 1 || index(&choices[0], "index")? != 0 || self.finish.is_some() {
            return Err(protocol("openai_conflicting_chat_choice"));
        }
        let choice = &choices[0];
        if let Some(delta) = choice.get("delta").filter(|delta| !delta.is_null()) {
            self.delta(delta, events)?;
        }
        if let Some(raw) = choice.get("finish_reason").filter(|raw| !raw.is_null()) {
            self.finish = Some(match raw.as_str() {
                Some("stop") if self.tools.is_empty() => {
                    if self.refusal {
                        FinishReason::Filtered
                    } else {
                        FinishReason::Stop
                    }
                }
                Some("stop" | "tool_calls" | "function_call") if !self.tools.is_empty() => {
                    FinishReason::ToolRequest
                }
                Some("length") => FinishReason::OutputLimit,
                Some("context_length_exceeded" | "context_window_exceeded") => {
                    FinishReason::ContextExhausted
                }
                Some("content_filter") => FinishReason::Filtered,
                _ => return Err(protocol("openai_conflicting_chat_finish")),
            });
            if self.finish.is_some_and(|reason| !reason.truncated()) {
                self.emit_tools(events)?;
            }
        }
        Ok(())
    }

    pub(super) fn done(&mut self, events: &mut Events) -> DecodeResult {
        let reason = self
            .finish
            .ok_or_else(|| protocol("openai_chat_missing_finish_reason"))?;
        if let Some(text) = &mut self.text
            && !(reason.truncated() && text.kind() == FragmentKind::Json)
        {
            text.close(None, events)?;
        }
        if let Some(part) = self.reasoning {
            events.push_back(ProviderEvent::PartEnd {
                id: part,
                value: None,
            });
        }
        finish(events, reason);
        Ok(())
    }

    fn delta(&mut self, delta: &Value, events: &mut Events) -> DecodeResult {
        if !delta.is_object()
            || delta
                .get("role")
                .is_some_and(|role| role != "assistant" && !role.is_null())
            || delta
                .get("function_call")
                .is_some_and(|value| !value.is_null())
        {
            return Err(invalid());
        }
        if let Some(field) = &self.reasoning_field
            && let Some(value) = delta.get(field).filter(|value| !value.is_null())
        {
            let value = value.as_str().ok_or_else(invalid)?;
            if !value.is_empty() {
                let id = if let Some(part) = self.reasoning {
                    part
                } else {
                    let part = self.state.start(PartKind::PrivateReasoning, events)?;
                    self.reasoning = Some(part);
                    part
                };
                events.push_back(ProviderEvent::PartDelta {
                    id,
                    delta: PartDelta::Private(ReplayBytes::new(Bytes::copy_from_slice(
                        value.as_bytes(),
                    ))),
                });
            }
        }
        for name in ["content", "refusal"] {
            if let Some(value) = delta.get(name).filter(|value| !value.is_null()) {
                let value = value.as_str().ok_or_else(invalid)?;
                if value.is_empty() {
                    continue;
                }
                let kind = if name == "refusal" {
                    self.refusal = true;
                    FragmentKind::Refusal
                } else {
                    FragmentKind::answer(&self.kinds)
                };
                let fragment = match &mut self.text {
                    Some(part) if part.kind() == kind => part,
                    Some(_) => return Err(protocol("openai_conflicting_chat_content")),
                    slot @ None => {
                        slot.insert(Fragment::start(&mut self.state, kind, None, events)?)
                    }
                };
                fragment.delta(value, events)?;
            }
        }
        if let Some(tools) = delta.get("tool_calls").filter(|tools| !tools.is_null()) {
            for tool in tools.as_array().ok_or_else(invalid)? {
                self.tool(tool)?;
            }
        }
        Ok(())
    }

    fn tool(&mut self, wire: &Value) -> DecodeResult {
        if wire
            .get("type")
            .is_some_and(|value| value != "function" && !value.is_null())
        {
            return Err(invalid());
        }
        let index = index(wire, "index")?;
        let slot = *self.tools_by_index.entry(index).or_insert_with(|| {
            let position = self.tools.len();
            self.tools.push(Tool::default());
            position
        });
        let tool = &mut self.tools[slot];
        let function = &wire["function"];
        let id = (!wire["id"].is_null())
            .then(|| field(wire, "id"))
            .transpose()?;
        let name = (!function["name"].is_null())
            .then(|| field(function, "name"))
            .transpose()?;
        let repeated_pair = matches!((id, name), (Some(id), Some(name))
            if !id.is_empty() && !name.is_empty() && tool.id == id && tool.name == name);
        if !repeated_pair {
            tool.id.push_str(id.unwrap_or_default());
            tool.name.push_str(name.unwrap_or_default());
        }
        if function
            .get("arguments")
            .is_some_and(|value| !value.is_null())
        {
            tool.pending_arguments
                .push_str(field(function, "arguments")?);
            tool.has_arguments = true;
        }
        if tool.id.len() > 1024 || tool.name.len() > 1024 {
            return Err(invalid());
        }
        Ok(())
    }

    fn emit_tools(&mut self, events: &mut Events) -> DecodeResult {
        let mut ids = BTreeSet::new();
        for tool in &self.tools {
            if tool.id.is_empty()
                || tool.name.is_empty()
                || tool.id.chars().any(char::is_control)
                || tool.name.chars().any(char::is_control)
                || !ids.insert(&tool.id)
            {
                return Err(protocol("openai_incomplete_chat_tool_metadata"));
            }
            let part = self
                .state
                .start(self.kinds.call(&tool.name, Some(&tool.id)), events)?;
            let mut fragment = Fragment::new(part, FragmentKind::Arguments);
            fragment.close(
                tool.has_arguments
                    .then_some(tool.pending_arguments.as_str()),
                events,
            )?;
        }
        Ok(())
    }
}
