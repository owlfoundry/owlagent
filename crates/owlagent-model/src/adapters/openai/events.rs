use std::collections::{BTreeSet, VecDeque};

use owlagent_core::{
    ModalityUsage, RawUsageReport, SafeFailure, ServiceTier, SubsetInclusion, Usage, UsageCounter,
    UsageUpdateMode,
};
use serde_json::Value;

use crate::{
    FinishReason, Metadata, OutputRequirement, PartDelta, PartId, PartKind, PartValue,
    ProviderEvent, normalize_usage, stream::protocol,
};

pub(super) type Events = VecDeque<ProviderEvent>;
pub(super) type DecodeResult<T = ()> = Result<T, SafeFailure>;

pub(super) fn invalid() -> SafeFailure {
    protocol("openai_invalid_stream_event")
}

pub(super) fn field<'a>(value: &'a Value, field: &str) -> DecodeResult<&'a str> {
    value[field].as_str().ok_or_else(invalid)
}

pub(super) fn nonempty<'a>(value: &'a Value, key: &str) -> DecodeResult<&'a str> {
    let value = field(value, key)?;
    if value.is_empty() || value.len() > 1024 || value.chars().any(char::is_control) {
        Err(invalid())
    } else {
        Ok(value)
    }
}

pub(super) fn index(value: &Value, field: &str) -> DecodeResult<usize> {
    value[field]
        .as_u64()
        .and_then(|value| usize::try_from(value).ok())
        .ok_or_else(invalid)
}

pub(super) fn list<'a>(value: &'a Value, field: &str) -> DecodeResult<&'a [Value]> {
    value[field]
        .as_array()
        .map(Vec::as_slice)
        .ok_or_else(invalid)
}

#[derive(Default)]
pub(super) struct EventState {
    next_part: u32,
    pub(super) next_call: u32,
    position: u64,
    response_id: Option<String>,
}

impl EventState {
    pub(super) fn response_id(&self) -> Option<&str> {
        self.response_id.as_deref()
    }
    pub(super) fn start(&mut self, kind: PartKind, events: &mut Events) -> DecodeResult<PartId> {
        let id = self.next_part;
        self.next_part = id.checked_add(1).ok_or_else(invalid)?;
        if kind.is_call() {
            self.next_call = self.next_call.checked_add(1).ok_or_else(invalid)?;
        }
        events.push_back(ProviderEvent::PartStart { id, kind });
        Ok(id)
    }

    pub(super) fn observe(
        &mut self,
        value: &Value,
        chat: bool,
        events: &mut Events,
    ) -> DecodeResult {
        let id = optional_str(value, "id")?;
        if let Some(id) = id {
            if self.response_id.as_deref().is_some_and(|known| known != id) {
                return Err(protocol("openai_conflicting_response_id"));
            }
            self.response_id.get_or_insert_with(|| id.to_owned());
        }
        self.position = self.position.checked_add(1).ok_or_else(invalid)?;
        let update = Metadata {
            served_id: optional_str(value, "model")?.map(str::to_owned),
            provider_response_id: id.map(str::to_owned),
            service_tier: optional_str(value, "service_tier")?.map(ServiceTier::new),
        };
        let usage = if value["usage"].is_null() {
            None
        } else {
            Some(Box::new(normalize_usage(
                self.position,
                UsageUpdateMode::Cumulative,
                &usage_report(&value["usage"], chat)?,
            )))
        };
        if update != Metadata::default() || usage.is_some() {
            events.push_back(ProviderEvent::Metadata {
                update,
                usage,
                native_effects: Vec::new(),
            });
        }
        Ok(())
    }
}

fn optional_str<'a>(value: &'a Value, key: &str) -> DecodeResult<Option<&'a str>> {
    if value[key].is_null() {
        Ok(None)
    } else {
        Ok(Some(nonempty(value, key)?))
    }
}

fn usage_report(value: &Value, chat: bool) -> DecodeResult<RawUsageReport> {
    fn count(value: &Value, field: &str) -> DecodeResult<Option<u64>> {
        if value[field].is_null() {
            Ok(None)
        } else {
            value[field].as_u64().map(Some).ok_or_else(invalid)
        }
    }
    if !value.is_object() {
        return Err(invalid());
    }
    let (input_total, output_total, input_details, output_details) = if chat {
        (
            "prompt_tokens",
            "completion_tokens",
            "prompt_tokens_details",
            "completion_tokens_details",
        )
    } else {
        (
            "input_tokens",
            "output_tokens",
            "input_tokens_details",
            "output_tokens_details",
        )
    };
    let input = &value[input_details];
    let output = &value[output_details];
    let counts = Usage {
        input_tokens: count(value, input_total)?,
        output_tokens: count(value, output_total)?,
        cache_read_tokens: count(input, "cached_tokens")?,
        cache_write_tokens: count(input, "cache_write_tokens")?,
        reasoning_tokens: count(output, "reasoning_tokens")?,
        input_modalities: ModalityUsage {
            audio_tokens: count(input, "audio_tokens")?,
            other_tokens: None,
        },
        output_modalities: ModalityUsage {
            audio_tokens: count(output, "audio_tokens")?,
            other_tokens: None,
        },
        ..Usage::default()
    };
    let inclusion = [
        UsageCounter::CacheRead,
        UsageCounter::CacheWrite,
        UsageCounter::Reasoning,
        UsageCounter::InputAudio,
        UsageCounter::OutputAudio,
    ]
    .into_iter()
    .filter(|counter| counts.count(*counter).is_some())
    .map(|counter| (counter, SubsetInclusion::Inclusive))
    .collect();
    Ok(RawUsageReport { counts, inclusion })
}

pub(super) struct OutputKinds {
    outputs: BTreeSet<String>,
    structured: bool,
}

impl OutputKinds {
    pub(super) fn new(requirement: &OutputRequirement) -> Self {
        let outputs = match requirement {
            OutputRequirement::OutputTool { declarations, .. } => declarations
                .iter()
                .map(|declaration| declaration.name.clone())
                .collect(),
            _ => BTreeSet::new(),
        };
        Self {
            outputs,
            structured: matches!(requirement, OutputRequirement::Native { .. }),
        }
    }
    pub(super) fn call(&self, name: &str, id: &str) -> PartKind {
        let name = name.to_owned();
        let provider_call_id = Some(id.to_owned());
        if self.outputs.contains(&name) {
            PartKind::OutputCall {
                name,
                provider_call_id,
            }
        } else {
            PartKind::FunctionCall {
                name,
                provider_call_id,
            }
        }
    }
    pub(super) const fn text(&self) -> FragmentKind {
        if self.structured {
            FragmentKind::Json
        } else {
            FragmentKind::Text
        }
    }
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub(super) enum FragmentKind {
    Text,
    Json,
    Arguments,
    Summary,
    Refusal,
}

pub(super) struct Fragment {
    id: PartId,
    kind: FragmentKind,
    value: Option<String>,
    closed: bool,
    deferred: bool,
}

impl Fragment {
    pub(super) fn start(
        state: &mut EventState,
        kind: FragmentKind,
        summary_source: Option<(u32, u32)>,
        events: &mut Events,
    ) -> DecodeResult<Self> {
        let part = match kind {
            FragmentKind::Text | FragmentKind::Refusal => PartKind::Text,
            FragmentKind::Json => PartKind::Structured {
                role: "output".into(),
            },
            FragmentKind::Summary => PartKind::ReasoningSummary {
                provenance: "openai_responses".into(),
                item: summary_source.map(|(item, _)| item),
                summary_index: summary_source.map(|(_, summary)| summary),
            },
            FragmentKind::Arguments => return Err(invalid()),
        };
        Ok(Self::new(state.start(part, events)?, kind))
    }
    pub(super) const fn new(id: PartId, kind: FragmentKind) -> Self {
        Self {
            id,
            kind,
            value: None,
            closed: false,
            deferred: false,
        }
    }
    pub(super) const fn kind(&self) -> FragmentKind {
        self.kind
    }
    pub(super) const fn closed(&self) -> bool {
        self.closed
    }

    pub(super) fn delta(&mut self, delta: &str, events: &mut Events) -> DecodeResult {
        if self.closed || self.deferred {
            return Err(protocol("openai_delta_after_done"));
        }
        if delta.is_empty() {
            return Ok(());
        }
        self.value.get_or_insert_with(String::new).push_str(delta);
        let delta = match self.kind {
            FragmentKind::Arguments => PartDelta::Arguments(delta.to_owned()),
            FragmentKind::Json => PartDelta::Json(delta.to_owned()),
            _ => PartDelta::Text(delta.to_owned()),
        };
        events.push_back(ProviderEvent::PartDelta { id: self.id, delta });
        Ok(())
    }

    pub(super) fn defer_json(&mut self, final_value: Option<&str>) -> DecodeResult {
        if self
            .value
            .as_deref()
            .zip(final_value)
            .is_some_and(|(before, after)| before != after)
        {
            return Err(protocol("openai_conflicting_part_final"));
        }
        if self.value.is_none() {
            self.value = final_value.map(str::to_owned);
        }
        self.deferred = true;
        Ok(())
    }

    pub(super) fn require_present_final(&self, final_value: Option<&str>) -> DecodeResult {
        if final_value.is_none() && self.value.is_some() {
            return Err(protocol("openai_conflicting_part_final"));
        }
        Ok(())
    }

    pub(super) fn close(&mut self, final_value: Option<&str>, events: &mut Events) -> DecodeResult {
        if self
            .value
            .as_deref()
            .zip(final_value)
            .is_some_and(|(before, after)| before != after)
            || (self.closed && self.value.is_none() && final_value.is_some())
        {
            return Err(protocol("openai_conflicting_part_final"));
        }
        if self.closed {
            return Ok(());
        }
        let value = match (self.kind, final_value) {
            (FragmentKind::Json, Some(value)) => Some(PartValue::Json(
                serde_json::from_str(value).map_err(|_| invalid())?,
            )),
            (FragmentKind::Arguments, Some(value)) => Some(PartValue::Arguments(value.to_owned())),
            (_, Some(value)) => Some(PartValue::Text(value.to_owned())),
            (_, None) => None,
        };
        if self.value.is_none() {
            self.value = final_value.map(str::to_owned);
        }
        self.closed = true;
        events.push_back(ProviderEvent::PartEnd { id: self.id, value });
        Ok(())
    }
}

pub(super) fn finish(events: &mut Events, reason: FinishReason) {
    events.push_back(ProviderEvent::Finished {
        reason,
        safe_detail: None,
    });
}
