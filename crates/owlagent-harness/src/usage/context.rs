use std::{
    cmp::Reverse,
    collections::{BTreeMap, VecDeque},
};

use owlagent_core::{
    CallArguments, CallDisposition, CallKey, Content, ContextBreakdown, ContextGroup,
    ContextItemUsage, ContextOccurrence, ContextTextKind, InstructionSource, Message, RequestPart,
    ResponsePart, UnmeasuredMedia,
};
use owlagent_model::{OutputRequirement, PreparedModelRequest};
use serde_json::Value;

const DETAILS_BYTES: usize = 24 * 1024;

/// Measures the effective projection; private replay artifacts and media locations are not text.
pub(crate) fn measure(
    request: &PreparedModelRequest,
    sidecar: &crate::run::projection::Sidecar,
) -> Option<ContextBreakdown> {
    let mut projection = Occurrences::default();
    for (index, instruction) in request.instructions().iter().enumerate() {
        let detail = sidecar
            .get(&(usize::MAX, index))
            .map(|(_, key)| key.as_str());
        projection.add(&instruction.content, ContextGroup::System, None, detail)?;
    }
    let outputs = match request.output() {
        OutputRequirement::OutputTool { declarations, .. } => declarations.as_slice(),
        _ => &[],
    };
    for tool in request.tools().iter().chain(outputs) {
        let text = serde_json::to_string(tool).ok()?;
        projection
            .details
            .add(ContextGroup::Tools, tool.name(), chars(&text));
        projection
            .structured
            .push((ContextGroup::Tools, text, None));
    }
    let proxy = request.tools().iter().any(|tool| {
        matches!(tool.name(), "call_tool" | "call")
            && tool
                .input_schema()
                .and_then(|schema| schema.get("properties"))
                .is_some_and(|props| {
                    props.get("group").is_some()
                        && (props.get("name").is_some() || props.get("tool").is_some())
                        && props.get("arguments").is_some()
                })
    });
    let mut calls = BTreeMap::new();
    for (message_index, message) in request.history().messages.iter().enumerate() {
        match message {
            Message::Request(request) => {
                for (part_index, part) in request.parts.iter().enumerate() {
                    projection.request_part(
                        part,
                        sidecar.get(&(message_index, part_index)),
                        &calls,
                    )?;
                }
            }
            Message::Response(response) => {
                for part in &response.parts {
                    projection.response_part(part, proxy, &mut calls)?;
                }
            }
        }
    }
    projection.finish(calls.len())
}

impl Occurrences<'_> {
    fn finish(self, calls: usize) -> Option<ContextBreakdown> {
        let structured = self
            .structured
            .iter()
            .map(|(group, text, version)| ContextOccurrence {
                group: *group,
                version: *version,
                text: ContextTextKind::Text(text),
            });
        let mut report = ContextBreakdown::measure(
            self.borrowed.into_iter().chain(structured),
            calls,
            self.media.keys().map(|(_, kind)| *kind),
        )
        .ok()?;
        for ((group, kind), count) in self.media {
            report
                .groups
                .entry(group)
                .or_default()
                .unmeasured_media
                .insert(kind, count);
        }
        if let Some(characters) = self.visible_reasoning_characters {
            report
                .groups
                .get_mut(&ContextGroup::Conversation)?
                .visible_reasoning_characters = Some(characters);
        }
        if self.text_result_chars != 0 {
            let total = report
                .groups
                .get_mut(&ContextGroup::ToolCalls)?
                .items
                .get_mut("total")?;
            *total.result_characters.get_or_insert(0) += self.text_result_chars;
        }
        self.details.attach(&mut report)?;
        Some(report)
    }
}

struct CallDetail {
    label: String,
    memory: Option<String>,
}

#[derive(Default)]
struct Occurrences<'a> {
    borrowed: Vec<ContextOccurrence<'a>>,
    structured: Vec<(ContextGroup, String, Option<&'a str>)>,
    media: BTreeMap<(ContextGroup, UnmeasuredMedia), u64>,
    visible_reasoning_characters: Option<u64>,
    details: Details,
    text_result_chars: u64,
}

impl<'a> Occurrences<'a> {
    fn response_part(
        &mut self,
        part: &'a ResponsePart,
        proxy: bool,
        calls: &mut BTreeMap<CallKey, CallDetail>,
    ) -> Option<()> {
        match part {
            ResponsePart::ToolCall(call) => {
                let target = self.call(&call.tool_name, call.arguments.as_ref(), proxy)?;
                calls.insert(call.key.clone(), target);
            }
            ResponsePart::OutputCall(call) => {
                let target = self.call(&call.output_name, call.arguments.as_ref(), false)?;
                calls.insert(call.key.clone(), target);
            }
            ResponsePart::Content(item) => self.add(
                std::slice::from_ref(item),
                ContextGroup::Conversation,
                None,
                None,
            )?,
            ResponsePart::Reasoning { text, .. } => {
                self.borrowed.push(ContextOccurrence {
                    group: ContextGroup::Conversation,
                    version: None,
                    text: ContextTextKind::Text(text),
                });
                let length = chars(text);
                *self.visible_reasoning_characters.get_or_insert(0) += length;
                self.details
                    .add(ContextGroup::Conversation, "reasoning", length);
            }
            _ => (),
        }
        Some(())
    }

    fn request_part(
        &mut self,
        part: &'a RequestPart,
        sidecar: Option<&'a (ContextGroup, String)>,
        calls: &BTreeMap<CallKey, CallDetail>,
    ) -> Option<()> {
        let (items, mut group, label) = match part {
            RequestPart::Instructions {
                content, source, ..
            } => {
                let label = match source {
                    InstructionSource::Definition => None,
                    InstructionSource::Capability(name) => Some(format!("capability:{name}")),
                    InstructionSource::Toolset(name) => Some(format!("toolset:{name}")),
                };
                (content, ContextGroup::System, label)
            }
            RequestPart::UserInput { content, .. } | RequestPart::RetryPrompt { content, .. } => {
                (content, ContextGroup::Conversation, None)
            }
            RequestPart::Continuation {
                context, reason, ..
            } => {
                let label = matches!(reason.as_str(), "compaction" | "context_recovery")
                    .then(|| reason.clone());
                (context, ContextGroup::RuntimeState, label)
            }
            RequestPart::ToolReturn(result) => {
                let target = calls.get(&result.call);
                let memory = target
                    .and_then(|target| target.memory.as_deref())
                    .filter(|_| result.disposition == CallDisposition::Returned);
                let total = result.content.iter().map(content_chars).sum::<u64>();
                if let Some(target) = target {
                    let detail = self.details.item(ContextGroup::ToolCalls, &target.label);
                    *detail.result_characters.get_or_insert(0) += total;
                    if memory.is_none() {
                        detail.characters += total;
                    }
                }
                if let Some(mount) = memory {
                    (
                        &result.content,
                        ContextGroup::Memory,
                        Some(mount.to_owned()),
                    )
                } else {
                    self.text_result_chars += result
                        .content
                        .iter()
                        .filter(|item| !matches!(item, Content::Structured { .. }))
                        .map(content_chars)
                        .sum::<u64>();
                    (&result.content, ContextGroup::ToolCalls, None)
                }
            }
        };
        let mut version = None;
        let label = if let Some((kind, key)) = sidecar {
            group = *kind;
            version = Some(key.as_str());
            source_label(group, key).or(label)
        } else {
            label
        };
        self.add(items, group, version, label.as_deref())
    }

    fn call(
        &mut self,
        name: &'a str,
        arguments: Option<&'a CallArguments>,
        proxy: bool,
    ) -> Option<CallDetail> {
        let json = match arguments {
            Some(CallArguments::Json(value)) => Some(value),
            _ => None,
        };
        let mut label = name.to_owned();
        let mut tool = name;
        let mut inner = json;
        if proxy
            && matches!(name, "call" | "call_tool")
            && let Some(value) = json
            && let (Some(group), Some(target), Some(payload)) = (
                value["group"].as_str(),
                value["name"].as_str().or_else(|| value["tool"].as_str()),
                value.get("arguments"),
            )
        {
            label = format!("{group}.{target}");
            tool = target;
            inner = Some(payload);
        }
        let memory = match tool {
            "memory_file_view" | "memory_file_grep" => inner
                .and_then(|value| value["mount"].as_str())
                .map(|mount| format!("file:mount:{mount}")),
            "memory_record_search" | "memory_record_list" => inner
                .and_then(|value| value["mount"].as_str())
                .map(str::to_owned),
            _ => None,
        };
        self.borrowed.push(ContextOccurrence {
            group: ContextGroup::ToolCalls,
            version: None,
            text: ContextTextKind::Text(name),
        });
        let mut length = 0;
        if let Some(arguments) = arguments {
            let text = match arguments {
                CallArguments::Json(value) => {
                    length = chars(&serde_json::to_string(inner.unwrap_or(value)).ok()?);
                    ContextTextKind::Arguments(value)
                }
                CallArguments::InvalidRaw(raw) => {
                    length = chars(raw);
                    ContextTextKind::Text(raw)
                }
            };
            self.borrowed.push(ContextOccurrence {
                group: ContextGroup::ToolCalls,
                version: None,
                text,
            });
        }
        let detail = self.details.item(ContextGroup::ToolCalls, &label);
        detail.characters += chars(name) + length;
        *detail.calls.get_or_insert(0) += 1;
        *detail.argument_characters.get_or_insert(0) += length;
        Some(CallDetail { label, memory })
    }

    fn add(
        &mut self,
        items: &'a [Content],
        group: ContextGroup,
        version: Option<&'a str>,
        label: Option<&str>,
    ) -> Option<()> {
        for item in items {
            if let Some(label) = label {
                let length = content_chars(item);
                if length != 0 {
                    self.details.add(group, label, length);
                }
            }
            let text = match item {
                Content::Text(text)
                | Content::Speech {
                    transcript: text, ..
                } => ContextTextKind::Text(text),
                Content::Structured { value, .. } if group == ContextGroup::ToolCalls => {
                    ContextTextKind::Result(value)
                }
                Content::Structured { value, .. } => {
                    self.structured
                        .push((group, serde_json::to_string(value).ok()?, version));
                    continue;
                }
                media => {
                    let kind = match media {
                        Content::Audio { .. } => UnmeasuredMedia::Audio,
                        Content::Image { .. } => UnmeasuredMedia::Image,
                        Content::Video { .. } => UnmeasuredMedia::Video,
                        Content::Document { .. } => UnmeasuredMedia::Document,
                        _ => UnmeasuredMedia::Other,
                    };
                    *self.media.entry((group, kind)).or_default() += 1;
                    continue;
                }
            };
            self.borrowed.push(ContextOccurrence {
                group,
                version,
                text,
            });
        }
        Some(())
    }
}

fn chars(text: &str) -> u64 {
    text.chars().count() as u64
}

fn content_chars(content: &Content) -> u64 {
    match content {
        Content::Text(text)
        | Content::Speech {
            transcript: text, ..
        } => chars(text),
        Content::Structured { value, .. } => chars(&value.to_string()),
        _ => 0,
    }
}

fn source_label(group: ContextGroup, key: &str) -> Option<String> {
    let value: Value = serde_json::from_str(key).ok()?;
    if group == ContextGroup::Skills {
        return value["source"].as_str().map(str::to_owned);
    }
    let owner = value.as_array()?.first()?.as_str()?;
    Some(
        if group == ContextGroup::Memory && owner == crate::capability::memory::FILE_OWNER {
            "file:automatic".into()
        } else {
            owner.to_owned()
        },
    )
}

#[derive(Default)]
struct Details(BTreeMap<ContextGroup, BTreeMap<String, ContextItemUsage>>);

impl Details {
    fn item(&mut self, group: ContextGroup, key: &str) -> &mut ContextItemUsage {
        let key = if key == "total" { "item:total" } else { key };
        self.0
            .entry(group)
            .or_default()
            .entry(key.to_owned())
            .or_default()
    }

    fn add(&mut self, group: ContextGroup, key: &str, length: u64) {
        let item = self.item(group, key);
        item.characters += length;
        *item.occurrences.get_or_insert(0) += 1;
    }

    fn attach(self, report: &mut ContextBreakdown) -> Option<()> {
        let mut queues = BTreeMap::new();
        for (group, details) in self.0 {
            let target = report.groups.get_mut(&group)?;
            target.omitted_items = u32::try_from(details.len()).ok()?;
            let mut ranked: Vec<_> = details.into_iter().collect();
            ranked.sort_by_key(|(_, item)| {
                Reverse(item.characters.max(item.result_characters.unwrap_or(0)))
            });
            queues.insert(group, VecDeque::from(ranked));
        }
        // Reserve the full omitted counts. Each added item reduces or removes that field.
        let mut bytes = serde_json::to_vec(report).ok()?.len();
        while queues.values().any(|queue| !queue.is_empty()) {
            for (group, queue) in &mut queues {
                let Some((key, item)) = queue.pop_front() else {
                    continue;
                };
                let target = report.groups.get_mut(group)?;
                let envelope = if target.items.is_empty() { 11 } else { 2 };
                let extra = envelope
                    + serde_json::to_vec(&key).ok()?.len()
                    + serde_json::to_vec(&item).ok()?.len();
                if bytes + extra <= DETAILS_BYTES {
                    target.items.insert(key, item);
                    target.omitted_items -= 1;
                    bytes += extra;
                }
            }
        }
        Some(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use owlagent_core::{ResponseId, ToolReturnPart};
    use serde_json::json;

    #[test]
    fn continuations_attribute_only_named_history_transformations() {
        let mut projection = Occurrences::default();
        let parts = ["compaction", "context_recovery", "untrusted"].map(|reason| {
            RequestPart::Continuation {
                source: owlagent_core::ContinuationSource::Transformation,
                reason: reason.into(),
                context: vec![Content::Text("data".into())],
                annotations: BTreeMap::new(),
            }
        });
        for part in &parts {
            projection
                .request_part(part, None, &BTreeMap::new())
                .unwrap();
        }
        let items = &projection.details.0[&ContextGroup::RuntimeState];
        assert_eq!(items["compaction"].characters, 4);
        assert_eq!(items["context_recovery"].characters, 4);
        assert!(!items.contains_key("untrusted"));
    }

    #[test]
    fn proxy_arguments_and_successful_memory_reads_are_attributed_separately() {
        let args = CallArguments::Json(
            json!({"group":"memory","name":"memory_file_view","arguments":{"mount":"notes","path":"tasks"}}),
        );
        let mut projection = Occurrences::default();
        let key = CallKey {
            response_id: ResponseId::new("response"),
            ordinal: 0,
        };
        let target = projection.call("call_tool", Some(&args), true).unwrap();
        let targets = BTreeMap::from([(key.clone(), target)]);
        let response = RequestPart::ToolReturn(ToolReturnPart {
            call: key,
            disposition: CallDisposition::Returned,
            content: vec![Content::Text("a note".into())],
            annotations: BTreeMap::new(),
        });
        projection.request_part(&response, None, &targets).unwrap();
        let calls = &projection.details.0[&ContextGroup::ToolCalls]["memory.memory_file_view"];
        assert_eq!(calls.calls, Some(1));
        assert_eq!(
            calls.argument_characters,
            Some(chars(r#"{"mount":"notes","path":"tasks"}"#))
        );
        assert_eq!(calls.result_characters, Some(6));
        assert_eq!(
            projection.details.0[&ContextGroup::Memory]["file:mount:notes"].characters,
            6
        );
        assert!(matches!(
            projection.borrowed.last(),
            Some(ContextOccurrence {
                group: ContextGroup::Memory,
                text: ContextTextKind::Text("a note"),
                ..
            })
        ));
    }

    #[test]
    fn projected_reasoning_and_media_counts_do_not_expose_payloads() {
        use owlagent_core::{MediaSource, ReasoningTextKind};
        let mut projection = Occurrences::default();
        let text = ResponsePart::Reasoning {
            kind: ReasoningTextKind::Summary,
            text: "🦉!".into(),
            provenance: "fixture".into(),
            annotations: BTreeMap::new(),
        };
        let media = Content::Image {
            source: MediaSource::Url("https://fixture.test/private/image".into()),
            media_type: "image/png".into(),
            detail: None,
        };
        let images = [media.clone(), media];
        projection
            .response_part(&text, false, &mut BTreeMap::new())
            .unwrap();
        projection
            .add(&images, ContextGroup::Memory, None, None)
            .unwrap();
        let report = projection.finish(0).unwrap();
        assert_eq!(report.counted_input_characters, 2);
        assert_eq!(
            report.groups[&ContextGroup::Conversation].visible_reasoning_characters,
            Some(2)
        );
        assert_eq!(report.groups[&ContextGroup::Memory].characters, 0);
        assert_eq!(
            report.groups[&ContextGroup::Memory].unmeasured_media[&UnmeasuredMedia::Image],
            2
        );
        assert!(report.unmeasured_content.contains(&UnmeasuredMedia::Image));
        assert!(!serde_json::to_string(&report).unwrap().contains("private"));
    }

    #[test]
    fn detail_limit_retains_largest_items_from_each_group_without_changing_totals() {
        let mut details = Details::default();
        let mut report = ContextBreakdown::default();
        let groups = [
            ContextGroup::System,
            ContextGroup::Skills,
            ContextGroup::Memory,
            ContextGroup::ToolCalls,
        ];
        for group in groups {
            report.groups.entry(group).or_default().characters = 10_000;
            for size in 1..=64 {
                details.add(group, &format!("{size:02}-{}", "🦉".repeat(60)), size);
            }
        }
        details.attach(&mut report).unwrap();
        let bytes = serde_json::to_vec(&report).unwrap().len();
        assert!(bytes > 23 * 1024 && bytes <= DETAILS_BYTES);
        for group in report.groups.values() {
            assert_eq!(group.characters, 10_000);
            assert!(group.items.values().any(|item| item.characters == 64));
            assert!(!group.items.values().any(|item| item.characters == 1));
            assert_eq!(group.items.len() + group.omitted_items as usize, 64);
        }
    }
}
