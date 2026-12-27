use owlagent_core::{
    CallArguments, Content, ContextBreakdown, ContextGroup, ContextOccurrence, ContextTextKind,
    Message, RequestPart, ResponsePart, UnmeasuredMedia,
};
use owlagent_model::{OutputRequirement, PreparedModelRequest};

/// Measures the effective projection; private replay artifacts and media locations are not text.
pub(crate) fn measure(
    request: &PreparedModelRequest,
    sidecar: &crate::run::projection::Sidecar,
) -> Option<ContextBreakdown> {
    let mut projection = Occurrences::default();
    for instruction in request.instructions() {
        projection.add(&instruction.content, ContextGroup::System, None)?;
    }
    let outputs = match request.output() {
        OutputRequirement::OutputTool { declarations, .. } => declarations.as_slice(),
        _ => &[],
    };
    for tool in request.tools().iter().chain(outputs) {
        projection
            .structured
            .push((ContextGroup::Tools, serde_json::to_string(tool).ok()?, None));
    }
    let mut calls: usize = 0;
    for (message_index, message) in request.history().messages.iter().enumerate() {
        match message {
            Message::Request(request) => {
                for (part_index, part) in request.parts.iter().enumerate() {
                    let (items, group) = match part {
                        RequestPart::Instructions { content, .. } => {
                            (content, ContextGroup::System)
                        }
                        RequestPart::UserInput { content, .. }
                        | RequestPart::RetryPrompt { content, .. } => {
                            (content, ContextGroup::Conversation)
                        }
                        RequestPart::Continuation { context, .. } => {
                            (context, ContextGroup::RuntimeState)
                        }
                        RequestPart::ToolReturn(result) => {
                            (&result.content, ContextGroup::ToolCalls)
                        }
                    };
                    let (group, version) = sidecar
                        .get(&(message_index, part_index))
                        .map_or((group, None), |(group, version)| {
                            (*group, Some(version.as_str()))
                        });
                    projection.add(items, group, version)?;
                }
            }
            Message::Response(response) => {
                for part in &response.parts {
                    let (name, arguments) = match part {
                        ResponsePart::Content(item) => {
                            projection.add(
                                std::slice::from_ref(item),
                                ContextGroup::Conversation,
                                None,
                            )?;
                            continue;
                        }
                        ResponsePart::ToolCall(call) => (&call.tool_name, call.arguments.as_ref()),
                        ResponsePart::OutputCall(call) => {
                            (&call.output_name, call.arguments.as_ref())
                        }
                        _ => continue,
                    };
                    calls = calls.checked_add(1)?;
                    projection.borrowed.push(ContextOccurrence {
                        group: ContextGroup::ToolCalls,
                        version: None,
                        text: ContextTextKind::Text(name),
                    });
                    if let Some(arguments) = arguments {
                        let text = match arguments {
                            CallArguments::Json(value) => ContextTextKind::Arguments(value),
                            CallArguments::InvalidRaw(raw) => ContextTextKind::Text(raw),
                        };
                        projection.borrowed.push(ContextOccurrence {
                            group: ContextGroup::ToolCalls,
                            version: None,
                            text,
                        });
                    }
                }
            }
        }
    }
    let structured = projection
        .structured
        .iter()
        .map(|(group, text, version)| ContextOccurrence {
            group: *group,
            version: *version,
            text: ContextTextKind::Text(text),
        });
    ContextBreakdown::measure(
        projection.borrowed.into_iter().chain(structured),
        calls,
        projection.media,
    )
    .ok()
}

#[derive(Default)]
struct Occurrences<'a> {
    borrowed: Vec<ContextOccurrence<'a>>,
    structured: Vec<(ContextGroup, String, Option<&'a str>)>,
    media: Vec<UnmeasuredMedia>,
}

impl<'a> Occurrences<'a> {
    fn add(
        &mut self,
        items: &'a [Content],
        group: ContextGroup,
        version: Option<&'a str>,
    ) -> Option<()> {
        for item in items {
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
                    self.media.push(match media {
                        Content::Audio { .. } => UnmeasuredMedia::Audio,
                        Content::Image { .. } => UnmeasuredMedia::Image,
                        Content::Video { .. } => UnmeasuredMedia::Video,
                        Content::Document { .. } => UnmeasuredMedia::Document,
                        _ => UnmeasuredMedia::Other,
                    });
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
