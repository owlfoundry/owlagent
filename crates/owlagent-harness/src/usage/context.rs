use owlagent_core::{
    CallArguments, Content, ContextBreakdown, ContextGroup, ContextOccurrence, ContextTextKind,
    Message, RequestPart, ResponsePart, UnmeasuredMedia,
};
use owlagent_model::{OutputRequirement, PreparedModelRequest};

/// Measures the effective projection; private replay artifacts and media locations are not text.
pub(crate) fn measure(request: &PreparedModelRequest) -> Option<ContextBreakdown> {
    let mut projection = Occurrences::default();
    for instruction in request.instructions() {
        projection.add(&instruction.content, ContextGroup::System)?;
    }
    let outputs = match request.output() {
        OutputRequirement::OutputTool { declarations, .. } => declarations.as_slice(),
        _ => &[],
    };
    for tool in request.tools().iter().chain(outputs) {
        projection
            .structured
            .push((ContextGroup::Tools, serde_json::to_string(tool).ok()?));
    }
    let mut calls: usize = 0;
    for message in &request.history().messages {
        match message {
            Message::Request(request) => {
                for part in &request.parts {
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
                    projection.add(items, group)?;
                }
            }
            Message::Response(response) => {
                for part in &response.parts {
                    let (name, arguments) = match part {
                        ResponsePart::Content(item) => {
                            projection
                                .add(std::slice::from_ref(item), ContextGroup::Conversation)?;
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
        .map(|(group, text)| ContextOccurrence {
            group: *group,
            version: None,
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
    structured: Vec<(ContextGroup, String)>,
    media: Vec<UnmeasuredMedia>,
}

impl<'a> Occurrences<'a> {
    fn add(&mut self, items: &'a [Content], group: ContextGroup) -> Option<()> {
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
                        .push((group, serde_json::to_string(value).ok()?));
                    continue;
                }
                Content::Audio { .. } => {
                    self.media.push(UnmeasuredMedia::Audio);
                    continue;
                }
                _ => {
                    self.media.push(UnmeasuredMedia::Other);
                    continue;
                }
            };
            self.borrowed.push(ContextOccurrence {
                group,
                version: None,
                text,
            });
        }
        Some(())
    }
}
