use owlagent_core::{
    Content, ContextBreakdown, ContextGroup, ContextOccurrence, ContextTextKind, Message,
    RequestPart, ResponsePart, UnmeasuredMedia,
};
use owlagent_model::PreparedModelRequest;

/// Measures the effective projection; private replay artifacts and media locations are not text.
pub(crate) fn measure(request: &PreparedModelRequest) -> Option<ContextBreakdown> {
    let mut projection = Occurrences::default();
    for instruction in request.instructions() {
        projection.add(&instruction.content, ContextGroup::System)?;
    }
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
                    if let ResponsePart::Content(item) = part {
                        projection.add(std::slice::from_ref(item), ContextGroup::Conversation)?;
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
        0,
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
