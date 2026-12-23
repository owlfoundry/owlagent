use owlagent_core::{
    Content, ContextBreakdown, ContextGroup, ContextOccurrence, ContextTextKind, Message,
    RequestPart, ResponsePart, UnmeasuredMedia,
};
use owlagent_model::PreparedModelRequest;

/// Measures the effective projection; private replay artifacts and media locations are not text.
pub(crate) fn measure(request: &PreparedModelRequest) -> Option<ContextBreakdown> {
    let mut occurrences = Vec::new();
    let mut media = Vec::new();
    for instruction in request.instructions() {
        for item in &instruction.content {
            occurrence(item, ContextGroup::System, &mut occurrences, &mut media);
        }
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
                    for item in items {
                        occurrence(item, group, &mut occurrences, &mut media);
                    }
                }
            }
            Message::Response(response) => {
                for part in &response.parts {
                    if let ResponsePart::Content(item) = part {
                        occurrence(
                            item,
                            ContextGroup::Conversation,
                            &mut occurrences,
                            &mut media,
                        );
                    }
                }
            }
        }
    }
    ContextBreakdown::measure(occurrences, 0, media).ok()
}

fn occurrence<'a>(
    item: &'a Content,
    group: ContextGroup,
    out: &mut Vec<ContextOccurrence<'a>>,
    media: &mut Vec<UnmeasuredMedia>,
) {
    let text = match item {
        Content::Text(text)
        | Content::Speech {
            transcript: text, ..
        } => ContextTextKind::Text(text),
        Content::Structured { value, .. } => ContextTextKind::Result(value),
        Content::Audio { .. } => {
            media.push(UnmeasuredMedia::Audio);
            return;
        }
        _ => {
            media.push(UnmeasuredMedia::Other);
            return;
        }
    };
    out.push(ContextOccurrence {
        group,
        version: None,
        text,
    });
}
