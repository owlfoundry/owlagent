//! Audience visibility and the allowed in-place redactions.

use crate::wire::{Event, MessageContent, NonNullJson};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum EntityKind {
    Message,
    Tool,
}

pub struct Entity<'a> {
    pub kind: EntityKind,
    pub id: &'a str,
    pub owner: Option<&'a str>,
}

/// Implementations must be replay-stable for an immutable audience policy.
pub trait AguiEventProcessor {
    /// Make the visibility decision for an entire entity.
    ///
    /// # Errors
    /// Rejects the observation if policy cannot safely process this value.
    fn visible(&self, _entity: Entity<'_>, _opener: &Event) -> Result<bool, String> {
        Ok(true)
    }
    /// Filter a text, reasoning, or argument delta.
    ///
    /// # Errors
    /// Rejects the observation if policy cannot safely process this value.
    fn delta(&self, _event: &Event, delta: &str) -> Result<String, String> {
        Ok(delta.into())
    }
    /// Filter an authorized tool result.
    ///
    /// # Errors
    /// Rejects the observation if policy cannot safely process this value.
    fn result_content(
        &self,
        _event: &Event,
        content: &MessageContent,
    ) -> Result<MessageContent, String> {
        Ok(content.clone())
    }
    /// Filter or omit the root result.
    ///
    /// # Errors
    /// Rejects the observation if policy cannot safely process this value.
    fn finish_result(
        &self,
        _event: &Event,
        result: &NonNullJson,
    ) -> Result<Option<NonNullJson>, String> {
        Ok(Some(result.clone()))
    }
    /// Filter a public error message.
    ///
    /// # Errors
    /// Rejects the observation if policy cannot safely process this value.
    fn error_message(&self, _event: &Event, message: &str) -> Result<String, String> {
        Ok(message.into())
    }
    /// Opaque custom or encrypted values may only be preserved or omitted.
    ///
    /// # Errors
    /// Rejects the observation if policy cannot safely process this value.
    fn retain(&self, _event: &Event) -> Result<bool, String> {
        Ok(true)
    }
}

pub(crate) struct Identity;
impl AguiEventProcessor for Identity {}

pub(crate) fn process(
    policy: &dyn AguiEventProcessor,
    mut event: Event,
) -> Result<Option<Event>, String> {
    match &event {
        Event::TextMessageContent { delta, .. }
        | Event::ReasoningMessageContent { delta, .. }
        | Event::ToolCallArgs { delta, .. } => {
            let filtered = policy.delta(&event, delta)?;
            match &mut event {
                Event::TextMessageContent { delta, .. }
                | Event::ReasoningMessageContent { delta, .. }
                | Event::ToolCallArgs { delta, .. } => *delta = filtered,
                _ => unreachable!(),
            }
        }
        Event::ToolCallResult { content, .. } => {
            let filtered = policy.result_content(&event, content)?;
            if let Event::ToolCallResult { content, .. } = &mut event {
                *content = filtered;
            }
        }
        Event::RunFinished {
            result: Some(result),
            ..
        } => {
            let filtered = policy.finish_result(&event, result)?;
            if let Event::RunFinished { result, .. } = &mut event {
                *result = filtered;
            }
        }
        Event::RunError { message, .. } => {
            let filtered = policy.error_message(&event, message)?;
            if let Event::RunError { message, .. } = &mut event {
                *message = filtered;
            }
        }
        Event::Custom { .. } | Event::ReasoningEncryptedValue { .. }
            if !policy.retain(&event)? =>
        {
            return Ok(None);
        }
        _ => (),
    }
    Ok(Some(event))
}
