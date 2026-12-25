use crate::wire::{BaseEvent, Event, ReasoningMarker, TextMessageRole};

use super::{Consumed, Family, Form, Grammar, Owner, StreamError, invalid};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Kind {
    Text,
    Reasoning,
    Tool,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct Lane {
    kind: Kind,
    id: String,
    role: Option<TextMessageRole>,
    name: Option<String>,
    parent: Option<String>,
}

struct Shorthand {
    kind: Kind,
    owner: Owner,
    id: Option<String>,
    role: Option<TextMessageRole>,
    name: Option<String>,
    parent: Option<String>,
    delta: Option<String>,
    base: BaseEvent,
}

impl Grammar {
    pub(super) fn expand(
        &mut self,
        event: Event,
        output: &mut Consumed,
    ) -> Result<(), StreamError> {
        let chunk = match event {
            Event::TextMessageChunk {
                header,
                subagent_run_id,
                message_id,
                role,
                delta,
                name,
            } => Shorthand {
                kind: Kind::Text,
                owner: subagent_run_id,
                id: message_id,
                role,
                name,
                parent: None,
                delta,
                base: header,
            },
            Event::ReasoningMessageChunk {
                header,
                subagent_run_id,
                message_id,
                delta,
            } => Shorthand {
                kind: Kind::Reasoning,
                owner: subagent_run_id,
                id: message_id,
                role: None,
                name: None,
                parent: None,
                delta,
                base: header,
            },
            Event::ToolCallChunk {
                header,
                subagent_run_id,
                tool_call_id,
                tool_call_name,
                parent_message_id,
                delta,
            } => Shorthand {
                kind: Kind::Tool,
                owner: subagent_run_id,
                id: tool_call_id,
                role: None,
                name: tool_call_name,
                parent: parent_message_id,
                delta,
                base: header,
            },
            _ => return self.explicit(event, output),
        };
        self.shorthand(chunk, output)
    }

    fn explicit(&mut self, event: Event, output: &mut Consumed) -> Result<(), StreamError> {
        match &event {
            Event::RunStarted { .. }
            | Event::RunFinished { .. }
            | Event::RunError { .. }
            | Event::MessagesSnapshot { .. } => {
                let owners = self
                    .lanes
                    .iter()
                    .map(|(owner, _)| owner.clone())
                    .collect::<Vec<_>>();
                for owner in owners {
                    self.close_lane(&owner, output)?;
                }
            }
            Event::ToolCallResult {
                tool_call_id,
                subagent_run_id,
                ..
            } => {
                // A result is its own message and can be attributed to a different owner.
                // Close the caller's lane only if it contains the shorthand call being answered.
                if let Some(owner) = self
                    .entities
                    .get(&(Family::Tool, tool_call_id.clone()))
                    .map(|call| call.owner.clone())
                    .filter(|owner| {
                        self.lanes
                            .get(owner)
                            .is_some_and(|lane| lane.kind == Kind::Tool && &lane.id == tool_call_id)
                    })
                {
                    self.close_lane(&owner, output)?;
                }
                self.close_lane(subagent_run_id, output)?;
            }
            Event::Raw { .. }
            | Event::ActivitySnapshot { .. }
            | Event::ActivityDelta { .. }
            | Event::ReasoningEncryptedValue { .. }
            | Event::SubagentStarted { .. } => (),
            _ => {
                let owner = event.owner().map(str::to_owned).or_else(|| {
                    let (kind, id) = explicit_entity(&event)?;
                    self.entities.get(&(kind, id.into()))?.owner.clone()
                });
                self.close_lane(&owner, output)?;
            }
        }
        self.accept(event, Form::Explicit, output)
    }

    fn shorthand(&mut self, chunk: Shorthand, output: &mut Consumed) -> Result<(), StreamError> {
        let owner = self.resolve_lane(&chunk)?;
        let base = chunk.base;
        let continuing = self.lanes.get(&owner).filter(|lane| {
            lane.kind == chunk.kind && chunk.id.as_ref().is_none_or(|id| id == &lane.id)
        });
        if let Some(lane) = continuing {
            if chunk
                .role
                .is_some_and(|role| role != lane.role.unwrap_or_default())
                || chunk.name.is_some() && chunk.name != lane.name
                || chunk.parent.is_some() && chunk.parent != lane.parent
            {
                return Err(invalid("repeated chunk qualifier differs from opener"));
            }
            let lane = lane.clone();
            if chunk.delta.is_some() || base.metadata.is_some() || base.raw_event.is_some() {
                self.accept(
                    lane.content(owner, chunk.delta.unwrap_or_default(), base),
                    Form::Chunk,
                    output,
                )?;
            }
        } else {
            let id = chunk.id.ok_or(invalid("first chunk needs an ID"))?;
            if chunk.kind == Kind::Tool && chunk.name.is_none() {
                return Err(invalid("first tool chunk needs a name"));
            }
            self.close_lane(&owner, output)?;
            let lane = Lane {
                kind: chunk.kind,
                id,
                role: chunk.role,
                name: chunk.name,
                parent: chunk.parent,
            };
            let timestamp = base.timestamp;
            let start = lane.start(owner.clone(), base);
            self.accept(start, Form::Chunk, output)?;
            if let Some(delta) = chunk.delta {
                self.accept(
                    lane.content(
                        owner.clone(),
                        delta,
                        BaseEvent {
                            timestamp,
                            ..BaseEvent::default()
                        },
                    ),
                    Form::Chunk,
                    output,
                )?;
            }
            self.lanes.insert(owner, lane);
        }
        Ok(())
    }

    fn resolve_lane(&self, chunk: &Shorthand) -> Result<Owner, StreamError> {
        if chunk.owner.is_some() {
            return Ok(chunk.owner.clone());
        }
        if let Some(id) = &chunk.id {
            let family = if chunk.kind == Kind::Tool {
                Family::Tool
            } else {
                Family::Message
            };
            return Ok(self
                .entities
                .get(&(family, id.clone()))
                .and_then(|e| e.owner.clone()));
        }
        if self
            .lanes
            .get(&None)
            .is_some_and(|lane| lane.kind == chunk.kind)
        {
            return Ok(None);
        }
        let mut candidates = self
            .lanes
            .iter()
            .filter(|(_, lane)| lane.kind == chunk.kind);
        let (owner, _) = candidates.next().ok_or(invalid("no matching chunk lane"))?;
        if candidates.next().is_some() {
            return Err(invalid("ambiguous chunk lane"));
        }
        Ok(owner.clone())
    }

    fn close_lane(&mut self, owner: &Owner, output: &mut Consumed) -> Result<(), StreamError> {
        if let Some(lane) = self.lanes.remove(owner) {
            let header = BaseEvent::default();
            let subagent_run_id = owner.clone();
            let id = lane.id;
            let end = match lane.kind {
                Kind::Text => Event::TextMessageEnd {
                    header,
                    subagent_run_id,
                    message_id: id,
                },
                Kind::Reasoning => Event::ReasoningMessageEnd {
                    header,
                    subagent_run_id,
                    message_id: id,
                },
                Kind::Tool => Event::ToolCallEnd {
                    header,
                    subagent_run_id,
                    tool_call_id: id,
                },
            };
            self.accept(end, Form::Chunk, output)?;
        }
        Ok(())
    }
}

impl Lane {
    fn start(&self, subagent_run_id: Owner, header: BaseEvent) -> Event {
        let id = self.id.clone();
        match self.kind {
            Kind::Text => Event::TextMessageStart {
                header,
                subagent_run_id,
                message_id: id,
                role: self.role,
                name: self.name.clone(),
            },
            Kind::Reasoning => Event::ReasoningMessageStart {
                header,
                subagent_run_id,
                message_id: id,
                role: ReasoningMarker::Reasoning,
            },
            Kind::Tool => Event::ToolCallStart {
                header,
                subagent_run_id,
                tool_call_id: id,
                tool_call_name: self.name.clone().unwrap_or_default(),
                parent_message_id: self.parent.clone(),
            },
        }
    }

    fn content(&self, subagent_run_id: Owner, delta: String, header: BaseEvent) -> Event {
        let id = self.id.clone();
        match self.kind {
            Kind::Text => Event::TextMessageContent {
                header,
                subagent_run_id,
                message_id: id,
                delta,
            },
            Kind::Reasoning => Event::ReasoningMessageContent {
                header,
                subagent_run_id,
                message_id: id,
                delta,
            },
            Kind::Tool => Event::ToolCallArgs {
                header,
                subagent_run_id,
                tool_call_id: id,
                delta,
            },
        }
    }
}

fn explicit_entity(event: &Event) -> Option<(Family, &str)> {
    match event {
        Event::TextMessageContent { message_id, .. }
        | Event::TextMessageEnd { message_id, .. }
        | Event::ReasoningMessageContent { message_id, .. }
        | Event::ReasoningMessageEnd { message_id, .. } => Some((Family::Message, message_id)),
        Event::ReasoningEnd { message_id, .. } => Some((Family::Span, message_id)),
        Event::ToolCallArgs { tool_call_id, .. } | Event::ToolCallEnd { tool_call_id, .. } => {
            Some((Family::Tool, tool_call_id))
        }
        _ => None,
    }
}
