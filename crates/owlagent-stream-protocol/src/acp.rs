//! ACP prompt projection. Only observations admitted by the prompt owner belong here.

use std::collections::BTreeMap;

use owlagent_harness::subagents::acp::{Observation, ObservedSession, StopReason};
use serde_json::{Value, json};

use crate::{
    fragment,
    observer::AguiObservationError as Error,
    wire::{BaseEvent, Event, PROTOCOL_VERSION, ReasoningMarker, RunFinishedOutcome},
};

#[derive(Clone, Copy, Eq, PartialEq)]
enum Kind {
    Message,
    Thought,
}

struct Open {
    kind: Kind,
    id: String,
    base: BaseEvent,
}

/// One external ACP prompt presented as a root AG-UI Run. Only the root owns the stop reason.
pub struct AcpRunStream {
    thread: String,
    run: String,
    session: String,
    incarnation: String,
    request: u64,
    sequence: u64,
    open: BTreeMap<String, Open>,
    finished: bool,
}

impl AcpRunStream {
    #[must_use]
    pub fn start(
        thread: String,
        run: String,
        session: String,
        incarnation: String,
        request: u64,
    ) -> (Self, Event) {
        let event = Event::RunStarted {
            header: BaseEvent::default(),
            thread_id: thread.clone(),
            run_id: run.clone(),
            protocol_version: Some(PROTOCOL_VERSION.into()),
            parent_run_id: None,
            input: None,
        };
        (
            Self {
                thread,
                run,
                session,
                incarnation,
                request,
                sequence: 0,
                open: BTreeMap::new(),
                finished: false,
            },
            event,
        )
    }

    /// Project verified prompt updates; native load replays and user echoes are omitted.
    /// # Errors
    /// Returns an error if a recognized payload is malformed or exceeds its budget.
    #[allow(
        clippy::too_many_lines,
        reason = "Keep this exhaustive translation table together."
    )]
    pub fn observe(&mut self, item: &Observation) -> Result<Vec<Event>, Error> {
        if self.finished
            || item.incarnation != self.incarnation
            || item.prompt_request != self.request
            || matches!(item.session, ObservedSession::Root) != (item.session_id == self.session)
        {
            return Err(Error::Source("foreign or closed ACP prompt"));
        }
        if item.update.pointer("/_meta/display") == Some(&Value::Bool(false))
            || item.update["display"] == false
        {
            return Ok(Vec::new());
        }
        let Some(update) = item.update["sessionUpdate"].as_str() else {
            return Ok(Vec::new());
        };
        let owner = (item.session_id != self.session).then(|| self.peer(&item.session_id));
        let sequence = self
            .sequence
            .checked_add(1)
            .ok_or(Error::Source("ACP observation sequence exhausted"))?;
        let base = provenance(item);
        let mut frames = Vec::new();
        match update {
            "agent_message_chunk" | "agent_thought_chunk" => {
                let payload = &item.update["content"];
                if payload["type"] != "text" {
                    return Ok(Vec::new());
                }
                let delta = payload["text"]
                    .as_str()
                    .ok_or(Error::Source("invalid ACP text chunk"))?
                    .to_owned();
                let kind = if update == "agent_message_chunk" {
                    Kind::Message
                } else {
                    Kind::Thought
                };
                if self
                    .open
                    .get(&item.session_id)
                    .is_none_or(|open| open.kind != kind)
                {
                    if let Some(open) = self.open.remove(&item.session_id) {
                        frames.push(open.finish(owner.clone()));
                    }
                    let id = format!("{}:{}:acp:{sequence}", self.run.len(), self.run);
                    frames.push(match kind {
                        Kind::Message => Event::TextMessageStart {
                            header: base.clone(),
                            subagent_run_id: owner.clone(),
                            message_id: id.clone(),
                            role: None,
                            name: None,
                        },
                        Kind::Thought => Event::ReasoningMessageStart {
                            header: base.clone(),
                            subagent_run_id: owner.clone(),
                            message_id: id.clone(),
                            role: ReasoningMarker::Reasoning,
                        },
                    });
                    self.open.insert(
                        item.session_id.clone(),
                        Open {
                            kind,
                            id,
                            base: base.clone(),
                        },
                    );
                }
                let message_id = self.open[&item.session_id].id.clone();
                frames.push(match kind {
                    Kind::Message => Event::TextMessageContent {
                        header: base,
                        subagent_run_id: owner,
                        message_id,
                        delta,
                    },
                    Kind::Thought => Event::ReasoningMessageContent {
                        header: base,
                        subagent_run_id: owner,
                        message_id,
                        delta,
                    },
                });
            }
            "tool_call" | "tool_call_update" | "plan" | "usage_update" => {
                let (name, keys): (_, &[_]) = match update {
                    "plan" => ("owlagent.acp.plan", &["entries"]),
                    "usage_update" => ("owlagent.acp.usage", &["size", "used", "cost"]),
                    _ => (
                        "owlagent.acp.tool",
                        &["toolCallId", "title", "kind", "status"],
                    ),
                };
                let mut value = json!({"update":update});
                for key in keys {
                    if let Some(field) = item.update.get(key) {
                        value[*key] = field.clone();
                    }
                }
                frames = fragment::fragment(
                    Event::Custom {
                        header: base,
                        subagent_run_id: owner,
                        name: name.into(),
                        value,
                    },
                    sequence,
                    0,
                )?;
            }
            _ => return Ok(Vec::new()),
        }
        self.sequence = sequence;
        Ok(frames)
    }

    /// Preserve the terminal peer stop reason without folding its cumulative usage into SDK usage.
    /// # Errors
    /// Returns an error for a duplicate terminal.
    pub fn finish(&mut self, reason: StopReason) -> Result<Vec<Event>, Error> {
        if self.finished {
            return Err(Error::Source("ACP prompt already terminal"));
        }
        let stop = serde_json::to_value(reason)?;
        let header = BaseEvent {
            metadata: Some(serde_json::Map::from_iter([(
                crate::ACP_MESSAGE_METADATA_KEY.into(),
                json!({"stop_reason":stop}),
            )])),
            ..BaseEvent::default()
        };
        let mut frames = std::mem::take(&mut self.open)
            .into_iter()
            .map(|(session, open)| {
                let owner = (session != self.session).then(|| self.peer(&session));
                open.finish(owner)
            })
            .collect::<Vec<_>>();
        frames.push(match reason {
            StopReason::EndTurn | StopReason::Cancelled => Event::RunFinished {
                header,
                thread_id: self.thread.clone(),
                run_id: self.run.clone(),
                result: None,
                outcome: Some(if reason == StopReason::Cancelled {
                    RunFinishedOutcome::Cancelled
                } else {
                    RunFinishedOutcome::Success {
                        pending_tool_call_ids: None,
                    }
                }),
                usage: None,
            },
            _ => {
                let code = stop
                    .as_str()
                    .ok_or(Error::Source("invalid ACP stop reason"))?;
                Event::RunError {
                    header,
                    message: format!("ACP prompt stopped: {code}"),
                    code: Some(code.into()),
                    usage: None,
                }
            }
        });
        self.finished = true;
        Ok(frames)
    }

    fn peer(&self, session: &str) -> String {
        format!("{}:{}:acp:{session}", self.run.len(), self.run)
    }
}

fn provenance(item: &Observation) -> BaseEvent {
    BaseEvent {
        metadata: Some(serde_json::Map::from_iter([(
            crate::ACP_MESSAGE_METADATA_KEY.into(),
            json!({"session_id":item.session_id,"session":item.session,"prompt_request":item.prompt_request}),
        )])),
        ..BaseEvent::default()
    }
}

impl Open {
    fn finish(self, subagent_run_id: Option<String>) -> Event {
        let Self {
            kind,
            id: message_id,
            base: header,
        } = self;
        match kind {
            Kind::Message => Event::TextMessageEnd {
                header,
                subagent_run_id,
                message_id,
            },
            Kind::Thought => Event::ReasoningMessageEnd {
                header,
                subagent_run_id,
                message_id,
            },
        }
    }
}
