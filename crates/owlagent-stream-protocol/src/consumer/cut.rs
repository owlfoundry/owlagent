//! The visible, explicit-frame grammar baseline shared with the display fold.

use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::{
    ChildState, Entity, Family, Form, Grammar, Lifecycle, Owner, ReplyEvidence, StreamError,
    invalid,
};
use crate::wire::RunFinishedOutcome;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum RunPhase {
    Idle,
    Open,
    Finished,
    Failed,
}

// Only the selectors used to settle display items are retained, not the terminal payload.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub(crate) enum DisplayFinish {
    Frontend,
    Interrupt {
        calls: BTreeSet<String>,
        requests: BTreeSet<(Owner, String)>,
    },
    Cancelled,
}

impl DisplayFinish {
    pub(crate) fn from_outcome(outcome: Option<&RunFinishedOutcome>) -> Self {
        match outcome {
            Some(RunFinishedOutcome::Interrupt { interrupts }) => Self::Interrupt {
                calls: interrupts
                    .iter()
                    .filter_map(|item| item.tool_call_id.clone())
                    .collect(),
                requests: interrupts
                    .iter()
                    .map(|item| (item.subagent_run_id.clone(), item.id.clone()))
                    .collect(),
            },
            Some(RunFinishedOutcome::Cancelled) => Self::Cancelled,
            Some(RunFinishedOutcome::Success { .. }) | None => Self::Frontend,
        }
    }

    pub(crate) fn waits(
        &self,
        tool_id: Option<&str>,
        pending: bool,
        owner: &Owner,
        request: Option<&String>,
    ) -> bool {
        match self {
            Self::Frontend => tool_id.is_some() && pending,
            Self::Interrupt { calls, requests } => {
                tool_id.is_some_and(|id| calls.contains(id))
                    || request
                        .is_some_and(|request| requests.contains(&(owner.clone(), request.clone())))
            }
            Self::Cancelled => false,
        }
    }
}

impl Grammar {
    pub(crate) fn for_display() -> Self {
        Self {
            display: true,
            ..Self::default()
        }
    }

    pub(crate) fn detach_display(&mut self) {
        self.display = false;
    }

    pub(crate) fn visible_state(&self) -> &serde_json::Value {
        &self.state
    }

    pub(crate) const fn phase(&self) -> RunPhase {
        match self.lifecycle {
            Lifecycle::Idle => RunPhase::Idle,
            Lifecycle::Open { .. } => RunPhase::Open,
            Lifecycle::Finished => RunPhase::Finished,
            Lifecycle::Failed | Lifecycle::FailedAfterFinish => RunPhase::Failed,
        }
    }

    pub(crate) fn owner_is_open(&self, owner: Option<&str>) -> bool {
        self.phase() == RunPhase::Open
            && owner.is_none_or(|owner| {
                self.children
                    .get(&owner.to_owned())
                    .is_none_or(|child| child.state == ChildState::Open)
            })
    }

    pub(crate) const fn display_finish(&self) -> Option<&DisplayFinish> {
        self.display_finish.as_ref()
    }

    pub(crate) fn has_open_step(&self, owner: Option<&str>) -> bool {
        self.steps
            .iter()
            .any(|((step_owner, _), ())| step_owner.as_deref() == owner)
    }

    pub(crate) fn owner_is_closed(&self, owner: &Owner) -> bool {
        owner
            .as_ref()
            .and_then(|id| self.children.get(id))
            .is_some_and(|child| child.state == ChildState::Closed)
    }

    pub(crate) fn pending_call(&self, id: &str) -> bool {
        self.pending.get(&id.to_owned()).is_some()
    }

    pub(crate) fn tool_reply(&self, id: &str) -> Option<(&str, ReplyEvidence)> {
        self.replies.get(&id.to_owned()).map(|reply| {
            (
                reply.message.as_str(),
                ReplyEvidence {
                    failed: reply.failed,
                    outcome: reply.outcome,
                },
            )
        })
    }

    pub(crate) fn projected_entities(&self) -> impl Iterator<Item = (bool, &str)> {
        self.entities.iter().filter_map(|((family, id), entity)| {
            (*family == Family::Tool
                || *family == Family::Message && entity.form == Some(Form::Explicit))
            .then_some((*family == Family::Tool, id.as_str()))
        })
    }

    pub(crate) fn entity_shape(&self, tool: bool, id: &str) -> Option<EntityShape<'_>> {
        let family = if tool { Family::Tool } else { Family::Message };
        let entity = self.entities.get(&(family, id.to_owned()))?;
        Some(EntityShape {
            owner: entity.owner.as_deref(),
            role: entity.shape.role.as_deref(),
            name: entity.shape.name.as_deref(),
            parent: entity.shape.parent.as_deref(),
            open: entity.open,
            explicit: entity.form == Some(Form::Explicit),
        })
    }

    pub(crate) fn restore_display(
        &mut self,
        thread: &str,
        run: &str,
        watermark: Option<u64>,
    ) -> Result<(), StreamError> {
        let phase = self.phase();
        let started = self.runs.get(&run.to_owned()).is_some();
        let ids: BTreeSet<_> = self.order.iter().collect();
        let finished = matches!(
            self.lifecycle,
            Lifecycle::Finished | Lifecycle::FailedAfterFinish
        );
        if watermark.is_some() == (phase == RunPhase::Idle)
            || self.next_call == usize::MAX
            || u64::try_from(self.next_call).map_or(true, |next| next > watermark.unwrap_or(0))
            || finished != self.display_finish.is_some()
            || self.runs.iter().count() != usize::from(started)
            || phase == RunPhase::Open
                && !matches!(&self.lifecycle, Lifecycle::Open { thread: t, run: r } if t == thread && r == run)
            || finished && !started
            || self.thread.as_deref() != started.then_some(thread)
            || !started
                && (self.entities.iter().next().is_some()
                    || self.replies.iter().next().is_some()
                    || self.children.iter().next().is_some()
                    || *self.state != Value::Null)
            || phase != RunPhase::Open && self.has_open(None)
            || ids.len() != self.order.len()
            || self
                .order
                .iter()
                .any(|id| self.entities.get(&(Family::Message, id.clone())).is_none())
        {
            return Err(invalid("invalid display grammar baseline"));
        }
        self.validate_entities(&ids)?;
        self.validate_calls()?;
        self.validate_children(run)?;
        if self
            .steps
            .iter()
            .any(|((owner, name), ())| name.is_empty() || !self.owner_is_open(owner.as_deref()))
        {
            return Err(invalid("invalid step baseline"));
        }
        self.display = true;
        Ok(())
    }

    fn validate_entities(&self, ids: &BTreeSet<&String>) -> Result<(), StreamError> {
        let mut explicit_openings = BTreeSet::new();
        for ((family, id), entity) in self.entities.iter() {
            let explicit_call = *family == Family::Tool && entity.form == Some(Form::Explicit);
            if explicit_call != entity.first_open.is_some()
                || entity.first_open.is_some_and(|ordinal| {
                    ordinal >= self.next_call || !explicit_openings.insert(ordinal)
                })
            {
                return Err(invalid("invalid first tool opening baseline"));
            }
            let role = entity.shape.role.as_deref();
            if id.is_empty()
                || entity.owner.as_deref() == Some("")
                || entity.form == Some(Form::Chunk)
                || entity.open
                    && (entity.form.is_none() || !self.owner_is_open(entity.owner.as_deref()))
                || (*family == Family::Message) != role.is_some()
                || *family == Family::Message && !ids.contains(id)
                || *family == Family::Tool
                    && (entity.shape.name.is_none()
                        || self.pending_call(id)
                            != (explicit_call && self.replies.get(id).is_none()))
                || role == Some("activity") && !valid_activity(id, entity)
                || role == Some("tool") && !self.valid_reply_document(id, entity)
                || role.is_some_and(|role| {
                    !matches!(
                        role,
                        "assistant"
                            | "user"
                            | "system"
                            | "developer"
                            | "tool"
                            | "reasoning"
                            | "activity"
                    )
                })
            {
                return Err(invalid("invalid visible entity baseline"));
            }
        }
        if self.next_call != explicit_openings.len() {
            return Err(invalid(
                "tool call counter differs from explicit call count",
            ));
        }
        Ok(())
    }

    fn validate_calls(&self) -> Result<(), StreamError> {
        for (id, ordinal) in self.pending.iter() {
            let first_open = self
                .entities
                .get(&(Family::Tool, id.clone()))
                .and_then(|call| call.first_open);
            if first_open != Some(*ordinal) || self.replies.get(id).is_some() {
                return Err(invalid("invalid pending call baseline"));
            }
        }
        for (id, reply) in self.replies.iter() {
            let tool = self.entity_shape(true, id);
            if id.is_empty()
                || reply.message.is_empty()
                || reply.owner.as_deref() == Some("")
                || reply.projected != tool.is_some()
                || tool.is_some_and(|call| call.open)
                || self
                    .entities
                    .get(&(Family::Message, reply.message.clone()))
                    .is_some_and(|entity| {
                        entity.shape.role.as_deref() != Some("tool")
                            || entity.owner != reply.owner
                            || entity.document["toolCallId"].as_str() != Some(id)
                    })
            {
                return Err(invalid("invalid reply baseline"));
            }
        }
        Ok(())
    }

    fn validate_children(&self, run: &str) -> Result<(), StreamError> {
        for (id, child) in self.children.iter() {
            if id.is_empty()
                || child
                    .parent
                    .as_ref()
                    .is_some_and(|parent| self.children.get(parent).is_none())
                || child.state == ChildState::Open && !self.owner_is_open(child.parent.as_deref())
                || matches!(&child.state, ChildState::Suspended { run: child_run, .. } if child_run != run)
            {
                return Err(invalid("invalid child baseline"));
            }
            let mut parent = child.parent.as_ref();
            for _ in 0..self.children.iter().count() {
                let Some(id) = parent else { break };
                parent = self
                    .children
                    .get(id)
                    .and_then(|child| child.parent.as_ref());
            }
            if parent.is_some() {
                return Err(invalid("cyclic child baseline"));
            }
        }
        Ok(())
    }

    fn valid_reply_document(&self, id: &str, entity: &Entity) -> bool {
        let document = &entity.document;
        document.as_object().is_some_and(|object| {
            object
                .keys()
                .all(|key| matches!(key.as_str(), "id" | "role" | "subagentRunId" | "toolCallId"))
                && document["id"].as_str() == Some(id)
                && document["role"] == "tool"
                && owner_matches(document, &entity.owner)
                && document["toolCallId"].as_str().is_some_and(|call| {
                    self.replies
                        .get(&call.to_owned())
                        .is_some_and(|reply| reply.message == id && reply.owner == entity.owner)
                })
        })
    }
}

fn owner_matches(document: &Value, owner: &Owner) -> bool {
    match owner {
        Some(owner) => document["subagentRunId"].as_str() == Some(owner),
        None => document.get("subagentRunId").is_none(),
    }
}

fn valid_activity(id: &str, entity: &Entity) -> bool {
    let document = &entity.document;
    document.is_object()
        && document["id"].as_str() == Some(id)
        && document["role"] == "activity"
        && owner_matches(document, &entity.owner)
        && document["activityType"].is_string()
        && document["content"].is_object()
        && document.get("metadata").is_none_or(Value::is_object)
        && entity.form.is_none()
}

pub(crate) struct EntityShape<'a> {
    pub owner: Option<&'a str>,
    pub role: Option<&'a str>,
    pub name: Option<&'a str>,
    pub parent: Option<&'a str>,
    pub open: bool,
    pub explicit: bool,
}
