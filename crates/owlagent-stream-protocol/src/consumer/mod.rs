//! Consumer pipeline and shared single-Thread sequence grammar.

mod chunk;
mod cut;
mod document;

pub(crate) use cut::{DisplayFinish, RunPhase};

use std::{collections::BTreeSet, sync::Arc};

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::{
    transaction::{Journal, MessageOrder},
    wire::{
        self, DecodeError, Event, Interrupt, RunFinishedOutcome, SubagentFinishedOutcome,
        WireWarning,
    },
};

#[derive(Debug, thiserror::Error)]
pub enum StreamError {
    #[error(transparent)]
    Decode(#[from] DecodeError),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    #[error("invalid AG-UI sequence: {0}")]
    Grammar(&'static str),
    #[error("delivery ended with a Run open")]
    Truncated,
}

type Owner = Option<String>;
type Key = (Family, String);

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
enum Family {
    Message,
    Tool,
    Span,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
enum Form {
    Explicit,
    Chunk,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
struct Shape {
    role: Option<String>,
    name: Option<String>,
    parent: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
struct Entity {
    owner: Owner,
    shape: Shape,
    form: Option<Form>,
    open: bool,
    // In a display cut, keep the first explicit opening even after the call is answered.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    first_open: Option<usize>,
    document: Value,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
struct Child {
    parent: Owner,
    state: ChildState,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
enum ChildState {
    Open,
    Suspended {
        run: String,
        interrupts: Option<Vec<String>>,
    },
    Closed,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
enum Lifecycle {
    #[default]
    Idle,
    Open {
        thread: String,
        run: String,
    },
    Finished,
    Failed,
    FailedAfterFinish,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Reply {
    message: String,
    owner: Owner,
    failed: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    outcome: Option<ToolOutcome>,
    projected: bool,
}

pub(crate) const TOOL_OUTCOME_KEY: &str = "owlagent.tool_outcome";

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum ToolOutcome {
    Denied,
    Skipped,
}

impl ToolOutcome {
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Denied => "denied",
            Self::Skipped => "skipped",
        }
    }
}

#[derive(Clone, Copy, Default)]
pub(crate) struct ReplyEvidence {
    pub failed: bool,
    pub outcome: Option<ToolOutcome>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Grammar {
    #[serde(skip)]
    display: bool,
    lifecycle: Lifecycle,
    thread: Option<String>,
    runs: Journal<String, ()>,
    entities: Journal<Key, Entity>,
    order: MessageOrder,
    #[serde(skip)]
    order_before_snapshot: Option<MessageOrder>,
    steps: Journal<(Owner, String), ()>,
    pending: Journal<String, usize>,
    next_call: usize,
    replies: Journal<String, Reply>,
    display_finish: Option<DisplayFinish>,
    children: Journal<String, Child>,
    // Display cuts consume explicit projected frames; shorthand lanes belong to the decoder.
    #[serde(skip)]
    lanes: Journal<Owner, chunk::Lane>,
    state: Arc<Value>,
    #[serde(skip)]
    state_before: Option<Arc<Value>>,
}

/// A reusable decoder for sequential Runs on one Thread.
#[derive(Default)]
pub struct StreamConsumer {
    grammar: Grammar,
}

#[derive(Debug)]
pub struct Consumed {
    pub events: Vec<Event>,
    pub warnings: Vec<WireWarning>,
}

impl StreamConsumer {
    /// Compatibility, middleware, enforcement, expansion and grammar verification in that order.
    ///
    /// # Errors
    /// Returns an error without changing the consumer's state on malformed input or invalid grammar.
    pub fn observe(
        &mut self,
        value: Value,
        middleware: impl FnOnce(&mut Value) -> Result<(), String>,
    ) -> Result<Consumed, StreamError> {
        let (event, mut warnings) = wire::decode_event(value, middleware)?;
        let mut consumed = self.grammar.apply(event)?;
        warnings.append(&mut consumed.warnings);
        consumed.warnings = warnings;
        Ok(consumed)
    }

    #[must_use]
    pub fn state(&self) -> &Value {
        &self.grammar.state
    }

    /// The current conversation in stable display order. Returned documents are detached.
    pub fn messages(&self) -> impl Iterator<Item = &Value> {
        self.grammar.order.iter().filter_map(|id| {
            self.grammar
                .entities
                .get(&(Family::Message, id.clone()))
                .map(|entity| &entity.document)
        })
    }

    /// # Errors
    /// Returns `Truncated` if delivery ended without a terminal event.
    pub fn finish(&self) -> Result<(), StreamError> {
        self.grammar.finish()
    }
}

impl Grammar {
    pub(crate) fn finish(&self) -> Result<(), StreamError> {
        if matches!(self.lifecycle, Lifecycle::Open { .. }) {
            Err(StreamError::Truncated)
        } else {
            Ok(())
        }
    }

    pub(crate) fn apply(
        &mut self,
        events: impl IntoIterator<Item = Event>,
    ) -> Result<Consumed, StreamError> {
        self.apply_with_known_tools(events, Vec::new())
    }

    // A new producer may continue a call already published by a previous Run. The Host's
    // journal provides the IDs; these seeds never add an opener or a new pending obligation.
    pub(crate) fn apply_with_known_tools(
        &mut self,
        events: impl IntoIterator<Item = Event>,
        known: Vec<(String, String, Owner)>,
    ) -> Result<Consumed, StreamError> {
        let (lifecycle, thread, order_length, next_call) = (
            self.lifecycle.clone(),
            self.thread.clone(),
            self.order.len(),
            self.next_call,
        );
        let display_finish = self.display_finish.clone();
        let mut output = Consumed {
            events: Vec::new(),
            warnings: Vec::new(),
        };
        let result = (|| {
            for (id, name, owner) in known {
                let key = (Family::Tool, id);
                if self.entities.get(&key).is_some() {
                    return Err(invalid("known tool identity already exists"));
                }
                self.entities.insert(
                    key,
                    Entity {
                        owner,
                        shape: Shape {
                            role: None,
                            name: Some(name),
                            parent: None,
                        },
                        form: None,
                        open: false,
                        first_open: None,
                        document: Value::Null,
                    },
                );
            }
            events
                .into_iter()
                .try_for_each(|event| self.expand(event, &mut output))
        })();
        let commit = result.is_ok();
        macro_rules! settle { ($($field:ident),+) => { $(if commit { self.$field.commit(); } else { self.$field.rollback(); })+ }; }
        settle!(entities, steps, children, lanes, runs, pending, replies);
        if commit {
            self.state_before = None;
            self.order_before_snapshot = None;
        } else {
            self.next_call = next_call;
            self.lifecycle = lifecycle;
            self.display_finish = display_finish;
            self.thread = thread;
            if let Some(state) = self.state_before.take() {
                self.state = state;
            }
            if let Some(order) = self.order_before_snapshot.take() {
                self.order = order;
            }
            self.order.truncate(order_length);
        }
        result.map(|()| output)
    }

    fn accept(
        &mut self,
        mut event: Event,
        form: Form,
        output: &mut Consumed,
    ) -> Result<(), StreamError> {
        if self.lifecycle(&mut event)? {
            output.events.push(event);
            return Ok(());
        }
        if !matches!(self.lifecycle, Lifecycle::Open { .. }) {
            return Err(invalid("event outside an open Run"));
        }
        if !matches!(event, Event::SubagentStarted { .. })
            && event.owner().is_some_and(|id| {
                self.children
                    .get(&id.to_owned())
                    .is_some_and(|child| child.state != ChildState::Open)
            })
        {
            return Err(invalid("owner already terminated"));
        }
        let warnings_before = output.warnings.len();
        if self.entity(&event, form, output)? || self.documents(&event, output)? {
            if output.warnings.len() == warnings_before {
                output.events.push(event);
            }
            return Ok(());
        }
        let owner = event.owner().map(str::to_owned);
        match &event {
            Event::StepStarted { step_name, .. } => {
                let key = (owner, step_name.clone());
                if self.steps.get(&key).is_some() {
                    return Err(invalid("step already open"));
                }
                self.steps.insert(key, ());
            }
            Event::StepFinished { step_name, .. } => {
                if self.steps.remove(&(owner, step_name.clone())).is_none() {
                    return Err(invalid("step is not open"));
                }
            }
            Event::SubagentStarted {
                subagent_run_id,
                parent_subagent_run_id,
                parent_tool_call_id,
                parent_message_id,
                ..
            } => {
                self.start_child(
                    subagent_run_id,
                    parent_subagent_run_id.as_deref(),
                    parent_tool_call_id.as_deref(),
                    parent_message_id.as_deref(),
                )?;
            }
            Event::SubagentFinished {
                subagent_run_id,
                outcome,
                ..
            } => {
                let state = match outcome {
                    Some(SubagentFinishedOutcome::Suspended { interrupt_ids }) => {
                        if interrupt_ids.as_ref().is_some_and(|ids| {
                            ids.iter().collect::<BTreeSet<_>>().len() != ids.len()
                        }) {
                            return Err(invalid("duplicate subagent interrupt"));
                        }
                        ChildState::Suspended {
                            run: self.active_run()?.to_owned(),
                            interrupts: interrupt_ids.clone(),
                        }
                    }
                    _ => ChildState::Closed,
                };
                self.end_child(subagent_run_id, state)?;
            }
            Event::SubagentError {
                subagent_run_id, ..
            } => {
                self.end_child(subagent_run_id, ChildState::Closed)?;
            }
            Event::Raw { .. } | Event::Custom { .. } => (),
            _ => return Err(invalid("unhandled event")),
        }
        output.events.push(event);
        Ok(())
    }

    fn active_run(&self) -> Result<&str, StreamError> {
        match &self.lifecycle {
            Lifecycle::Open { run, .. } => Ok(run),
            _ => Err(invalid("event outside an open Run")),
        }
    }

    fn start_child(
        &mut self,
        id: &str,
        parent: Option<&str>,
        tool: Option<&str>,
        message: Option<&str>,
    ) -> Result<(), StreamError> {
        if parent.is_some_and(|id| {
            self.children
                .get(&id.to_owned())
                .is_none_or(|child| child.state != ChildState::Open)
        }) {
            return Err(invalid("unknown or inactive subagent parent"));
        }
        let id = id.to_owned();
        if let Some(prior) = self.children.get(&id) {
            let run = self.active_run()?;
            if prior.parent.as_deref() != parent
                || !matches!(&prior.state, ChildState::Suspended { run: previous, .. } if previous != run)
            {
                return Err(invalid("subagent cannot reopen in this Run"));
            }
        }
        if let Some(call) = tool {
            self.require_owner(Family::Tool, call, parent)?;
        }
        if let Some(message) = message {
            self.require_owner(Family::Message, message, parent)?;
        }
        self.children.insert(
            id,
            Child {
                parent: parent.map(str::to_owned),
                state: ChildState::Open,
            },
        );
        Ok(())
    }

    fn end_child(&mut self, id: &str, state: ChildState) -> Result<(), StreamError> {
        if self.has_open(Some(id)) {
            return Err(invalid("subagent still owns open work"));
        }
        let child = self
            .children
            .get_mut(&id.to_owned())
            .filter(|child| child.state == ChildState::Open)
            .ok_or(invalid("subagent terminal without start"))?;
        child.state = state;
        Ok(())
    }

    fn verify_interrupts(&self, run: &str, interrupts: &[Interrupt]) -> Result<(), StreamError> {
        let mut ids = BTreeSet::new();
        for item in interrupts {
            if !ids.insert(&item.id) {
                return Err(invalid("duplicate interrupt"));
            }
            if let Some(id) = &item.tool_call_id
                && (self.replies.get(id).is_some()
                    || self
                        .entities
                        .get(&(Family::Tool, id.clone()))
                        .is_none_or(|call| call.open || call.owner != item.subagent_run_id))
            {
                return Err(invalid(
                    "interrupt links an answered, missing or differently owned call",
                ));
            }
            if let Some(owner) = &item.subagent_run_id
                && let Some(child) = self.children.get(owner)
                && !matches!(&child.state, ChildState::Suspended { run: active, .. } if active == run)
            {
                return Err(invalid("interrupt owner did not suspend in this Run"));
            }
        }
        for (id, child) in self.children.iter() {
            let ChildState::Suspended {
                run: active,
                interrupts: declared,
            } = &child.state
            else {
                continue;
            };
            if active != run {
                continue;
            }
            let attributed: BTreeSet<_> = interrupts
                .iter()
                .filter(|item| item.subagent_run_id.as_ref() == Some(id))
                .map(|item| &item.id)
                .collect();
            if declared
                .as_ref()
                .is_some_and(|declared| attributed != declared.iter().collect())
            {
                return Err(invalid("root interrupts differ from subagent declaration"));
            }
            if attributed.is_empty()
                && !interrupts.iter().any(|item| {
                    let mut ancestor = item.subagent_run_id.as_ref();
                    while let Some(node) = ancestor {
                        if node == id {
                            return true;
                        }
                        ancestor = self
                            .children
                            .get(node)
                            .and_then(|child| child.parent.as_ref());
                    }
                    false
                })
            {
                return Err(invalid(
                    "suspended subagent has no interrupt in its subtree",
                ));
            }
        }
        Ok(())
    }

    fn lifecycle(&mut self, event: &mut Event) -> Result<bool, StreamError> {
        match event {
            Event::RunStarted {
                thread_id,
                run_id,
                input,
                ..
            } => {
                if matches!(self.lifecycle, Lifecycle::Open { .. })
                    || self.thread.as_ref().is_some_and(|id| id != thread_id)
                    || self.runs.get(run_id).is_some()
                {
                    return Err(invalid("overlapping, duplicate, or foreign Run"));
                }
                if let Some(input) = input {
                    if input.run_id != *run_id || input.thread_id != *thread_id {
                        return Err(invalid("input identity differs from start"));
                    }
                    self.index_replies(&input.messages)?;
                    if let Some(state) = &input.state {
                        self.replace_state(state.clone());
                    }
                }
                for id in self
                    .pending
                    .iter()
                    .map(|(id, _)| id.clone())
                    .collect::<Vec<_>>()
                {
                    self.pending.remove(&id);
                }
                self.next_call = 0;
                self.runs.insert(run_id.clone(), ());
                self.thread = Some(thread_id.clone());
                self.lifecycle = Lifecycle::Open {
                    thread: thread_id.clone(),
                    run: run_id.clone(),
                };
            }
            Event::RunFinished {
                thread_id,
                run_id,
                outcome,
                result,
                ..
            } => {
                if !matches!(&self.lifecycle, Lifecycle::Open { thread, run } if thread == thread_id && run == run_id)
                    || self.has_open(None)
                {
                    return Err(invalid("finish does not close the open Run"));
                }
                match outcome {
                    Some(RunFinishedOutcome::Cancelled) if result.is_some() => {
                        return Err(invalid("cancelled Run has a result"));
                    }
                    Some(RunFinishedOutcome::Interrupt { interrupts }) => {
                        if interrupts.is_empty() {
                            return Err(invalid("empty interrupt"));
                        }
                        self.verify_interrupts(run_id, interrupts)?;
                    }
                    Some(RunFinishedOutcome::Success {
                        pending_tool_call_ids: Some(ids),
                    }) if !ids.is_empty() => {
                        let mut pending: Vec<_> = self.pending.iter().collect();
                        pending.sort_unstable_by_key(|(_, ordinal)| **ordinal);
                        if !pending.into_iter().map(|(id, _)| id).eq(ids.iter()) {
                            return Err(invalid(
                                "pending list differs from unanswered calls in opening order",
                            ));
                        }
                        self.verify_interrupts(run_id, &[])?;
                    }
                    _ => self.verify_interrupts(run_id, &[])?,
                }
                if self.display {
                    self.display_finish = Some(DisplayFinish::from_outcome(outcome.as_ref()));
                }
                self.lifecycle = Lifecycle::Finished;
            }
            Event::RunError { usage, .. } => {
                self.lifecycle = match self.lifecycle {
                    Lifecycle::Failed | Lifecycle::FailedAfterFinish => {
                        return Err(invalid("duplicate terminal error"));
                    }
                    Lifecycle::Finished => {
                        *usage = None;
                        Lifecycle::FailedAfterFinish
                    }
                    Lifecycle::Open { .. } => {
                        self.abandon();
                        Lifecycle::Failed
                    }
                    Lifecycle::Idle => Lifecycle::Failed,
                };
            }
            _ => return Ok(false),
        }
        Ok(true)
    }

    fn has_open(&self, owner: Option<&str>) -> bool {
        self.entities
            .iter()
            .any(|(_, e)| e.open && owner.is_none_or(|id| e.owner.as_deref() == Some(id)))
            || self
                .steps
                .iter()
                .any(|((scope, _), ())| owner.is_none_or(|id| scope.as_deref() == Some(id)))
            || self.children.iter().any(|(_, child)| {
                child.state == ChildState::Open
                    && owner.is_none_or(|id| child.parent.as_deref() == Some(id))
            })
    }

    fn abandon(&mut self) {
        for key in self
            .entities
            .iter()
            .filter(|(_, e)| e.open)
            .map(|(key, _)| key.clone())
            .collect::<Vec<_>>()
        {
            if let Some(entity) = self.entities.get_mut(&key) {
                entity.open = false;
            }
        }
        for key in self
            .steps
            .iter()
            .map(|(key, ())| key.clone())
            .collect::<Vec<_>>()
        {
            self.steps.remove(&key);
        }
        for id in self
            .children
            .iter()
            .filter(|(_, child)| child.state == ChildState::Open || matches!(&child.state, ChildState::Suspended { run, .. } if self.active_run().is_ok_and(|active| active == run)))
            .map(|(id, _)| id.clone())
            .collect::<Vec<_>>()
        {
            if let Some(child) = self.children.get_mut(&id) {
                child.state = ChildState::Closed;
            }
        }
    }

    fn require_owner(
        &self,
        family: Family,
        id: &str,
        owner: Option<&str>,
    ) -> Result<(), StreamError> {
        if self
            .entities
            .get(&(family, id.into()))
            .is_some_and(|e| e.owner.as_deref() == owner)
        {
            Ok(())
        } else {
            Err(invalid("missing or differently owned entity"))
        }
    }
}

const fn invalid(reason: &'static str) -> StreamError {
    StreamError::Grammar(reason)
}
