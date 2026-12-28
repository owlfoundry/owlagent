use super::{block, decode, encode, error};
use crate::{
    capability::{
        Binding, BoundCapability, Capability, HistoryPatch, HookFuture, HookPhase, Namespace,
        PrefixFold, RunView, StateCodec,
    },
    run::{BindContext, ContextContribution},
    tools::{BoundToolset, OrderingPolicy, Tool, Toolset},
};
use owlagent_core::{CallDisposition, Content, ContextGroup, Message, RequestPart, SafeFailure};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex},
};

#[derive(Clone, Copy, Default)]
pub struct WorkingStateCapability;
const MAX_STATE: usize = 48 * 1024;
const TASKS: &str = "owlagent.tasks";
const NOTES: &str = "owlagent.notes";
#[derive(Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct State {
    next: u64,
    tasks: BTreeMap<String, Task>,
    notes: BTreeMap<String, String>,
}
#[derive(Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
enum Status {
    #[default]
    Pending,
    InProgress,
    Completed,
}
#[derive(Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct Task {
    subject: String,
    #[serde(default)]
    description: String,
    #[serde(default)]
    status: Status,
    #[serde(default)]
    blocked_by: BTreeSet<String>,
}
#[derive(Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct Update {
    task_id: String,
    subject: Option<String>,
    description: Option<String>,
    status: Option<Status>,
    blocked_by: Option<BTreeSet<String>>,
}
#[derive(Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct Delete {
    task_id: String,
}
#[derive(Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct Write {
    key: String,
    value: String,
}
#[derive(Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct Read {
    key: Option<String>,
}

impl State {
    fn validate(&self) -> Result<(), SafeFailure> {
        if self.tasks.len() > 256
            || self.notes.keys().any(|k| k.trim().is_empty())
            || serde_json::to_vec(self).expect("working state").len() > MAX_STATE
        {
            return Err(error("invalid_working_state"));
        }
        let mut settled = BTreeSet::new();
        while settled.len() < self.tasks.len() {
            let before = settled.len();
            for (id, task) in &self.tasks {
                if task.subject.trim().is_empty()
                    || !id
                        .strip_prefix("task-")
                        .and_then(|n| n.parse::<u64>().ok())
                        .is_some_and(|n| n > 0 && n <= self.next)
                {
                    return Err(error("invalid_task"));
                }
                if task.blocked_by.iter().all(|d| settled.contains(d)) {
                    settled.insert(id.clone());
                }
            }
            if settled.len() == before {
                return Err(error("invalid_task_dependency"));
            }
        }
        Ok(())
    }
    fn active(&self) -> Value {
        json!(
            self.tasks
                .iter()
                .filter(|(_, t)| t.status != Status::Completed)
                .collect::<BTreeMap<_, _>>()
        )
    }
}
impl StateCodec for WorkingStateCapability {
    fn version(&self) -> u32 {
        1
    }
    fn validate(&self, ns: &Namespace) -> Result<(), SafeFailure> {
        decode::<State>(ns, MAX_STATE)?.validate()
    }
}
impl Capability for WorkingStateCapability {
    owner!("working_state");
    fn state_codec(&self) -> Option<Arc<dyn StateCodec>> {
        Some(Arc::new(Self))
    }
    fn bind(self: Arc<Self>, ctx: BindContext<'_>) -> Result<Binding, SafeFailure> {
        let state = ctx
            .state()
            .map(|ns| decode(ns, MAX_STATE))
            .transpose()?
            .unwrap_or_default();
        Ok(Binding::new(Working(Arc::new(Mutex::new(state)))))
    }
}
#[derive(Clone)]
struct Working(Arc<Mutex<State>>);
impl Working {
    fn notes(&self) -> [Tool; 2] {
        let write = self.clone();
        let read = self.clone();
        [
            Tool::from_fn(
                "note_write",
                "Write or replace a working note.",
                move |w: Write| {
                    let state = write.clone();
                    async move {
                        state.change(NOTES, |s| {
                            s.notes.insert(w.key.clone(), w.value);
                            Ok(json!({"written":w.key}))
                        })
                    }
                },
            ),
            Tool::from_fn(
                "note_read",
                "Read a note; omit key to list keys.",
                move |r: Read| {
                    let state = read.clone();
                    async move {
                        state.read(NOTES, |s| match r.key {
                            Some(k) => s
                                .notes
                                .get(&k)
                                .map(|v| json!(v))
                                .ok_or_else(|| error("unknown_note")),
                            None => Ok(json!(s.notes.keys().collect::<Vec<_>>())),
                        })
                    }
                },
            ),
        ]
    }
    fn read(
        &self,
        role: &str,
        apply: impl FnOnce(&State) -> Result<Value, SafeFailure>,
    ) -> Result<Content, SafeFailure> {
        let value = apply(&self.0.lock().expect("working state"))?;
        Ok(Content::Structured {
            role: role.into(),
            value,
        })
    }
    fn change(
        &self,
        role: &str,
        apply: impl FnOnce(&mut State) -> Result<Value, SafeFailure>,
    ) -> Result<Content, SafeFailure> {
        let mut guard = self.0.lock().expect("working state");
        let mut candidate = guard.clone();
        let value = apply(&mut candidate)?;
        candidate.validate()?;
        *guard = candidate;
        Ok(Content::Structured {
            role: role.into(),
            value,
        })
    }
}
impl BoundCapability for Working {
    fn wraps(&self, _: HookPhase) -> bool {
        false
    }
    fn toolsets(self: Arc<Self>) -> Vec<Arc<dyn BoundToolset>> {
        vec![self]
    }
    fn checkpoint(&self, v: RunView<'_>) -> Result<Option<Namespace>, SafeFailure> {
        encode(v.owner(), &*self.0.lock().expect("working state")).map(Some)
    }
    fn context<'a>(&'a self, v: RunView<'a>) -> HookFuture<'a, ContextContribution> {
        Box::pin(async move {
            let recent = |role: &str| {
                let Some(Message::Request(request)) = v.history().messages.last() else {
                    return false;
                };
                request.parts.iter().any(|part| {
                    let RequestPart::ToolReturn(reply) = part else {
                        return false;
                    };
                    reply.disposition == CallDisposition::Returned
                        && reply
                            .content
                            .iter()
                            .any(|c| matches!(c, Content::Structured { role: r, .. } if r == role))
                })
            };
            let s = self.0.lock().expect("working state");
            let mut text = String::new();
            if !recent(TASKS) && s.tasks.values().any(|t| t.status != Status::Completed) {
                text = format!("Active tasks: {}\n", s.active());
            }
            if !s.notes.is_empty() && !recent(NOTES) {
                text.push_str("Notes: ");
                text.push_str(&json!(s.notes).to_string());
            }
            text.truncate(text.floor_char_boundary(8192));
            Ok(block("working_state", ContextGroup::RuntimeState, text))
        })
    }
}
impl BoundToolset for Working {
    fn id(&self) -> &'static str {
        "working_state"
    }
    fn prepare<'a>(&'a self, _: RunView<'a>) -> HookFuture<'a, Toolset> {
        Box::pin(async move {
            let create = self.clone();
            let update = self.clone();
            let list = self.clone();
            let delete = self.clone();

            let tools = [
                Tool::from_fn(
                    "task_create",
                    "Create a task; blocked_by references existing task IDs.",
                    move |task: Task| {
                        let state = create.clone();
                        async move {
                            state.change(TASKS, |s| {
                                s.next = s
                                    .next
                                    .checked_add(1)
                                    .ok_or_else(|| error("task_id_limit"))?;
                                let id = format!("task-{}", s.next);
                                s.tasks.insert(id.clone(), task);
                                Ok(json!({"task_id":id,"task":s.tasks[&id]}))
                            })
                        }
                    },
                ),
                Tool::from_fn(
                    "task_update",
                    "Update a task. Supplied dependencies replace the prior set.",
                    move |u: Update| {
                        let state = update.clone();
                        async move {
                            state.change(TASKS, |s| {
                                let t = s
                                    .tasks
                                    .get_mut(&u.task_id)
                                    .ok_or_else(|| error("unknown_task"))?;
                                if let Some(x) = u.subject {
                                    t.subject = x;
                                }
                                if let Some(x) = u.description {
                                    t.description = x;
                                }
                                if let Some(x) = u.status {
                                    t.status = x;
                                }
                                if let Some(x) = u.blocked_by {
                                    t.blocked_by = x;
                                }
                                Ok(json!({"task_id":u.task_id,"task":t}))
                            })
                        }
                    },
                ),
                Tool::no_args(
                    "task_list",
                    "List all tasks and their dependencies.",
                    move || {
                        let state = list.clone();
                        async move { state.read(TASKS, |s| Ok(json!(s.tasks))) }
                    },
                ),
                Tool::from_fn(
                    "task_delete",
                    "Delete a task and remove references to it.",
                    move |d: Delete| {
                        let state = delete.clone();
                        async move {
                            state.change(TASKS, |s| {
                                s.tasks
                                    .remove(&d.task_id)
                                    .ok_or_else(|| error("unknown_task"))?;
                                for t in s.tasks.values_mut() {
                                    t.blocked_by.remove(&d.task_id);
                                }
                                Ok(json!({"deleted":d.task_id}))
                            })
                        }
                    },
                ),
            ];
            Ok(tools
                .into_iter()
                .chain(self.notes())
                .fold(Toolset::new(), |set, t| {
                    set.tool(t.version("1").ordering(OrderingPolicy::BatchSequential))
                }))
        })
    }
}

/// Semantic history compression. This does not request a steering handoff.
#[derive(Clone, Copy)]
pub struct HandoffCapability {
    pub threshold_percent: u8,
}
impl Default for HandoffCapability {
    fn default() -> Self {
        Self {
            threshold_percent: 50,
        }
    }
}
impl StateCodec for HandoffCapability {
    fn version(&self) -> u32 {
        1
    }
    fn validate(&self, ns: &Namespace) -> Result<(), SafeFailure> {
        if let Some(summary) = decode::<Option<Summary>>(ns, 16 * 1024)?
            && summary.summary.trim().is_empty()
        {
            return Err(error("invalid_handoff_summary"));
        }
        Ok(())
    }
}
impl Capability for HandoffCapability {
    owner!("handoff");
    fn state_codec(&self) -> Option<Arc<dyn StateCodec>> {
        Some(Arc::new(*self))
    }
    fn bind(self: Arc<Self>, ctx: BindContext<'_>) -> Result<Binding, SafeFailure> {
        if !(1..=100).contains(&self.threshold_percent) {
            return Err(error("invalid_handoff_threshold"));
        }
        Ok(Binding::new(Handoff {
            threshold: self.threshold_percent,
            pending: Arc::new(Mutex::new(
                ctx.state()
                    .map(|ns| decode(ns, 16 * 1024))
                    .transpose()?
                    .flatten(),
            )),
        }))
    }
}
struct Handoff {
    threshold: u8,
    pending: Arc<Mutex<Option<Summary>>>,
}
#[derive(Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct Summary {
    summary: String,
    #[serde(default)]
    next_steps: Vec<String>,
}
impl BoundToolset for Handoff {
    fn id(&self) -> &'static str {
        "handoff"
    }
    fn prepare<'a>(&'a self, _: RunView<'a>) -> HookFuture<'a, Toolset> {
        Box::pin(async move {
            let pending = self.pending.clone();
            let tool = Tool::from_fn(
                "handoff",
                "Summarize settled history for the next model step; preserve decisions and unfinished work.",
                move |input: Summary| {
                    let pending = pending.clone();
                    async move {
                        if input.summary.trim().is_empty()
                            || serde_json::to_vec(&input).expect("summary").len() > 16 * 1024
                        {
                            return Err(error("invalid_handoff_summary"));
                        }
                        *pending.lock().expect("handoff") = Some(input);
                        Ok("Summary queued for the next settled history boundary.")
                    }
                },
            )
            .version("1")
            .ordering(OrderingPolicy::BatchSequential);
            Ok(Toolset::new().tool(tool))
        })
    }
}
impl BoundCapability for Handoff {
    fn checkpoint(&self, v: RunView<'_>) -> Result<Option<Namespace>, SafeFailure> {
        encode(v.owner(), &*self.pending.lock().expect("handoff")).map(Some)
    }
    fn wraps(&self, _: HookPhase) -> bool {
        false
    }
    fn toolsets(self: Arc<Self>) -> Vec<Arc<dyn BoundToolset>> {
        vec![self]
    }
    fn context<'a>(&'a self, v: RunView<'a>) -> HookFuture<'a, ContextContribution> {
        Box::pin(async move {
            let s = v.summary();
            if let (Some(input), Some(window)) = (s.last_input_tokens, s.context_window)
                && window > 0
                && u128::from(input) * 100 >= u128::from(window) * u128::from(self.threshold)
            {
                return Ok(block(
                    "handoff",
                    ContextGroup::RuntimeState,
                    "<handoff-reminder>Summarize settled work with handoff before the context fills.</handoff-reminder>".into(),
                ));
            }
            Ok(ContextContribution::default())
        })
    }
    fn requires_driver_actions(&self) -> bool {
        true
    }
    fn history_fold_applied(&self) {
        *self.pending.lock().expect("handoff") = None;
    }
    fn process_history<'a>(&'a self, v: RunView<'a>) -> HookFuture<'a, Option<HistoryPatch>> {
        Box::pin(async move {
            let pending = self.pending.lock().expect("handoff");
            let Some(summary) = pending.as_ref() else {
                return Ok(None);
            };
            let (end, _) = crate::run::compaction::protected_suffix(&v.history().messages);
            Ok((end > 0).then_some(HistoryPatch {
                fold: Some(PrefixFold {
                    message_count: end,
                    summary: json!(summary).to_string(),
                }),
                ..Default::default()
            }))
        })
    }
}
