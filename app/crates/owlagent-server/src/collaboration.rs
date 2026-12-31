//! One tool catalog and one in-process dispatch path for Native and ACP.
use crate::{
    goal,
    http::{Shared, fail},
    inbox,
    thread_bus::{CreateChat, Source, ThreadBus},
};
use anyhow::Result;
use axum::http::StatusCode as Code;
use owlagent::{
    Content,
    core::{ContextGroup, ErrorKind, SafeFailure},
    harness::{
        capability::{
            Binding, BoundCapability, Capability, CapabilityId, HookFuture, HookPhase, RunView,
        },
        run::{BindContext, ContextBlock, ContextContribution, ContextPosition, ContextRetention},
        subagents::acp::bridge::ToolSpec,
        tools::{BoundToolset, Tool, ToolAdapter, ToolDeclaration, Toolset, ValidatedInvocation},
    },
};
use owlagent_protocol::{ThreadKind, ThreadRole};
use serde_json::{Value, json};
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU8, Ordering},
    },
    time::Duration,
};

#[derive(Clone, Copy)]
pub struct Surface {
    pub kind: ThreadKind,
    pub role: ThreadRole,
    pub inbox: bool,
    pub bot_reports: bool,
}

#[expect(
    clippy::too_many_lines,
    reason = "one declaration catalog for both runtimes"
)]
pub fn specs(surface: Surface, silent: bool) -> Vec<ToolSpec> {
    let mut tools = vec![];
    let mut add = |name: &str,
                   description: &str,
                   required: &[(&str, Value)],
                   optional: &[(&str, Value)]| {
        let properties: serde_json::Map<_, _> = required
            .iter()
            .chain(optional)
            .map(|(key, value)| ((*key).to_owned(), value.clone()))
            .collect();
        let keys: Vec<_> = required.iter().map(|(key, _)| key).collect();
        tools.push(ToolSpec { name: name.into(), identity: format!("acp/host/{name}"), description: description.into(),
            input_schema: json!({"type":"object","properties":properties,"required":keys,"additionalProperties":false}) });
    };
    let text = |limit| json!({"type":"string","minLength":1,"maxLength":limit});
    let choices = |options: &[&str]| json!({"type":"string","enum":options});
    if surface.kind == ThreadKind::Root {
        if surface.role == ThreadRole::Coordinator {
            let opts = [
                ("title", text(240)),
                ("agent_id", text(128)),
                ("task", text(16_384)),
            ];
            add(
                "create_worker",
                "Create a managed worker in this Coordinator's Project. An optional task is admitted separately.",
                &[],
                &opts,
            );
        }
        if surface.role != ThreadRole::Worker {
            add(
                "create_thread",
                "Open an independent chat. Omit project_id to inherit this Project or pass null for a projectless chat. A Coordinator needs a Project. The chat can exist even if its first prompt is not admitted.",
                &[],
                &[
                    ("title", text(240)),
                    (
                        "project_id",
                        json!({"type":["string","null"],"minLength":1,"maxLength":128}),
                    ),
                    ("coordinator", json!({"type":"boolean"})),
                    ("agent_id", text(128)),
                    ("model_id", text(128)),
                    ("task", text(16_384)),
                    ("prompt", text(16_384)),
                ],
            );
            add(
                "stop_thread",
                "Request Stop for the exact active receipt of another visible Thread. Read the current receipt with get_thread first.",
                &[("thread_id", text(128)), ("expected_receipt_id", text(128))],
                &[],
            );
        }
        add(
            "list_threads",
            "List visible Threads across Projects with a cursor. Managed Workers see only themselves and their Coordinator.",
            &[],
            &[
                ("project_id", text(128)),
                ("projectless", json!({"type":"boolean"})),
                ("coordinator_thread_id", text(128)),
                ("active_only", json!({"type":"boolean"})),
                ("query", text(512)),
                ("include_archived", json!({"type":"boolean"})),
                ("limit", json!({"type":"integer","minimum":1,"maximum":100})),
                ("cursor", text(512)),
            ],
        );
        add(
            "get_thread",
            "Read a visible Thread's current metadata and latest outcome excerpts.",
            &[("thread_id", text(128))],
            &[],
        );
        add(
            "send_thread_message",
            "Send a task or result to an eligible Thread. Admission does not prove processing.",
            &[
                ("thread_id", text(128)),
                ("kind", choices(&["task", "report"])),
                ("message", text(16_384)),
            ],
            &[],
        );
        let link = [
            ("kind", choices(&["worktree", "url"])),
            ("target", text(4096)),
        ];
        add(
            "link_thread_resource",
            "Register a worktree path or HTTP URL without granting access.",
            &link,
            &[("label", text(240))],
        );
        add(
            "unlink_thread_resource",
            "Remove a Thread reference without deleting its target.",
            &link,
            &[],
        );
        if surface.inbox {
            add(
                "post_to_inbox",
                "Post a durable owner-facing result, milestone or request for human input.",
                &[
                    ("kind", choices(&["result", "milestone", "needs_human"])),
                    ("title", text(240)),
                    ("message", text(16_384)),
                ],
                &[],
            );
        }
    }
    if silent {
        add(
            "finish_silently",
            "Finish this automatic wake without a reply when there is nothing new to report.",
            &[],
            &[],
        );
    }
    tools
}

pub async fn dispatch(
    app: &Shared,
    source: Source,
    name: &str,
    args: Value,
    call_id: String,
    bot_reports: bool,
) -> Result<Value> {
    let optional = |key| args[key].as_str().map(str::to_owned);
    let string = |key| optional(key).ok_or_else(|| fail(Code::BAD_REQUEST));
    Ok(match name {
        "create_worker" | "create_thread" => {
            if optional("task").is_some() && optional("prompt").is_some() {
                return Err(fail(Code::BAD_REQUEST));
            }
            ThreadBus::create(
                app,
                source,
                CreateChat {
                    worker: name == "create_worker",
                    coordinator: args["coordinator"].as_bool().unwrap_or(false),
                    project: optional("project_id"),
                    explicit_project: args.get("project_id").is_some(),
                    title: optional("title"),
                    agent: optional("agent_id"),
                    model: optional("model_id"),
                    task: optional("task").or_else(|| optional("prompt")),
                },
            )
            .await?
        }
        "list_threads" => ThreadBus::list(app, source, serde_json::from_value(args)?).await?,
        "get_thread" => ThreadBus::get(app, source, string("thread_id")?).await?,
        "stop_thread" => {
            ThreadBus::stop(
                app,
                source,
                string("thread_id")?,
                string("expected_receipt_id")?,
            )
            .await?
        }
        "send_thread_message" if string("thread_id")? == crate::bot::ID => {
            let kind = string("kind")?;
            if !bot_reports || !matches!(kind.as_str(), "report" | "task") {
                return Err(fail(Code::FORBIDDEN));
            }
            crate::bot::report(app, source, call_id, kind, string("message")?).await?
        }
        "send_thread_message" => json!(
            ThreadBus::send(
                app,
                source,
                string("thread_id")?,
                &string("kind")?,
                string("message")?
            )
            .await?
        ),
        "post_to_inbox" => json!(
            ThreadBus::post_to_inbox(app, source, call_id, serde_json::from_value(args)?).await?
        ),
        "link_thread_resource" => json!(
            ThreadBus::link_thread_resource(app, source, serde_json::from_value(args)?).await?
        ),
        "unlink_thread_resource" => {
            json!({"removed":ThreadBus::unlink_thread_resource(app, source, serde_json::from_value(args)?).await?})
        }
        _ => return Err(fail(Code::FORBIDDEN)),
    })
}

pub const INBOX_REMINDER: &str = "<inbox-reminder>Use post_to_inbox for substantial results, milestones and requests that need the owner's attention. Routine progress stays in this Thread.</inbox-reminder>";

pub fn guidance(role: ThreadRole, coordinator: Option<&str>) -> Option<String> {
    match role {
        ThreadRole::Coordinator => Some("<coordination role=\"coordinator\">Own managed workers in this Project. Give each a bounded task; inspect saved outcomes before claiming completion. Handle material updates without acknowledgement loops. Use create_thread for an independent chat.</coordination>".to_owned()),
        ThreadRole::Worker => Some(format!("<coordination role=\"worker\" coordinator=\"{}\">Report verified outcomes, questions and blockers to your Coordinator with send_thread_message. Do not ask the user directly or create independent chats.</coordination>", coordinator.unwrap_or_default())),
        ThreadRole::Ordinary => None,
    }
}

pub async fn links_context(app: &Shared, id: String) -> Result<Option<String>> {
    let links = app.db.read(move |db| inbox::links(db, &id)).await?;
    if links.is_empty() {
        return Ok(None);
    }
    let mut text = String::from("<thread-links>\n");
    for link in links {
        let json = serde_json::to_string(&link.resource)?;
        if text.len() + json.len() > 8192 {
            break;
        }
        text.push_str(&json);
        text.push('\n');
    }
    text.push_str("</thread-links>");
    Ok(Some(text))
}

fn failure(error: &anyhow::Error) -> SafeFailure {
    if let Some(api) = error.downcast_ref::<Code>() {
        return SafeFailure::new(
            ErrorKind::ToolOrExecution,
            "thread_operation_denied",
            format!("Thread operation rejected ({api})"),
        );
    }
    SafeFailure::new(
        ErrorKind::ToolOrExecution,
        "thread_operation_unavailable",
        "Thread operation is unavailable.",
    )
}

#[derive(Clone)]
pub struct ThreadCollaborationCapability {
    id: CapabilityId,
    app: Shared,
    source: Source,
    surface: Surface,
    role_context: Option<String>,
    reminder: bool,
    started: tokio::time::Instant,
    reminders_sent: Arc<AtomicU8>,
}

impl ThreadCollaborationCapability {
    pub fn new(
        app: Shared,
        source: Source,
        surface: Surface,
        owner: Option<&str>,
        user_turn: bool,
    ) -> Self {
        Self {
            id: CapabilityId::new("app.thread_collaboration"),
            app,
            source,
            surface,
            role_context: guidance(surface.role, owner),
            reminder: user_turn
                && surface.inbox
                && surface.kind == ThreadKind::Root
                && matches!(surface.role, ThreadRole::Ordinary | ThreadRole::Coordinator),
            started: tokio::time::Instant::now(),
            reminders_sent: Arc::new(AtomicU8::new(0)),
        }
    }
}

impl Capability for ThreadCollaborationCapability {
    fn id(&self) -> &CapabilityId {
        &self.id
    }
    fn bind(self: Arc<Self>, _: BindContext<'_>) -> Result<Binding, SafeFailure> {
        Ok(Binding::new((*self).clone()))
    }
}

impl BoundCapability for ThreadCollaborationCapability {
    fn wraps(&self, _: HookPhase) -> bool {
        false
    }
    fn toolsets(self: Arc<Self>) -> Vec<Arc<dyn BoundToolset>> {
        vec![self]
    }
    fn context<'a>(&'a self, _: RunView<'a>) -> HookFuture<'a, ContextContribution> {
        Box::pin(async move {
            let mut data = vec![];
            if let Some(guide) = &self.role_context {
                data.push(context("coordination", guide.clone()));
            }
            if let Some(links) = links_context(&self.app, self.source.thread.clone())
                .await
                .map_err(|e| failure(&e))?
            {
                data.push(context("thread_links", links));
            }
            if self.reminder {
                let now = if self.started.elapsed() >= Duration::from_mins(10) {
                    2
                } else {
                    1
                };
                if self.reminders_sent.fetch_max(now, Ordering::Relaxed) < now {
                    data.push(context("inbox_reminder", INBOX_REMINDER.to_owned()));
                }
            }
            Ok(ContextContribution {
                data,
                ..Default::default()
            })
        })
    }
}

fn context(key: &str, text: String) -> ContextBlock {
    ContextBlock::new(
        format!("app.{key}"),
        ContextGroup::RuntimeState,
        text,
        ContextRetention::Optional { priority: 0 },
    )
}

impl BoundToolset for ThreadCollaborationCapability {
    fn id(&self) -> &'static str {
        "app.thread_collaboration"
    }
    fn prepare<'a>(&'a self, _: RunView<'a>) -> HookFuture<'a, Toolset> {
        Box::pin(async move {
            Ok(specs(self.surface, false)
                .into_iter()
                .fold(Toolset::new(), |set, spec| {
                    let declaration = ToolDeclaration::new(&spec.name, spec.input_schema.clone())
                        .description(&spec.description);
                    set.tool(Tool::adapted(
                        declaration,
                        CollaborationTool {
                            app: self.app.clone(),
                            source: self.source.clone(),
                            bot_reports: self.surface.bot_reports,
                            spec,
                        },
                    ))
                }))
        })
    }
}

struct CollaborationTool {
    app: Shared,
    source: Source,
    spec: ToolSpec,
    bot_reports: bool,
}
impl ToolAdapter for CollaborationTool {
    fn validate(&self, args: Value) -> Result<ValidatedInvocation, SafeFailure> {
        if !jsonschema::is_valid(&self.spec.input_schema, &args) {
            return Err(SafeFailure::new(
                ErrorKind::InputOrBinding,
                "invalid_thread_arguments",
                "Invalid collaboration tool arguments.",
            ));
        }
        let app = self.app.clone();
        let source = self.source.clone();
        let name = self.spec.name.clone();
        let bot_reports = self.bot_reports;
        Ok(ValidatedInvocation::local(args.clone(), move |call| {
            Box::pin(async move {
                let result = dispatch(
                    &app,
                    source,
                    &name,
                    args,
                    call.operation_id().as_str().to_owned(),
                    bot_reports,
                )
                .await
                .map_err(|e| failure(&e))?;
                Ok(vec![Content::Text(result.to_string())])
            })
        }))
    }
}

#[derive(Clone)]
pub struct GoalCapability {
    id: CapabilityId,
    target: Option<(Shared, Source, bool, goal::PendingDelivery)>,
    allow_silent: bool,
    silent: Arc<AtomicBool>,
}

impl GoalCapability {
    pub fn new(
        target: Option<(Shared, Source, bool, goal::PendingDelivery)>,
        automatic: bool,
        silent: Arc<AtomicBool>,
    ) -> Self {
        Self {
            id: CapabilityId::new("app.goal"),
            allow_silent: automatic && target.is_none(),
            target,
            silent,
        }
    }
}

impl Capability for GoalCapability {
    fn id(&self) -> &CapabilityId {
        &self.id
    }
    fn bind(self: Arc<Self>, _: BindContext<'_>) -> Result<Binding, SafeFailure> {
        Ok(Binding::new((*self).clone()))
    }
}

impl BoundCapability for GoalCapability {
    fn wraps(&self, _: HookPhase) -> bool {
        false
    }
    fn toolsets(self: Arc<Self>) -> Vec<Arc<dyn BoundToolset>> {
        if self.allow_silent {
            vec![self]
        } else {
            vec![]
        }
    }
    fn context<'a>(&'a self, _: RunView<'a>) -> HookFuture<'a, ContextContribution> {
        Box::pin(async move {
            let data = if let Some((app, source, readable, pending)) = &self.target {
                goal::offer(app, &source.thread, &source.run, *readable)
                    .await
                    .map_err(|e| failure(&e))?
                    .map(|guidance| {
                        *pending.lock().unwrap() = Some(guidance.offered);
                        ContextBlock::new(
                            "app.goal",
                            ContextGroup::RuntimeState,
                            guidance.text,
                            ContextRetention::Required,
                        )
                        .with_position(ContextPosition::Epilogue)
                    })
            } else {
                self.allow_silent.then(|| context("automatic_wake", "If there is nothing new to report, call finish_silently without emitting a reply.".to_owned()))
            };
            Ok(ContextContribution {
                data: data.into_iter().collect(),
                ..Default::default()
            })
        })
    }
}
impl BoundToolset for GoalCapability {
    fn id(&self) -> &'static str {
        "app.goal"
    }
    fn prepare<'a>(&'a self, _: RunView<'a>) -> HookFuture<'a, Toolset> {
        Box::pin(async move {
            let silent = self.silent.clone();
            Ok(Toolset::new().tool(Tool::no_args(
                "finish_silently",
                "Finish an automatic wake with no user-visible answer.",
                move || {
                    let silent = silent.clone();
                    async move {
                        silent.store(true, Ordering::Release);
                        "Finish this turn without emitting any text."
                    }
                },
            )))
        })
    }
}
