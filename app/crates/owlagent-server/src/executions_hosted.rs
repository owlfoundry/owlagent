//! App-owned callbacks from outbound ACP peers. Never transfer prompt-bound interactions.
use crate::{acp_bridge::reply, http::Shared};
use owlagent::{
    AgentBuilder, BoxFuture, Content, ExecutionId, RunIdentity, SafeFailure, ToolExecutionRuntime,
    core::CallReply,
    harness::{
        subagents::acp::{CallbackError, bridge::DispatchOutcome},
        tools::{
            ExecutionControl, ExecutionStatus, LocalExecutionLimits, LocalExecutionSummary,
            OrderingPolicy, RetainedResult, Tool, ToolAdapter, ToolDeclaration,
            ValidatedInvocation,
        },
    },
};
use rusqlite::{OptionalExtension, params};
use serde_json::{Value, json};
use std::{collections::HashMap, sync::Mutex, time::Duration};
use tokio::sync::{Semaphore, watch};
use tokio_util::sync::CancellationToken;

pub const PREFIX: &str = "exec-acp-";
type Invoke =
    Box<dyn FnOnce(CancellationToken) -> BoxFuture<'static, Result<Value, CallbackError>> + Send>;

pub struct Owned {
    active: Mutex<HashMap<String, CancellationToken>>,
    permits: std::sync::Arc<Semaphore>,
    changed: watch::Sender<()>,
}

impl Default for Owned {
    fn default() -> Self {
        Self {
            active: Mutex::default(),
            permits: std::sync::Arc::new(Semaphore::new(LocalExecutionLimits::default().active)),
            changed: watch::Sender::default(),
        }
    }
}

pub(crate) fn prune(db: &rusqlite::Connection) -> rusqlite::Result<()> {
    let limit = LocalExecutionLimits::default().terminal;
    db.execute("DELETE FROM retained_executions WHERE execution_id IN (
        SELECT r.execution_id FROM retained_executions r JOIN acp_host_executions a USING(execution_id)
        WHERE r.status IN ('succeeded','failed','cancelled','lost') AND julianday(r.updated_at)<julianday('now','-1 hour')
        UNION ALL
        SELECT r.execution_id FROM (SELECT r.execution_id,r.updated_at FROM retained_executions r JOIN acp_host_executions a USING(execution_id)
        WHERE r.status IN ('succeeded','failed','cancelled','lost') ORDER BY r.updated_at DESC,r.execution_id DESC LIMIT -1 OFFSET ?1) r
    )", [limit])?;
    Ok(())
}

pub(crate) const CONTROLS: [(&str, &str); 4] = [
    (
        "tool_execution_info",
        "Inspect the state of a retained Host tool execution.",
    ),
    (
        "tool_execution_wait",
        "Wait briefly for a retained Host tool without cancelling it.",
    ),
    (
        "tool_execution_result",
        "Retrieve a retained Host tool result on this Thread.",
    ),
    (
        "tool_execution_cancel",
        "Request cancellation of a retained Host tool on this Thread.",
    ),
];

pub(crate) fn control_schema(name: &str) -> Value {
    let mut properties = json!({"execution_id":{"type":"string","minLength":1,"maxLength":128}});
    if name == "tool_execution_wait" {
        properties["seconds"] = json!({"type":"integer","minimum":1,"maximum":30});
    }
    json!({"type":"object","properties":properties,"required":["execution_id"],"additionalProperties":false})
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct ControlArgs {
    execution_id: String,
    seconds: Option<u64>,
}

#[derive(Clone)]
struct NativeControl {
    app: Shared,
    caller: RunIdentity,
    name: &'static str,
}

pub(crate) fn bind_native(
    builder: AgentBuilder,
    app: &Shared,
    caller: &RunIdentity,
) -> AgentBuilder {
    CONTROLS
        .into_iter()
        .fold(builder, |builder, (name, description)| {
            let mut declaration =
                ToolDeclaration::new(name, control_schema(name)).description(description);
            declaration.ordering = OrderingPolicy::Control;
            builder.tool(Tool::adapted(
                declaration,
                NativeControl {
                    app: app.clone(),
                    caller: caller.clone(),
                    name,
                },
            ))
        })
}

impl ToolAdapter for NativeControl {
    fn validate(&self, args: Value) -> Result<ValidatedInvocation, SafeFailure> {
        let parsed = parse(&args, self.name).map_err(|_| {
            SafeFailure::new(
                owlagent::ErrorKind::InputOrBinding,
                "invalid_execution_control_arguments",
                "Invalid execution control arguments.",
            )
        })?;
        let tool = self.clone();
        Ok(ValidatedInvocation::local(args, move |call| {
            Box::pin(async move {
                let (value, _) = tokio::select! {
                    () = call.cancelled() => return Err(unavailable()),
                    result = execute_control(&tool.app, &tool.caller, tool.name, parsed, call.deadline()) => result.map_err(|_| unavailable())?,
                };
                Ok(vec![Content::Structured {
                    role: "tool_result".into(),
                    value,
                }])
            })
        }))
    }
}

fn parse(args: &Value, name: &str) -> Result<ControlArgs, CallbackError> {
    let args: ControlArgs =
        serde_json::from_value(args.clone()).map_err(|_| CallbackError::InvalidParameters)?;
    if args.execution_id.is_empty()
        || args.execution_id.len() > 128
        || args.execution_id.chars().any(char::is_control)
        || args
            .seconds
            .is_some_and(|seconds| name != "tool_execution_wait" || !(1..=30).contains(&seconds))
    {
        return Err(CallbackError::InvalidParameters);
    }
    Ok(args)
}

pub(crate) struct Record {
    pub status: ExecutionStatus,
    pub tool: String,
    pub output: Option<Value>,
}

impl Owned {
    pub(crate) async fn record(
        db: &crate::db::Db,
        control: &ExecutionControl,
    ) -> Result<Record, SafeFailure> {
        let caller = control.caller.clone();
        let key = control.execution.as_str().to_owned();
        if caller.principal != "owner" {
            return Err(unavailable());
        }
        let found = db.read(move |db| Ok(db.query_row("SELECT r.status,a.tool_name,a.result_json
            FROM retained_executions r JOIN acp_host_executions a USING(execution_id) JOIN threads t USING(thread_id)
            WHERE r.execution_id=?1 AND t.thread_id=?2 AND t.lineage_id=?3 AND a.lineage_id=?3",
            params![key,caller.history.thread_id.as_str(),caller.history.lineage_id.as_str()],
            |row| Ok((row.get::<_, String>(0)?,row.get::<_, String>(1)?,row.get::<_, Option<String>>(2)?))).optional()?))
            .await.map_err(|_| unavailable())?;
        let (status, tool, raw) = found.ok_or_else(unavailable)?;
        Ok(Record {
            status: serde_json::from_value(json!(status)).map_err(|_| unavailable())?,
            tool,
            output: raw
                .map(|text| serde_json::from_str(&text))
                .transpose()
                .map_err(|_| unavailable())?,
        })
    }

    pub(crate) async fn wait(
        &self,
        db: &crate::db::Db,
        control: &ExecutionControl,
        deadline: tokio::time::Instant,
    ) -> Result<ExecutionStatus, SafeFailure> {
        let mut changes = self.changed.subscribe();
        loop {
            let status = Self::record(db, control).await?.status;
            if status != ExecutionStatus::Running
                || tokio::time::timeout_at(deadline, changes.changed())
                    .await
                    .is_err()
            {
                return Ok(status);
            }
        }
    }

    pub(crate) async fn cancel(
        &self,
        db: &crate::db::Db,
        control: &ExecutionControl,
    ) -> Result<ExecutionStatus, SafeFailure> {
        let status = Self::record(db, control).await?.status;
        if status == ExecutionStatus::Running
            && let Some(token) = self.active.lock().unwrap().get(control.execution.as_str())
        {
            token.cancel();
        }
        Ok(status)
    }

    pub(crate) async fn pending(
        db: &crate::db::Db,
        caller: &RunIdentity,
        limit: usize,
    ) -> Result<Vec<LocalExecutionSummary>, SafeFailure> {
        if caller.principal != "owner" {
            return Ok(vec![]);
        }
        let scope = caller.history.clone();
        db.read(move |db| Ok(db.prepare_cached("SELECT r.execution_id FROM retained_executions r JOIN acp_host_executions a USING(execution_id)
            JOIN threads t USING(thread_id) WHERE t.thread_id=?1 AND t.lineage_id=?2 AND a.lineage_id=?2 AND r.status='running'
            ORDER BY r.updated_at DESC,r.execution_id LIMIT ?3")?.query_map(params![scope.thread_id.as_str(),scope.lineage_id.as_str(),limit], |row| {
                Ok(LocalExecutionSummary { execution: ExecutionId::new(row.get::<_, String>(0)?), status: ExecutionStatus::Running })
            })?.collect::<rusqlite::Result<Vec<_>>>()?)).await.map_err(|_| unavailable())
    }
}

pub(crate) fn unavailable() -> SafeFailure {
    SafeFailure::new(
        owlagent::ErrorKind::InputOrBinding,
        "execution_unavailable",
        "Execution is unavailable in this Thread lineage.",
    )
}

#[expect(
    clippy::too_many_lines,
    reason = "keep the callback, foreground race and write acknowledgement together"
)]
pub async fn invoke(
    app: &Shared,
    caller: RunIdentity,
    name: String,
    prompt: CancellationToken,
    wait: Option<Duration>,
    run: Invoke,
) -> Result<DispatchOutcome, CallbackError> {
    let Some(wait) = wait else {
        return tokio::select! {
            () = prompt.cancelled() => Err(CallbackError::Denied),
            result = run(prompt.clone()) => result.map(|data| reply(data).into()),
        };
    };
    let owned = &app.executions.hosted;
    let permit = owned
        .permits
        .clone()
        .try_acquire_owned()
        .map_err(|_| CallbackError::Denied)?;
    let id = format!("{PREFIX}{}", uuid::Uuid::new_v4());
    let token = app.stop.child_token();
    let unwritten = token.clone().drop_guard();
    let (send, mut done) = tokio::sync::oneshot::channel();
    let key = id.clone();
    let source = caller.clone();
    let tool = name.clone();
    app.db.write(move |db| {
        let changed = db.execute("INSERT INTO retained_executions(execution_id,thread_id,origin_run_id,kind,status,target_json,updated_at)
            SELECT ?1,r.thread_id,r.run_id,?2,'running','{}',?3 FROM runs r JOIN threads t USING(thread_id)
            WHERE r.run_id=?4 AND r.thread_id=?5 AND t.lineage_id=?6 AND r.writer_epoch=t.writer_epoch AND r.ended_at IS NULL",
            params![key, if matches!(tool.as_str(), "run_program" | "run_code") { "codeact" } else { "tool" },
                crate::now()?,source.run_id.as_str(),source.history.thread_id.as_str(),source.history.lineage_id.as_str()])?;
        anyhow::ensure!(changed == 1, "ACP execution source is no longer active");
        db.execute("INSERT INTO acp_host_executions(execution_id,lineage_id,tool_name) VALUES(?1,?2,?3)",
            params![key,source.history.lineage_id.as_str(),tool])?;
        Ok(())
    }).await.map_err(|_| CallbackError::Denied)?;
    owned
        .active
        .lock()
        .unwrap()
        .insert(id.clone(), token.clone());
    let state = app.clone();
    let key = id.clone();
    let cancellation = token.clone();
    let data_scope = caller.history.clone();
    app.tasks.spawn(async move {
        let _permit = permit;
        let output = if cancellation.is_cancelled() {
            Err(CallbackError::Denied)
        } else {
            run(cancellation.clone()).await
        };
        let status = if cancellation.is_cancelled() {
            "cancelled"
        } else if output.is_ok() {
            "succeeded"
        } else {
            "failed"
        };
        let value = output.unwrap_or_else(|_| json!({"error":"host_tool_failed"}));
        let stored = value.clone();
        let row = key.clone();
        let changed = state
            .db
            .write(move |db| {
                db.execute(
                    "UPDATE acp_host_executions SET result_json=?2 WHERE execution_id=?1",
                    params![row, stored.to_string()],
                )?;
                let changed = db.execute(
                    "UPDATE retained_executions SET status=?2,updated_at=?3 WHERE execution_id=?1",
                    params![row, status, crate::now()?],
                )? != 0;
                prune(db)?;
                Ok(changed)
            })
            .await
            .unwrap_or(false);
        let owned = &state.executions.hosted;
        owned.active.lock().unwrap().remove(&key);
        owned.changed.send_modify(|()| {});
        let _ = send.send(changed.then_some((status, value)));
        if changed {
            notify(&state, &key, &data_scope).await;
        }
    });
    // Only the prompt's wait can be revoked; the app owns the callback once it is handed off.
    let admitted = tokio::select! {
        biased;
        completion = &mut done => Some(completion.map_err(|_| CallbackError::Unknown)?.ok_or(CallbackError::Unknown)?),
        () = prompt.cancelled() => { token.cancel(); return Err(CallbackError::Denied); },
        () = tokio::time::sleep(wait) => None,
    };
    if let Some((status, value)) = admitted {
        unwritten.disarm();
        return Ok(with_result_ack(
            app,
            id,
            json!({"status":status,"value":value}),
        ));
    }
    let scope = caller.history;
    let weak = std::sync::Arc::downgrade(app);
    Ok(DispatchOutcome {
        value: reply(crate::executions::receipt(&id, &name, "running")),
        on_written: Some(Box::new(move || {
            unwritten.disarm();
            if let Some(app) = weak.upgrade() {
                let state = app.clone();
                app.tasks.spawn(async move {
                    let key = id.clone();
                    if state
                        .db
                        .write(move |db| {
                            Ok(db.execute(
                                "UPDATE acp_host_executions SET handed_off=1 WHERE execution_id=?1",
                                [key],
                            )?)
                        })
                        .await
                        .is_ok()
                    {
                        notify(&state, &id, &scope).await;
                    }
                });
            }
        })),
    })
}

pub fn with_result_ack(app: &Shared, id: String, value: Value) -> DispatchOutcome {
    let runtime = app.executions.clone();
    let tasks = app.tasks.clone();
    DispatchOutcome {
        value: reply(value),
        on_written: Some(Box::new(move || {
            tasks.spawn(async move {
                let _ = runtime.acknowledge_delivery(&id).await;
            });
        })),
    }
}

async fn notify(app: &Shared, id: &str, scope: &owlagent::HistoryScope) {
    let key = id.to_owned();
    let scope = scope.clone();
    let thread = scope.thread_id.as_str().to_owned();
    let published = app.db.write(move |db| {
        let row: Option<(String, String, String)> = db.query_row("SELECT r.origin_run_id,a.tool_name,r.status FROM retained_executions r
            JOIN acp_host_executions a USING(execution_id) WHERE execution_id=?1 AND a.handed_off=1 AND a.result_delivered=0
            AND r.status IN ('succeeded','failed','cancelled','lost')", [&key],
            |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?))).optional()?;
        let Some((run,tool,status)) = row else { return Ok(false); };
        crate::executions::notification(db, &scope, &run, &key, &tool, &status)
    }).await.unwrap_or(false);
    if published {
        app.hub.invalidate("thread", &thread);
        crate::thread_bus::ThreadBus::schedule(app, thread);
    }
}

pub async fn control(
    app: &Shared,
    caller: &RunIdentity,
    name: &str,
    args: &Value,
) -> Result<(Value, bool), CallbackError> {
    execute_control(app, caller, name, parse(args, name)?, None).await
}

async fn execute_control(
    app: &Shared,
    caller: &RunIdentity,
    name: &str,
    args: ControlArgs,
    deadline: Option<std::time::Instant>,
) -> Result<(Value, bool), CallbackError> {
    let id = args.execution_id;
    let until = std::time::Instant::now() + Duration::from_secs(args.seconds.unwrap_or(5));
    let until = deadline.map_or(until, |deadline| deadline.min(until));
    let runtime = &app.executions;
    let control = ExecutionControl {
        caller: caller.clone(),
        execution: ExecutionId::new(&id),
    };
    if id.starts_with(PREFIX) {
        let snapshot = Owned::record(&app.db, &control)
            .await
            .map_err(|_| CallbackError::Denied)?;
        let status = match name {
            "tool_execution_cancel" => runtime.cancel(&control).await,
            "tool_execution_wait" => runtime.wait(&control, until).await,
            _ => Ok(snapshot.status),
        }
        .map_err(|_| CallbackError::Denied)?;
        let value = if name == "tool_execution_result" {
            snapshot.output
        } else {
            None
        };
        let acknowledge = value.is_some();
        return Ok((
            json!({"execution_id":id,"tool_name":snapshot.tool,"status":status,"value":value}),
            acknowledge,
        ));
    }
    let result = match name {
        "tool_execution_info" => {
            json!({"status":runtime.inspect(&control).await.map_err(|_| CallbackError::Denied)?})
        }
        "tool_execution_wait" => {
            json!({"status":runtime.wait(&control,until).await.map_err(|_| CallbackError::Denied)?})
        }
        "tool_execution_cancel" => {
            json!({"status":runtime.cancel(&control).await.map_err(|_| CallbackError::Denied)?})
        }
        "tool_execution_result" => match runtime
            .result(&control)
            .await
            .map_err(|_| CallbackError::Denied)?
        {
            RetainedResult::Ready(value) => {
                let (disposition, content) = match value.as_ref() {
                    CallReply::Return(reply) => (json!(reply.disposition), &reply.content),
                    CallReply::Retry { content, .. } => (json!("retry"), content),
                };
                let content: Vec<_> = content.iter().map(|item| match item {
                    Content::Text(_) | Content::Structured { .. } | Content::Speech { .. } => json!(item),
                    Content::Object { reference, media_type, display_name } => json!({"object_ref": reference,"media_type":media_type,"display_name":display_name}),
                    _ => json!({"omitted":"Retrieve the attachment separately with authorization."}),
                }).collect();
                return Ok((
                    json!({"status":"ready","disposition":disposition,"content":content}),
                    true,
                ));
            }
            RetainedResult::Pending(status) => json!({"status":status}),
            RetainedResult::Lost => json!({"status":ExecutionStatus::Lost}),
            RetainedResult::Expired => json!({"status":ExecutionStatus::Expired}),
            RetainedResult::Unknown => json!({"status":ExecutionStatus::Unknown}),
        },
        _ => return Err(CallbackError::Unsupported),
    };
    Ok((result, false))
}
