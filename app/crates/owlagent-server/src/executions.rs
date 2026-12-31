use crate::{
    checkpoint,
    db::Db,
    http::{ApiResult, Shared, fail},
    threads::{self, new_id},
};
use anyhow::{Context, Result};
use axum::{
    Json, Router,
    extract::{Path, Query, State},
    http::StatusCode as Code,
    routing::{get, post},
};
use owlagent::{
    BlobBackedExecutionRecordStore, BoxFuture, ErrorKind, ExecutionId, ExecutionRecordHead,
    ExecutionRecordPointer, HistoryScope, LineageId, LocalExecutionLimits,
    LocalToolExecutionRuntime, RunId, RunIdentity, SafeFailure, ThreadId, ToolExecutionRuntime,
    core::BytesValue,
    harness::tools::{
        EffectOwner, EffectTarget, ExecutionControl, ExternalContract, ExternalResult,
    },
    storage::state::StateBlobStore,
};
use rusqlite::{OptionalExtension, Transaction, params};
use serde_json::{Value, json};
use std::sync::Arc;
pub fn routes() -> Router<Shared> {
    Router::new()
        .route("/usage/recent", get(usage))
        .route("/usage", get(crate::usage_ledger::get))
        .route("/threads/{id}/work", get(work))
        .route("/threads/{id}/subagents", get(children))
        .route("/threads/{id}/executions", get(list))
        .route("/threads/{id}/executions/{exec_id}/cancel", post(cancel))
        .route("/threads/{id}/executions/{exec_id}/respond", post(respond))
}
fn lost() -> SafeFailure {
    SafeFailure::new(
        ErrorKind::StateOrIntegrity,
        "execution_head_failed",
        "Execution storage unavailable.",
    )
}
impl ExecutionRecordHead for Db {
    fn current(&self) -> BoxFuture<'_, Result<Option<ExecutionRecordPointer>, SafeFailure>> {
        Box::pin(async move {
            self.read(|db| {
                let p: Option<String> = db
                    .query_row("SELECT pointer FROM execution_head", [], |r| r.get(0))
                    .optional()?;
                Ok(p.map(|s| serde_json::from_str(&s)).transpose()?)
            })
            .await
            .map_err(|_| lost())
        })
    }
    fn publish(&self, pointer: ExecutionRecordPointer) -> BoxFuture<'_, Result<(), SafeFailure>> {
        Box::pin(async move {
            self.write(move |tx| {
                tx.execute(
                    "INSERT OR REPLACE INTO execution_head(singleton,pointer) VALUES(1,?)",
                    [serde_json::to_string(&pointer)?],
                )?;
                Ok(())
            })
            .await
            .map_err(|_| lost())
        })
    }
}
pub async fn open(
    db: Db,
    store: Arc<dyn StateBlobStore>,
    instance: String,
    hub: Arc<crate::realtime::LiveThreadHub>,
) -> Result<Arc<crate::mcp::supervision::Runtime>> {
    let records = Arc::new(BlobBackedExecutionRecordStore::new(
        store,
        Arc::new(db.clone()),
    ));
    let local = LocalToolExecutionRuntime::open(
        records,
        LocalExecutionLimits::default(),
        Arc::new(|i, _, _| i.principal == "owner"),
        Arc::new(|effect, version| {
            question_contract(
                &effect.method,
                &effect.target,
                &effect.owner,
                &effect.decision,
                version,
            )
        }),
    )
    .await
    .map_err(|_| fail(Code::INTERNAL_SERVER_ERROR))?;
    Ok(Arc::new(
        crate::mcp::supervision::Runtime::new(local, db, instance, hub).await?,
    ))
}
// The SDK caches live external contracts but deliberately persists only their identity. Rehydrate
// the built-in question v1 contract, not arbitrary similarly named external tools.
fn question_contract(
    method: &str,
    target: &EffectTarget,
    owner: &EffectOwner,
    decision: &Value,
    version: &str,
) -> Option<ExternalContract> {
    (version == "1"
        && matches!(owner, EffectOwner::External { .. })
        && method == "ask_user_question_async"
        && target.surface == "tool/owlagent.user_interaction/ask_user_question_async"
        && target.provider.is_none() && target.device.is_none()
        && target.generation.is_none() && target.session.is_none()
        && decision["contract"] == version
        && decision["owner"] == "owlagent.user_interaction")
        .then(|| ExternalContract::new(version, json!({
            "type":"object", "additionalProperties":false,
            "properties":{
                "choices":{"type":"array","maxItems":32,"items":{"type":"string","maxLength":256}},
                "text":{"type":"string","maxLength":4096}
            }
        }), Ok, question_answer))
}

pub(crate) const BLOCKING_QUESTION: &str = "tool/owlagent.user_interaction/ask_user_question";

pub(crate) fn question_descriptor(arguments: &Value) -> Value {
    json!({"question":arguments["question"],"options":arguments["options"],
        "min_selections":arguments["min_selections"],"max_selections":arguments["max_selections"],
        "allow_free_form":arguments["allow_free_form"]})
}

pub(crate) async fn index_question(
    db: &Db,
    request: &owlagent::harness::tools::AdmissionRequest,
    id: &ExecutionId,
    expiry: Option<time::OffsetDateTime>,
) -> Result<(), SafeFailure> {
    let effect = &request.effect;
    if question_contract(
        &effect.method,
        &effect.target,
        &effect.owner,
        &effect.decision,
        "1",
    )
    .is_none()
    {
        return Ok(());
    }
    let origin = request.origin.clone();
    let id = id.clone();
    let admitting = expiry.is_some();
    let expires_at = expiry.and_then(|time| {
        time.format(&time::format_description::well_known::Rfc3339)
            .ok()
    });
    let descriptor =
        json!({"question":question_descriptor(&effect.operands),"expires_at":expires_at})
            .to_string();
    db.write(move |tx| {
        // Reconciliation can repair an admission whose original writer ended;
        // it still belongs to that Run and the same Thread lineage.
        let changed = tx.execute("INSERT INTO retained_executions(execution_id,thread_id,origin_run_id,kind,status,target_json,updated_at)
            SELECT ?1,r.thread_id,r.run_id,'external_question','pending',?2,?3 FROM runs r JOIN threads t USING(thread_id)
            WHERE r.run_id=?4 AND r.thread_id=?5 AND t.lineage_id=?6 AND (NOT ?7 OR (r.writer_epoch=t.writer_epoch AND r.ended_at IS NULL))
            ON CONFLICT(execution_id) DO UPDATE SET target_json=CASE WHEN json_extract(retained_executions.target_json,'$.question') IS NULL
                THEN excluded.target_json ELSE retained_executions.target_json END
            WHERE retained_executions.kind='external_question' AND retained_executions.thread_id=excluded.thread_id
            AND retained_executions.origin_run_id=excluded.origin_run_id",
            params![id.as_str(),descriptor,crate::now()?,origin.run_id.as_str(),origin.history.thread_id.as_str(),origin.history.lineage_id.as_str(),admitting])?;
        crate::http::require(changed == 1, Code::CONFLICT)
    }).await.map_err(|_| lost())
}

fn question_answer(arguments: &Value, result: &ExternalResult) -> Result<Value, SafeFailure> {
    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Answer {
        #[serde(default)]
        choices: Vec<String>,
        text: Option<String>,
    }
    let invalid = || {
        SafeFailure::new(
            ErrorKind::ToolOrExecution,
            "external_result_invalid",
            "Invalid structured question answer.",
        )
    };
    let ExternalResult::Answer(value) = result else {
        return Err(invalid());
    };
    let Answer { mut choices, text } =
        serde_json::from_value(value.clone()).map_err(|_| invalid())?;
    // The SDK validated and normalized these operands before admitting the original execution.
    let options = arguments["options"].as_array().ok_or_else(invalid)?;
    let min = arguments["min_selections"].as_u64().ok_or_else(invalid)?;
    let max = arguments["max_selections"].as_u64().ok_or_else(invalid)?;
    let count = u64::try_from(choices.len()).map_err(|_| invalid())?;
    if count > 32 || !(min..=max).contains(&count) {
        return Err(invalid());
    }
    let mut selected = std::collections::BTreeSet::new();
    for choice in &mut choices {
        if choice.chars().count() > 256 {
            return Err(invalid());
        }
        *choice = choice.split_whitespace().collect::<Vec<_>>().join(" ");
        if choice.is_empty()
            || !selected.insert(choice.as_str())
            || !options.iter().any(|option| option.as_str() == Some(choice))
        {
            return Err(invalid());
        }
    }
    let text = match &text {
        Some(text)
            if arguments["allow_free_form"] == true
                && text.chars().count() <= 4096
                && !text.trim().is_empty() =>
        {
            Some(text.trim())
        }
        None if !choices.is_empty() => None,
        _ => return Err(invalid()),
    };
    Ok(if let Some(text) = text {
        json!({"choices":choices,"text":text})
    } else {
        json!({"choices":choices})
    })
}

pub(crate) async fn caller(app: &Shared, id: String, respond: bool) -> Result<RunIdentity> {
    app.db
        .read(move |c| {
            let lineage: String = c
                .query_row(
                    "SELECT lineage_id FROM threads WHERE thread_id=?1 AND (kind IN ('root','async_child') OR (?3 AND kind='bot' AND thread_id=?2))",
                    params![id, crate::bot::ID, respond],
                    |r| r.get(0),
                )
                .optional()?
                .ok_or_else(|| fail(Code::NOT_FOUND))?;
            Ok(RunIdentity {
                history: HistoryScope {
                    thread_id: ThreadId::new(id),
                    lineage_id: LineageId::new(lineage),
                },
                principal: "owner".into(),
                run_id: RunId::new(new_id("control")),
            })
        })
        .await
}
pub(crate) async fn stop_for_delete(app: &Shared, id: &str) -> Result<()> {
    let caller = caller(app, id.to_owned(), false).await?;
    for item in app
        .executions
        .pending(&caller, 50)
        .await
        .map_err(|_| fail(Code::CONFLICT))?
    {
        let _ = app
            .executions
            .cancel(&ExecutionControl {
                caller: caller.clone(),
                execution: item.execution,
            })
            .await;
    }
    Ok(())
}
async fn list(State(app): State<Shared>, Path(id): Path<String>) -> ApiResult<Json<Value>> {
    let who = caller(&app, id, false).await?;
    let pending = app
        .executions
        .pending(&who, 50)
        .await
        .map_err(|_| fail(Code::CONFLICT))?;
    Ok(Json(json!(pending)))
}
async fn cancel(
    State(app): State<Shared>,
    Path((id, exec)): Path<(String, String)>,
) -> ApiResult<Json<Value>> {
    let control = ExecutionControl {
        caller: caller(&app, id.clone(), false).await?,
        execution: ExecutionId::new(exec),
    };
    let status = app
        .executions
        .cancel(&control)
        .await
        .map_err(|_| fail(Code::CONFLICT))?;
    app.hub.invalidate("execution", &id);
    Ok(Json(json!({"status":status})))
}
async fn respond(
    State(app): State<Shared>,
    Path((id, exec)): Path<(String, String)>,
    Json(answer): Json<Value>,
) -> ApiResult<Json<Value>> {
    let control = ExecutionControl {
        caller: caller(&app, id.clone(), true).await?,
        execution: ExecutionId::new(exec),
    };
    let status = app
        .executions
        .answer_external(&control, ExternalResult::Answer(answer), |_| false)
        .await
        .map_err(|_| fail(Code::CONFLICT))?;
    app.hub.invalidate("execution", &id);
    Ok(Json(json!({"status":status})))
}
async fn children(
    State(app): State<Shared>,
    Path(id): Path<String>,
    Query(query): Query<crate::subagents::PageQuery>,
) -> ApiResult<Json<owlagent_protocol::SubagentPage>> {
    Ok(Json(
        app.db
            .read(move |db| {
                threads::find_visible(db, &id)?;
                crate::subagents::page(db, &id, query)
            })
            .await?,
    ))
}
async fn work(State(app): State<Shared>, Path(id): Path<String>) -> ApiResult<Json<Value>> {
    work_authorized(app, id, None).await
}

pub(crate) async fn work_authorized(
    app: Shared,
    id: String,
    guest: Option<crate::sharing::GuestSession>,
) -> ApiResult<Json<Value>> {
    let _blob_use = app.blob_users.read().await;
    let cas = app.db.cas.clone();
    let authority = app.clone();
    let lease = app
        .db
        .read(move |db| {
            if let Some(guest) = guest {
                guest.thread(db, &authority, &id, false, false)?;
            }
            threads::find_visible(db, &id)?;
            checkpoint::selected(db, &cas, &id)
        })
        .await?;
    let payload = if let Some(lease) = lease {
        tokio::task::spawn_blocking(move || -> Result<_> {
            let cut = checkpoint::load(lease)?;
            Ok(cut
                .state()
                .capabilities
                .namespaces()
                .find(|ns| ns.id.as_str() == "owlagent.working_state")
                .map(|ns| ns.payload.clone()))
        })
        .await
        .context("read working state")??
    } else {
        None
    };
    let bytes = match payload {
        None => return Ok(Json(json!({"tasks":{},"notes":{}}))),
        Some(BytesValue::Inline(b)) => b,
        Some(BytesValue::Ref(r)) => app
            .blobs
            .load(&r)
            .await
            .map_err(|_| fail(Code::INTERNAL_SERVER_ERROR))?,
    };
    Ok(Json(
        serde_json::from_slice(&bytes).map_err(anyhow::Error::from)?,
    ))
}
pub(crate) const USAGE_SQL: &str =
    "SELECT thread_id, run_id, started_at, usage_summary_json FROM runs
    WHERE usage_summary_json IS NOT NULL ORDER BY started_at DESC,run_id DESC LIMIT 500";

async fn usage(State(app): State<Shared>) -> ApiResult<Json<Vec<Value>>> {
    Ok(Json(
        app.db
            .read(|c| {
                let mut q = c.prepare_cached(USAGE_SQL)?;
                let mut rows = q.query([])?;
                let mut out = vec![];
                while let Some(r) = rows.next()? {
                    out.push(json!({
                        "thread_id": r.get::<_,String>(0)?, "run_id": r.get::<_,String>(1)?,
                        "started_at": r.get::<_,String>(2)?,
                        "usage": serde_json::from_str::<Value>(&r.get::<_,String>(3)?)?,
                    }));
                }
                Ok(out)
            })
            .await?,
    ))
}

// Index the public identity and operation target from the same selected cut.
// The SDK's pinned execution head owns live status, leases, results and expiry.
pub fn retain(
    tx: &Transaction<'_>,
    cut: &owlagent::harness::checkpoint::CheckpointCandidate,
) -> Result<()> {
    use owlagent::harness::tools::EffectOwner;
    let id = cut.state().history.scope.thread_id.as_str();
    for entry in &cut.state().execution.entries {
        let Some(exec) = &entry.execution else {
            continue;
        };
        let target = entry.operations.last().map(|op| &op.target);
        let kind = if matches!(entry.admission.owner, EffectOwner::External { .. }) {
            "external_question"
        } else {
            match target.map(|v| (v.provider.as_deref(), v.surface.as_str())) {
                Some((Some("mcp"), _)) => "mcp_task",
                Some((_, "shell" | "shell_exec")) => "shell",
                Some((_, "codeact")) => "codeact",
                _ => "tool",
            }
        };
        let status = json!(entry.owner);
        tx.execute("INSERT INTO retained_executions(execution_id,thread_id,origin_run_id,kind,status,target_json,updated_at)
            VALUES(?,?,?,?,?,?,?) ON CONFLICT(execution_id) DO UPDATE SET status=excluded.status,
            target_json=CASE WHEN kind='external_question' AND json_extract(target_json,'$.question') IS NOT NULL
            THEN target_json ELSE excluded.target_json END,updated_at=excluded.updated_at WHERE thread_id=excluded.thread_id
            AND json_extract(retained_executions.target_json,'$.association') IS NULL",
            params![exec.as_str(),id,entry.producing_run.as_str(),kind,status.as_str(),serde_json::to_string(&target)?,crate::now()?])?;
    }
    Ok(())
}

pub(crate) fn receipt(id: &str, tool: &str, status: &str) -> Value {
    json!({"type":"tool_execution_receipt","header":"Host tool handed off",
        "tool_name":tool,"execution_id":id,"status":status,
        "message":"The call continues in the background. Use tool_execution_result to retrieve its output."})
}

/// Queue an idle wake only while the originating lineage can still consume the result.
pub(crate) fn notification(
    db: &rusqlite::Connection,
    scope: &HistoryScope,
    run: &str,
    id: &str,
    tool: &str,
    status: &str,
) -> Result<bool> {
    let text = format!("Tool notification · {tool} · execution_id={id} · {status}");
    let meta = json!({"a13n.steering-source":"tool_execution","execution_ids":[id]}).to_string();
    Ok(db.execute("INSERT OR IGNORE INTO thread_mailbox(message_id,to_thread_id,from_run_id,kind,body,meta_json,created_at,delivery_key,recipient_lineage_id)
        SELECT ?1,t.thread_id,?2,'tool_execution',?3,?4,?5,?6,t.lineage_id FROM ordinary_visible_roots t
        WHERE t.thread_id=?7 AND t.lineage_id=?8 AND t.archived=0",
        params![new_id("message"),run,text,meta,crate::now()?,format!("tool-execution:{id}"),scope.thread_id.as_str(),scope.lineage_id.as_str()])? == 1)
}

/// Watch an already published Native handoff. The SDK retains and settles the invocation.
pub(crate) fn watch_completion(
    app: &Shared,
    caller: RunIdentity,
    receipt: owlagent::stream_protocol::HostToolReceipt,
) {
    use owlagent::harness::tools::ExecutionStatus;
    let app = app.clone();
    app.tasks.clone().spawn(async move {
        let ctrl = ExecutionControl {
            caller,
            execution: ExecutionId::new(receipt.execution_id.clone()),
        };
        let status = loop {
            let deadline = std::time::Instant::now() + std::time::Duration::from_mins(10);
            match tokio::select! {
                () = app.stop.cancelled() => return,
                status = ToolExecutionRuntime::wait(app.executions.as_ref(), &ctrl, deadline) => status,
            } {
                Ok(ExecutionStatus::Running | ExecutionStatus::Queued) => (),
                Ok(ExecutionStatus::Succeeded) => break "succeeded",
                Ok(ExecutionStatus::Failed) => break "failed",
                Ok(ExecutionStatus::Cancelled) => break "cancelled",
                Ok(ExecutionStatus::Lost) => break "lost",
                _ => return,
            }
        };
        let scope = ctrl.caller.history;
        let thread = scope.thread_id.as_str().to_owned();
        let published = app.db.write(move |db| {
            notification(db, &scope, ctrl.caller.run_id.as_str(), &receipt.execution_id, &receipt.tool_name, status)
        }).await.unwrap_or(false);
        if published {
            app.hub.invalidate("thread", &thread);
            crate::thread_bus::ThreadBus::schedule(&app, thread);
        }
    });
}
