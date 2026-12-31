//! Owner automation observes the exact retained Run and waits on publication.
use crate::http::{Shared, fail, require};
use anyhow::Result;
use axum::http::StatusCode as Code;
use owlagent::{
    ExecutionId, HistoryScope, LineageId, RunId, RunIdentity, ThreadId, ToolExecutionRuntime,
    harness::tools::{ExecutionControl, ExecutionStatus},
};
use rusqlite::OptionalExtension;
use serde::Serialize;
use serde_json::{Value, json};
use std::time::Duration;
use tokio::{sync::broadcast::error::RecvError, time::Instant};

#[derive(Serialize)]
pub(crate) struct Snapshot {
    pub run_id: String,
    pub thread_id: String,
    pub status: String,
    pub started_at: String,
    pub ended_at: Option<String>,
    pub human_input: bool,
    pub failure: Option<Value>,
    pub latest_cut_id: Option<String>,
    pub approval_revision: u64,
    pub pending_approvals: Vec<Value>,
    pub pending_interactions: Vec<Value>,
    pub pending_questions: Vec<Value>,
}

pub(crate) async fn inspect(app: &Shared, run: &str) -> Result<Snapshot> {
    let run = run.to_owned();
    let (mut snapshot, questions) = app.db.read(move |db| {
        let (thread_id, status, started_at, ended_at, failure, latest_cut_id, approval_revision, approvals, lineage) = db.query_row(
            "SELECT r.thread_id,r.status,r.started_at,r.ended_at,r.safe_failure_json,r.latest_cut_id,r.approval_revision,r.pending_approvals_json,t.lineage_id
             FROM runs r JOIN threads t USING(thread_id) WHERE r.run_id=?1", [&run], |r| Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?,r.get(2)?,r.get::<_,Option<String>>(3)?,r.get::<_,Option<String>>(4)?,r.get(5)?,r.get(6)?,r.get::<_,Option<String>>(7)?,r.get::<_,String>(8)?)))
            .optional()?.ok_or_else(||fail(Code::NOT_FOUND))?;
        let waiting = ended_at.is_none() && status == "waiting_approval";
        let pending_approvals = if waiting {
            serde_json::from_str::<Vec<Value>>(approvals.as_deref().unwrap_or("[]"))?.iter().map(approval).collect()
        } else { Vec::new() };
        let pending_interactions = crate::mcp::interactions::pending(db, &thread_id)?.iter()
            .filter(|value| value["run_id"] == run).map(interaction).collect::<Vec<_>>();
        let questions = db.prepare_cached("SELECT execution_id,target_json FROM retained_executions WHERE origin_run_id=?1 AND thread_id=?2 AND kind='external_question' ORDER BY execution_id")?
            .query_map(rusqlite::params![run,thread_id], |r| Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?)))?.collect::<rusqlite::Result<Vec<_>>>()?;
        let snapshot = Snapshot { run_id:run, thread_id,status,started_at,ended_at,latest_cut_id,approval_revision,pending_approvals,
            human_input:waiting || !pending_interactions.is_empty(), pending_interactions, pending_questions:Vec::new(),
            failure:failure.as_deref().and_then(|v|serde_json::from_str(v).ok()) };
        Ok((snapshot,(lineage,questions)))
    }).await?;
    let (lineage, questions) = questions;
    let caller = RunIdentity {
        history: HistoryScope {
            thread_id: ThreadId::new(&snapshot.thread_id),
            lineage_id: LineageId::new(lineage),
        },
        run_id: RunId::new(&snapshot.run_id),
        principal: "owner".into(),
    };
    for (id, raw) in questions {
        let control = ExecutionControl {
            caller: caller.clone(),
            execution: ExecutionId::new(&id),
        };
        let status = app.executions.inspect(&control).await;
        if matches!(
            status,
            Ok(ExecutionStatus::Queued | ExecutionStatus::Running)
        ) {
            let value: Value = serde_json::from_str(&raw)?;
            let mut question = value["question"].clone();
            if !question.is_object() {
                // Older retained indexes did not store question presentation.
                question = json!({"descriptor_unavailable":true});
            }
            question["execution_id"] = json!(id);
            question["expires_at"] = value["expires_at"].clone();
            snapshot.pending_questions.push(question);
        }
    }
    snapshot.human_input |= !snapshot.pending_questions.is_empty();
    Ok(snapshot)
}

fn approval(value: &Value) -> Value {
    let mut out = json!({"request_id":value["request_id"],"target":value["target"],"expires_at":value["expires_at"]});
    if value["kind"] == "acp_permission" {
        out["kind"] = json!("acp_permission");
        out["options"] = value["options"].clone();
    } else if value["kind"] == "external_result" {
        out["kind"] = json!("external_result");
        out["question"] = value["question"].clone();
    } else if let Some(request) = value["kind"].get("external_result") {
        out["kind"] = json!("external_result");
        if value["target"] == crate::executions::BLOCKING_QUESTION {
            out["question"] = crate::executions::question_descriptor(&request["arguments"]);
        }
    } else {
        out["kind"] = json!("approval");
    }
    out
}

fn interaction(value: &Value) -> Value {
    let kind = &value["prompt"]["kind"];
    let mut out = json!({"interaction_id":value["interaction_id"],"server_id":value["server_id"],
        "expires_at":value["expires_at"],"message":value["message"],"prompt":{"kind":kind}});
    if kind == "form" {
        // Only the validated simple form fields required to construct an answer.
        // Do not pass along provider-supplied defaults or raw interaction metadata.
        let source = &value["prompt"]["schema"];
        let properties = source["properties"]
            .as_object()
            .into_iter()
            .flatten()
            .map(|(name, field)| {
                let mut projected = serde_json::Map::new();
                for key in [
                    "type",
                    "title",
                    "description",
                    "enum",
                    "minimum",
                    "maximum",
                    "minLength",
                    "maxLength",
                ] {
                    if let Some(value) = field.get(key) {
                        projected.insert(key.into(), value.clone());
                    }
                }
                (name.clone(), Value::Object(projected))
            })
            .collect::<serde_json::Map<_, _>>();
        out["prompt"]["schema"] = json!({"type":"object","properties":properties,
            "required":source["required"].as_array().cloned().unwrap_or_default(),"additionalProperties":false});
    } else if kind == "url" {
        out["prompt"]["host"] = value["prompt"]["host"].clone();
    }
    out
}

pub(crate) async fn human_needed(app: &Shared, run: &str) -> Result<bool> {
    Ok(inspect(app, run).await?.human_input)
}

pub(crate) async fn wait(app: &Shared, run: &str, timeout_ms: u64) -> Result<(Snapshot, bool)> {
    require(timeout_ms <= 30_000, Code::BAD_REQUEST)?;
    let mut events = app.hub.notifications();
    let deadline = Instant::now() + Duration::from_millis(timeout_ms);
    loop {
        let snapshot = inspect(app, run).await?;
        if snapshot.ended_at.is_some()
            || snapshot.human_input
            || snapshot.status == "provider_suspended"
        {
            return Ok((snapshot, false));
        }
        tokio::select! {
            ()=app.stop.cancelled()=>return Ok((snapshot,true)),
            event=tokio::time::timeout_at(deadline,events.recv())=>match event {
                Ok(Ok(_)|Err(RecvError::Lagged(_)))=>{},
                Ok(Err(RecvError::Closed))|Err(_)=>return Ok((inspect(app,run).await?,true)),
            }
        }
    }
}
