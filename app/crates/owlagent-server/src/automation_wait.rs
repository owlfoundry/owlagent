//! Owner automation observes the exact retained Run and waits on publication.
use crate::http::{Shared, fail, require};
use anyhow::Result;
use axum::http::StatusCode as Code;
use rusqlite::OptionalExtension;
use serde::Serialize;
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
    pub failure: Option<serde_json::Value>,
}

pub(crate) async fn inspect(app: &Shared, run: &str) -> Result<Snapshot> {
    let run = run.to_owned();
    app.db.read(move|db| {
        let (thread_id,status,started_at,ended_at,failure,external)=db.query_row(
            "SELECT thread_id,status,started_at,ended_at,safe_failure_json,EXISTS(SELECT 1 FROM retained_executions e
             WHERE e.origin_run_id=runs.run_id AND e.kind='external_question' AND e.status IN ('pending','waiting','submitted','running','runtime'))
             FROM runs WHERE run_id=?1",[&run],|r|Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?,r.get(2)?,r.get(3)?,r.get::<_,Option<String>>(4)?,r.get::<_,bool>(5)?)))
            .optional()?.ok_or_else(||fail(Code::NOT_FOUND))?;
        let human_input=status=="waiting_approval" || external || crate::mcp::interactions::pending(db,&thread_id)?.iter().any(|value|value["run_id"]==run);
        Ok(Snapshot {run_id:run,thread_id,status,started_at,ended_at,human_input,failure:failure.as_deref().and_then(|v|serde_json::from_str(v).ok())})
    }).await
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
