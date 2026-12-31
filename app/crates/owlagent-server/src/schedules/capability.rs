use super::{FIELDS, changed, find, put, row, timestamp};
use crate::{
    http::{Shared, require},
    threads,
};
use anyhow::Result;
use axum::http::StatusCode as Code;
use owlagent::{
    AgentBuilder, Content,
    core::{ErrorKind, SafeFailure},
    harness::tools::{Tool, ToolAdapter, ToolDeclaration, ValidatedInvocation},
};
use owlagent_protocol::{
    Thread,
    automation::{Schedule, ScheduleInput, ScheduleUpdate},
};
use rusqlite::{Connection, params};
use serde_json::{Value, json};

#[derive(Clone)]
pub(super) struct Caller {
    pub thread: String,
    run: String,
}

impl Caller {
    pub(super) fn authorize(&self, db: &Connection) -> Result<Thread> {
        let thread = threads::find(db, &self.thread)?;
        if self.thread != crate::bot::ID {
            threads::require_root(db, &self.thread)?;
        }
        require(
            !thread.archived
                && db.query_row(
                    "SELECT EXISTS(SELECT 1 FROM runs WHERE run_id=?1 AND thread_id=?2
            AND writer_epoch=?3 AND ended_at IS NULL AND schedule_authority!='none')",
                    params![self.run, self.thread, thread.writer_epoch],
                    |r| r.get(0),
                )?,
            Code::FORBIDDEN,
        )?;
        Ok(thread)
    }
}

#[derive(Clone)]
pub(crate) struct ScheduleCapability {
    app: Shared,
    caller: Caller,
}

impl ScheduleCapability {
    pub(crate) fn bind(
        mut builder: AgentBuilder,
        app: &Shared,
        thread: &str,
        run: &str,
    ) -> AgentBuilder {
        let cap = Self {
            app: app.clone(),
            caller: Caller {
                thread: thread.into(),
                run: run.into(),
            },
        };
        builder=builder.tool(Tool::adapted(ToolDeclaration::new("manage_schedules",json!({
            "type":"object","properties":{
                "action":{"enum":["list","create","update","delete"]},
                "schedule_id":{"type":"string"},"version":{"type":"integer","minimum":1},
                "schedule":{"type":"object","properties":{
                    "name":{"type":"string"},"prompt":{"type":"string"},"enabled":{"type":"boolean"},
                    "target":{"type":"object","properties":{"mode":{"enum":["thread","new_thread"]},"thread_id":{"type":"string"},"project_id":{"type":["string","null"]}},"required":["mode"],"additionalProperties":false},
                    "rule":{"type":"object","properties":{"kind":{"enum":["cron","interval","once"]},"expression":{"type":"string"},"timezone":{"type":"string"},"seconds":{"type":"integer","minimum":60},"at":{"type":"integer"}},"required":["kind"],"additionalProperties":false},
                    "expires_at":{"type":["integer","null"]},"max_runs":{"type":["integer","null"],"minimum":1},"max_lateness_seconds":{"type":"integer","minimum":0}
                },"required":["name","prompt","target","rule"],"additionalProperties":false}
            },"required":["action"],"additionalProperties":false
        })).description(format!("List or manage schedules created by this Thread. Schedule the current Thread ({thread}) or a new Thread in the same Project. Times are Unix seconds. Repeated intervals need max_runs or expires_at.")),cap));
        builder
    }

    async fn execute(self, args: Value) -> Result<Value> {
        let app = &self.app;
        let caller = self.caller;
        match args["action"].as_str() {
            Some("list") => {
                let all=app.db.read(move|db|{
                    caller.authorize(db)?;
                    Ok(db.prepare_cached(&format!("SELECT {FIELDS} FROM schedules WHERE created_by_thread_id=? AND delete_requested_at IS NULL ORDER BY updated_at DESC LIMIT 200"))?
                        .query_map([caller.thread],row)?.collect::<rusqlite::Result<Vec<Schedule>>>()?)
                }).await?;
                Ok(json!({"schedules":all}))
            }
            Some("create" | "update") => {
                let update = args["action"] == "update";
                let (id, ver, input) = if update {
                    let change: ScheduleUpdate = serde_json::from_value(
                        json!({"version":args["version"],"schedule":args["schedule"]}),
                    )?;
                    let id = args["schedule_id"]
                        .as_str()
                        .ok_or_else(|| crate::http::fail(Code::BAD_REQUEST))?
                        .to_owned();
                    (id, Some(change.version), change.schedule)
                } else {
                    let input: ScheduleInput = serde_json::from_value(args["schedule"].clone())?;
                    (threads::new_id("sch"), None, input)
                };
                Ok(serde_json::to_value(
                    put(app, id, ver, input, Some(caller)).await?,
                )?)
            }
            Some("delete") => {
                let id = args["schedule_id"]
                    .as_str()
                    .ok_or_else(|| crate::http::fail(Code::BAD_REQUEST))?
                    .to_owned();
                let version = args["version"]
                    .as_u64()
                    .ok_or_else(|| crate::http::fail(Code::BAD_REQUEST))?;
                let state = app.clone();
                let id=app.db.publish(move|db|{
                    caller.authorize(db)?;
                    let prior=find(db,&id)?;
                    require(prior.created_by_thread_id.as_ref()==Some(&caller.thread),Code::FORBIDDEN)?;
                    require(prior.version==version,Code::CONFLICT)?;
                    db.execute("UPDATE schedules SET enabled=0,delete_requested_at=?2,updated_at=?2 WHERE schedule_id=?1",params![id,timestamp()])?;
                    Ok(id)
                },move|id|changed(&state,id)).await?;
                Ok(json!({"schedule_id":id,"deleted":true}))
            }
            _ => Err(crate::http::fail(Code::BAD_REQUEST)),
        }
    }
}

impl ToolAdapter for ScheduleCapability {
    fn validate(&self, args: Value) -> Result<ValidatedInvocation, SafeFailure> {
        let cap = self.clone();
        let input = args.clone();
        Ok(ValidatedInvocation::local(args, move |call| {
            Box::pin(async move {
                if call.is_cancelled() {
                    return Err(SafeFailure::new(
                        ErrorKind::CapabilityOrLifecycle,
                        "schedule_run_inactive",
                        "The Run is no longer active.",
                    ));
                }
                let result = cap.execute(input).await.map_err(|e| {
                    let code = crate::http::ApiError::from(e).0;
                    SafeFailure::new(
                        ErrorKind::ToolOrExecution,
                        "schedule_operation_rejected",
                        code.canonical_reason()
                            .unwrap_or("Schedule operation failed"),
                    )
                })?;
                Ok(vec![Content::Text(result.to_string())])
            })
        }))
    }
}
