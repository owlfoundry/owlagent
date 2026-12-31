use super::{FIELDS, changed, find, occurrence_page, put, row, timestamp};
use crate::{
    http::{ApiError, Shared, fail, require},
    threads,
};
use anyhow::Result;
use axum::http::StatusCode as Code;
use owlagent::{
    AgentBuilder, Content,
    core::{ErrorKind, SafeFailure},
    harness::{
        subagents::acp::bridge::ToolSpec,
        tools::{Tool, ToolAdapter, ToolDeclaration, ValidatedInvocation},
    },
};
use owlagent_protocol::{
    Thread,
    automation::{Schedule, ScheduleInput, ScheduleRunQuery},
};
use rusqlite::{Connection, params};
use serde_json::{Value, json};

pub(crate) fn eligible(db: &Connection, id: &str) -> Result<bool> {
    Ok(db.query_row("SELECT EXISTS(SELECT 1 FROM threads WHERE thread_id=?1 AND NOT archived
        AND memory_scope IS NULL AND schedule_id IS NULL AND parent_thread_id IS NULL
        AND ((kind='root' AND role IN ('ordinary','coordinator')) OR (kind='bot' AND thread_id=?2)))",
        params![id,crate::bot::ID], |r| r.get(0))?)
}

#[derive(Clone)]
pub(crate) struct Caller {
    pub thread: String,
    pub run: String,
}

impl Caller {
    pub(super) fn authorize(&self, db: &Connection) -> Result<Thread> {
        require(eligible(db, &self.thread)? && db.query_row(
            "SELECT EXISTS(SELECT 1 FROM runs JOIN threads USING(thread_id) WHERE run_id=?1 AND thread_id=?2
             AND runs.writer_epoch=threads.writer_epoch AND ended_at IS NULL AND schedule_authority='interactive' AND runs.schedule_id IS NULL)",
            params![self.run, self.thread], |r| r.get(0),
        )?, Code::FORBIDDEN)?;
        threads::find(db, &self.thread)
    }
}

pub(crate) fn specs() -> [ToolSpec; 2] {
    let tool = |name: &str, description: &str, schema| ToolSpec {
        name: name.into(),
        identity: format!("acp/host/{name}"),
        description: description.into(),
        input_schema: schema,
    };
    [
        tool(
            "manage_schedules",
            "List a compact page of instance schedules; pass next_cursor as cursor to continue. Use get to read one Schedule and its prompt. If next_prompt_offset is present, call get with that prompt_offset and the returned version. Use self or an eligible root Thread ID as the target. Times are Unix seconds. Intervals need max_runs or expires_at; use enabled:false to pause with the current version.",
            json!({
                "type":"object","properties":{
                    "action":{"enum":["list","get","create","update","delete"]},
                    "schedule_id":{"type":"string"},"version":{"type":"integer","minimum":1},
                    "limit":{"type":"integer","minimum":1,"maximum":50},"cursor":{"type":"string","maxLength":80},
                    "prompt_offset":{"type":"integer","minimum":0,"description":"UTF-8 byte offset from the previous get response (requires version for a nonzero offset)."},
                    "expected_version":{"type":"integer","minimum":1},"enabled":{"type":"boolean"},
                    "schedule":{"type":"object","properties":{
                        "name":{"type":"string"},"prompt":{"type":"string"},"enabled":{"type":"boolean"},
                        "target":{"type":"object","properties":{"mode":{"enum":["thread","new_thread"]},"thread_id":{"type":"string"},"project_id":{"type":["string","null"]},"agent_id":{"type":"string"},"model_id":{"type":"string"}},"required":["mode"],"additionalProperties":false},
                        "rule":{"type":"object","properties":{"kind":{"enum":["cron","interval","once"]},"expression":{"type":"string"},"timezone":{"type":"string"},"seconds":{"type":"integer","minimum":60},"at":{"type":"integer"}},"required":["kind"],"additionalProperties":false},
                        "expires_at":{"type":["integer","null"]},"max_runs":{"type":["integer","null"],"minimum":1},"max_lateness_seconds":{"type":"integer","minimum":0}
                    },"required":["name","prompt","target","rule"],"additionalProperties":false}
                },"required":["action"],"additionalProperties":false,
                "allOf":[{"if":{"properties":{"action":{"const":"get"}}},"then":{"required":["schedule_id"]}},
                         {"if":{"properties":{"action":{"const":"delete"}}},"then":{"required":["schedule_id","expected_version"]}},
                         {"if":{"properties":{"action":{"const":"create"}}},"then":{"required":["schedule"]}},
                         {"if":{"properties":{"action":{"const":"update"}}},"then":{"required":["schedule_id","version"],"oneOf":[{"required":["schedule"]},{"required":["enabled"]}]}}]
            }),
        ),
        tool(
            "inspect_schedule_runs",
            "List this Schedule's occurrences newest first. Pass next_cursor to continue.",
            json!({
                "type":"object","properties":{"schedule_id":{"type":"string"},"limit":{"type":"integer","minimum":1,"maximum":100},"cursor":{"type":"string","maxLength":180}},"required":["schedule_id"],"additionalProperties":false
            }),
        ),
    ]
}

#[derive(Clone)]
pub(crate) struct ScheduleCapability {
    app: Shared,
    caller: Caller,
    name: String,
    schema: Value,
}

impl ScheduleCapability {
    pub(crate) fn bind(
        builder: AgentBuilder,
        app: &Shared,
        thread: &str,
        run: &str,
    ) -> AgentBuilder {
        specs().into_iter().fold(builder, |builder, spec| {
            let declaration = ToolDeclaration::new(&spec.name, spec.input_schema.clone())
                .description(&spec.description);
            builder.tool(Tool::adapted(
                declaration,
                Self {
                    app: app.clone(),
                    caller: Caller {
                        thread: thread.into(),
                        run: run.into(),
                    },
                    name: spec.name,
                    schema: spec.input_schema,
                },
            ))
        })
    }
}

pub(crate) async fn execute(
    app: &Shared,
    caller: Caller,
    name: &str,
    args: Value,
) -> Result<Value> {
    let require_id = || {
        args["schedule_id"]
            .as_str()
            .map(str::to_owned)
            .ok_or_else(|| fail(Code::BAD_REQUEST))
    };
    if name == "inspect_schedule_runs" {
        let id = require_id()?;
        let query: ScheduleRunQuery = serde_json::from_value(args)?;
        return Ok(serde_json::to_value(
            app.db
                .read(move |db| {
                    caller.authorize(db)?;
                    occurrence_page(db, &id, &query)
                })
                .await?,
        )?);
    }
    match args["action"].as_str() {
        Some("list" | "get") => {
            let id = (args["action"] == "get").then(require_id).transpose()?;
            app.db
                .read(move |db| {
                    caller.authorize(db)?;
                    match id {
                        Some(id) => schedule_detail(find(db, &id)?, &args),
                        None => schedule_page(db, &args),
                    }
                })
                .await
        }
        Some("create" | "update") => {
            let current = caller.clone();
            let project = app
                .db
                .read(move |db| Ok(current.authorize(db)?.project_id))
                .await?;
            let update = args["action"] == "update";
            let id = if update {
                require_id()?
            } else {
                threads::new_id("sch")
            };
            let version = if update {
                Some(
                    args["version"]
                        .as_u64()
                        .ok_or_else(|| fail(Code::BAD_REQUEST))?,
                )
            } else {
                None
            };
            let input = if let Some(enabled) = args["enabled"].as_bool().filter(|_| update) {
                let key = id.clone();
                let mut input = app.db.read(move |db| Ok(find(db, &key)?.schedule)).await?;
                input.enabled = enabled;
                input
            } else {
                let mut input = args["schedule"].clone();
                if input["target"]["mode"] == "new_thread"
                    && input["target"].get("project_id").is_none()
                {
                    input["target"]["project_id"] = json!(project);
                }
                if input["target"]["mode"] == "thread" && input["target"]["thread_id"] == "self" {
                    input["target"]["thread_id"] = json!(caller.thread);
                }
                serde_json::from_value::<ScheduleInput>(input)
                    .map_err(|_| fail(Code::BAD_REQUEST))?
            };
            Ok(serde_json::to_value(
                put(app, id, version, input, Some(caller)).await?,
            )?)
        }
        Some("delete") => {
            let id = require_id()?;
            let version = args["expected_version"]
                .as_u64()
                .ok_or_else(|| fail(Code::BAD_REQUEST))?;
            let state = app.clone();
            let id = app.db.publish(move |db| {
                caller.authorize(db)?;
                let prior = find(db,&id)?;
                if prior.version != version {
                    return Err(ApiError(Code::CONFLICT, Some("schedule_version_conflict")).into());
                }
                require(!db.query_row("SELECT EXISTS(SELECT 1 FROM schedule_runs WHERE schedule_id=? AND ended_at IS NULL)", [&id], |r| r.get::<_,bool>(0))?,Code::CONFLICT)?;
                db.execute("UPDATE schedules SET enabled=0,delete_requested_at=?2,updated_at=?2 WHERE schedule_id=?1",params![id,timestamp()])?;
                Ok(id)
            },move |id| changed(&state,id)).await?;
            Ok(json!({"schedule_id":id,"deleted":true}))
        }
        _ => Err(fail(Code::BAD_REQUEST)),
    }
}

// Raw JSON can nearly double when embedded as an ACP text result. Leave room
// for that projection and the response envelope under the 60 KiB bridge budget.
const PAGE_BYTES: usize = 24 * 1024;

fn number(args: &Value, key: &str) -> Result<Option<u64>> {
    args.get(key)
        .map(|value| value.as_u64().ok_or_else(|| fail(Code::BAD_REQUEST)))
        .transpose()
}

fn schedule_page(db: &Connection, args: &Value) -> Result<Value> {
    let limit = number(args, "limit")?.unwrap_or(20);
    let cursor = args.get("cursor").map_or(Ok(""), |value| {
        value.as_str().ok_or_else(|| fail(Code::BAD_REQUEST))
    })?;
    require(
        (1..=50).contains(&limit) && cursor.len() <= 80,
        Code::BAD_REQUEST,
    )?;
    let mut query = db.prepare_cached(&format!(
        "SELECT {FIELDS} FROM schedules WHERE delete_requested_at IS NULL AND schedule_id>?1
         ORDER BY schedule_id LIMIT ?2"
    ))?;
    let mut rows = query.query(params![cursor, limit + 1])?;
    let mut summaries = Vec::new();
    let mut last = None;
    let mut next = None;
    // Count brackets, separators, field names and the returned cursor as well as rows.
    let mut bytes = 128;
    while let Some(record) = rows.next()? {
        let item = row(record)?;
        let input = item.schedule;
        let preview = &input.prompt[..input.prompt.floor_char_boundary(256)];
        let summary = json!({"schedule_id":item.schedule_id,"name":input.name.trim(),"version":item.version,
            "enabled":input.enabled,"rule":input.rule,"target":input.target,"next_run_at":item.next_at,
            "prompt_preview":preview});
        bytes += serde_json::to_vec(&summary)?.len() + 1;
        if summaries.len() as u64 == limit || bytes > PAGE_BYTES {
            require(last.is_some(), Code::UNPROCESSABLE_ENTITY)?;
            next = last;
            break;
        }
        last = Some(item.schedule_id);
        summaries.push(summary);
    }
    Ok(json!({"schedules":summaries,"next_cursor":next}))
}

fn schedule_detail(mut item: Schedule, args: &Value) -> Result<Value> {
    // Even the worst escaped 8 KiB of a prompt fits within the ACP text envelope.
    const CHUNK_BYTES: usize = 8 * 1024;
    let offset = usize::try_from(number(args, "prompt_offset")?.unwrap_or(0))
        .map_err(|_| fail(Code::BAD_REQUEST))?;
    let version = number(args, "version")?;
    require(offset == 0 || version.is_some(), Code::BAD_REQUEST)?;
    if version.is_some_and(|version| version != item.version) {
        return Err(ApiError(Code::CONFLICT, Some("schedule_version_conflict")).into());
    }
    let prompt = &mut item.schedule.prompt;
    require(prompt.is_char_boundary(offset), Code::BAD_REQUEST)?;
    let end = prompt.floor_char_boundary(offset.saturating_add(CHUNK_BYTES));
    let next = (end < prompt.len()).then_some(end);
    prompt.truncate(end);
    prompt.drain(..offset);
    // The stored name may include padding outside its validated display text.
    let name = std::mem::take(&mut item.schedule.name);
    name.trim().clone_into(&mut item.schedule.name);
    let mut response = serde_json::to_value(item)?;
    response["prompt_offset"] = json!(offset);
    response["next_prompt_offset"] = json!(next);
    Ok(response)
}

impl ToolAdapter for ScheduleCapability {
    fn validate(&self, args: Value) -> Result<ValidatedInvocation, SafeFailure> {
        if !jsonschema::is_valid(&self.schema, &args) {
            return Err(SafeFailure::new(
                ErrorKind::InputOrBinding,
                "invalid_schedule_arguments",
                "Invalid Schedule tool arguments.",
            ));
        }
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
                let result = execute(&cap.app, cap.caller, &cap.name, input)
                    .await
                    .map_err(|e| {
                        let api = ApiError::from(e);
                        SafeFailure::new(
                            ErrorKind::ToolOrExecution,
                            api.1.unwrap_or("schedule_operation_rejected"),
                            api.0
                                .canonical_reason()
                                .unwrap_or("Schedule operation failed"),
                        )
                    })?;
                Ok(vec![Content::Text(result.to_string())])
            })
        }))
    }
}
