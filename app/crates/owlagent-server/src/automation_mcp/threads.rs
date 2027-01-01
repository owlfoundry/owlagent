use super::{Mcp, api_error, error, segment, success};
use crate::{
    http::{ApiError, fail, require},
    runs, thread_bus, threads,
};
use anyhow::Result;
use axum::http::{HeaderMap, Method, StatusCode as Code};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use owlagent_protocol::{
    AgentRuntime, CreateThread, PostInbox, StartRun, Steer, SteerMode, SteeringOutcome,
    SteeringReceipt, Thread,
};
use rusqlite::{OptionalExtension as _, params};
use serde_json::{Value, json};
use std::time::Duration;

pub(super) async fn call(mcp: &Mcp, name: &str, args: &Value) -> (Value, Option<String>) {
    match execute(mcp, name, args).await {
        Ok(result) => result,
        Err(cause) => {
            let ApiError(status, code) = ApiError::from(cause);
            let response = if code == Some("mailbox_full") {
                error("mailbox_full", "The recipient's pending mailbox is full.")
            } else {
                api_error(status)
            };
            (response, None)
        }
    }
}

async fn execute(mcp: &Mcp, name: &str, a: &Value) -> Result<(Value, Option<String>)> {
    match name {
        "list_threads" => Ok((list(mcp, a).await?, None)),
        "get_thread" => Ok((get(mcp, a).await?, None)),
        "create_thread" => create(mcp, a).await,
        "send_thread_message" => send(mcp, a).await,
        "manage_mailbox" => Ok((mailbox(mcp, a).await?, None)),
        "post_to_inbox" => {
            let id = segment(a, "thread_id").map_err(fail)?;
            require(
                mcp.app.config.borrow().resolved.root.capabilities.inbox,
                Code::FORBIDDEN,
            )?;
            let entry: PostInbox = serde_json::from_value(
                json!({"kind":a["kind"],"title":a["title"],"message":a["message"]}),
            )
            .map_err(|_| fail(Code::BAD_REQUEST))?;
            let item = crate::inbox::publish(&mcp.app, id, None, entry).await?;
            Ok((json!({"ok":true,"item_id":item.item_id}), None))
        }
        _ => Err(fail(Code::BAD_REQUEST)),
    }
}

pub(super) fn cursor(tag: &Value, position: &Value) -> String {
    URL_SAFE_NO_PAD.encode(json!([tag, position]).to_string())
}

pub(super) fn decode_cursor(tag: &Value, token: &Value) -> Result<Option<Value>> {
    let Some(token) = token.as_str() else {
        return Ok(None);
    };
    require(token.len() <= 4096, Code::BAD_REQUEST)?;
    let data = URL_SAFE_NO_PAD
        .decode(token)
        .map_err(|_| fail(Code::BAD_REQUEST))?;
    let value: Value = serde_json::from_slice(&data).map_err(|_| fail(Code::BAD_REQUEST))?;
    require(
        value[0] == *tag && value.as_array().is_some_and(|v| v.len() == 2),
        Code::BAD_REQUEST,
    )?;
    Ok(Some(value[1].clone()))
}

async fn list(mcp: &Mcp, a: &Value) -> Result<Value> {
    let archive = a["include_archived"].as_bool().unwrap_or(false);
    let project = a["project_id"].as_str().map(str::to_owned);
    let filter = a["query"]
        .as_str()
        .map(|s| s.trim().to_lowercase())
        .filter(|s| !s.is_empty());
    let projectless = a["projectless"].as_bool().unwrap_or_default();
    let coordinator = a["coordinator_thread_id"].as_str().map(str::to_owned);
    let active = a["active_only"].as_bool();
    require(!projectless || project.is_none(), Code::BAD_REQUEST)?;
    let limit = a["limit"].as_u64().unwrap_or(20);
    let tag = json!([project, filter, archive, projectless, coordinator, active]);
    let before = decode_cursor(&tag, &a["cursor"])?
        .map(serde_json::from_value::<(String, String)>)
        .transpose()
        .map_err(|_| fail(Code::BAD_REQUEST))?;
    let (time, id) = before.unzip();
    let (rows, total, next) = mcp.app.db.read(move |db| {
        const FILTER: &str = "WHERE (?1 IS NULL OR project_id=?1) AND (NOT ?2 OR project_id IS NULL)
            AND (?3 IS NULL OR coordinator_thread_id=?3) AND (?4 OR NOT archived)
            AND (?5 IS NULL OR EXISTS(SELECT 1 FROM runs r WHERE r.thread_id=threads.thread_id AND r.ended_at IS NULL)=?5)
            AND (?6 IS NULL OR instr(lower(coalesce(title,'')||' '||coalesce(latest_input_excerpt,'')),?6)>0)";
        let total: u64 = db.query_row(&format!("SELECT count(*) FROM ordinary_visible_roots threads JOIN thread_configs c USING(thread_id) {FILTER}"),
            params![project,projectless,coordinator,archive,active,filter], |row| row.get(0))?;
        let mut statement = db.prepare_cached(&format!("{} {FILTER} AND (?7 IS NULL OR (touched_at,threads.thread_id)<(?7,?8))
            ORDER BY touched_at DESC,threads.thread_id DESC LIMIT ?9", threads::ordinary_select()))?;
        let mut rows = statement.query_map(params![project,projectless,coordinator,archive,active,filter,time,id,limit+1], threads::row)?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        let next = if rows.len() as u64 > limit {
            rows.pop();
            rows.last().map(|row| json!([row.touched_at,row.thread_id]))
        } else { None };
        let rows = rows.iter().map(|thread| summary(db, thread)).collect::<Result<Vec<_>>>()?;
        Ok((rows,total,next))
    }).await?;
    Ok(
        json!({"ok":true,"threads":rows,"total":total,"next_cursor":next.map(|position|cursor(&tag,&position))}),
    )
}

fn summary(db: &rusqlite::Connection, thread: &Thread) -> Result<Value> {
    let id = &thread.thread_id;
    let active: Option<(String,String)> = db.prepare_cached("SELECT run_id,status FROM runs WHERE thread_id=? AND ended_at IS NULL ORDER BY segment_index DESC LIMIT 1")?
        .query_row([id], |row| Ok((row.get(0)?, row.get(1)?))).optional()?;
    let metadata: Value = db.prepare_cached("SELECT json_object('updated_at',updated_at,'activity_at',activity_at,'archived_at',archived_at,
        'pinned_at',pinned_at,'first_input',coalesce(first_input_excerpt,''),'reply_kind',reply_kind) FROM threads WHERE thread_id=?")?
        .query_row([id], |row| row.get::<_,String>(0))
        .map(|value| serde_json::from_str(&value))??;
    let activity = match active {
        Some((run, status)) if status == "preparing" => {
            json!({"state":"preparing","receipt_id":run,"available_actions":["cancel","wait"]})
        }
        Some((run, status)) if status == "waiting_approval" => {
            json!({"state":"waiting_approval","run_id":run,"available_actions":["respond","cancel"]})
        }
        Some((run, _)) => {
            json!({"state":"running","receipt_id":run,"run_id":run,"available_actions":["wait","steer","cancel"]})
        }
        _ => json!({"state":"inactive"}),
    };
    let config = &thread.config;
    let source = if config.agent_runtime == AgentRuntime::Acp {
        "acp_agent"
    } else {
        "agent"
    };
    Ok(
        json!({"thread_id":id,"role":thread.role,"coordinator_thread_id":thread.coordinator_thread_id,
        "auto_followup":thread.auto_followup,"title":thread.title,"created_at":thread.created_at,
        "updated_at":metadata["updated_at"],"activity_at":metadata["activity_at"],"touched_at":thread.touched_at,
        "metadata_version":thread.metadata_version,"archived":thread.archived,"archived_at":metadata["archived_at"],
        "starred":thread.starred,"pinned":thread.pinned,"pinned_at":metadata["pinned_at"],"unread":thread.unread,"read_state_version":thread.read_state_version,
        "excerpt":{"first_input":metadata["first_input"],"latest_input":thread.latest_input_excerpt.as_deref().unwrap_or_default(),
            "latest_reply":thread.latest_reply_excerpt.as_deref().unwrap_or_default(),"reply_kind":metadata["reply_kind"]},
        "continuation_state":if thread.selected_cut_id.is_some(){"selected"}else{"initial"},"root_activity":activity,
        "configuration":{"version":thread.config_version,"project_id":thread.project_id,"agent_source":{"kind":source,"id":config.agent_id},
            "default_model_id":config.default_model_id,"environment_profile_id":config.environment_profile_id,"local_roots":config.workspace_roots,
            "browser_bindings":config.browser_bindings,"mcp_server_ids":config.mcp_servers.as_deref().unwrap_or_default()}}),
    )
}

async fn get(mcp: &Mcp, a: &Value) -> Result<Value> {
    let id = segment(a, "thread_id").map_err(fail)?;
    let (thread, summary) = mcp
        .app
        .db
        .read(move |db| {
            let thread = threads::find_visible(db, &id)?;
            let view = summary(db, &thread)?;
            Ok((thread, view))
        })
        .await?;
    let tag = json!([thread.thread_id, thread.history_revision]);
    let before = decode_cursor(&tag, &a["history_cursor"])?
        .map(|v| v.as_u64().ok_or_else(|| fail(Code::BAD_REQUEST)))
        .transpose()?;
    let limit = a["history_limit"]
        .as_u64()
        .unwrap_or(50)
        .div_ceil(2)
        .clamp(1, 50);
    let limit = usize::try_from(limit)?;
    let window = crate::display::automation_history(
        &mcp.app,
        thread.thread_id.clone(),
        thread.history_revision,
        before,
        limit,
    )
    .await?;
    let next = window.earlier.map(|v| cursor(&tag, &json!(v)));
    let accepted = mcp.app.config.borrow();
    let model = thread.config.default_model_id.as_ref().or(accepted
        .resolved
        .root
        .defaults
        .model
        .as_ref());
    let actions = if summary["root_activity"]["state"] == "inactive" && !thread.archived {
        json!(["run", "archive", "clear_context"])
    } else {
        summary["root_activity"]["available_actions"].clone()
    };
    Ok(
        json!({"ok":true,"thread":{"thread":summary,"continuation_id":thread.selected_cut_id,"history_revision":thread.history_revision,"available_actions":actions},
        "configuration":{"thread_id":thread.thread_id,"coordinator_thread_id":thread.coordinator_thread_id,
            "next_run":{"configuration":summary["configuration"],"provenance":{"project_id":"thread","agent_source":"thread","environment_profile_id":"thread","harness_plugin_ids":"builtin","environment_run_extension_ids":"builtin","mcp_server_ids":"thread"}},
            "next_generation_digest":accepted.status.generation,"next_model_id":model,
            "next_capability_ids":[],"next_tool_search":null,"captured":null,"capture_source":"none"},
        "transcript":{"entries":window.entries,"turns":window.turns,"total":window.total,"next_cursor":next,"earlier_turns_cursor":next,"continuation_id":thread.selected_cut_id,"completion_version":thread.completion_version}}),
    )
}

async fn create(mcp: &Mcp, a: &Value) -> Result<(Value, Option<String>)> {
    let opt = |key: &str| a[key].as_str().map(str::to_owned);
    require(
        opt("prompt").is_none() || opt("task").is_none(),
        Code::BAD_REQUEST,
    )?;
    let prompt = opt("prompt").or_else(|| opt("task"));
    require(
        prompt
            .as_ref()
            .is_none_or(|p| !p.trim().is_empty() && p.len() <= 1024 * 1024),
        Code::BAD_REQUEST,
    )?;
    let (thread, _) = threads::create_root_origin(
        &mcp.app,
        CreateThread {
            title: opt("title"),
            project_id: opt("project_id"),
            ..Default::default()
        },
        None,
        None,
        None,
        opt("agent_id"),
        if a["coordinator"] == true {
            threads::RootProject::Coordinator
        } else {
            threads::RootProject::Explicit
        },
    )
    .await?;
    let id = thread.thread_id;
    let mut created = json!({"ok":true,"thread_id":id,"thread_url":format!("/threads/{id}"),"admitted":false,"receipt":null});
    let Some(prompt) = prompt else {
        return Ok((created, None));
    };
    match start(mcp, &id, prompt, opt("model_id"), false).await {
        Ok((result, Some(run))) => {
            created["admitted"] = true.into();
            created["run_id"] = result["run_id"].clone();
            created["receipt"] = result["receipt"].clone();
            Ok((created, Some(run)))
        }
        Ok((result, None)) => {
            created["admission_error"] = result["error"].clone();
            Ok((created, None))
        }
        Err(error) => {
            created["admission_error"] = api_error(ApiError::from(error).0)["error"].clone();
            Ok((created, None))
        }
    }
}

async fn start(
    mcp: &Mcp,
    id: &str,
    text: String,
    model: Option<String>,
    send: bool,
) -> Result<(Value, Option<String>)> {
    let receipt_id = threads::new_id("receipt");
    let submitted_at = crate::now()?;
    match runs::start_authorized(
        mcp.app.clone(),
        id.to_owned(),
        HeaderMap::new(),
        StartRun {
            parts: vec![json!(text)],
            run_model_id: model,
            ..Default::default()
        },
        None,
    )
    .await
    {
        Ok((_, axum::Json(run))) => {
            let mut data = json!({"ok":true,"run_id":run.run_id,"receipt":{"receipt_id":receipt_id,"thread_id":id,"submitted_at":submitted_at}});
            if send {
                data["mode"] = "run".into();
            }
            Ok((data, Some(run.run_id)))
        }
        Err(error) => Ok((api_error(error.0), None)),
    }
}

async fn send(mcp: &Mcp, a: &Value) -> Result<(Value, Option<String>)> {
    let id = segment(a, "thread_id").map_err(fail)?;
    let text = a["message"]
        .as_str()
        .ok_or_else(|| fail(Code::BAD_REQUEST))?
        .to_owned();
    require(!text.trim().is_empty(), Code::BAD_REQUEST)?;
    let mode = a["delivery"].as_str().unwrap_or("auto");
    let key = id.clone();
    let (thread,run)=mcp.app.db.read(move |db| {
        threads::require_root(db,&key)?;
        let thread=threads::find(db,&key)?;
        require(!thread.archived,Code::CONFLICT)?;
        let run:Option<String>=db.query_row("SELECT run_id FROM runs WHERE thread_id=? AND ended_at IS NULL ORDER BY segment_index DESC LIMIT 1",
            [&key],|r|r.get(0)).optional()?;
        Ok((thread,run))
    }).await?;
    if mode == "mailbox"
        || (mode == "auto" && run.is_some() && thread.config.agent_runtime == AgentRuntime::Acp)
    {
        let receipt = enqueue(mcp, id, text).await?;
        return Ok((
            json!({"ok":true,"mode":"queued","receipt_id":receipt,"accepted":true,"enqueue_id":null}),
            None,
        ));
    }
    if let Some(run) = run {
        if mode == "run_only" {
            return Err(fail(Code::CONFLICT));
        }
        let receipt_id = threads::new_id("steer");
        let request = Steer {
            submission_id: receipt_id.clone(),
            input_id: threads::new_id("input"),
            parts: vec![json!(text)],
            mode: SteerMode::BestEffortPreempt,
            draft: None,
        };
        let call = runs::steer_detached(&mcp.app, id, run, request, None);
        let wait = a["wait_ms"].as_u64().unwrap_or(5000);
        // Poll once even with a zero wait: the existing service spawns the
        // retained steering submission on its first poll.
        let outcome = tokio::time::timeout(Duration::from_millis(wait), call).await;
        let mut data = json!({"ok":true,"mode":"steer","receipt_id":receipt_id,"accepted":false,"enqueue_id":null});
        match outcome {
            Ok(Ok(value)) => {
                let evidence: SteeringReceipt = serde_json::from_value(value)?;
                let outcome = evidence.outcome();
                data["accepted"] = (outcome == SteeringOutcome::Accepted).into();
                data["ok"] = (outcome != SteeringOutcome::Rejected).into();
                if outcome == SteeringOutcome::Accepted {
                    data["enqueue_id"] = data["receipt_id"].clone();
                }
                if outcome == SteeringOutcome::Uncertain {
                    data["delivery"] = "unknown".into();
                }
            }
            Ok(Err(e)) => {
                data["ok"] = false.into();
                data["error"] = api_error(ApiError::from(e).0)["error"].clone();
            }
            Err(_) => {
                data["delivery"] = "unknown".into();
            }
        }
        Ok((data, None))
    } else if mode == "steer_only" {
        Ok((error("conflict", "There is no active Run to steer."), None))
    } else {
        start(mcp, &id, text, None, true).await
    }
}

async fn enqueue(mcp: &Mcp, id: String, text: String) -> Result<String> {
    let app = &mcp.app;
    let _gate = app.thread_bus.lock(&id).await;
    let key = id.clone();
    let receipt = app
        .db
        .write(move |db| {
            threads::require_root(db, &key)?;
            require(!threads::find(db, &key)?.archived, Code::CONFLICT)?;
            thread_bus::insert(db, &key, None, "task", &text)
        })
        .await?;
    app.hub.invalidate("thread", &id);
    thread_bus::ThreadBus::schedule(app, id);
    Ok(receipt)
}

async fn mailbox(mcp: &Mcp, a: &Value) -> Result<Value> {
    let id = segment(a, "thread_id").map_err(fail)?;
    match a["action"].as_str() {
        Some("send") => {
            let text = a["message"]
                .as_str()
                .ok_or_else(|| fail(Code::BAD_REQUEST))?;
            Ok(json!({"ok":true,"message_id":enqueue(mcp,id,text.into()).await?}))
        }
        Some("list_pending") => {
            let argument = |name| a.get(name).or_else(|| a["input"].get(name));
            let limit = argument("limit").map_or(Ok(20), |value| {
                value
                    .as_u64()
                    .and_then(|n| usize::try_from(n).ok())
                    .ok_or_else(|| fail(Code::BAD_REQUEST))
            })?;
            let cursor = argument("cursor")
                .map(|value| {
                    value
                        .as_str()
                        .map(str::to_owned)
                        .ok_or_else(|| fail(Code::BAD_REQUEST))
                })
                .transpose()?;
            mcp.app
                .db
                .read(move |db| {
                    threads::require_root(db, &id)?;
                    thread_bus::inspect_pending(db, &id, limit, cursor.as_deref())
                })
                .await
        }
        Some("drain") => Ok(success(
            mcp.rest(
                Method::POST,
                &format!("/threads/{id}/mailbox/drain"),
                &[],
                None,
            )
            .await
            .map_err(fail)?,
        )),
        _ => Err(fail(Code::BAD_REQUEST)),
    }
}

pub(super) async fn require_response_target(
    mcp: &Mcp,
    run: &str,
    kind: &str,
    args: &Value,
) -> Result<(), Code> {
    let (id, sql) = match kind {
        "question" => (
            segment(args, "execution_id")?,
            "SELECT EXISTS(SELECT 1 FROM retained_executions WHERE execution_id=?1 AND origin_run_id=?2 AND kind='external_question')",
        ),
        "mcp_interaction" => (
            segment(args, "interaction_id")?,
            "SELECT EXISTS(SELECT 1 FROM pending_interactions WHERE interaction_id=?1 AND run_id=?2)",
        ),
        _ => return Ok(()),
    };
    let run = run.to_owned();
    let matched = mcp
        .app
        .db
        .read(move |db| Ok(db.query_row(sql, params![id, run], |r| r.get::<_, bool>(0))?))
        .await
        .map_err(|e| ApiError::from(e).0)?;
    if matched {
        Ok(())
    } else {
        Err(Code::NOT_FOUND)
    }
}
