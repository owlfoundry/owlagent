//! Instance-local personal assistant and its durable inbox.
use crate::{
    http::{ApiResult, Shared, fail, require},
    schedules::timestamp,
    threads::new_id,
};
use anyhow::Result;
use axum::{
    Json, Router,
    extract::{Path, Query, State},
    http::StatusCode as Code,
    routing::{get, post},
};
use owlagent_protocol::MessageAttachment;
use owlagent_protocol::automation::{
    BotInputReceipt, BotMessage, BotMessagePage, BotMessageRole, BotSend, BotStatus, BotText,
};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};
use std::{io::Read, path::PathBuf, time::Duration};

pub(crate) const ID: &str = "thread_bot";
const INTRO: &str = "input-workspace-introduction";
const MAX_ENVELOPE: usize = 60 * 1024;
const MAX_PAYLOAD: usize = 16 * 1024;

pub(crate) fn workspace(app: &Shared) -> PathBuf {
    app.sources
        .lock()
        .unwrap()
        .parent()
        .unwrap_or(std::path::Path::new("."))
        .join("bot")
}

async fn configure(app: &Shared) -> Result<()> {
    let workspace = workspace(app);
    let roots = tokio::task::spawn_blocking(move || {
        crate::files::private_dir(&workspace)?;
        require(
            !std::fs::symlink_metadata(&workspace)?
                .file_type()
                .is_symlink(),
            Code::FORBIDDEN,
        )?;
        Ok::<_, anyhow::Error>(serde_json::to_string(&[workspace.canonicalize()?])?)
    })
    .await??;
    let snapshot = app.config.borrow().clone();
    let root = &snapshot.resolved.root;
    let bot = &root.webui.bot;
    let agent = bot
        .agent
        .clone()
        .unwrap_or_else(|| root.defaults.agent.clone());
    let model = bot.model.clone();
    let ready = app.credentials.fixture_model_id().is_some()
        || model
            .as_deref()
            .or_else(|| snapshot.default_model(&agent, None))
            .is_some_and(|spec| {
                root.route(spec).is_ok_and(|(provider, name, preset)| {
                    app.credentials.model_ready(root, provider, name, preset)
                })
            });
    app.db.write(move|db| {
        let now=crate::now()?;
        db.execute("INSERT OR IGNORE INTO threads(thread_id,lineage_id,kind,title,title_source,auto_followup,created_at,updated_at,activity_at,touched_at)
            VALUES(?1,?2,'bot','Assistant','manual',0,?3,?3,?3,?3)",params![ID,new_id("lineage"),now])?;
        db.execute("INSERT INTO thread_configs(thread_id,agent_runtime,agent_id,environment_profile_id,default_model_id,mounts_json)
            VALUES(?1,'native',?2,'default',?3,?4) ON CONFLICT(thread_id) DO UPDATE SET agent_id=excluded.agent_id,
            default_model_id=excluded.default_model_id,mounts_json=excluded.mounts_json,config_version=thread_configs.config_version+1
            WHERE (agent_id IS NOT excluded.agent_id OR default_model_id IS NOT excluded.default_model_id OR mounts_json IS NOT excluded.mounts_json)
            AND NOT EXISTS(SELECT 1 FROM runs WHERE thread_id=?1 AND ended_at IS NULL)",params![ID,agent,model,roots])?;
        if ready && db.query_row("SELECT NOT introduced AND NOT paused FROM bot_state WHERE singleton=1",[],|row|row.get::<_,bool>(0))? {
            enqueue(db,INTRO,"intro",&json!({"text":"Discover configured Projects and relevant memories, introduce yourself, explain the workspace and heartbeat, and ask how you can help. This is orientation, not authorization to make changes."}))?;
        }
        Ok(())
    }).await
}

pub(crate) fn enqueue(db: &Connection, id: &str, kind: &str, payload: &Value) -> Result<()> {
    let payload = serde_json::to_string(payload)?;
    require(payload.len() <= MAX_PAYLOAD, Code::PAYLOAD_TOO_LARGE)?;
    if db.query_row("SELECT EXISTS(SELECT 1 FROM bot_inbox WHERE envelope_id=?1 OR (kind='heartbeat' AND ?2='heartbeat'))",params![id,kind],|row|row.get::<_,bool>(0))? {
        return Ok(());
    }
    // Intro and heartbeat are singletons. They must still fit when upgrading a
    // database already at the previous limit for ordinary envelopes.
    if !matches!(kind, "intro" | "heartbeat") {
        let size: u32 = db.query_row(
            "SELECT count(*) FROM bot_inbox WHERE kind NOT IN ('intro','heartbeat')",
            [],
            |r| r.get(0),
        )?;
        require(size < 1022, Code::TOO_MANY_REQUESTS)?;
    }
    db.execute("INSERT OR IGNORE INTO bot_inbox(envelope_id,kind,payload_json,created_at) VALUES(?1,?2,?3,?4)",params![id,kind,payload,timestamp()])?;
    Ok(())
}

pub(crate) const NOT_DISPATCHABLE: &str = "bot_disabled_or_paused";

pub(crate) fn require_dispatchable(app: &Shared, db: &Connection) -> Result<()> {
    if !app.config.borrow().resolved.root.webui.bot.enabled
        || db.query_row("SELECT paused FROM bot_state WHERE singleton=1", [], |r| {
            r.get::<_, bool>(0)
        })?
    {
        return Err(crate::http::ApiError(Code::CONFLICT, Some(NOT_DISPATCHABLE)).into());
    }
    Ok(())
}

fn status(db: &Connection, enabled: bool) -> Result<BotStatus> {
    Ok(db.query_row("SELECT introduced,paused,unread,last_heartbeat_at,(SELECT count(*) FROM bot_inbox) FROM bot_state WHERE singleton=1",[],|r|Ok(BotStatus {enabled,introduced:r.get(0)?,paused:r.get(1)?,unread:r.get(2)?,last_heartbeat_at:r.get(3)?,queued:r.get(4)?}))?)
}

fn message(tx: &Connection, run: &str, text: &str, id: &str) -> Result<bool> {
    let written = tx.execute(
        "INSERT OR IGNORE INTO bot_messages(message_id,run_id,text,created_at,role) VALUES(?1,?2,?3,?4,'assistant')",
        params![id, run, text, timestamp()],
    )?;
    if written > 0 {
        tx.execute("UPDATE bot_state SET unread=unread+1 WHERE singleton=1", [])?;
    }
    Ok(written > 0)
}

pub(crate) fn record(tx: &Connection, run: &str, reply: Option<&str>) -> Result<bool> {
    let Some(text) = reply
        .map(str::trim)
        .filter(|t| !t.is_empty() && *t != "[FINISH_SILENTLY]")
    else {
        return Ok(false);
    };
    let duplicate = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM bot_messages WHERE run_id=?1 AND text=?2 AND role='assistant')",
        params![run, text],
        |r| r.get::<_, bool>(0),
    )?;
    Ok(!duplicate && message(tx, run, text, &format!("{run}:reply"))?)
}

fn heartbeat_file(app: &Shared) -> PathBuf {
    workspace(app).join("HEARTBEAT.md")
}

fn read_heartbeat(path: PathBuf) -> Result<String> {
    let md = match std::fs::symlink_metadata(&path) {
        Ok(md) => md,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(String::new()),
        Err(e) => return Err(e.into()),
    };
    if !md.is_file() || md.file_type().is_symlink() {
        return Ok(String::new());
    }
    let mut bytes = Vec::new();
    std::fs::File::open(path)?
        .take(MAX_PAYLOAD as u64)
        .read_to_end(&mut bytes)?;
    let mut text = String::from_utf8_lossy(&bytes).into_owned();
    while serde_json::to_vec(&json!({"text":text}))?.len() > MAX_PAYLOAD {
        text.truncate(text.floor_char_boundary(text.len() / 2));
    }
    Ok(text)
}

/// Consume the exact batch only when its Run is admitted. Unadmitted batches remain replayable.
pub(crate) fn admit(db: &Connection, input: &str, run: &str) -> Result<()> {
    let ids:String=db.query_row("UPDATE bot_inputs SET run_id=?2 WHERE input_id=?1 AND run_id IS NULL RETURNING envelope_json",params![input,run],|r|r.get(0))?;
    if input == INTRO {
        db.execute("UPDATE bot_state SET introduced=1 WHERE singleton=1", [])?;
    }
    db.execute("UPDATE bot_messages SET run_id=?2 WHERE role='user' AND message_id IN (SELECT value FROM json_each(?1))", params![ids, run])?;
    db.execute(
        "DELETE FROM bot_inbox WHERE envelope_id IN (SELECT value FROM json_each(?1))",
        [ids],
    )?;
    Ok(())
}

async fn tick(app: &Shared) -> Result<Option<i64>> {
    let config = app.config.borrow().resolved.root.webui.bot.clone();
    if !config.enabled {
        return Ok(None);
    }
    configure(app).await?;
    let now = timestamp();
    let state = app.db.read(|db| status(db, true)).await?;
    if state.paused {
        return Ok(None);
    }
    let due = state
        .last_heartbeat_at
        .map_or(now + i64::from(config.interval_seconds), |last| {
            last + i64::from(config.interval_seconds)
        });
    let deadline = if config.heartbeat_enabled && due <= now {
        let path = heartbeat_file(app);
        let text = tokio::task::spawn_blocking(move || read_heartbeat(path)).await??;
        queue_heartbeat(app, text).await?;
        Some(now + i64::from(config.interval_seconds))
    } else {
        config.heartbeat_enabled.then_some(due)
    };
    let batch = app.db.write(move |db| {
        if state.last_heartbeat_at.is_none() {
            db.execute("UPDATE bot_state SET last_heartbeat_at=?1 WHERE singleton=1 AND last_heartbeat_at IS NULL",[now])?;
        }
        reserve_batch(db, now)
    }).await?;
    if let Some(batch) = batch {
        match crate::runs::start_automation(
            app,
            ID.to_owned(),
            batch.parts,
            None,
            Some(batch.input),
        )
        .await
        {
            Ok(_) => {}
            Err(e) if e.downcast_ref::<Code>() == Some(&Code::CONFLICT) => {}
            Err(e) => return Err(e),
        }
    }
    // Normal delivery is notified; the interval is a fallback only while a
    // retained batch is waiting for an admission opportunity.
    if state.queued > 0 {
        let retry = now + i64::from(config.inbox_interval_seconds);
        return Ok(Some(deadline.map_or(retry, |at| at.min(retry))));
    }
    Ok(deadline)
}

struct Batch {
    input: String,
    parts: Vec<Value>,
}

fn reserve_batch(db: &Connection, now: i64) -> Result<Option<Batch>> {
    if db.query_row(
        "SELECT EXISTS(SELECT 1 FROM runs WHERE thread_id=? AND ended_at IS NULL)",
        [ID],
        |r| r.get::<_, bool>(0),
    )? {
        return Ok(None);
    }
    let mut query = db.prepare_cached(
        "SELECT envelope_id,kind,payload_json FROM bot_inbox
        ORDER BY kind='intro' DESC,kind='heartbeat' DESC,seq LIMIT 32",
    )?;
    let items = query.query_map([], |r| {
        Ok((
            r.get::<_, String>(0)?,
            r.get::<_, String>(1)?,
            r.get::<_, String>(2)?,
        ))
    })?;
    let mut ids = Vec::new();
    let mut output = String::from("[");
    let mut parts = Vec::new();
    for row in items {
        let (id, kind, payload) = row?;
        let payload: Value = serde_json::from_str(&payload)?;
        let attachments = if kind == "message" {
            payload
                .get("attachments")
                .and_then(Value::as_array)
                .filter(|items| !items.is_empty())
        } else {
            None
        };
        let item = serde_json::to_string(&json!({"kind":kind,"payload":payload}))?;
        if output.len() + item.len() + 2 > MAX_ENVELOPE {
            break;
        }
        if !ids.is_empty() {
            output.push(',');
        }
        ids.push(id);
        output.push_str(&item);
        if let Some(attachments) = attachments {
            // Each batch carries attachments from at most one Send, so it stays
            // within that Send's media and extraction budgets.
            parts.extend(
                attachments
                    .iter()
                    .map(|attachment| json!({"attachment_id":attachment["attachment_id"]})),
            );
            break;
        }
        if kind == "intro" {
            break;
        }
    }
    if ids.is_empty() {
        return Ok(None);
    }
    output.push(']');
    parts.insert(0, Value::String(output));
    let input = if ids.len() == 1 && ids[0] == INTRO {
        INTRO.to_owned()
    } else {
        new_id("input")
    };
    db.execute("DELETE FROM bot_inputs WHERE run_id IS NULL", [])?;
    db.execute(
        "INSERT INTO bot_inputs(input_id,envelope_json,created_at) VALUES(?1,?2,?3)",
        params![input, serde_json::to_string(&ids)?, now],
    )?;
    Ok(Some(Batch { input, parts }))
}

pub(crate) async fn drive(app: Shared) {
    let mut config = app.config.clone();
    let mut credentials = app.credentials.accounts_changed.subscribe();
    while !app.stop.is_cancelled() {
        let at = match tick(&app).await {
            Ok(at) => at,
            Err(e) => {
                eprintln!("owlagent: bot dispatch: {e}");
                Some(
                    timestamp()
                        + i64::from(
                            config
                                .borrow()
                                .resolved
                                .root
                                .webui
                                .bot
                                .inbox_interval_seconds,
                        ),
                )
            }
        };
        let wait = async {
            if let Some(at) = at {
                tokio::time::sleep(Duration::from_secs(
                    u64::try_from(at.saturating_sub(timestamp())).unwrap_or(0),
                ))
                .await;
            } else {
                std::future::pending::<()>().await;
            }
        };
        tokio::select! {
            ()=app.stop.cancelled()=>break,
            ()=app.bot.notified()=>{},
            ()=wait=>{},
            result=config.changed()=>if result.is_err(){break;},
            result=credentials.changed()=>if result.is_err(){break;}
        }
    }
}

pub(crate) async fn report(
    app: &Shared,
    source: crate::thread_bus::Source,
    call: String,
    kind: String,
    text: String,
) -> Result<Value> {
    require(!text.trim().is_empty(), Code::BAD_REQUEST)?;
    let state = app.clone();
    let notify = app.clone();
    let id=app.db.publish(move |db| {
        let thread=source.authorize(db)?;
        require(thread.role != owlagent_protocol::ThreadRole::Worker && !thread.archived,Code::FORBIDDEN)?;
        require(state.config.borrow().resolved.root.webui.bot.enabled,Code::CONFLICT)?;
        // A Prompt Guest can steer an unprivileged automatic Run; such Runs
        // never get to deliver input to the owner's personal assistant.
        require(db.query_row("SELECT schedule_authority!='none' FROM runs WHERE run_id=?",[&source.run],|row|row.get::<_,bool>(0))?,Code::FORBIDDEN)?;
        let id=crate::checkpoint::hash(format!("bot-report:{}:{call}",source.run).as_bytes());
        enqueue(db,&id,"inbox",&json!({"thread_id":source.thread,"title":thread.title,"event_type":kind,"text":text}))?;
        Ok(id)
    },move |_| changed(&notify)).await?;
    Ok(json!({"mode":"queued","run_id":null,"input_id":id}))
}

fn changed(app: &Shared) {
    app.hub.invalidate("bot", ID);
    app.bot.notify_one();
}

async fn queue_heartbeat(app: &Shared, text: String) -> Result<()> {
    let state = app.clone();
    app.db
        .publish(
            move |db| {
                enqueue(db, &new_id("input"), "heartbeat", &json!({"text":text}))?;
                db.execute(
                    "UPDATE bot_state SET last_heartbeat_at=?1 WHERE singleton=1",
                    [timestamp()],
                )?;
                Ok(())
            },
            move |()| changed(&state),
        )
        .await
}

pub(crate) fn routes() -> Router<Shared> {
    Router::new()
        .route("/bot", get(get_status))
        .route("/bot/messages", get(messages).post(send))
        .route("/bot/pause", post(pause))
        .route("/bot/resume", post(resume))
        .route("/bot/heartbeat", post(heartbeat))
        .route("/bot/read", post(mark_read))
        .route("/bot/notes", get(notes))
        .route(
            "/bot/notes/{id}",
            get(note).put(write_note).delete(clear_note),
        )
}

async fn get_status(State(app): State<Shared>) -> ApiResult<Json<BotStatus>> {
    let enabled = app.config.borrow().resolved.root.webui.bot.enabled;
    Ok(Json(app.db.read(move |db| status(db, enabled)).await?))
}
#[derive(serde::Deserialize)]
struct MessageQuery {
    before: Option<String>,
    limit: Option<usize>,
}

async fn messages(
    State(app): State<Shared>,
    Query(query): Query<MessageQuery>,
) -> ApiResult<Json<BotMessagePage>> {
    let limit = query.limit.unwrap_or(50).clamp(1, 200);
    Ok(Json(
        app.db
            .read(move |db| {
                let fields = "SELECT message_id,run_id,text,created_at,role,attachments_json FROM bot_messages";
                let mut args = vec![i64::try_from(limit + 1)?];
                let seek = if let Some(id) = query.before {
                    let seq: i64 = db
                        .query_row(
                            "SELECT seq FROM bot_messages WHERE message_id=?",
                            [&id],
                            |row| row.get(0),
                        )
                        .optional()?
                        .ok_or_else(|| fail(Code::BAD_REQUEST))?;
                    args.push(seq);
                    " WHERE seq<?2"
                } else {
                    ""
                };
                let mut messages = db
                    .prepare_cached(&format!("{fields}{seek} ORDER BY seq DESC LIMIT ?1"))?
                    .query_map(rusqlite::params_from_iter(args), |r| {
                        Ok(BotMessage {
                            message_id: r.get(0)?,
                            run_id: r.get(1)?,
                            text: r.get(2)?,
                            created_at: r.get(3)?,
                            attachments: crate::threads::json_field(r, 5, "[]")?,
                            role: if r.get_ref(4)?.as_str()? == "user" {
                                BotMessageRole::User
                            } else {
                                BotMessageRole::Assistant
                            },
                        })
                    })?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                let next_cursor = if messages.len() > limit {
                    messages.pop();
                    messages.last().map(|m| m.message_id.clone())
                } else {
                    None
                };
                Ok(BotMessagePage {
                    messages,
                    next_cursor,
                })
            })
            .await?,
    ))
}
async fn send(
    State(app): State<Shared>,
    Json(input): Json<BotSend>,
) -> ApiResult<(Code, Json<BotInputReceipt>)> {
    require(
        app.config.borrow().resolved.root.webui.bot.enabled,
        Code::CONFLICT,
    )?;
    let mut parts = Vec::with_capacity(input.parts.len() + 1);
    if let Some(text) = input.text.filter(|text| !text.is_empty()) {
        parts.push(Value::String(text));
    }
    for part in input.parts {
        parts.push(serde_json::to_value(part).map_err(anyhow::Error::from)?);
    }
    let id = new_id("input");
    let (_, authored, _) =
        crate::runs::prepare_input(&app, ID.into(), id.clone(), parts.clone()).await?;
    let text = authored.text;
    let attachments = authored
        .attachments
        .into_iter()
        .map(|(offset, attachment)| MessageAttachment {
            text_offset: text[..offset].chars().count(),
            attachment,
        })
        .collect::<Vec<_>>();
    require(
        (!text.trim().is_empty() || !attachments.is_empty())
            && text.len() <= 12 * 1024
            && attachments.len() <= 8,
        Code::UNPROCESSABLE_ENTITY,
    )?;
    let capture = if let Some(value) = input.draft {
        Some(
            tokio::task::spawn_blocking(move || crate::drafts::capture(value, &parts, None, true))
                .await
                .map_err(anyhow::Error::from)??,
        )
    } else {
        None
    };
    let scope = format!("thread:{ID}");
    let guard = if capture.is_some() {
        Some(app.runs.lock_draft(&scope).await)
    } else {
        None
    };
    let state = app.clone();
    let settings = app.config.clone();
    let (id, _) = app.db.publish(move |db| {
        require(settings.borrow().resolved.root.webui.bot.enabled, Code::CONFLICT)?;
        for item in &attachments {
            crate::threads::attachment(db, ID, &item.attachment.attachment_id)?;
        }
        let mut payload = json!({"text":text});
        if !attachments.is_empty() { payload["attachments"] = json!(attachments); }
        enqueue(db, &id, "message", &payload)?;
        db.execute("INSERT INTO bot_messages(message_id,role,text,created_at,attachments_json) VALUES(?1,'user',?2,?3,?4)",
            params![id,text,timestamp(),serde_json::to_string(&attachments)?])?;
        let effect = crate::drafts::consume_send(db, ID, capture.as_ref(), false)?;
        Ok((id, effect))
    }, move |(_, effect)| {
        effect.publish(&state.hub);
        drop(guard);
        changed(&state);
    }).await?;
    Ok((Code::ACCEPTED, Json(BotInputReceipt { input_id: id })))
}
async fn paused(app: &Shared, pause: bool) -> ApiResult<Code> {
    let state = app.clone();
    app.db
        .publish(
            move |db| {
                db.execute("UPDATE bot_state SET paused=?1 WHERE singleton=1", [pause])?;
                Ok(())
            },
            move |()| changed(&state),
        )
        .await?;
    Ok(Code::NO_CONTENT)
}
async fn pause(State(app): State<Shared>) -> ApiResult<Code> {
    paused(&app, true).await
}
async fn resume(State(app): State<Shared>) -> ApiResult<Code> {
    paused(&app, false).await
}
async fn heartbeat(State(app): State<Shared>) -> ApiResult<Code> {
    require(
        app.config.borrow().resolved.root.webui.bot.enabled,
        Code::CONFLICT,
    )?;
    let path = heartbeat_file(&app);
    let text = tokio::task::spawn_blocking(move || read_heartbeat(path))
        .await
        .map_err(anyhow::Error::from)?
        .map_err(crate::http::ApiError::from)?;
    queue_heartbeat(&app, text).await?;
    Ok(Code::ACCEPTED)
}
async fn mark_read(State(app): State<Shared>) -> ApiResult<Code> {
    let state = app.clone();
    app.db
        .publish(
            |db| {
                db.execute("UPDATE bot_state SET unread=0 WHERE singleton=1", [])?;
                Ok(())
            },
            move |()| changed(&state),
        )
        .await?;
    Ok(Code::NO_CONTENT)
}
async fn notes(State(app): State<Shared>) -> ApiResult<Json<Vec<Value>>> {
    Ok(Json(app.db.read(|db|Ok(db.prepare("SELECT n.thread_id,n.note,n.updated_at FROM bot_notes n JOIN ordinary_visible_roots USING(thread_id) ORDER BY n.updated_at DESC LIMIT 200")?
        .query_map([],|r|Ok(json!({"thread_id":r.get::<_,String>(0)?,"text":r.get::<_,String>(1)?,"updated_at":r.get::<_,i64>(2)?})))?.collect::<rusqlite::Result<_>>()?)).await?))
}
async fn note(State(app): State<Shared>, Path(id): Path<String>) -> ApiResult<Json<BotText>> {
    Ok(Json(
        app.db
            .read(move |db| {
                crate::threads::require_root(db, &id)?;
                Ok(BotText {
                    text: db
                        .query_row("SELECT note FROM bot_notes WHERE thread_id=?1", [id], |r| {
                            r.get(0)
                        })
                        .optional()?
                        .ok_or_else(|| fail(Code::NOT_FOUND))?,
                })
            })
            .await?,
    ))
}
async fn write_note(
    State(app): State<Shared>,
    Path(id): Path<String>,
    Json(input): Json<BotText>,
) -> ApiResult<Code> {
    require(input.text.len() <= 16 * 1024, Code::UNPROCESSABLE_ENTITY)?;
    let state = app.clone();
    app.db.publish(move|db|{
        crate::threads::require_root(db,&id)?;
        db.execute("INSERT INTO bot_notes(thread_id,note,updated_at) VALUES(?1,?2,?3) ON CONFLICT(thread_id) DO UPDATE SET note=excluded.note,updated_at=excluded.updated_at",params![id,input.text,timestamp()])?;
        Ok(())
    },move|()|changed(&state)).await?;
    Ok(Code::NO_CONTENT)
}
async fn clear_note(State(app): State<Shared>, Path(id): Path<String>) -> ApiResult<Code> {
    let state = app.clone();
    app.db
        .publish(
            move |db| {
                crate::threads::require_root(db, &id)?;
                db.execute("DELETE FROM bot_notes WHERE thread_id=?1", [id])?;
                Ok(())
            },
            move |()| changed(&state),
        )
        .await?;
    Ok(Code::NO_CONTENT)
}

mod tools;
pub(crate) use tools::bind;
