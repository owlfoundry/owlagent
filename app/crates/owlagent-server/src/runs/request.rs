//! HTTP requests and internal input offers.
use super::LiveControl;
use super::admission::Offer;
use super::admission::spawn;
use super::control::require_prompt_owner;
use super::{Live, pending};
use crate::display::UserInput;
use crate::goal;
use crate::http::ApiResult;
use crate::http::Shared;
use crate::http::fail;
use crate::http::require;
use crate::subagents;
use crate::thread_bus;
use crate::threads;
use crate::threads::new_id;
use anyhow::Context;
use anyhow::Result;
use axum::Json;
use axum::extract::Path;
use axum::extract::Query;
use axum::extract::State;
use axum::http::HeaderMap;
use axum::http::StatusCode as Code;
use owlagent::Content;
use owlagent::RunInput;
use owlagent::core::BytesValue;
use owlagent::core::MediaSource;
use owlagent_protocol::Approval;
use owlagent_protocol::Run;
use owlagent_protocol::RunMode;
use owlagent_protocol::StartRun;
use serde_json::Value;

#[derive(serde::Deserialize)]
pub(super) struct RunFilter {
    #[serde(default)]
    active: bool,
    run_id: Option<String>,
}
pub(super) async fn list(
    State(app): State<Shared>,
    Query(filter): Query<RunFilter>,
) -> ApiResult<Json<Vec<Run>>> {
    if let Some(id) = &filter.run_id {
        let pending = app.runs.admissions.lock().unwrap().get(id).cloned();
        if let Some(pending) = pending {
            pending.cancelled().await;
        }
    }
    Ok(Json(
        app.db
            .read(move |db| {
                let filter_sql = match (filter.run_id.is_some(), filter.active) {
                    (true, true) => "AND run_id=? AND r.ended_at IS NULL",
                    (true, false) => "AND run_id=?",
                    (false, true) => "AND r.ended_at IS NULL ORDER BY r.started_at DESC, r.run_id DESC",
                    (false, false) => "ORDER BY r.started_at DESC, r.run_id DESC LIMIT 200",
                };
                let mut q = db.prepare_cached(&format!(
                    "SELECT run_id, thread_id, status, approval_revision, latest_cut_id, goal_json,
                            approval_soft_deadline, approval_hard_deadline, json_extract(safe_failure_json,'$.code')
                     FROM runs r JOIN threads t USING(thread_id) WHERE t.kind IN ('root','async_child','bot') AND t.memory_scope IS NULL AND r.purpose!='fork_projection' {filter_sql}"
                ))?;
                Ok(q.query_map(rusqlite::params_from_iter(filter.run_id), |r| {
                    Ok(Run {
                        run_id: r.get(0)?,
                        thread_id: r.get(1)?,
                        status: r.get(2)?,
                        approval_revision: r.get(3)?,
                        latest_cut_id: r.get(4)?,
                        goal: threads::json_field(r, 5, "null")?,
                        approval_soft_deadline: r.get(6)?,
                        approval_hard_deadline: r.get(7)?,
                        error_code: r.get(8)?,
                    })
                })?
                .collect::<rusqlite::Result<_>>()?)
            })
            .await?,
    ))
}
pub(crate) async fn input(
    app: &Shared,
    id: String,
    input_id: String,
    parts: Vec<Value>,
) -> Result<(RunInput, UserInput, Option<String>)> {
    require(
        !parts.is_empty() && parts.len() <= 64 && !input_id.is_empty(),
        Code::BAD_REQUEST,
    )?;
    let thread = id.clone();
    let prepared = app
        .db
        .read(move |db| {
            parts
                .into_iter()
                .map(|part| {
                    if let Some(text) = part.as_str().or_else(|| part["text"].as_str()) {
                        require(!text.is_empty(), Code::BAD_REQUEST)?;
                        Ok(InputPart::Text(text.into()))
                    } else if let Some(att) = part["attachment_id"].as_str() {
                        attachment_input(db, &thread, att, &part).map(InputPart::Attachment)
                    } else {
                        Err(fail(Code::BAD_REQUEST))
                    }
                })
                .collect::<Result<Vec<_>>>()
        })
        .await?;
    let dir = app.root.join("threads").join(id).join("attachments");
    let cancel = app.stop.child_token();
    let _cancel_on_drop = cancel.clone().drop_guard();
    tokio::task::spawn_blocking(move || {
        let mut content = Vec::new();
        let mut attachments = Vec::new();
        let mut display = UserInput::default();
        let mut size = 0;
        let mut extracted_left = 16 * 1024 * 1024;
        for part in prepared {
            match part {
                InputPart::Text(text) => {
                    if !display.text.is_empty() {
                        display.text.push('\n');
                    }
                    display.text.push_str(&text);
                    content.push(Content::Text(text));
                }
                InputPart::Attachment(meta) => {
                    let bytes = std::fs::read(dir.join(&meta.attachment_id))?;
                    let media_type = meta
                        .media_type
                        .clone()
                        .unwrap_or_else(|| "application/octet-stream".into());
                    let filename = meta.filename.clone();
                    display.attachments.push((display.text.len(), meta));
                    size += bytes.len();
                    require(size <= 20 * 1024 * 1024, Code::PAYLOAD_TOO_LARGE)?;
                    attachments.push(filename.clone().unwrap_or_else(|| media_type.clone()));
                    if media_type.eq_ignore_ascii_case(crate::native_documents::XLSX_MEDIA_TYPE)
                        || filename.as_deref().is_some_and(|name| {
                            name.rsplit_once('.')
                                .is_some_and(|(_, ext)| ext.eq_ignore_ascii_case("xlsx"))
                        })
                    {
                        let text =
                            crate::native_documents::xlsx_text(&bytes, extracted_left, &cancel)
                                .map_err(|code| {
                                    fail(match code {
                                        "document_limit_exceeded" => Code::PAYLOAD_TOO_LARGE,
                                        "document_cancelled" => Code::SERVICE_UNAVAILABLE,
                                        _ => Code::UNPROCESSABLE_ENTITY,
                                    })
                                })?;
                        extracted_left -= text.len();
                        content.push(Content::Text(text));
                        continue;
                    }
                    let source = MediaSource::Bytes(BytesValue::Inline(bytes.into()));
                    content.push(if media_type.starts_with("image/") {
                        Content::Image {
                            media_type,
                            source,
                            detail: None,
                        }
                    } else {
                        Content::Document {
                            media_type,
                            source,
                            display_name: filename,
                        }
                    });
                }
            }
        }
        let excerpt = (!attachments.is_empty()).then(|| attachments.join(", "));
        Ok((
            RunInput::keyed("owner", input_id, content),
            display,
            excerpt,
        ))
    })
    .await?
}

fn attachment_input(
    db: &rusqlite::Connection,
    thread: &str,
    id: &str,
    part: &Value,
) -> Result<owlagent_protocol::Attachment> {
    let mut meta = threads::attachment(db, thread, id)?;
    // Raw uploads (including inbound ACP) may supply metadata when the
    // attachment is sent. Staged metadata remains authoritative.
    if let (None, Some(name)) = (&meta.filename, part["name"].as_str()) {
        require(threads::valid_attachment_filename(name), Code::BAD_REQUEST)?;
        meta.filename = Some(name.to_owned());
    }
    if let (None, Some(mime)) = (&meta.media_type, part["media_type"].as_str()) {
        require(
            threads::valid_attachment_media_type(mime),
            Code::BAD_REQUEST,
        )?;
        meta.media_type = Some(mime.to_owned());
    }
    Ok(meta)
}

enum InputPart {
    Text(String),
    Attachment(owlagent_protocol::Attachment),
}

pub(crate) fn reserved_run(headers: &HeaderMap) -> Result<Option<String>> {
    let Some(header) = headers.get(owlagent_protocol::RUN_RESERVATION_HEADER) else {
        return Ok(None);
    };
    let value = header.to_str().map_err(|_| fail(Code::BAD_REQUEST))?;
    let suffix = value
        .strip_prefix("run_")
        .ok_or_else(|| fail(Code::BAD_REQUEST))?;
    require(
        suffix.len() == 32
            && suffix
                .bytes()
                .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase()),
        Code::BAD_REQUEST,
    )?;
    Ok(Some(value.to_owned()))
}

pub(super) async fn start(
    State(app): State<Shared>,
    Path(id): Path<String>,
    headers: HeaderMap,
    Json(start): Json<StartRun>,
) -> ApiResult<(Code, Json<Run>)> {
    start_authorized(app, id, headers, start, None).await
}

pub(crate) async fn start_authorized(
    app: Shared,
    id: String,
    headers: HeaderMap,
    start: StartRun,
    guest: Option<crate::sharing::GuestSession>,
) -> ApiResult<(Code, Json<Run>)> {
    start_with_rewind(app, id, headers, start, guest, None).await
}

pub(super) async fn edit_message(
    State(app): State<Shared>,
    Path(id): Path<String>,
    headers: HeaderMap,
    Json(edit): Json<owlagent_protocol::EditMessage>,
) -> ApiResult<(Code, Json<Run>)> {
    require(
        edit.start.goal_predecessor.is_none()
            && edit.start.workspace_roots_override.is_none()
            && edit.start.system_prompt_append.is_none()
            && edit.start.acp_ancestry.is_none(),
        Code::UNPROCESSABLE_ENTITY,
    )?;
    let rewind = super::history::Rewind {
        head: edit.head,
        turn_key: edit.turn_key,
        expected_active_run_id: edit.expected_active_run_id,
    };
    start_with_rewind(app, id, headers, edit.start, None, Some(rewind)).await
}

#[expect(
    clippy::too_many_lines,
    reason = "one authored admission path fences rewind, upload and draft capture"
)]
async fn start_with_rewind(
    app: Shared,
    id: String,
    headers: HeaderMap,
    start: StartRun,
    guest: Option<crate::sharing::GuestSession>,
    rewind: Option<super::history::Rewind>,
) -> ApiResult<(Code, Json<Run>)> {
    let _gate = app.thread_bus.lock(&id).await;
    let reserved = reserved_run(&headers)?;
    let key = id.clone();
    let offered_edit = rewind.clone();
    app.db
        .read(move |db| {
            threads::require_root(db, &key)?;
            if let Some(edit) = &offered_edit {
                super::history::edit_target(db, &threads::find(db, &key)?, edit)?;
            }
            Ok(())
        })
        .await?;
    if let Some(predecessor) = start.goal_predecessor {
        require(
            start.parts.is_empty()
                && start.draft.is_none()
                && start.mode.is_none()
                && start.app_context.is_none()
                && reserved.is_some(),
            Code::BAD_REQUEST,
        )?;
        return Ok((
            Code::ACCEPTED,
            Json(advance_goal(app.clone(), id, predecessor, reserved).await?),
        ));
    }
    require(
        start.max_iterations.is_none() || start.mode == Some(RunMode::Goal),
        Code::BAD_REQUEST,
    )?;
    require(
        start
            .app_context
            .as_ref()
            .is_none_or(|value| value.len() <= 64 * 1024),
        Code::PAYLOAD_TOO_LARGE,
    )?;
    let workspace_roots = start
        .workspace_roots_override
        .map(crate::acp_scope::workspace)
        .transpose()?;
    require(
        start
            .system_prompt_append
            .as_ref()
            .is_none_or(|s| !s.trim().is_empty() && s.len() <= 64 * 1024),
        Code::UNPROCESSABLE_ENTITY,
    )?;
    let draft = if let Some(capture) = start.draft {
        let parts = start.parts.clone();
        let mode = start.mode;
        let allow_options = guest.is_none();
        Some(
            tokio::task::spawn_blocking(move || {
                crate::drafts::capture(capture, &parts, mode, allow_options)
            })
            .await
            .map_err(anyhow::Error::from)??,
        )
    } else {
        None
    };
    let organize = guest.is_none()
        && app.auth.owner_webui(&headers)
        && (!start.parts.is_empty() || draft.is_some());
    let source_id = new_id("input");
    let (prompt, mut display, excerpt) =
        input(&app, id.clone(), source_id.clone(), start.parts.clone()).await?;
    let goal = if start.mode == Some(RunMode::Goal) {
        let mut goal = goal::start(
            (!display.text.is_empty()).then(|| display.text.clone()),
            start.max_iterations,
        )?;
        if start.acp_ancestry.is_some()
            && workspace_roots.is_some()
            && let Some(root) = &reserved
        {
            require(app.hub.owns_goal(&id, root), Code::CONFLICT)?;
            goal.prompt_run_id = Some(root.clone());
        }
        Some(goal)
    } else {
        None
    };
    let key = id.clone();
    let editing = rewind.is_some();
    let mailbox = if editing {
        Vec::new()
    } else {
        app.db.read(move |db| thread_bus::pending(db, &key)).await?
    };
    let connection_bound = workspace_roots.is_some()
        || start.system_prompt_append.is_some()
        || start.acp_ancestry.is_some()
        || goal
            .as_ref()
            .is_some_and(|goal| goal.prompt_run_id.is_some());
    let interactive_schedule = guest.is_none();
    let authored = AuthoredInput {
        parts: start.parts,
        app_context: start.app_context,
        skills: start.skill_mentions,
        model_controls: start.model_controls.clone(),
        model: start.run_model_id.clone(),
        mode: start.mode,
        max_iterations: start.max_iterations,
        excerpt,
        connection_bound,
    };
    let pending = if draft.is_some() || guest.is_some() || app.auth.owner_webui(&headers) {
        display.source = Some((source_id.clone(), authored.parts.len()));
        Some(pending::Payload::capture(
            &authored,
            source_id,
            guest.is_some(),
        )?)
    } else {
        None
    };
    let plan = Offer {
        interactive_schedule,
        run_id: reserved,
        prompt: Some(prompt),
        display: Some(display),
        rewind,
        patch: start.config_patch,
        workspace_roots,
        system_prompt_append: start.system_prompt_append,
        acp_ancestry: start.acp_ancestry,
        model: start.run_model_id,
        model_controls: start.model_controls,
        draft,
        guest,
        authored: Some(authored),
        pending,
        mailbox,
        goal,
        ..Offer::default()
    };
    let run = spawn(app.clone(), id.clone(), plan).await?;
    if organize {
        crate::memory_organizer::try_offer(&app, id.clone(), run.run_id.clone());
    }
    if editing {
        app.side.cleanup(&app, &id).await;
    }
    Ok((Code::ACCEPTED, Json(run)))
}

pub(super) async fn retry_prompt(
    State(app): State<Shared>,
    Path(id): Path<String>,
    Json(input_request): Json<owlagent_protocol::RetryPromptRequest>,
) -> ApiResult<(Code, Json<Run>)> {
    let _gate = app
        .thread_bus
        .try_lock(&id)
        .ok_or_else(|| fail(Code::CONFLICT))?;
    let key = id.clone();
    let previous = input_request.retry_of;
    let instance = app.status.instance_id.clone();
    let (saved, source) = app
        .db
        .read(move |db| {
            threads::require_root(db, &key)?;
            let saved = pending::retry(db, &key, &previous, &instance)?;
            let source = pending::source(db, &key, input_request.source_id)?;
            Ok((saved, source))
        })
        .await?;
    let parts = pending::authored(&saved.parts)?;
    let (prompt, mut display, excerpt) =
        input(&app, id.clone(), source.clone(), parts.clone()).await?;
    display.source = Some((source.clone(), parts.len()));
    let goal = if saved.mode == RunMode::Goal {
        let mut goal = goal::start(
            (!display.text.is_empty()).then(|| display.text.clone()),
            saved.max_iterations,
        )?;
        // A failed initial Goal may still be waiting. Its own retry may replace it.
        goal.prompt_run_id = None;
        Some(goal)
    } else {
        None
    };
    let authored = AuthoredInput {
        skills: Some(saved.skill_mentions),
        model_controls: None,
        parts,
        app_context: None,
        model: None,
        mode: Some(saved.mode),
        max_iterations: saved.max_iterations,
        excerpt,
        connection_bound: false,
    };
    let payload = pending::Payload::capture(&authored, source, false)?;
    let plan = Offer {
        authored: Some(authored),
        pending: Some(payload),
        pending_retry: Some(saved.execution_id),
        goal,
        prompt: Some(prompt),
        display: Some(display),
        interactive_schedule: true,
        ..Offer::default()
    };
    Ok((Code::ACCEPTED, Json(spawn(app, id, plan).await?)))
}

pub(super) async fn retry(
    State(app): State<Shared>,
    Path((id, run)): Path<(String, String)>,
) -> ApiResult<(Code, Json<Run>)> {
    let _gate = app.thread_bus.lock(&id).await;
    let key = id.clone();
    let old = run.clone();
    let raw = app
        .db
        .read(move |db| {
            threads::require_root(db, &key)?;
            let thread = threads::find(db, &key)?;
            require(!db.query_row("SELECT EXISTS(SELECT 1 FROM thread_pending_prompt WHERE thread_id=?1 AND execution_id=?2)", rusqlite::params![key, old], |r| r.get::<_, bool>(0))?, Code::CONFLICT)?;
            require(
                thread.retryable_run_id.as_deref() == Some(&old),
                Code::CONFLICT,
            )?;
            let raw: String =
                db.query_row("SELECT input_json FROM runs WHERE run_id=?", [old], |r| {
                    r.get(0)
                })?;
            Ok(raw)
        })
        .await?;
    let mut authored =
        tokio::task::spawn_blocking(move || serde_json::from_str::<AuthoredInput>(&raw))
            .await
            .context("read input")?
            .context("decode saved input")?;
    let (prompt, display, excerpt) =
        input(&app, id.clone(), new_id("input"), authored.parts.clone()).await?;
    authored.excerpt = excerpt;
    let goal = if authored.mode == Some(RunMode::Goal) {
        Some(goal::start(
            (!display.text.is_empty()).then(|| display.text.clone()),
            authored.max_iterations,
        )?)
    } else {
        None
    };
    let key = id.clone();
    let mailbox = app.db.read(move |db| thread_bus::pending(db, &key)).await?;
    let plan = Offer {
        model: authored.model.clone(),
        model_controls: authored.model_controls.clone(),
        authored: Some(authored),
        retry: Some(run),
        goal,
        mailbox,
        prompt: Some(prompt),
        display: Some(display),
        ..Offer::default()
    };
    Ok((Code::ACCEPTED, Json(spawn(app, id, plan).await?)))
}

pub(crate) async fn start_automation(
    app: &Shared,
    id: String,
    parts: Vec<Value>,
    schedule: Option<crate::schedules::Origin>,
    bot_input: Option<String>,
) -> Result<Run> {
    let _gate = app
        .thread_bus
        .try_lock(&id)
        .ok_or_else(|| fail(Code::CONFLICT))?;
    let key = id.clone();
    app.db
        .read(move |db| {
            threads::idle(db, &key)?;
            require(!threads::find(db, &key)?.archived, Code::CONFLICT)
        })
        .await?;
    let (prompt, display, _) = input(
        app,
        id.clone(),
        bot_input.clone().unwrap_or_else(|| new_id("input")),
        parts,
    )
    .await?;
    spawn(
        app.clone(),
        id,
        Offer {
            prompt: Some(prompt),
            display: bot_input.is_none().then_some(display),
            schedule,
            interactive_schedule: bot_input.is_some(),
            automatic: true,
            bot_input,
            ..Default::default()
        },
    )
    .await
}

pub fn start_mailbox(
    app: Shared,
    id: String,
    mailbox: Vec<thread_bus::Pending>,
    goal: Option<owlagent_protocol::GoalView>,
    carry_goal: bool,
) -> owlagent::BoxFuture<'static, Result<Run>> {
    Box::pin(spawn(app, id, mailbox_offer(mailbox, goal, carry_goal)))
}

fn mailbox_offer(
    mailbox: Vec<thread_bus::Pending>,
    goal: Option<owlagent_protocol::GoalView>,
    carry_goal: bool,
) -> Offer {
    let prompt = if mailbox.is_empty() {
        "Verify progress toward the active goal.".to_owned()
    } else {
        thread_bus::message_block(&mailbox)
    };
    let source = if mailbox.iter().any(|item| item.tool_activity().is_some()) {
        "tool_execution"
    } else {
        "thread_bus"
    };
    Offer {
        prompt: Some(RunInput::keyed_text(source, new_id("input"), prompt)),
        mailbox,
        automatic: true,
        carry_goal,
        goal,
        ..Offer::default()
    }
}

async fn advance_goal(
    app: Shared,
    id: String,
    predecessor: String,
    reserved: Option<String>,
) -> Result<Run> {
    let key = id.clone();
    let prior = predecessor.clone();
    let (goal, mailbox) = app
        .db
        .read(move |db| {
            let thread = threads::find(db, &key)?;
            require(
                !thread.archived && goal::prompt_head(db, &thread, &prior)?,
                Code::CONFLICT,
            )?;
            let next = goal::next(db, &thread)?.ok_or_else(|| fail(Code::CONFLICT))?;
            Ok((next, thread_bus::pending(db, &key)?))
        })
        .await?;
    require(
        goal.prompt_run_id
            .as_ref()
            .is_some_and(|root| app.hub.owns_goal(&id, root)),
        Code::CONFLICT,
    )?;
    let mut offer = mailbox_offer(mailbox, Some(goal), false);
    offer.run_id = reserved;
    offer.goal_predecessor = Some(predecessor);
    spawn(app, id, offer).await
}

#[derive(serde::Serialize, serde::Deserialize)]
pub(super) struct AuthoredInput {
    #[serde(default)]
    pub(super) skills: Option<Vec<owlagent_protocol::SkillMention>>,
    #[serde(default)]
    pub(super) model_controls: Option<owlagent_protocol::ModelControls>,
    pub(super) parts: Vec<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) app_context: Option<String>,
    pub(super) model: Option<String>,
    pub(super) mode: Option<RunMode>,
    pub(super) max_iterations: Option<u32>,
    pub(super) excerpt: Option<String>,
    #[serde(default)]
    pub(super) connection_bound: bool,
}

pub(super) async fn approve(
    State(app): State<Shared>,
    Path((id, run)): Path<(String, String)>,
    headers: HeaderMap,
    Json(a): Json<Approval>,
) -> ApiResult<Json<Run>> {
    let _gate = app.thread_bus.lock(&id).await;
    let reserved = reserved_run(&headers)?;
    require(
        usize::from(a.decision.is_some())
            + usize::from(a.entries.is_some())
            + usize::from(a.extend_seconds.is_some())
            == 1,
        Code::UNPROCESSABLE_ENTITY,
    )?;
    require_prompt_owner(&app, &id, &run, reserved.is_some()).await?;
    if let Some(Live {
        control: LiveControl::Acp { approval, .. },
        ..
    }) = app.runs.active(&id, &run)
    {
        return Ok(Json(
            app.tasks
                .spawn(async move { approval.respond(a).await })
                .await
                .context("ACP approval")??,
        ));
    }
    if let Some(seconds) = a.extend_seconds {
        require(reserved.is_none(), Code::UNPROCESSABLE_ENTITY)?;
        return Ok(Json(extend_native(&app, id, run, a, seconds).await?));
    }
    if !matches!(a.decision, Some(owlagent_protocol::Decision::Cancel)) {
        let key = run.clone();
        app.db.read(move |db| {
            let allowed = db.query_row(
                "SELECT coalesce(approval_soft_deadline>unixepoch('now'),1) FROM runs WHERE run_id=?",
                [key], |row| row.get::<_, bool>(0),
            )?;
            require(allowed, Code::CONFLICT)
        }).await?;
    }
    let approval_snapshot = if a.entries.as_ref().is_some_and(|choices| {
        choices
            .iter()
            .any(|choice| choice.edited_arguments.is_some())
    }) {
        let key = id.clone();
        let prior = run.clone();
        let revision = a.expected_approval_revision;
        let cut = a.expected_cut_id.clone();
        app.db.read(move |db| {
            let raw: String = db.query_row(
                "SELECT pending_approvals_json FROM runs WHERE thread_id=? AND run_id=? AND latest_cut_id IS ?
                 AND approval_revision=? AND ended_at IS NULL AND status='waiting_approval'",
                rusqlite::params![key, prior, cut, revision], |row| row.get(0),
            ).map_err(|_| fail(Code::CONFLICT))?;
            let snapshots: Vec<serde_json::Value> = serde_json::from_str(&raw)?;
            // Restart recovery publishes identifiers only. Treat both current
            // and legacy recovery snapshots as unavailable for argument edits.
            if snapshots.iter().any(|item| item["override_allowed"] == false || item.get("kind").is_none()) {
                return Err(fail(Code::UNPROCESSABLE_ENTITY));
            }
            Ok(serde_json::from_str(&raw)?)
        }).await?
    } else {
        Vec::new()
    };
    let plan = Offer {
        run_id: reserved,
        recovery: None,
        prompt: None,
        patch: None,
        approval: Some((run, a)),
        approval_snapshot,
        model: None,
        draft: None,
        ..Offer::default()
    };
    Ok(Json(spawn(app, id, plan).await?))
}

async fn extend_native(
    app: &Shared,
    id: String,
    run: String,
    input: Approval,
    seconds: u32,
) -> Result<Run> {
    use rusqlite::{OptionalExtension, params};
    require((1..=900).contains(&seconds), Code::CONFLICT)?;
    let latest = input.expected_cut_id.ok_or_else(|| fail(Code::CONFLICT))?;
    let hub = app.hub.clone();
    let (run, _, _) = app.db.publish(move |db| {
        let (revision, soft, hard, public, goal) = db.query_row(
            "UPDATE runs SET approval_soft_deadline=approval_soft_deadline+?1,approval_revision=approval_revision+1
             WHERE thread_id=?2 AND run_id=?3 AND latest_cut_id=?4 AND status='waiting_approval' AND ended_at IS NULL AND approval_revision=?5
             AND approval_soft_deadline>unixepoch('now') AND approval_soft_deadline+?1<=approval_hard_deadline
             AND EXISTS(SELECT 1 FROM threads WHERE thread_id=?2 AND selected_cut_id=?4)
             RETURNING approval_revision,approval_soft_deadline,approval_hard_deadline,pending_approvals_json,goal_json",
            params![seconds,id,run,latest,input.expected_approval_revision], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?,threads::json_field::<Value>(r,3,"[]")?, threads::json_field(r,4,"null")?)),
        ).optional()?.ok_or_else(|| fail(Code::CONFLICT))?;
        let interactions = crate::mcp::interactions::pending(db, &id)?;
        Ok((Run { run_id:run,thread_id:id,status:"waiting_approval".to_owned(),latest_cut_id:Some(latest),approval_revision:revision,goal,
            approval_soft_deadline:soft, approval_hard_deadline:hard, error_code:None }, public, interactions))
    }, move |(run, public, interactions)| {
        hub.invalidate("run", &run.thread_id);
        hub.focus(&run.thread_id, serde_json::json!({"op":"focus.approval_state","run_id":run.run_id,"status":run.status,
            "latest_cut_id":run.latest_cut_id,"approval_revision":run.approval_revision,"pending_approvals":public,"pending_interactions":interactions,"approval_soft_deadline":run.approval_soft_deadline,
            "approval_hard_deadline":run.approval_hard_deadline,"error_code":null}));
    }).await?;
    Ok(run)
}

pub fn start_child(
    app: Shared,
    child: subagents::Admission,
    snapshot: crate::config::Config,
    prompt: RunInput,
    acp_ancestry: Option<Vec<String>>,
) -> owlagent::BoxFuture<'static, Result<Run>> {
    Box::pin(spawn(
        app,
        child.thread.thread_id.clone(),
        Offer {
            acp_ancestry,
            child: Some(child),
            snapshot: Some(snapshot),
            prompt: Some(prompt),
            ..Offer::default()
        },
    ))
}
