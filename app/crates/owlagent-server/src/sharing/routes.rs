use super::{GuestSession, available, in_scope, project};
use crate::{
    display,
    http::{self, ApiResult, Shared, fail, require},
    runs, threads,
};
use anyhow::Result;
use axum::{
    Extension, Json, Router,
    body::Bytes,
    extract::{
        DefaultBodyLimit, OriginalUri, Path, Query, Request, State,
        ws::{Message, WebSocket, WebSocketUpgrade},
    },
    http::{HeaderMap, StatusCode as Code, header},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use owlagent_protocol::{
    CreateThread, StartRun, SteeringOutcome, SteeringReceipt, ThreadRole,
    sharing::{
        GuestAccess, GuestCreateThread, GuestDisplay, GuestRun, GuestStartRun, GuestSteer,
        GuestThread, ShareExchange, ShareScope,
    },
};
use rusqlite::{OptionalExtension, params};
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::time::Duration;
use subtle::ConstantTimeEq;
use tokio::time::{Instant, timeout_at};

pub(crate) const LEASE: Duration = Duration::from_secs(5);
const COOKIE: &str = "owlagent_guest";

pub(crate) fn guest_routes(state: Shared) -> Router<Shared> {
    Router::new()
        .route("/logout", post(logout))
        .route("/access", get(access))
        .route(
            "/memory/{*rest}",
            axum::routing::any(|| async { Code::FORBIDDEN }),
        )
        .route("/usage", axum::routing::any(forbid_owner_resource))
        .route("/usage/{*rest}", axum::routing::any(forbid_owner_resource))
        .route("/auth/quotas", axum::routing::any(forbid_owner_resource))
        .route(
            "/auth/quotas/{*rest}",
            axum::routing::any(forbid_owner_resource),
        )
        .route(
            "/auth/accounts/copilot/{*rest}",
            axum::routing::any(forbid_owner_resource),
        )
        .route(
            "/subagents/import/{*rest}",
            axum::routing::any(forbid_owner_resource),
        )
        .route(
            "/content-plugins",
            axum::routing::any(forbid_owner_resource),
        )
        .route(
            "/content-plugins/{*rest}",
            axum::routing::any(forbid_owner_resource),
        )
        .merge(crate::dictation::guest_routes())
        .merge(forbidden_host_routes())
        .route("/threads", get(list_threads).post(create_thread))
        .route("/threads/{id}", get(thread))
        .route("/threads/{id}/subagents", get(children))
        .route("/threads/{id}/display", get(window))
        .route("/threads/{id}/work", get(work))
        .route("/threads/{id}/attachments/{att}", get(attachment))
        .route(
            "/threads/{id}/attachments",
            post(upload).layer(DefaultBodyLimit::max(10 * 1024 * 1024)),
        )
        .route("/threads/{id}/runs", post(start))
        .route("/threads/{id}/runs/{run}", get(run))
        .route("/threads/{id}/runs/{run}/steer", post(steer))
        .route(
            "/threads/{id}/runs/{run}/steering/{submission}",
            get(receipt),
        )
        .route("/ws/drafts/{id}", get(draft))
        .route("/ws/threads/{id}", get(subscribe))
        .route("/ws/presence/{id}", get(presence))
        .route_layer(middleware::from_fn_with_state(state.clone(), cookie_auth))
        .route(
            "/session",
            post(exchange).layer(DefaultBodyLimit::max(4096)),
        )
        .route_layer(middleware::from_fn_with_state(state, browser_auth))
}

fn forbidden_host_routes() -> Router<Shared> {
    [
        "host",
        "transfer",
        "envd",
        "devices",
        "browsers",
        "computer",
        "monitoring/environments",
        "themes",
        "plugins",
    ]
    .into_iter()
    .fold(Router::new(), |router, base| {
        router
            .route(
                &format!("/{base}"),
                axum::routing::any(forbid_owner_resource),
            )
            .route(
                &format!("/{base}/{{*rest}}"),
                axum::routing::any(forbid_owner_resource),
            )
    })
    .route(
        "/threads/{id}/apps",
        axum::routing::any(forbid_owner_resource),
    )
    .route(
        "/threads/{id}/apps/{*rest}",
        axum::routing::any(forbid_owner_resource),
    )
    .route(
        "/threads/thread_computer/checkpoints",
        axum::routing::any(forbid_owner_resource),
    )
}

async fn forbid_owner_resource() -> Code {
    Code::FORBIDDEN
}

pub(crate) fn guest_cookie(headers: &HeaderMap) -> Option<&str> {
    headers
        .get(header::COOKIE)?
        .to_str()
        .ok()?
        .split(';')
        .filter_map(|s| s.trim().split_once('='))
        .find_map(|(key, val)| (key == COOKIE).then_some(val))
}

async fn browser_auth(State(app): State<Shared>, req: Request, next: Next) -> Response {
    if !app.auth.sharing_enabled() {
        return Code::NOT_FOUND.into_response();
    }
    if req.headers().contains_key(header::AUTHORIZATION) {
        return Code::UNAUTHORIZED.into_response();
    }
    if let Err(code) = http::browser_origin(&app, &req) {
        return code.into_response();
    }
    next.run(req).await
}

async fn cookie_auth(State(app): State<Shared>, mut req: Request, next: Next) -> Response {
    let path = req
        .extensions()
        .get::<OriginalUri>()
        .map_or_else(|| req.uri().path(), |uri| uri.0.path());
    let share = path
        .strip_prefix("/api/v1/guest/")
        .and_then(|p| p.split('/').next())
        .filter(|id| threads::valid_id("share", id));
    let cookie = guest_cookie(req.headers());
    let Some((share, cookie)) = share.zip(cookie) else {
        return Code::UNAUTHORIZED.into_response();
    };
    let session = GuestSession::from_cookie(share.to_owned(), cookie);
    if session.require_session(&app).is_err() {
        return Code::UNAUTHORIZED.into_response();
    }
    req.extensions_mut().insert(session);
    next.run(req).await
}

fn cookie(header: &HeaderMap, id: &str, value: &str, clear: bool) -> String {
    let secure = header
        .get(header::ORIGIN)
        .and_then(|s| s.to_str().ok())
        .is_some_and(|s| s.starts_with("https://"));
    format!(
        "{COOKIE}={value}; HttpOnly; SameSite=Strict; Path=/api/v1/guest/{id}{}{}",
        if secure { "; Secure" } else { "" },
        if clear { "; Max-Age=0" } else { "" }
    )
}

async fn exchange(
    State(app): State<Shared>,
    Path(share): Path<String>,
    headers: HeaderMap,
    Json(input): Json<ShareExchange>,
) -> ApiResult<Response> {
    require(
        threads::valid_id("share", &share) && input.key.len() == 43,
        Code::UNAUTHORIZED,
    )?;
    let value = crate::secret()?;
    let session = GuestSession::from_cookie(share.clone(), &value);
    let provided: [u8; 32] = Sha256::digest(input.key).into();
    let auth = app.clone();
    app.db
        .barrier(move |db| {
            let digest: Option<[u8; 32]> = db
                .query_row(
                    "SELECT key_digest FROM share_grants WHERE share_id=?",
                    [&session.share_id],
                    |r| r.get(0),
                )
                .optional()?;
            let matches = bool::from(digest.unwrap_or_default().ct_eq(&provided));
            require(digest.is_some() && matches, Code::UNAUTHORIZED)?;
            let grant = available(db, &session.share_id)?;
            super::ensure_target(db, &auth, grant.scope, &grant.target_id)?;
            auth.auth.guests.insert(session);
            Ok(())
        })
        .await?;
    Ok((
        Code::NO_CONTENT,
        [(header::SET_COOKIE, cookie(&headers, &share, &value, false))],
    )
        .into_response())
}

async fn logout(
    State(app): State<Shared>,
    Extension(guest): Extension<GuestSession>,
    headers: HeaderMap,
) -> ApiResult<Response> {
    let clear = cookie(&headers, &guest.share_id, "", true);
    let authority = app.clone();
    app.db
        .barrier(move |_| {
            authority.auth.guests.remove(&guest);
            authority.hub.guest_authority_changed();
            Ok(())
        })
        .await?;
    Ok((Code::NO_CONTENT, [(header::SET_COOKIE, clear)]).into_response())
}

async fn access(
    State(app): State<Shared>,
    Extension(guest): Extension<GuestSession>,
) -> ApiResult<Json<GuestAccess>> {
    let auth = app.clone();
    Ok(Json(
        app.db
            .read(move |db| {
                let grant = guest.grant(db, &auth, false)?;
                let (title, target_role) = match grant.scope {
                    ShareScope::Thread => {
                        let thread = threads::find(db, &grant.target_id)?;
                        let excerpt = db.query_row(
                            "SELECT first_input_excerpt FROM threads WHERE thread_id=?",
                            [&grant.target_id],
                            |r| r.get(0),
                        )?;
                        (thread.title.or(excerpt), Some(thread.role))
                    }
                    ShareScope::Project => {
                        let title = auth
                            .config
                            .borrow()
                            .resolved
                            .root
                            .projects
                            .get(&grant.target_id)
                            .and_then(|project| project.name.clone())
                            .unwrap_or_else(|| grant.target_id.clone());
                        (Some(title), None)
                    }
                };
                Ok(GuestAccess {
                    grant,
                    title,
                    target_role,
                })
            })
            .await?,
    ))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Listing {
    coordinator_thread_id: Option<String>,
    independent_only: Option<bool>,
    limit: Option<usize>,
}

async fn list_threads(
    State(app): State<Shared>,
    Extension(guest): Extension<GuestSession>,
    Query(q): Query<Listing>,
) -> ApiResult<Json<Vec<GuestThread>>> {
    require(
        !(q.independent_only == Some(true) && q.coordinator_thread_id.is_some()),
        Code::BAD_REQUEST,
    )?;
    let auth = app.clone();
    Ok(Json(
        app.db
            .read(move |db| {
                let grant = guest.grant(db, &auth, false)?;
                if let Some(coordinator) = &q.coordinator_thread_id {
                    require(
                        in_scope(db, &grant, coordinator, true)?
                            && threads::find(db, coordinator)?.role == ThreadRole::Coordinator
                            && (grant.scope == ShareScope::Project
                                || coordinator == &grant.target_id),
                        Code::FORBIDDEN,
                    )?;
                } else if grant.scope == ShareScope::Thread {
                    return Ok(vec![project::thread(
                        threads::find(db, &grant.target_id)?,
                        &grant,
                    )]);
                }
                let mut stmt = db.prepare(
                    "SELECT t.thread_id FROM ordinary_visible_roots t JOIN thread_configs c USING(thread_id)
            WHERE t.archived=0 AND (?1 IS NULL OR t.coordinator_thread_id=?1)
            AND (NOT ?2 OR t.coordinator_thread_id IS NULL) AND (?3 IS NULL OR c.project_id=?3)
            ORDER BY t.touched_at DESC,t.thread_id DESC LIMIT ?4",
                )?;
                let project =
                    (grant.scope == ShareScope::Project).then_some(grant.target_id.as_str());
                let ids = stmt.query_map(
                    params![
                        q.coordinator_thread_id,
                        q.independent_only.unwrap_or(false),
                        project,
                        q.limit.unwrap_or(100).clamp(1, 200)
                    ],
                    |r| r.get::<_, String>(0),
                )?;
                ids.map(|id| Ok(project::thread(threads::find(db, &id?)?, &grant)))
                    .collect()
            })
            .await?,
    ))
}

async fn get_thread(
    app: &Shared,
    guest: GuestSession,
    id: String,
    root: bool,
) -> Result<GuestThread> {
    let auth = app.clone();
    app.db
        .read(move |db| {
            let grant = guest.thread(db, &auth, &id, false, root)?;
            let mut thread = threads::find(db, &id)?;
            if grant.permission == owlagent_protocol::sharing::SharePermission::Prompt {
                thread.pending_prompt =
                    runs::pending::view(db, &id, &auth.status.instance_id, false)?;
            }
            if let Some(coordinator) = &thread.coordinator_thread_id
                && !in_scope(db, &grant, coordinator, true)?
            {
                thread.coordinator_thread_id = None;
            }
            Ok(project::thread(thread, &grant))
        })
        .await
}

async fn thread(
    State(app): State<Shared>,
    Extension(guest): Extension<GuestSession>,
    Path((_, id)): Path<(String, String)>,
) -> ApiResult<Json<GuestThread>> {
    Ok(Json(get_thread(&app, guest, id, false).await?))
}

async fn children(
    State(app): State<Shared>,
    Extension(guest): Extension<GuestSession>,
    Path((_, id)): Path<(String, String)>,
    Query(query): Query<crate::subagents::PageQuery>,
) -> ApiResult<Json<owlagent_protocol::GuestSubagentPage>> {
    let auth = app.clone();
    Ok(Json(
        app.db
            .read(move |db| {
                guest.thread(db, &auth, &id, false, false)?;
                let page = crate::subagents::page(db, &id, query)?;
                Ok(owlagent_protocol::GuestSubagentPage {
                    items: page
                        .items
                        .into_iter()
                        .map(|item| owlagent_protocol::GuestSubagentItem {
                            thread_id: item.thread_id,
                            status: item.status,
                        })
                        .collect(),
                    next_cursor: page.next_cursor,
                })
            })
            .await?,
    ))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DisplayQuery {
    before: Option<u64>,
    limit: Option<usize>,
    history_revision: Option<u64>,
}

async fn window(
    State(app): State<Shared>,
    Extension(guest): Extension<GuestSession>,
    Path((_, id)): Path<(String, String)>,
    Query(q): Query<DisplayQuery>,
) -> ApiResult<Json<GuestDisplay>> {
    let (_, window) = display::guest_window(
        &app,
        guest,
        id,
        display::GuestWindow::Page {
            before: q.before,
            limit: q.limit.unwrap_or(10),
            history_revision: q.history_revision,
        },
    )
    .await?;
    Ok(Json(window))
}

async fn work(
    State(app): State<Shared>,
    Extension(guest): Extension<GuestSession>,
    Path((_, id)): Path<(String, String)>,
) -> ApiResult<Json<Value>> {
    let Json(work) = crate::executions::work_authorized(app, id, Some(guest)).await?;
    let tasks = work["tasks"].as_object().into_iter().flatten().filter_map(|(id, task)| {
        Some((id.clone(), json!({"subject":task["subject"].as_str()?, "description":task["description"].as_str().unwrap_or_default(), "status":task["status"].as_str()?})))
    }).collect::<serde_json::Map<_, _>>();
    let notes = work["notes"]
        .as_object()
        .into_iter()
        .flatten()
        .filter(|(_, value)| value.is_string())
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect::<serde_json::Map<_, _>>();
    Ok(Json(json!({"tasks":tasks,"notes":notes})))
}

async fn attachment(
    State(app): State<Shared>,
    Extension(guest): Extension<GuestSession>,
    Path((_, id, att)): Path<(String, String, String)>,
) -> ApiResult<Response> {
    require(threads::valid_id("att", &att), Code::NOT_FOUND)?;
    let path = app
        .root
        .join("threads")
        .join(&id)
        .join("attachments")
        .join(&att);
    let auth = app.clone();
    app.db
        .read(move |db| {
            guest.thread(db, &auth, &id, false, false)?;
            threads::attachment(db, &id, &att)
        })
        .await?;
    let bytes = tokio::fs::read(path).await.map_err(anyhow::Error::from)?;
    Ok(threads::attachment_response(bytes))
}

async fn run(
    State(app): State<Shared>,
    Extension(guest): Extension<GuestSession>,
    Path((_, id, run)): Path<(String, String, String)>,
) -> ApiResult<Json<GuestRun>> {
    let auth = app.clone();
    Ok(Json(
        app.db
            .read(move |db| {
                guest.thread(db, &auth, &id, false, false)?;
                let status = db
                    .query_row(
                        "SELECT status FROM runs WHERE thread_id=? AND run_id=?",
                        params![id, run],
                        |r| r.get(0),
                    )
                    .optional()?
                    .ok_or_else(|| fail(Code::NOT_FOUND))?;
                Ok(GuestRun {
                    run_id: run,
                    thread_id: id,
                    status,
                })
            })
            .await?,
    ))
}

fn receipt_projection(raw: Value, submission: &str) -> Result<Value> {
    let receipt: SteeringReceipt = serde_json::from_value(raw)?;
    let state = match receipt.outcome() {
        SteeringOutcome::Accepted => "accepted",
        SteeringOutcome::Rejected => "rejected",
        SteeringOutcome::Uncertain => "unconfirmed",
    };
    Ok(json!({"submission_id": submission, "state": state}))
}

async fn receipt(
    State(app): State<Shared>,
    Extension(guest): Extension<GuestSession>,
    Path((_, id, run, submission)): Path<(String, String, String, String)>,
) -> ApiResult<Json<Value>> {
    let auth = app.clone();
    Ok(Json(
        app.db
            .read(move |db| {
                guest.thread(db, &auth, &id, false, false)?;
                require(!submission.starts_with("mailbox:"), Code::NOT_FOUND)?;
                receipt_projection(
                    runs::steering_receipt(db, &id, &run, &submission)?,
                    &submission,
                )
            })
            .await?,
    ))
}

async fn create_thread(
    State(app): State<Shared>,
    Extension(guest): Extension<GuestSession>,
    Json(input): Json<GuestCreateThread>,
) -> ApiResult<(Code, Json<GuestThread>)> {
    let access = guest.clone();
    let auth = app.clone();
    let grant = app.db.read(move |db| access.grant(db, &auth, true)).await?;
    require(grant.scope == ShareScope::Project, Code::FORBIDDEN)?;
    let (thread, _) = threads::create_root_authorized(
        &app,
        CreateThread {
            thread_id: input.thread_id,
            title: input.title,
            project_id: Some(grant.target_id.clone()),
            ..CreateThread::default()
        },
        None,
        Some(guest),
    )
    .await?;
    Ok((Code::CREATED, Json(project::thread(thread, &grant))))
}

async fn upload(
    State(app): State<Shared>,
    Extension(guest): Extension<GuestSession>,
    Path((_, id)): Path<(String, String)>,
    Query(meta): Query<threads::AttachmentQuery>,
    bytes: Bytes,
) -> ApiResult<impl IntoResponse> {
    authorized(&app, &guest, &id, true).await?;
    threads::upload_authorized(app, id, meta, bytes, Some(guest)).await
}

async fn start(
    State(app): State<Shared>,
    Extension(guest): Extension<GuestSession>,
    Path((_, id)): Path<(String, String)>,
    Json(input): Json<GuestStartRun>,
) -> ApiResult<(Code, Json<GuestRun>)> {
    authorized(&app, &guest, &id, true).await?;
    let (code, Json(run)) = runs::start_authorized(
        app,
        id,
        HeaderMap::new(),
        StartRun {
            parts: input.parts,
            draft: input.draft.map(Into::into),
            ..StartRun::default()
        },
        Some(guest),
    )
    .await?;
    Ok((
        code,
        Json(GuestRun {
            run_id: run.run_id,
            thread_id: run.thread_id,
            status: run.status,
        }),
    ))
}

async fn steer(
    State(app): State<Shared>,
    Extension(guest): Extension<GuestSession>,
    Path((_, id, run)): Path<(String, String, String)>,
    Json(steer): Json<GuestSteer>,
) -> ApiResult<Json<Value>> {
    require(
        !steer.submission_id.starts_with("mailbox:"),
        Code::BAD_REQUEST,
    )?;
    authorized(&app, &guest, &id, true).await?;
    let submission = steer.submission_id.clone();
    Ok(Json(receipt_projection(
        runs::steer_detached(&app, id, run, steer.into(), Some(guest)).await?,
        &submission,
    )?))
}

async fn draft(
    State(app): State<Shared>,
    Extension(guest): Extension<GuestSession>,
    Path((_, id)): Path<(String, String)>,
    ws: WebSocketUpgrade,
) -> ApiResult<Response> {
    crate::drafts::guest_socket(app, id, ws, guest).await
}

async fn presence(
    State(app): State<Shared>,
    Extension(guest): Extension<GuestSession>,
    Path((_, id)): Path<(String, String)>,
    ws: WebSocketUpgrade,
) -> ApiResult<Response> {
    crate::presence::guest_socket(app, id, ws, guest).await
}

pub(crate) async fn authorized(
    app: &Shared,
    guest: &GuestSession,
    root: &str,
    prompt: bool,
) -> Result<()> {
    let (app_handle, guest, root) = (app.clone(), guest.clone(), root.to_owned());
    app.db
        .barrier(move |db| {
            guest
                .thread(db, &app_handle, &root, prompt, true)
                .map(|_| ())
        })
        .await
}

pub(crate) async fn guest_send(
    app: &Shared,
    guest: &GuestSession,
    root: &str,
    prompt: bool,
    socket: &mut WebSocket,
    frame: Message,
) -> Result<()> {
    let deadline = Instant::now() + LEASE;
    let mut authority = app.hub.guest_authority();
    let mut config = app.config.clone();
    config.borrow_and_update();
    timeout_at(deadline, authorized(app, guest, root, prompt)).await??;
    // Keep one in-flight send: cancelling and re-sending could duplicate a frame
    // already buffered by the socket sink.
    let send = timeout_at(deadline, socket.send(frame));
    tokio::pin!(send);
    loop {
        tokio::select! {
            biased;
            change = authority.changed() => change?,
            change = config.changed() => change?,
            result = &mut send => return Ok(result??),
        }
        timeout_at(deadline, authorized(app, guest, root, prompt)).await??;
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Replay {
    after: Option<u64>,
    history_revision: Option<u64>,
}

async fn subscribe(
    State(app): State<Shared>,
    Extension(guest): Extension<GuestSession>,
    Path((_, id)): Path<(String, String)>,
    Query(replay): Query<Replay>,
    ws: WebSocketUpgrade,
) -> ApiResult<Response> {
    authorized(&app, &guest, &id, false).await?;
    Ok(ws
        .max_message_size(4096)
        .on_upgrade(move |mut ws| async move {
            let _task = app.tasks.token();
            let _ = stream(&app, &guest, &id, replay, &mut ws).await;
        }))
}

async fn stream(
    app: &Shared,
    guest: &GuestSession,
    id: &str,
    replay: Replay,
    ws: &mut WebSocket,
) -> Result<()> {
    let mut changed = app.hub.attach_guest(id);
    let mut authority = app.hub.guest_authority();
    let mut config = app.config.clone();
    let mut ticker = tokio::time::interval(LEASE);
    let mut refresh = true;
    let mut seen_history = None;
    loop {
        if refresh {
            let expires = Instant::now() + LEASE;
            let (thread, display) = timeout_at(
                expires,
                display::guest_window(
                    app,
                    guest.clone(),
                    id.to_owned(),
                    display::GuestWindow::Live { seen_history },
                ),
            )
            .await??;
            let op = match seen_history {
                None if replay.after.is_some() || replay.history_revision.is_some() => {
                    if replay.history_revision == Some(display.history_revision) {
                        "guest.replay"
                    } else {
                        "guest.reset"
                    }
                }
                None => "guest.snapshot",
                Some(revision) if revision != display.history_revision => "guest.reset",
                Some(_) => "guest.display",
            };
            seen_history = Some(display.history_revision);
            let body = json!({"op":op,"thread": thread,"display":display});
            guest_send(
                app,
                guest,
                id,
                false,
                ws,
                Message::Text(body.to_string().into()),
            )
            .await?;
            refresh = false;
        }
        tokio::select! {
            biased;
            () = app.stop.cancelled() => break,
            _ = authority.changed() => { timeout_at(Instant::now() + LEASE, authorized(app, guest, id, false)).await??; }
            _ = config.changed() => { timeout_at(Instant::now() + LEASE, authorized(app, guest, id, false)).await??; }
            _ = ticker.tick() => { timeout_at(Instant::now() + LEASE, authorized(app, guest, id, false)).await??; }
            _ = changed.changed() => refresh = true,
            message = ws.recv() => if matches!(message, None | Some(Ok(Message::Close(_)) | Err(_))) { break; },
        }
    }
    Ok(())
}
