//! Disposable side turns; no Run admission, checkpoint publisher, or Host tools.
mod prefix;

pub(crate) use prefix::Capture;

use crate::{
    acp, checkpoint,
    config::Config,
    display,
    http::{ApiResult, Shared, fail, require},
};
use anyhow::{Context, Result};
use axum::{
    Json, Router,
    extract::{Path, State},
    http::StatusCode as Code,
    response::sse::{Event, Sse},
    routing::post,
};
use futures_util::{StreamExt, stream::Stream};
use owlagent_protocol::{AgentRuntime, SideAdmission, SideCancel, SideEvent, SidePrompt, Thread};
use rusqlite::OptionalExtension;
use serde_json::json;
use std::{
    collections::{HashMap, HashSet, VecDeque},
    convert::Infallible,
    fmt::Write as _,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{sync::mpsc, time::Instant};
use tokio_stream::wrappers::ReceiverStream;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

const IDLE: Duration = Duration::from_mins(30);
const HISTORY_BYTES: usize = 16_384;
const SIDE_TURNS: usize = 12;
const IDLE_SESSIONS: usize = 32;
const MAX_REQUEST_IDS: usize = 1024;
pub const SIDE_BOUNDARY: &str = "You are answering a private side question. Use saved conversation only as background. Answer briefly. Do not perform actions, use tools, modify files or continue the main task.";

#[derive(Default)]
pub struct SideSessionManager(Mutex<StateData>);

#[derive(Default)]
struct StateData {
    sessions: HashMap<String, Session>,
    // Match cancels that reach the daemon while an earlier POST is still
    // loading its Thread snapshot. This bounded cache is process-local.
    cancelled: VecDeque<(String, Uuid)>,
}

struct Active {
    token: Arc<CancellationToken>,
    turn_id: Uuid,
    request_id: Option<Uuid>,
}

#[derive(Clone)]
struct Boundary {
    thread: Thread,
    snapshot: Arc<Config>,
    continuation: Option<String>,
    context: String,
    native: Option<prefix::Prefix>,
}

struct Session {
    side_id: Uuid,
    boundary: Arc<Boundary>,
    revision: u64,
    config_version: i64,
    acp_ancestry: Option<Vec<String>>,
    last: Instant,
    turns: Vec<(String, String)>,
    request_ids: HashSet<Uuid>,
    peer: Option<acp::SidePeer>,
    active: Option<Active>,
}

struct Admission {
    receipt: SideAdmission,
    boundary: Arc<Boundary>,
    turns: Vec<(String, String)>,
    peer: Option<acp::SidePeer>,
    token: Arc<CancellationToken>,
}

impl StateData {
    fn trim_idle(&mut self) -> Vec<acp::SidePeer> {
        let mut idle: Vec<_> = self
            .sessions
            .iter()
            .filter(|(_, session)| session.active.is_none())
            .collect();
        if idle.len() <= IDLE_SESSIONS {
            return Vec::new();
        }
        idle.sort_unstable_by_key(|(_, session)| session.last);
        let keys: Vec<_> = idle[..idle.len() - IDLE_SESSIONS]
            .iter()
            .map(|(id, _)| (*id).clone())
            .collect();
        keys.into_iter()
            .filter_map(|id| self.sessions.remove(&id)?.peer)
            .collect()
    }
}

impl SideSessionManager {
    pub(crate) fn counts(&self) -> (usize, usize) {
        let state = self.0.lock().unwrap();
        (
            state.sessions.len(),
            state
                .sessions
                .values()
                .filter(|session| session.peer.is_some())
                .count(),
        )
    }

    pub(crate) async fn expire(&self, app: &Shared) {
        let peers: Vec<_> = self
            .0
            .lock()
            .unwrap()
            .sessions
            .extract_if(|_, session| session.active.is_none() && session.last.elapsed() >= IDLE)
            .filter_map(|(_, session)| session.peer)
            .collect();
        close_peers(app, peers).await;
    }

    pub async fn shutdown(&self, app: &Shared) {
        let sessions = std::mem::take(&mut self.0.lock().unwrap().sessions);
        for session in sessions.into_values() {
            if let Some(active) = session.active {
                active.token.cancel();
            }
            if let Some(peer) = session.peer {
                peer.close(app).await;
            }
        }
    }

    fn begin(
        &self,
        thread: &Thread,
        boundary: Option<Arc<Boundary>>,
        stop: &CancellationToken,
        request: &SidePrompt,
    ) -> Result<(SideAdmission, Option<Admission>, Vec<acp::SidePeer>)> {
        let mut state = self.0.lock().unwrap();
        require(!stop.is_cancelled(), Code::SERVICE_UNAVAILABLE)?;
        let key = &thread.thread_id;
        let request_id = request
            .request_id
            .as_deref()
            .map(side_request_id)
            .transpose()?;
        require(
            !request_id.is_some_and(|request_id| {
                state
                    .cancelled
                    .iter()
                    .any(|(id, cancelled)| id == key && *cancelled == request_id)
            }),
            Code::CONFLICT,
        )?;
        let now = Instant::now();
        let current = state.sessions.get(key);
        if current.is_some_and(|s| s.active.is_some()) {
            return Err(crate::http::ApiError(Code::CONFLICT, Some("side_turn_conflict")).into());
        }
        let mut peers = Vec::new();
        if let Some(boundary) = boundary {
            let session = Session {
                side_id: Uuid::new_v4(),
                boundary,
                revision: thread.history_revision,
                config_version: thread.config_version,
                acp_ancestry: request.acp_ancestry.clone(),
                last: now,
                turns: vec![],
                request_ids: HashSet::new(),
                peer: None,
                active: None,
            };
            peers.extend(
                state
                    .sessions
                    .insert(key.clone(), session)
                    .and_then(|session| session.peer),
            );
        }
        let session = state
            .sessions
            .get_mut(key)
            .filter(|session| {
                now.duration_since(session.last) < IDLE
                    && session.revision == thread.history_revision
                    && session.config_version == thread.config_version
                    && session.acp_ancestry == request.acp_ancestry
            })
            .ok_or_else(|| fail(Code::NOT_FOUND))?;
        if let Some(side) = request.side_id.as_deref() {
            require(session.side_id == side_request_id(side)?, Code::CONFLICT)?;
        }
        if let Some(request_id) = request_id {
            require(!session.request_ids.contains(&request_id), Code::CONFLICT)?;
            require(
                session.request_ids.len() < MAX_REQUEST_IDS,
                Code::TOO_MANY_REQUESTS,
            )?;
            session.request_ids.insert(request_id);
        }
        let turn = (!request.question.trim().is_empty()).then(Uuid::new_v4);
        let receipt = SideAdmission {
            side_id: session.side_id.to_string(),
            turn_id: turn.map(|turn| turn.to_string()),
            forked_continuation_id: session.boundary.continuation.clone(),
            accepted: true,
        };
        session.last = now;
        let admission = turn.map(|turn| {
            let token = Arc::new(stop.child_token());
            session.active = Some(Active {
                token: token.clone(),
                turn_id: turn,
                request_id,
            });
            Admission {
                receipt: receipt.clone(),
                boundary: session.boundary.clone(),
                turns: session.turns.clone(),
                peer: session.peer.take(),
                token,
            }
        });
        peers.extend(state.trim_idle());
        Ok((receipt, admission, peers))
    }

    fn finish(
        &self,
        id: &str,
        token: &Arc<CancellationToken>,
        turn: Option<(String, String)>,
        peer: Option<acp::SidePeer>,
    ) -> Vec<acp::SidePeer> {
        let mut state = self.0.lock().unwrap();
        let Some(session) = state.sessions.get_mut(id).filter(|session| {
            session
                .active
                .as_ref()
                .is_some_and(|active| Arc::ptr_eq(&active.token, token))
        }) else {
            return peer.into_iter().collect();
        };
        session.active = None;
        session.last = Instant::now();
        if let Some(turn) = turn {
            session.turns.push(turn);
            if session.turns.len() > SIDE_TURNS {
                session.turns.remove(0);
            }
        }
        session.peer = peer;
        state.trim_idle()
    }

    fn cancel(&self, id: &str, side: Option<Uuid>, turn: Uuid) -> Vec<acp::SidePeer> {
        let mut state = self.0.lock().unwrap();
        if side.is_none() {
            if state.cancelled.len() == 256 {
                state.cancelled.pop_front();
            }
            state.cancelled.push_back((id.to_owned(), turn));
        }
        let Some(entry) = state.sessions.get_mut(id) else {
            return Vec::new();
        };
        let Some(active) = entry.active.as_ref() else {
            return Vec::new();
        };
        let matches = match side {
            Some(side) => side == entry.side_id && turn == active.turn_id,
            None => active.request_id == Some(turn),
        };
        if !matches {
            return Vec::new();
        }
        entry.active.take().unwrap().token.cancel();
        entry.last = Instant::now();
        state.trim_idle()
    }

    pub(crate) async fn cleanup(&self, app: &Shared, id: &str) {
        let session = self.0.lock().unwrap().sessions.remove(id);
        if let Some(session) = session {
            if let Some(active) = session.active {
                active.token.cancel();
            }
            if let Some(peer) = session.peer {
                peer.close(app).await;
            }
        }
    }
}

async fn close_peers(app: &Shared, peers: Vec<acp::SidePeer>) {
    futures_util::future::join_all(peers.into_iter().map(|peer| peer.close(app))).await;
}

pub fn routes() -> Router<Shared> {
    Router::new()
        .route("/threads/{id}/side", post(ask).delete(drop_session))
        .route("/threads/{id}/side/cancel", post(cancel))
}

async fn ask(
    State(app): State<Shared>,
    Path(id): Path<String>,
    Json(prompt): Json<SidePrompt>,
) -> ApiResult<Sse<impl Stream<Item = Result<Event, Infallible>>>> {
    require(
        prompt.question.len() <= 8192
            && (prompt.side_id.is_none() || !prompt.question.trim().is_empty()),
        Code::BAD_REQUEST,
    )?;
    let load = || {
        let key = id.clone();
        app.db.read(move |db| {
            let thread = crate::thread_bus::ordinary_root(db, &key)?;
            require(thread.side_available, Code::NOT_FOUND)?;
            Ok(thread)
        })
    };
    let thread = load().await?;
    if let Some(ancestry) = &prompt.acp_ancestry {
        crate::acp_scope::environment(
            thread.config.agent_runtime == AgentRuntime::Acp,
            &thread.config.environment_profile_id,
        )?;
        let _ = crate::acp_scope::peer_chain(&app.root, ancestry)?;
    }
    let boundary = if prompt.side_id.is_none() {
        if app
            .side
            .0
            .lock()
            .unwrap()
            .sessions
            .get(&id)
            .is_some_and(|side| side.active.is_some())
        {
            return Err(crate::http::ApiError(
                Code::CONFLICT,
                Some("side_turn_conflict"),
            ));
        }
        Some(Arc::new(pin(&app, &thread).await?))
    } else {
        None
    };
    let gate = app.thread_bus.lock(&id).await;
    require(!app.thread_bus.closing(&id), Code::CONFLICT)?;
    let current = load().await?;
    if boundary.is_some() {
        require(
            current.selected_cut_id == thread.selected_cut_id
                && current.writer_epoch == thread.writer_epoch
                && current.history_revision == thread.history_revision
                && current.config_version == thread.config_version,
            Code::CONFLICT,
        )?;
    }
    let thread = current;
    let (receipt, admission, peers) = app.side.begin(&thread, boundary, &app.stop, &prompt)?;
    let activity = app.thread_bus.activity(&id);
    drop(gate);
    let (send, receive) = mpsc::channel(32);
    let state = app.clone();
    app.tasks.spawn(async move {
        let _activity = activity;
        let _ = send.send(SideEvent::Admission(receipt)).await;
        close_peers(&state, peers).await;
        let Some(Admission {receipt,boundary,turns,peer,token}) = admission else {
            let _ = send.send(SideEvent::Done).await;
            return;
        };
        let mut peer = peer;
        let question = prompt.question;
        let answer = tokio::select! {
            biased;
            () = token.cancelled() => None,
            () = send.closed() => { token.cancel(); None },
            result = drive(&state,&boundary,&thread,&question,&turns,&mut peer,&token,&send,prompt.acp_ancestry.as_deref().unwrap_or_default()) => Some(result),
        };
        let (event,turn) = match answer {
            Some(Ok(answer)) => (SideEvent::Done,Some((question,answer))),
            Some(Err(error)) => {
                eprintln!("owlagent: side turn {} failed: {error}",receipt.side_id);
                (SideEvent::Failed {message:"The side turn could not finish.".to_owned()},None)
            }
            None => (SideEvent::Cancelled,None),
        };
        if turn.is_none() && let Some(peer) = peer.take() { peer.close(&state).await; }
        close_peers(&state, state.side.finish(&id, &token, turn, peer)).await;
        let _ = send.send(event).await;
    });
    Ok(Sse::new(ReceiverStream::new(receive).map(|event| {
        Ok(Event::default()
            .json_data(event)
            .expect("serialize side event"))
    })))
}

fn side_request_id(value: &str) -> Result<Uuid> {
    Uuid::parse_str(value).map_err(|_| fail(Code::BAD_REQUEST))
}

async fn cancel(
    State(app): State<Shared>,
    Path(id): Path<String>,
    Json(body): Json<SideCancel>,
) -> ApiResult<Code> {
    let side = body.side_id.as_deref().map(side_request_id).transpose()?;
    let turn = side_request_id(&body.turn_id)?;
    let peers = app.side.cancel(&id, side, turn);
    if !peers.is_empty() {
        let state = app.clone();
        app.tasks
            .spawn(async move { close_peers(&state, peers).await });
    }
    Ok(Code::NO_CONTENT)
}
async fn drop_session(State(app): State<Shared>, Path(id): Path<String>) -> Code {
    let state = app.clone();
    let _ = app
        .tasks
        .spawn(async move { state.side.cleanup(&state, &id).await })
        .await;
    Code::NO_CONTENT
}

async fn pin(app: &Shared, thread: &Thread) -> Result<Boundary> {
    let mut snapshot = app.config.borrow().clone();
    let mut thread = thread.clone();
    let mut controls = None;
    let mut model = None;
    let mut native = app
        .runs
        .side_capture(&thread.thread_id)
        .and_then(|capture| capture.get());
    let id = thread.thread_id.clone();
    let cas = app.db.cas.clone();
    let (continuation, context) = if thread.config.agent_runtime == AgentRuntime::Acp {
        let history_revision = thread.history_revision;
        let (continuation, runs) = app
            .db
            .read(move |db| {
                let head = db
                    .query_row(
                        "SELECT run_id FROM runs WHERE thread_id=?1 AND history_revision=?2
                AND ended_at IS NOT NULL ORDER BY writer_epoch DESC LIMIT 1",
                        rusqlite::params![id, history_revision],
                        |r| r.get(0),
                    )
                    .optional()?;
                Ok((head, display::saved_runs(db, &cas, &id)?))
            })
            .await?;
        let cache = app.display_cache.clone();
        (
            continuation,
            tokio::task::spawn_blocking(move || display::saved_side_context(runs, &cache))
                .await??,
        )
    } else {
        let (lease, composition) = app.db.read(move |db| {
            let lease = checkpoint::selected(db, &cas, &id)?;
            let digest: Option<String> = db.query_row("SELECT r.composition_digest FROM runs r JOIN threads t USING(thread_id)
                WHERE r.thread_id=?1 AND r.latest_cut_id=t.selected_cut_id ORDER BY r.writer_epoch DESC LIMIT 1", [&id], |r| r.get(0)).optional()?;
            Ok((lease, digest.map(|digest| cas.lease(crate::cas::Kind::Composition, digest)).transpose()?))
        }).await?;
        if native.is_none()
            && let Some(composition) = composition
        {
            let root = app.root.clone();
            let (config, generation, pinned_model, pinned_controls) =
                tokio::task::spawn_blocking(move || -> Result<_> {
                    let value: serde_json::Value = serde_json::from_slice(&composition.read()?)?;
                    Ok((
                        serde_json::from_value(value["config"].clone())?,
                        crate::config::generation(
                            &root,
                            value["generation"]
                                .as_str()
                                .context("side composition generation")?,
                        )?,
                        value["model_id"].as_str().map(str::to_owned),
                        serde_json::from_value(value["model_controls"].clone())?,
                    ))
                })
                .await??;
            thread.config = config;
            snapshot = generation;
            model = pinned_model;
            controls = pinned_controls;
        }
        if native.is_none() {
            let saved = if let Some(lease) = lease {
                Some(tokio::task::spawn_blocking(move || checkpoint::load(lease)).await??)
            } else {
                None
            };
            native = Some(prefix::Prefix::cold(
                app,
                &snapshot,
                &thread,
                model.as_deref(),
                controls.as_ref(),
                saved.as_deref(),
            )?);
        }
        (thread.selected_cut_id.clone(), String::new())
    };
    Ok(Boundary {
        thread,
        snapshot: snapshot.into(),
        continuation,
        context,
        native,
    })
}

#[expect(
    clippy::too_many_arguments,
    reason = "side streams have a separate cancellation, prompt, history and output owner"
)]
async fn drive(
    app: &Shared,
    boundary: &Boundary,
    current: &Thread,
    question: &str,
    turns: &[(String, String)],
    peer: &mut Option<acp::SidePeer>,
    token: &CancellationToken,
    send: &mpsc::Sender<SideEvent>,
    ancestry: &[String],
) -> Result<String> {
    let thread = &boundary.thread;
    let snapshot = &boundary.snapshot;
    let mut context = if peer.is_some() {
        String::new()
    } else {
        boundary.context.clone()
    };
    if peer.is_none() {
        for (q, a) in turns {
            write!(
                context,
                "\nside_user: {}\nside_assistant: {}",
                json!(q),
                json!(a)
            )?;
        }
    }
    if context.len() > HISTORY_BYTES {
        context.drain(..context.ceil_char_boundary(context.len() - HISTORY_BYTES));
    }
    if thread.config.agent_runtime == AgentRuntime::Acp {
        if peer.is_none() {
            let (opened, forked) = acp::SidePeer::open(
                app,
                snapshot,
                thread,
                token,
                boundary
                    .continuation
                    .as_deref()
                    .filter(|_| turns.is_empty() && current.writer_epoch == thread.writer_epoch),
                ancestry,
            )
            .await?;
            *peer = Some(opened);
            if forked {
                context.clear();
            }
        }
        let text = format!(
            "{SIDE_BOUNDARY}\n<saved-conversation>\n{context}\n</saved-conversation>\nSide question: {question}"
        );
        return peer
            .as_mut()
            .expect("ACP side peer opened")
            .prompt(text, token, send)
            .await;
    }
    boundary
        .native
        .as_ref()
        .context("missing pinned Native Side Chat request")?
        .answer(format!("{context}\nSide question: {question}"), token, send)
        .await
}
