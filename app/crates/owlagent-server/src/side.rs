//! Disposable side turns; no Run admission, checkpoint publisher, or Host tools.
use crate::{
    acp, checkpoint,
    config::Config,
    display,
    http::{ApiResult, Shared, fail, require},
    runs, threads,
};
use anyhow::{Context, Result, ensure};
use axum::{
    Json, Router,
    extract::{Path, State},
    http::StatusCode as Code,
    response::sse::{Event, Sse},
    routing::post,
};
use futures_util::{StreamExt, stream::Stream};
use owlagent::{
    Agent, Content, HistoryScope, LineageId, RunAuthority, RunBindings, RunEvent, RunId,
    RunIdentity, RunInput, RunResultView, ThreadId,
    core::{Message, RequestPart, ResponsePart},
    harness::run::RunObservation,
};
use owlagent_protocol::{AgentRuntime, SideCancel, SideEvent, SidePrompt, Thread};
use serde_json::json;
use std::{
    collections::{HashMap, VecDeque},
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
    request_id: Option<Uuid>,
}

struct Session {
    revision: u64,
    config_version: i64,
    generation: Option<String>,
    acp_ancestry: Option<Vec<String>>,
    last: Instant,
    turns: Vec<(String, String)>,
    peer: Option<acp::SidePeer>,
    active: Option<Active>,
}

struct Admission {
    turns: Vec<(String, String)>,
    peer: Option<acp::SidePeer>,
    token: Arc<CancellationToken>,
}

impl SideSessionManager {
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
        snapshot: &Config,
        stop: &CancellationToken,
        request_id: Option<Uuid>,
        ancestry: Option<&[String]>,
    ) -> Result<Admission> {
        let mut state = self.0.lock().unwrap();
        require(!stop.is_cancelled(), Code::SERVICE_UNAVAILABLE)?;
        let key = &thread.thread_id;
        if let Some(request) = request_id {
            require(
                !state
                    .cancelled
                    .iter()
                    .any(|(id, cancelled)| id == key && *cancelled == request),
                Code::CONFLICT,
            )?;
        }
        let sessions = &mut state.sessions;
        let now = Instant::now();
        sessions.retain(|_, session| {
            session.active.is_some() || now.duration_since(session.last) < IDLE
        });
        let current = sessions.get(key);
        require(current.is_none_or(|s| s.active.is_none()), Code::CONFLICT)?;
        if current.is_some_and(|s| {
            s.revision != thread.history_revision
                || s.config_version != thread.config_version
                || s.generation != snapshot.status.generation
                || s.acp_ancestry.as_deref() != ancestry
        }) {
            sessions.remove(key);
        }
        let session = sessions.entry(key.clone()).or_insert_with(|| Session {
            revision: thread.history_revision,
            config_version: thread.config_version,
            generation: snapshot.status.generation.clone(),
            acp_ancestry: ancestry.map(<[String]>::to_vec),
            last: now,
            turns: vec![],
            peer: None,
            active: None,
        });
        let cancel = Arc::new(stop.child_token());
        session.active = Some(Active {
            token: cancel.clone(),
            request_id,
        });
        Ok(Admission {
            turns: session.turns.clone(),
            peer: session.peer.take(),
            token: cancel,
        })
    }

    fn finish(
        &self,
        id: &str,
        token: &Arc<CancellationToken>,
        turn: Option<(String, String)>,
        peer: Option<acp::SidePeer>,
    ) -> Option<Instant> {
        let mut state = self.0.lock().unwrap();
        let session = state.sessions.get_mut(id)?;
        if !Arc::ptr_eq(&session.active.as_ref()?.token, token) {
            return None;
        }
        session.active = None;
        session.last = Instant::now();
        if let Some(turn) = turn {
            session.turns.push(turn);
            if session.turns.len() > SIDE_TURNS {
                session.turns.remove(0);
            }
        }
        session.peer = peer;
        Some(session.last)
    }

    fn cancel(&self, id: &str, request_id: Option<Uuid>) -> Option<Instant> {
        let mut state = self.0.lock().unwrap();
        if let Some(request) = request_id {
            if state.cancelled.len() == 256 {
                state.cancelled.pop_front();
            }
            state.cancelled.push_back((id.to_owned(), request));
        }
        let entry = state.sessions.get_mut(id)?;
        if request_id.is_some() && entry.active.as_ref()?.request_id != request_id {
            return None;
        }
        entry.active.take()?.token.cancel();
        // Release admission before returning 204. The old task still owns its
        // peer cleanup, but its token can no longer finish a replacement turn.
        entry.last = Instant::now();
        Some(entry.last)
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

    fn remove(&self, id: &str) {
        let mut state = self.0.lock().unwrap();
        if let Some(active) = state.sessions.remove(id).and_then(|entry| entry.active) {
            active.token.cancel();
        }
    }

    fn expire(&self, id: &str, last: Instant) {
        let mut state = self.0.lock().unwrap();
        let sessions = &mut state.sessions;
        if sessions
            .get(id)
            .is_some_and(|s| s.active.is_none() && s.last == last)
        {
            sessions.remove(id);
        }
    }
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
        !prompt.question.trim().is_empty() && prompt.question.len() <= 8192,
        Code::BAD_REQUEST,
    )?;
    let request = prompt
        .request_id
        .as_deref()
        .map(side_request_id)
        .transpose()?;
    let admission = app.thread_bus.lock(&id).await;
    require(!app.thread_bus.closing(&id), Code::CONFLICT)?;
    let key = id.clone();
    let thread = app
        .db
        .read(move |db| {
            threads::require_root(db, &key)?;
            threads::find(db, &key)
        })
        .await?;
    if let Some(ancestry) = &prompt.acp_ancestry {
        require(
            thread.role == owlagent_protocol::ThreadRole::Ordinary && !thread.archived,
            Code::NOT_FOUND,
        )?;
        crate::acp_scope::environment(
            thread.config.agent_runtime == AgentRuntime::Acp,
            &thread.config.environment_profile_id,
        )?;
        let _ = crate::acp_scope::peer_chain(&app.root, ancestry)?;
    }
    let snapshot = app.config.borrow().clone();
    let Admission { turns, peer, token } = app.side.begin(
        &thread,
        &snapshot,
        &app.stop,
        request,
        prompt.acp_ancestry.as_deref(),
    )?;
    let activity = app.thread_bus.activity(&id);
    drop(admission);
    let (send, receive) = mpsc::channel(32);
    let state = app.clone();
    app.tasks.spawn(async move {
        let _activity = activity;
        let mut peer = peer;
        let question = prompt.question;
        let answer = tokio::select! {
            biased;
            () = token.cancelled() => None,
            () = send.closed() => { token.cancel(); None },
            result = drive(&state, &thread, &snapshot, &question, &turns, &mut peer, &token, &send, prompt.acp_ancestry.as_deref().unwrap_or_default()) => Some(result),
        };
        let (event, turn) = match answer {
            Some(Ok(answer)) => (SideEvent::Done, Some((question, answer))),
            Some(Err(error)) => {
                eprintln!("owlagent: side turn failed: {error}");
                (SideEvent::Failed { message: "The side turn could not finish.".to_owned() }, None)
            }
            None => (SideEvent::Cancelled, None),
        };
        if turn.is_none() && let Some(peer) = peer.take() {
            peer.close(&state).await;
        }
        if let Some(last) = state.side.finish(&id, &token, turn, peer) {
            schedule_expiry(&state, id, last);
        }
        let _ = send.send(event).await;
    });
    Ok(Sse::new(ReceiverStream::new(receive).map(|event| {
        Ok(Event::default()
            .json_data(event)
            .expect("serialize side event"))
    })))
}

fn schedule_expiry(app: &Shared, id: String, last: Instant) {
    let expiry = app.clone();
    app.tasks.spawn(async move {
        tokio::select! {
            () = expiry.stop.cancelled() => (),
            () = tokio::time::sleep_until(last + IDLE) => expiry.side.expire(&id, last),
        }
    });
}

fn side_request_id(value: &str) -> Result<Uuid> {
    Uuid::parse_str(value).map_err(|_| fail(Code::BAD_REQUEST))
}

async fn cancel(
    State(app): State<Shared>,
    Path(id): Path<String>,
    body: Option<Json<SideCancel>>,
) -> ApiResult<Code> {
    let request = body
        .map(|Json(cancel)| side_request_id(&cancel.request_id))
        .transpose()?;
    if let Some(last) = app.side.cancel(&id, request) {
        schedule_expiry(&app, id, last);
    }
    Ok(Code::NO_CONTENT)
}
async fn drop_session(State(app): State<Shared>, Path(id): Path<String>) -> Code {
    app.side.remove(&id);
    Code::NO_CONTENT
}

#[expect(
    clippy::too_many_arguments,
    reason = "side streams have a separate cancellation, prompt, history and output owner"
)]
async fn drive(
    app: &Shared,
    thread: &Thread,
    snapshot: &Config,
    question: &str,
    turns: &[(String, String)],
    peer: &mut Option<acp::SidePeer>,
    token: &CancellationToken,
    send: &mpsc::Sender<SideEvent>,
    ancestry: &[String],
) -> Result<String> {
    let mut context = if peer.is_some() {
        String::new()
    } else {
        let id = thread.thread_id.clone();
        let cas = app.db.cas.clone();
        if thread.config.agent_runtime == AgentRuntime::Acp {
            let runs = app
                .db
                .read(move |db| display::saved_runs(db, &cas, &id))
                .await?;
            let cache = app.display_cache.clone();
            tokio::task::spawn_blocking(move || display::saved_side_context(runs, &cache)).await??
        } else {
            let lease = app
                .db
                .read(move |db| checkpoint::selected(db, &cas, &id))
                .await?;
            if let Some(lease) = lease {
                tokio::task::spawn_blocking(move || native_snapshot(lease)).await??
            } else {
                String::new()
            }
        }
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
            let (opened, forked) =
                acp::SidePeer::open(app, snapshot, thread, token, turns.is_empty(), ancestry)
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
    native(app, thread, snapshot, &context, question, token, send).await
}

fn native_snapshot(lease: crate::cas::CasLease) -> Result<String> {
    let cut = checkpoint::load(lease)?;
    let mut lines = vec![];
    let mut size = 0;
    for msg in cut.state().history.messages.iter().rev() {
        let (role, parts) = match msg {
            Message::Request(request) => (
                "user",
                request
                    .parts
                    .iter()
                    .filter_map(|part| match part {
                        RequestPart::UserInput { content, .. } => Some(content.iter()),
                        _ => None,
                    })
                    .flatten()
                    .collect::<Vec<_>>(),
            ),
            Message::Response(response) => (
                "assistant",
                response
                    .parts
                    .iter()
                    .filter_map(|part| match part {
                        ResponsePart::Content(content @ Content::Text(_)) => Some(content),
                        _ => None,
                    })
                    .collect(),
            ),
        };
        if parts.is_empty() {
            continue;
        }
        let text: String = parts
            .iter()
            .filter_map(|part| match part {
                Content::Text(text) => Some(text.as_str()),
                _ => None,
            })
            .flat_map(str::chars)
            .take(4096)
            .collect();
        if text.is_empty() {
            continue;
        }
        let entry = format!("{role}: {}\n", json!(text));
        size += entry.len();
        if size > HISTORY_BYTES {
            break;
        }
        lines.push(entry);
    }
    lines.reverse();
    Ok(lines.concat())
}

async fn native(
    app: &Shared,
    thread: &Thread,
    snapshot: &Config,
    context: &str,
    question: &str,
    cancel: &CancellationToken,
    send: &mpsc::Sender<SideEvent>,
) -> Result<String> {
    let mut events = native_stream(app, thread, snapshot, context, question, cancel)?;
    while let Some(event) = events.next().await {
        match event {
            RunEvent::Observation {
                observation: RunObservation::ModelTextDelta { text, .. },
                ..
            } => {
                send.send(SideEvent::Text { delta: text }).await?;
            }
            RunEvent::Result(event) => {
                let RunResultView::Completed(reply) = event.result.view() else {
                    anyhow::bail!("side generation did not complete");
                };
                let answer: String = reply
                    .into_iter()
                    .flat_map(|s| s.chars())
                    .take(8192)
                    .collect();
                ensure!(!answer.is_empty(), "side generation returned no text");
                return Ok(answer);
            }
            RunEvent::Observation { .. } => (),
        }
    }
    Err(fail(Code::BAD_GATEWAY))
}

fn native_stream(
    app: &Shared,
    thread: &Thread,
    snapshot: &Config,
    context: &str,
    question: &str,
    cancel: &CancellationToken,
) -> Result<owlagent::RunStream<String>> {
    let root = &snapshot.resolved.root;
    let model = thread
        .config
        .default_model_id
        .as_deref()
        .or_else(|| snapshot.default_model(&thread.config.agent_id, thread.project_id.as_deref()))
        .or_else(|| app.credentials.fixture_model_id())
        .ok_or_else(|| fail(Code::UNPROCESSABLE_ENTITY))?;
    let scope = HistoryScope {
        thread_id: ThreadId::new(threads::new_id("side")),
        lineage_id: LineageId::new(threads::new_id("lineage")),
    };
    let mut candidates = app
        .credentials
        .model(root, model, &ThreadId::new(&thread.thread_id))?
        .into_iter();
    let primary = candidates.next().context("no side model")?;
    let settings = runs::model_settings(root, model, &primary);
    let identity = RunIdentity {
        history: scope,
        run_id: RunId::new(threads::new_id("side")),
        principal: "owner".into(),
    };
    let authority: Arc<RunAuthority> = Arc::new(|i, _| i.principal == "owner");
    let network = root
        .agents
        .get(&thread.config.agent_id)
        .and_then(|agent| agent.private_network_access);
    let mut bindings = RunBindings::new(identity, primary, authority, cancel.clone())
        .replace_host_configuration(owlagent::harness::run::HostConfiguration {
            limits: crate::subagents::run_limits(None, network),
            ..Default::default()
        })
        .with_driver_actions(false);
    for candidate in candidates {
        bindings = bindings.with_fallback_model(candidate);
    }
    let agent = Agent::builder("side")
        .instructions(SIDE_BOUNDARY)
        .model_settings(settings)
        .build()?;
    let input = RunInput::text(format!(
        "<saved-conversation>\n{context}\n</saved-conversation>\nSide question: {question}"
    ));
    Ok(agent.run(input).host(bindings).stream())
}
