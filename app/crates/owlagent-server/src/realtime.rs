//! Focus attachment is a job on the same FIFO as display publication. No
//! snapshot/read race, and no socket I/O holds up the SQLite writer.
use crate::{
    display, drafts,
    http::{ApiResult, Shared, require},
    runs,
    thread_bus::ThreadBus,
    threads,
};
use anyhow::{Context, Result};
use axum::{
    Router,
    extract::{
        Query, State,
        ws::{CloseFrame, Message, WebSocket, WebSocketUpgrade},
    },
    http::{HeaderMap, StatusCode},
    response::Response,
    routing::get,
};
use owlagent_protocol::{Control, Draft, DraftUpdate};
use rusqlite::{Connection, OptionalExtension};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    collections::{HashMap, VecDeque},
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::broadcast;
use tokio_stream::{StreamExt, StreamMap, wrappers::BroadcastStream};

pub fn routes() -> Router<Shared> {
    Router::new().route("/realtime/ws", get(upgrade))
}
type Feed = broadcast::Sender<Arc<Value>>;
type Channels = StreamMap<String, BroadcastStream<Arc<Value>>>;
#[derive(Default)]
struct Summary {
    sequence: u64,
    recent: VecDeque<Arc<Value>>,
}
pub struct LiveThreadHub {
    instance: String,
    summary: Mutex<Summary>,
    global: Feed,
    focus: Mutex<HashMap<String, Feed>>,
    goal_owners: Mutex<HashMap<String, String>>,
}
impl LiveThreadHub {
    pub fn new(instance: String) -> Self {
        Self {
            instance,
            summary: Mutex::default(),
            global: broadcast::channel(256).0,
            focus: Mutex::default(),
            goal_owners: Mutex::default(),
        }
    }
    pub fn owns_goal(&self, thread: &str, root: &str) -> bool {
        self.goal_owners
            .lock()
            .unwrap()
            .get(root)
            .is_some_and(|id| id == thread)
    }

    pub fn notifications(&self) -> broadcast::Receiver<Arc<Value>> {
        self.global.subscribe()
    }
    pub fn invalidate(&self, kind: &str, id: &str) {
        self.invalidate_with(kind, id, None);
    }
    pub fn invalidate_with(&self, kind: &str, id: &str, metadata: Option<Value>) {
        let mut s = self.summary.lock().unwrap();
        s.sequence += 1;
        let mut frame = json!({"op":"summary.invalidation","kind":kind,"id":id,"cursor":format!("{}:{}",self.instance,s.sequence)});
        if let Some(metadata) = metadata {
            frame["metadata"] = metadata;
        }
        let frame = Arc::new(frame);
        if s.recent.len() == 256 {
            s.recent.pop_front();
        }
        s.recent.push_back(frame.clone());
        let _ = self.global.send(frame);
    }
    pub fn changed(&self, draft: &Draft) {
        let mut v = json!(draft);
        v["op"] = json!("draft.changed");
        let _ = self.global.send(Arc::new(v));
    }
    pub fn focus(&self, id: &str, v: Value) {
        if let Some(feed) = self.focus.lock().unwrap().get(id) {
            let _ = feed.send(Arc::new(v));
        }
    }
    fn attach(&self, id: &str) -> broadcast::Receiver<Arc<Value>> {
        let mut map = self.focus.lock().unwrap();
        map.retain(|_, f| f.receiver_count() > 0);
        map.entry(id.into())
            .or_insert_with(|| broadcast::channel(1024).0)
            .subscribe()
    }
    fn summary(&self, after: Option<&str>) -> Subscription {
        let s = self.summary.lock().unwrap();
        let rx = self.global.subscribe();
        let mut out = vec![];
        if let Some(cursor) = after {
            let Some(n) = cursor
                .strip_prefix(&format!("{}:", self.instance))
                .and_then(|n| n.parse::<u64>().ok())
                .filter(|n| *n <= s.sequence && s.sequence - *n <= s.recent.len() as u64)
            else {
                return reset("summary");
            };
            out.extend(
                s.recent
                    .iter()
                    .skip(s.recent.len() - usize::try_from(s.sequence - n).unwrap())
                    .map(|v| v.as_ref().clone()),
            );
        }
        out.push(json!({"op":"summary.open","resumed":after.is_some(),"cursor":format!("{}:{}",self.instance,s.sequence)}));
        (out, Some(rx))
    }
    fn snapshot(
        &self,
        db: &Connection,
        id: &str,
        after: Option<&str>,
    ) -> Result<(Option<display::Replay>, Subscription)> {
        let rx = self.attach(id);
        let t = threads::find_visible(db, id)?;
        let h = display::head(db, id)?.unwrap_or(Value::Null);
        let run = h["run_id"].as_str().unwrap_or("-");
        let mark = h["watermark"].as_u64().unwrap_or(0);
        let prefix = format!("{}:{id}:{run}:", self.instance);
        let cursor = format!("{prefix}{mark}");
        let active = db
            .query_row(
                "SELECT run_id, status, approval_revision, latest_cut_id, pending_approvals_json, goal_json
             FROM runs WHERE thread_id=? AND ended_at IS NULL",
                [id],
                |r| {
                    let run = json!({
                        "run_id": r.get::<_,String>(0)?, "thread_id": id,
                        "status": r.get::<_,String>(1)?, "approval_revision": r.get::<_,u64>(2)?,
                        "latest_cut_id": r.get::<_,Option<String>>(3)?,
                        "goal": threads::json_field::<Value>(r, 5, "null")?,
                    });
                    Ok((run, r.get::<_, Option<String>>(4)?))
                },
            )
            .optional()?;
        let (active, raw) = active.unwrap_or_default();
        let pending: Value = serde_json::from_str(raw.as_deref().unwrap_or("[]"))?;
        let interactions = crate::mcp::interactions::pending(db, id)?;
        let mut replay = None;
        let mut frames = if let Some(after) = after {
            let Some(n) = after
                .strip_prefix(&prefix)
                .and_then(|n| n.parse::<u64>().ok())
                .filter(|n| *n <= mark)
            else {
                return Ok((None, reset("focus")));
            };
            replay = display::replay(db, run, n, mark)?;
            if replay.is_none() {
                return Ok((None, reset("focus")));
            }
            vec![]
        } else {
            vec![json!({
                "op":"focus.snapshot", "thread":t, "active_run":active,
                "pending_approvals":pending, "pending_interactions":interactions,
                "display":h, "resume_cursor":cursor,
            })]
        };
        // When replaying, order the sampled state for this exact display head
        // after its durable frames, even if a successor is already active.
        if after.is_some()
            && active["run_id"] != run
            && let Some(state) = crate::mcp::interactions::focus(db, id, Some(run))?
        {
            frames.push(state);
        }
        if !active.is_null() {
            frames.push(json!({
                "op":"focus.approval_state", "run_id":active["run_id"],
                "latest_cut_id":active["latest_cut_id"], "status":active["status"],
                "approval_revision":active["approval_revision"],
                "pending_approvals":pending, "pending_interactions":interactions,
            }));
        }
        frames.push(json!({"op":"focus.ready","resume_cursor":cursor}));
        Ok((replay, (frames, Some(rx))))
    }
}
type Subscription = (Vec<Value>, Option<broadcast::Receiver<Arc<Value>>>);
fn reset(stream: &str) -> Subscription {
    (
        vec![json!({"op":format!("{stream}.reset"),"reason":"cursor_unavailable"})],
        None,
    )
}
#[derive(Deserialize)]
struct RealtimeQuery {
    goal_thread: Option<String>,
}

async fn upgrade(
    State(app): State<Shared>,
    Query(query): Query<RealtimeQuery>,
    headers: HeaderMap,
    ws: WebSocketUpgrade,
) -> ApiResult<Response> {
    let root = runs::reserved_run(&headers)?;
    require(
        query.goal_thread.is_some() == root.is_some(),
        StatusCode::BAD_REQUEST,
    )?;
    let owner = query.goal_thread.zip(root);
    Ok(ws.max_message_size(2 * 1024 * 1024).on_upgrade(move |mut socket| async move {
        let _token = app.tasks.token();
        if let Some((thread, root)) = &owner {
            let mut owners = app.hub.goal_owners.lock().unwrap();
            if owners.contains_key(root) {
                return;
            }
            owners.insert(root.clone(), thread.clone());
        }
        tokio::select! {
            biased;
            () = app.stop.cancelled() => {
                let close = Message::Close(Some(CloseFrame { code: 1012, reason: "Service Restart".into() }));
                let _ = tokio::time::timeout(Duration::from_secs(1), socket.send(close)).await;
            }
            _ = session(&app, &mut socket) => (),
        }
        if let Some((thread, root)) = owner {
            app.hub.goal_owners.lock().unwrap().remove(&root);
            ThreadBus::schedule(&app, thread);
        }
    }))
}
async fn send(socket: &mut WebSocket, v: Value) -> Result<()> {
    tokio::time::timeout(
        Duration::from_secs(10),
        socket.send(Message::Text(v.to_string().into())),
    )
    .await??;
    Ok(())
}
async fn deliver(
    socket: &mut WebSocket,
    app: &Shared,
    channel: &str,
    thread: Option<&String>,
    mut v: Value,
) -> Result<()> {
    if v["op"] != "draft.changed" {
        v["channel"] = json!(channel);
    }
    if let Some(id) = thread
        && v["op"] == "focus.frame"
    {
        let mark = v
            .as_object_mut()
            .context("frame")?
            .remove("watermark")
            .context("watermark")?;
        v["resume_cursor"] = json!(format!(
            "{}:{id}:{}:{mark}",
            app.status.instance_id,
            v["run_id"].as_str().context("run")?
        ));
    }
    send(socket, v).await
}
#[expect(
    clippy::too_many_lines,
    reason = "keep socket protocol and subscription ordering together"
)]
async fn session(app: &Shared, socket: &mut WebSocket) -> Result<()> {
    let mut channels = Channels::new();
    let mut focus = HashMap::new();
    let mut first = true;
    loop {
        let msg = tokio::select! {
            incoming = socket.recv() => incoming,
            Some((channel, result)) = channels.next(), if !channels.is_empty() => {
                if let Ok(v) = result {
                    deliver(socket, app, &channel, focus.get(&channel), v.as_ref().clone()).await?;
                    if v["op"] == "focus.reset" {
                        channels.remove(&channel);
                        focus.remove(&channel);
                    }
                } else {
                    channels.remove(&channel);
                    let stream = if focus.remove(&channel).is_some() { "focus" } else { "summary" };
                    send(socket, json!({
                        "op": format!("{stream}.reset"), "channel": channel, "reason": "lagged"
                    })).await?;
                }
                continue;
            }
        };
        let text = match msg.transpose()? {
            Some(Message::Text(text)) => text,
            Some(Message::Close(_)) | None => break,
            _ => continue,
        };
        match serde_json::from_str::<Control>(&text)? {
            Control::Subscribe {
                channel,
                stream,
                thread_id,
                after,
            } => {
                channels.remove(&channel);
                focus.remove(&channel);
                anyhow::ensure!(
                    channels.len() < 32 && !channel.is_empty() && channel.len() <= 128,
                    "channel limit"
                );
                let (frames, rx) = match stream.as_str() {
                    "summary" => app.hub.summary(after.as_deref()),
                    "focus" => {
                        let id = thread_id.context("thread")?;
                        focus.insert(channel.clone(), id.clone());
                        let hub = app.hub.clone();
                        let snapshot = app
                            .db
                            .barrier(move |db| hub.snapshot(db, &id, after.as_deref()))
                            .await;
                        match snapshot {
                            Ok((Some(replay), (frames, rx))) => match replay.decode() {
                                Ok(mut suffix) => {
                                    suffix.extend(frames);
                                    (suffix, rx)
                                }
                                Err(_) => reset("focus"),
                            },
                            Ok((None, ready)) => ready,
                            Err(_) => reset("focus"),
                        }
                    }
                    _ => break,
                };
                for frame in frames {
                    deliver(socket, app, &channel, focus.get(&channel), frame).await?;
                }
                if let Some(rx) = rx {
                    channels.insert(channel, BroadcastStream::new(rx));
                } else {
                    focus.remove(&channel);
                }
            }
            Control::Unsubscribe { channel } => {
                channels.remove(&channel);
                focus.remove(&channel);
            }
            Control::DraftUpdate {
                scope_key,
                base_revision,
                draft_text,
                attachment_ids,
                client_id,
            } => {
                let update = DraftUpdate {
                    base_revision,
                    draft_text,
                    attachment_ids,
                    client_id,
                };
                update_draft(
                    app,
                    socket,
                    scope_key,
                    update,
                    channels.len() == focus.len(),
                )
                .await?;
            }
            Control::Pong { .. } => (),
            Control::Auth { api_key } if first && app.auth.matches(&api_key) => (),
            Control::Auth { .. } => break,
        }
        first = false;
    }
    Ok(())
}

// Summary subscribers receive the broadcast; a focus-only client needs a direct acknowledgement.
async fn update_draft(
    app: &Shared,
    socket: &mut WebSocket,
    scope_key: String,
    update: DraftUpdate,
    direct: bool,
) -> Result<()> {
    match drafts::save(app, scope_key.clone(), update).await {
        Err(e) => {
            send(
                socket,
                json!({"op":"draft.error","scope_key":scope_key,"status":e.0.as_u16()}),
            )
            .await?;
        }
        Ok(d) if direct => {
            let mut v = json!(d);
            v["op"] = json!("draft.changed");
            send(socket, v).await?;
        }
        _ => (),
    }
    Ok(())
}
