//! Focus attachment is a job on the same FIFO as display publication. No
//! snapshot/read race, and no socket I/O holds up the SQLite writer.
use crate::{
    display,
    http::{ApiResult, Shared, require},
    mcp::interactions::{self, FocusRun, PendingRows},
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
use owlagent_protocol::Control;
use rusqlite::Connection;
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    collections::{HashMap, VecDeque},
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context as TaskContext, Poll},
    time::Duration,
};
use tokio::sync::broadcast;
use tokio_stream::{
    Stream, StreamExt, StreamMap,
    wrappers::{BroadcastStream, errors::BroadcastStreamRecvError},
};

pub fn routes() -> Router<Shared> {
    Router::new().route("/realtime/ws", get(upgrade))
}
type Feed = broadcast::Sender<Arc<Value>>;
type Channels = StreamMap<String, FocusFeed>;

enum ChannelKind {
    Focus,
    Guest,
}

struct Detach {
    hub: Arc<LiveThreadHub>,
    id: String,
    kind: ChannelKind,
}

impl Drop for Detach {
    fn drop(&mut self) {
        self.hub.detach(&self.id, &self.kind);
    }
}

struct FocusFeed {
    // Drop the receiver before inspecting the sender's receiver count.
    stream: BroadcastStream<Arc<Value>>,
    _detach: Option<Detach>,
}

impl Stream for FocusFeed {
    type Item = Result<Arc<Value>, BroadcastStreamRecvError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<Option<Self::Item>> {
        Pin::new(&mut self.stream).poll_next(cx)
    }
}

pub(crate) struct GuestFeed {
    receiver: tokio::sync::watch::Receiver<u64>,
    _detach: Detach,
}

impl GuestFeed {
    pub(crate) async fn changed(&mut self) -> Result<(), tokio::sync::watch::error::RecvError> {
        self.receiver.changed().await
    }
}
#[derive(Default)]
struct Summary {
    sequence: u64,
    recent: VecDeque<Arc<Value>>,
}
pub struct LiveThreadHub {
    instance: String,
    pub(crate) drafts: crate::drafts::Rooms,
    summary: Mutex<Summary>,
    global: Feed,
    focus: Mutex<HashMap<String, Feed>>,
    guest: Mutex<HashMap<String, tokio::sync::watch::Sender<u64>>>,
    guest_authority: tokio::sync::watch::Sender<u64>,
    pub(crate) presence: crate::presence::Directory,
    goal_owners: Mutex<HashMap<String, String>>,
}
impl LiveThreadHub {
    pub fn new(instance: String) -> Self {
        Self {
            instance,
            drafts: crate::drafts::Rooms::default(),
            summary: Mutex::default(),
            global: broadcast::channel(256).0,
            focus: Mutex::default(),
            guest: Mutex::default(),
            guest_authority: tokio::sync::watch::channel(0).0,
            presence: crate::presence::Directory::default(),
            goal_owners: Mutex::default(),
        }
    }
    pub(crate) fn counts(&self) -> (usize, usize, usize) {
        let channels = self.focus.lock().unwrap();
        let (focus, subscribers) = (
            channels.len(),
            channels.values().map(Feed::receiver_count).sum(),
        );
        drop(channels);
        (
            focus,
            subscribers,
            self.summary.lock().unwrap().recent.len(),
        )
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
        if matches!(kind, "thread" | "config" | "project") {
            self.guest_authority_changed();
        }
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

    pub fn focus(&self, id: &str, v: Value) {
        self.focus_shared(id, Arc::new(v));
    }
    pub(crate) fn guest_authority_changed(&self) {
        self.guest_authority
            .send_modify(|generation| *generation = generation.wrapping_add(1));
    }
    pub(crate) fn guest_authority(&self) -> tokio::sync::watch::Receiver<u64> {
        self.guest_authority.subscribe()
    }
    pub(crate) fn attach_guest(self: &Arc<Self>, id: &str) -> GuestFeed {
        let receiver = self
            .guest
            .lock()
            .unwrap()
            .entry(id.to_owned())
            .or_insert_with(|| tokio::sync::watch::channel(0).0)
            .subscribe();
        GuestFeed {
            receiver,
            _detach: Detach {
                hub: self.clone(),
                id: id.into(),
                kind: ChannelKind::Guest,
            },
        }
    }

    fn detach(&self, id: &str, kind: &ChannelKind) {
        match kind {
            ChannelKind::Focus => {
                let mut map = self.focus.lock().unwrap();
                if map.get(id).is_some_and(|feed| feed.receiver_count() == 0) {
                    map.remove(id);
                }
            }
            ChannelKind::Guest => {
                let mut map = self.guest.lock().unwrap();
                if map.get(id).is_some_and(|feed| feed.receiver_count() == 0) {
                    map.remove(id);
                }
            }
        }
    }
    pub(crate) fn focus_shared(&self, id: &str, v: Arc<Value>) {
        if let Some(signal) = self.guest.lock().unwrap().get(id) {
            signal.send_modify(|generation| *generation = generation.wrapping_add(1));
        }
        if let Some(feed) = self.focus.lock().unwrap().get(id) {
            let _ = feed.send(v);
        }
    }
    fn attach(self: &Arc<Self>, id: &str) -> FocusFeed {
        let receiver = self
            .focus
            .lock()
            .unwrap()
            .entry(id.into())
            .or_insert_with(|| broadcast::channel(1024).0)
            .subscribe();
        FocusFeed {
            stream: BroadcastStream::new(receiver),
            _detach: Some(Detach {
                hub: self.clone(),
                id: id.into(),
                kind: ChannelKind::Focus,
            }),
        }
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
        (
            out,
            Some(FocusFeed {
                stream: BroadcastStream::new(rx),
                _detach: None,
            }),
        )
    }
    fn snapshot(
        self: &Arc<Self>,
        db: &Connection,
        id: String,
        after: Option<&str>,
    ) -> Result<Option<FocusSnapshot>> {
        let rx = self.attach(&id);
        let thread = threads::sample_visible(db, &id)?;
        let head = display::head(db, &id)?;
        let (run, mark) = head
            .as_ref()
            .map_or(("-", 0), |h| (h.run.as_str(), h.watermark));
        let prefix = format!("{}:{id}:{run}:", self.instance);
        let cursor = format!("{prefix}{mark}");
        let active = interactions::sample_active(db, &id)?;
        let pending = interactions::sample_pending(db, &id)?;
        let (replay, prior) = if let Some(after) = after {
            let Some(n) = after
                .strip_prefix(&prefix)
                .and_then(|n| n.parse::<u64>().ok())
                .filter(|n| *n <= mark)
            else {
                return Ok(None);
            };
            let Some(replay) = display::replay(db, run, n, mark)? else {
                return Ok(None);
            };
            // After its suffix, emit the sampled state for the replayed Run even if a successor is active.
            let prior = if active.as_ref().is_none_or(|active| active.id != run) {
                interactions::sample_focus(db, &id, Some(run))?
            } else {
                None
            };
            (Some(replay), prior)
        } else {
            (None, None)
        };
        let pending_prompt = crate::runs::pending::view(db, &id, &self.instance, true)?;
        Ok(Some(FocusSnapshot {
            id,
            pending_prompt,
            thread,
            head,
            cursor,
            active,
            prior,
            pending,
            replay,
            rx,
        }))
    }
}

struct FocusSnapshot {
    id: String,
    pending_prompt: Option<owlagent_protocol::PendingPrompt>,
    thread: threads::ThreadRow,
    head: Option<display::HeadRow>,
    cursor: String,
    active: Option<FocusRun>,
    prior: Option<FocusRun>,
    pending: PendingRows,
    replay: Option<display::Replay>,
    rx: FocusFeed,
}

impl FocusSnapshot {
    fn decode(self) -> Result<Subscription> {
        let interactions = self.pending.decode()?;
        let approvals = self
            .active
            .as_ref()
            .map(FocusRun::approvals)
            .transpose()?
            .unwrap_or_else(|| json!([]));
        let mut thread = self.thread.decode()?;
        thread.pending_prompt = self.pending_prompt;
        let mut frames = if let Some(replay) = self.replay {
            replay.decode()?
        } else {
            vec![json!({
                "op":"focus.snapshot", "thread":thread,
                "active_run":self.active.as_ref().map(|run| run.view(&self.id)).transpose()?,
                "approval_soft_deadline":self.active.as_ref().and_then(|run| run.approval_soft_deadline),
                "approval_hard_deadline":self.active.as_ref().and_then(|run| run.approval_hard_deadline),
                "pending_approvals":approvals, "pending_interactions":interactions,
                "display":self.head.as_ref().map(display::HeadRow::json).transpose()?,
                "resume_cursor":self.cursor,
            })]
        };
        if let Some(prior) = self.prior {
            frames.push(prior.state(&prior.approvals()?, &interactions));
        }
        if let Some(active) = self.active {
            frames.push(active.state(&approvals, &interactions));
        }
        frames.push(json!({"op":"focus.ready","resume_cursor":self.cursor}));
        Ok((frames, Some(self.rx)))
    }
}

type Subscription = (Vec<Value>, Option<FocusFeed>);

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
    v["channel"] = json!(channel);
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
                        match app
                            .db
                            .barrier(move |db| hub.snapshot(db, id, after.as_deref()))
                            .await
                        {
                            Ok(Some(snapshot)) => {
                                snapshot.decode().unwrap_or_else(|_| reset("focus"))
                            }
                            _ => reset("focus"),
                        }
                    }
                    _ => break,
                };
                for frame in frames {
                    deliver(socket, app, &channel, focus.get(&channel), frame).await?;
                }
                if let Some(rx) = rx {
                    channels.insert(channel, rx);
                } else {
                    focus.remove(&channel);
                }
            }
            Control::Unsubscribe { channel } => {
                channels.remove(&channel);
                focus.remove(&channel);
            }
            Control::Pong { .. } => (),
            Control::Auth { api_key } if first && app.auth.matches(&api_key) => (),
            Control::Auth { .. } => break,
        }
        first = false;
    }
    Ok(())
}

#[tokio::test]
async fn drops_last_focus_and_guest_subscription_immediately() {
    let hub = Arc::new(LiveThreadHub::new("test".into()));
    let first = hub.attach("thread");
    let second = hub.attach("thread");
    let guest = hub.attach_guest("thread");
    drop(first);
    assert_eq!(hub.focus.lock().unwrap()["thread"].receiver_count(), 1);
    drop(second);
    drop(guest);
    assert!(hub.focus.lock().unwrap().is_empty());
    assert!(hub.guest.lock().unwrap().is_empty());
}
