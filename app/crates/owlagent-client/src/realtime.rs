//! One ordered socket owner per attachment. The UI may cancel any pending receive:
//! subscription writes and cursor advancement live in the owner, not in `recv`.
use super::Client;
use anyhow::{Context, Result, bail};
use futures_util::{SinkExt, StreamExt};
use owlagent_protocol::{Control, Frame, Position};
use std::time::Duration;
use tokio::{
    net::TcpStream,
    sync::{mpsc, oneshot, watch},
    task::JoinHandle,
    time::{sleep, timeout},
};
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream, connect_async,
    tungstenite::{Message, client::IntoClientRequest},
};

type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;
type Events = mpsc::Sender<Result<Frame>>;

pub struct RealtimeSession {
    commands: mpsc::UnboundedSender<Command>,
    frames: mpsc::Receiver<Result<Frame>>,
    close: oneshot::Sender<()>,
    reconnecting: watch::Receiver<bool>,
    task: JoinHandle<()>,
    generation: u64,
    channel: String,
}

enum Command {
    Focus(String, Option<String>),
}

async fn connect(client: &Client, goal: Option<(&str, &str)>) -> Result<Socket> {
    connect_path(client, &["realtime", "ws"], goal).await
}

async fn connect_path(
    client: &Client,
    path: &[&str],
    goal: Option<(&str, &str)>,
) -> Result<Socket> {
    let target = client.target.borrow().clone();
    let mut url = reqwest::Url::parse(&target.url.replacen("http", "ws", 1))?;
    url.path_segments_mut()
        .map_err(|()| anyhow::anyhow!("invalid daemon origin"))?
        .pop_if_empty()
        .extend(["api", "v1"])
        .extend(path.iter().copied());
    if let Some((thread, _)) = goal {
        url.query_pairs_mut().append_pair("goal_thread", thread);
    }
    let mut request = url.as_str().into_client_request()?;
    if let Some((_, root)) = goal {
        request
            .headers_mut()
            .insert(owlagent_protocol::RUN_RESERVATION_HEADER, root.parse()?);
    }
    if target.key.is_empty() {
        request.headers_mut().insert("Origin", target.url.parse()?);
    } else {
        request
            .headers_mut()
            .insert("Authorization", format!("Bearer {}", target.key).parse()?);
    }
    Ok(timeout(Duration::from_secs(5), connect_async(request))
        .await??
        .0)
}

/// Dedicated authenticated draft transport. CRDT semantics belong to the caller.
pub struct DraftSocket(Socket);

pub enum DraftMessage {
    Binary(Vec<u8>),
    Control(owlagent_protocol::draft::DraftFrame),
}

impl DraftSocket {
    /// # Errors
    /// Returns an I/O error or an invalid server control frame.
    pub async fn recv(&mut self) -> Result<DraftMessage> {
        loop {
            match self.0.next().await.transpose()? {
                Some(Message::Binary(bytes)) => return Ok(DraftMessage::Binary(bytes.into())),
                Some(Message::Text(text)) => {
                    return Ok(DraftMessage::Control(serde_json::from_str(&text)?));
                }
                Some(Message::Close(_)) | None => bail!("draft disconnected"),
                Some(Message::Ping(_)) => self.0.flush().await?,
                _ => (),
            }
        }
    }

    /// # Errors
    /// Returns an I/O error or a write timeout.
    pub async fn send(&mut self, bytes: Vec<u8>) -> Result<()> {
        timeout(
            Duration::from_secs(1),
            self.0.send(Message::Binary(bytes.into())),
        )
        .await??;
        Ok(())
    }
}

impl Client {
    /// Opens a draft through the same verified target as the realtime connection.
    /// # Errors
    /// Returns a handshake or authentication failure.
    pub async fn draft_socket(&self, scope: &str) -> Result<DraftSocket> {
        Ok(DraftSocket(
            connect_path(self, &["ws", "drafts", scope], None).await?,
        ))
    }

    /// Opens summary first. Fetch project, thread and run lists on `SummaryOpen`.
    /// # Errors
    /// Returns the WebSocket handshake or authentication failure.
    pub async fn realtime(&self) -> Result<RealtimeSession> {
        self.open_realtime(None).await
    }

    /// Reserves Goal ownership for this Focus connection. A disconnect ends the lease.
    /// # Errors
    /// Returns the WebSocket handshake or authentication failure.
    pub async fn realtime_for_goal(&self, thread: &str, root: &str) -> Result<RealtimeSession> {
        self.open_realtime(Some((thread, root))).await
    }

    async fn open_realtime(&self, goal: Option<(&str, &str)>) -> Result<RealtimeSession> {
        let mut socket = connect(self, goal).await?;
        let reconnect = goal.is_none();
        let (tx, frames) = mpsc::channel(256);
        let (commands, rx) = mpsc::unbounded_channel();
        let (close, shutdown) = oneshot::channel();
        let (state, reconnecting) = watch::channel(false);
        let client = self.clone();
        let task = tokio::spawn(async move {
            tokio::select! {
                _ = shutdown => (),
                result = drive(&client,&mut socket,rx,&tx,&state,reconnect) => if let Err(error)=result { let _ = tx.send(Err(error)).await; },
            }
            let _ = timeout(Duration::from_secs(1), socket.close(None)).await;
        });
        Ok(RealtimeSession {
            commands,
            reconnecting,
            frames,
            close,
            task,
            generation: 0,
            channel: String::new(),
        })
    }
}

impl RealtimeSession {
    #[must_use]
    pub fn reconnecting(&self) -> watch::Receiver<bool> {
        self.reconnecting.clone()
    }
    /// Switches the focused subscription without waiting for a round trip. A new
    /// channel name fences already-buffered frames, including A → B → A switches.
    /// # Errors
    /// Returns an error if the connection owner has stopped.
    pub fn focus(&mut self, thread_id: Option<&str>) -> Result<()> {
        self.generation += 1;
        self.channel = format!("focus-{}", self.generation);
        self.commands
            .send(Command::Focus(
                self.channel.clone(),
                thread_id.map(str::to_owned),
            ))
            .map_err(|_| anyhow::anyhow!("realtime closed"))
    }
    /// # Errors
    /// Reports protocol errors and exhausted reconnects.
    pub async fn recv(&mut self) -> Result<Frame> {
        loop {
            let frame = self.frames.recv().await.context("realtime closed")??;
            match &frame {
                Frame::Snapshot { channel, .. }
                | Frame::Ready { channel, .. }
                | Frame::Event { channel, .. }
                | Frame::ApprovalState { channel, .. }
                | Frame::Reset { channel, .. }
                    if channel != &self.channel => {}
                _ => return Ok(frame),
            }
        }
    }
    pub async fn shutdown(self) {
        let _ = self.close.send(());
        drop(self.frames);
        let _ = self.task.await;
    }
}

#[derive(Default)]
struct Subscriptions {
    summary: Option<String>,
    focus: Option<(String, String)>,
    cursor: Option<String>,
    resetting: bool,
}
impl Subscriptions {
    async fn subscribe(&self, socket: &mut Socket, summary: bool) -> Result<()> {
        let (channel, thread_id, after) = if summary {
            ("summary".into(), None, self.summary.clone())
        } else if let Some((channel, id)) = &self.focus {
            (channel.clone(), Some(id.clone()), self.cursor.clone())
        } else {
            return Ok(());
        };
        send(
            socket,
            Control::Subscribe {
                channel,
                stream: if summary { "summary" } else { "focus" }.into(),
                thread_id,
                after,
            },
        )
        .await
    }
    async fn command(&mut self, socket: &mut Socket, command: Command) -> Result<()> {
        match command {
            Command::Focus(channel, id) => {
                let old = self.focus.take();
                self.focus = id.map(|id| (channel, id));
                self.cursor = None;
                self.resetting = false;
                if let Some((channel, _)) = old {
                    send(socket, Control::Unsubscribe { channel }).await?;
                }
                self.subscribe(socket, false).await
            }
        }
    }
    async fn receive(&mut self, socket: &mut Socket, events: &Events, frame: Frame) -> Result<()> {
        let focus = self.focus.as_ref().map(|(key, _)| key);
        match &frame {
            Frame::Invalidation { cursor, .. } | Frame::SummaryOpen { cursor, .. } => {
                self.summary = Some(cursor.clone());
            }
            Frame::SummaryReset { .. } => {
                self.summary = None;
                self.subscribe(socket, true).await?;
            }
            Frame::Ready {
                channel,
                resume_cursor,
            }
            | Frame::Snapshot {
                channel,
                resume_cursor,
                ..
            }
            | Frame::Event {
                channel,
                position: Position::Durable(_),
                resume_cursor,
                ..
            } if Some(channel) == focus => {
                self.cursor = Some(resume_cursor.clone());
                self.resetting = false;
            }
            Frame::Reset { channel, reason } if Some(channel) == focus && reason == "lagged" => {
                // The broadcast fell behind; the durable journal may still cover the gap.
                self.subscribe(socket, false).await?;
                return Ok(());
            }
            Frame::Reset { channel, .. } if Some(channel) == focus => {
                self.cursor = None;
                if self.resetting {
                    // A deleted thread cannot be snapshotted. Keep summary and the socket alive.
                    self.focus = None;
                } else {
                    self.resetting = true;
                    self.subscribe(socket, false).await?;
                }
            }
            _ => (),
        }
        events.send(Ok(frame)).await.context("realtime closed")
    }
}

async fn send(socket: &mut Socket, control: Control) -> Result<()> {
    timeout(
        Duration::from_secs(5),
        socket.send(Message::Text(serde_json::to_string(&control)?.into())),
    )
    .await??;
    Ok(())
}

async fn drive(
    client: &Client,
    socket: &mut Socket,
    mut commands: mpsc::UnboundedReceiver<Command>,
    events: &Events,
    state: &watch::Sender<bool>,
    allow_reconnect: bool,
) -> Result<()> {
    let mut streams = Subscriptions::default();
    streams.subscribe(socket, true).await?;
    loop {
        tokio::select! {
            command=commands.recv()=>match command {
                Some(command @ Command::Focus(..))=> {
                    if streams.command(socket,command).await.is_ok() {continue;}
                },
                None=>return Ok(()),
            },
            message=socket.next()=> match message {
                Some(Ok(Message::Text(text)))=>{
                    let frame = serde_json::from_str(&text)?;
                    if streams.receive(socket,events,frame).await.is_ok() {continue;}
                },
                Some(Ok(Message::Close(_))|Err(_))|None=> (),
                Some(Ok(Message::Binary(_)))=>bail!("unexpected binary realtime frame"),
                _=>continue,
            }
        }
        anyhow::ensure!(allow_reconnect, "Goal focus disconnected");
        state.send_replace(true);
        *socket = reconnect(client, &streams).await?;
        state.send_replace(false);
    }
}

async fn reconnect(client: &Client, streams: &Subscriptions) -> Result<Socket> {
    for delay in [100, 250, 500, 1000, 2000] {
        sleep(Duration::from_millis(delay)).await;
        let next = if let Some(path) = &client.runtime {
            let Ok(Some(next)) = Client::probe(path).await else {
                continue;
            };
            super::needs_restart(&next.status, true)?;
            next
        } else {
            client.clone()
        };
        if let Ok(mut socket) = connect(&next, None).await
            && streams.subscribe(&mut socket, true).await.is_ok()
            && streams.subscribe(&mut socket, false).await.is_ok()
        {
            if client.runtime.is_some() {
                client.target.send_replace(next.target.borrow().clone());
            }
            return Ok(socket);
        }
    }
    bail!("unable to reconnect to daemon")
}

#[tokio::test]
async fn focus_lag_reuses_the_last_durable_cursor() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let (client, server) = tokio::join!(connect_async(url), async {
        let (tcp, _) = listener.accept().await.unwrap();
        tokio_tungstenite::accept_async(tcp).await.unwrap()
    });
    let (mut socket, _) = client.unwrap();
    let mut peer = server;
    let (events, mut visible) = mpsc::channel(8);
    let mut sub = Subscriptions {
        focus: Some(("focus".into(), "thread_example".into())),
        ..Subscriptions::default()
    };
    let frame = |position, cursor: &str| Frame::Event {
        channel: "focus".into(),
        run_id: "run_example".into(),
        position,
        event: serde_json::Value::Null,
        patch: None,
        resume_cursor: cursor.into(),
    };
    sub.receive(
        &mut socket,
        &events,
        frame(Position::Durable(7), "last-durable"),
    )
    .await
    .unwrap();
    sub.receive(
        &mut socket,
        &events,
        frame(Position::Transient, "observed-only"),
    )
    .await
    .unwrap();
    sub.receive(
        &mut socket,
        &events,
        Frame::Reset {
            channel: "focus".into(),
            reason: "lagged".into(),
        },
    )
    .await
    .unwrap();
    let request = timeout(Duration::from_secs(5), peer.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let request: serde_json::Value = serde_json::from_str(request.to_text().unwrap()).unwrap();
    assert_eq!(request["after"], "last-durable");
    assert_eq!(request["thread_id"], "thread_example");
    assert!(matches!(
        visible.try_recv().unwrap().unwrap(),
        Frame::Event {
            position: Position::Durable(7),
            ..
        }
    ));
    assert!(matches!(
        visible.try_recv().unwrap().unwrap(),
        Frame::Event {
            position: Position::Transient,
            ..
        }
    ));
    assert!(
        visible.try_recv().is_err(),
        "recoverable lag must not reset consumers"
    );
    sub.receive(
        &mut socket,
        &events,
        frame(Position::Durable(8), "replayed"),
    )
    .await
    .unwrap();
    assert!(matches!(
        visible.try_recv().unwrap().unwrap(),
        Frame::Event {
            position: Position::Durable(8),
            ..
        }
    ));
    assert_eq!(sub.cursor.as_deref(), Some("replayed"));
}
