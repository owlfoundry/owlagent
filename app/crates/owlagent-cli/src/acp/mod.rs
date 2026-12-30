//! ACP v1 stdio frontend. The daemon owns execution, storage and all side effects.
mod input;
mod observe;
mod session;
mod turn;

use owlagent_client::{Client, RealtimeSession};
use owlagent_protocol::Frame;
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    io::{self, BufRead, BufReader, Read, Write},
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::{mpsc, oneshot};
use tokio_util::sync::CancellationToken;

const MAX_FRAME: usize = 32 * 1024 * 1024;
const CANCELED: i64 = -32800;

type Rpc<T = Value> = Result<T, Error>;

#[derive(Debug)]
struct Error(i64, &'static str);
impl Error {
    fn invalid(message: &'static str) -> Self {
        Self(-32602, message)
    }
    fn busy() -> Self {
        Self(-32600, "Session is busy")
    }
    fn missing() -> Self {
        Self(-32002, "Session is not available")
    }
    fn output_lost() -> Self {
        Self(
            -32603,
            "Daemon output ended before the turn could be observed",
        )
    }
}
impl From<anyhow::Error> for Error {
    fn from(error: anyhow::Error) -> Self {
        if let Some(code) = error
            .downcast_ref::<reqwest::Error>()
            .and_then(reqwest::Error::status)
        {
            return match code.as_u16() {
                400 | 413 | 422 => {
                    Self::invalid("Daemon rejected the requested input or configuration")
                }
                401 => Self(-32000, "Authentication required"),
                404 => Self::missing(),
                409 => Self(
                    -32600,
                    "Daemon state changed or the operation is unavailable",
                ),
                _ => Self(-32603, "Daemon request failed"),
            };
        }
        Self(-32603, "Daemon transport or response failed")
    }
}

#[derive(Clone, Copy, Default)]
struct Capabilities {
    form: bool,
    url: bool,
    notices: bool,
}

type Callbacks = Arc<Mutex<HashMap<String, oneshot::Sender<Value>>>>;

#[derive(Clone)]
struct Wire {
    out: mpsc::Sender<Value>,
    callbacks: Callbacks,
    disconnected: CancellationToken,
    controls: Arc<Mutex<HashMap<String, turn::Cancellation>>>,
}

impl Wire {
    async fn reply(&self, id: &Value, result: Rpc) -> Rpc<()> {
        self.send_wait(reply_frame(id, result)).await
    }
    async fn update(&self, session: &str, update: Value) -> Rpc<()> {
        self.send_wait(update_frame(session, update)).await
    }
    async fn send_wait(&self, frame: Value) -> Rpc<()> {
        tokio::select! {
            biased;
            () = self.disconnected.cancelled() => Err(Error::output_lost()),
            result = self.out.send(frame) => result.map_err(|_| Error::output_lost()),
        }
    }
    fn cancel_inbound(&self, method: &str, params: &Value) {
        let controls = self.controls.lock().unwrap();
        if matches!(method, "session/cancel" | "session/close") {
            if let Some(turn) = params["sessionId"].as_str().and_then(|id| controls.get(id)) {
                turn.cancel(false);
            }
        } else if method == "$/cancel_request"
            && let Some(id) = params
                .get("requestId")
                .filter(|id| id.is_string() || id.is_number())
        {
            for turn in controls.values().filter(|turn| &turn.request == id) {
                turn.cancel(true);
            }
        }
    }
    fn respond(&self, frame: Value) {
        if let Some(id) = frame["id"].as_str()
            && let Some(tx) = self.callbacks.lock().unwrap().remove(id)
        {
            let _ = tx.send(frame);
        }
    }
    async fn callback(
        &self,
        method: &str,
        params: Value,
        cancel: &CancellationToken,
        abandoned: &Mutex<Vec<String>>,
    ) -> Option<Value> {
        if cancel.is_cancelled() || self.disconnected.is_cancelled() {
            return None;
        }
        let id = format!("owl-{}", uuid::Uuid::new_v4());
        let (tx, rx) = oneshot::channel();
        self.callbacks.lock().unwrap().insert(id.clone(), tx);
        let frame = json!({"jsonrpc":"2.0", "id":id, "method":method, "params":params});
        let sent = tokio::select! {
            biased;
            () = cancel.cancelled() => false,
            result = self.send_wait(frame) => result.is_ok(),
        };
        let reply = if sent {
            tokio::select! {
                biased;
                () = cancel.cancelled() => None,
                () = self.disconnected.cancelled() => None,
                result = tokio::time::timeout(Duration::from_mins(5), rx) => result.ok().and_then(Result::ok),
            }
        } else {
            None
        };
        if self.callbacks.lock().unwrap().remove(&id).is_some() && sent {
            // The turn sends notices after daemon settlement: a blocked stdout
            // must not delay cancellation of the actual Run.
            abandoned.lock().unwrap().push(id);
        }
        reply.and_then(|frame| frame.get("result").cloned())
    }
}

fn update_frame(session: &str, update: Value) -> Value {
    let mut frame =
        json!({"jsonrpc":"2.0", "method":"session/update", "params":{"sessionId":session}});
    frame["params"]["update"] = update;
    frame
}

fn reply_frame(id: &Value, result: Rpc) -> Value {
    match result {
        Ok(result) => json!({"jsonrpc":"2.0", "id":id, "result":result}),
        Err(Error(code, message)) => {
            json!({"jsonrpc":"2.0", "id":id, "error":{"code":code, "message":message}})
        }
    }
}

fn valid_frame(frame: &Value) -> bool {
    frame.is_object()
        && frame["jsonrpc"] == "2.0"
        && frame
            .get("id")
            .is_none_or(|id| id.is_string() || id.is_i64() || id.is_u64() || id.is_null())
}

struct Service {
    ancestry: Vec<String>,
    client: Client,
    agent: Option<String>,
    unattended: bool,
    wire: Wire,
    initialized: bool,
    caps: Capabilities,
    sessions: HashMap<String, session::Session>,
    turns: HashMap<String, turn::Active>,
    notices: Option<RealtimeSession>,
    after_reply: Vec<(String, Value)>,
}

/// Real stdio pipes may block indefinitely (including Windows pipes). Detached
/// I/O threads keep transport shutdown out of Tokio's blocking-task join path.
fn stdio() -> (mpsc::Receiver<Result<Value, serde_json::Error>>, Wire) {
    let (send, recv) = mpsc::channel(64);
    let (overload, mut rejects) = mpsc::channel(256);
    let (out, mut frames) = mpsc::channel(256);
    let wire = Wire {
        out,
        disconnected: CancellationToken::new(),
        callbacks: Callbacks::default(),
        controls: Arc::default(),
    };
    let reject_wire = wire.clone();
    tokio::spawn(async move {
        while let Some(frame) = rejects.recv().await {
            if reject_wire.send_wait(frame).await.is_err() {
                break;
            }
        }
    });
    let in_wire = wire.clone();
    std::thread::spawn(move || {
        let mut stdin = BufReader::new(io::stdin().lock());
        loop {
            let mut line = Vec::new();
            match (&mut stdin)
                .take(MAX_FRAME as u64 + 1)
                .read_until(b'\n', &mut line)
            {
                Ok(n) if n > 0 && n <= MAX_FRAME && line.ends_with(b"\n") => {
                    let frame: Result<Value, _> = serde_json::from_slice(&line);
                    if let Ok(frame) = &frame
                        && valid_frame(frame)
                    {
                        if let Some(method) = frame["method"].as_str() {
                            // Latch controls at receipt even when the session dispatcher is
                            // awaiting a peer, replaying, or settling another Thread.
                            if method != "session/close" || frame.get("id").is_some() {
                                in_wire.cancel_inbound(method, &frame["params"]);
                            }
                        } else if frame.get("result").is_some() ^ frame.get("error").is_some() {
                            in_wire.respond(frame.clone());
                            continue;
                        }
                    }
                    match send.try_send(frame) {
                        Ok(()) => (),
                        Err(mpsc::error::TrySendError::Closed(_)) => break,
                        Err(mpsc::error::TrySendError::Full(Ok(frame))) => {
                            if let Some(id) = frame.get("id") {
                                let result = if matches!(
                                    frame["method"].as_str(),
                                    Some("session/cancel" | "$/cancel_request")
                                ) {
                                    Ok(json!({}))
                                } else {
                                    Err(Error::busy())
                                };
                                // Isolate overload replies from the control reader. If
                                // the peer fills both queues without reading responses,
                                // preserve controls instead of blocking stdin on stdout.
                                let _ = overload.try_send(reply_frame(id, result));
                            }
                        }
                        Err(mpsc::error::TrySendError::Full(Err(_))) => {
                            let _ = overload.try_send(reply_frame(
                                &Value::Null,
                                Err(Error(-32700, "Parse error")),
                            ));
                        }
                    }
                }
                _ => break,
            }
        }
        in_wire.disconnected.cancel();
    });
    let lost = wire.disconnected.clone();
    std::thread::spawn(move || {
        let mut stdout = io::stdout().lock();
        while let Some(frame) = frames.blocking_recv() {
            let result = serde_json::to_writer(&mut stdout, &frame).and_then(|()| {
                stdout
                    .write_all(b"\n")
                    .and_then(|()| stdout.flush())
                    .map_err(serde_json::Error::io)
            });
            if result.is_err() {
                break;
            }
        }
        lost.cancel();
    });
    (recv, wire)
}

pub async fn serve(client: Client, agent: Option<String>, unattended: bool) -> anyhow::Result<()> {
    let (mut input, wire) = stdio();
    let mut service = Service {
        client,
        ancestry: owlagent_server::acp_scope::connection_chain()?,
        agent,
        unattended,
        wire: wire.clone(),
        initialized: false,
        caps: Capabilities::default(),
        sessions: HashMap::new(),
        turns: HashMap::new(),
        notices: None,
        after_reply: Vec::new(),
    };
    loop {
        let line = tokio::select! {
            biased;
            () = wire.disconnected.cancelled() => break,
            _ = tokio::signal::ctrl_c() => break,
            line = input.recv() => { let Some(line) = line else { break }; line },
            frame = async { service.notices.as_mut().unwrap().recv_terminal().await }, if service.notices.is_some() => {
                if let Ok(frame) = frame { service.background(frame).await; }
                else if let Some(ws) = service.notices.take() { ws.shutdown().await; }
                continue;
            }
        };
        service.turns.retain(|_, turn| !turn.finished());
        let Ok(frame) = line else {
            let _ = wire
                .reply(&Value::Null, Err(Error(-32700, "Parse error")))
                .await;
            continue;
        };
        if service.receive(frame).await.is_err() {
            break;
        }
    }
    wire.disconnected.cancel();
    for (_, turn) in service.turns.drain() {
        turn.join().await;
    }
    if let Some(ws) = service.notices {
        ws.shutdown().await;
    }
    Ok(())
}

impl Service {
    async fn receive(&mut self, frame: Value) -> Rpc<()> {
        let request = frame.get("id").cloned();
        if !valid_frame(&frame) {
            return self
                .wire
                .reply(&Value::Null, Err(Error(-32600, "Invalid request")))
                .await;
        }
        let Some(method) = frame["method"].as_str() else {
            if frame.get("result").is_some() ^ frame.get("error").is_some() {
                self.wire.respond(frame);
                return Ok(());
            }
            return self
                .wire
                .reply(
                    &request.unwrap_or_default(),
                    Err(Error(-32600, "Invalid request")),
                )
                .await;
        };
        let params = &frame["params"];
        if matches!(method, "session/cancel" | "$/cancel_request") {
            self.wire.cancel_inbound(method, params);
            return if let Some(id) = request {
                self.wire.reply(&id, Ok(json!({}))).await
            } else {
                Ok(())
            };
        }
        let Some(id) = request else { return Ok(()) };
        if self.turns.values().any(|turn| turn.request() == &id) {
            return self
                .wire
                .reply(&id, Err(Error(-32600, "Duplicate active request ID")))
                .await;
        }
        if method == "session/prompt" && self.initialized {
            match turn::start(self, &id, params).await {
                Ok(()) => return Ok(()),
                Err(error) => return self.wire.reply(&id, Err(error)).await,
            }
        }
        let result = self.dispatch(method, params).await;
        self.wire.reply(&id, result).await?;
        for (thread, update) in self.after_reply.drain(..) {
            self.wire.update(&thread, update).await?;
        }
        Ok(())
    }

    async fn initialize(&mut self, params: &Value) -> Rpc {
        if self.initialized {
            return Err(Error(-32600, "Already initialized"));
        }
        if params["protocolVersion"].as_u64().is_none() {
            return Err(Error::invalid("Missing protocolVersion"));
        }
        let caps = &params["clientCapabilities"];
        self.caps = Capabilities {
            form: !self.unattended && caps["elicitation"]["form"].is_object(),
            url: !self.unattended && caps["elicitation"]["url"].is_object(),
            notices: enabled(&caps["session"]["notices"]),
        };
        if self.caps.notices {
            self.notices = Some(self.client.realtime().await?);
        }
        self.initialized = true;
        Ok(
            json!({"protocolVersion":1, "agentInfo":{"name":"owlagent", "version":env!("CARGO_PKG_VERSION")},
            "authMethods":[], "agentCapabilities":{"loadSession":true,"auth":{"status":{}},
                "promptCapabilities":{"image":true,"embeddedContext":true},
                "sessionCapabilities":{"list":{},"fork":{},"resume":{},"close":{},"delete":{},"archive":{},"status":{},"title":{},"additionalDirectories":{},"systemPrompt":{}}},
            "_meta":{"steering":{"supported":true},"owlagent":{"steering":true,"orderedPromptBoundary":true,"unattended":self.unattended}}}),
        )
    }

    async fn background(&mut self, frame: Frame) {
        let Frame::Invalidation { id, kind, .. } = frame else {
            return;
        };
        if !matches!(kind.as_str(), "thread" | "run" | "mailbox") {
            return;
        }
        let Some(session) = self.sessions.get_mut(&id) else {
            return;
        };
        if let Ok(thread) = self.client.thread(&id).await {
            let count = thread.pending_mailbox_count;
            if count != session.pending && count > 0 {
                let _ = self.wire.update(&id, json!({"sessionUpdate":"notice","level":"info","message":"Background results will be included in your next prompt."})).await;
            }
            session.pending = count;
        }
    }
}

fn enabled(value: &Value) -> bool {
    value == true || value.is_object()
}

#[tokio::test]
async fn reply_backpressure_does_not_disconnect() {
    let (out, mut frames) = mpsc::channel(1);
    let wire = Wire {
        out,
        callbacks: Callbacks::default(),
        controls: Arc::default(),
        disconnected: CancellationToken::new(),
    };
    wire.reply(&json!(1), Ok(json!({}))).await.unwrap();
    let id = json!(2);
    let reply = wire.reply(&id, Ok(json!({})));
    tokio::pin!(reply);
    assert!(futures_util::poll!(&mut reply).is_pending());
    assert!(!wire.disconnected.is_cancelled());
    assert_eq!(frames.recv().await.unwrap()["id"], 1);
    reply.await.unwrap();
    assert_eq!(frames.recv().await.unwrap()["id"], 2);
}
