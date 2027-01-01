//! One CDP stream per browser. The SDK uses ordinary IDs; the Host viewer owns
//! the high range and cannot inject raw CDP commands from a browser client.
use super::{
    Arc, AsyncMutex, BoxFuture, BrowserError, CancellationToken, CdpSendPermit, Mutex, Value, json,
};
use owlagent::harness::browser::{BrowserSource, CdpTransport};
use std::{
    collections::{HashMap, HashSet},
    sync::atomic::{AtomicBool, AtomicU64, Ordering},
    time::Duration,
};
use tokio::sync::{OnceCell, mpsc, oneshot, watch};

// Chromium's CDP parser accepts only signed 32-bit request IDs.
const VIEWER_IDS: u64 = 1 << 30;
const LAST_VIEWER_ID: u64 = i32::MAX as u64;
const DEADLINE: Duration = Duration::from_secs(10);

pub(super) trait Wire: Send + Sync {
    fn send(
        &self,
        text: String,
        permit: Option<CdpSendPermit>,
    ) -> BoxFuture<'_, Result<(), BrowserError>>;
    fn recv(&self) -> BoxFuture<'_, Result<Option<String>, BrowserError>>;
    fn close(&self) -> BoxFuture<'_, ()>;
}

pub(super) type Factory =
    dyn Fn() -> BoxFuture<'static, Result<Arc<dyn Wire>, BrowserError>> + Send + Sync;

pub(super) struct Source {
    create: Arc<Factory>,
    channel: OnceCell<Arc<Channel>>,
    failed: AtomicBool,
    stop: CancellationToken,
}

impl Source {
    pub(super) fn new(create: Arc<Factory>, stop: CancellationToken) -> Arc<Self> {
        Arc::new(Self {
            create,
            channel: OnceCell::new(),
            failed: AtomicBool::new(false),
            stop,
        })
    }

    pub(super) async fn channel(&self) -> Result<Arc<Channel>, BrowserError> {
        let channel = self
            .channel
            .get_or_try_init(|| async {
                let wire = tokio::select! {
                    biased;
                    () = self.stop.cancelled() => return Err(disconnected()),
                    result = (self.create)() => result?,
                };
                Ok(Channel::spawn(wire, self.stop.child_token()))
            })
            .await?;
        if channel.stop.is_cancelled() {
            return Err(disconnected());
        }
        Ok(channel.clone())
    }

    pub(super) fn gone(&self) -> bool {
        self.stop.is_cancelled()
            || self.failed.load(Ordering::Acquire)
            || self
                .channel
                .get()
                .is_some_and(|channel| channel.stop.is_cancelled())
    }

    pub(super) fn retire(&self) {
        self.stop.cancel();
    }
}

impl BrowserSource for Source {
    fn ensure_ready(&self) -> BoxFuture<'_, Result<Arc<dyn CdpTransport>, BrowserError>> {
        Box::pin(async move {
            let channel = self
                .channel()
                .await
                .inspect_err(|_| self.failed.store(true, Ordering::Release))?;
            channel.sdk_ready.store(true, Ordering::Release);
            Ok(channel as Arc<dyn CdpTransport>)
        })
    }
}

#[derive(Clone)]
pub(super) struct Frame {
    pub session: String,
    pub data: axum::body::Bytes,
    pub width: u64,
    pub height: u64,
}

pub(super) struct Channel {
    wire: Arc<dyn Wire>,
    pending: Mutex<HashMap<u64, oneshot::Sender<Value>>>,
    viewer_sessions: Mutex<HashSet<String>>,
    next: AtomicU64,
    sdk_ready: AtomicBool,
    sdk_rx: AsyncMutex<mpsc::Receiver<String>>,
    pub frames: watch::Sender<Option<Frame>>,
    pub stop: CancellationToken,
}

impl Channel {
    fn spawn(wire: Arc<dyn Wire>, stop: CancellationToken) -> Arc<Self> {
        let (tx, rx) = mpsc::channel(1024);
        let (frames, _) = watch::channel(None);
        let channel = Arc::new(Self {
            wire: wire.clone(),
            pending: Mutex::default(),
            viewer_sessions: Mutex::default(),
            next: AtomicU64::new(VIEWER_IDS),
            sdk_ready: AtomicBool::new(false),
            sdk_rx: AsyncMutex::new(rx),
            frames,
            stop: stop.clone(),
        });
        let owner = Arc::downgrade(&channel);
        tokio::spawn(async move {
            loop {
                let message = tokio::select! {
                    () = stop.cancelled() => break,
                    message = wire.recv() => match message { Ok(Some(message)) => message, _ => break },
                };
                let Some(channel) = owner.upgrade() else {
                    break;
                };
                if message.len() > 16 * 1024 * 1024 || !channel.dispatch(message, &tx).await {
                    break;
                }
            }
            stop.cancel();
            if let Some(channel) = owner.upgrade() {
                channel.frames.send_replace(None);
                channel.pending.lock().unwrap().clear();
            }
            wire.close().await;
        });
        channel
    }

    async fn dispatch(self: &Arc<Self>, message: String, sdk: &mpsc::Sender<String>) -> bool {
        let Ok(value) = serde_json::from_str::<Value>(&message) else {
            return false;
        };
        if let Some(id) = value["id"].as_u64().filter(|id| *id >= VIEWER_IDS) {
            if let Some(waiter) = self.pending.lock().unwrap().remove(&id) {
                let _ = waiter.send(value);
            }
            return true;
        }
        if value["method"] == "Page.screencastFrame"
            && let Some(session) = value["sessionId"]
                .as_str()
                .filter(|session| self.viewer_sessions.lock().unwrap().contains(*session))
        {
            self.frame(&value["params"], session.to_owned());
            return true;
        }
        if value["sessionId"]
            .as_str()
            .or_else(|| value["params"]["sessionId"].as_str())
            .is_some_and(|session| self.viewer_sessions.lock().unwrap().contains(session))
        {
            return true;
        }
        if !self.sdk_ready.load(Ordering::Acquire) {
            return true;
        }
        tokio::select! {
            biased;
            () = self.stop.cancelled() => false,
            result = sdk.send(message) => result.is_ok(),
        }
    }

    fn frame(self: &Arc<Self>, params: &Value, session: String) {
        use base64::{Engine, engine::general_purpose::STANDARD};
        if let Some(data) = params["data"]
            .as_str()
            .filter(|encoded| encoded.len() <= 3 * 1024 * 1024)
            && let Ok(decoded) = STANDARD.decode(data)
            && decoded.starts_with(&[0xff, 0xd8, 0xff])
        {
            let dimensions = &params["metadata"];
            let dimension = |key: &str| {
                let n = dimensions[key].as_f64()?.round();
                #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
                (1.0..=32_768.0).contains(&n).then_some(n as u64)
            };
            if let Some((width, height)) = dimension("deviceWidth").zip(dimension("deviceHeight")) {
                self.frames.send_replace(Some(Frame {
                    session: session.clone(),
                    data: decoded.into(),
                    width,
                    height,
                }));
            }
        }
        if let Some(id) = params["sessionId"].as_u64() {
            let this = self.clone();
            tokio::spawn(async move {
                if let Ok(text) = this.request(
                    "Page.screencastFrameAck",
                    &json!({"sessionId":id}),
                    Some(&session),
                    this.next.fetch_add(1, Ordering::Relaxed),
                ) {
                    let _ = tokio::time::timeout(DEADLINE, this.wire.send(text, None)).await;
                }
            });
        }
    }

    fn request(
        &self,
        method: &str,
        params: &Value,
        session: Option<&str>,
        id: u64,
    ) -> Result<String, BrowserError> {
        if self.stop.is_cancelled() {
            return Err(disconnected());
        }
        if id > LAST_VIEWER_ID {
            return Err(BrowserError::refused("viewer_command_ids_exhausted"));
        }
        let mut value = json!({"id":id,"method":method,"params":params});
        if let Some(session) = session {
            value["sessionId"] = json!(session);
        }
        Ok(value.to_string())
    }

    pub async fn call(
        &self,
        method: &str,
        params: Value,
        session: Option<&str>,
    ) -> Result<Value, BrowserError> {
        let id = self.next.fetch_add(1, Ordering::Relaxed);
        let text = self.request(method, &params, session, id)?;
        let (tx, rx) = oneshot::channel();
        {
            let mut pending = self.pending.lock().unwrap();
            if pending.len() >= 32 {
                return Err(BrowserError::refused("viewer_busy"));
            }
            pending.insert(id, tx);
        }
        let _pending = Pending {
            id,
            commands: &self.pending,
        };
        let value = tokio::time::timeout(DEADLINE, async {
            self.wire.send(text, None).await?;
            rx.await.map_err(|_| disconnected())
        })
        .await
        .map_err(|_| BrowserError {
            reason: "viewer_timeout",
            dispatch: owlagent::harness::browser::Dispatch::Unknown,
        })??;
        if value.get("error").is_some() {
            return Err(BrowserError::refused("viewer_command_failed"));
        }
        Ok(value["result"].clone())
    }

    pub async fn attach(&self, target: &str) -> Result<String, BrowserError> {
        let data = self
            .call(
                "Target.attachToTarget",
                json!({"targetId":target, "flatten":true}),
                None,
            )
            .await?;
        let session = data["sessionId"]
            .as_str()
            .filter(|id| !id.is_empty() && id.len() <= 256)
            .ok_or_else(disconnected)?
            .to_owned();
        let mut sessions = self.viewer_sessions.lock().unwrap();
        if sessions.len() >= 8 {
            return Err(BrowserError::refused("viewer_sessions_limit"));
        }
        sessions.insert(session.clone());
        Ok(session)
    }

    pub async fn detach(&self, session: &str) {
        let _ = self
            .call(
                "Target.detachFromTarget",
                json!({"sessionId":session}),
                None,
            )
            .await;
        self.viewer_sessions.lock().unwrap().remove(session);
    }
}

impl CdpTransport for Channel {
    fn send(&self, text: String, permit: CdpSendPermit) -> BoxFuture<'_, Result<(), BrowserError>> {
        self.wire.send(text, Some(permit))
    }
    fn recv(&self) -> BoxFuture<'_, Result<Option<String>, BrowserError>> {
        Box::pin(async { Ok(self.sdk_rx.lock().await.recv().await) })
    }
    fn close(&self) -> BoxFuture<'_, ()> {
        Box::pin(async {
            self.stop.cancel();
        })
    }
}

impl Drop for Channel {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

struct Pending<'a> {
    id: u64,
    commands: &'a Mutex<HashMap<u64, oneshot::Sender<Value>>>,
}
impl Drop for Pending<'_> {
    fn drop(&mut self) {
        self.commands.lock().unwrap().remove(&self.id);
    }
}

pub(super) fn disconnected() -> BrowserError {
    BrowserError::refused("browser_disconnected")
}
