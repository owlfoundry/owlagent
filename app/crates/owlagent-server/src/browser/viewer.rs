use super::{
    Arc, BrowserAction, Code, ControlState, Message, Path, Response, Shared, Slot, State, Value,
    WebSocket, WebSocketUpgrade, change, fail, json, require, shared::Channel,
};
use crate::http::ApiResult;
use anyhow::{Context, Result};
use serde::Deserialize;
use serde_json::Number;
use std::{collections::BTreeMap, time::Duration};
use tokio::{
    sync::{OwnedMutexGuard, watch},
    time::{Instant, interval, timeout},
};
use uuid::Uuid;

const LEASE: Duration = Duration::from_secs(300);

pub(super) struct View {
    stream: Option<Stream>,
    writer: Option<Writer>,
    epoch: u64,
    released: watch::Sender<()>,
}

impl Default for View {
    fn default() -> Self {
        Self {
            stream: None,
            writer: None,
            epoch: 0,
            released: watch::channel(()).0,
        }
    }
}

impl View {
    fn state(&self, viewer: Uuid, mut frame: Value) -> Value {
        let writer = self
            .writer
            .as_ref()
            .filter(|writer| writer.ends > Instant::now());
        let controlling = writer.is_some_and(|writer| writer.owner == viewer);
        let expires = writer.map(|writer| {
            time::OffsetDateTime::now_utc().unix_timestamp()
                + i64::try_from(
                    writer
                        .ends
                        .saturating_duration_since(Instant::now())
                        .as_secs(),
                )
                .unwrap_or(0)
        });
        frame["controlling"] = json!(controlling);
        frame["epoch"] = json!(controlling.then_some(self.epoch));
        frame["lease_expires_at"] = json!(expires);
        frame
    }
}

struct Stream {
    channel: Arc<Channel>,
    session: String,
    target: String,
    watchers: usize,
}
struct Writer {
    owner: Uuid,
    ends: Instant,
    keys: BTreeMap<String, String>,
    mouse: Option<(String, f64, f64)>,
}

impl Slot {
    pub(super) async fn control(
        self: &Arc<Self>,
        app: &Shared,
        action: BrowserAction,
        note: Option<String>,
        expected: Option<u64>,
    ) -> Result<()> {
        let view = self.viewer.clone().lock_owned().await;
        require(
            expected.is_none_or(|epoch| epoch == view.epoch),
            Code::CONFLICT,
        )?;
        match action {
            BrowserAction::Takeover => self.take_control(app, view, None).await.map(drop),
            BrowserAction::Handback => self.release(app, view, note).await.1,
        }
    }

    async fn take_control(
        self: &Arc<Self>,
        app: &Shared,
        mut view: OwnedMutexGuard<View>,
        writer_id: Option<Uuid>,
    ) -> Result<OwnedMutexGuard<View>> {
        let slot = self.clone();
        app.tasks
            .spawn(async move {
                let transitioned = slot.runtime.control_state() != ControlState::Human;
                if transitioned {
                    change(&slot.runtime, BrowserAction::Takeover).await?;
                }
                if transitioned || (writer_id.is_some() && view.writer.is_none()) {
                    view.epoch = slot.next_control_epoch();
                }
                if let Some(owner) = writer_id {
                    view.writer
                        .get_or_insert_with(|| Writer {
                            owner,
                            ends: Instant::now() + LEASE,
                            keys: BTreeMap::new(),
                            mouse: None,
                        })
                        .ends = Instant::now() + LEASE;
                }
                Ok(view)
            })
            .await
            .expect("browser takeover task")
    }

    async fn release(
        self: &Arc<Self>,
        app: &Shared,
        mut view: OwnedMutexGuard<View>,
        note: Option<String>,
    ) -> (OwnedMutexGuard<View>, Result<()>) {
        // Once release begins, the daemon owns held-input cleanup and handback.
        // A disconnected HTTP or WebSocket caller cannot abandon the transition.
        let slot = self.clone();
        app.tasks
            .spawn(async move {
                let result = slot.release_owned(&mut view, note).await;
                (view, result)
            })
            .await
            .expect("browser release task")
    }

    async fn release_owned(&self, view: &mut View, note: Option<String>) -> Result<()> {
        require(
            self.runtime.control_state() == ControlState::Human,
            Code::CONFLICT,
        )?;
        let writer = view.writer.take();
        if writer.is_some() {
            view.released.send_replace(());
        }
        let mut failed = false;
        if let Some(writer) = writer
            && let Some(stream) = &view.stream
        {
            let released = timeout(Duration::from_secs(3), async {
                for (code,key) in writer.keys {
                    stream.command("Input.dispatchKeyEvent",json!({"type":"keyUp","code":code,"key":key})).await?;
                }
                if let Some((button,x,y)) = writer.mouse {
                    stream.command("Input.dispatchMouseEvent",json!({"type":"mouseReleased","button":button,"x":x,"y":y,"clickCount":1,"buttons":0})).await?;
                }
                Ok::<_, anyhow::Error>(())
            }).await;
            if !matches!(released, Ok(Ok(()))) {
                self.runtime.retire();
                self.source.retire();
                failed = true;
            }
        }
        *self.note.lock().unwrap() = note;
        let result = change(&self.runtime, BrowserAction::Handback).await;
        *self.note.lock().unwrap() = None;
        if result.is_ok() || failed {
            view.epoch = self.next_control_epoch();
        }
        if failed {
            Err(fail(Code::CONFLICT))
        } else {
            result
        }
    }
}

impl Stream {
    fn dimensions(&self) -> (u64, u64) {
        self.channel
            .frames
            .borrow()
            .as_ref()
            .filter(|frame| frame.session == self.session)
            .map_or((0, 0), |frame| (frame.width, frame.height))
    }

    async fn command(&self, method: &str, params: Value) -> Result<Value> {
        self.channel
            .call(method, params, Some(&self.session))
            .await
            .map_err(|_| fail(Code::BAD_GATEWAY))
    }
}

pub(super) async fn upgrade(
    State(app): State<Shared>,
    Path(key): Path<String>,
    ws: WebSocketUpgrade,
) -> ApiResult<Response> {
    let slot = app.browsers.slot(&app, &key)?;
    Ok(ws
        .max_message_size(16_384)
        .max_frame_size(16_384)
        .on_upgrade(move |socket| async move {
            let _task = app.tasks.token();
            serve(&app, &key, slot, socket).await;
        }))
}

async fn tabs(channel: &Channel) -> Result<Vec<Value>> {
    let targets = channel
        .call("Target.getTargets", json!({}), None)
        .await
        .map_err(|_| fail(Code::BAD_GATEWAY))?;
    Ok(targets["targetInfos"].as_array().into_iter().flatten().filter(|v| v["type"] == "page" && v["targetId"].as_str().is_some_and(|id| !id.is_empty() && id.len() <= 256))
        .take(64).map(|v| json!({"id":v["targetId"],"url":v["url"].as_str().unwrap_or_default().chars().take(2048).collect::<String>(),"title":v["title"].as_str().unwrap_or_default().chars().take(256).collect::<String>()})).collect())
}

async fn capture(channel: &Arc<Channel>, target: String, watchers: usize) -> Result<Stream> {
    let session = channel
        .attach(&target)
        .await
        .map_err(|_| fail(Code::BAD_GATEWAY))?;
    let stream = Stream {
        channel: channel.clone(),
        session,
        target,
        watchers,
    };
    if let Err(error) = async {
        stream.command("Page.enable", json!({})).await?;
        stream.command("Page.bringToFront", json!({})).await?;
        stream.command(
            "Page.startScreencast",
            json!({"format":"jpeg","quality":65,"maxWidth":1280,"maxHeight":800,"everyNthFrame":1}),
        ).await
    }
    .await
    {
        channel.detach(&stream.session).await;
        return Err(error);
    }
    Ok(stream)
}

async fn initial(slot: &Slot, channel: &Arc<Channel>, id: Uuid) -> Result<Value> {
    let mut view = slot.viewer.lock().await;
    let targets = tabs(channel).await?;
    if let Some(stream) = view.stream.as_mut() {
        stream.watchers += 1;
        let target = stream.target.clone();
        return Ok(view.state(id, json!({"type":"state","target":target,"tabs":targets})));
    }
    if targets.is_empty() {
        // Creating a new tab is a write; a passive viewer does not create one.
        return Err(fail(Code::NOT_FOUND));
    }
    let target = targets[0]["id"].as_str().context("page id")?.to_owned();
    view.stream = Some(capture(channel, target.clone(), 1).await?);
    Ok(view.state(id, json!({"type":"state","target":target,"tabs":targets})))
}

async fn transmit(socket: &mut WebSocket, message: Message) -> bool {
    matches!(
        timeout(Duration::from_secs(3), socket.send(message)).await,
        Ok(Ok(()))
    )
}

async fn send(socket: &mut WebSocket, message: Value) -> bool {
    transmit(socket, Message::Text(message.to_string().into())).await
}

async fn serve(app: &Shared, key: &str, slot: Arc<Slot>, mut socket: WebSocket) {
    let Ok(channel) = slot.source.channel().await else {
        send(
            &mut socket,
            json!({"type":"error","code":"browser_unavailable"}),
        )
        .await;
        return;
    };
    let id = Uuid::new_v4();
    let mut frames = channel.frames.subscribe();
    let mut released = slot.viewer.lock().await.released.subscribe();
    let Ok(state) = initial(&slot, &channel, id).await else {
        send(
            &mut socket,
            json!({"type":"error","code":"viewer_unavailable"}),
        )
        .await;
        return;
    };
    if send(&mut socket, state).await {
        let mut clock = interval(Duration::from_secs(1));
        let mut dimensions = (0, 0);
        // Observe the cached frame immediately, even if the page is static.
        frames.mark_changed();
        loop {
            tokio::select! {
                () = app.stop.cancelled() => break,
                () = channel.stop.cancelled() => break,
                _ = clock.tick() => expire(app,key,&slot).await,
                change = released.changed() => {
                    if change.is_err() { break; }
                    let state = slot.viewer.lock().await.state(id, json!({"type":"control"}));
                    if !send(&mut socket, state).await { break; }
                }
                message = socket.recv() => match message {
                    Some(Ok(Message::Text(text))) => {
                        let result = match serde_json::from_str(&text) {
                            Ok(input) => input_action(app,key,&slot,id,input).await,
                            Err(_) => Err(fail(Code::BAD_REQUEST)),
                        };
                        if !send(&mut socket,result.unwrap_or_else(|error| {
                            let status = crate::http::ApiError::from(error).0.as_u16();
                            json!({"type":"error","code":"viewer_action_rejected","status":status})
                        })).await { break; }
                    }
                    Some(Ok(Message::Ping(_) | Message::Pong(_))) => (),
                    _ => break,
                },
                change = frames.changed() => {
                    if change.is_err() { break; }
                    let frame = frames.borrow_and_update().clone();
                    let current = slot.viewer.lock().await.stream.as_ref().map(|stream| stream.session.clone());
                    if let Some(frame) = frame.filter(|frame| current.as_ref() == Some(&frame.session)) {
                        let next = (frame.width,frame.height);
                        if dimensions != next && !send(&mut socket,json!({"type":"dimensions","width":frame.width,"height":frame.height})).await { break; }
                        dimensions = next;
                        if !transmit(&mut socket,Message::Binary(frame.data)).await { break; }
                    }
                },
            }
        }
    }
    let mut view = slot.viewer.clone().lock_owned().await;
    if view
        .writer
        .as_ref()
        .is_some_and(|writer| writer.owner == id)
    {
        view = slot.release(app, view, None).await.0;
        app.hub.invalidate("browser", key);
    }
    if let Some(stream) = view.stream.as_mut() {
        stream.watchers = stream.watchers.saturating_sub(1);
        if stream.watchers == 0 {
            let stream = view.stream.take().unwrap();
            let _ = stream.command("Page.stopScreencast", json!({})).await;
            stream.channel.detach(&stream.session).await;
        }
    }
}

async fn expire(app: &Shared, key: &str, slot: &Arc<Slot>) {
    let view = slot.viewer.clone().lock_owned().await;
    if view
        .writer
        .as_ref()
        .is_some_and(|writer| writer.ends <= Instant::now())
    {
        let _ = slot.release(app, view, None).await;
        app.hub.invalidate("browser", key);
    }
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
enum Input {
    Takeover,
    Renew {
        epoch: Option<u64>,
    },
    Handback {
        epoch: u64,
        note: Option<String>,
    },
    Tabs,
    Select {
        epoch: u64,
        target: String,
    },
    NewTab {
        epoch: u64,
        url: String,
    },
    Resize {
        epoch: u64,
        width: u32,
        height: u32,
    },
    Text {
        epoch: u64,
        text: String,
    },
    Key {
        epoch: u64,
        code: String,
        key: String,
        down: bool,
        modifiers: u8,
    },
    Pointer {
        epoch: u64,
        event: PointerEvent,
        x: Number,
        y: Number,
        button: Option<String>,
        #[serde(default)]
        buttons: u8,
        modifiers: u8,
        wheel: Option<Number>,
    },
}

#[derive(Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum PointerEvent {
    Move,
    Down,
    Up,
    Wheel,
}

impl Input {
    fn epoch(&self) -> Option<u64> {
        match self {
            Self::Handback { epoch, .. }
            | Self::Select { epoch, .. }
            | Self::NewTab { epoch, .. }
            | Self::Resize { epoch, .. }
            | Self::Text { epoch, .. }
            | Self::Key { epoch, .. }
            | Self::Pointer { epoch, .. } => Some(*epoch),
            Self::Renew { epoch } => *epoch,
            Self::Takeover | Self::Tabs => None,
        }
    }
}

#[expect(
    clippy::too_many_lines,
    reason = "viewer actions retain the same ownership guard"
)]
async fn input_action(
    app: &Shared,
    key: &str,
    slot: &Arc<Slot>,
    id: Uuid,
    input: Input,
) -> Result<Value> {
    let mut view = slot.viewer.clone().lock_owned().await;
    if matches!(input, Input::Takeover) {
        if view
            .writer
            .as_ref()
            .is_some_and(|writer| writer.ends <= Instant::now())
        {
            let (updated, result) = slot.release(app, view, None).await;
            result?;
            view = updated;
        }
        require(
            view.writer.as_ref().is_none_or(|owner| owner.owner == id),
            Code::CONFLICT,
        )?;
        view = slot.take_control(app, view, Some(id)).await?;
        app.hub.invalidate("browser", key);
        return Ok(view.state(id, json!({"type":"control"})));
    }
    if matches!(input, Input::Tabs) {
        let stream = view.stream.as_ref().context("viewer stream")?;
        return Ok(view.state(
            id,
            json!({"type":"state","tabs":tabs(&stream.channel).await?,"target":stream.target}),
        ));
    }
    require(
        (input.epoch() == Some(view.epoch) || matches!(input, Input::Renew { epoch: None }))
            && slot.runtime.control_state() == ControlState::Human
            && view
                .writer
                .as_ref()
                .is_some_and(|writer| writer.owner == id && writer.ends > Instant::now()),
        Code::CONFLICT,
    )?;
    if let Input::Handback { note, .. } = input {
        require(
            note.as_ref().is_none_or(|note| note.len() <= 4096),
            Code::BAD_REQUEST,
        )?;
        let (updated, result) = slot.release(app, view, note).await;
        result?;
        view = updated;
        app.hub.invalidate("browser", key);
        return Ok(view.state(id, json!({"type":"control"})));
    }
    if matches!(input, Input::Renew { .. }) {
        view.writer.as_mut().context("viewer writer")?.ends = Instant::now() + LEASE;
        return Ok(view.state(id, json!({"type":"control"})));
    }
    let View { writer, stream, .. } = &mut *view;
    let writer = writer.as_mut().context("viewer writer")?;
    writer.ends = Instant::now() + LEASE;
    let current = stream.as_ref().context("viewer stream")?;
    if let Input::Select { target, .. } | Input::NewTab { url: target, .. } = &input {
        require(
            writer.keys.is_empty() && writer.mouse.is_none(),
            Code::CONFLICT,
        )?;
        let target = if matches!(&input, Input::NewTab { .. }) {
            let url = url::Url::parse(target).map_err(|_| fail(Code::BAD_REQUEST))?;
            require(
                matches!(url.scheme(), "http" | "https")
                    && url.username().is_empty()
                    && url.password().is_none(),
                Code::BAD_REQUEST,
            )?;
            current
                .channel
                .call("Target.createTarget", json!({"url":url.as_str()}), None)
                .await
                .map_err(|_| fail(Code::BAD_GATEWAY))?["targetId"]
                .as_str()
                .context("created target")?
                .to_owned()
        } else {
            require(
                tabs(&current.channel)
                    .await?
                    .iter()
                    .any(|tab| tab["id"] == *target),
                Code::NOT_FOUND,
            )?;
            target.clone()
        };
        if current.target == target {
            current.command("Page.bringToFront", json!({})).await?;
        } else {
            let next = capture(&current.channel, target.clone(), current.watchers).await?;
            let old = stream.replace(next).context("viewer stream")?;
            let _ = old.command("Page.stopScreencast", json!({})).await;
            old.channel.detach(&old.session).await;
        }
        let current = stream.as_ref().context("viewer stream")?;
        let tabs = tabs(&current.channel).await?;
        return Ok(view.state(id, json!({"type":"state","target":target,"tabs":tabs})));
    }
    dispatch(current, writer, input, current.dimensions()).await?;
    Ok(json!({"type":"ack"}))
}

#[expect(
    clippy::too_many_lines,
    reason = "viewer input validation and translation are local to the CDP dispatch"
)]
async fn dispatch(
    stream: &Stream,
    writer: &mut Writer,
    input: Input,
    (width, height): (u64, u64),
) -> Result<()> {
    let (method, params) = match input {
        Input::Resize { width, height, .. } => {
            require(
                (240..=4096).contains(&width) && (200..=2160).contains(&height),
                Code::BAD_REQUEST,
            )?;
            (
                "Emulation.setDeviceMetricsOverride",
                json!({"width":width,"height":height,"deviceScaleFactor":1,"mobile":false}),
            )
        }
        Input::Text { text, .. } => {
            require(text.len() <= 8192, Code::BAD_REQUEST)?;
            ("Input.insertText", json!({"text":text}))
        }
        Input::Key {
            code,
            key,
            down,
            modifiers,
            ..
        } => {
            require(
                code.len() <= 48
                    && key.len() <= 48
                    && modifiers <= 15
                    && (!down || writer.keys.len() < 32),
                Code::BAD_REQUEST,
            )?;
            if down {
                writer.keys.insert(code.clone(), key.clone());
            }
            (
                "Input.dispatchKeyEvent",
                json!({"type":if down{"keyDown"}else{"keyUp"},"code":code,"key":key,"text":if down && modifiers.trailing_zeros() >= 3 && key.chars().count()==1 { &key } else { "" },"modifiers":modifiers}),
            )
        }
        Input::Pointer {
            event,
            x,
            y,
            button,
            buttons,
            modifiers,
            wheel,
            ..
        } => {
            // Number preserves decimals through serde's internally tagged enum buffer.
            let x = x.as_f64().ok_or_else(|| fail(Code::BAD_REQUEST))?;
            let y = y.as_f64().ok_or_else(|| fail(Code::BAD_REQUEST))?;
            require(
                width > 0
                    && height > 0
                    && (0.0..=1.0).contains(&x)
                    && (0.0..=1.0).contains(&y)
                    && modifiers <= 15
                    && buttons <= 7,
                Code::BAD_REQUEST,
            )?;
            #[allow(clippy::cast_precision_loss)]
            let (x, y) = (x * width as f64, y * height as f64);
            let click = matches!(event, PointerEvent::Down | PointerEvent::Up);
            let button = if click {
                button.as_deref().unwrap_or("none")
            } else {
                "none"
            };
            require(
                matches!(button, "none" | "left" | "middle" | "right"),
                Code::BAD_REQUEST,
            )?;
            let kind = match event {
                PointerEvent::Move => "mouseMoved",
                PointerEvent::Down => "mousePressed",
                PointerEvent::Up => "mouseReleased",
                PointerEvent::Wheel => "mouseWheel",
            };
            if event == PointerEvent::Down {
                writer.mouse = Some((button.into(), x, y));
            }
            let mut data = json!({"type":kind,"x":x,"y":y,"button":button,"buttons":buttons,"modifiers":modifiers,"clickCount":u8::from(click)});
            if event == PointerEvent::Wheel {
                data["deltaX"] = json!(0);
                data["deltaY"] = json!(
                    wheel
                        .and_then(|delta| delta.as_f64())
                        .unwrap_or_default()
                        .clamp(-2000.0, 2000.0)
                );
            }
            ("Input.dispatchMouseEvent", data)
        }
        _ => return Err(fail(Code::BAD_REQUEST)),
    };
    stream.command(method, params.clone()).await?;
    if params["type"] == "keyUp"
        && let Some(code) = params["code"].as_str()
    {
        writer.keys.remove(code);
    }
    if params["type"] == "mouseReleased" {
        writer.mouse = None;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::browser::{
        AsyncMutex, BoxFuture, BrowserError, CancellationToken, CdpSendPermit,
        shared::{Source, Wire},
    };
    use tokio::sync::mpsc;

    struct FixtureWire {
        outgoing: mpsc::Sender<String>,
        replies: AsyncMutex<mpsc::Receiver<String>>,
    }

    impl Wire for FixtureWire {
        fn send(
            &self,
            text: String,
            _: Option<CdpSendPermit>,
        ) -> BoxFuture<'_, Result<(), BrowserError>> {
            Box::pin(async move {
                self.outgoing
                    .send(text)
                    .await
                    .map_err(|_| crate::browser::shared::disconnected())
            })
        }
        fn recv(&self) -> BoxFuture<'_, Result<Option<String>, BrowserError>> {
            Box::pin(async { Ok(self.replies.lock().await.recv().await) })
        }
        fn close(&self) -> BoxFuture<'_, ()> {
            Box::pin(async {})
        }
    }

    #[tokio::test]
    async fn accepted_takeover_outlives_the_caller_and_rejected_handback_preserves_epoch() {
        let dir = tempfile::tempdir().unwrap();
        let (server, app) = crate::tests::Server::inspected(dir.path()).await;
        let source = Source::new(
            Arc::new(|| Box::pin(async { Err(crate::browser::shared::disconnected()) })),
            CancellationToken::new(),
        );
        let slot = Slot::new("fixture".into(), source);
        let epoch = slot.viewer.lock().await.epoch;
        assert!(
            slot.control(&app, BrowserAction::Handback, None, Some(epoch))
                .await
                .is_err()
        );
        assert_eq!(slot.viewer.lock().await.epoch, epoch);
        assert_eq!(
            slot.control_epoch
                .load(std::sync::atomic::Ordering::Acquire),
            epoch
        );

        // This single-thread runtime cannot poll the owned task before the
        // original caller drops its future at the admission boundary.
        let mut caller = Box::pin(slot.control(&app, BrowserAction::Takeover, None, Some(epoch)));
        std::future::poll_fn(|cx| {
            assert!(std::future::Future::poll(caller.as_mut(), cx).is_pending());
            std::task::Poll::Ready(())
        })
        .await;
        drop(caller);
        let view = timeout(Duration::from_secs(2), slot.viewer.lock())
            .await
            .unwrap();
        assert_ne!(view.epoch, epoch);
        assert_eq!(slot.runtime.control_state(), ControlState::Human);
        drop(view);
        assert!(
            slot.control(&app, BrowserAction::Handback, None, Some(epoch))
                .await
                .is_err()
        );
        assert_eq!(slot.runtime.control_state(), ControlState::Human);
        drop(app);
        server.stop().await;
    }

    #[tokio::test]
    async fn handback_releases_input_after_the_caller_is_aborted() {
        let dir = tempfile::tempdir().unwrap();
        let (server, app) = crate::tests::Server::inspected(dir.path()).await;
        let (outgoing, mut commands) = mpsc::channel(4);
        let (respond, replies) = mpsc::channel(4);
        let wire: Arc<dyn Wire> = Arc::new(FixtureWire {
            outgoing,
            replies: AsyncMutex::new(replies),
        });
        let source = Source::new(
            Arc::new(move || {
                let wire = wire.clone();
                Box::pin(async { Ok(wire) })
            }),
            CancellationToken::new(),
        );
        let slot = Slot::new("fixture".into(), source.clone());
        slot.control(&app, BrowserAction::Takeover, None, Some(0))
            .await
            .unwrap();
        let epoch = slot.viewer.lock().await.epoch;
        assert_ne!(epoch, 0);
        assert!(
            slot.control(&app, BrowserAction::Handback, None, Some(0))
                .await
                .is_err()
        );
        assert_eq!(slot.runtime.control_state(), ControlState::Human);
        {
            let mut view = slot.viewer.lock().await;
            view.stream = Some(Stream {
                channel: source.channel().await.unwrap(),
                session: "session".into(),
                target: "target".into(),
                watchers: 1,
            });
            view.writer = Some(Writer {
                owner: Uuid::new_v4(),
                ends: Instant::now() + LEASE,
                keys: BTreeMap::from([("KeyA".into(), "a".into())]),
                mouse: None,
            });
        }
        let caller = tokio::spawn({
            let slot = slot.clone();
            let app = app.clone();
            async move {
                slot.control(&app, BrowserAction::Handback, None, Some(epoch))
                    .await
            }
        });
        let command = timeout(Duration::from_secs(2), commands.recv())
            .await
            .unwrap()
            .unwrap();
        let command: Value = serde_json::from_str(&command).unwrap();
        assert_eq!(command["method"], "Input.dispatchKeyEvent");
        assert_eq!(command["params"]["type"], "keyUp");
        caller.abort();
        assert!(caller.await.unwrap_err().is_cancelled());
        respond
            .send(json!({"id":command["id"], "result":{}}).to_string())
            .await
            .unwrap();
        let view = timeout(Duration::from_secs(2), slot.viewer.lock())
            .await
            .unwrap();
        assert!(view.writer.is_none());
        assert_ne!(view.epoch, epoch);
        assert_eq!(slot.runtime.control_state(), ControlState::Automated);
        drop(view);
        let channel = source.channel().await.unwrap();
        channel
            .frames
            .send_replace(Some(crate::browser::shared::Frame {
                session: "session".into(),
                data: vec![0; 2 * 1024 * 1024].into(),
                width: 1280,
                height: 800,
            }));
        let mut frames = channel.frames.subscribe();
        drop(slot);
        assert!(
            timeout(Duration::from_secs(2), frames.wait_for(Option::is_none))
                .await
                .unwrap()
                .unwrap()
                .is_none()
        );
        drop(app);
        server.stop().await;
    }
}
