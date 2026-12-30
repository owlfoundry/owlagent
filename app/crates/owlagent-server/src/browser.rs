//! Desktop owns the actual browser; this runtime owns one socket incarnation.
use crate::{
    cas::Kind,
    http::{ApiResult, Shared, fail, require},
};
use anyhow::{Context, Result};
use axum::{
    Json, Router,
    extract::{
        Path, State,
        ws::{Message, WebSocket, WebSocketUpgrade},
    },
    http::StatusCode as Code,
    response::Response,
    routing::{get, post},
};
use futures_util::{Sink, SinkExt, StreamExt, stream::SplitSink};
use owlagent::{
    BoxFuture,
    harness::{
        browser::{
            BrowserBinding, BrowserCatalog, BrowserError, BrowserRuntime, BrowserScope,
            BrowserSource, CdpSendPermit, CdpTransport, ControlState, Dispatch, TabAccess,
        },
        checkpoint::CheckpointCandidate,
    },
    stream_protocol::{
        display::{ContentAvailability, DisplayFold, PagedDisplaySnapshot, ResumeExpected},
        wire::Timestamp,
    },
};
use owlagent_protocol::{BrowserAction, BrowserAttach, ComputerCheckpoint};
use rusqlite::{OptionalExtension, params};
use serde_json::{Value, json};
use std::{
    future::poll_fn,
    pin::Pin,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::{Mutex as AsyncMutex, mpsc};
use tokio_util::sync::CancellationToken;

pub fn routes() -> Router<Shared> {
    Router::new()
        .route("/browsers/attach", get(attach))
        .route("/browsers/{key}/takeover", post(takeover))
        .route("/browsers/{key}/handback", post(handback))
        .route("/computer/config", get(config))
        .route("/threads/thread_computer/checkpoints", post(save))
}
#[derive(Default)]
pub struct BrowserRegistry(Mutex<Option<Arc<BrowserRuntime>>>);
impl BrowserRegistry {
    pub fn keys(&self) -> Vec<&'static str> {
        if self.0.lock().unwrap().is_some() {
            vec!["desktop"]
        } else {
            vec![]
        }
    }
    fn get(&self, key: &str) -> Result<Arc<BrowserRuntime>> {
        require(key == "desktop", Code::NOT_FOUND)?;
        self.0
            .lock()
            .unwrap()
            .clone()
            .ok_or_else(|| fail(Code::NOT_FOUND))
    }
    pub fn catalog(&self, keys: &[String]) -> Result<BrowserCatalog> {
        let bindings = keys
            .iter()
            .map(|key| {
                Ok(BrowserBinding::new(
                    key,
                    BrowserScope::new(self.get(key)?, TabAccess::Owned, vec![]),
                ))
            })
            .collect::<Result<_>>()?;
        BrowserCatalog::new(bindings, keys.first().cloned()).map_err(|_| fail(Code::BAD_REQUEST))
    }
}
struct DesktopAttachedBrowserSource(Arc<DesktopTransport>);
impl BrowserSource for DesktopAttachedBrowserSource {
    fn ensure_ready(&self) -> BoxFuture<'_, Result<Arc<dyn CdpTransport>, BrowserError>> {
        Box::pin(async { Ok(self.0.clone() as Arc<dyn CdpTransport>) })
    }
}
struct DesktopTransport {
    sink: AsyncMutex<SplitSink<WebSocket, Message>>,
    rx: AsyncMutex<mpsc::Receiver<String>>,
    closed: CancellationToken,
}
impl CdpTransport for DesktopTransport {
    fn send(
        &self,
        message: String,
        permit: CdpSendPermit,
    ) -> BoxFuture<'_, Result<(), BrowserError>> {
        Box::pin(async move {
            let mut writer = self.sink.lock().await;
            let mut sink = Pin::new(&mut *writer);
            poll_fn(|cx| sink.as_mut().poll_ready(cx))
                .await
                .map_err(|_| BrowserError::refused("desktop_closed"))?;
            let mut msg = Some(Message::Text(message.into()));
            let unknown = BrowserError {
                reason: "desktop_write_failed",
                dispatch: Dispatch::Unknown,
            };
            permit.commit(|| {
                sink.as_mut()
                    .start_send(msg.take().unwrap())
                    .map_err(|_| unknown)
            })?;
            writer.flush().await.map_err(|_| unknown)
        })
    }
    fn recv(&self) -> BoxFuture<'_, Result<Option<String>, BrowserError>> {
        Box::pin(async { Ok(self.rx.lock().await.recv().await) })
    }
    fn close(&self) -> BoxFuture<'_, ()> {
        Box::pin(async {
            self.closed.cancel();
        })
    }
}
pub(crate) fn inventory(registry: &BrowserRegistry) -> Value {
    let browsers = registry
        .keys()
        .into_iter()
        .filter_map(|key| {
            let runtime = registry.get(key).ok()?;
            let control = match runtime.control_state() {
                ControlState::Automated => "automated",
                ControlState::Draining => "draining",
                ControlState::Human => "human",
                ControlState::Handback => "handback",
                ControlState::Retired => "retired",
            };
            Some(json!({"browser_id":key,"control":control}))
        })
        .collect::<Vec<_>>();
    json!({"browsers":browsers,"host_desktop":"unavailable"})
}
async fn attach(State(app): State<Shared>, ws: WebSocketUpgrade) -> Response {
    ws.max_message_size(16 * 1024 * 1024)
        .on_upgrade(move |socket| async move {
            let _token = app.tasks.token();
            let _ = serve(&app, socket).await;
        })
}
async fn serve(app: &Shared, mut socket: WebSocket) -> Result<()> {
    let Some(Ok(Message::Text(first))) =
        tokio::time::timeout(Duration::from_secs(5), socket.recv()).await?
    else {
        return Ok(());
    };
    let BrowserAttach::Hello {
        browser_key,
        tab_access,
        protocol,
        ..
    } = serde_json::from_str(&first)?
    else {
        return Ok(());
    };
    require(
        browser_key == "desktop" && protocol == "cdp.v1" && tab_access == "owned",
        Code::BAD_REQUEST,
    )?;
    let (sink, mut stream) = socket.split();
    let (tx, rx) = mpsc::channel(16);
    let closed = CancellationToken::new();
    let transport = Arc::new(DesktopTransport {
        sink: AsyncMutex::new(sink),
        rx: AsyncMutex::new(rx),
        closed: closed.clone(),
    });
    let runtime = BrowserRuntime::new(Arc::new(DesktopAttachedBrowserSource(transport)));
    {
        let mut slot = app.browsers.0.lock().unwrap();
        require(slot.is_none(), Code::CONFLICT)?;
        *slot = Some(runtime.clone());
    }
    app.hub.invalidate("browser", "desktop");
    let (controls, mut queue) = mpsc::channel(4);
    let control = async {
        while let Some(action) = queue.recv().await {
            if change(&runtime, action).await.is_err() {
                break;
            }
            app.hub.invalidate("browser", "desktop");
        }
    };
    let read = async {
        while let Some(Ok(message)) = stream.next().await {
            match message {
                Message::Text(t) => {
                    if let Ok(BrowserAttach::Control { action }) = serde_json::from_str(&t) {
                        if controls.try_send(action).is_err() {
                            break;
                        }
                    } else if tx.send(t.to_string()).await.is_err() {
                        break;
                    }
                }
                Message::Ping(_) | Message::Pong(_) => (),
                _ => break,
            }
        }
    };
    tokio::select! {()=read=>(),()=control=>(),()=app.stop.cancelled()=>(),()=closed.cancelled()=>()}
    runtime.retire();
    app.browsers.0.lock().unwrap().take();
    app.hub.invalidate("browser", "desktop");
    Ok(())
}
async fn change(runtime: &BrowserRuntime, action: BrowserAction) -> Result<()> {
    match action {
        BrowserAction::Takeover => runtime.takeover().await,
        BrowserAction::Handback => runtime.handback(),
    }
    .map_err(|_| fail(Code::CONFLICT))
}
async fn takeover(State(app): State<Shared>, Path(key): Path<String>) -> ApiResult<Code> {
    let runtime = app.browsers.get(&key)?;
    change(&runtime, BrowserAction::Takeover).await?;
    app.hub.invalidate("browser", &key);
    Ok(Code::NO_CONTENT)
}
async fn handback(State(app): State<Shared>, Path(key): Path<String>) -> ApiResult<Code> {
    let runtime = app.browsers.get(&key)?;
    change(&runtime, BrowserAction::Handback).await?;
    app.hub.invalidate("browser", &key);
    Ok(Code::NO_CONTENT)
}
async fn config(State(app): State<Shared>) -> ApiResult<Json<Value>> {
    let (cut, epoch) = app
        .db
        .read(|db| {
            Ok(db
                .query_row("SELECT cut_id,writer_epoch FROM computer_head", [], |r| {
                    Ok((r.get::<_, Option<String>>(0)?, r.get::<_, u64>(1)?))
                })
                .optional()?
                .unwrap_or_default())
        })
        .await?;
    let c = app.config.borrow();
    Ok(Json(
        json!({"thread_id":"thread_computer","cut_id":cut,"writer_epoch":epoch,"model_id":c.resolved.root.computer.as_ref().and_then(|v| v.model.as_ref())}),
    ))
}
async fn save(
    State(app): State<Shared>,
    Json(input): Json<ComputerCheckpoint>,
) -> ApiResult<Json<Value>> {
    let cas = app.db.cas.clone();
    let predecessor = input.expected_cut_id.clone();
    let (id, c, d) = tokio::task::spawn_blocking(move || -> Result<_> {
        let cut: CheckpointCandidate =
            serde_json::from_value(input.checkpoint).map_err(|_| fail(Code::BAD_REQUEST))?;
        let display: PagedDisplaySnapshot =
            serde_json::from_value(input.display).map_err(|_| fail(Code::BAD_REQUEST))?;
        let identity = display.identity.clone();
        require(
            identity.thread.as_str() == "thread_computer"
                && identity.thread == cut.state().history.scope.thread_id
                && identity.run == *cut.run_id()
                && cut.refs().is_empty(),
            Code::BAD_REQUEST,
        )?;
        require(
            cut.predecessor_cut_id().map(owlagent::core::CutId::as_str) == predecessor.as_deref()
                && cut.writer_epoch().checked_sub(1) == Some(input.writer_epoch)
                && cut.base_revision() == input.writer_epoch
                && Some(cut.cut_id().as_str()) != predecessor.as_deref(),
            Code::CONFLICT,
        )?;
        let now = Timestamp::try_from(time::OffsetDateTime::now_utc().unix_timestamp() * 1000)?;
        let d = serde_json::to_vec(&display)?;
        let expected = ResumeExpected {
            identity: &identity,
            watermark: display.watermark,
            watermark_frame: None,
            now,
            content: &|_| ContentAvailability::Invalid,
        };
        DisplayFold::from_paged_snapshot(display, expected).map_err(|_| fail(Code::BAD_REQUEST))?;
        Ok((
            cut.cut_id().as_str().to_owned(),
            cas.store(Kind::Checkpoint, &serde_json::to_vec(&cut)?)?,
            cas.store(Kind::Computer, &d)?,
        ))
    })
    .await
    .context("computer")??;
    let checkpoint = c.digest().to_owned();
    let display = d.digest().to_owned();
    let result = app
        .db
        .write_guarded((c, d), move |tx| {
            let current = tx
                .query_row("SELECT cut_id,writer_epoch FROM computer_head", [], |r| {
                    Ok((r.get::<_, Option<String>>(0)?, r.get::<_, u64>(1)?))
                })
                .optional()?
                .unwrap_or_default();
            require(
                current == (input.expected_cut_id, input.writer_epoch),
                Code::CONFLICT,
            )?;
            let epoch = input.writer_epoch + 1;
            tx.execute(
                "INSERT OR REPLACE INTO computer_head(singleton,cut_id,writer_epoch,checkpoint_digest,display_digest) VALUES(1,?,?,?,?)",
                params![id, epoch, checkpoint, display],
            )?;
            Ok(json!({"cut_id":id,"writer_epoch":epoch}))
        })
        .await?;
    app.hub.invalidate("thread", "thread_computer");
    Ok(Json(result))
}
