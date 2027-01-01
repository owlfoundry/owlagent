//! The registry owns browser incarnations, SDK scopes and the Host viewer.
mod host;
mod shared;
mod viewer;

use crate::config::BrowserMode;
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
    http::{StatusCode as Code, header},
    response::Response,
    routing::{get, post},
};
use futures_util::{Sink, SinkExt, StreamExt, stream::SplitSink};
pub(crate) use host::config_url;
use owlagent::{
    BoxFuture,
    harness::{
        browser::{
            BrowserBinding, BrowserCatalog, BrowserError, BrowserRuntime, BrowserScope,
            CdpSendPermit, ControlState, Dispatch, HandbackNotice, HandbackRegistration, TabAccess,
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
use shared::Wire;
use std::{
    collections::HashMap,
    future::poll_fn,
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::sync::{Mutex as AsyncMutex, mpsc};
use tokio_util::sync::CancellationToken;

pub fn routes() -> Router<Shared> {
    Router::new()
        .route("/browsers", get(list))
        .route("/browsers/attach", get(attach))
        .route("/browsers/{key}/viewer/ws", get(viewer::upgrade))
        .route("/browsers/{key}/takeover", post(takeover))
        .route("/browsers/{key}/handback", post(handback))
}
#[derive(Default)]
pub struct BrowserRegistry(Mutex<HashMap<String, Arc<Slot>>>);

struct Slot {
    revision: String,
    runtime: Arc<BrowserRuntime>,
    source: Arc<shared::Source>,
    viewer: Arc<AsyncMutex<viewer::View>>,
    control_epoch: AtomicU64,
    note: Arc<Mutex<Option<String>>>,
}

impl Drop for Slot {
    fn drop(&mut self) {
        self.runtime.retire();
        self.source.retire();
    }
}

impl Slot {
    fn next_control_epoch(&self) -> u64 {
        static EPOCH: AtomicU64 = AtomicU64::new(1);
        let epoch = EPOCH.fetch_add(1, Ordering::Relaxed);
        self.control_epoch.store(epoch, Ordering::Release);
        epoch
    }

    fn new(revision: String, source: Arc<shared::Source>) -> Arc<Self> {
        Arc::new(Self {
            revision,
            runtime: BrowserRuntime::new(source.clone()),
            source,
            viewer: Arc::default(),
            control_epoch: AtomicU64::new(0),
            note: Arc::default(),
        })
    }
}

impl BrowserRegistry {
    pub(crate) fn count(&self) -> usize {
        self.0.lock().unwrap().len()
    }

    pub(crate) fn sweep(&self, app: &Shared) {
        let config = app.config.borrow().resolved.clone();
        let retired: Vec<_> = self
            .0
            .lock()
            .unwrap()
            .extract_if(|key, slot| {
                if key == "desktop"
                    || Arc::strong_count(slot) != 1
                    || Arc::strong_count(&slot.runtime) != 1
                {
                    return false;
                }
                let state = slot.runtime.control_state();
                state == ControlState::Retired
                    || (state == ControlState::Automated
                        && (slot.source.gone()
                            || if key == "host" {
                                config.root.browser.mode == BrowserMode::Disabled
                                    || serde_json::to_vec(&config.root.browser).is_ok_and(|bytes| {
                                        crate::checkpoint::hash(&bytes) != slot.revision
                                    })
                            } else {
                                config.root.devices.get(key).is_none_or(|device| {
                                    device.revoked()
                                        || serde_json::to_vec(device).is_ok_and(|bytes| {
                                            crate::checkpoint::hash(&bytes) != slot.revision
                                        })
                                })
                            }))
            })
            .map(|(_, slot)| slot)
            .collect();
        drop(retired);
    }

    pub fn keys(&self, app: &Shared) -> Vec<String> {
        let config = app.config.borrow();
        let root = &config.resolved.root;
        let mut keys = root
            .devices
            .keys()
            .filter(|id| {
                app.envd
                    .browser_device(app, id)
                    .is_some_and(|device| device.browser().is_ok())
            })
            .cloned()
            .collect::<Vec<_>>();
        if app.share_computer {
            if root.browser.mode != BrowserMode::Disabled {
                keys.push("host".into());
            }
            if self.0.lock().unwrap().contains_key("desktop") {
                keys.push("desktop".into());
            }
        }
        keys.sort_unstable();
        keys
    }

    fn slot(&self, app: &Shared, key: &str) -> Result<Arc<Slot>> {
        require(crate::config::valid_id(key), Code::BAD_REQUEST)?;
        if matches!(key, "desktop" | "host" | "host-desktop") {
            app.require_computer_sharing()?;
        }
        if key == "desktop" {
            return self
                .0
                .lock()
                .unwrap()
                .get(key)
                .cloned()
                .ok_or_else(|| fail(Code::NOT_FOUND));
        }
        let cfg = app.config.borrow().resolved.clone();
        let weak = Arc::downgrade(app);
        let expected = key.to_owned();
        let (rev, factory): (String, Arc<shared::Factory>) = if key == "host" {
            let config = cfg.root.browser.clone();
            require(config.mode != BrowserMode::Disabled, Code::NOT_FOUND)?;
            let revision = crate::checkpoint::hash(&serde_json::to_vec(&config)?);
            (
                revision,
                Arc::new(move || {
                    let config = config.clone();
                    let app = weak.clone();
                    Box::pin(async move {
                        host::source(&app.upgrade().ok_or_else(shared::disconnected)?, config).await
                    })
                }),
            )
        } else {
            let device = cfg
                .root
                .devices
                .get(key)
                .ok_or_else(|| fail(Code::NOT_FOUND))?;
            require(
                !device.revoked() && device.transport == crate::config::DeviceTransport::ReverseWs,
                Code::NOT_FOUND,
            )?;
            let continuity = crate::checkpoint::hash(
                format!("{}:{key}:browser", app.status.instance_id).as_bytes(),
            );
            let rev = crate::checkpoint::hash(&serde_json::to_vec(device)?);
            (
                rev,
                Arc::new(move || {
                    let (app, key, continuity) =
                        (weak.clone(), expected.clone(), continuity.clone());
                    Box::pin(async move {
                        host::device(
                            &app.upgrade().ok_or_else(shared::disconnected)?,
                            &key,
                            &continuity,
                        )
                        .await
                    })
                }),
            )
        };
        let mut slots = self.0.lock().unwrap();
        if let Some(slot) = slots.get(key).filter(|slot| {
            slot.revision == rev
                && !slot.source.gone()
                && slot.runtime.control_state() != ControlState::Retired
        }) {
            return Ok(slot.clone());
        }
        let slot = Slot::new(rev, shared::Source::new(factory, app.stop.child_token()));
        if let Some(old) = slots.insert(key.into(), slot.clone()) {
            old.runtime.retire();
            old.source.retire();
        }
        Ok(slot)
    }

    pub(crate) fn catalog(
        &self,
        app: &Shared,
        thread: &str,
        keys: &[String],
    ) -> Result<BrowserCatalog> {
        let bindings = keys
            .iter()
            .map(|key| {
                let slot = self.slot(app, key)?;
                let mut binding = BrowserBinding::new(
                    key,
                    BrowserScope::new(slot.runtime.clone(), TabAccess::Owned, vec![]),
                );
                binding.human_control.notify = Some(notify(app, key, &slot));
                Ok(binding)
            })
            .collect::<Result<_>>()?;
        let _ = thread;
        BrowserCatalog::new(bindings, keys.first().cloned()).map_err(|_| fail(Code::BAD_REQUEST))
    }
}

fn notify(app: &Shared, key: &str, slot: &Slot) -> Arc<dyn Fn(HandbackNotice) + Send + Sync> {
    let app = Arc::downgrade(app);
    let note = slot.note.clone();
    let browser = key.to_owned();
    Arc::new(move |notice| {
        let Some(app) = app.upgrade() else {
            return;
        };
        let state = app.clone();
        let detail = note.lock().unwrap().clone();
        let text = json!({"event":"browser_handback","browser":browser,"control_epoch":notice.control_epoch,"note":detail}).to_string();
        let id = notice.thread_id;
        app.tasks.spawn(async move {
            let target = id.clone();
            if state
                .db
                .write(move |tx| {
                    let thread = crate::threads::find(tx, &target)?;
                    if thread.archived || thread.kind != owlagent_protocol::ThreadKind::Root {
                        return Ok(false);
                    }
                    crate::thread_bus::insert(tx, &target, None, "task", &text)?;
                    Ok(true)
                })
                .await
                .unwrap_or(false)
            {
                state.hub.invalidate("thread", &id);
                crate::thread_bus::ThreadBus::schedule(&state, id);
            }
        });
    })
}

pub(crate) fn thread_keys(
    app: &Shared,
    root: &crate::config::RootConfig,
    thread: &owlagent_protocol::Thread,
) -> Vec<String> {
    let configured = if thread.config.browser_bindings.is_empty() {
        thread
            .project_id
            .as_ref()
            .and_then(|id| root.projects.get(id))
            .and_then(|project| project.browsers.as_deref())
            .unwrap_or_default()
    } else {
        &thread.config.browser_bindings
    };
    configured
        .iter()
        .filter(|key| {
            app.share_computer || !matches!(key.as_str(), "host" | "desktop" | "host-desktop")
        })
        .cloned()
        .collect()
}

pub(crate) fn handback_tool(
    app: &Shared,
    thread: &str,
    keys: &[String],
) -> owlagent::harness::tools::Tool {
    use owlagent::harness::tools::{Tool, ToolDeclaration};
    Tool::adapted(
        ToolDeclaration::new("browser_notify_on_handback", json!({"type":"object","properties":{"browser":{"type":"string","enum":keys}},"required":["browser"],"additionalProperties":false}))
            .description("Register this Thread for a follow-up when the owner returns control of the browser."),
        NotifyTool { app: Arc::downgrade(app), thread: thread.into(), keys: keys.to_vec() },
    )
}

struct NotifyTool {
    app: std::sync::Weak<crate::http::App>,
    thread: String,
    keys: Vec<String>,
}

impl owlagent::harness::tools::ToolAdapter for NotifyTool {
    fn validate(
        &self,
        args: Value,
    ) -> Result<owlagent::harness::tools::ValidatedInvocation, owlagent::core::SafeFailure> {
        fn unavailable() -> owlagent::core::SafeFailure {
            owlagent::core::SafeFailure::new(
                owlagent::core::ErrorKind::InputOrBinding,
                "browser_unavailable",
                "The browser is not available to this Thread.",
            )
        }
        let key = args["browser"]
            .as_str()
            .filter(|key| self.keys.iter().any(|allowed| allowed == *key))
            .ok_or_else(unavailable)?
            .to_owned();
        let app = self.app.clone();
        let thread = self.thread.clone();
        Ok(owlagent::harness::tools::ValidatedInvocation::local(
            args,
            move |call| {
                Box::pin(async move {
                    let app = app
                        .upgrade()
                        .filter(|_| !call.is_cancelled())
                        .ok_or_else(unavailable)?;
                    let result =
                        observe_handback(&app, &thread, &key).map_err(|_| unavailable())?;
                    Ok(vec![owlagent::Content::Text(result.to_string())])
                })
            },
        ))
    }
}

pub(crate) fn observe_handback(app: &Shared, thread: &str, key: &str) -> Result<Value> {
    let slot = app.browsers.slot(app, key)?;
    Ok(
        match slot
            .runtime
            .register_handback_notice(thread, notify(app, key, &slot))
        {
            HandbackRegistration::AlreadyAvailable => json!({"status":"available"}),
            HandbackRegistration::Registered { control_epoch } => {
                json!({"status":"registered","control_epoch":control_epoch})
            }
            HandbackRegistration::Retired => json!({"status":"retired"}),
        },
    )
}
struct DesktopTransport {
    sink: AsyncMutex<SplitSink<WebSocket, Message>>,
    rx: AsyncMutex<mpsc::Receiver<String>>,
    closed: CancellationToken,
}
impl Wire for DesktopTransport {
    fn send(
        &self,
        message: String,
        permit: Option<CdpSendPermit>,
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
            let mut dispatch = || {
                sink.as_mut()
                    .start_send(msg.take().unwrap())
                    .map_err(|_| unknown)
            };
            if let Some(permit) = permit {
                permit.commit(dispatch)?;
            } else {
                dispatch()?;
            }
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
async fn list(State(app): State<Shared>) -> ApiResult<impl axum::response::IntoResponse> {
    let data = inventory(&app);
    let content = serde_json::to_vec(&data).context("encode browser inventory")?;
    let tag = format!("\"{}\"", crate::checkpoint::hash(&content));
    Ok(([(header::ETAG, tag)], Json(data)))
}

pub(crate) fn inventory(app: &Shared) -> owlagent_protocol::BrowserInventory {
    use owlagent_protocol::{
        BrowserControl, BrowserInventory, BrowserInventoryItem, DesktopAvailability,
    };
    let browsers = app
        .browsers
        .keys(app)
        .into_iter()
        .map(|key| {
            let slot = app.browsers.0.lock().unwrap().get(&key).cloned();
            let control = match slot
                .as_ref()
                .map_or(ControlState::Automated, |slot| slot.runtime.control_state())
            {
                ControlState::Automated => BrowserControl::Automated,
                ControlState::Draining => BrowserControl::Draining,
                ControlState::Human => BrowserControl::Human,
                ControlState::Handback => BrowserControl::Handback,
                ControlState::Retired => BrowserControl::Retired,
            };
            BrowserInventoryItem {
                browser_id: key,
                control,
                control_epoch: slot
                    .as_ref()
                    .map_or(0, |slot| slot.control_epoch.load(Ordering::Acquire)),
            }
        })
        .collect();
    BrowserInventory {
        browsers,
        host_desktop: if crate::envd::LocalEnvdManager::host_desktop_allowed(app) {
            DesktopAvailability::Configured
        } else {
            DesktopAvailability::Unavailable
        },
    }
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
    let slot = Slot::new(
        "desktop".into(),
        shared::Source::new(
            Arc::new(move || {
                let transport = transport.clone();
                Box::pin(async move { Ok(transport as Arc<dyn Wire>) })
            }),
            closed.child_token(),
        ),
    );
    let runtime = slot.runtime.clone();
    {
        let mut slots = app.browsers.0.lock().unwrap();
        require(!slots.contains_key("desktop"), Code::CONFLICT)?;
        slots.insert("desktop".into(), slot.clone());
    }
    app.hub.invalidate("browser", "desktop");
    let (controls, mut queue) = mpsc::channel(4);
    let control = async {
        while let Some(action) = queue.recv().await {
            if slot.control(app, action, None, None).await.is_err() {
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
    app.browsers.0.lock().unwrap().remove("desktop");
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
async fn takeover(
    State(app): State<Shared>,
    Path(key): Path<String>,
    input: Option<Json<owlagent_protocol::BrowserTakeover>>,
) -> ApiResult<Code> {
    if matches!(key.as_str(), "desktop" | "host" | "host-desktop") {
        app.require_computer_sharing()?;
    }
    let slot = app.browsers.slot(&app, &key)?;
    slot.control(
        &app,
        BrowserAction::Takeover,
        None,
        input.and_then(|Json(input)| input.expected_control_epoch),
    )
    .await?;
    app.hub.invalidate("browser", &key);
    Ok(Code::NO_CONTENT)
}
async fn handback(
    State(app): State<Shared>,
    Path(key): Path<String>,
    input: Option<Json<owlagent_protocol::BrowserHandback>>,
) -> ApiResult<Code> {
    if matches!(key.as_str(), "desktop" | "host" | "host-desktop") {
        app.require_computer_sharing()?;
    }
    let (detail, expected) = input.map_or((None, None), |Json(input)| {
        (input.note, input.expected_control_epoch)
    });
    require(
        detail.as_ref().is_none_or(|detail| detail.len() <= 4096),
        Code::BAD_REQUEST,
    )?;
    let slot = app.browsers.slot(&app, &key)?;
    slot.control(&app, BrowserAction::Handback, detail, expected)
        .await?;
    app.hub.invalidate("browser", &key);
    Ok(Code::NO_CONTENT)
}
pub(crate) fn read_computer_head(db: &rusqlite::Connection) -> Result<(Option<String>, u64)> {
    Ok(db
        .query_row("SELECT cut_id,writer_epoch FROM computer_head", [], |r| {
            Ok((r.get(0)?, r.get(1)?))
        })
        .optional()?
        .unwrap_or_default())
}

pub(crate) async fn computer_head(app: &Shared) -> ApiResult<(Option<String>, u64)> {
    Ok(app.db.read(read_computer_head).await?)
}

pub(crate) async fn config(State(app): State<Shared>) -> ApiResult<Json<Value>> {
    let (cut, epoch) = computer_head(&app).await?;
    let c = app.config.borrow();
    Ok(Json(
        json!({"thread_id":"thread_computer","cut_id":cut,"writer_epoch":epoch,"model_id":c.resolved.root.computer.as_ref().and_then(|v| v.model.as_ref())}),
    ))
}
pub(crate) async fn save(
    State(app): State<Shared>,
    Json(input): Json<ComputerCheckpoint>,
) -> ApiResult<Json<Value>> {
    let _session = app.computer.try_lock()?;
    save_computer(&app, input).await.map(Json)
}

pub(crate) async fn save_computer(app: &Shared, input: ComputerCheckpoint) -> ApiResult<Value> {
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
                && cut.base_revision()
                    == if predecessor.is_some() {
                        input.writer_epoch
                    } else {
                        0
                    }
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
            let current = read_computer_head(tx)?;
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
    Ok(result)
}
