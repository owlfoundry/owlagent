use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
};

use futures_util::future::BoxFuture;
use serde_json::{Value, json};
use tokio::{sync::watch, time::Instant};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::{
    BrowserError, BrowserFilePolicy, BrowserScope, BrowserTool, CdpTransport, ControlState,
    Dispatch, HandbackNotice, HandbackRegistration, HumanControlPolicy, WebSocketTransport,
    cdp::{CdpClient, Command},
    human_control::Control,
    scope::{FrameTarget, Page, Pages},
};

/// Host-owned source for one connection incarnation. Configuration methods must
/// be inert; only `ensure_ready` may provision or attach to a browser.
pub trait BrowserSource: Send + Sync + 'static {
    fn ensure_ready(&self) -> BoxFuture<'_, Result<Arc<dyn CdpTransport>, BrowserError>>;
    fn ensure_ready_with_cancel(
        &self,
        cancel: CancellationToken,
    ) -> BoxFuture<'_, Result<Arc<dyn CdpTransport>, BrowserError>> {
        Box::pin(async move {
            tokio::select! {
                biased;
                () = cancel.cancelled() => Err(BrowserError::refused("browser_disconnected")),
                result = self.ensure_ready() => result,
            }
        })
    }
    fn supports(&self, tool: BrowserTool) -> bool {
        tool != BrowserTool::Resize
    }
    fn supports_live(&self, tool: BrowserTool) -> bool {
        self.supports(tool)
    }
    /// Host verifies this exact target has an exclusive native window.
    fn exclusive_resize(&self, _target: &str) -> bool {
        false
    }
}

pub struct WebSocketBrowserSource {
    endpoint: String,
    access: owlagent_core::PrivateNetworkAccess,
}

impl WebSocketBrowserSource {
    /// The Host authorizes the exact endpoint before constructing this source.
    pub fn new(endpoint: impl Into<String>) -> Self {
        Self::new_with_access(endpoint, owlagent_core::PrivateNetworkAccess::Deny)
    }

    pub fn new_with_access(
        endpoint: impl Into<String>,
        access: owlagent_core::PrivateNetworkAccess,
    ) -> Self {
        Self {
            endpoint: endpoint.into(),
            access,
        }
    }
}

impl BrowserSource for WebSocketBrowserSource {
    fn ensure_ready(&self) -> BoxFuture<'_, Result<Arc<dyn CdpTransport>, BrowserError>> {
        Box::pin(async move {
            Ok(
                WebSocketTransport::connect_with_access(&self.endpoint, self.access).await?
                    as Arc<dyn CdpTransport>,
            )
        })
    }
}

type Ready = Result<Arc<CdpClient>, BrowserError>;

/// Explicit physical sharing: aliases carrying the same `Arc` share readiness,
/// target ownership, and the control gate. A new runtime is a new generation.
pub struct BrowserRuntime {
    pub(super) id: Uuid,
    source: Arc<dyn BrowserSource>,
    pub(super) control: Arc<Control>,
    pub(super) pages: Arc<Mutex<Pages>>,
    pub(super) discovery: tokio::sync::OnceCell<()>,
    ready: watch::Sender<Option<Ready>>,
    started: Mutex<bool>,
    reconnect: tokio::sync::Mutex<()>,
    pub(super) retired: CancellationToken,
}

enum RecoveryStage {
    AwaitingSnapshot,
    Buffering(Vec<(String, Value)>),
    Overflow,
    Installed,
}

impl RecoveryStage {
    fn buffer(&mut self, session: Option<&str>, method: &str, args: Value) {
        if let Self::Buffering(events) = self
            && session.is_none()
            && matches!(
                method,
                "Target.targetCreated" | "Target.targetDestroyed" | "Target.targetInfoChanged"
            )
        {
            if events.len() == 4096 {
                *self = Self::Overflow;
            } else {
                events.push((method.to_owned(), args));
            }
        }
    }
}

impl BrowserRuntime {
    #[must_use]
    pub fn new(source: Arc<dyn BrowserSource>) -> Arc<Self> {
        let id = Uuid::new_v4();
        Arc::new(Self {
            id,
            source,
            control: Control::new(id),
            pages: Arc::default(),
            discovery: tokio::sync::OnceCell::new(),
            ready: watch::Sender::new(None),
            started: Mutex::new(false),
            reconnect: tokio::sync::Mutex::new(()),
            retired: CancellationToken::new(),
        })
    }

    #[must_use]
    pub fn control_state(&self) -> ControlState {
        self.control.current().state
    }

    /// Close automation admission and wait for dispatched commands to drain.
    ///
    /// # Errors
    /// The runtime was retired, the epoch changed, or dispatched work did not drain.
    pub async fn takeover(&self) -> Result<(), BrowserError> {
        if let Ok(result) =
            tokio::time::timeout(super::COMMAND_TIMEOUT, self.control.takeover()).await
        {
            result
        } else {
            self.retire();
            Err(BrowserError::refused("browser_control_drain_timeout"))
        }
    }

    /// Call only once Host viewer input is revoked.
    ///
    /// # Errors
    /// The runtime has not entered human control.
    pub fn handback(&self) -> Result<(), BrowserError> {
        self.control.handback()
    }

    /// Confirm the Host resolved held input on the exact native target during human control.
    /// No input is sent by this method. Call it before handback.
    ///
    /// # Errors
    /// The runtime is not under human control or the target no longer exists.
    /// # Panics
    /// Panics if an internal browser state lock is poisoned.
    pub fn confirm_input_reconciled(&self, target_id: &str) -> Result<(), BrowserError> {
        self.control.while_human(|| {
            self.pages
                .lock()
                .expect("browser pages lock")
                .confirm_input_reconciled(target_id)
        })
    }

    /// Register once per Host thread and current closed control epoch. The callback
    /// runs outside the control lock on handback and should queue work without blocking.
    #[must_use]
    pub fn register_handback_notice(
        &self,
        thread_id: &str,
        notify: Arc<dyn Fn(HandbackNotice) + Send + Sync>,
    ) -> HandbackRegistration {
        self.control.register_current(thread_id, notify)
    }

    /// Irreversibly close admission and cancel pending readiness.
    ///
    /// # Panics
    /// Panics if the readiness lock is poisoned.
    pub fn retire(&self) {
        let _connection = self.started.lock().expect("browser readiness lock");
        self.control.retire();
        self.retired.cancel();
        if let Some(Ok(client)) = self.ready.borrow().as_ref() {
            client.retire();
        }
    }

    fn start(self: &Arc<Self>) {
        let mut started = self.started.lock().expect("browser readiness lock");
        if *started {
            return;
        }
        *started = true;
        let source = self.source.clone();
        let runtime = Arc::downgrade(self);
        let cancel = self.retired.clone();
        tokio::spawn(async move {
            // The flight owns cleanup even if the first or last waiter leaves.
            let result = source.ensure_ready_with_cancel(cancel).await;
            let Some(runtime) = runtime
                .upgrade()
                .filter(|runtime| !runtime.retired.is_cancelled())
            else {
                if let Ok(transport) = result {
                    let _ = tokio::time::timeout(super::COMMAND_TIMEOUT, transport.close()).await;
                }
                return;
            };
            let _connection = runtime.started.lock().expect("browser readiness lock");
            let result = result
                .map(|transport| runtime.client(transport, None, Arc::new(AtomicBool::new(true))));
            if runtime.retired.is_cancelled()
                && let Ok(client) = &result
            {
                client.retire();
            }
            runtime.ready.send_replace(Some(result));
        });
    }

    fn client(
        self: &Arc<Self>,
        transport: Arc<dyn CdpTransport>,
        recovery: Option<Arc<Mutex<RecoveryStage>>>,
        published: Arc<AtomicBool>,
    ) -> Arc<CdpClient> {
        let owner = Arc::downgrade(self);
        let disconnected = owner.clone();
        CdpClient::new(
            transport,
            Arc::new(move |session, method, args| {
                if let Some(recovery) = &recovery {
                    let mut stage = recovery.lock().expect("browser recovery lock");
                    if !matches!(*stage, RecoveryStage::Installed) {
                        stage.buffer(session, method, args);
                        return;
                    }
                }
                if let Some(runtime) = owner.upgrade() {
                    let over_limit = {
                        let mut pages = runtime.pages.lock().expect("browser pages lock");
                        pages.event(session, method, &args);
                        pages.over_limit(session)
                    };
                    if over_limit {
                        runtime.retire();
                    }
                }
            }),
            move || {
                if let Some(runtime) = disconnected.upgrade() {
                    let _connection = runtime.started.lock().expect("browser readiness lock");
                    if published.load(Ordering::Acquire) {
                        runtime.control.retire();
                        runtime
                            .ready
                            .send_replace(Some(Err(BrowserError::refused("browser_disconnected"))));
                    }
                }
            },
        )
    }

    /// Recover a disconnected runtime using a fresh Host-authorized connection to the same browser.
    /// Surviving targets keep their ownership. This resets CDP sessions and expires all old refs.
    ///
    /// # Errors
    /// An explicitly retired or still-connected runtime cannot recover. The supplied carrier
    /// must respond to discovery and target enumeration before automated admission reopens.
    ///
    /// # Panics
    /// Panics if an internal browser state lock is poisoned.
    pub async fn replace_connection(
        self: &Arc<Self>,
        transport: Arc<dyn CdpTransport>,
    ) -> Result<(), BrowserError> {
        let _reconnect = self.reconnect.lock().await;
        let disconnected = || BrowserError::refused("browser_disconnected");
        if self.retired.is_cancelled() || self.control_state() != ControlState::Retired {
            return Err(BrowserError::refused("browser_recovery_unavailable"));
        }
        let recovery = Arc::new(Mutex::new(RecoveryStage::AwaitingSnapshot));
        let snapshot_boundary = recovery.clone();
        let installed = Arc::new(AtomicBool::new(false));
        let client = self.client(transport, Some(recovery.clone()), installed.clone());
        let deadline = Instant::now() + super::COMMAND_TIMEOUT;
        let command = |method, params, late| Command {
            session: None,
            method,
            params,
            deadline,
            cancel: &self.retired,
            dialog: None,
            lost: None,
            admission: Box::new(|commit| commit()),
            late,
        };
        client
            .command(command(
                "Target.setDiscoverTargets",
                json!({"discover":true,"filter":[{"type":"page"}]}),
                None,
            ))
            .await?;
        let result = client
            .command(command(
                "Target.getTargets",
                json!({}),
                Some(Box::new(move |result: &super::cdp::ResultValue| {
                    if result.is_ok() {
                        *snapshot_boundary.lock().expect("browser recovery lock") =
                            RecoveryStage::Buffering(Vec::new());
                    }
                })),
            ))
            .await?;
        let infos = result["targetInfos"]
            .as_array()
            .filter(|infos| infos.len() <= 4096)
            .ok_or_else(|| BrowserError::refused("browser_cdp_invalid_message"))?;
        let _connection = self.started.lock().expect("browser readiness lock");
        if self.retired.is_cancelled() || client.is_retired() {
            return Err(disconnected());
        }
        {
            let mut stage = recovery.lock().expect("browser recovery lock");
            let RecoveryStage::Buffering(events) = &mut *stage else {
                return Err(BrowserError::refused("browser_recovery_unavailable"));
            };
            let mut pages = self.pages.lock().expect("browser pages lock");
            pages.reconcile(infos);
            for (method, args) in events.drain(..) {
                pages.event(None, &method, &args);
            }
            *stage = RecoveryStage::Installed;
        }
        self.ready.send_replace(Some(Ok(client)));
        installed.store(true, Ordering::Release);
        self.control.reconnect()
    }

    pub(super) async fn ready(
        self: &Arc<Self>,
        deadline: Instant,
        cancel: &CancellationToken,
    ) -> Ready {
        if self.retired.is_cancelled() {
            return Err(BrowserError::refused("browser_disconnected"));
        }
        self.start();
        let mut changed = self.ready.subscribe();
        loop {
            if let Some(result) = changed.borrow_and_update().as_ref() {
                return result.clone();
            }
            tokio::select! {
                biased;
                () = self.retired.cancelled() => return Err(BrowserError::refused("browser_disconnected")),
                () = cancel.cancelled() => return Err(BrowserError::refused("browser_cancelled")),
                () = tokio::time::sleep_until(deadline) => return Err(BrowserError::refused("browser_deadline")),
                _ = changed.changed() => {},
            }
        }
    }

    pub(super) fn dispatch_scope(
        self: &Arc<Self>,
        scope: Arc<BrowserScope>,
        deadline: Instant,
        cancel: CancellationToken,
    ) -> DispatchScope {
        DispatchScope {
            runtime: self.clone(),
            epoch: self.control.current().epoch,
            scope,
            deadline,
            cancel,
            authorize: None,
            effect: None,
            consume_reads: false,
            evidence: None,
            yielded: None,
        }
    }

    pub(super) fn exclusive_resize(&self, target: &str) -> bool {
        self.source.exclusive_resize(target)
    }

    fn status(&self) -> &'static str {
        match self.control_state() {
            ControlState::Retired => "disconnected",
            ControlState::Draining | ControlState::Human | ControlState::Handback => {
                "human_control"
            }
            ControlState::Automated => match self.ready.borrow().as_ref() {
                None => "unchecked",
                Some(Ok(_)) => "connected",
                Some(Err(_)) => "disconnected",
            },
        }
    }
}

impl Drop for BrowserRuntime {
    fn drop(&mut self) {
        self.retire();
    }
}

#[derive(Clone)]
pub(super) struct DispatchScope {
    pub runtime: Arc<BrowserRuntime>,
    pub scope: Arc<BrowserScope>,
    pub epoch: u64,
    pub deadline: Instant,
    pub cancel: CancellationToken,
    pub authorize: Option<Arc<dyn Fn() -> bool + Send + Sync>>,
    pub effect: Option<Arc<super::tools::EffectFence>>,
    pub consume_reads: bool,
    pub evidence: Option<Arc<Mutex<Dispatch>>>,
    pub yielded: Option<super::tools::Current>,
}

#[derive(Default)]
pub(super) struct CommandTarget {
    pub session: Option<Arc<str>>,
    pub page: Option<Arc<Page>>,
    pub page_revision: Option<u64>,
    pub document: Option<super::scope::DocumentTarget>,
    pub visual_revision: Option<u64>,
    pub frame: Option<FrameTarget>,
    pub origin: Option<String>,
    pub mutation: bool,
    pub close_page: bool,
    pub dialog_reply: Option<Uuid>,
    pub cleanup: CleanupMode,
    pub late: Option<super::cdp::LateReply>,
    pub permit: Option<super::cdp::Admission>,
}

#[derive(Clone, Copy, Default, Eq, PartialEq)]
pub(super) enum CleanupMode {
    #[default]
    None,
    Scope,
    Input,
}

struct Inflight {
    control: Arc<Control>,
    activity: Arc<super::scope::ScopeActivity>,
    admitted: Arc<AtomicBool>,
    cleanup: CleanupMode,
}

impl Drop for Inflight {
    fn drop(&mut self) {
        if self.admitted.load(Ordering::Acquire) {
            self.activity.finish_send(self.cleanup);
            self.control.finish();
        }
    }
}

impl DispatchScope {
    fn authorized(&self) -> bool {
        self.authorize.as_ref().is_none_or(|check| check())
    }

    pub fn check_yield(&self) -> Result<(), BrowserError> {
        if self.yielded.as_ref().is_some_and(|check| check()) {
            return Err(BrowserError::refused("steering"));
        }
        Ok(())
    }

    pub fn check_effect(&self, start: bool) -> Result<(), BrowserError> {
        self.effect
            .as_ref()
            .map_or(Ok(()), |effect| effect.require(start))
    }

    pub fn local<T>(
        &self,
        work: impl FnOnce() -> Result<T, BrowserError>,
    ) -> Result<T, BrowserError> {
        self.runtime.control.local(self.epoch, || {
            self.scope.activity.local(|| {
                if self.cancel.is_cancelled() {
                    return Err(BrowserError::refused("browser_cancelled"));
                }
                if Instant::now() >= self.deadline {
                    return Err(BrowserError::refused("browser_deadline"));
                }
                if !self.authorized() {
                    return Err(BrowserError::refused("browser_permission_denied"));
                }
                work()
            })
        })
    }

    pub async fn command(
        &self,
        method: &str,
        params: Value,
        mut target: CommandTarget,
    ) -> super::cdp::ResultValue {
        self.check_yield()?;
        let cdp = self.runtime.ready(self.deadline, &self.cancel).await?;
        let count = Arc::new(AtomicBool::new(false));
        let control = self.runtime.control.clone();
        let epoch = self.epoch;
        let activity = self.scope.activity.clone();
        let authorize = self.authorize.clone();
        let effect = self.effect.clone();
        let consume_reads = self.consume_reads;
        let yielded = self.yielded.clone();
        let session = target.session.take();
        let late = target.late.take();
        let mut permit = target.permit.take();
        let cleanup = target.cleanup;
        let mut inflight = Some(Inflight {
            control: control.clone(),
            activity: activity.clone(),
            admitted: count.clone(),
            cleanup,
        });
        // Creation and a committed input release still need a correlated reply for cleanup.
        let drain_reply = (method == "Target.createTarget"
            || cleanup == CleanupMode::Input
            || (method.starts_with("Input.")
                && matches!(
                    params["type"].as_str(),
                    Some("keyDown" | "rawKeyDown" | "mousePressed")
                )))
        .then(|| inflight.take().expect("command activity"));
        let late = (drain_reply.is_some() || late.is_some()).then(|| {
            Box::new(move |result: &super::cdp::ResultValue| {
                let _drain_reply = drain_reply;
                if let Some(late) = late {
                    late(result);
                }
            }) as super::cdp::LateReply
        });
        // A target can disappear before its browser-level close reply. Its
        // page-local signal is not evidence of an interrupted close command.
        let dialog = if target.dialog_reply.is_some() || target.close_page {
            None
        } else {
            target.page.as_ref().map(|page| page.dialog_signal())
        };
        let lost = target
            .page
            .as_ref()
            .filter(|_| !target.close_page)
            .map(|page| page.destroyed_signal());
        let result = cdp.command(Command {
            session: session.as_ref(), method, params, deadline: self.deadline, cancel: &self.cancel, dialog: dialog.as_ref(), lost: lost.as_ref(),
            late,
            admission: Box::new(move |commit| {
                control.admit(epoch, cleanup == CleanupMode::Input, || {
                    if yielded.as_ref().is_some_and(|yielded| yielded()) {
                        return Err(BrowserError::refused("steering"));
                    }
                    if authorize.as_ref().is_some_and(|authorize| !authorize()) { return Err(BrowserError::refused("browser_permission_denied")); }
                    activity.admit_send(cleanup, &mut || {
                        let mut execute = || {
                            let commit = &mut || {
                                if cleanup == CleanupMode::None && let Some(effect) = &effect {
                                    effect.require(target.mutation || consume_reads)?;
                                }
                                commit()
                            };
                            let result = match permit.take() { Some(permit) => permit(commit), None => commit() };
                            if !matches!(result, Err(error) if error.dispatch == super::Dispatch::NotDispatched) {
                                count.store(true, Ordering::Release);
                            }
                            result
                        };
                        if let Some(page) = &target.page { page.admit(&target, execute) } else { execute() }
                    })
                })
            }),
        }).await;
        if let Some(evidence) = &self.evidence {
            let mut prior = evidence.lock().expect("browser dispatch evidence");
            let current = result
                .as_ref()
                .map_or_else(|error| error.dispatch, |_| Dispatch::Dispatched);
            if current == Dispatch::Unknown
                || (*prior == Dispatch::NotDispatched && current == Dispatch::Dispatched)
            {
                *prior = current;
            }
        }
        result
    }
}

pub struct BrowserBinding {
    pub browser_key: String,
    pub scope: Arc<BrowserScope>,
    pub supported_tools: Option<BTreeSet<BrowserTool>>,
    pub human_control: HumanControlPolicy,
    pub files: BrowserFilePolicy,
}

impl BrowserBinding {
    pub fn new(browser_key: impl Into<String>, scope: Arc<BrowserScope>) -> Self {
        Self {
            browser_key: browser_key.into(),
            scope,
            supported_tools: None,
            human_control: HumanControlPolicy::default(),
            files: BrowserFilePolicy::default(),
        }
    }

    fn available(&self, tool: BrowserTool) -> bool {
        let runtime = &self.scope.runtime;
        let ready = runtime.ready.borrow().as_ref().map(Result::is_ok);
        !runtime.retired.is_cancelled()
            && ready != Some(false)
            && self.supports(tool, ready == Some(true))
    }

    pub(crate) fn supports(&self, tool: BrowserTool, live: bool) -> bool {
        let source = &self.scope.runtime.source;
        !self.scope.closed.is_cancelled()
            && self
                .supported_tools
                .as_ref()
                .is_none_or(|set| set.contains(&tool))
            && source.supports(tool)
            && (!live || source.supports_live(tool))
    }
}

pub struct BrowserCatalog {
    ordered: Vec<Arc<BrowserBinding>>,
    lookup: BTreeMap<String, usize>,
    default: Option<String>,
}

impl BrowserCatalog {
    /// # Errors
    /// A key is invalid or repeated, or the default does not exist.
    pub fn new(
        bindings: Vec<BrowserBinding>,
        default_browser: Option<String>,
    ) -> Result<Self, BrowserError> {
        let mut lookup = BTreeMap::new();
        for (index, binding) in bindings.iter().enumerate() {
            if binding.browser_key.trim().is_empty()
                || binding.browser_key.len() > 256
                || lookup.insert(binding.browser_key.clone(), index).is_some()
            {
                return Err(BrowserError::refused("browser_catalog_invalid"));
            }
        }
        if default_browser
            .as_ref()
            .is_some_and(|key| !lookup.contains_key(key))
        {
            return Err(BrowserError::refused("browser_catalog_invalid"));
        }
        let default = default_browser
            .or_else(|| (bindings.len() == 1).then(|| bindings[0].browser_key.clone()));
        Ok(Self {
            ordered: bindings.into_iter().map(Arc::new).collect(),
            lookup,
            default,
        })
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.ordered.is_empty()
    }

    pub(crate) fn select(
        &self,
        selector: Option<&str>,
    ) -> Result<Arc<BrowserBinding>, BrowserError> {
        let key = selector
            .or(self.default.as_deref())
            .ok_or_else(|| BrowserError::refused("browser_selector_required"))?;
        self.lookup
            .get(key)
            .map(|index| self.ordered[*index].clone())
            .ok_or_else(|| BrowserError::refused("browser_selector_unavailable"))
    }

    pub(crate) fn offered(&self, enabled: &BTreeSet<BrowserTool>) -> BTreeSet<BrowserTool> {
        enabled
            .iter()
            .copied()
            .filter(|tool| self.ordered.iter().any(|binding| binding.available(*tool)))
            .collect()
    }

    pub(crate) fn projection(&self, enabled: &BTreeSet<BrowserTool>) -> Value {
        let browsers = self.ordered.iter().take(32).map(|binding| {
            let tools: Vec<_> = enabled.iter().filter(|&&tool| binding.available(tool)).map(|tool| tool.name()).collect();
            json!({ "browser_key": binding.browser_key, "tab_access": binding.scope.access, "tools": tools, "status": binding.scope.runtime.status() })
        }).collect::<Vec<_>>();
        json!({"browsers": browsers, "default_browser": self.default, "omitted": self.ordered.len() - browsers.len()})
    }
}
