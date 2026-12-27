//! Fixed-target Envd execution through EIP. The Host prepares and authorizes the carrier.

mod computer;
mod files;
mod process;

pub use owlagent_envd_client as client;

use std::{
    collections::{BTreeSet, HashSet},
    future::Future,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use owlagent_core::BoxFuture;
use owlagent_core::{BytesValue, OperationId};
use owlagent_model::CancellationToken;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::{checkpoint::PortableState, run::EgressPolicy};

use super::{
    Action, EffectContext, EnvironmentBinding, EnvironmentConnector, EnvironmentDescriptor,
    EnvironmentError, EnvironmentExecution, EnvironmentSource, FileRequest, FileResponse,
    PathStyle, PortObservation, PortRequest, ProcessControl, ProcessResult, Result, ShellRequest,
    desktop::{
        ClipboardRead, ComputerActionResult, ComputerAnchor, ComputerDescription, ComputerImage,
        ComputerInput, InputPermit, ObservedComputer, Region,
    },
    path::AbsolutePath,
};
use client::{inventory, protocol, session, transport};
use inventory::Capabilities;
use protocol::{Effect, ErrorKind, Receipt, ReceiptOutcome, ReceiptStage};
use session::{
    Acquire, Device, OriginalOperation, ReadySession, Recovery, SessionEvidence, SessionPolicy,
    fresh_operation,
};
use transport::TransportError as Error;

type Prepare = dyn Fn(Option<String>, CancellationToken) -> BoxFuture<'static, Result<EnvdAccess>>
    + Send
    + Sync;

/// Fixed native scope and the trusted action ceiling.
#[derive(Clone)]
pub struct EnvdConfig {
    pub descriptor: EnvironmentDescriptor,
    /// An empty `path_style` binds the exact Device and Session style on first use.
    /// In that mode omit the descriptor root and cwd and the policy working directory.
    pub policy: SessionPolicy,
    /// A profile selected by the Host; absent means no Shell action.
    pub shell_profile: Option<String>,
}

/// Prepared access to the exact configured Device. No allocation or daemon lifecycle is owned here.
pub struct EnvdAccess {
    pub device: Device,
    pub recovery: Recovery,
    pub previous_owner: Option<ReadySession>,
    /// Resolve opaque, exact references after verifying the original native Session. The Host
    /// keeps these mappings distinct when authorizing a successor Session.
    pub references: Arc<SessionReferences>,
}

pub type SessionReferences = dyn Fn(&SessionEvidence) -> Result<EnvdReferences> + Send + Sync;

pub struct EnvdReferences {
    pub effect_session: String,
    pub recovery_key: Option<String>,
}

/// Inert Envd mount binding. A Host may reuse one initialized Device across many mounts.
#[derive(Clone)]
pub struct EnvdEnvironmentSource {
    config: EnvdConfig,
    prepare: Arc<Prepare>,
    desktop: Arc<computer::Journal>,
}

impl EnvdEnvironmentSource {
    /// # Errors
    /// Rejects an invalid fixed scope without opening or preparing the target.
    pub fn new(mut config: EnvdConfig, prepare: Arc<Prepare>) -> Result<Self> {
        let d = &mut config.descriptor;
        if !d.target.valid() || !config.policy.configuration.is_object() {
            return Err(EnvironmentError::InvalidCatalog);
        }
        if config.policy.path_style.is_empty() {
            if !d.root.is_empty()
                || !d.cwd.is_empty()
                || config
                    .policy
                    .configuration
                    .get("working_directory")
                    .is_some()
            {
                return Err(EnvironmentError::InvalidCatalog);
            }
        } else {
            let root = AbsolutePath::parse(d.style, &d.root)?;
            if serde_json::to_value(d.style).map_err(|_| EnvironmentError::InvalidCatalog)?
                != config.policy.path_style
            {
                return Err(EnvironmentError::InvalidCatalog);
            }
            if let Some(cwd) = config.policy.configuration.get("working_directory") {
                let cwd = from_eip_path(
                    d.style,
                    cwd.as_str().ok_or(EnvironmentError::InvalidCatalog)?,
                )?;
                if !d.cwd.is_empty() && AbsolutePath::parse(d.style, &d.cwd)? != cwd {
                    return Err(EnvironmentError::InvalidCatalog);
                }
                d.cwd = cwd.to_string();
            } else if !d.cwd.is_empty() {
                d.cwd = AbsolutePath::parse(d.style, &d.cwd)?.to_string();
                config.policy.configuration["working_directory"] =
                    json!(to_eip_path(d.style, &d.cwd)?);
            }
            if !d.cwd.is_empty()
                && AbsolutePath::parse(d.style, &d.cwd)?
                    .suffix(&root)
                    .is_none()
            {
                return Err(EnvironmentError::InvalidCatalog);
            }
        }
        let commands = config.policy.configuration["commands"] != false;
        d.actions.retain(|action| {
            requirements(*action).is_some_and(|methods| {
                commands
                    || !methods
                        .iter()
                        .any(|name| name.starts_with("process.") || name.starts_with("output."))
            }) && (*action != Action::Shell || config.shell_profile.is_some())
        });
        d.hard_deadline &= d.actions.contains(&Action::Shell);
        Ok(Self {
            config,
            prepare,
            desktop: Arc::default(),
        })
    }
    /// Retrieve the original native Desktop receipt after the Host reattaches the exact Session.
    /// This read does not replay input or establish that input cleanup completed.
    ///
    /// # Errors
    /// Returns unresolved evidence when correlation is absent or the receipt cannot be verified.
    pub async fn reconcile_computer_receipt(
        &self,
        session: &ReadySession,
        operation: &OperationId,
    ) -> Result<Receipt> {
        self.desktop.receipt(session, operation).await
    }

    /// Retire the original receipt lookup after the Host independently confirms native input cleanup.
    /// Use the terminal receipt from [`Self::reconcile_computer_receipt`] for the exact Session.
    /// # Errors
    /// Rejects absent correlation, mismatched identity and nonterminal evidence.
    pub fn acknowledge_computer_cleanup(
        &self,
        session: &ReadySession,
        receipt: &Receipt,
    ) -> Result<()> {
        self.desktop.acknowledge_cleanup(session, receipt)
    }
}

// EIP encodes drive and UNC anchors with protocol prefixes.
fn to_eip_path(style: PathStyle, path: &str) -> Result<String> {
    let path = AbsolutePath::parse(style, path)?.to_string();
    Ok(match style {
        PathStyle::Posix => path,
        PathStyle::Windows => path
            .strip_prefix("//")
            .map_or_else(|| format!("/{path}"), |share| format!("/UNC/{share}")),
    })
}

fn from_eip_path(style: PathStyle, path: &str) -> Result<AbsolutePath> {
    let style_name = match style {
        PathStyle::Posix => "posix",
        PathStyle::Windows => "windows",
    };
    if !session::is_eip_working_directory(style_name, path) {
        return Err(EnvironmentError::Unrepresentable);
    }
    if style == PathStyle::Posix {
        return AbsolutePath::parse(style, path);
    }
    let native = path
        .strip_prefix("/UNC/")
        .map_or_else(|| path[1..].to_owned(), |share| format!("//{share}"));
    AbsolutePath::parse(style, &native).map_err(|_| EnvironmentError::Unrepresentable)
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Portable {
    recovery_key: Option<String>,
}

fn portable_key(state: Option<&PortableState>) -> Result<Option<String>> {
    let Some(state) = state else {
        return Ok(None);
    };
    if state.version != 1 || !state.refs.is_empty() {
        return Err(EnvironmentError::State);
    }
    let BytesValue::Inline(payload) = &state.payload else {
        return Err(EnvironmentError::State);
    };
    if payload.len() > 4096 {
        return Err(EnvironmentError::State);
    }
    let data: Portable = serde_json::from_slice(payload).map_err(|_| EnvironmentError::State)?;
    if data
        .recovery_key
        .as_deref()
        .is_some_and(|key| !valid_ref(key))
    {
        return Err(EnvironmentError::State);
    }
    Ok(data.recovery_key)
}

fn valid_ref(value: &str) -> bool {
    !value.is_empty() && value.len() <= 512 && !value.chars().any(char::is_control)
}

impl EnvironmentSource for EnvdEnvironmentSource {
    fn native_paths_pending(&self) -> bool {
        self.config.policy.path_style.is_empty()
    }

    fn descriptor(&self) -> EnvironmentDescriptor {
        self.config.descriptor.clone()
    }

    fn validate_state(
        &self,
        binding: &EnvironmentBinding,
        state: Option<&PortableState>,
    ) -> Result<()> {
        if binding.target != self.config.descriptor.target {
            return Err(EnvironmentError::State);
        }
        portable_key(state).map(|_| ())
    }

    fn ensure_ready(
        &self,
        restored: Option<PortableState>,
        cancellation: CancellationToken,
    ) -> BoxFuture<'_, Result<Box<dyn EnvironmentConnector>>> {
        Box::pin(async move {
            let recovery_key = portable_key(restored.as_ref())?;
            let access = (self.prepare)(recovery_key.clone(), cancellation).await?;
            Ok(Box::new(Connector {
                config: self.config.clone(),
                access,
                recovery_key,
                desktop: self.desktop.clone(),
            }) as Box<dyn EnvironmentConnector>)
        })
    }
}

struct Connector {
    config: EnvdConfig,
    access: EnvdAccess,
    recovery_key: Option<String>,
    desktop: Arc<computer::Journal>,
}

impl EnvironmentConnector for Connector {
    fn open(
        self: Box<Self>,
        cancellation: CancellationToken,
    ) -> BoxFuture<'static, Result<Box<dyn EnvironmentExecution>>> {
        Box::pin(async move {
            let Self {
                mut config,
                access,
                recovery_key,
                desktop,
            } = *self;
            let expected = &config.descriptor.target;
            if expected.target != access.device.identity().id
                || expected.generation != access.device.identity().generation.to_string()
            {
                return Err(EnvironmentError::Stale);
            }
            if config.policy.path_style.is_empty() {
                let style = access.device.native_descriptor()["path_style"]
                    .as_str()
                    .ok_or(EnvironmentError::Stale)?;
                config.descriptor.style = match style {
                    "posix" => PathStyle::Posix,
                    "windows" => PathStyle::Windows,
                    _ => return Err(EnvironmentError::Stale),
                };
                config.policy.path_style = style.to_owned();
            }
            let mode = if recovery_key.is_some() {
                Acquire::Exact
            } else {
                Acquire::Ordinary
            };
            let session = tokio::select! {
                biased;
                () = cancellation.cancelled() => return Err(EnvironmentError::Cancelled),
                result = access.device.acquire(&config.policy, access.recovery, mode, access.previous_owner.as_ref()) => result.map_err(|error| session_error(&error))?,
            };
            match Execution::bind(
                config,
                &session,
                recovery_key.as_deref(),
                &access.references,
                desktop,
            ) {
                Ok(execution) => Ok(Box::new(execution) as Box<dyn EnvironmentExecution>),
                Err(error) => {
                    session
                        .close()
                        .await
                        .map_err(|error| session_error(&error))?;
                    Err(error)
                }
            }
        })
    }
}

struct Execution {
    descriptor: EnvironmentDescriptor,
    session: ReadySession,
    refs: EnvdReferences,
    profile: Option<(String, u64)>,
    owned_processes: Mutex<HashSet<String>>,
    desktop: Arc<computer::Journal>,
    cleanup_failed: Arc<AtomicBool>,
}

impl Execution {
    fn bind(
        config: EnvdConfig,
        session: &ReadySession,
        restored: Option<&str>,
        references: &Arc<SessionReferences>,
        desktop: Arc<computer::Journal>,
    ) -> Result<Self> {
        let native = session.evidence().descriptor();
        let profile = config.shell_profile.and_then(|id| {
            let mut profiles = native["shell_profiles"]
                .as_array()?
                .iter()
                .filter(|item| item["profile_id"] == id);
            let max = profiles.next()?.get("max_script_bytes")?.as_u64()?;
            profiles.next().is_none().then_some((id, max))
        });
        let mut descriptor = config.descriptor;
        descriptor.cwd =
            from_eip_path(descriptor.style, string(native, "working_directory")?)?.to_string();
        descriptor.shell_egress = egress(native);
        descriptor.actions.retain(|action| {
            requirements(*action).is_some_and(|methods| has(session.methods(), methods))
                && match action {
                    Action::Shell => profile.is_some(),
                    Action::Interrupt => native["execution_features"]["signal_interrupt"] == true,
                    Action::Terminate => native["execution_features"]["signal_terminate"] == true,
                    _ => true,
                }
        });
        descriptor.hard_deadline &= descriptor.actions.contains(&Action::Shell);
        let refs = references(session.evidence())?;
        if !valid_ref(&refs.effect_session)
            || refs
                .recovery_key
                .as_deref()
                .is_some_and(|key| !valid_ref(key))
            || restored.is_some_and(|key| refs.recovery_key.as_deref() != Some(key))
        {
            return Err(EnvironmentError::State);
        }
        Ok(Self {
            descriptor,
            session: session.clone(),
            refs,
            profile,
            owned_processes: Mutex::default(),
            desktop,
            cleanup_failed: Arc::new(AtomicBool::new(false)),
        })
    }

    fn require(&self, action: Action) -> Result<()> {
        if self.descriptor.actions.contains(&action) {
            Ok(())
        } else {
            Err(EnvironmentError::Unsupported)
        }
    }

    fn cleanup_failed(&self) {
        self.cleanup_failed.store(true, Ordering::Release);
    }

    fn native_limit(&self, key: &str) -> u64 {
        let session = self.session.evidence().descriptor()["limits"][key].as_u64();
        let device = self.session.device().native_descriptor()["limits"][key].as_u64();
        session
            .zip(device)
            .map_or(0, |(session, device)| session.min(device))
    }

    async fn observe(
        &self,
        name: &str,
        params: Value,
        cancel: &CancellationToken,
    ) -> Result<Value> {
        tokio::select! {
            biased;
            () = cancel.cancelled() => Err(EnvironmentError::Cancelled),
            value = self.query(name, params) => value.map_err(observation_error),
        }
    }

    async fn query(&self, name: &str, mut params: Value) -> std::result::Result<Value, Error> {
        params["context"]["operation_id"] = json!(fresh_operation());
        self.session.call(name, params).await
    }

    fn check_receipt(
        &self,
        value: &Value,
        original: &OriginalOperation<'_>,
        stage: ReceiptStage,
    ) -> Result<Receipt> {
        let receipt: Receipt = serde_json::from_value(value["receipt"].clone())
            .map_err(|_| EnvironmentError::UnknownEffect)?;
        self.session
            .verify_receipt(&receipt, original)
            .map_err(|_| EnvironmentError::UnknownEffect)?;
        if receipt.stage != stage || receipt.outcome != Some(ReceiptOutcome::Succeeded) {
            return Err(EnvironmentError::UnknownEffect);
        }
        Ok(receipt)
    }

    async fn dispatch_mutation<T>(
        &self,
        operation: &OperationId,
        cancel: &CancellationToken,
        call: impl Future<Output = std::result::Result<T, Error>>,
    ) -> std::result::Result<T, Error> {
        const SETTLE: Duration = Duration::from_secs(2);
        tokio::pin!(call);
        tokio::select! {
            biased;
            result = &mut call => result,
            () = cancel.cancelled() => {
                let until = tokio::time::Instant::now() + SETTLE;
                let cancel_request = self.query("operation.cancel", json!({
                    "context": {"timeout_ms": self.native_limit("max_operation_duration_ms").min(2000)},
                    "target_operation_id": operation,
                }));
                // The reply to this new request says only whether interruption was requested.
                let (_, original) = tokio::join!(
                    tokio::time::timeout_at(until, cancel_request),
                    tokio::time::timeout_at(until, &mut call),
                );
                original.unwrap_or(Err(Error::Disconnected))
            }
        }
    }

    async fn mutate(
        &self,
        name: &str,
        mut params: Value,
        cancel: &CancellationToken,
        effect: EffectContext<'_>,
    ) -> Result<Value> {
        params["context"]["operation_id"] = json!(effect.operation);
        let digest = request_digest(name, params.clone())?;
        let original = OriginalOperation {
            id: effect.operation,
            method: name,
            digest: Some(&digest),
        };
        authorize(cancel, effect)?;
        let value = match self
            .dispatch_mutation(effect.operation, cancel, self.session.call(name, params))
            .await
        {
            Ok(value) => value,
            Err(error) => {
                let mut reason = self.mutation_error(&error, &original);
                if reason == EnvironmentError::UnknownEffect
                    && cancel.is_cancelled()
                    && self.session.receipt(&original).await.is_ok_and(|receipt| {
                        receipt.stage == ReceiptStage::Completed && failed_receipt(&receipt)
                    })
                {
                    reason = EnvironmentError::EffectFailed;
                }
                return Err(reason);
            }
        };
        let stage = if name == "process.signal" {
            ReceiptStage::Dispatched
        } else {
            ReceiptStage::Completed
        };
        self.check_receipt(&value, &original, stage)?;
        Ok(value)
    }

    fn error_matches(
        &self,
        error: &protocol::RemoteError,
        original: &OriginalOperation<'_>,
    ) -> bool {
        let identity = self.session.device().identity();
        error
            .device_id
            .as_deref()
            .is_none_or(|id| id == identity.id)
            && error
                .generation
                .is_none_or(|generation| generation == identity.generation.get())
            && error
                .session_id
                .as_deref()
                .is_none_or(|id| id == self.session.selector().id.as_str())
            && error.operation.as_ref().is_none_or(|id| id == original.id)
    }

    fn mutation_error(&self, error: &Error, original: &OriginalOperation<'_>) -> EnvironmentError {
        if let Error::Remote(remote) = error {
            if !self.error_matches(remote, original)
                || remote.dispatch_stage == protocol::DispatchStage::PreDispatch
                    && remote.process.is_some()
            {
                return EnvironmentError::UnknownEffect;
            }
            if let Some(receipt) = &remote.receipt {
                if self.session.verify_receipt(receipt, original).is_err() {
                    return EnvironmentError::UnknownEffect;
                }
                let failed = failed_receipt(receipt);
                if remote.dispatch_stage == protocol::DispatchStage::PreDispatch {
                    return if receipt.stage == ReceiptStage::Accepted && failed {
                        observation_error(error.clone())
                    } else {
                        EnvironmentError::UnknownEffect
                    };
                }
                if receipt.stage == ReceiptStage::Completed && failed {
                    return EnvironmentError::EffectFailed;
                }
            }
        }
        if error.effect() == Effect::NotDispatched {
            observation_error(error.clone())
        } else {
            EnvironmentError::UnknownEffect
        }
    }
}

fn failed_receipt(receipt: &Receipt) -> bool {
    matches!(
        receipt.outcome,
        Some(ReceiptOutcome::Failed | ReceiptOutcome::Cancelled | ReceiptOutcome::TimedOut)
    )
}

impl EnvironmentExecution for Execution {
    fn descriptor(&self) -> EnvironmentDescriptor {
        self.descriptor.clone()
    }
    fn effect_session(&self) -> Option<&str> {
        Some(&self.refs.effect_session)
    }

    #[cfg(feature = "realtime")]
    fn open_screen_stream<'a>(
        &'a self,
        display: &'a str,
        capture: super::desktop::ScreenCapture,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<Box<dyn super::desktop::ScreenStream>>> {
        Box::pin(async move { self.screen(display, capture, &cancel).await })
    }

    fn read_accessibility(
        &self,
        request: super::AccessibilityRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        Box::pin(async move { self.read_desktop_accessibility(request, &cancel).await })
    }

    fn mutate_accessibility<'a>(
        &'a self,
        request: super::AccessibilityRequest,
        operation: &'a OperationId,
        permit: super::desktop::InputPermit,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<super::AccessibilityMutationResult>> {
        Box::pin(async move {
            self.mutate_desktop_accessibility(request, operation, permit, &cancel)
                .await
        })
    }

    fn describe_computer(
        &self,
        cancel: CancellationToken,
    ) -> BoxFuture<'_, Result<ComputerDescription>> {
        Box::pin(async move { self.describe_desktop(&cancel).await })
    }

    fn observe_computer<'a>(
        &'a self,
        target_id: Option<&'a str>,
        max_dimension: u16,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<ObservedComputer>> {
        Box::pin(async move {
            self.observe_desktop(target_id, max_dimension, &cancel)
                .await
        })
    }

    fn zoom_computer<'a>(
        &'a self,
        anchor: &'a ComputerAnchor,
        region: Region,
        max_dimension: u16,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<ComputerImage>> {
        Box::pin(async move {
            self.zoom_desktop(anchor, region, max_dimension, &cancel)
                .await
        })
    }

    fn input_computer<'a>(
        &'a self,
        anchor: Option<&'a ComputerAnchor>,
        input: &'a ComputerInput,
        operation: &'a OperationId,
        permit: InputPermit,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<ComputerActionResult>> {
        Box::pin(async move {
            self.input_desktop(anchor, input, operation, permit, &cancel)
                .await
        })
    }

    fn read_computer_clipboard(
        &self,
        max_bytes: usize,
        cancel: CancellationToken,
    ) -> BoxFuture<'_, Result<ClipboardRead>> {
        Box::pin(async move { self.read_desktop_clipboard(max_bytes, &cancel).await })
    }

    fn write_computer_clipboard<'a>(
        &'a self,
        text: &'a str,
        operation: &'a OperationId,
        permit: InputPermit,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<ComputerActionResult>> {
        Box::pin(async move {
            self.write_desktop_clipboard(text, operation, permit, &cancel)
                .await
        })
    }

    fn portable_state(&self) -> Result<Option<PortableState>> {
        let payload = serde_json::to_vec(&Portable {
            recovery_key: self.refs.recovery_key.clone(),
        })
        .map_err(|_| EnvironmentError::State)?;
        Ok(Some(PortableState {
            version: 1,
            payload: BytesValue::Inline(payload.into()),
            refs: vec![],
        }))
    }

    fn files(
        &self,
        req: FileRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'_, Result<FileResponse>> {
        Box::pin(async move { self.file(req, &cancel, unmanaged(&fresh_operation())).await })
    }
    fn files_for<'a>(
        &'a self,
        req: FileRequest,
        cancel: CancellationToken,
        effect: EffectContext<'a>,
    ) -> BoxFuture<'a, Result<FileResponse>> {
        Box::pin(async move { self.file(req, &cancel, effect).await })
    }
    fn shell(
        &self,
        req: ShellRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'_, Result<ProcessResult>> {
        Box::pin(async move {
            self.start(req, &cancel, unmanaged(&fresh_operation()))
                .await
        })
    }
    fn shell_for<'a>(
        &'a self,
        req: ShellRequest,
        cancel: CancellationToken,
        effect: EffectContext<'a>,
    ) -> BoxFuture<'a, Result<ProcessResult>> {
        Box::pin(async move { self.start(req, &cancel, effect).await })
    }
    fn process(
        &self,
        req: ProcessControl,
        cancel: CancellationToken,
    ) -> BoxFuture<'_, Result<ProcessResult>> {
        Box::pin(async move {
            if matches!(req.operation, super::ProcessOperation::Release) {
                return self.release_owned(&req.process).await;
            }
            self.control(req, &cancel, unmanaged(&fresh_operation()))
                .await
        })
    }
    fn process_for<'a>(
        &'a self,
        req: ProcessControl,
        cancel: CancellationToken,
        effect: EffectContext<'a>,
    ) -> BoxFuture<'a, Result<ProcessResult>> {
        Box::pin(async move { self.control(req, &cancel, effect).await })
    }
    fn inspect_port(
        &self,
        mut req: PortRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'_, Result<PortObservation>> {
        req.wait = Duration::ZERO;
        Box::pin(async move { self.port(req, &cancel).await })
    }
    fn wait_port(
        &self,
        req: PortRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'_, Result<PortObservation>> {
        Box::pin(async move { self.port(req, &cancel).await })
    }
    fn close(&self) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move {
            if self.drain_processes().await.is_err() {
                self.cleanup_failed();
            }
            self.session
                .close()
                .await
                .map_err(|error| session_error(&error))?;
            if self.cleanup_failed.load(Ordering::Acquire) {
                Err(EnvironmentError::Cleanup)
            } else {
                Ok(())
            }
        })
    }
}

impl Execution {
    async fn port(&self, req: PortRequest, cancel: &CancellationToken) -> Result<PortObservation> {
        let target = json!({"protocol": "tcp", "address": "loopback", "port": req.port});
        let mut timed_out = false;
        let result = if req.wait.is_zero() {
            self.require(Action::PortInspect)?;
            self.observe("port.inspect", json!({"target": target}), cancel)
                .await?
        } else {
            self.require(Action::PortWait)?;
            let timeout_ms = millis(req.wait)?.min(self.native_limit("max_operation_duration_ms"));
            let pending = self.query("port.wait", json!({"context":{"timeout_ms": timeout_ms}, "target": target, "desired_status": "listening"}));
            tokio::select! {
                biased;
                () = cancel.cancelled() => return Err(EnvironmentError::Cancelled),
                result = pending => match result {
                    Ok(value) => value,
                    Err(Error::Remote(error)) if error.kind == ErrorKind::Timeout => {
                        timed_out = true;
                        self.observe("port.inspect", json!({"target":target}), cancel).await?
                    }
                    Err(error) => return Err(observation_error(error)),
                },
            }
        };
        let observation = &result["observation"];
        if observation["target"] != target
            || req
                .process
                .as_deref()
                .is_some_and(|handle| observation["managed_process"] != handle)
        {
            return Err(EnvironmentError::Unavailable);
        }
        let listening = match observation["status"].as_str() {
            Some("listening") => true,
            Some("not_listening") => false,
            _ => return Err(EnvironmentError::Unavailable),
        };
        Ok(PortObservation {
            port: req.port,
            listening,
            timed_out,
        })
    }
}

fn requirements(action: Action) -> Option<&'static [&'static str]> {
    Some(match action {
        Action::Stat => &["file.stat"],
        Action::Read | Action::Stream | Action::CopySource => {
            &["file.open_reader", "file.close_reader"]
        }
        Action::List => &["file.list"],
        Action::Search => &["file.search"],
        Action::Write | Action::CopyDestination => &[
            "file.open_writer",
            "file.abort_writer",
            "file.commit_writer",
            "receipt.get",
        ],
        Action::Move => &["file.stat", "file.move"],
        Action::Remove => &["file.stat", "file.remove"],
        Action::Shell => &[
            "process.start",
            "process.inspect",
            "process.wait",
            "process.resolve_start",
            "receipt.get",
            "process.kill",
            "process.release",
            "output.read",
            "output.release",
        ],
        Action::Inspect => &["process.inspect"],
        Action::Wait => &["process.wait", "process.inspect", "output.read"],
        Action::Input => &["process.write_stdin"],
        Action::Eof => &["process.close_stdin"],
        Action::Kill => &["process.kill"],
        Action::Release => &[
            "process.inspect",
            "process.wait",
            "process.kill",
            "process.release",
            "output.release",
        ],
        Action::Interrupt | Action::Terminate => &["process.signal"],
        Action::PortInspect => &["port.inspect"],
        Action::PortWait => &["port.wait", "port.inspect"],
        Action::ComputerDescribe => &["computer.describe"],
        Action::ComputerObserve => &["computer.observe", "computer.close_observation"],
        Action::ComputerZoom => &["computer.zoom", "computer.close_observation"],
        Action::ComputerClick => &["computer.click", "receipt.get"],
        Action::ComputerMove => &["computer.move", "receipt.get"],
        Action::ComputerDrag => &["computer.drag", "receipt.get"],
        Action::ComputerScroll => &["computer.describe", "computer.scroll", "receipt.get"],
        Action::ComputerTypeText => &["computer.type_text", "receipt.get"],
        Action::ComputerPressKeys => &["computer.press_keys", "receipt.get"],
        Action::ComputerReadClipboard => &["computer.read_clipboard"],
        Action::ComputerWriteClipboard => &["computer.write_clipboard", "receipt.get"],
        Action::Patch | Action::Discover => return None,
        accessibility => accessibility.accessibility_requirements(),
    })
}

fn has(capabilities: &Capabilities, names: &[&str]) -> bool {
    names.iter().all(|name| capabilities.require(name).is_ok())
}

fn egress(native: &Value) -> EgressPolicy {
    match native["boundary"]["egress"].as_str() {
        Some("deny") => EgressPolicy::LocalOnly,
        Some("controlled") if native["egress"]["destinations"]["mode"] == "allowlist" => {
            EgressPolicy::AllowedHosts(
                native["egress"]["destinations"]["hosts"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(Value::as_str)
                    .map(str::to_owned)
                    .collect::<BTreeSet<_>>(),
            )
        }
        _ => EgressPolicy::Unrestricted,
    }
}

fn session_error(error: &session::SessionError) -> EnvironmentError {
    match error {
        session::SessionError::Cleanup => EnvironmentError::Cleanup,
        session::SessionError::Policy => EnvironmentError::Stale,
        session::SessionError::Absent => EnvironmentError::State,
        _ => EnvironmentError::Unavailable,
    }
}

fn observation_error(error: Error) -> EnvironmentError {
    match error {
        Error::Local(
            protocol::ProtocolError::UnsupportedMethod | protocol::ProtocolError::UnknownMethod,
        ) => EnvironmentError::Unsupported,
        Error::Local(protocol::ProtocolError::Budget | protocol::ProtocolError::TooLarge) => {
            EnvironmentError::Limit
        }
        Error::Attachment => EnvironmentError::Stale,
        Error::CleanupUnconfirmed => EnvironmentError::Cleanup,
        Error::Remote(error) => match error.kind {
            ErrorKind::NotFoundOrDenied => EnvironmentError::NotFound,
            ErrorKind::Denied => EnvironmentError::Denied,
            ErrorKind::Unsupported => EnvironmentError::Unsupported,
            ErrorKind::StaleGeneration
            | ErrorKind::InvalidHandle
            | ErrorKind::SessionExpired
            | ErrorKind::SessionNotFound => EnvironmentError::Stale,
            ErrorKind::Busy
            | ErrorKind::QuotaExceeded
            | ErrorKind::ResponseTooLarge
            | ErrorKind::OutputLimitExceeded => EnvironmentError::Limit,
            ErrorKind::Cancelled => EnvironmentError::Cancelled,
            ErrorKind::Conflict => EnvironmentError::Conflict,
            _ => EnvironmentError::Io,
        },
        _ => EnvironmentError::Io,
    }
}

fn authorize(cancel: &CancellationToken, effect: EffectContext<'_>) -> Result<()> {
    if cancel.is_cancelled() {
        return Err(EnvironmentError::Cancelled);
    }
    if !(effect.authorized)() {
        return Err(EnvironmentError::Denied);
    }
    Ok(())
}

fn unmanaged(operation: &OperationId) -> EffectContext<'_> {
    EffectContext {
        operation,
        authorized: &|| true,
    }
}

fn request_digest(method: &str, params: Value) -> Result<String> {
    protocol::request_digest(method, params).map_err(|_| EnvironmentError::Io)
}

fn millis(value: Duration) -> Result<u64> {
    u64::try_from(value.as_millis().max(1)).map_err(|_| EnvironmentError::Limit)
}

fn string<'a>(value: &'a Value, key: &str) -> Result<&'a str> {
    value[key].as_str().ok_or(EnvironmentError::Io)
}
fn number(value: &Value, key: &str) -> Result<u64> {
    value[key].as_u64().ok_or(EnvironmentError::Io)
}
