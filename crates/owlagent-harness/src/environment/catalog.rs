use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex, MutexGuard, Weak},
};

use owlagent_core::BytesValue;
use owlagent_model::CancellationToken;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::task::JoinHandle;
use uuid::Uuid;

use crate::checkpoint::PortableState;

use super::{
    Action, DiscoveredProcess, EnvironmentBinding, EnvironmentDescriptor, EnvironmentError,
    EnvironmentSource, EnvironmentUse, FilesystemScope, PathStyle, ProcessControl,
    ProcessOperation, Result, TargetEvidence,
    computer::ComputerScope,
    path::AbsolutePath,
    readiness::{self, Lease, Ready, Status},
};

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct MountId(Uuid);

#[derive(Clone)]
pub struct EnvironmentMount {
    pub alias: String,
    /// An absolute working directory override in the selected provider's native style.
    pub working_directory: Option<String>,
    pub ceiling: BTreeSet<Action>,
    pub binding: EnvironmentBinding,
    pub source: Arc<dyn EnvironmentSource>,
}

pub struct MountCatalog {
    mounts: BTreeMap<String, Arc<Mount>>,
    default: Option<String>,
}

impl MountCatalog {
    /// # Errors
    /// Rejects duplicate aliases and invalid descriptors or defaults.
    pub fn new(
        mounts: impl IntoIterator<Item = EnvironmentMount>,
        default: Option<&str>,
    ) -> Result<Self> {
        let mut index = BTreeMap::new();
        for config in mounts {
            let mount = Arc::new(Mount::validate(config)?);
            if index.insert(mount.config.alias.clone(), mount).is_some() {
                return Err(EnvironmentError::InvalidCatalog);
            }
        }
        let default = if let Some(alias) = default {
            if !index.contains_key(alias) {
                return Err(EnvironmentError::InvalidCatalog);
            }
            Some(alias.to_owned())
        } else if index.len() == 1 {
            index.keys().next().cloned()
        } else {
            None
        };
        Ok(Self {
            mounts: index,
            default,
        })
    }

    /// Returns the exact incarnation to bind to a native desktop share.
    #[cfg(feature = "realtime")]
    #[must_use]
    pub fn mount_id(&self, alias: &str) -> Option<MountId> {
        self.mounts.get(alias).map(|mount| mount.id)
    }

    /// Activates this catalog for use outside a Run. A mount whose provider rejects
    /// a fresh binding remains failed and returns its validation error on use.
    ///
    /// # Panics
    /// Requires an active Tokio runtime.
    #[must_use]
    pub fn open_session(self) -> EnvironmentSession {
        let (owner, controller) = self.bind_with(|mount| {
            match mount
                .config
                .source
                .validate_state(&mount.config.binding, None)
            {
                Ok(()) => Status::Inert(None, true),
                Err(error) => Status::Failed(error, None),
            }
        });
        owner.activate();
        EnvironmentSession { owner, controller }
    }

    pub(crate) fn bind(self) -> (EnvironmentOwner, EnvironmentController) {
        self.bind_with(|_| Status::Inert(None, false))
    }

    fn bind_with(
        self,
        initial_status: impl Fn(&Mount) -> Status,
    ) -> (EnvironmentOwner, EnvironmentController) {
        let owner = EnvironmentOwner(
            Arc::new(Mutex::new(Table {
                default: self.default,
                mounts: self
                    .mounts
                    .into_iter()
                    .map(|(alias, mount)| {
                        (
                            alias,
                            Entry {
                                status: initial_status(&mount),
                                mount,
                            },
                        )
                    })
                    .collect(),
                ..Table::default()
            })),
            ProcessScope::default(),
            ComputerScope::default(),
        );
        let controller = EnvironmentController(owner.clone());
        (owner, controller)
    }
}

/// Owns a standalone Environment and its Host-only mount controller.
/// Use [`Self::close`] to wait for cleanup; dropping the session revokes its views.
pub struct EnvironmentSession {
    owner: EnvironmentOwner,
    controller: EnvironmentController,
}

impl EnvironmentSession {
    #[must_use]
    pub fn environment(&self) -> Environment {
        self.owner.view()
    }

    #[must_use]
    pub fn controller(&self) -> &EnvironmentController {
        &self.controller
    }

    /// Revokes all views, then waits for cleanup up to the given deadline.
    pub async fn close(self, deadline: tokio::time::Instant) -> Vec<EnvironmentError> {
        self.owner.revoke();
        self.owner.close(deadline).await
    }
}

impl Drop for EnvironmentSession {
    fn drop(&mut self) {
        self.owner.revoke();
    }
}

pub(super) struct Mount {
    pub(super) id: MountId,
    pub(super) config: EnvironmentMount,
    pub(super) configured: EnvironmentDescriptor,
    pub(super) actions: BTreeSet<Action>,
    pub(super) native_root: Option<AbsolutePath>,
    pub(super) provider_cwd: Option<AbsolutePath>,
    working_directory: Option<AbsolutePath>,
    filesystem_scope: FilesystemScope,
    pub(super) native_paths_pending: bool,
}

impl Mount {
    fn validate(config: EnvironmentMount) -> Result<Self> {
        let configured = config.source.descriptor();
        let filesystem_scope = config.source.filesystem_scope();
        let style = configured.style;
        let native_paths_pending = config.source.native_paths_pending();
        let native_root = if native_paths_pending {
            if !configured.root.is_empty()
                || !configured.cwd.is_empty()
                || config.working_directory.is_some()
                || filesystem_scope != FilesystemScope::Directory
            {
                return Err(EnvironmentError::InvalidCatalog);
            }
            None
        } else {
            Some(AbsolutePath::parse(style, &configured.root)?)
        };
        let parse_cwd = |raw: &str| {
            let cwd = AbsolutePath::parse(style, raw)?;
            if native_root
                .as_ref()
                .is_some_and(|root| cwd.suffix(root).is_none())
            {
                return Err(EnvironmentError::InvalidCatalog);
            }
            Ok(cwd)
        };
        let provider_cwd = (!configured.cwd.is_empty())
            .then(|| parse_cwd(&configured.cwd))
            .transpose()?;
        let working_directory = config
            .working_directory
            .as_deref()
            .map(parse_cwd)
            .transpose()?;
        if config.alias.is_empty()
            || !config
                .alias
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
            || !config.binding.target.valid()
            || config.binding.configuration_revision.is_empty()
            || config.binding.authority_revision.is_empty()
            || configured.target != config.binding.target
        {
            return Err(EnvironmentError::InvalidCatalog);
        }
        let actions = config
            .ceiling
            .intersection(&configured.actions)
            .copied()
            .collect();
        Ok(Self {
            id: MountId(Uuid::new_v4()),
            config,
            configured,
            actions,
            native_root,
            provider_cwd,
            working_directory,
            filesystem_scope,
            native_paths_pending,
        })
    }

    fn host_operands(&self, action: Action) -> bool {
        self.filesystem_scope == FilesystemScope::Host
            && matches!(
                action,
                Action::Stat
                    | Action::Read
                    | Action::Stream
                    | Action::List
                    | Action::Search
                    | Action::Write
                    | Action::Patch
                    | Action::Move
                    | Action::Remove
                    | Action::CopySource
                    | Action::CopyDestination
                    | Action::Shell
            )
    }

    pub(super) fn configured_style(&self) -> Option<PathStyle> {
        (!self.native_paths_pending).then_some(self.configured.style)
    }

    pub(super) fn configured_root(&self) -> String {
        self.native_root
            .as_ref()
            .map_or_else(String::new, ToString::to_string)
    }

    pub(super) fn configured_cwd(&self) -> Option<&AbsolutePath> {
        self.working_directory
            .as_ref()
            .or(self.provider_cwd.as_ref())
    }

    pub(super) fn working_directory_identity(&self) -> String {
        let configuration = (&self.config.working_directory, &self.configured.cwd);
        hex::encode(Sha256::digest(
            serde_json::to_vec(&configuration).expect("cwd configuration"),
        ))
    }

    fn check_egress(&self, egress: Option<&BTreeSet<String>>) -> Result<()> {
        if self.actions.contains(&Action::Shell) && !self.configured.shell_egress.enforces(egress) {
            return Err(EnvironmentError::Denied);
        }
        Ok(())
    }
}

struct Entry {
    mount: Arc<Mount>,
    status: Status,
}

#[derive(Default)]
struct Table {
    mounts: BTreeMap<String, Entry>,
    default: Option<String>,
    environment_egress: Option<BTreeSet<String>>,
    active: bool,
    closed: bool,
    revision: u64,
    sequence: u64,
    retired: Vec<JoinHandle<Result<()>>>,
    runtime: Option<tokio::runtime::Handle>,
    cleanup: Vec<EnvironmentError>,
    frozen: Option<Result<BTreeMap<String, PortableState>>>,
}

impl Table {
    fn open(&self) -> Result<()> {
        if self.active && !self.closed {
            Ok(())
        } else {
            Err(EnvironmentError::Stale)
        }
    }

    fn get(&self, id: MountId) -> Result<&Entry> {
        self.mounts
            .values()
            .find(|entry| entry.mount.id == id)
            .ok_or(EnvironmentError::Stale)
    }

    fn retire(&mut self, entry: Entry) -> Arc<Mount> {
        match entry.status {
            Status::Preparing(flight, _) => {
                flight.cancel();
                let runtime = self.runtime.as_ref().expect("active catalog");
                self.retired.push(runtime.spawn(readiness::drain(flight)));
            }
            Status::Ready(ready) => {
                let runtime = self.runtime.as_ref().expect("active catalog");
                self.retired
                    .push(runtime.spawn(async move { ready.retire().await }));
            }
            Status::Inert(..) | Status::Failed(..) => (),
        }
        entry.mount
    }
}

/// The Host-only controller is never placed in an `AgentContext`.
pub struct EnvironmentController(EnvironmentOwner);

impl EnvironmentController {
    /// # Errors
    /// Rejects invalid, duplicate or disallowed mounts and a closed Run.
    pub fn mount(&self, config: EnvironmentMount) -> Result<MountId> {
        self.change(config, false)
    }

    /// # Errors
    /// Rejects missing aliases, invalid or disallowed mounts and a closed Run.
    pub fn replace(&self, config: EnvironmentMount) -> Result<MountId> {
        self.change(config, true)
    }

    fn change(&self, config: EnvironmentMount, replace: bool) -> Result<MountId> {
        let mount = Arc::new(Mount::validate(config)?);
        mount
            .config
            .source
            .validate_state(&mount.config.binding, None)?;
        let alias = &mount.config.alias;
        let mut table = self.0.lock();
        table.open()?;
        mount.check_egress(table.environment_egress.as_ref())?;
        if table.mounts.contains_key(alias) != replace {
            return Err(EnvironmentError::InvalidCatalog);
        }
        let old = table.mounts.insert(
            alias.clone(),
            Entry {
                mount: mount.clone(),
                status: Status::Inert(None, true),
            },
        );
        let retired = old.map(|old| table.retire(old));
        table.revision += 1;
        drop(table);
        drop(retired);
        Ok(mount.id)
    }

    /// # Errors
    /// Rejects an unknown alias or closed Run.
    pub fn unmount(&self, alias: &str) -> Result<()> {
        let mut table = self.0.lock();
        table.open()?;
        let old = table
            .mounts
            .remove(alias)
            .ok_or(EnvironmentError::Selection)?;
        if table.default.as_deref() == Some(alias) {
            table.default = None;
        }
        let retired = table.retire(old);
        table.revision += 1;
        drop(table);
        drop(retired);
        Ok(())
    }

    /// # Errors
    /// Rejects an unknown alias or closed Run.
    pub fn set_default(&self, alias: Option<&str>) -> Result<()> {
        let mut table = self.0.lock();
        table.open()?;
        if alias.is_some_and(|a| !table.mounts.contains_key(a)) {
            return Err(EnvironmentError::Selection);
        }
        table.default = alias.map(str::to_owned);
        table.revision += 1;
        Ok(())
    }

    /// Drains recorded provider cleanup failures not already collected in the Run outcome.
    /// Keep this controller to observe cleanup failures from work retained after Run closure.
    #[must_use]
    pub fn take_cleanup_issues(&self) -> Vec<EnvironmentError> {
        std::mem::take(&mut self.0.lock().cleanup)
    }
}

#[derive(Clone)]
pub(crate) struct EnvironmentOwner(Arc<Mutex<Table>>, ProcessScope, ComputerScope);

impl EnvironmentOwner {
    fn lock(&self) -> MutexGuard<'_, Table> {
        self.0.lock().expect("environment catalog lock")
    }

    pub(crate) fn check_egress(&self, egress: Option<&BTreeSet<String>>) -> Result<()> {
        let mut table = self.lock();
        for entry in table.mounts.values() {
            entry.mount.check_egress(egress)?;
        }
        table.environment_egress = egress.cloned();
        Ok(())
    }

    pub(crate) fn activate(&self) {
        let mut table = self.lock();
        table.runtime = Some(tokio::runtime::Handle::current());
        table.active = true;
    }

    pub(crate) fn view(&self) -> Environment {
        Environment {
            owner: self.clone(),
            borrow: None,
            processes: self.1.clone(),
            computers: self.2.clone(),
        }
    }

    pub(super) fn publish(
        &self,
        id: MountId,
        mut ready: Ready,
    ) -> std::result::Result<Arc<Ready>, Box<Ready>> {
        let mut table = self.lock();
        if table.closed || table.get(id).is_err() {
            return Err(Box::new(ready));
        }
        table.sequence += 1;
        ready.sequence = table.sequence;
        let ready = Arc::new(ready);
        let entry = table
            .mounts
            .values_mut()
            .find(|entry| entry.mount.id == id)
            .expect("current mount");
        entry.status = Status::Ready(ready.clone());
        Ok(ready)
    }

    pub(super) fn failed(&self, id: MountId, error: &EnvironmentError) {
        let mut table = self.lock();
        if !table.closed
            && let Some(entry) = table.mounts.values_mut().find(|entry| entry.mount.id == id)
            && let Status::Preparing(_, prior) = &entry.status
        {
            entry.status = Status::Failed(error.clone(), prior.clone());
        }
    }

    pub(super) fn record_cleanup(&self, error: EnvironmentError) {
        self.lock().cleanup.push(error);
    }

    pub(crate) fn stage(&self, states: &BTreeMap<String, PortableState>) -> Result<()> {
        let (mounts, revision) = {
            let table = self.lock();
            if states.keys().any(|key| !table.mounts.contains_key(key)) {
                return Err(EnvironmentError::State);
            }
            (
                table
                    .mounts
                    .values()
                    .map(|entry| entry.mount.clone())
                    .collect::<Vec<_>>(),
                table.revision,
            )
        };
        let values = mounts
            .into_iter()
            .map(|mount| {
                let source = &mount.config.source;
                let binding = &mount.config.binding;
                let state = states
                    .get(&mount.config.alias)
                    .map(|state| unpack(&mount, state))
                    .transpose()?;
                source.validate_state(binding, state.as_ref())?;
                Ok((mount.config.alias.clone(), state))
            })
            .collect::<Result<Vec<_>>>()?;
        let mut table = self.lock();
        if table.revision != revision
            || table.closed
            || table
                .mounts
                .values()
                .any(|e| !matches!(e.status, Status::Inert(..)))
        {
            return Err(EnvironmentError::Stale);
        }
        for (alias, state) in values {
            table.mounts.get_mut(&alias).expect("stage mount").status = Status::Inert(state, true);
        }
        Ok(())
    }

    pub(crate) fn snapshot(&self) -> Result<BTreeMap<String, PortableState>> {
        let exports = {
            let table = self.lock();
            if let Some(frozen) = &table.frozen {
                return frozen.clone();
            }
            table
                .mounts
                .values()
                .map(|entry| {
                    let (value, acquired) = match &entry.status {
                        Status::Inert(value, _)
                        | Status::Preparing(_, value)
                        | Status::Failed(_, value) => (value.clone(), None),
                        Status::Ready(ready) => (None, Some(ready.lease(false))),
                    };
                    (entry.mount.clone(), value, acquired)
                })
                .collect::<Vec<_>>()
        };
        let collected = exports
            .into_iter()
            .map(|(mount, inert, acquired)| {
                let value = (|| {
                    let state = if let Some(lease) = &acquired {
                        let state = lease.ready.execution.portable_state()?;
                        mount
                            .config
                            .source
                            .validate_state(&mount.config.binding, state.as_ref())?;
                        state
                    } else {
                        inert
                    };
                    state.map(|state| pack(&mount, state)).transpose()
                })();
                (mount.config.alias.clone(), mount.id, value)
            })
            .collect::<Vec<_>>();
        let table = self.lock();
        collected
            .into_iter()
            .filter(|(_, id, _)| table.get(*id).is_ok())
            .filter_map(|(alias, _, state)| {
                state
                    .transpose()
                    .map(|state| state.map(|state| (alias, state)))
            })
            .collect()
    }

    fn revoke(&self) {
        let mut table = self.lock();
        table.closed = true;
        for entry in table.mounts.values() {
            if let Status::Preparing(flight, _) = &entry.status {
                flight.cancel();
            }
        }
    }

    pub(crate) fn freeze(&self) {
        self.revoke();
        let result = self.snapshot();
        self.lock().frozen = Some(result);
    }

    pub(crate) async fn close(&self, deadline: tokio::time::Instant) -> Vec<EnvironmentError> {
        let mut process_issues = self.view().close_processes(deadline).await;
        let (mut retired, mut closing, mut issues) = {
            let mut table = self.lock();
            let mut draining = std::mem::take(&mut table.retired);
            let mut ready = Vec::new();
            for entry in table.mounts.values_mut() {
                match std::mem::replace(&mut entry.status, Status::Inert(None, false)) {
                    Status::Ready(execution) => ready.push(execution),
                    Status::Preparing(flight, _) => {
                        flight.cancel();
                        draining.push(tokio::spawn(readiness::drain(flight)));
                    }
                    Status::Failed(..) | Status::Inert(..) => (),
                }
            }
            let issues = table
                .frozen
                .as_ref()
                .and_then(|r| r.as_ref().err())
                .cloned()
                .into_iter()
                .collect::<Vec<_>>();
            (draining, ready, issues)
        };
        closing.sort_by_key(|ready| std::cmp::Reverse(ready.sequence));
        issues.append(&mut process_issues);
        for ready in closing {
            let close = tokio::spawn(async move { ready.retire().await });
            record_join(tokio::time::timeout_at(deadline, close).await, &mut issues);
        }
        for job in &mut retired {
            record_join(tokio::time::timeout_at(deadline, job).await, &mut issues);
        }
        issues.append(&mut self.lock().cleanup);
        issues.extend(self.view().take_process_cleanup());
        issues
    }
}

fn record_join(
    result: std::result::Result<
        std::result::Result<Result<()>, tokio::task::JoinError>,
        tokio::time::error::Elapsed,
    >,
    issues: &mut Vec<EnvironmentError>,
) {
    match result {
        Ok(Ok(Ok(()))) => (),
        Ok(Ok(Err(error))) => issues.push(error),
        _ => issues.push(EnvironmentError::Cleanup),
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct StateBinding {
    envelope_version: u8,
    alias: String,
    style: Option<PathStyle>,
    root: String,
    working_directory: Option<String>,
    provider_cwd: Option<String>,
    target: TargetEvidence,
    configuration_revision: String,
    authority_revision: String,
    payload: BytesValue,
}

const ENVIRONMENT_STATE_VERSION: u8 = 2;

fn pack(mount: &Mount, state: PortableState) -> Result<PortableState> {
    let binding = &mount.config.binding;
    if !matches!(state.payload, BytesValue::Inline(_)) {
        return Err(EnvironmentError::State);
    }
    let data = StateBinding {
        envelope_version: ENVIRONMENT_STATE_VERSION,
        alias: mount.config.alias.clone(),
        style: mount.configured_style(),
        root: mount.configured_root(),
        working_directory: mount.working_directory.as_ref().map(ToString::to_string),
        provider_cwd: mount.provider_cwd.as_ref().map(ToString::to_string),
        target: binding.target.clone(),
        configuration_revision: binding.configuration_revision.clone(),
        authority_revision: binding.authority_revision.clone(),
        payload: state.payload,
    };
    Ok(PortableState {
        version: state.version,
        refs: state.refs,
        payload: BytesValue::Inline(
            serde_json::to_vec(&data)
                .map_err(|_| EnvironmentError::State)?
                .into(),
        ),
    })
}

fn unpack(mount: &Mount, state: &PortableState) -> Result<PortableState> {
    let binding = &mount.config.binding;
    let BytesValue::Inline(bytes) = &state.payload else {
        return Err(EnvironmentError::State);
    };
    let data: StateBinding = serde_json::from_slice(bytes).map_err(|_| EnvironmentError::State)?;
    if data.envelope_version != ENVIRONMENT_STATE_VERSION
        || data.alias != mount.config.alias
        || data.style != mount.configured_style()
        || data.root != mount.configured_root()
        || data.working_directory != mount.working_directory.as_ref().map(ToString::to_string)
        || data.provider_cwd != mount.provider_cwd.as_ref().map(ToString::to_string)
        || data.target != binding.target
        || data.configuration_revision != binding.configuration_revision
        || data.authority_revision != binding.authority_revision
        || !matches!(data.payload, BytesValue::Inline(_))
    {
        return Err(EnvironmentError::State);
    }
    Ok(PortableState {
        version: state.version,
        payload: data.payload,
        refs: state.refs.clone(),
    })
}

/// An owner-scoped view. No view can change the catalog or expand a borrowed view's authority.
#[derive(Clone)]
pub struct Environment {
    owner: EnvironmentOwner,
    borrow: Option<Arc<Borrow>>,
    processes: ProcessScope,
    pub(super) computers: ComputerScope,
}

struct Borrow {
    ids: BTreeSet<MountId>,
    default: Option<MountId>,
    ceiling: BTreeSet<Action>,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Selector {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub alias: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub process: Option<String>,
}

#[derive(Clone, Serialize)]
pub struct EnvironmentOutline {
    #[serde(skip)]
    pub revision: String,
    pub default_mount: Option<String>,
    pub mounts: Vec<MountOutline>,
}

impl EnvironmentOutline {
    fn new(default_mount: Option<String>, mounts: Vec<MountOutline>) -> Self {
        let mut outline = Self {
            revision: String::new(),
            default_mount,
            mounts,
        };
        let visible = serde_json::to_vec(&outline).expect("serializable outline");
        outline.revision = hex::encode(Sha256::digest(visible));
        outline
    }
}

#[derive(Clone, Serialize)]
pub struct MountOutline {
    #[serde(skip)]
    pub id: MountId,
    pub alias: String,
    pub default: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub path_style: Option<PathStyle>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub working_directory: Option<String>,
    pub actions_source: &'static str,
    pub status: &'static str,
    pub actions: BTreeSet<Action>,
}

#[derive(Clone, Default)]
struct ProcessScope(Arc<Mutex<ProcessScopeState>>);

#[derive(Default)]
struct ProcessScopeState {
    closed: bool,
    references: BTreeMap<String, ProcessReference>,
    cleanup: Vec<EnvironmentError>,
}

#[derive(Clone)]
struct ProcessReference {
    mount: MountId,
    native: String,
    cwd: Option<AbsolutePath>,
    ready: Weak<Ready>,
}

#[derive(Clone)]
pub(super) struct Route {
    pub(super) mount: Arc<Mount>,
    pub(super) action: Action,
    pub(super) style: Option<PathStyle>,
    pub(super) native: Option<AbsolutePath>,
    pub(super) cwd: Option<AbsolutePath>,
    // Operands that depend on the verified live default, even after resolution.
    pub(super) relative_path: Option<String>,
    pub(super) relative_cwd: Option<String>,
    pub(super) process: Option<String>,
}

impl Route {
    pub(super) fn live_style(&self) -> Result<PathStyle> {
        self.style.ok_or(EnvironmentError::Stale)
    }

    pub(super) fn contains(&self, path: &AbsolutePath) -> bool {
        self.mount
            .native_root
            .as_ref()
            .is_none_or(|root| path.suffix(root).is_some())
    }

    pub(super) fn parse_result_path(&self, path: &str) -> Result<AbsolutePath> {
        let style = self.live_style()?;
        if self.mount.host_operands(self.action) {
            AbsolutePath::parse_host(style, path)
        } else {
            AbsolutePath::parse(style, path)
        }
    }

    pub(super) fn check_confined_operand(&self, raw: &str) -> Result<()> {
        if self.mount.host_operands(self.action) {
            // The Host route preserves parent segments. Validate the original operand with
            // Directory grammar before readiness, then enforce the root on the pinned path.
            let style = self.live_style()?;
            if style.operand_is_anchored(raw) {
                AbsolutePath::parse(style, raw)?;
            } else {
                style.relative(raw)?;
            }
            if self.native.as_ref().is_none_or(|path| !self.contains(path)) {
                return Err(EnvironmentError::InvalidPath);
            }
        }
        Ok(())
    }

    pub(super) fn authorize(&self) -> Result<()> {
        let binding = &self.mount.config.binding;
        let path = self.native.as_ref().map(ToString::to_string);
        let cwd = self.cwd.as_ref().map(ToString::to_string);
        if !(binding.authority)(EnvironmentUse {
            action: self.action,
            alias: &self.mount.config.alias,
            path: path.as_deref(),
            cwd: cwd.as_deref(),
            target: &binding.target,
        }) {
            return Err(EnvironmentError::Denied);
        }
        Ok(())
    }

    pub(super) fn same(&self, other: &Self) -> bool {
        self.mount.id == other.mount.id
            && self.action == other.action
            && self.style == other.style
            && self.native == other.native
            && self.cwd == other.cwd
            && self.process == other.process
            && self.relative_cwd == other.relative_cwd
            && self.relative_path == other.relative_path
    }

    pub(super) fn matches_resolved(&self, actual: &Self) -> bool {
        let matches = |before: Option<&AbsolutePath>,
                       after: Option<&AbsolutePath>,
                       relative: Option<&str>| {
            if before.is_none() && relative.is_some() {
                after.is_some()
            } else {
                before == after
            }
        };
        self.mount.id == actual.mount.id
            && self.action == actual.action
            && self.style.is_none_or(|style| actual.style == Some(style))
            && self.process == actual.process
            && self.relative_cwd == actual.relative_cwd
            && self.relative_path == actual.relative_path
            && matches(
                self.cwd.as_ref(),
                actual.cwd.as_ref(),
                self.relative_cwd.as_deref(),
            )
            && matches(
                self.native.as_ref(),
                actual.native.as_ref(),
                self.relative_path.as_deref(),
            )
    }
}

#[derive(Clone)]
pub(super) struct Pinned {
    pub(super) route: Route,
    pub(super) lease: Lease,
}

#[cfg(feature = "realtime")]
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct DesktopExecution {
    pub mount: MountId,
    pub target: TargetEvidence,
    pub sequence: u64,
}

#[cfg(feature = "realtime")]
pub(crate) struct DesktopLease(Pinned);

#[cfg(feature = "realtime")]
impl DesktopLease {
    pub(crate) fn evidence(&self) -> DesktopExecution {
        DesktopExecution {
            mount: self.0.route.mount.id,
            target: self.0.route.mount.config.binding.target.clone(),
            sequence: self.0.lease.ready.sequence,
        }
    }

    pub(crate) fn execution(&self) -> &dyn super::EnvironmentExecution {
        self.0.lease.ready.execution.as_ref()
    }
}

impl Environment {
    #[cfg(feature = "realtime")]
    pub(super) fn desktop_selector(&self, id: MountId) -> Result<Selector> {
        let table = self.owner.lock();
        let entry = table.get(id)?;
        Ok(Selector {
            alias: Some(entry.mount.config.alias.clone()),
            ..Selector::default()
        })
    }

    #[cfg(feature = "realtime")]
    pub(crate) fn desktop_available(
        &self,
        mount: MountId,
        action: Action,
        require_grant: bool,
    ) -> bool {
        self.desktop_selector(mount)
            .and_then(|selector| self.routes(&[(action, selector)], false))
            .is_ok_and(|routes| {
                routes[0].mount.id == mount && (!require_grant || routes[0].authorize().is_ok())
            })
    }

    #[cfg(feature = "realtime")]
    pub(crate) fn commit_desktop_supplement(
        &self,
        mount: MountId,
        actions: &[Action],
        current: impl FnOnce() -> bool,
        send: impl FnOnce() -> Result<()>,
    ) -> Result<()> {
        let selector = self.desktop_selector(mount)?;
        let roles = actions
            .iter()
            .map(|action| (*action, selector.clone()))
            .collect::<Vec<_>>();
        let routes = self.routes_checked(&roles, true, Some(mount))?;
        for route in &routes {
            route.authorize()?;
        }
        if !current() {
            return Err(EnvironmentError::Denied);
        }
        // Like native input, use catalog -> desktop lock order and call Host grants
        // before either lock. Unmount and share replacement are synchronous fences.
        let table = self.owner.lock();
        table.open()?;
        for (role, route) in roles.iter().zip(&routes) {
            let (_, ready) = self.resolve_ready(&table, role, route)?;
            if !ready.actions.contains(&role.0) {
                return Err(EnvironmentError::Unsupported);
            }
        }
        send()
    }

    #[cfg(feature = "realtime")]
    pub(crate) async fn open_desktop(
        &self,
        mount: MountId,
        cancel: &CancellationToken,
    ) -> Result<DesktopLease> {
        let selector = self.desktop_selector(mount)?;
        let action = Action::ComputerObserve;
        let roles = [(action, selector)];
        let configured = self.routes(&roles, false)?;
        if configured[0].mount.id != mount {
            return Err(EnvironmentError::Stale);
        }
        self.ready(action, &roles[0].1, &configured[0], cancel, false)
            .await?;
        let ready = self.routes(&roles, true)?;
        if !configured[0].matches_resolved(&ready[0]) {
            return Err(EnvironmentError::Stale);
        }
        self.pin(&roles, &ready, false)?
            .pop()
            .map(DesktopLease)
            .ok_or(EnvironmentError::Stale)
    }

    #[cfg(feature = "realtime")]
    pub(crate) fn verify_desktop(&self, expected: &DesktopExecution, action: Action) -> Result<()> {
        let selector = self.desktop_selector(expected.mount)?;
        let roles = [(action, selector)];
        let ready = self.routes(&roles, true)?;
        let pinned = self
            .pin(&roles, &ready, false)?
            .pop()
            .ok_or(EnvironmentError::Stale)?;
        let actual = &pinned.route.mount;
        if actual.id != expected.mount
            || actual.config.binding.target != expected.target
            || pinned.lease.ready.sequence != expected.sequence
        {
            return Err(EnvironmentError::Stale);
        }
        Ok(())
    }

    pub(super) fn record_cleanup(&self, error: EnvironmentError) {
        self.owner.record_cleanup(error);
    }

    pub(crate) fn check_borrowed_egress(&self, ceiling: Option<&BTreeSet<String>>) -> Result<()> {
        if self.action(Action::Shell) {
            let table = self.owner.lock();
            for entry in table
                .mounts
                .values()
                .filter(|entry| self.visible(entry.mount.id))
            {
                entry.mount.check_egress(ceiling)?;
            }
        }
        Ok(())
    }

    pub(crate) fn for_run(mut self) -> Self {
        self.processes = ProcessScope::default();
        self.computers = ComputerScope::default();
        self
    }

    pub(crate) fn is_borrowed(&self) -> bool {
        self.borrow.is_some()
    }

    #[must_use]
    pub fn outline(&self) -> EnvironmentOutline {
        let (default_mount, mounts) = {
            let table = self.owner.lock();
            let mounts = self
                .visible_entries(&table)
                .map(|entry| {
                    let mount = &entry.mount;
                    let status = match &entry.status {
                        Status::Inert(..) => "configured",
                        Status::Preparing(..) => "preparing",
                        Status::Failed(..) => "failed",
                        Status::Ready(_) => "live",
                    };
                    MountOutline {
                        id: mount.id,
                        alias: mount.config.alias.clone(),
                        default: self.default(&table) == Some(mount.id),
                        path_style: match &entry.status {
                            Status::Ready(ready) => Some(ready.cwd.style()),
                            _ => mount.configured_style(),
                        },
                        working_directory: mount
                            .working_directory
                            .as_ref()
                            .or(mount.provider_cwd.as_ref())
                            .or_else(|| match &entry.status {
                                Status::Ready(ready) => Some(&ready.cwd),
                                _ => None,
                            })
                            .map(ToString::to_string),
                        actions_source: if matches!(entry.status, Status::Ready(_)) {
                            "execution"
                        } else {
                            "configured"
                        },
                        status,
                        actions: self.entry_actions(entry).collect(),
                    }
                })
                .collect();
            let default = self
                .default(&table)
                .and_then(|id| table.get(id).ok())
                .map(|entry| entry.mount.config.alias.clone());
            (default, mounts)
        };
        EnvironmentOutline::new(default_mount, mounts)
    }

    pub(super) fn visible_actions(&self) -> BTreeSet<Action> {
        self.visible_entries(&self.owner.lock())
            .flat_map(|entry| self.entry_actions(entry))
            .collect()
    }

    fn visible_entries<'a>(&'a self, table: &'a Table) -> impl Iterator<Item = &'a Entry> {
        table
            .mounts
            .values()
            .filter(|entry| self.visible(entry.mount.id))
    }

    fn entry_actions<'a>(&'a self, entry: &'a Entry) -> impl Iterator<Item = Action> + 'a {
        let actions = match &entry.status {
            Status::Ready(ready) => &ready.actions,
            _ => &entry.mount.actions,
        };
        actions
            .iter()
            .copied()
            .filter(|action| self.action(*action))
    }

    /// # Errors
    /// Rejects an unavailable mount, unauthorized expansion or invalid default.
    pub fn borrow(
        &self,
        ids: BTreeSet<MountId>,
        default: Option<MountId>,
        ceiling: BTreeSet<Action>,
    ) -> Result<Self> {
        let table = self.owner.lock();
        table.open()?;
        if default.is_some_and(|id| !ids.contains(&id))
            || ids
                .iter()
                .any(|id| !self.visible(*id) || table.get(*id).is_err())
        {
            return Err(EnvironmentError::Selection);
        }
        Ok(Self {
            owner: self.owner.clone(),
            processes: self.processes.clone(),
            computers: ComputerScope::default(),
            borrow: Some(Arc::new(Borrow {
                ids,
                default,
                ceiling: ceiling
                    .into_iter()
                    .filter(|action| self.action(*action))
                    .collect(),
            })),
        })
    }

    fn visible(&self, id: MountId) -> bool {
        self.borrow.as_ref().is_none_or(|b| b.ids.contains(&id))
    }

    fn action(&self, action: Action) -> bool {
        self.borrow
            .as_ref()
            .is_none_or(|b| b.ceiling.contains(&action))
    }

    fn default(&self, table: &Table) -> Option<MountId> {
        if let Some(b) = &self.borrow {
            b.default.filter(|id| table.get(*id).is_ok())
        } else {
            table
                .default
                .as_ref()
                .and_then(|alias| table.mounts.get(alias))
                .map(|e| e.mount.id)
        }
    }

    fn select<'a>(
        &self,
        table: &'a Table,
        selector: &Selector,
        reference: Option<&ProcessReference>,
    ) -> Result<&'a Entry> {
        let explicit = selector
            .alias
            .as_ref()
            .map(|alias| {
                let entry = table.mounts.get(alias).ok_or(EnvironmentError::Selection)?;
                if !self.visible(entry.mount.id) {
                    return Err(EnvironmentError::Selection);
                }
                Ok(entry.mount.id)
            })
            .transpose()?;
        let id = if let Some(reference) = reference {
            if explicit.is_some_and(|id| id != reference.mount) || !self.visible(reference.mount) {
                return Err(EnvironmentError::Selection);
            }
            reference.mount
        } else {
            explicit
                .or_else(|| self.default(table))
                .ok_or(EnvironmentError::Selection)?
        };
        table.get(id)
    }

    fn resolve(
        &self,
        table: &Table,
        action: Action,
        selector: &Selector,
        live: bool,
    ) -> Result<Route> {
        let reference = {
            let scope = self.processes.0.lock().expect("process scope");
            if scope.closed {
                return Err(EnvironmentError::Stale);
            }
            selector
                .process
                .as_ref()
                .map(|key| {
                    scope
                        .references
                        .get(key)
                        .cloned()
                        .ok_or(EnvironmentError::Stale)
                })
                .transpose()?
        };
        let entry = self.select(table, selector, reference.as_ref())?;
        let live_cwd = match &entry.status {
            Status::Ready(ready) if live => Some(&ready.cwd),
            _ => None,
        };
        self.resolve_operands(entry, action, selector, reference.as_ref(), live_cwd)
    }

    fn resolve_host_operand(
        mount: &Mount,
        action: Action,
        style: PathStyle,
        raw: &str,
    ) -> Result<AbsolutePath> {
        let mutation = matches!(
            action,
            Action::Write | Action::Patch | Action::Move | Action::Remove | Action::CopyDestination
        );
        if mutation && style.ends_in_dot_segment(raw) {
            return Err(EnvironmentError::InvalidPath);
        }
        if matches!(
            action,
            Action::Write | Action::Patch | Action::CopyDestination
        ) {
            style.file_operand(raw)?;
        }
        let path = if style.operand_is_anchored(raw) {
            AbsolutePath::parse_host(style, raw)?
        } else {
            mount
                .configured_cwd()
                .ok_or(EnvironmentError::InvalidCatalog)?
                .join_host(raw)?
        };
        if mutation
            && (path.is_root()
                || mount
                    .native_root
                    .as_ref()
                    .is_some_and(|root| root.suffix(&path).is_some()))
        {
            return Err(EnvironmentError::Denied);
        }
        Ok(path)
    }

    fn resolve_operands(
        &self,
        entry: &Entry,
        action: Action,
        selector: &Selector,
        reference: Option<&ProcessReference>,
        live_cwd: Option<&AbsolutePath>,
    ) -> Result<Route> {
        let mount = &entry.mount;
        if !self.action(action) || !mount.config.ceiling.contains(&action) {
            return Err(EnvironmentError::Denied);
        }
        if !mount.actions.contains(&action) {
            return Err(EnvironmentError::Unsupported);
        }
        let configured_cwd = mount.configured_cwd();
        let style = mount
            .configured_style()
            .or_else(|| live_cwd.map(AbsolutePath::style));
        let resolve = |raw: &str| -> Result<_> {
            if mount.native_paths_pending {
                if raw.is_empty() || raw.contains('\0') {
                    return Err(EnvironmentError::InvalidPath);
                }
                let absolute = match (style, live_cwd) {
                    (Some(style), _) if style.operand_is_anchored(raw) => {
                        Some(AbsolutePath::parse(style, raw)?)
                    }
                    (_, Some(base)) => Some(base.join(raw)?),
                    _ => None,
                };
                return Ok((absolute, Some(raw.to_owned())));
            }
            let style = style.ok_or(EnvironmentError::Stale)?;
            if mount.host_operands(action) {
                return Self::resolve_host_operand(mount, action, style, raw)
                    .map(|path| (Some(path), None));
            }
            if mount.configured.target.namespace == "direct_local"
                && matches!(
                    action,
                    Action::Write | Action::Patch | Action::CopyDestination
                )
            {
                style.file_operand(raw)?;
            }
            let (absolute, relative) = if style.operand_is_anchored(raw) {
                (Some(AbsolutePath::parse(style, raw)?), None)
            } else {
                let relative = style.relative(raw)?;
                if let Some(base) = configured_cwd {
                    (Some(base.join(&relative)?), None)
                } else {
                    (
                        live_cwd.map(|base| base.join(&relative)).transpose()?,
                        Some(relative),
                    )
                }
            };
            if absolute.as_ref().is_some_and(|path| {
                mount
                    .native_root
                    .as_ref()
                    .is_some_and(|root| path.suffix(root).is_none())
            }) {
                return Err(EnvironmentError::InvalidPath);
            }
            Ok((absolute, relative))
        };
        let (cwd, relative_cwd) = if let Some(reference) = reference {
            (reference.cwd.clone(), None)
        } else if action == Action::Shell {
            resolve(selector.cwd.as_deref().unwrap_or("."))?
        } else {
            (None, None)
        };
        let (native, relative_path) = selector
            .path
            .as_deref()
            .map(resolve)
            .transpose()?
            .unwrap_or_default();
        Ok(Route {
            mount: mount.clone(),
            action,
            style,
            native,
            cwd,
            relative_path,
            relative_cwd,
            process: reference.map(|reference| reference.native.clone()),
        })
    }

    pub(super) fn routes(&self, roles: &[(Action, Selector)], live: bool) -> Result<Vec<Route>> {
        self.routes_checked(roles, live, None)
    }

    pub(super) fn routes_checked(
        &self,
        roles: &[(Action, Selector)],
        live: bool,
        expected: Option<MountId>,
    ) -> Result<Vec<Route>> {
        let table = self.owner.lock();
        table.open()?;
        if let Some(id) = expected {
            table.get(id)?;
        }
        roles
            .iter()
            .map(|(action, select)| {
                let route = self.resolve(&table, *action, select, live)?;
                if expected.is_some_and(|id| route.mount.id != id) {
                    return Err(EnvironmentError::Stale);
                }
                Ok(route)
            })
            .collect()
    }

    pub(super) async fn ready(
        &self,
        action: Action,
        selector: &Selector,
        route: &Route,
        cancel: &CancellationToken,
        hard_deadline: bool,
    ) -> Result<()> {
        if cancel.is_cancelled() {
            return Err(EnvironmentError::Cancelled);
        }
        route.authorize()?;
        if hard_deadline && !route.mount.configured.hard_deadline {
            return Err(EnvironmentError::Unsupported);
        }
        let waiting = {
            let mut table = self.owner.lock();
            table.open()?;
            let actual = self
                .resolve(&table, action, selector, true)
                .map_err(|_| EnvironmentError::Stale)?;
            if !route.same(&actual) && !route.matches_resolved(&actual) {
                return Err(EnvironmentError::Stale);
            }
            let entry = table
                .mounts
                .get_mut(&route.mount.config.alias)
                .filter(|e| e.mount.id == route.mount.id)
                .ok_or(EnvironmentError::Stale)?;
            match &entry.status {
                Status::Inert(state, validated) => {
                    if !validated {
                        return Err(EnvironmentError::State);
                    }
                    let flight =
                        readiness::start(self.owner.clone(), entry.mount.clone(), state.clone());
                    entry.status = Status::Preparing(flight.clone(), state.clone());
                    Ok(flight)
                }
                Status::Preparing(flight, _) => Ok(flight.clone()),
                Status::Ready(ready) => Err(Ok(ready.clone())),
                Status::Failed(error, _) => Err(Err(error.clone())),
            }
        };
        let ready = match waiting {
            Ok(flight) => readiness::wait(flight, cancel).await?,
            Err(state) => state?,
        };
        if !ready.actions.contains(&route.action) || (hard_deadline && !ready.hard_deadline) {
            return Err(EnvironmentError::Unsupported);
        }
        Ok(())
    }

    fn resolve_ready<'a>(
        &self,
        table: &'a Table,
        (action, selector): &(Action, Selector),
        reviewed: &Route,
    ) -> Result<(Route, &'a Arc<Ready>)> {
        let actual = self
            .resolve(table, *action, selector, true)
            .map_err(|_| EnvironmentError::Stale)?;
        if !reviewed.same(&actual) {
            return Err(EnvironmentError::Stale);
        }
        let Status::Ready(ready) = &table.get(actual.mount.id)?.status else {
            return Err(EnvironmentError::Stale);
        };
        Ok((actual, ready))
    }

    pub(super) fn sessions(
        &self,
        roles: &[(Action, Selector)],
        reviewed: &[Route],
    ) -> Result<Vec<Option<String>>> {
        let ready = {
            let table = self.owner.lock();
            table.open()?;
            roles
                .iter()
                .zip(reviewed)
                .map(|(role, expected)| {
                    self.resolve_ready(&table, role, expected)
                        .map(|(_, ready)| ready.clone())
                })
                .collect::<Result<Vec<_>>>()?
        };
        for route in reviewed {
            route.authorize()?;
        }
        Ok(ready
            .iter()
            .map(|ready| ready.execution.effect_session().map(str::to_owned))
            .collect())
    }

    pub(super) fn pin(
        &self,
        roles: &[(Action, Selector)],
        reviewed: &[Route],
        runtime: bool,
    ) -> Result<Vec<Pinned>> {
        for route in reviewed {
            route.authorize()?;
        }
        let table = self.owner.lock();
        table.open()?;
        let routes = roles
            .iter()
            .zip(reviewed)
            .map(|(role, expected)| {
                let (actual, ready) = self.resolve_ready(&table, role, expected)?;
                if !ready.actions.contains(&role.0) {
                    return Err(EnvironmentError::Unsupported);
                }
                Ok((actual, ready))
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(routes
            .into_iter()
            .map(|(route, ready)| Pinned {
                route,
                lease: ready.lease(runtime),
            })
            .collect())
    }

    pub(super) fn commit_computer<T>(
        &self,
        pins: &[Pinned],
        send: impl FnOnce() -> Result<T>,
    ) -> Result<T> {
        for pin in pins {
            pin.route.authorize()?;
        }
        let table = self.owner.lock();
        table.open()?;
        for pin in pins {
            let Status::Ready(ready) = &table.get(pin.route.mount.id)?.status else {
                return Err(EnvironmentError::Stale);
            };
            if !Arc::ptr_eq(ready, &pin.lease.ready) || !ready.actions.contains(&pin.route.action) {
                return Err(EnvironmentError::Stale);
            }
        }
        send()
    }

    // A retained shell may outlive normal Run closure, but its exact route may not change.
    // The table retains its final routing snapshot even after the Ready state is drained.
    pub(super) fn pin_reserved_shell(
        &self,
        selector: &Selector,
        reserved: &Pinned,
    ) -> Result<Pinned> {
        reserved.route.authorize()?;
        let table = self.owner.lock();
        let actual = self
            .select(&table, selector, None)
            .and_then(|entry| {
                self.resolve_operands(
                    entry,
                    Action::Shell,
                    selector,
                    None,
                    Some(&reserved.lease.ready.cwd),
                )
            })
            .map_err(|_| EnvironmentError::Stale)?;
        if !reserved.route.same(&actual) {
            return Err(EnvironmentError::Stale);
        }
        if !reserved.lease.ready.actions.contains(&Action::Shell) {
            return Err(EnvironmentError::Unsupported);
        }
        Ok(Pinned {
            route: actual,
            lease: reserved.lease.clone(),
        })
    }

    pub(super) fn project(route: &Route, native: &str, exact: bool) -> Result<String> {
        let native = route
            .parse_result_path(native)
            .map_err(|_| EnvironmentError::Unrepresentable)?;
        let requested = route
            .native
            .as_ref()
            .ok_or(EnvironmentError::Unrepresentable)?;
        if (!route.mount.host_operands(route.action) && !route.contains(&native))
            || (exact && &native != requested)
            || native.suffix(requested).is_none()
        {
            return Err(EnvironmentError::Unrepresentable);
        }
        Ok(native.to_string())
    }

    pub(super) fn record_process(&self, route: &Route, native: String) -> Result<String> {
        let table = self.owner.lock();
        table.open()?;
        let Status::Ready(ready) = &table.get(route.mount.id)?.status else {
            return Err(EnvironmentError::Stale);
        };
        let mut scope = self.processes.0.lock().expect("process scope");
        if scope.closed {
            return Err(EnvironmentError::Stale);
        }
        scope
            .references
            .retain(|_, reference| reference.ready.strong_count() > 0);
        let key = format!("process-{}", Uuid::new_v4());
        scope.references.insert(
            key.clone(),
            ProcessReference {
                mount: route.mount.id,
                native,
                cwd: route.cwd.clone(),
                ready: Arc::downgrade(ready),
            },
        );
        Ok(key)
    }

    pub(super) fn record_discovered(
        &self,
        pinned: &Pinned,
        processes: &[DiscoveredProcess],
    ) -> Result<Vec<String>> {
        let mount = &pinned.route.mount;
        let mut handles = BTreeSet::new();
        let references = processes
            .iter()
            .map(|process| {
                if process.handle.is_empty() || !handles.insert(&process.handle) {
                    return Err(EnvironmentError::Io);
                }
                let cwd = process
                    .cwd
                    .as_deref()
                    .map(|raw| AbsolutePath::parse(pinned.lease.ready.cwd.style(), raw))
                    .transpose()?;
                if cwd.as_ref().is_some_and(|cwd| !pinned.route.contains(cwd)) {
                    return Err(EnvironmentError::Unrepresentable);
                }
                Ok((
                    format!("process-{}", Uuid::new_v4()),
                    ProcessReference {
                        mount: mount.id,
                        cwd,
                        native: process.handle.clone(),
                        ready: Arc::downgrade(&pinned.lease.ready),
                    },
                ))
            })
            .collect::<Result<Vec<_>>>()?;
        let table = self.owner.lock();
        table.open()?;
        table.get(mount.id)?;
        let mut scope = self.processes.0.lock().expect("process scope");
        if scope.closed {
            return Err(EnvironmentError::Stale);
        }
        let keys = references.iter().map(|(key, _)| key.clone()).collect();
        scope.references.extend(references);
        Ok(keys)
    }

    pub(super) fn take_process(&self, reference: &str) -> bool {
        self.processes
            .0
            .lock()
            .expect("process scope")
            .references
            .remove(reference)
            .is_some()
    }

    pub(super) fn record_process_cleanup(&self, error: EnvironmentError) {
        self.processes
            .0
            .lock()
            .expect("process scope")
            .cleanup
            .push(error);
    }

    pub(crate) async fn close_processes(
        &self,
        deadline: tokio::time::Instant,
    ) -> Vec<EnvironmentError> {
        let processes = {
            let mut scope = self.processes.0.lock().expect("process scope");
            scope.closed = true;
            std::mem::take(&mut scope.references)
        };
        let active = processes.into_values().filter_map(|process| {
            // This is cleanup on the original execution, never new dispatch through an alias.
            // A retired execution still held by a retained invocation can release this handle
            // now; once the execution owns close, it settles its remaining handles itself.
            Some((process.ready.upgrade()?.cleanup_lease()?, process.native))
        });
        let jobs = active
            .map(|(lease, process)| {
                tokio::spawn(async move {
                    let result = lease
                        .ready
                        .execution
                        .process(
                            ProcessControl {
                                process,
                                operation: ProcessOperation::Release,
                            },
                            CancellationToken::new(),
                        )
                        .await?;
                    if result.accepted {
                        Ok(())
                    } else {
                        Err(EnvironmentError::Cleanup)
                    }
                })
            })
            .collect::<Vec<_>>();
        let mut issues = Vec::new();
        for job in jobs {
            record_join(tokio::time::timeout_at(deadline, job).await, &mut issues);
        }
        issues.extend(self.take_process_cleanup());
        issues
    }

    fn take_process_cleanup(&self) -> Vec<EnvironmentError> {
        std::mem::take(&mut self.processes.0.lock().expect("process scope").cleanup)
    }
}
