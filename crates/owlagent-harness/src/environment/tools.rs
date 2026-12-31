use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

use base64::{Engine as _, engine::general_purpose::STANDARD};
use bytes::Bytes;
use owlagent_core::BoxFuture;
use owlagent_core::{Content, OperationId, SafeFailure};
use owlagent_model::CancellationToken;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::{runtime::Handle, sync::oneshot, task::JoinHandle};

use crate::{
    capability::{Capability, CapabilityId, CapabilityRequirements, ResourceRequirement},
    run::{ContextBlock, ContextContribution, ContextRetention},
    tools::{
        EffectTarget, OrderingPolicy, Tool, ToolDeclaration, ToolSource, Toolset,
        registration::ToolResult,
    },
};

use super::{
    Action, AppliedFileChange, EffectContext, Environment, EnvironmentError, FileChangeAction,
    FileEntry, FileOperation, FileRequest, FileResponse, PortRequest, ProcessControl,
    ProcessResult, Result, Selector, ShellRequest, TargetEvidence,
    catalog::{Pinned, Route},
    computer::{self, ComputerOperation},
    desktop::CoordinateSpace,
    files::page_limit,
    shell::ProcessOperation,
};

pub const FOREGROUND_WAIT: Duration = Duration::from_secs(2);
const MAX_BYTES: usize = 1024 * 1024;
const MAX_TOOL_RESULT: usize = 256 * 1024;

pub(crate) type ShellReviewProjection = dyn Fn(&str) -> Option<Value> + Send + Sync;

pub struct EnvironmentCapability {
    id: CapabilityId,
    shell_review: Option<Arc<ShellReviewProjection>>,
    shell_release_after: Duration,
    #[cfg(feature = "codeact")]
    codeact: std::collections::BTreeSet<Action>,
}

impl Default for EnvironmentCapability {
    fn default() -> Self {
        Self {
            id: CapabilityId::new("environment"),
            shell_review: None,
            shell_release_after: FOREGROUND_WAIT,
            #[cfg(feature = "codeact")]
            codeact: std::collections::BTreeSet::new(),
        }
    }
}

impl EnvironmentCapability {
    /// Allow these already-authorized actions in the frozen `CodeAct` directory.
    #[cfg(feature = "codeact")]
    #[must_use]
    pub fn with_codeact_actions(mut self, actions: impl IntoIterator<Item = Action>) -> Self {
        self.codeact = actions.into_iter().collect();
        self
    }

    /// Overrides the foreground wait for runtime-owned Shell calls (default: two seconds).
    #[must_use]
    pub fn with_shell_release_after(mut self, wait: Duration) -> Self {
        self.shell_release_after = wait.max(Duration::from_millis(1));
        self
    }

    /// Enables shell risk review using a Host-provided safe projection of the command.
    /// The Host must exclude credentials and other private data. Return `None` when the
    /// command cannot be assessed safely; the Review failure policy then decides.
    #[must_use]
    pub fn with_shell_review_projection(
        mut self,
        project: impl Fn(&str) -> Option<Value> + Send + Sync + 'static,
    ) -> Self {
        self.shell_review = Some(Arc::new(project));
        self
    }
}

impl Capability for EnvironmentCapability {
    fn id(&self) -> &CapabilityId {
        &self.id
    }

    fn requirements(&self) -> CapabilityRequirements {
        CapabilityRequirements {
            environment: ResourceRequirement::Optional,
            ..CapabilityRequirements::default()
        }
    }

    fn bind(
        self: std::sync::Arc<Self>,
        _: crate::run::BindContext<'_>,
    ) -> std::result::Result<crate::capability::Binding, owlagent_core::SafeFailure> {
        Ok(crate::capability::Binding::default().with_hooks(self))
    }
}
impl crate::capability::BoundCapability for EnvironmentCapability {
    fn wraps(&self, _: crate::capability::HookPhase) -> bool {
        false
    }
    fn toolsets(self: std::sync::Arc<Self>) -> Vec<std::sync::Arc<dyn crate::tools::BoundToolset>> {
        vec![self]
    }

    fn context<'a>(
        &'a self,
        context: crate::capability::RunView<'a>,
    ) -> crate::capability::HookFuture<'a, ContextContribution> {
        Box::pin(async move {
            let Some(environment) = context.environment() else {
                return Ok(ContextContribution::default());
            };
            let outline = environment.outline();
            let data = if outline.mounts.is_empty() {
                Vec::new()
            } else {
                vec![ContextBlock::sourced(
                    owlagent_core::ContextGroup::EnvironmentContext,
                    "Workspace outline",
                    "environment",
                    &outline.revision,
                    &serde_json::to_string(&outline).expect("serializable outline"),
                    ContextRetention::Optional { priority: 0 },
                )]
            };
            Ok(ContextContribution {
                data,
                ..ContextContribution::default()
            })
        })
    }
}
impl crate::tools::BoundToolset for EnvironmentCapability {
    fn id(&self) -> &'static str {
        "EnvironmentCapability"
    }
    fn prepare<'a>(
        &'a self,
        context: crate::capability::RunView<'a>,
    ) -> crate::capability::HookFuture<'a, crate::tools::Toolset> {
        Box::pin(async move {
            let Some(environment) = context.environment() else {
                return Ok(Toolset::default());
            };
            let actions = environment.visible_actions();
            let has = |action| actions.contains(&action);
            let tools = Action::ALL
                .iter()
                .copied()
                .filter(|action| !action.is_computer())
                .filter(|action| match action {
                    Action::CopySource => false,
                    Action::CopyDestination => has(Action::CopySource) && has(*action),
                    _ => has(*action),
                })
                .map(|action| self.register(action))
                .collect::<Vec<_>>();
            Ok(tools.into_iter().collect())
        })
    }
}

impl EnvironmentCapability {
    fn register(&self, action: Action) -> Tool<()> {
        let shell_review = self.shell_review.clone();
        let (name, description, fields, required) = schema(action);
        let properties = fields
            .iter()
            .map(|(key, kind)| ((*key).into(), json!({"type":kind})))
            .chain(
                selector_fields(action)
                    .iter()
                    .map(|key| ((*key).into(), json!({"type":["string", "null"]}))),
            )
            .collect::<serde_json::Map<_, _>>();
        let mut declaration = ToolDeclaration::new(
            name,
            json!({"type":"object","additionalProperties":false,"properties":properties,"required":required}),
        );
        declaration.source = ToolSource::Named("environment".into());
        declaration.version = "2".into();
        declaration.description = Some(description.into());
        declaration.max_result_bytes = MAX_TOOL_RESULT;
        #[cfg(feature = "codeact")]
        if self.codeact.contains(&action) {
            declaration.codeact = crate::capability::codeact::CodeActToolPolicy::Inline;
        }
        declaration.transferable = action == Action::Shell;
        declaration.release_after = (action == Action::Shell).then_some(self.shell_release_after);
        declaration.ordering = match action {
            Action::Inspect
            | Action::Wait
            | Action::Input
            | Action::Eof
            | Action::Kill
            | Action::Release
            | Action::Interrupt
            | Action::Terminate => OrderingPolicy::Control,
            _ => OrderingPolicy::Independent,
        };
        crate::tools::Tool::<()>::adapted(
            declaration,
            crate::tools::adapter::Transport::Environment {
                action,
                shell_review,
                coordinates: None,
            },
        )
        .redact_review_args(|value| {
            let mut projection = json!({});
            for key in [
                "alias",
                "cwd",
                "path",
                "src",
                "dst",
                "src_alias",
                "dst_alias",
                "process_id",
            ] {
                if let Some(value) = value.get(key) {
                    projection[key] = value.clone();
                }
            }
            projection
        })
    }
}

fn selector_fields(action: Action) -> &'static [&'static str] {
    match action {
        Action::CopyDestination => &["src_alias", "dst_alias"],
        Action::Shell => &["alias", "cwd"],
        Action::Inspect
        | Action::Wait
        | Action::Input
        | Action::Eof
        | Action::Kill
        | Action::Release
        | Action::Interrupt
        | Action::Terminate => &[],
        _ => &["alias"],
    }
}

type Schema = (
    &'static str,
    &'static str,
    &'static [(&'static str, &'static str)],
    &'static [&'static str],
);
const PATH: &[(&str, &str)] = &[("path", "string")];
const PROCESS: &[(&str, &str)] = &[("process_id", "string")];
const READ: &[(&str, &str)] = &[
    ("path", "string"),
    ("offset", "integer"),
    ("limit", "integer"),
];

#[expect(
    clippy::too_many_lines,
    reason = "keep the advertised schemas in one auditable action table"
)]
fn schema(action: Action) -> Schema {
    let (description, fields, required): (_, &'static [(&str, &str)], &'static [&str]) =
        match action {
            Action::Stat => ("Read one entry's metadata.", PATH, &["path"]),
            Action::Read | Action::Stream => (
                "Read bounded file bytes as base64 at a byte offset.",
                READ,
                &["path"],
            ),
            Action::List => (
                "List a stable, bounded page of directory entries.",
                &[
                    ("path", "string"),
                    ("recursive", "boolean"),
                    ("limit", "integer"),
                    ("offset", "integer"),
                ],
                &[],
            ),
            Action::Search => (
                "Search for a literal in a bounded page of matching lines.",
                &[
                    ("path", "string"),
                    ("literal", "string"),
                    ("regex", "boolean"),
                    ("offset", "integer"),
                    ("limit", "integer"),
                    ("line_bytes", "integer"),
                ],
                &["literal"],
            ),
            Action::Write => (
                "Create a UTF-8 file. Overwrite only when explicitly requested.",
                &[
                    ("path", "string"),
                    ("text", "string"),
                    ("overwrite", "boolean"),
                ],
                &["path", "text"],
            ),
            Action::Patch => (
                "Replace one unique text match.",
                &[("path", "string"), ("old", "string"), ("new", "string")],
                &["path", "old", "new"],
            ),
            Action::CopyDestination => (
                "Copy one bounded file to an independently selected destination.",
                &[
                    ("src", "string"),
                    ("dst", "string"),
                    ("overwrite", "boolean"),
                ],
                &["src", "dst"],
            ),
            Action::Move => (
                "Move an entry within the selected mount.",
                &[
                    ("src", "string"),
                    ("dst", "string"),
                    ("recursive", "boolean"),
                ],
                &["src", "dst"],
            ),
            Action::Remove => (
                "Remove an entry within the selected mount.",
                &[("path", "string"), ("recursive", "boolean")],
                &["path"],
            ),
            Action::Shell => (
                "Run a command with the mount's Host-selected native shell.",
                &[("command", "string"), ("execution_timeout_ms", "integer")],
                &["command"],
            ),
            Action::Inspect => (
                "Inspect the status of a known Run process.",
                PROCESS,
                &["process_id"],
            ),
            Action::Wait => (
                "Observe a known process at independent, non-consuming stdout and stderr offsets.",
                &[
                    ("process_id", "string"),
                    ("stdout_offset", "integer"),
                    ("stderr_offset", "integer"),
                    ("limit", "integer"),
                    ("wait_ms", "integer"),
                ],
                &["process_id"],
            ),
            Action::Input => (
                "Write UTF-8 to the known process's stdin.",
                &[("process_id", "string"), ("text", "string")],
                &["process_id", "text"],
            ),
            Action::Eof
            | Action::Kill
            | Action::Release
            | Action::Interrupt
            | Action::Terminate => (
                "Apply this control to a known Run process.",
                PROCESS,
                &["process_id"],
            ),
            Action::PortInspect | Action::PortWait => (
                "Observe whether a port is listening. This does not expose the port or prove application health.",
                &[("port", "integer"), ("wait_ms", "integer")],
                &["port"],
            ),
            Action::Discover => (
                "Discover bounded native process observations on one mount.",
                &[("limit", "integer")],
                &[],
            ),
            Action::CopySource => ("Unavailable as a standalone action.", &[], &[]),
            _ => unreachable!("computer actions are registered separately"),
        };
    let name = if action == Action::CopyDestination {
        "file_copy"
    } else {
        action.name()
    };
    (name, description, fields, required)
}

#[derive(Deserialize)]
#[serde(default, deny_unknown_fields)]
struct Arguments {
    alias: Option<String>,
    path: Option<String>,
    cwd: Option<String>,
    process_id: Option<String>,
    src: Option<String>,
    dst: Option<String>,
    src_alias: Option<String>,
    dst_alias: Option<String>,
    offset: u64,
    limit: Option<usize>,
    recursive: bool,
    literal: String,
    regex: bool,
    line_bytes: usize,
    overwrite: bool,
    text: String,
    old: String,
    new: String,
    command: String,
    execution_timeout_ms: Option<u64>,
    stdout_offset: u64,
    stderr_offset: u64,
    wait_ms: u64,
    port: u16,
}

impl Default for Arguments {
    fn default() -> Self {
        Self {
            alias: None,
            path: None,
            cwd: None,
            process_id: None,
            src: None,
            dst: None,
            src_alias: None,
            dst_alias: None,
            offset: 0,
            limit: None,
            recursive: false,
            literal: String::new(),
            regex: false,
            line_bytes: 512,
            overwrite: false,
            text: String::new(),
            old: String::new(),
            new: String::new(),
            command: String::new(),
            execution_timeout_ms: None,
            stdout_offset: 0,
            stderr_offset: 0,
            wait_ms: 0,
            port: 0,
        }
    }
}

#[derive(Clone)]
pub(crate) struct CapturedSkillFile {
    pub(crate) address: super::EnvironmentFileRef,
    mount: super::MountId,
    pub(crate) binding: DurableRole,
}

impl CapturedSkillFile {
    fn selector(&self) -> Selector {
        Selector {
            alias: Some(self.address.alias.clone()),
            path: Some(self.address.path.clone()),
            ..Selector::default()
        }
    }

    pub(crate) async fn stat(&self, view: &Environment, cancel: &CancellationToken) -> Result<()> {
        let mut reviewed = EnvironmentCall {
            action: Action::Stat,
            roles: vec![(Action::Stat, self.selector())],
            operation: Operation::File(FileOperation::Stat),
            parameters: Value::Null,
        }
        .review_checked(view.clone(), Some(self.mount))?;
        reviewed.ready(cancel).await?;
        reviewed.capture_sessions()?;
        let call = reviewed.pin(false)?;
        let stat = &call.pinned[0];
        let authorize = || stat.route.authorize().is_ok();
        stat_exact(
            stat,
            &OperationId::new(uuid::Uuid::new_v4().to_string()),
            cancel.clone(),
            &authorize,
            true,
        )
        .await?;
        Ok(())
    }

    pub(crate) async fn read(
        &self,
        view: &Environment,
        roots: &[super::EnvironmentFileRef],
        limit: usize,
        cancel: &CancellationToken,
        authority: impl Fn() -> bool + Send + Sync + 'static,
    ) -> Result<Bytes> {
        if !authority() {
            return Err(EnvironmentError::Denied);
        }
        let mut reviewed = EnvironmentCall::program(self.selector(), limit)
            .review_checked(view.clone(), Some(self.mount))?;
        if reviewed.routes.iter().any(|route| {
            route.mount.id != self.mount || route.mount.config.binding.target != self.binding.target
        }) {
            return Err(EnvironmentError::Stale);
        }
        reviewed.ready(cancel).await?;
        reviewed.capture_sessions()?;
        let call = reviewed.pin(false)?;
        if !within_skill_roots(&call.pinned[0], roots) {
            return Err(EnvironmentError::Stale);
        }
        call.acquire_pinned_file(
            limit as u64,
            &OperationId::new(uuid::Uuid::new_v4().to_string()),
            cancel.clone(),
            authority,
            true,
        )
        .await
    }

    pub(crate) fn incarnation(&self) -> super::MountId {
        self.mount
    }
}

fn within_skill_roots(pinned: &Pinned, roots: &[super::EnvironmentFileRef]) -> bool {
    let route = &pinned.route;
    let Some(file) = &route.native else {
        return false;
    };
    let mount = &route.mount;
    let Ok(style) = route.live_style() else {
        return false;
    };
    let cwd = mount.configured_cwd().unwrap_or(&pinned.lease.ready.cwd);
    let boundary = mount.native_root.as_ref().unwrap_or(cwd);
    let below = |raw| {
        let root = if style.operand_is_anchored(raw) {
            super::AbsolutePath::parse(style, raw)
        } else {
            cwd.join(raw)
        };
        root.is_ok_and(|root| {
            root.suffix(boundary).is_some()
                && matches!(file.suffix(&root), Some([_, name]) if name == "SKILL.md")
        })
    };
    if roots.is_empty() {
        below(".agents/skills")
    } else {
        roots
            .iter()
            .take(32)
            .any(|root| root.alias == mount.config.alias && below(&root.path))
    }
}

/// Selects the filesystem boundary for a typed read or directory listing.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ReadScope {
    /// Honor the mount's filesystem scope for an explicit tool operation.
    Mount,
    /// Stay within the mount root and refuse symlink traversal on Direct Local.
    Confined,
}

impl Environment {
    /// Check current authority before projecting previously captured metadata or content.
    /// # Errors
    /// Rejects non-read operations and routes outside the current mount and grants.
    pub fn check_read(
        &self,
        selector: Selector,
        mount: super::MountId,
        action: Action,
    ) -> Result<()> {
        if selector.path.is_none() {
            return Err(EnvironmentError::InvalidPath);
        }
        if !matches!(action, Action::List | Action::Stat | Action::Read) {
            return Err(EnvironmentError::Denied);
        }
        for route in self.routes_checked(&[(action, selector)], true, Some(mount))? {
            route.authorize()?;
        }
        Ok(())
    }

    /// Stat a pinned path through this view's current file authority.
    /// # Errors
    /// Returns selection, authorization, cancellation or provider errors.
    pub async fn stat(
        &self,
        selector: Selector,
        mount: super::MountId,
        cancel: &CancellationToken,
    ) -> Result<FileEntry> {
        let value = self
            .metadata_page(
                selector,
                mount,
                Action::Stat,
                FileOperation::Stat,
                ReadScope::Mount,
                cancel,
            )
            .await?;
        serde_json::from_value(value).map_err(|_| EnvironmentError::Unrepresentable)
    }

    /// Read a complete file; reject a larger file rather than delivering a prefix.
    /// # Errors
    /// Both stat and read must be authorized on the same mount incarnation.
    pub async fn read(
        &self,
        selector: Selector,
        mount: super::MountId,
        limit: usize,
        scope: ReadScope,
        cancel: &CancellationToken,
    ) -> Result<Bytes> {
        if selector.path.is_none() {
            return Err(EnvironmentError::InvalidPath);
        }
        let mut reviewed =
            EnvironmentCall::program(selector, limit).review_checked(self.clone(), Some(mount))?;
        reviewed.check_read_scope(scope)?;
        reviewed.ready(cancel).await?;
        reviewed.capture_sessions()?;
        reviewed
            .pin(false)?
            .acquire_pinned_file(
                limit as u64,
                &OperationId::new(uuid::Uuid::new_v4().to_string()),
                cancel.clone(),
                || true,
                scope == ReadScope::Confined,
            )
            .await
    }

    /// List one non-recursive page of at most 256 entries on the selected mount.
    /// # Errors
    /// Returns selection, authorization, cancellation, bounds or provider errors.
    pub async fn list(
        &self,
        selector: Selector,
        mount: super::MountId,
        offset: usize,
        limit: usize,
        scope: ReadScope,
        cancel: &CancellationToken,
    ) -> Result<(Vec<FileEntry>, bool)> {
        super::files::page_limit(limit)?;
        let mut page = self
            .metadata_page(
                selector,
                mount,
                Action::List,
                FileOperation::List {
                    recursive: false,
                    offset,
                    limit,
                },
                scope,
                cancel,
            )
            .await?;
        let more = page["has_more"]
            .as_bool()
            .ok_or(EnvironmentError::Unrepresentable)?;
        let entries: Vec<FileEntry> = serde_json::from_value(page["entries"].take())
            .map_err(|_| EnvironmentError::Unrepresentable)?;
        if entries.len() > limit {
            return Err(EnvironmentError::Limit);
        }
        Ok((entries, more))
    }

    async fn metadata_page(
        &self,
        selector: Selector,
        mount: super::MountId,
        action: Action,
        operation: FileOperation,
        scope: ReadScope,
        cancel: &CancellationToken,
    ) -> Result<Value> {
        if selector.path.is_none() {
            return Err(EnvironmentError::InvalidPath);
        }
        let mut reviewed = EnvironmentCall {
            action,
            roles: vec![(action, selector)],
            operation: Operation::File(operation),
            parameters: json!({}),
        }
        .review_checked(self.clone(), Some(mount))?;
        reviewed.check_read_scope(scope)?;
        reviewed.ready(cancel).await?;
        reviewed.capture_sessions()?;
        let call = reviewed.pin(false)?;
        let route = call.pinned[0].route.clone();
        let value = call.run_with_read_scope(cancel.clone(), scope).await?;
        route.authorize()?;
        Ok(value)
    }

    pub(crate) fn capture_skill_file(
        &self,
        address: super::EnvironmentFileRef,
        expected: Option<super::MountId>,
    ) -> Result<CapturedSkillFile> {
        let roles = [(
            Action::Stat,
            Selector {
                alias: Some(address.alias.clone()),
                path: Some(address.path.clone()),
                ..Selector::default()
            },
        )];
        let routes = self.routes_checked(&roles, true, expected)?;
        let route = &routes[0];
        route.authorize()?;
        if route
            .native
            .as_ref()
            .is_none_or(|path| !route.contains(path) || path.to_string() != address.path)
        {
            return Err(EnvironmentError::InvalidPath);
        }
        Ok(CapturedSkillFile {
            address,
            mount: route.mount.id,
            binding: DurableRole::from(route),
        })
    }

    pub(crate) async fn skill_files(
        &self,
        root: Selector,
        limit: usize,
        cancel: &CancellationToken,
    ) -> Result<Vec<(super::EnvironmentFileRef, super::MountId)>> {
        let mut reviewed = EnvironmentCall {
            action: Action::List,
            roles: vec![(Action::List, root)],
            operation: Operation::File(FileOperation::List {
                recursive: false,
                offset: 0,
                limit,
            }),
            parameters: json!({}),
        }
        .review(self.clone())?;
        reviewed.ready(cancel).await?;
        reviewed.capture_sessions()?;
        let call = reviewed.pin(false)?;
        let route = call.pinned[0].route.clone();
        let entry = &call.pinned[0];
        let base = route.native.as_ref().ok_or(EnvironmentError::Stale)?;
        let boundary = route
            .mount
            .native_root
            .as_ref()
            .unwrap_or(&entry.lease.ready.cwd);
        if base.suffix(boundary).is_none() {
            return Err(EnvironmentError::InvalidPath);
        }
        let Operation::File(operation) = call.operation else {
            unreachable!("skill list")
        };
        let operation_id = OperationId::new(uuid::Uuid::new_v4().to_string());
        let authorize = || route.authorize().is_ok();
        let response = entry
            .lease
            .ready
            .execution
            .files_scoped(
                file_request(entry, operation),
                cancel.clone(),
                EffectContext {
                    operation: &operation_id,
                    authorized: &authorize,
                },
            )
            .await?;
        let page = project_file(entry, response)?;
        let entries = page["entries"]
            .as_array()
            .ok_or(EnvironmentError::Unrepresentable)?;
        let base = route.native.as_ref().ok_or(EnvironmentError::Stale)?;
        entries
            .iter()
            .filter(|entry| entry["kind"] == "directory")
            .map(|entry| {
                let path = super::AbsolutePath::parse(
                    route.live_style()?,
                    entry["path"]
                        .as_str()
                        .ok_or(EnvironmentError::Unrepresentable)?,
                )?;
                if path.suffix(base).is_none_or(|suffix| suffix.len() != 1) {
                    return Err(EnvironmentError::Unrepresentable);
                }
                Ok((
                    super::EnvironmentFileRef {
                        alias: route.mount.config.alias.clone(),
                        path: path.join_component("SKILL.md")?.to_string(),
                    },
                    route.mount.id,
                ))
            })
            .collect()
    }
}

pub(crate) struct EnvironmentCall {
    action: Action,
    roles: Vec<(Action, Selector)>,
    operation: Operation,
    parameters: Value,
}

enum Operation {
    Computer(Box<ComputerOperation>),
    File(FileOperation),
    Import(
        crate::capability::objects::ObjectImport,
        crate::capability::objects::ImportArgs,
    ),
    Copy {
        overwrite: bool,
    },
    Move {
        recursive: bool,
    },
    Shell(ShellRequest),
    Process(ProcessOperation),
    Discover(usize),
    Port(PortRequest),
}

impl EnvironmentCall {
    #[expect(
        clippy::too_many_lines,
        reason = "bind all operands and grants before resolving desktop readiness"
    )]
    pub(crate) fn computer(
        command: computer::ComputerCommand,
        arguments: &Value,
        coordinates: CoordinateSpace,
        view: Environment,
        #[cfg(feature = "realtime")] control: Option<&crate::realtime::desktop::ControlScope>,
    ) -> std::result::Result<ReviewedOperation, SafeFailure> {
        let (action, decoded, access_mount, required) = match command {
            computer::ComputerCommand::Atomic(action) => (
                action,
                computer::decode(action, arguments)?,
                None,
                Vec::new(),
            ),
            computer::ComputerCommand::Accessibility(facet) => {
                let prepared = super::accessibility::prepare(facet, arguments, &view.computers.1)?;
                let action = prepared.action();
                let mount = prepared.mount;
                let required = prepared.required.clone();
                let decoded = computer::DecodedComputer {
                    alias: prepared.alias.clone(),
                    reference: prepared.observation.clone(),
                    task: computer::ComputerTask::Accessibility(prepared),
                    effective: arguments.clone(),
                };
                (action, decoded, mount, required)
            }
        };
        #[cfg(feature = "realtime")]
        let live_anchor = control.is_some() && decoded.reference.as_deref() == Some("live");
        #[cfg(not(feature = "realtime"))]
        let live_anchor = false;
        let reference = decoded
            .reference
            .as_deref()
            .filter(|_| !live_anchor)
            .map(|id| view.computers.get(id))
            .transpose()
            .map_err(|error| error.safe())?;
        if let Some(reference) = &reference
            && (access_mount.is_some_and(|mount| mount != reference.mount)
                || decoded
                    .alias
                    .as_ref()
                    .is_some_and(|alias| *alias != reference.alias))
        {
            return Err(EnvironmentError::Stale.safe());
        }
        let expected = reference
            .as_ref()
            .map(|reference| reference.mount)
            .or(access_mount);
        let selector = Selector {
            alias: reference
                .as_ref()
                .map(|reference| reference.alias.clone())
                .or(decoded.alias.clone()),
            ..Selector::default()
        };
        #[cfg(feature = "realtime")]
        let (decoded, selector, expected, coordinates, live) = if let Some(control) = control {
            let mut decoded = decoded;
            let share = control
                .share
                .as_ref()
                .ok_or_else(|| EnvironmentError::Denied.safe())?;
            let scoped = view
                .desktop_selector(share.mount)
                .map_err(|error| error.safe())?;
            if expected.is_some_and(|mount| mount != share.mount)
                || selector.alias.is_some() && selector.alias != scoped.alias
                || reference.as_ref().is_some_and(|reference| {
                    reference.stamp != Some(control.stamp)
                        || reference.anchor.target_id != share.display
                })
            {
                return Err(EnvironmentError::Stale.safe());
            }
            control
                .check(action, live_anchor)
                .map_err(crate::run::realtime::desktop_failure)?;
            for action in &required {
                control
                    .check(*action, false)
                    .map_err(crate::run::realtime::desktop_failure)?;
            }
            if let computer::ComputerTask::Observe { target, .. } = &mut decoded.task {
                if target
                    .as_ref()
                    .is_some_and(|target| target != &share.display)
                {
                    return Err(EnvironmentError::Denied.safe());
                }
                *target = Some(share.display.clone());
                decoded.effective["target_id"] = json!(share.display);
            }
            (
                decoded,
                scoped,
                Some(share.mount),
                CoordinateSpace::Normalized1000,
                Some(computer::LiveComputerOperation {
                    control: control.clone(),
                    live_anchor,
                }),
            )
        } else {
            (decoded, selector, expected, coordinates, None)
        };
        let operation = Operation::Computer(Box::new(ComputerOperation {
            task: decoded.task,
            reference,
            coordinates,
            scope: view.computers.clone(),
            #[cfg(feature = "realtime")]
            live,
        }));
        Self {
            action,
            roles: std::iter::once(action)
                .chain(required)
                .map(|action| (action, selector.clone()))
                .collect(),
            operation,
            parameters: decoded.effective,
        }
        .review_checked(view, expected)
        .map_err(|error| error.safe())
    }

    pub(crate) fn program(selector: Selector, limit: usize) -> Self {
        Self {
            action: Action::Read,
            roles: vec![(Action::Stat, selector.clone()), (Action::Read, selector)],
            parameters: json!({"max_source_bytes":limit}),
            operation: Operation::File(FileOperation::Stat),
        }
    }

    pub(crate) fn import(
        import: crate::capability::objects::ObjectImport,
        args: crate::capability::objects::ImportArgs,
    ) -> Self {
        let selector = Selector {
            path: Some(args.path.clone()),
            alias: args.alias.clone(),
            ..Selector::default()
        };
        Self {
            action: Action::Read,
            roles: vec![(Action::Stat, selector.clone()), (Action::Read, selector)],
            parameters: json!({"max_object_bytes":import.bound.limit, "operands":args}),
            operation: Operation::Import(import, args),
        }
    }

    #[expect(
        clippy::too_many_lines,
        reason = "decode and collapse all model arguments once at the trusted tool marker"
    )]
    pub(crate) fn decode(action: Action, raw: &Value) -> Result<Self> {
        let (_, _, allowed, required) = schema(action);
        let object = raw.as_object().ok_or(EnvironmentError::Selection)?;
        if required
            .iter()
            .any(|key| raw.get(*key).is_none_or(Value::is_null))
            || object.keys().any(|key| {
                !selector_fields(action).contains(&key.as_str())
                    && !allowed.iter().any(|(field, _)| key == field)
            })
        {
            return Err(EnvironmentError::Selection);
        }
        let a: Arguments =
            serde_json::from_value(raw.clone()).map_err(|_| EnvironmentError::Selection)?;
        let ref_required = matches!(
            action,
            Action::Inspect
                | Action::Wait
                | Action::Input
                | Action::Eof
                | Action::Kill
                | Action::Release
                | Action::Interrupt
                | Action::Terminate
        );
        if ref_required && a.process_id.as_ref().is_none_or(String::is_empty) {
            return Err(EnvironmentError::Selection);
        }
        if a.wait_ms > 30_000 {
            return Err(EnvironmentError::Limit);
        }
        let roles = match action {
            Action::CopyDestination => vec![
                (
                    Action::CopySource,
                    Selector {
                        alias: a.src_alias,
                        path: a.src,
                        ..Selector::default()
                    },
                ),
                (
                    Action::CopyDestination,
                    Selector {
                        alias: a.dst_alias,
                        path: a.dst,
                        ..Selector::default()
                    },
                ),
            ],
            Action::Move => vec![
                (
                    action,
                    Selector {
                        alias: a.alias.clone(),
                        path: a.src,
                        ..Selector::default()
                    },
                ),
                (
                    action,
                    Selector {
                        alias: a.alias,
                        path: a.dst,
                        ..Selector::default()
                    },
                ),
            ],
            _ => vec![(
                action,
                Selector {
                    alias: a.alias,
                    path: a.path.or_else(|| {
                        matches!(action, Action::List | Action::Search).then(|| ".".into())
                    }),
                    cwd: a.cwd,
                    process: a.process_id,
                },
            )],
        };
        let offset = || usize::try_from(a.offset).map_err(|_| EnvironmentError::Limit);
        let (operation, parameters) = match action {
            Action::Stat => (Operation::File(FileOperation::Stat), json!({})),
            Action::Read | Action::Stream => {
                let limit = a.limit.unwrap_or(8192);
                if !(1..=48 * 1024).contains(&limit) {
                    return Err(EnvironmentError::Limit);
                }
                let op = if action == Action::Read {
                    FileOperation::Read {
                        offset: a.offset,
                        limit,
                    }
                } else {
                    FileOperation::Stream {
                        offset: a.offset,
                        limit,
                    }
                };
                (
                    Operation::File(op),
                    json!({"offset":a.offset,"limit":limit}),
                )
            }
            Action::List => {
                let limit = page_limit(a.limit.unwrap_or(50))?;
                (
                    Operation::File(FileOperation::List {
                        recursive: a.recursive,
                        offset: offset()?,
                        limit,
                    }),
                    json!({"recursive":a.recursive,"offset":a.offset,"limit":limit}),
                )
            }
            Action::Search => {
                let limit = page_limit(a.limit.unwrap_or(50))?;
                if a.line_bytes == 0 {
                    return Err(EnvironmentError::Limit);
                }
                let params = json!({"literal":a.literal,"regex":a.regex,"offset":a.offset,"limit":limit,"line_bytes":a.line_bytes});
                (
                    Operation::File(FileOperation::Search {
                        literal: a.literal,
                        regex: a.regex,
                        offset: offset()?,
                        limit,
                        line_bytes: a.line_bytes,
                    }),
                    params,
                )
            }
            Action::Write => {
                if a.text.len() > MAX_BYTES {
                    return Err(EnvironmentError::Limit);
                }
                let params = json!({"text":a.text,"overwrite":a.overwrite});
                (
                    Operation::File(FileOperation::Write {
                        bytes: a.text.into_bytes().into(),
                        overwrite: a.overwrite,
                    }),
                    params,
                )
            }
            Action::Patch => {
                if a.old.len().saturating_add(a.new.len()) > MAX_BYTES {
                    return Err(EnvironmentError::Limit);
                }
                let params = json!({"old":a.old,"new":a.new});
                (
                    Operation::File(FileOperation::Patch {
                        old: a.old,
                        new: a.new,
                    }),
                    params,
                )
            }
            Action::Remove => (
                Operation::File(FileOperation::Remove {
                    recursive: a.recursive,
                }),
                json!({"recursive":a.recursive}),
            ),
            Action::Move => (
                Operation::Move {
                    recursive: a.recursive,
                },
                json!({"recursive":a.recursive}),
            ),
            Action::CopyDestination => (
                Operation::Copy {
                    overwrite: a.overwrite,
                },
                json!({"overwrite":a.overwrite}),
            ),
            Action::Shell => {
                if a.command.len() > 32_768 || a.command.contains('\0') {
                    return Err(EnvironmentError::Limit);
                }
                let params =
                    json!({"command":a.command,"execution_timeout_ms":a.execution_timeout_ms});
                (
                    Operation::Shell(ShellRequest {
                        cwd: String::new(),
                        command: a.command,
                        hard_deadline: a.execution_timeout_ms.map(Duration::from_millis),
                        foreground_wait: None,
                    }),
                    params,
                )
            }
            Action::Discover => {
                let limit = a.limit.unwrap_or(20);
                if !(1..=64).contains(&limit) {
                    return Err(EnvironmentError::Limit);
                }
                (Operation::Discover(limit), json!({"limit":limit}))
            }
            Action::PortInspect | Action::PortWait => {
                if a.port == 0 {
                    return Err(EnvironmentError::Selection);
                }
                (
                    Operation::Port(PortRequest {
                        port: a.port,
                        process: None,
                        wait: Duration::from_millis(a.wait_ms),
                    }),
                    json!({"port":a.port,"wait_ms":a.wait_ms}),
                )
            }
            _ => process_operation(
                action,
                a.stdout_offset,
                a.stderr_offset,
                a.wait_ms,
                a.limit,
                a.text,
            )?,
        };
        Ok(Self {
            action,
            roles,
            operation,
            parameters,
        })
    }

    pub(crate) fn review(self, view: Environment) -> Result<ReviewedOperation> {
        self.review_checked(view, None)
    }

    fn review_checked(
        self,
        view: Environment,
        expected: Option<super::MountId>,
    ) -> Result<ReviewedOperation> {
        let routes = view.routes_checked(&self.roles, true, expected)?;
        for route in &routes {
            route.authorize()?;
        }
        let evidence = DurableEnvironmentEvidence {
            version: 2,
            action: self.action,
            parameters: self.parameters,
            roles: routes.iter().map(DurableRole::from).collect(),
        };
        Ok(ReviewedOperation {
            view,
            roles: self.roles,
            operation: self.operation,
            routes,
            evidence,
        })
    }
}

fn process_operation(
    action: Action,
    stdout_offset: u64,
    stderr_offset: u64,
    wait_ms: u64,
    limit: Option<usize>,
    text: String,
) -> Result<(Operation, Value)> {
    let (process, args) = match action {
        Action::Inspect => (ProcessOperation::Inspect, json!({})),
        Action::Wait => {
            let max_bytes = limit.unwrap_or(8192);
            (
                ProcessOperation::Wait {
                    stdout_offset,
                    stderr_offset,
                    max_bytes,
                    wait: Duration::from_millis(wait_ms),
                },
                json!({"stdout_offset":stdout_offset,"stderr_offset":stderr_offset,"max_bytes":max_bytes,"wait_ms":wait_ms}),
            )
        }
        Action::Input => {
            if text.len() > 8192 {
                return Err(EnvironmentError::Limit);
            }
            let params = json!({"text":text});
            (ProcessOperation::Input(text), params)
        }
        Action::Eof => (ProcessOperation::Eof, json!({})),
        Action::Kill => (ProcessOperation::Kill, json!({})),
        Action::Release => (ProcessOperation::Release, json!({})),
        Action::Interrupt => (ProcessOperation::Interrupt, json!({})),
        Action::Terminate => (ProcessOperation::Terminate, json!({})),
        _ => return Err(EnvironmentError::Unsupported),
    };
    Ok((Operation::Process(process), args))
}

/// Detached authority-relevant operands. This type never contains a Run-local `MountId`.
#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DurableEnvironmentEvidence {
    pub version: u8,
    pub action: Action,
    pub roles: Vec<DurableRole>,
    pub parameters: Value,
}

#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DurableRole {
    pub action: Action,
    pub alias: String,
    pub style: Option<super::PathStyle>,
    pub root: String,
    pub path: Option<DurableOperand>,
    pub cwd: Option<DurableOperand>,
    pub working_directory_identity: String,
    pub target: TargetEvidence,
    pub configuration_revision: String,
    pub authority_revision: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(untagged, deny_unknown_fields)]
pub enum DurableOperand {
    Path(String),
    Deferred {
        relative_to_working_directory: String,
    },
    UnresolvedNative {
        operand: String,
    },
}

impl DurableOperand {
    fn capture(
        path: Option<&super::path::AbsolutePath>,
        relative: Option<&str>,
        style: Option<super::PathStyle>,
    ) -> Option<Self> {
        path.map(|path| Self::Path(path.to_string())).or_else(|| {
            relative.map(|relative| {
                if style.is_some() {
                    Self::Deferred {
                        relative_to_working_directory: relative.into(),
                    }
                } else {
                    Self::UnresolvedNative {
                        operand: relative.into(),
                    }
                }
            })
        })
    }

    fn matches_approval(
        saved: Option<&Self>,
        current: Option<&Self>,
        live_relative: Option<&str>,
        allow_unresolved: bool,
    ) -> bool {
        match (saved, current) {
            (
                Some(Self::Deferred {
                    relative_to_working_directory,
                }),
                Some(Self::Path(_)),
            ) => live_relative == Some(relative_to_working_directory.as_str()),
            // An exact saved path is still mandatory after readiness. Only the unchanged
            // approved input may wait for its relative operand to be resolved.
            (Some(Self::UnresolvedNative { operand }), Some(Self::Path(_))) => {
                live_relative == Some(operand)
            }
            (Some(Self::Path(_)), Some(Self::Deferred { .. } | Self::UnresolvedNative { .. })) => {
                allow_unresolved
            }
            (_, Some(Self::Deferred { .. } | Self::UnresolvedNative { .. })) => {
                allow_unresolved && saved == current
            }
            _ => saved == current,
        }
    }
}

impl DurableRole {
    fn same_binding(&self, current: &Self, allow_unresolved: bool) -> bool {
        // A lazy native binding can discover its style without changing its configured root.
        let became_ready = self.style.is_none() && self.root.is_empty() && current.style.is_some();
        self.action == current.action
            && self.alias == current.alias
            && (self.style == current.style
                || became_ready
                || (allow_unresolved && current.style.is_none()))
            && self.root == current.root
            && self.working_directory_identity == current.working_directory_identity
            && self.target == current.target
            && self.configuration_revision == current.configuration_revision
            && self.authority_revision == current.authority_revision
            && self.session == current.session
    }
}

impl From<&Route> for DurableRole {
    fn from(route: &Route) -> Self {
        let mount = &route.mount;
        let binding = &mount.config.binding;
        Self {
            action: route.action,
            alias: mount.config.alias.clone(),
            style: route.style,
            root: mount.configured_root(),
            path: DurableOperand::capture(
                route.native.as_ref(),
                route.relative_path.as_deref(),
                route.style,
            ),
            cwd: DurableOperand::capture(
                route.cwd.as_ref(),
                route.relative_cwd.as_deref(),
                route.style,
            ),
            working_directory_identity: mount.working_directory_identity(),
            target: binding.target.clone(),
            configuration_revision: binding.configuration_revision.clone(),
            authority_revision: binding.authority_revision.clone(),
            session: None,
        }
    }
}

pub(crate) struct ReviewedOperation {
    view: Environment,
    roles: Vec<(Action, Selector)>,
    routes: Vec<Route>,
    operation: Operation,
    pub(crate) evidence: DurableEnvironmentEvidence,
}

impl ReviewedOperation {
    #[cfg(feature = "codeact")]
    pub(crate) async fn read_program(
        self,
        limit: usize,
        operation: OperationId,
        cancel: CancellationToken,
        authority: impl Fn() -> bool + Send + Sync + 'static,
    ) -> Result<Bytes> {
        let call = self.pin(false)?;
        call.acquire_pinned_file(limit as u64, &operation, cancel, authority, false)
            .await
    }

    // Check before opening, then require the resolved result before claiming the batch.
    pub(crate) fn matches_approval(
        &self,
        saved: &DurableEnvironmentEvidence,
        allow_unresolved: bool,
    ) -> bool {
        let current = &self.evidence;
        saved.version == current.version
            && saved.action == current.action
            && saved.parameters == current.parameters
            && saved.roles.len() == current.roles.len()
            && saved
                .roles
                .iter()
                .zip(&current.roles)
                .zip(&self.routes)
                .all(|((saved, current), route)| {
                    saved.same_binding(current, allow_unresolved)
                        && DurableOperand::matches_approval(
                            saved.path.as_ref(),
                            current.path.as_ref(),
                            route.relative_path.as_deref(),
                            allow_unresolved,
                        )
                        && DurableOperand::matches_approval(
                            saved.cwd.as_ref(),
                            current.cwd.as_ref(),
                            route.relative_cwd.as_deref(),
                            allow_unresolved,
                        )
                })
    }

    fn check_read_scope(&self, scope: ReadScope) -> Result<()> {
        if scope == ReadScope::Confined {
            for ((_, selector), route) in self.roles.iter().zip(&self.routes) {
                route.check_confined_operand(
                    selector
                        .path
                        .as_deref()
                        .ok_or(EnvironmentError::InvalidPath)?,
                )?;
            }
        }
        Ok(())
    }

    pub(crate) async fn ready(&mut self, cancel: &CancellationToken) -> Result<()> {
        let hard_deadline =
            matches!(&self.operation, Operation::Shell(request) if request.hard_deadline.is_some());
        for ((action, selector), route) in self.roles.iter().zip(&self.routes).rev() {
            self.view
                .ready(*action, selector, route, cancel, hard_deadline)
                .await?;
        }
        let current = self.view.routes(&self.roles, true)?;
        if !self
            .routes
            .iter()
            .zip(&current)
            .all(|(captured, actual)| captured.matches_resolved(actual))
        {
            return Err(EnvironmentError::Stale);
        }
        for route in &current {
            route.authorize()?;
        }
        if let Operation::Shell(request) = &mut self.operation {
            request.cwd = current[0]
                .cwd
                .as_ref()
                .ok_or(EnvironmentError::Stale)?
                .to_string();
        }
        self.evidence.roles = current.iter().map(DurableRole::from).collect();
        self.routes = current;
        Ok(())
    }

    pub(crate) fn capture_sessions(&mut self) -> Result<()> {
        let sessions = self.view.sessions(&self.roles, &self.routes)?;
        for (role, session) in self.evidence.roles.iter_mut().zip(sessions) {
            role.session = session;
        }
        Ok(())
    }

    pub(crate) fn is_computer_mutation(&self) -> bool {
        matches!(self.operation, Operation::Computer(_)) && self.roles[0].0.is_computer_mutation()
    }

    #[cfg(feature = "realtime")]
    pub(crate) fn computer_input_queue(&self) -> Option<Arc<tokio::sync::Mutex<()>>> {
        if let Operation::Computer(computer) = &self.operation {
            return computer
                .live
                .as_ref()
                .map(|live| live.control.input_queue());
        }
        None
    }

    pub(crate) fn dispatch_check(
        &self,
        invocation: EnvironmentInvocation,
    ) -> impl Fn() -> bool + Send + Sync + use<> {
        let view = self.view.clone();
        let roles = self.roles.clone();
        let routes = self.routes.clone();
        let expected = self
            .evidence
            .roles
            .iter()
            .map(|role| role.session.clone())
            .collect::<Vec<_>>();
        move || {
            let reserved = invocation
                .0
                .lock()
                .expect("environment invocation")
                .pending
                .reserved
                .clone();
            if let Some(reserved) = reserved {
                view.pin_reserved_shell(&roles[0].1, &reserved)
                    .is_ok_and(|pinned| {
                        pinned.lease.ready.execution.effect_session() == expected[0].as_deref()
                    })
            } else {
                view.sessions(&roles, &routes)
                    .is_ok_and(|sessions| sessions == expected)
            }
        }
    }

    pub(crate) fn target(&self, surface: String) -> EffectTarget {
        let primary = self.evidence.roles.last().expect("at least one role");
        EffectTarget {
            surface,
            provider: Some(primary.target.namespace.clone()),
            device: Some(primary.target.target.clone()),
            generation: Some(primary.target.generation.clone()),
            session: primary.session.clone(),
        }
    }

    pub(crate) fn native_operands(&self) -> Value {
        json!({"roles": self.evidence.roles.iter().map(|role| json!({"action":role.action,"alias":role.alias,"path":role.path,"cwd":role.cwd})).collect::<Vec<_>>()})
    }

    pub(crate) fn authorization_operands(&self) -> Value {
        let mut operands = self.native_operands();
        operands["parameters"] = self.evidence.parameters.clone();
        if let Some(reference) = self.roles[0].1.process.as_deref() {
            // The reviewed selector is the Run-local reference; the route holds the native handle.
            operands["parameters"]["process_id"] = json!(reference);
        }
        operands
    }

    pub(crate) fn effect_operands(&self) -> Value {
        let evidence = json!(self.evidence);
        #[cfg(feature = "realtime")]
        if let Operation::Computer(operation) = &self.operation
            && let Some(live) = &operation.live
        {
            return json!({"environment":evidence,"desktop": live.control.evidence(live.live_anchor)});
        }
        evidence
    }

    pub(crate) fn accessibility_action(&self) -> Option<Action> {
        self.evidence
            .action
            .accessibility_method()
            .map(|_| self.evidence.action)
    }

    pub(crate) fn computer_arguments(&self) -> Option<&Value> {
        matches!(&self.operation, Operation::Computer(_)).then_some(&self.evidence.parameters)
    }

    pub(crate) fn review_operands(
        &self,
        requested: &Value,
        shell_review: Option<&ShellReviewProjection>,
    ) -> Option<Value> {
        let mut arguments = self.native_operands();
        if let Operation::Shell(request) = &self.operation {
            let projection = shell_review?(&request.command)?;
            arguments["parameters"] = json!({
                "command_projection": projection,
                "execution_timeout_ms": self.evidence.parameters["execution_timeout_ms"],
            });
            return Some(arguments);
        }
        let private: &[&str] = match self.evidence.action {
            Action::Write
            | Action::Input
            | Action::ComputerTypeText
            | Action::ComputerWriteClipboard => &["text"],
            Action::ComputerPressKeys => &["keys"],
            Action::Patch => &["old", "new"],
            Action::Search => &["literal"],
            _ => &[],
        };
        let parameters = if matches!(&self.operation, Operation::Computer(_)) {
            requested
        } else {
            &self.evidence.parameters
        };
        arguments["parameters"] = match parameters.as_object() {
            Some(parameters) => Value::Object(
                parameters
                    .iter()
                    .map(|(key, value)| {
                        let projected = if key == "request" && self.accessibility_action().is_some_and(Action::is_computer_mutation) {
                            super::accessibility::review_request(value)
                        } else if private.contains(&key.as_str()) {
                            if let Some(items) = value.as_array() {
                                json!({"bytes": items.iter().filter_map(Value::as_str).map(str::len).sum::<usize>(), "count": items.len()})
                            } else {
                                json!({"bytes": value.as_str().map_or(0, str::len)})
                            }
                        } else {
                            value.clone()
                        };
                        (key.clone(), projected)
                    })
                    .collect(),
            ),
            None => parameters.clone(),
        };
        Some(arguments)
    }

    pub(crate) fn invocation(&self, reserve_runtime: bool) -> Result<EnvironmentInvocation> {
        let reserved = if reserve_runtime && matches!(self.operation, Operation::Shell(_)) {
            Some(self.view.pin(&self.roles, &self.routes, true)?.remove(0))
        } else {
            None
        };
        Ok(EnvironmentInvocation(Arc::new(Mutex::new(
            InvocationState {
                view: self.view.clone(),
                executor: Handle::current(),
                pending: PendingInvocation {
                    reserved,
                    operation: None,
                },
            },
        ))))
    }

    pub(super) fn pin(self, runtime: bool) -> Result<PinnedCall> {
        let pinned = self.view.pin(&self.roles, &self.routes, runtime)?;
        self.bind(pinned, runtime)
    }

    fn bind(self, pinned: Vec<Pinned>, runtime: bool) -> Result<PinnedCall> {
        if self
            .evidence
            .roles
            .iter()
            .zip(&pinned)
            .any(|(expected, route)| {
                route.lease.ready.execution.effect_session() != expected.session.as_deref()
            })
        {
            return Err(EnvironmentError::Stale);
        }
        let reference = self
            .roles
            .into_iter()
            .next()
            .and_then(|(_, select)| select.process);
        Ok(PinnedCall {
            view: self.view,
            pinned: Arc::new(pinned),
            operation: self.operation,
            runtime,
            reference,
            effect: None,
        })
    }
}

#[derive(Clone)]
pub(crate) struct EnvironmentInvocation(Arc<Mutex<InvocationState>>);

struct InvocationState {
    view: Environment,
    executor: Handle,
    pending: PendingInvocation,
}

#[derive(Default)]
struct PendingInvocation {
    reserved: Option<Pinned>,
    operation: Option<JoinHandle<()>>,
}

impl PendingInvocation {
    fn settle(self, view: &Environment, executor: &Handle) -> Option<JoinHandle<bool>> {
        if self.reserved.is_none() && self.operation.is_none() {
            return None;
        }
        let view = view.clone();
        // A bounded observer can time out, but native work still owns the lease. The
        // settlement task keeps it until the operation finishes and reports late errors.
        Some(executor.spawn(async move {
            let mut cleaned = true;
            if let Some(operation) = self.operation
                && operation.await.is_err()
            {
                view.record_cleanup(EnvironmentError::Cleanup);
                cleaned = false;
            }
            if let Some(reserved) = self.reserved
                && let Err(error) = reserved.lease.finish().await
            {
                view.record_cleanup(error);
                cleaned = false;
            }
            cleaned
        }))
    }
}

impl Drop for InvocationState {
    fn drop(&mut self) {
        // Admission can discard an unoffered invocation without running its explicit
        // cleanup hook. It must still give back a reservation, even after retirement.
        std::mem::take(&mut self.pending).settle(&self.view, &self.executor);
    }
}

struct CleanupObservation(Option<Environment>);

impl Drop for CleanupObservation {
    fn drop(&mut self) {
        if let Some(view) = self.0.take() {
            view.record_cleanup(EnvironmentError::Cleanup);
        }
    }
}

impl EnvironmentInvocation {
    pub(crate) fn dispatch(
        &self,
        reviewed: ReviewedOperation,
        runtime: bool,
        cancel: CancellationToken,
        operation_id: OperationId,
        desktop: Option<super::desktop::InputPermit>,
        authority: impl Fn() -> bool + Send + Sync + 'static,
    ) -> BoxFuture<'static, ToolResult> {
        let mut state = self.0.lock().expect("environment invocation");
        let pinned = if runtime {
            state
                .pending
                .reserved
                .as_ref()
                .ok_or(EnvironmentError::Stale)
                .and_then(|reserved| {
                    reviewed
                        .view
                        .pin_reserved_shell(&reviewed.roles[0].1, reserved)
                })
                .and_then(|route| reviewed.bind(vec![route], true))
        } else {
            reviewed.pin(false)
        };
        let mut call = match pinned {
            Ok(call) => call,
            Err(error) => return Box::pin(std::future::ready(ToolResult::Failed(error.safe()))),
        };
        call.effect = Some((operation_id, Box::new(authority)));
        let (send, receive) = oneshot::channel();
        state.pending.operation = Some(state.executor.spawn(async move {
            let result = match &call.operation {
                Operation::Import(..) => call.run_import(cancel).await,
                Operation::Computer(_) => call
                    .run_computer(cancel, desktop)
                    .await
                    .unwrap_or_else(ToolResult::Failed),
                _ => match call.run(cancel).await {
                    Ok(value) => ToolResult::Succeeded(content(&value)),
                    Err(error) => ToolResult::Failed(error.safe()),
                },
            };
            let _ = send.send(result);
        }));
        Box::pin(async move {
            receive
                .await
                .unwrap_or_else(|_| ToolResult::Failed(EnvironmentError::UnknownEffect.safe()))
        })
    }

    pub(crate) async fn cleanup(self) -> bool {
        let (view, settlement) = {
            let mut state = self.0.lock().expect("environment invocation");
            let settlement =
                std::mem::take(&mut state.pending).settle(&state.view, &state.executor);
            (state.view.clone(), settlement)
        };
        let Some(settlement) = settlement else {
            return true;
        };
        let mut observation = CleanupObservation(Some(view));
        match settlement.await {
            Ok(cleaned) => {
                observation.0 = None;
                cleaned
            }
            Err(_) => false,
        }
    }
}

pub(super) struct PinnedCall {
    view: Environment,
    pinned: Arc<Vec<Pinned>>,
    operation: Operation,
    runtime: bool,
    reference: Option<String>,
    effect: Option<(OperationId, Box<dyn Fn() -> bool + Send + Sync>)>,
}

async fn stat_exact(
    stat: &Pinned,
    operation: &OperationId,
    cancel: CancellationToken,
    authorized: &(dyn Fn() -> bool + Send + Sync),
    scoped: bool,
) -> Result<FileEntry> {
    let execution = &stat.lease.ready.execution;
    let request = file_request(stat, FileOperation::Stat);
    let effect = EffectContext {
        operation,
        authorized,
    };
    let response = if scoped {
        execution.files_scoped(request, cancel, effect)
    } else {
        execution.files_for(request, cancel, effect)
    }
    .await?;
    let FileResponse::Stat(file) = response else {
        return Err(EnvironmentError::Stale);
    };
    let path = stat.route.parse_result_path(&file.path)?;
    if stat.route.native.as_ref() != Some(&path) {
        return Err(EnvironmentError::Stale);
    }
    if file.kind != super::FileKind::File {
        return Err(EnvironmentError::Selection);
    }
    Ok(file)
}

async fn acquire_file(
    stat: &Pinned,
    read: &Pinned,
    limit: u64,
    operation: &OperationId,
    cancel: CancellationToken,
    authorize: Arc<dyn Fn() -> bool + Send + Sync>,
    scoped: bool,
) -> Result<Bytes> {
    let execution = &stat.lease.ready.execution;
    let file = stat_exact(stat, operation, cancel.clone(), authorize.as_ref(), scoped).await?;
    if file.size > limit {
        return Err(EnvironmentError::Limit);
    }
    let mut bytes = Vec::new();
    loop {
        if !authorize() {
            return Err(EnvironmentError::Stale);
        }
        let offset = bytes.len() as u64;
        let chunk =
            usize::try_from((file.size - offset + 1).min(MAX_BYTES as u64)).expect("bounded chunk");
        let request = file_request(
            read,
            FileOperation::Read {
                offset,
                limit: chunk,
            },
        );
        let response = if scoped {
            execution.files_scoped(
                request,
                cancel.clone(),
                EffectContext {
                    operation,
                    authorized: &*authorize,
                },
            )
        } else {
            execution.files_for_owned(request, cancel.clone(), operation, authorize.clone())
        }
        .await?;
        let FileResponse::Bytes {
            data,
            next_offset,
            has_more,
        } = response
        else {
            return Err(EnvironmentError::Stale);
        };
        if data.len() > chunk
            || next_offset != offset + data.len() as u64
            || next_offset > file.size
            || (has_more && data.is_empty())
        {
            return Err(EnvironmentError::Stale);
        }
        bytes.extend_from_slice(&data);
        if !has_more {
            if next_offset != file.size {
                return Err(EnvironmentError::Stale);
            }
            return Ok(Bytes::from(bytes));
        }
    }
}

impl PinnedCall {
    async fn acquire_pinned_file(
        &self,
        limit: u64,
        operation: &OperationId,
        cancel: CancellationToken,
        authority: impl Fn() -> bool + Send + Sync + 'static,
        scoped: bool,
    ) -> Result<Bytes> {
        let pinned = self.pinned.clone();
        let cancellation = cancel.clone();
        let authorize = Arc::new(move || {
            !cancellation.is_cancelled()
                && pinned.iter().all(|role| role.route.authorize().is_ok())
                && authority()
        });
        let [stat, read] = self.pinned.as_slice() else {
            return Err(EnvironmentError::Stale);
        };
        if stat.route.mount.id != read.route.mount.id
            || stat.route.native != read.route.native
            || !Arc::ptr_eq(&stat.lease.ready, &read.lease.ready)
        {
            return Err(EnvironmentError::Stale);
        }
        let bytes = acquire_file(
            stat,
            read,
            limit,
            operation,
            cancel,
            authorize.clone(),
            scoped,
        )
        .await?;
        if !authorize() {
            return Err(EnvironmentError::Stale);
        }
        Ok(bytes)
    }

    async fn run_computer(
        self,
        cancel: CancellationToken,
        desktop: Option<super::desktop::InputPermit>,
    ) -> std::result::Result<ToolResult, SafeFailure> {
        let Operation::Computer(computer) = self.operation else {
            unreachable!()
        };
        let (operation, authority) = self.effect.expect("owned computer operation");
        let view = self.view.clone();
        let check = self.pinned.clone();
        let cancellation = cancel.clone();
        computer
            .run(
                self.view,
                self.pinned,
                operation,
                cancel,
                desktop,
                move || {
                    super::provider::check_effect(&cancellation, &authority)?;
                    view.commit_computer(&check, || Ok(()))
                },
            )
            .await
    }

    async fn run_import(self, cancel: CancellationToken) -> ToolResult {
        let Operation::Import(import, args) = self.operation else {
            unreachable!()
        };
        let (operation, authority) = self.effect.expect("owned import");
        let pinned = self.pinned.clone();
        let cancellation = cancel.clone();
        let authorize = Arc::new(move || {
            !cancellation.is_cancelled()
                && pinned.iter().all(|role| role.route.authorize().is_ok())
                && authority()
        });
        let [stat, read] = self.pinned.as_slice() else {
            unreachable!()
        };
        if stat.route.mount.id != read.route.mount.id
            || stat.route.native != read.route.native
            || !Arc::ptr_eq(&stat.lease.ready, &read.lease.ready)
        {
            return ToolResult::Failed(EnvironmentError::Stale.safe());
        }
        match acquire_file(
            stat,
            read,
            import.bound.limit,
            &operation,
            cancel.clone(),
            authorize.clone(),
            false,
        )
        .await
        {
            Ok(bytes) if authorize() => {
                let source = super::EnvironmentFileRef {
                    alias: stat.route.mount.config.alias.clone(),
                    path: stat
                        .route
                        .native
                        .as_ref()
                        .expect("pinned source")
                        .to_string(),
                };
                import
                    .finish(&args, bytes, &source, authorize.as_ref())
                    .await
            }
            Ok(_) => ToolResult::Failed(EnvironmentError::Stale.safe()),
            Err(error) => ToolResult::Failed(error.safe()),
        }
    }

    #[cfg(test)]
    pub(super) fn retained_lease(&self) -> Option<super::readiness::Lease> {
        self.runtime.then(|| self.pinned[0].lease.clone())
    }

    pub(super) async fn run(self, cancel: CancellationToken) -> Result<Value> {
        self.run_with_read_scope(cancel, ReadScope::Mount).await
    }

    #[expect(
        clippy::too_many_lines,
        reason = "keep the pinned provider dispatch branches together"
    )]
    async fn run_with_read_scope(
        self,
        cancel: CancellationToken,
        scope: ReadScope,
    ) -> Result<Value> {
        let first = &self.pinned[0];
        let execution = &first.lease.ready.execution;
        let (operation_id, authority) = self.effect.unwrap_or_else(|| {
            (
                OperationId::new(uuid::Uuid::new_v4().to_string()),
                Box::new(|| true),
            )
        });
        let authority_cancel = cancel.clone();
        let pinned = self.pinned.clone();
        let authorize = Arc::new(move || {
            !authority_cancel.is_cancelled()
                && pinned.iter().all(|role| role.route.authorize().is_ok())
                && authority()
        });
        let effect = EffectContext {
            operation: &operation_id,
            authorized: &*authorize,
        };
        match self.operation {
            Operation::Import(..) | Operation::Computer(_) => {
                unreachable!("typed adapters run before value projection")
            }
            Operation::File(operation) => {
                let request = file_request(first, operation);
                let response = match scope {
                    ReadScope::Mount => {
                        execution
                            .files_for_owned(request, cancel, &operation_id, authorize)
                            .await?
                    }
                    ReadScope::Confined => execution.files_scoped(request, cancel, effect).await?,
                };
                if first.route.action == Action::Patch
                    && matches!(response, FileResponse::Unchanged)
                {
                    return Ok(
                        json!({"changed":false,"alias":first.route.mount.config.alias,"path":first.route.native.as_ref().expect("pinned patch").to_string()}),
                    );
                }
                if matches!(
                    first.route.action,
                    Action::Write | Action::Remove | Action::Patch
                ) {
                    return project_change(first, None, &response);
                }
                project_file(first, response)
            }
            Operation::Move { recursive } => {
                let destination = &self.pinned[1];
                let operation = FileOperation::Move {
                    destination: destination
                        .route
                        .native
                        .as_ref()
                        .expect("pinned path")
                        .to_string(),
                    recursive,
                };
                let response = execution
                    .files_for_owned(
                        file_request(first, operation),
                        cancel,
                        &operation_id,
                        authorize,
                    )
                    .await?;
                project_change(first, Some(destination), &response)
            }
            Operation::Copy { overwrite } => {
                let second = &self.pinned[1];
                let response = execution
                    .files_for_owned(
                        file_request(
                            first,
                            FileOperation::Stream {
                                offset: 0,
                                limit: MAX_BYTES,
                            },
                        ),
                        cancel.clone(),
                        &operation_id,
                        authorize.clone(),
                    )
                    .await?;
                let FileResponse::Bytes {
                    data,
                    has_more: false,
                    ..
                } = response
                else {
                    return Err(EnvironmentError::Limit);
                };
                if data.len() > MAX_BYTES {
                    return Err(EnvironmentError::Limit);
                }
                if !authorize() {
                    return Err(EnvironmentError::CopyNotWritten);
                }
                let request = file_request(
                    second,
                    FileOperation::Write {
                        bytes: data,
                        overwrite,
                    },
                );
                let response = second
                    .lease
                    .ready
                    .execution
                    .files_for_owned(request, cancel, &operation_id, authorize)
                    .await
                    .map_err(|error| match error {
                        EnvironmentError::PartialWrite
                        | EnvironmentError::UnknownEffect
                        | EnvironmentError::Cleanup
                        | EnvironmentError::EffectFailed => error,
                        _ => EnvironmentError::CopyNotWritten,
                    })?;
                project_change(first, Some(second), &response)
            }
            Operation::Shell(mut request) => {
                // A top-level runtime owner waits for settlement. Only release_or_result may
                // publish an exec-* receipt; the provider cannot manufacture a second owner.
                request.foreground_wait = (!self.runtime).then_some(FOREGROUND_WAIT);
                let mut result = execution.shell_for(request, cancel, effect).await?;
                if self.runtime
                    && result.observation.as_ref().is_some_and(|observation| {
                        observation.settled
                            && observation.exit.is_some()
                            && observation.process_tree_cleanup
                                == crate::environment::ProcessTreeCleanup::Failed
                    })
                {
                    // The provider still owns cleanup. Keep its terminal root evidence rather
                    // than treating a cleanup failure as an uncertain shell invocation.
                    self.view.record_process_cleanup(EnvironmentError::Cleanup);
                    return Ok(process_value(first, &result, None));
                }
                let reference = if let Some(native) = result.process.take() {
                    if !self.runtime
                        && let Ok(id) = self.view.record_process(&first.route, native.clone())
                    {
                        Some(id)
                    } else {
                        let released = execution
                            .process(
                                ProcessControl {
                                    process: native,
                                    operation: ProcessOperation::Release,
                                },
                                CancellationToken::new(),
                            )
                            .await;
                        // Shell already reached the provider. A failed reference publication cannot
                        // undo its effects. Report terminal release evidence when we have it.
                        return match released {
                            Ok(released)
                                if released.accepted
                                    && released.observation.as_ref().is_some_and(
                                        |observation| {
                                            observation.settled && observation.exit.is_some()
                                        },
                                    ) =>
                            {
                                Ok(process_value(first, &released, None))
                            }
                            Ok(released) => {
                                if !released.accepted {
                                    self.view.record_process_cleanup(EnvironmentError::Cleanup);
                                }
                                Err(EnvironmentError::UnknownEffect)
                            }
                            Err(error) => {
                                self.view.record_process_cleanup(error);
                                Err(EnvironmentError::UnknownEffect)
                            }
                        };
                    }
                } else {
                    None
                };
                Ok(process_value(first, &result, reference.as_deref()))
            }
            Operation::Process(operation) => {
                let release = matches!(operation, ProcessOperation::Release);
                let process = first.route.process.clone().ok_or(EnvironmentError::Stale)?;
                if release
                    && !self
                        .reference
                        .as_ref()
                        .is_some_and(|reference| self.view.take_process(reference))
                {
                    return Err(EnvironmentError::Stale);
                }
                let result = execution
                    .process_for(ProcessControl { process, operation }, cancel, effect)
                    .await;
                let result = match result {
                    Err(error) if release => {
                        self.view.record_process_cleanup(error);
                        return Err(EnvironmentError::UnknownEffect);
                    }
                    result => result?,
                };
                if release && !result.accepted {
                    self.view.record_process_cleanup(EnvironmentError::Cleanup);
                }
                Ok(process_value(first, &result, None))
            }
            Operation::Discover(limit) => {
                if !authorize() {
                    return Err(EnvironmentError::Denied);
                }
                let processes = execution.discover_processes(limit, cancel.clone()).await?;
                let publish = if processes.len() > limit {
                    Err(EnvironmentError::Limit)
                } else if !authorize() {
                    Err(EnvironmentError::Denied)
                } else {
                    self.view.record_discovered(first, &processes)
                };
                let keys = match publish {
                    Ok(keys) => keys,
                    Err(error) => {
                        for process in processes {
                            let released = execution
                                .process(
                                    ProcessControl {
                                        process: process.handle,
                                        operation: ProcessOperation::Release,
                                    },
                                    CancellationToken::new(),
                                )
                                .await;
                            if !released.is_ok_and(|result| result.accepted) {
                                self.view.record_process_cleanup(EnvironmentError::Cleanup);
                            }
                        }
                        return Err(error);
                    }
                };
                let entries = keys.into_iter().zip(processes).map(|(process_id, process)| {
                    json!({"process_id":process_id,"observation":process.observation})
                }).collect::<Vec<_>>();
                Ok(json!({"alias":first.route.mount.config.alias,"processes":entries}))
            }
            Operation::Port(mut request) => {
                request.process.clone_from(&first.route.process);
                let observation = if first.route.action == Action::PortInspect {
                    execution.inspect_port(request, cancel).await?
                } else {
                    execution.wait_port(request, cancel).await?
                };
                let mut value = json!(observation);
                value["alias"] = json!(first.route.mount.config.alias);
                Ok(value)
            }
        }
    }
}

fn file_request(route: &Pinned, operation: FileOperation) -> FileRequest {
    FileRequest {
        path: route
            .route
            .native
            .as_ref()
            .expect("pinned path")
            .to_string(),
        operation,
    }
}

fn project_file(route: &Pinned, response: FileResponse) -> Result<Value> {
    let project = |native: &str| Environment::project(&route.route, native, false);
    let mut value = match response {
        FileResponse::Stat(mut entry) => {
            entry.path = Environment::project(&route.route, &entry.path, true)?;
            json!(entry)
        }
        FileResponse::Bytes {
            data,
            next_offset,
            has_more,
        } => {
            json!({"base64": STANDARD.encode(data), "next_offset":next_offset,"has_more":has_more})
        }
        FileResponse::Entries {
            mut entries,
            has_more,
        } => {
            for entry in &mut entries {
                entry.path = project(&entry.path)?;
            }
            let entries = entries
                .into_iter()
                .map(|entry| {
                    let mut value = json!(entry);
                    value["alias"] = json!(route.route.mount.config.alias);
                    value
                })
                .collect::<Vec<_>>();
            json!({"entries":entries,"has_more":has_more})
        }
        FileResponse::Matches {
            mut matches,
            has_more,
        } => {
            for hit in &mut matches {
                hit.path = project(&hit.path)?;
            }
            let matches = matches
                .into_iter()
                .map(|hit| {
                    let mut value = json!(hit);
                    value["alias"] = json!(route.route.mount.config.alias);
                    value
                })
                .collect::<Vec<_>>();
            json!({"matches":matches,"has_more":has_more})
        }
        FileResponse::Changed { .. } | FileResponse::Unchanged => return Err(EnvironmentError::Io),
    };
    value["alias"] = json!(route.route.mount.config.alias);
    if value.get("path").is_none() {
        value["path"] = json!(
            route
                .route
                .native
                .as_ref()
                .expect("pinned path")
                .to_string()
        );
    }
    Ok(value)
}

fn project_change(
    source: &Pinned,
    destination: Option<&Pinned>,
    response: &FileResponse,
) -> Result<Value> {
    let FileResponse::Changed { bytes_written } = response else {
        return Err(EnvironmentError::UnknownEffect);
    };
    let action = match source.route.action {
        Action::Write => FileChangeAction::Write,
        Action::Patch => FileChangeAction::Patch,
        Action::Move => FileChangeAction::Move,
        Action::Remove => FileChangeAction::Remove,
        Action::CopySource => FileChangeAction::Copy,
        _ => return Err(EnvironmentError::UnknownEffect),
    };
    let mut result = json!(AppliedFileChange {
        action,
        alias: source.route.mount.config.alias.clone(),
        path: source
            .route
            .native
            .as_ref()
            .expect("pinned source")
            .to_string(),
        destination_alias: destination.map(|p| p.route.mount.config.alias.clone()),
        destination: destination.map(|p| p
            .route
            .native
            .as_ref()
            .expect("pinned destination")
            .to_string()),
        bytes_written: *bytes_written,
    });
    result["changed"] = json!(true);
    Ok(result)
}

fn process_value(route: &Pinned, result: &ProcessResult, reference: Option<&str>) -> Value {
    json!({"alias":route.route.mount.config.alias,"cwd":route.route.cwd.as_ref().map(ToString::to_string),"accepted":result.accepted,"observation":result.observation,"process_id":reference})
}

fn content(value: &Value) -> std::result::Result<Vec<Content>, SafeFailure> {
    let text = value.to_string();
    if text.len() > MAX_TOOL_RESULT {
        return Err(EnvironmentError::Limit.safe());
    }
    Ok(vec![Content::Text(text)])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shell_release_after_only_overrides_shell_registration() {
        let default = EnvironmentCapability::default();
        let wait = |cap: &EnvironmentCapability, action| {
            cap.register(action).erased.declaration.release_after
        };
        assert_eq!(wait(&default, Action::Shell), Some(FOREGROUND_WAIT));
        let configured = default.with_shell_release_after(Duration::from_secs(60));
        assert_eq!(
            wait(&configured, Action::Shell),
            Some(Duration::from_secs(60))
        );
        assert_eq!(wait(&configured, Action::Inspect), None);
        assert_eq!(
            wait(
                &configured.with_shell_release_after(Duration::ZERO),
                Action::Shell
            ),
            Some(Duration::from_millis(1))
        );
    }
}
