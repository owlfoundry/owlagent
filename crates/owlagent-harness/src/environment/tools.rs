use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

use base64::{Engine as _, engine::general_purpose::STANDARD};
use bytes::Bytes;
use owlagent_core::{Content, OperationId, SafeFailure};
use owlagent_model::{CancellationToken, ModelFuture};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::{runtime::Handle, sync::oneshot, task::JoinHandle};

use crate::{
    capability::{Capability, CapabilityId, CapabilityRequirements, ResourceRequirement},
    run::{AgentContext, ContextContribution, ContextData, ContextRetention, StepFacts},
    tools::{
        EffectTarget, OrderingPolicy, ToolDeclaration, ToolSource, Toolset,
        registration::{RegisteredTool, ToolResult},
    },
};

use super::{
    Action, EffectContext, Environment, EnvironmentError, FileOperation, FileRequest, FileResponse,
    PortRequest, ProcessControl, ProcessResult, Result, Selector, ShellRequest, TargetEvidence,
    catalog::{PinnedRoute, Route},
    files::page_limit,
    shell::ProcessOperation,
};

pub const FOREGROUND_WAIT: Duration = Duration::from_secs(2);
const MAX_BYTES: usize = 1024 * 1024;
const MAX_TOOL_RESULT: usize = 256 * 1024;

pub(crate) type ShellReviewProjection = dyn Fn(&str) -> Option<Value> + Send + Sync;

pub struct EnvironmentTools {
    id: CapabilityId,
    shell_review: Option<Arc<ShellReviewProjection>>,
    #[cfg(feature = "codeact")]
    codeact: std::collections::BTreeSet<Action>,
}

impl Default for EnvironmentTools {
    fn default() -> Self {
        Self {
            id: CapabilityId::new("environment"),
            shell_review: None,
            #[cfg(feature = "codeact")]
            codeact: std::collections::BTreeSet::new(),
        }
    }
}

impl EnvironmentTools {
    /// Allow these already-authorized actions in the frozen `CodeAct` directory.
    #[cfg(feature = "codeact")]
    #[must_use]
    pub fn with_codeact_actions(mut self, actions: impl IntoIterator<Item = Action>) -> Self {
        self.codeact = actions.into_iter().collect();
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

impl Capability for EnvironmentTools {
    fn id(&self) -> &CapabilityId {
        &self.id
    }

    fn requirements(&self) -> CapabilityRequirements {
        CapabilityRequirements {
            environment: ResourceRequirement::Optional,
            ..CapabilityRequirements::default()
        }
    }

    fn prepare_tools<'a>(
        &'a self,
        context: AgentContext<'a>,
        _facts: &'a StepFacts,
    ) -> ModelFuture<'a, std::result::Result<Vec<Toolset>, SafeFailure>> {
        Box::pin(async move {
            let Some(environment) = context.environment() else {
                return Ok(Vec::new());
            };
            let actions = environment.visible_actions();
            let has = |action| actions.contains(&action);
            let tools = Action::ALL
                .iter()
                .copied()
                .filter(|action| match action {
                    Action::CopySource | Action::Discover => false,
                    Action::CopyDestination => has(Action::CopySource) && has(*action),
                    _ => has(*action),
                })
                .map(|action| {
                    let tool = register(action, self.shell_review.clone());
                    #[cfg(feature = "codeact")]
                    let tool = if self.codeact.contains(&action) {
                        let mut tool = tool;
                        tool.declaration.codeact =
                            crate::capability::codeact::CodeActToolPolicy::Inline;
                        tool
                    } else {
                        tool
                    };
                    tool
                })
                .collect::<Vec<_>>();
            Ok(if tools.is_empty() {
                Vec::new()
            } else {
                vec![Toolset(tools)]
            })
        })
    }

    fn prepare_context<'a>(
        &'a self,
        context: AgentContext<'a>,
        _facts: &'a StepFacts,
    ) -> ModelFuture<'a, std::result::Result<ContextContribution, SafeFailure>> {
        Box::pin(async move {
            let Some(environment) = context.environment() else {
                return Ok(ContextContribution::default());
            };
            let outline = environment.outline();
            let data = if outline.mounts.is_empty() {
                Vec::new()
            } else {
                vec![ContextData::WorkspaceOutline {
                    source: "environment".into(),
                    text: serde_json::to_string(&outline).expect("serializable outline"),
                    revision: outline.revision,
                    retention: ContextRetention::Optional { priority: 0 },
                }]
            };
            Ok(ContextContribution {
                data,
                ..ContextContribution::default()
            })
        })
    }
}

fn register(action: Action, shell_review: Option<Arc<ShellReviewProjection>>) -> RegisteredTool {
    let (name, description, fields, required) = schema(action);
    let mut properties = json!({ "alias": {"type":"string"}, "cwd": {"type":"string"} });
    let props = properties.as_object_mut().expect("object");
    for (key, kind) in fields {
        props.insert((*key).into(), json!({"type":kind}));
    }
    if let Some(destination) = props.get_mut("destination") {
        *destination = json!({"type":"object","additionalProperties":false,"required":["path"],"properties":{
            "alias":{"type":"string"},"cwd":{"type":"string"},"path":{"type":"string"}
        }});
    }
    let mut declaration = ToolDeclaration::new(
        name,
        json!({"type":"object","additionalProperties":false,"properties":properties,"required":required}),
    );
    declaration.source = ToolSource::Named("environment".into());
    declaration.version = "1".into();
    declaration.description = Some(description.into());
    declaration.max_result_bytes = MAX_TOOL_RESULT;
    declaration.transferable = action == Action::Shell;
    declaration.release_after = (action == Action::Shell).then_some(FOREGROUND_WAIT);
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
    RegisteredTool::environment(declaration, action, shell_review, |value| {
        let mut projection = json!({});
        for key in ["alias", "cwd", "path", "destination", "process_id"] {
            if let Some(value) = value.get(key) {
                projection[key] = value.clone();
            }
        }
        projection
    })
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
                    ("path", "string"),
                    ("destination", "object"),
                    ("overwrite", "boolean"),
                ],
                &["path", "destination"],
            ),
            Action::Move => (
                "Move an entry within the same mount; recursive moves cannot cross a shadowed route.",
                &[
                    ("path", "string"),
                    ("destination", "object"),
                    ("recursive", "boolean"),
                ],
                &["path", "destination"],
            ),
            Action::Remove => (
                "Remove an entry. Recursive removal cannot cross a shadowed route.",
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
                &[
                    ("process_id", "string"),
                    ("port", "integer"),
                    ("wait_ms", "integer"),
                ],
                &["port"],
            ),
            Action::CopySource | Action::Discover => {
                ("Unavailable as a standalone action.", &[], &[])
            }
            #[cfg(feature = "realtime")]
            Action::DesktopObserve | Action::DesktopPointer | Action::DesktopKeyboard => {
                unreachable!("desktop actions are not EnvironmentTools")
            }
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
    destination: Option<Selector>,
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
            destination: None,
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

pub(crate) struct EnvironmentCall {
    action: Action,
    roles: Vec<(Action, Selector)>,
    operation: Operation,
    parameters: Value,
}

enum Operation {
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
    Port(PortRequest),
}

impl EnvironmentCall {
    #[cfg(feature = "codeact")]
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
                !matches!(key.as_str(), "alias" | "cwd")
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
        let mut roles = vec![(
            if action == Action::CopyDestination {
                Action::CopySource
            } else {
                action
            },
            Selector {
                alias: a.alias,
                path: a.path,
                cwd: a.cwd,
                process: a.process_id,
            },
        )];
        if let Some(mut destination) = a.destination {
            if destination.path.is_none() || destination.process.is_some() {
                return Err(EnvironmentError::Selection);
            }
            // A relative move with no independent selector shares the source selector by design.
            if action == Action::Move
                && destination.alias.is_none()
                && destination.cwd.is_none()
                && destination
                    .path
                    .as_ref()
                    .is_some_and(|p| !super::path::has_anchor(p))
            {
                destination.alias.clone_from(&roles[0].1.alias);
                destination.cwd.clone_from(&roles[0].1.cwd);
            }
            roles.push((action, destination));
        }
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
        let routes = view.routes(&self.roles, false)?;
        if self.action == Action::Move && routes[0].mount.id != routes[1].mount.id {
            return Err(EnvironmentError::Unsupported);
        }
        for route in &routes {
            route.authorize()?;
        }
        let evidence = DurableEnvironmentEvidence {
            action: self.action,
            parameters: self.parameters,
            roles: routes
                .iter()
                .zip(&self.roles)
                .map(|(route, (_, selector))| {
                    let mut role = DurableRole::from(route);
                    if route.deferred_path {
                        role.logical_path = selector.path.clone().unwrap_or_default();
                        role.native_path.clear();
                    }
                    if route.deferred_cwd {
                        role.logical_cwd = selector.cwd.clone().unwrap_or_default();
                        role.native_cwd.clear();
                    }
                    role
                })
                .collect(),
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
    pub action: Action,
    pub roles: Vec<DurableRole>,
    pub parameters: Value,
}

#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DurableRole {
    pub action: Action,
    pub alias: String,
    pub logical_root: String,
    pub logical_path: String,
    pub logical_cwd: String,
    pub native_root: String,
    pub native_path: String,
    pub native_cwd: String,
    pub target: TargetEvidence,
    pub configuration_revision: String,
    pub authority_revision: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session: Option<String>,
}

impl From<&Route> for DurableRole {
    fn from(route: &Route) -> Self {
        let mount = &route.mount;
        let binding = &mount.config.binding;
        Self {
            action: route.action,
            alias: mount.config.alias.clone(),
            logical_root: mount.logical_root.canonical(),
            logical_path: route.logical.canonical(),
            logical_cwd: route.cwd.canonical(),
            native_root: mount.native_root.canonical(),
            native_path: route.native.canonical(),
            native_cwd: mount.map(&route.cwd).expect("validated route").canonical(),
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
        let view = self.view.clone();
        let roles = self.roles.clone();
        let routes = self.routes.clone();
        let expected: Vec<_> = self
            .evidence
            .roles
            .iter()
            .map(|role| role.session.clone())
            .collect();
        let call = self.pin(false)?;
        // A retained native lease is not permission to read after its mount is replaced.
        let current = move || {
            authority()
                && view
                    .sessions(&roles, &routes)
                    .is_ok_and(|sessions| sessions == expected)
        };
        call.acquire_pinned_file(limit as u64, &operation, cancel, current)
            .await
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
            request.cwd = current[0].native.to_string();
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

    pub(crate) fn logical_operands(&self) -> Value {
        json!({"roles": self.evidence.roles.iter().map(|role| json!({"action":role.action,"alias":role.alias,"path":role.logical_path,"cwd":role.logical_cwd})).collect::<Vec<_>>()})
    }

    pub(crate) fn review_operands(
        &self,
        shell_review: Option<&ShellReviewProjection>,
    ) -> Option<Value> {
        let mut arguments = self.logical_operands();
        if let Operation::Shell(request) = &self.operation {
            let projection = shell_review?(&request.command)?;
            arguments["parameters"] = json!({
                "command_projection": projection,
                "execution_timeout_ms": self.evidence.parameters["execution_timeout_ms"],
            });
            return Some(arguments);
        }
        let private: &[&str] = match self.evidence.action {
            Action::Write | Action::Input => &["text"],
            Action::Patch => &["old", "new"],
            Action::Search => &["literal"],
            _ => &[],
        };
        arguments["parameters"] = match self.evidence.parameters.as_object() {
            Some(parameters) => Value::Object(
                parameters
                    .iter()
                    .map(|(key, value)| {
                        let projected = if private.contains(&key.as_str()) {
                            json!({"bytes": value.as_str().map_or(0, str::len)})
                        } else {
                            value.clone()
                        };
                        (key.clone(), projected)
                    })
                    .collect(),
            ),
            None => self.evidence.parameters.clone(),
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

    fn bind(self, pinned: Vec<PinnedRoute>, runtime: bool) -> Result<PinnedCall> {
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
        let tree = matches!(
            self.operation,
            Operation::Move { .. } | Operation::File(FileOperation::Remove { .. })
        );
        if tree && pinned.iter().any(|role| !role.excluded.is_empty()) {
            return Err(EnvironmentError::Denied);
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
    reserved: Option<PinnedRoute>,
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
        authority: impl Fn() -> bool + Send + Sync + 'static,
    ) -> ModelFuture<'static, ToolResult> {
        let check_import = matches!(&reviewed.operation, Operation::Import(..))
            .then(|| reviewed.dispatch_check(self.clone()));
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
        call.effect = Some((
            operation_id,
            Box::new(move || authority() && check_import.as_ref().is_none_or(|check| check())),
        ));
        let (send, receive) = oneshot::channel();
        state.pending.operation = Some(state.executor.spawn(async move {
            let result = if matches!(&call.operation, Operation::Import(..)) {
                call.run_import(cancel).await
            } else {
                match call.run(cancel).await {
                    Ok(value) => ToolResult::Succeeded(content(&value)),
                    Err(error) => ToolResult::Failed(error.safe()),
                }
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
    pinned: Arc<Vec<PinnedRoute>>,
    operation: Operation,
    runtime: bool,
    reference: Option<String>,
    effect: Option<(OperationId, Box<dyn Fn() -> bool + Send + Sync>)>,
}

async fn acquire_file(
    stat: &PinnedRoute,
    read: &PinnedRoute,
    limit: u64,
    operation: &OperationId,
    cancel: CancellationToken,
    authorize: Arc<dyn Fn() -> bool + Send + Sync>,
) -> Result<Bytes> {
    let execution = &stat.lease.ready.execution;
    let response = execution
        .files_for_owned(
            file_request(stat, FileOperation::Stat),
            cancel.clone(),
            operation,
            authorize.clone(),
        )
        .await?;
    let FileResponse::Stat(file) = response else {
        return Err(EnvironmentError::Stale);
    };
    if file.kind != super::FileKind::File {
        return Err(EnvironmentError::Selection);
    }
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
        let response = execution
            .files_for_owned(
                file_request(
                    read,
                    FileOperation::Read {
                        offset,
                        limit: chunk,
                    },
                ),
                cancel.clone(),
                operation,
                authorize.clone(),
            )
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
            return if next_offset == file.size {
                Ok(Bytes::from(bytes))
            } else {
                Err(EnvironmentError::Stale)
            };
        }
    }
}

impl PinnedCall {
    #[cfg(feature = "codeact")]
    async fn acquire_pinned_file(
        &self,
        limit: u64,
        operation: &OperationId,
        cancel: CancellationToken,
        authority: impl Fn() -> bool + Send + Sync + 'static,
    ) -> Result<Bytes> {
        let pinned = self.pinned.clone();
        let cancellation = cancel.clone();
        let authorize = Arc::new(move || {
            !cancellation.is_cancelled()
                && authority()
                && pinned.iter().all(|role| role.route.authorize().is_ok())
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
        let bytes = acquire_file(stat, read, limit, operation, cancel, authorize.clone()).await?;
        if !authorize() {
            return Err(EnvironmentError::Stale);
        }
        Ok(bytes)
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
                && authority()
                && pinned.iter().all(|role| role.route.authorize().is_ok())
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
        )
        .await
        {
            Ok(bytes) if authorize() => import.finish(&args, bytes, authorize.as_ref()).await,
            Ok(_) => ToolResult::Failed(EnvironmentError::Stale.safe()),
            Err(error) => ToolResult::Failed(error.safe()),
        }
    }

    #[cfg(test)]
    pub(super) fn retained_lease(&self) -> Option<super::readiness::Lease> {
        self.runtime.then(|| self.pinned[0].lease.clone())
    }

    #[expect(
        clippy::too_many_lines,
        reason = "keep the pinned provider dispatch branches together"
    )]
    pub(super) async fn run(self, cancel: CancellationToken) -> Result<Value> {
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
                && authority()
                && pinned.iter().all(|role| role.route.authorize().is_ok())
        });
        let effect = EffectContext {
            operation: &operation_id,
            authorized: &*authorize,
        };
        match self.operation {
            Operation::Import(..) => unreachable!("imports use the typed adapter"),
            Operation::File(operation) => {
                let response = execution
                    .files_for_owned(
                        file_request(first, operation),
                        cancel,
                        &operation_id,
                        authorize,
                    )
                    .await?;
                project_file(first, response)
            }
            Operation::Move { recursive } => {
                let destination = &self.pinned[1];
                let operation = FileOperation::Move {
                    destination: destination.route.native.to_string(),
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
                project_file(first, response)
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
                project_file(second, response)
            }
            Operation::Shell(mut request) => {
                // A top-level runtime owner waits for settlement. Only release_or_result may
                // publish an exec-* receipt; the provider cannot manufacture a second owner.
                request.foreground_wait = (!self.runtime).then_some(FOREGROUND_WAIT);
                let mut result = execution.shell_for(request, cancel, effect).await?;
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
                                Ok(process_value(&released, None))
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
                Ok(process_value(&result, reference.as_deref()))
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
                Ok(process_value(&result, None))
            }
            Operation::Port(mut request) => {
                request.process.clone_from(&first.route.process);
                let observation = if first.route.action == Action::PortInspect {
                    execution.inspect_port(request, cancel).await?
                } else {
                    execution.wait_port(request, cancel).await?
                };
                Ok(json!(observation))
            }
        }
    }
}

fn file_request(route: &PinnedRoute, operation: FileOperation) -> FileRequest {
    FileRequest {
        path: route.route.native.to_string(),
        excluded: route.excluded.clone(),
        operation,
    }
}

fn project_file(route: &PinnedRoute, response: FileResponse) -> Result<Value> {
    let project = |native: &str| Environment::project(&route.route, &route.excluded, native);
    Ok(match response {
        FileResponse::Stat(mut entry) => {
            entry.path = project(&entry.path)?;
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
            json!({"entries":entries,"has_more":has_more})
        }
        FileResponse::Matches {
            mut matches,
            has_more,
        } => {
            for hit in &mut matches {
                hit.path = project(&hit.path)?;
            }
            json!({"matches":matches,"has_more":has_more})
        }
        FileResponse::Changed { bytes_written } => {
            json!({"changed":true,"bytes_written":bytes_written})
        }
    })
}

fn process_value(result: &ProcessResult, reference: Option<&str>) -> Value {
    json!({"accepted":result.accepted,"observation":result.observation,"process_id":reference})
}

fn content(value: &Value) -> std::result::Result<Vec<Content>, SafeFailure> {
    let text = value.to_string();
    if text.len() > MAX_TOOL_RESULT {
        return Err(EnvironmentError::Limit.safe());
    }
    Ok(vec![Content::Text(text)])
}
