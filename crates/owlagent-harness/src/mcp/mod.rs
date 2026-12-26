//! Host-bound local MCP client for the stateless 2026-07-28 profile.

mod catalog;
mod elicitation;
mod http;
mod skills;
mod stdio;
mod tasks;
#[cfg(test)]
mod tests;
mod wire;

use std::{
    collections::BTreeSet,
    sync::Arc,
    time::{Duration, Instant},
};

use owlagent_core::BoxFuture;
use owlagent_core::{ErrorKind, PrivateNetworkAccess, SafeFailure};
use owlagent_model::CancellationToken;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::{
    capability::{
        Capability, CapabilityBinding, CapabilityId, CapabilityRequirements, ResourceRequirement,
    },
    failure,
    run::{AgentContext, BindContext, RunDisposition, RunIdentity, SkillSource, StepFacts},
    schema::{SchemaCompiler, fingerprint},
    tools::{PermissionMode, Toolset},
};

pub(crate) use catalog::Registration;
pub use elicitation::{
    Answer, AnswerKind, Elicitation, InteractionHost, InteractionScope, PromptKind,
};
pub use http::{HttpBinding, HttpHopPolicy, ProxyRouting};
pub use stdio::StdioBinding;
pub(crate) use tasks::CallScope;
pub use tasks::{
    McpSupervision, TaskAssociation, TaskRecord, TaskSettlement, TaskStatus, await_original_task,
};

pub const PROTOCOL_VERSION: &str = "2026-07-28";

#[derive(Clone)]
pub struct McpLimits {
    pub max_frame_bytes: usize,
    pub max_response_bytes: usize,
    pub max_redirects: usize,
    pub max_pages: usize,
    pub max_entries: usize,
    pub max_schema_bytes: usize,
    pub request_timeout: Duration,
    pub supervision_timeout: Duration,
    pub max_input_rounds: usize,
}

impl Default for McpLimits {
    fn default() -> Self {
        Self {
            max_frame_bytes: 256 * 1024,
            max_response_bytes: 1024 * 1024,
            max_redirects: 3,
            max_pages: 8,
            max_entries: 128,
            max_schema_bytes: 64 * 1024,
            request_timeout: Duration::from_secs(15),
            supervision_timeout: Duration::from_mins(5),
            max_input_rounds: 8,
        }
    }
}

pub enum McpTransport {
    Stdio(StdioBinding),
    Http(Box<HttpBinding>),
}

pub struct McpBinding {
    /// Stable nonsecret account key. Never accept identity from `serverInfo`.
    pub account: String,
    /// Host-attested server/endpoint incarnation. Change this when authority or routing migrates.
    pub revision: String,
    pub transport: McpTransport,
}

/// Host authority for the bound account, currently admitted tools and destinations. Credentials
/// are resolved only through `resolve`, and never enter portable state.
pub trait McpHost: Send + Sync {
    fn resolve<'a>(
        &'a self,
        run: &'a RunIdentity,
        source: &'a str,
    ) -> BoxFuture<'a, Result<McpBinding, SafeFailure>>;
    fn allows(&self, run: &RunIdentity, binding: &McpIdentity, operation: McpUse<'_>) -> bool;
    fn schema_compiler(&self) -> Option<&dyn SchemaCompiler>;
    fn interactions(&self) -> Option<&dyn InteractionHost> {
        None
    }
    /// Parse YAML frontmatter without following references or executing tags. Return JSON-equivalent
    /// frontmatter and the body. Hosts that do not provide parsing cannot load MCP skills.
    fn parse_skill(&self, _raw: &str) -> Option<(Value, String)> {
        None
    }
    /// Explicit local policy, never derived from server annotations.
    fn tool_policy(&self, _binding: &McpIdentity, _native_name: &str) -> McpToolPolicy {
        McpToolPolicy::default()
    }
}

#[derive(Clone, Default)]
pub struct McpToolPolicy {
    pub permission: PermissionMode,
    pub read_only_redirects: bool,
    pub grant: Option<String>,
    pub object_fields: Vec<String>,
}

pub enum McpUse<'a> {
    Connect,
    Discover,
    Call(&'a str),
    SkillCatalog,
    SkillRead(&'a str),
    ElicitationUrl(&'a url::Url),
    Supervise {
        tool: &'a str,
        operation: &'a owlagent_core::OperationId,
    },
}

#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct McpIdentity {
    pub source: String,
    pub account: String,
    pub binding: String,
}

/// Inject `McpRunInput` as this capability's Host input. Multiple servers are isolated by id.
pub struct McpRunInput(pub Arc<dyn McpHost>);

pub struct McpCapability {
    id: CapabilityId,
    source: String,
    prefix: catalog::ToolPrefix,
    limits: McpLimits,
    respect_mcp_annotations: bool,
    release_after: Option<Duration>,
    grants: BTreeSet<String>,
    objects: bool,
}

impl McpCapability {
    /// # Errors
    /// Refuses an empty source and a prefix outside 1–20 lowercase ASCII letters.
    pub fn new(source: impl Into<String>, prefix: &str) -> Result<Self, SafeFailure> {
        let source = source.into();
        if !bounded_id(&source) {
            return Err(denied());
        }
        Ok(Self {
            id: CapabilityId::new(format!("owlagent.mcp/{source}")),
            source,
            prefix: catalog::ToolPrefix::new(prefix)?,
            limits: McpLimits::default(),
            respect_mcp_annotations: false,
            release_after: None,
            grants: BTreeSet::new(),
            objects: false,
        })
    }

    #[must_use]
    pub fn with_limits(mut self, limits: McpLimits) -> Self {
        self.limits = limits;
        self
    }
    #[must_use]
    pub fn with_annotation_hints(mut self, respect: bool) -> Self {
        self.respect_mcp_annotations = respect;
        self
    }
    #[must_use]
    pub fn with_release_after(mut self, wait: Duration) -> Self {
        self.release_after = Some(wait);
        self
    }
    #[must_use]
    pub fn with_grants(mut self, grants: BTreeSet<String>) -> Self {
        self.grants = grants;
        self
    }
    #[must_use]
    pub fn with_object_exports(mut self) -> Self {
        self.objects = true;
        self
    }
}

#[derive(Default)]
struct Scratch {
    server: Option<Arc<Server>>,
    validators: catalog::Validators,
}

impl crate::capability::TypedCapabilityInput for McpCapability {
    type Input = McpRunInput;
}

impl Capability for McpCapability {
    fn id(&self) -> &CapabilityId {
        &self.id
    }

    fn requirements(&self) -> CapabilityRequirements {
        CapabilityRequirements {
            host_input: ResourceRequirement::Required,
            cleanup_required: true,
            object_store: if self.objects {
                ResourceRequirement::Optional
            } else {
                ResourceRequirement::Unused
            },
            grants: self.grants.clone(),
            ..CapabilityRequirements::default()
        }
    }

    fn bind(&self, _: BindContext<'_>) -> Result<CapabilityBinding, SafeFailure> {
        Ok(CapabilityBinding::new(Scratch::default()))
    }

    fn on_run_enter<'a>(
        &'a self,
        mut context: AgentContext<'a>,
    ) -> BoxFuture<'a, Result<(), SafeFailure>> {
        Box::pin(async move {
            let host = context.input::<McpRunInput>().ok_or_else(denied)?.0.clone();
            let server = Server::connect(
                host,
                context.identity().clone(),
                &self.source,
                self.limits.clone(),
                context.configuration().limits().allowed_hosts.clone(),
                context.configuration().private_network_access(),
                context.deadline(),
                context.cancellation(),
                None,
            )
            .await?;
            context.scratch::<Scratch>().expect("MCP scratch").server = Some(Arc::new(server));
            Ok(())
        })
    }

    fn on_run_exit<'a>(
        &'a self,
        mut context: AgentContext<'a>,
        _: &'a RunDisposition,
    ) -> BoxFuture<'a, Result<(), SafeFailure>> {
        Box::pin(async move {
            let server = context
                .scratch::<Scratch>()
                .expect("MCP scratch")
                .server
                .take();
            if let Some(server) = server
                && !server.client.close().await
            {
                return Err(failure(
                    ErrorKind::CapabilityOrLifecycle,
                    "mcp_stdio_cleanup_incomplete",
                    "The MCP process group did not confirm cleanup.",
                ));
            }
            Ok(())
        })
    }

    fn prepare_tools<'a>(
        &'a self,
        mut context: AgentContext<'a>,
        _: &'a StepFacts,
    ) -> BoxFuture<'a, Result<Vec<Toolset>, SafeFailure>> {
        Box::pin(async move {
            let cancel = context.cancellation().clone();
            let deadline = context.deadline();
            let releases = context.mcp_supervision().is_some();
            let scratch = context.scratch::<Scratch>().expect("MCP scratch");
            let server = scratch.server.as_ref().ok_or_else(denied)?;
            let release = self
                .release_after
                .filter(|_| releases && server.client.http() && server.tasks);
            let toolset = catalog::BoundedPrefixToolset {
                prefix: &self.prefix,
                respect: self.respect_mcp_annotations,
                release,
                grants: &self.grants,
                objects: self.objects,
            };
            Ok(vec![
                toolset
                    .discover(server, &mut scratch.validators, deadline, &cancel)
                    .await?,
            ])
        })
    }

    fn skill_source(&self, mut context: AgentContext<'_>) -> Option<Arc<dyn SkillSource>> {
        let server = context.scratch::<Scratch>()?.server.as_ref()?;
        server
            .skills
            .then(|| Arc::new(skills::McpSkills::new(server.clone())) as Arc<dyn SkillSource>)
    }
}

struct Server {
    host: Arc<dyn McpHost>,
    identity: McpIdentity,
    run: RunIdentity,
    client: wire::Client,
    allowed_hosts: Option<BTreeSet<String>>,
    tools: bool,
    tasks: bool,
    skills: bool,
}

struct RecoveryScope<'a> {
    record: &'a TaskRecord,
    association: &'a TaskAssociation,
    lease: &'a crate::tools::ExecutionLease,
}

impl Server {
    #[expect(
        clippy::too_many_arguments,
        reason = "recovery is checked before channel creation"
    )]
    async fn connect(
        host: Arc<dyn McpHost>,
        run: RunIdentity,
        source: &str,
        limits: McpLimits,
        hosts: Option<BTreeSet<String>>,
        access: PrivateNetworkAccess,
        deadline: Option<Instant>,
        cancel: &CancellationToken,
        recovery: Option<RecoveryScope<'_>>,
    ) -> Result<Self, SafeFailure> {
        if !limits.valid() {
            return Err(denied());
        }
        let deadline = limited(deadline, limits.request_timeout);
        let binding = tokio::time::timeout_at(deadline.into(), host.resolve(&run, source))
            .await
            .map_err(|_| unavailable())?
            .map_err(|_| denied())?;
        if !bounded_id(&binding.account) || !bounded_id(&binding.revision) || cancel.is_cancelled()
        {
            return Err(denied());
        }
        let destination = match &binding.transport {
            McpTransport::Stdio(pipe) => json!(["stdio", pipe.executable]),
            McpTransport::Http(http) => json!(["http", http.endpoint]),
        };
        let identity = McpIdentity {
            source: source.into(),
            account: binding.account,
            binding: fingerprint(&json!([binding.revision, destination])),
        };
        if !host.allows(&run, &identity, McpUse::Connect)
            || recovery.as_ref().is_some_and(|scope| {
                !matches!(binding.transport, McpTransport::Http(_))
                    || identity != scope.record.binding
                    || !scope.lease.is_current()
                    || !host.allows(
                        &run,
                        &identity,
                        McpUse::Supervise {
                            tool: &scope.record.tool,
                            operation: &scope.association.operation,
                        },
                    )
            })
            || tokio::time::Instant::now().into_std() >= deadline
        {
            return Err(denied());
        }
        let channel = match binding.transport {
            McpTransport::Stdio(pipe) => {
                stdio::Stdio::start(pipe, &limits).map(wire::Channel::Stdio)
            }
            McpTransport::Http(http) => http::Http::new(*http, hosts.clone(), access)
                .map(Box::new)
                .map(wire::Channel::Http),
        }
        .map_err(|_| denied())?;
        let client = wire::Client::new(channel, limits);
        let mut server = Self {
            host,
            run,
            identity,
            client,
            allowed_hosts: hosts,
            tools: false,
            tasks: false,
            skills: false,
        };
        let mut discover = server
            .client
            .message("server/discover", json!({}), server.caps(false));
        discover.allow_redirects = recovery.is_none();
        let result = server.client.rpc(discover, deadline, cancel).await;
        match result {
            Ok(result)
                if complete_cache(&result)
                    && result["supportedVersions"]
                        .as_array()
                        .is_some_and(|v| v.iter().any(|v| v == PROTOCOL_VERSION))
                    && result["capabilities"].is_object() =>
            {
                let caps = &result["capabilities"];
                server.tools = caps["tools"].is_object();
                server.tasks = server.tools && caps["extensions"][wire::TASKS].is_object();
                server.skills =
                    caps["resources"].is_object() && caps["extensions"][wire::SKILLS].is_object();
                Ok(server)
            }
            result => {
                let _ = server.client.close().await;
                if matches!(result, Err(wire::Fault::AddressDenied { .. })) {
                    Err(address_denied())
                } else {
                    Err(unavailable())
                }
            }
        }
    }

    fn allows(&self, operation: McpUse<'_>) -> bool {
        self.host.allows(&self.run, &self.identity, operation)
    }

    fn caps(&self, tasks: bool) -> Value {
        let mut caps = json!({});
        if self.host.interactions().is_some() {
            caps["elicitation"] = json!({"form":{}, "url":{}});
        }
        if tasks && self.tasks {
            caps["extensions"][wire::TASKS] = json!({});
        }
        if self.skills {
            caps["extensions"][wire::SKILLS] = json!({});
        }
        caps
    }

    async fn rpc(
        &self,
        method: &str,
        params: Value,
        tasks: bool,
        deadline: Instant,
        cancel: &CancellationToken,
    ) -> Result<Value, wire::Fault> {
        let mut request = self.client.message(method, params, self.caps(tasks));
        request.allow_redirects = matches!(
            method,
            "tools/list" | "skills/list" | "skills/get" | "resources/read"
        );
        self.client.rpc(request, deadline, cancel).await
    }
}

impl McpLimits {
    fn valid(&self) -> bool {
        (1024..=16 * 1024 * 1024).contains(&self.max_frame_bytes)
            && (self.max_frame_bytes..=64 * 1024 * 1024).contains(&self.max_response_bytes)
            && self.max_redirects <= 10
            && (1..=32).contains(&self.max_pages)
            && (1..=1024).contains(&self.max_entries)
            && (1..=self.max_frame_bytes).contains(&self.max_schema_bytes)
            && !self.request_timeout.is_zero()
            && self.request_timeout <= Duration::from_secs(120)
            && !self.supervision_timeout.is_zero()
            && self.supervision_timeout <= Duration::from_hours(1)
            && (1..=32).contains(&self.max_input_rounds)
    }
}

fn bounded_id(value: &str) -> bool {
    !value.is_empty() && value.len() <= 256 && !value.chars().any(char::is_control)
}
fn limited(deadline: Option<Instant>, duration: Duration) -> Instant {
    let max = tokio::time::Instant::now().into_std() + duration;
    deadline.map_or(max, |end| end.min(max))
}
fn complete(value: &Value) -> bool {
    value["resultType"] == "complete"
}
fn complete_cache(value: &Value) -> bool {
    complete(value)
        && value["ttlMs"].as_u64().is_some()
        && matches!(value["cacheScope"].as_str(), Some("public" | "private"))
}
fn address_denied() -> SafeFailure {
    failure(
        ErrorKind::InputOrBinding,
        "address_denied",
        "The MCP connection address exceeds the effective policy.",
    )
}

fn denied() -> SafeFailure {
    failure(
        ErrorKind::InputOrBinding,
        "mcp_binding_denied",
        "The local MCP use is outside the active binding.",
    )
}
fn unavailable() -> SafeFailure {
    failure(
        ErrorKind::ModelOrTransport,
        "mcp_unavailable",
        "The bound MCP server did not return accepted evidence.",
    )
}
