//! Configuration, project trust, and the SDK Host for MCP registrations.
mod app_sandbox;
pub(crate) mod apps;
pub mod interactions;
mod oauth;
#[cfg(test)]
pub(crate) use oauth::callback_fixture;
pub(crate) use oauth::public_routes as oauth_public_routes;
mod probe;
mod project;
pub mod supervision;

use crate::{
    acp::{clean_environment, executable, valid_env_name},
    checkpoint,
    config::{
        AgentConfig, Config, McpCodeActMode, McpErrorPolicy, McpExposure, McpProtocolMode,
        McpServerConfig,
    },
    http::{ApiResult, App, Shared, fail, require},
};
use anyhow::{Context, Result, ensure};
use axum::{
    Json, Router,
    extract::{Path, Query, State},
    http::StatusCode as Code,
    routing::{delete, get, post},
};
use owlagent::{
    RunIdentity,
    core::{BoxFuture, ErrorKind, PrivateNetworkAccess, SafeFailure},
    harness::{
        capability::RunView,
        mcp::{
            Answer, Elicitation, HttpBinding, InteractionHost, InteractionScope, McpBinding,
            McpCapability, McpHost, McpIdentity, McpLimits, McpOnError, McpProtocol, McpRunInput,
            McpTransport, McpUse, PROTOCOL_VERSION, ProxyRouting, StdioBinding,
        },
        schema::{SchemaCompiler, SchemaValidator},
        tools::{
            CodeActToolPolicy, DefinitionAuthority, Inventory, PermissionMode, ToolGroup,
            ToolPermissions, ToolSource, ToolsetLayer,
        },
    },
};
use owlagent_protocol::{
    McpHealth, McpPreview, McpProbe, McpServer, McpTransportKind, McpTrust, McpTrustRequest, Thread,
};
use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
use serde::Deserialize;
use serde_json::Value;
use std::{
    collections::BTreeMap,
    path::PathBuf,
    sync::{Arc, Mutex, Weak},
    time::Duration,
};
use url::Url;

pub fn routes() -> Router<Shared> {
    Router::new()
        .route("/mcp", get(list))
        .route("/mcp/{id}/probe", post(probe_server))
        .route("/mcp/{id}/oauth/login", post(oauth::start))
        .route("/mcp/{id}/oauth", delete(oauth::logout))
        .route(
            "/threads/{id}/interactions/{interaction_id}/respond",
            post(interactions::respond),
        )
        .route("/projects/{id}/mcp", get(project_list))
        .route(
            "/projects/{id}/mcp/{server_id}/trust",
            post(trust).delete(revoke),
        )
}

#[derive(Clone)]
struct Source {
    config: McpServerConfig,
    digest: String,
    project_root: Option<PathBuf>,
}

impl Source {
    fn global(config: &McpServerConfig) -> Result<Self> {
        Ok(Self {
            config: config.clone(),
            digest: checkpoint::hash(&serde_json::to_vec(config)?),
            project_root: None,
        })
    }

    fn configured_value(&self, raw: &str) -> Result<String> {
        if self.project_root.is_some() {
            Ok(raw.to_owned())
        } else {
            expand(raw)
        }
    }

    fn working_directory(&self) -> Option<PathBuf> {
        let cwd = self.config.cwd.as_deref();
        self.project_root.as_ref().map_or_else(
            || cwd.map(PathBuf::from),
            |root| Some(cwd.map_or_else(|| root.clone(), |dir| root.join(dir))),
        )
    }

    fn preview(&self) -> Option<McpPreview> {
        let project_root = self.project_root.as_ref()?.display().to_string();
        if let Some(command) = &self.config.command {
            Some(McpPreview::Stdio {
                project_root,
                command: command.clone(),
                args: self.config.args.clone(),
                cwd: self.working_directory()?.display().to_string(),
            })
        } else {
            Some(McpPreview::Http {
                project_root,
                url: self.config.url.clone()?,
            })
        }
    }

    async fn transport(&self, app: &Shared, id: &str) -> Result<McpTransport> {
        let c = &self.config;
        if let Some(command) = &c.command {
            ensure!(cfg!(unix), "SDK MCP stdio is unavailable on this platform");
            let executable = executable(command).context("MCP executable not found")?;
            let mut environment = clean_environment();
            for (key, template) in &c.env {
                ensure!(valid_env_name(key), "Invalid MCP environment name");
                environment.insert(key.clone(), self.configured_value(template)?);
            }
            for (key, reference) in &c.env_refs {
                ensure!(valid_env_name(key), "Invalid MCP environment name");
                environment.insert(key.clone(), app.credentials.secret(reference)?);
            }
            let mut cwd = self.working_directory();
            if let Some(dir) = &cwd {
                ensure!(dir.is_absolute(), "MCP cwd must be absolute");
                if let Some(root) = &self.project_root {
                    let directory = crate::acp_scope::canonical_workspace_path(dir)?;
                    ensure!(
                        directory.starts_with(root),
                        "Project MCP cwd escapes the project"
                    );
                    cwd = Some(directory);
                }
            }
            return Ok(McpTransport::Stdio(StdioBinding {
                executable,
                arguments: c.args.clone(),
                environment,
                working_directory: cwd,
            }));
        }
        let endpoint = endpoint(c)?;
        let mut headers = self.transport_headers(app)?;
        if c.oauth.is_some() {
            let token = oauth::access_token(app, id, self).await?;
            insert_header(&mut headers, "authorization", &format!("Bearer {token}"))?;
        }
        let allowed = endpoint.clone();
        let proxies = if is_loopback(&endpoint) || self.project_root.is_some() {
            ProxyRouting::default()
        } else {
            ProxyRouting::from_environment()?
        };
        Ok(McpTransport::Http(Box::new(HttpBinding {
            endpoint: endpoint.to_string(),
            headers,
            proxies,
            // Exact configured endpoint only; no credentials on another route.
            allow_hop: Arc::new(move |next, previous, _, _| previous.is_none() && next == &allowed),
        })))
    }

    fn transport_headers(&self, app: &Shared) -> Result<HeaderMap> {
        let mut headers = HeaderMap::new();
        for (name, value) in &self.config.headers {
            insert_header(&mut headers, name, &self.configured_value(value)?)?;
        }
        for (name, reference) in &self.config.header_refs {
            insert_header(&mut headers, name, &app.credentials.secret(reference)?)?;
        }
        Ok(headers)
    }
}

fn insert_header(headers: &mut HeaderMap, name: &str, value: &str) -> Result<()> {
    let name = HeaderName::from_bytes(name.as_bytes())?;
    ensure!(
        !name.as_str().starts_with("mcp-")
            && !matches!(
                name.as_str(),
                "host"
                    | "content-length"
                    | "connection"
                    | "transfer-encoding"
                    | "trailer"
                    | "upgrade"
                    | "proxy-authorization"
                    | "te"
                    | "accept"
                    | "content-type"
            ),
        "MCP transport header is reserved"
    );
    let mut value = HeaderValue::from_str(value)?;
    value.set_sensitive(true);
    headers.insert(name, value);
    Ok(())
}

pub(crate) fn expand(template: &str) -> Result<String> {
    let mut out = String::new();
    let mut rest = template;
    while let Some((before, variable)) = rest.split_once("${") {
        let (name, after) = variable
            .split_once('}')
            .context("Unclosed environment reference")?;
        ensure!(valid_env_name(name), "Invalid environment reference");
        out.push_str(before);
        out.push_str(&std::env::var(name).context("environment reference is unset")?);
        rest = after;
    }
    out.push_str(rest);
    Ok(out)
}

fn is_loopback(endpoint: &Url) -> bool {
    matches!(
        endpoint.host_str(),
        Some("localhost" | "127.0.0.1" | "[::1]")
    )
}

fn endpoint(c: &McpServerConfig) -> Result<Url> {
    let url = Url::parse(c.url.as_deref().context("Missing MCP endpoint")?)?;
    ensure!(
        url.has_host()
            && url.username().is_empty()
            && url.password().is_none()
            && url.query().is_none()
            && url.fragment().is_none(),
        "Invalid MCP endpoint"
    );
    ensure!(
        url.scheme() == "https"
            || (url.scheme() == "http"
                && is_loopback(&url)
                && c.headers.is_empty()
                && c.header_refs.is_empty()
                && c.oauth.is_none()),
        "MCP endpoint requires HTTPS"
    );
    Ok(url)
}

pub(crate) fn validate_transport(c: &McpServerConfig) -> Result<()> {
    if let Some(command) = &c.command {
        ensure!(
            !command.trim().is_empty()
                && c.url.is_none()
                && c.headers.is_empty()
                && c.header_refs.is_empty()
                && c.oauth.is_none(),
            "Invalid MCP stdio configuration"
        );
    } else {
        endpoint(c)?;
        ensure!(
            c.oauth.is_none()
                || !c
                    .headers
                    .keys()
                    .chain(c.header_refs.keys())
                    .any(|name| name.eq_ignore_ascii_case("authorization")),
            "MCP OAuth owns the Authorization header"
        );
        ensure!(
            c.args.is_empty() && c.cwd.is_none() && c.env.is_empty() && c.env_refs.is_empty(),
            "Invalid MCP HTTP configuration"
        );
    }
    Ok(())
}

fn explicit_version(mode: McpProtocolMode) -> Option<&'static str> {
    match mode {
        McpProtocolMode::Auto => None,
        McpProtocolMode::Current => Some(PROTOCOL_VERSION),
        McpProtocolMode::November2025 => Some("2025-11-25"),
        McpProtocolMode::June2025 => Some("2025-06-18"),
        McpProtocolMode::March2025 => Some("2025-03-26"),
    }
}

pub struct McpManager {
    cache: Mutex<lru::LruCache<DiscoveryKey, Arc<CacheEntry>>>,
    oauth: oauth::OAuthStore,
    pub(crate) apps: apps::Apps,
}

impl Default for McpManager {
    fn default() -> Self {
        Self {
            cache: Mutex::new(lru::LruCache::new(
                std::num::NonZeroUsize::new(256).unwrap(),
            )),
            oauth: oauth::OAuthStore::default(),
            apps: apps::Apps::default(),
        }
    }
}

type DiscoveryKey = (String, Option<PathBuf>);

struct CacheEntry {
    digest: String,
    result: tokio::sync::Mutex<Option<Result<probe::Discovered, ()>>>,
}

impl McpManager {
    pub(crate) fn cache_count(&self) -> usize {
        self.cache.lock().unwrap().len()
    }

    fn cache_entry(&self, id: &str, source: &Source) -> Arc<CacheEntry> {
        let mut cache = self.cache.lock().unwrap();
        let key = (id.to_owned(), source.project_root.clone());
        if let Some(entry) = cache.get(&key).filter(|e| e.digest == source.digest) {
            return entry.clone();
        }
        let entry = Arc::new(CacheEntry {
            digest: source.digest.clone(),
            result: tokio::sync::Mutex::new(None),
        });
        cache.put(key, entry.clone());
        entry
    }

    async fn negotiate(
        &self,
        id: &str,
        source: &Source,
        transport: &McpTransport,
        access: PrivateNetworkAccess,
        explicit: bool,
    ) -> Result<probe::Discovered> {
        let entry = self.cache_entry(id, source);
        let mut cache = entry.result.lock().await;
        if !explicit && let Some(Ok(discovered)) = cache.as_ref() {
            return Ok(discovered.clone());
        }
        let result = probe::negotiate(&source.config, transport, access, explicit).await;
        *cache = Some(result.as_ref().map(Clone::clone).map_err(|_| ()));
        result
    }

    fn summary(&self, app: &Shared, id: String, source: Source, trust: McpTrust) -> McpServer {
        let cached = self
            .cache
            .lock()
            .unwrap()
            .peek(&(id.clone(), source.project_root.clone()))
            .filter(|entry| entry.digest == source.digest)
            .cloned();
        let (version, health) = match cached
            .as_ref()
            .and_then(|entry| entry.result.try_lock().ok())
            .as_deref()
        {
            Some(Some(Ok(result))) => (Some(result.version.to_owned()), McpHealth::Ready),
            Some(Some(Err(()))) => (None, McpHealth::Unavailable),
            _ => (None, McpHealth::Unknown),
        };
        McpServer {
            oauth: oauth::status(&app.root, &id, &source),
            preview: source.preview(),
            id,
            name: source.config.name,
            transport: if source.config.command.is_some() {
                McpTransportKind::Stdio
            } else {
                McpTransportKind::Http
            },
            trust,
            config_sha256: source.digest,
            protocol_version: version
                .or_else(|| explicit_version(source.config.protocol).map(str::to_owned)),
            health,
        }
    }
}

pub struct Selected {
    id: String,
    source: Source,
}

pub async fn selected(
    app: &Shared,
    snapshot: &Config,
    thread: &Thread,
    agent: &AgentConfig,
) -> Result<Vec<Selected>> {
    let root = &snapshot.resolved.root;
    let project_defaults = thread
        .project_id
        .as_ref()
        .and_then(|id| root.projects.get(id))
        .and_then(|p| p.mcp_servers.as_ref());
    let ids = thread
        .config
        .mcp_servers
        .as_ref()
        .or(project_defaults)
        .or(agent.mcp_servers.as_ref())
        .unwrap_or(&root.defaults.mcp_servers);
    let mut sources = BTreeMap::new();
    for id in ids {
        let config = root
            .mcp
            .get(id)
            .ok_or_else(|| fail(Code::UNPROCESSABLE_ENTITY))?;
        sources.insert(id.clone(), Source::global(config)?);
    }
    if thread.config.mcp_servers.is_none()
        && let Some(project_id) = &thread.project_id
    {
        // The individual hashes authorize project sources independently of the
        // configured defaults. A malformed file never starts a peer.
        let root_path = project::root(snapshot, project_id)?;
        let approved = project::approved(app, project_id.clone()).await?;
        if !approved.is_empty() {
            for (id, source) in project::read(root_path).await? {
                if !root.mcp.contains_key(&id) && approved.get(&id) == Some(&source.digest) {
                    sources.insert(id, source);
                }
            }
        }
    }
    Ok(sources
        .into_iter()
        .map(|(id, source)| Selected { id, source })
        .collect())
}

impl Selected {
    pub fn revision(&self) -> (&str, &str) {
        (&self.id, &self.source.digest)
    }

    pub fn binding(
        &self,
        app: &Shared,
        identity: RunIdentity,
        access: PrivateNetworkAccess,
        allow_apps: bool,
        release_after: Option<Duration>,
    ) -> Result<(McpCapability, McpRunInput)> {
        let c = &self.source.config;
        let prefix = c.tool_prefix.clone().unwrap_or_else(|| prefix(&self.id));
        let mut limits = McpLimits::default();
        if let Some(secs) = c.init_timeout_secs {
            limits.request_timeout = Duration::from_secs(secs.clamp(1, 120));
        }
        let mut capability = McpCapability::new(&self.id, &prefix)?
            .with_limits(limits)
            .with_annotation_hints(c.respect_annotations)
            .on_error(match c.on_error {
                McpErrorPolicy::Fail => McpOnError::Fail,
                McpErrorPolicy::Skip => McpOnError::Skip,
            });
        if let Some(wait) = release_after {
            capability = capability.with_release_after(wait);
        }
        let host = Host {
            app: Arc::downgrade(app),
            identity,
            id: self.id.clone(),
            source: self.source.clone(),
            access,
            allow_apps,
            app_client: false,
            resolved_version: Mutex::new(None),
        };
        Ok((capability, McpRunInput(Arc::new(host))))
    }

    pub fn group(&self) -> Option<(String, ToolGroup)> {
        matches!(self.source.config.exposure, McpExposure::Lazy).then(|| {
            (
                self.id.clone(),
                ToolGroup {
                    name: self.id.clone(),
                    description: self
                        .source
                        .config
                        .description
                        .clone()
                        .unwrap_or_else(|| format!("{} MCP tools", self.id)),
                },
            )
        })
    }

    pub fn apply_tool_permissions(&self, permissions: &mut ToolPermissions, agent: &AgentConfig) {
        for (tool, mode) in &self.source.config.tool_permissions {
            let name = tool_id(&self.id, tool);
            let matched = agent.tool_permissions.keys().any(|rule| {
                rule == &name
                    || rule == "*"
                    || rule
                        .strip_suffix('*')
                        .is_some_and(|p| p.ends_with(['/', '.']) && name.starts_with(p))
            });
            if !matched && !matches!(PermissionMode::from(*mode), PermissionMode::Inherit) {
                permissions.rules.insert(name, (*mode).into());
            }
        }
    }
}

fn prefix(id: &str) -> String {
    if id.len() <= 20 && id.bytes().all(|b| b.is_ascii_lowercase()) {
        return id.into();
    }
    let digest = checkpoint::hash(id.as_bytes());
    let original: String = id
        .chars()
        .flat_map(char::to_lowercase)
        .filter(char::is_ascii_lowercase)
        .take(10)
        .collect();
    let tail: String = digest
        .bytes()
        .take(10)
        .map(|b| {
            char::from(
                b'a' + if b.is_ascii_digit() {
                    b - b'0'
                } else {
                    10 + b - b'a'
                },
            )
        })
        .collect();
    format!("{original}{tail}")
}

pub(crate) fn tool_id(server: &str, name: &str) -> String {
    format!("mcp/{server}/{}", encode(name))
}

fn encode(name: &str) -> String {
    use std::fmt::Write as _;
    name.bytes().fold(String::new(), |mut value, item| {
        if item.is_ascii_alphanumeric() || b"._~-".contains(&item) {
            value.push(char::from(item));
        } else {
            let _ = write!(&mut value, "%{item:02X}");
        }
        value
    })
}

struct Host {
    app: Weak<App>,
    identity: RunIdentity,
    id: String,
    source: Source,
    access: PrivateNetworkAccess,
    allow_apps: bool,
    app_client: bool,
    resolved_version: Mutex<Option<&'static str>>,
}

impl SchemaCompiler for Host {
    fn compile(&self, _: &str, schema: &Value) -> Option<SchemaValidator> {
        let validator = jsonschema::options().offline().build(schema).ok()?;
        Some(Arc::new(move |value| validator.is_valid(value)))
    }
}

impl McpHost for Host {
    fn authority(&self, _: &McpIdentity) -> DefinitionAuthority {
        if self.source.project_root.is_some() {
            DefinitionAuthority::User
        } else {
            DefinitionAuthority::Operator
        }
    }

    fn protocol(&self, _: &str) -> McpProtocol {
        match *self.resolved_version.lock().unwrap() {
            None | Some(PROTOCOL_VERSION) => McpProtocol::Current,
            Some(version) => McpProtocol::LegacyInitialize {
                version: version.into(),
            },
        }
    }

    fn resolve<'a>(
        &'a self,
        run: &'a RunIdentity,
        source: &'a str,
    ) -> BoxFuture<'a, Result<McpBinding, SafeFailure>> {
        Box::pin(async move {
            if run.run_id != self.identity.run_id
                || run.history != self.identity.history
                || run.principal != self.identity.principal
                || source != self.id
            {
                return Err(binding_denied());
            }
            let app = self.app.upgrade().ok_or_else(binding_denied)?;
            let transport = self
                .source
                .transport(&app, source)
                .await
                .map_err(|_| binding_denied())?;
            let version = match explicit_version(self.source.config.protocol) {
                Some(explicit) => explicit,
                None => {
                    app.mcp
                        .negotiate(source, &self.source, &transport, self.access, false)
                        .await
                        .map_err(|_| binding_denied())?
                        .version
                }
            };
            *self.resolved_version.lock().unwrap() = Some(version);
            Ok(McpBinding {
                account: "owner".into(),
                revision: self.source.digest.clone(),
                transport,
            })
        })
    }

    fn allows(&self, run: &RunIdentity, binding: &McpIdentity, operation: McpUse<'_>) -> bool {
        if run.run_id != self.identity.run_id
            || run.history != self.identity.history
            || run.principal != self.identity.principal
            || binding.source != self.id
            || binding.account != "owner"
        {
            return false;
        }
        if self.app_client && !self.supports_mcp_apps() {
            return false;
        }
        match operation {
            McpUse::Call(tool)
                if self.app_client
                    && matches!(
                        PermissionMode::from(
                            *self
                                .source
                                .config
                                .tool_permissions
                                .get(tool)
                                .unwrap_or(&self.source.config.default_permission)
                        ),
                        PermissionMode::Deny
                    ) =>
            {
                false
            }
            McpUse::Call(tool) | McpUse::Supervise { tool, .. } => self
                .source
                .config
                .tools
                .as_ref()
                .is_none_or(|allow| allow.iter().any(|name| name == tool)),
            McpUse::ElicitationUrl(url) => {
                url.scheme() == "https"
                    && self
                        .source
                        .config
                        .url
                        .as_deref()
                        .and_then(|source| Url::parse(source).ok())
                        .is_some_and(|source| source.origin() == url.origin())
            }
            _ => true,
        }
    }

    fn schema_compiler(&self) -> Option<&dyn SchemaCompiler> {
        Some(self)
    }

    fn supports_mcp_apps(&self) -> bool {
        self.allow_apps
            && self.identity.principal == "owner"
            && self
                .app
                .upgrade()
                .is_some_and(|app| apps::enabled(&app, &self.id))
    }

    fn on_app_tool_result(&self, capture: owlagent::harness::mcp::McpAppToolCapture<'_>) {
        if self.supports_mcp_apps()
            && let Some(app) = self.app.upgrade()
        {
            apps::capture(&app, self, &capture);
        }
    }

    fn interactions(&self) -> Option<&dyn InteractionHost> {
        Some(self)
    }

    fn parse_skill(&self, raw: &str) -> Option<(Value, String)> {
        let (front, body) = raw.strip_prefix("---\n")?.split_once("\n---\n")?;
        Some((yaml_serde::from_str(front).ok()?, body.to_owned()))
    }

    fn tool_policy(&self, _: &McpIdentity, _: &str) -> owlagent::harness::mcp::McpToolPolicy {
        let c = &self.source.config;
        owlagent::harness::mcp::McpToolPolicy {
            permission: c.default_permission.into(),
            codeact: if matches!(c.codeact, McpCodeActMode::Inline) {
                CodeActToolPolicy::Inline
            } else {
                CodeActToolPolicy::Excluded
            },
            ..Default::default()
        }
    }
}

impl InteractionHost for Host {
    fn allows_prompt(&self, scope: &InteractionScope, prompt: &Elicitation) -> bool {
        scope.binding.source == self.id
            && scope.binding.account == "owner"
            && interactions::allows(scope, prompt)
    }

    fn replace<'a>(
        &'a self,
        scope: &'a InteractionScope,
        prompts: &'a [Elicitation],
    ) -> BoxFuture<'a, Result<(), SafeFailure>> {
        Box::pin(async move {
            let app = self.app.upgrade().ok_or_else(binding_denied)?;
            app.interactions
                .replace(&app, &self.identity, scope, prompts)
                .await
                .map_err(interactions::refused)
        })
    }

    fn answers<'a>(
        &'a self,
        scope: &'a InteractionScope,
        keys: &'a [&'a str],
    ) -> BoxFuture<'a, Result<Vec<Answer>, SafeFailure>> {
        Box::pin(async move {
            let app = self.app.upgrade().ok_or_else(binding_denied)?;
            app.interactions
                .answers(&app, &self.identity, scope, keys)
                .await
                .map_err(interactions::refused)
        })
    }

    fn answer_is_current(&self, scope: &InteractionScope, answer: &Answer) -> bool {
        self.app.upgrade().is_some_and(|app| {
            app.interactions
                .answer_is_current(&self.identity, scope, answer)
        })
    }
}

fn binding_denied() -> SafeFailure {
    SafeFailure::new(
        ErrorKind::InputOrBinding,
        "mcp_host_binding_denied",
        "MCP server binding is unavailable.",
    )
}

pub struct McpGroupingLayer(pub BTreeMap<String, ToolGroup>);
impl ToolsetLayer for McpGroupingLayer {
    fn apply<'a>(
        &'a self,
        _: RunView<'a>,
        inventory: &'a mut Inventory,
    ) -> BoxFuture<'a, Result<(), SafeFailure>> {
        Box::pin(async move {
            let groups = inventory
                .iter()
                .filter_map(|(handle, _, item)| {
                    let ToolSource::Mcp(id) = &item.source else {
                        return None;
                    };
                    Some((handle, self.0.get(id)?))
                })
                .collect::<Vec<_>>();
            for (handle, group) in groups {
                inventory.set_group(handle, Some(group.clone()))?;
                inventory.set_defer_loading(handle, true)?;
            }
            Ok(())
        })
    }
}

#[derive(Default, Deserialize)]
struct ProjectQuery {
    project_id: Option<String>,
}

async fn list(
    State(app): State<Shared>,
    Query(query): Query<ProjectQuery>,
) -> ApiResult<Json<Vec<McpServer>>> {
    let snapshot = app.config.borrow().clone();
    Ok(Json(
        summaries(&app, &snapshot, query.project_id, true).await?,
    ))
}

async fn project_list(
    State(app): State<Shared>,
    Path(id): Path<String>,
) -> ApiResult<Json<Vec<McpServer>>> {
    let snapshot = app.config.borrow().clone();
    Ok(Json(summaries(&app, &snapshot, Some(id), false).await?))
}

pub(crate) async fn summaries(
    app: &Shared,
    snapshot: &Config,
    project_id: Option<String>,
    globals: bool,
) -> Result<Vec<McpServer>> {
    let mut result = Vec::new();
    if globals {
        for (id, config) in &snapshot.resolved.root.mcp {
            result.push(app.mcp.summary(
                app,
                id.clone(),
                Source::global(config)?,
                McpTrust::Global,
            ));
        }
    }
    if let Some(id) = project_id {
        let root = project::root(snapshot, &id)?;
        let approved = project::approved(app, id).await?;
        for (id, source) in project::read(root).await? {
            let trust = if snapshot.resolved.root.mcp.contains_key(&id) {
                McpTrust::Shadowed
            } else {
                match approved.get(&id) {
                    Some(digest) if digest == &source.digest => McpTrust::Trusted,
                    Some(_) => McpTrust::UntrustedChanged,
                    None => McpTrust::Untrusted,
                }
            };
            result.push(app.mcp.summary(app, id, source, trust));
        }
    }
    Ok(result)
}

async fn probe_server(
    State(app): State<Shared>,
    Path(id): Path<String>,
    Query(query): Query<ProjectQuery>,
) -> ApiResult<Json<McpProbe>> {
    let snapshot = app.config.borrow().clone();
    let source = if let Some(config) = snapshot.resolved.root.mcp.get(&id) {
        Source::global(config)?
    } else {
        let project_id = query.project_id.ok_or_else(|| fail(Code::NOT_FOUND))?;
        let root = project::root(&snapshot, &project_id)?;
        let source = project::read(root)
            .await?
            .remove(&id)
            .ok_or_else(|| fail(Code::NOT_FOUND))?;
        let approved = project::approved(&app, project_id).await?;
        require(approved.get(&id) == Some(&source.digest), Code::CONFLICT)?;
        source
    };
    let state = app.clone();
    let result = app
        .tasks
        .spawn(async move {
            let probe = async {
                let transport = source.transport(&state, &id).await?;
                let access = if source
                    .config
                    .url
                    .as_ref()
                    .and_then(|raw| Url::parse(raw).ok())
                    .is_some_and(|url| is_loopback(&url) && url.scheme() == "http")
                {
                    PrivateNetworkAccess::AllowLocal
                } else {
                    PrivateNetworkAccess::Deny
                };
                state
                    .mcp
                    .negotiate(&id, &source, &transport, access, true)
                    .await
            };
            tokio::select! {
                biased;
                () = state.stop.cancelled() => Err(fail(Code::SERVICE_UNAVAILABLE)),
                result = tokio::time::timeout(Duration::from_secs(10), probe) =>
                    result.context("MCP probe timed out")?,
            }
        })
        .await
        .context("MCP probe")?;
    Ok(Json(match result {
        Ok(result) => McpProbe {
            ok: true,
            protocol_version: Some(result.version.into()),
            tools: result.tools,
            skills_supported: result.skills,
            tasks_supported: result.tasks,
        },
        Err(_) => McpProbe {
            ok: false,
            protocol_version: None,
            tools: Vec::new(),
            skills_supported: false,
            tasks_supported: false,
        },
    }))
}

async fn trust(
    State(app): State<Shared>,
    Path((id, server)): Path<(String, String)>,
    Json(input): Json<McpTrustRequest>,
) -> ApiResult<Code> {
    project::trust(&app, id, server, input.expected_sha256).await?;
    Ok(Code::NO_CONTENT)
}

async fn revoke(
    State(app): State<Shared>,
    Path((id, server)): Path<(String, String)>,
) -> ApiResult<Code> {
    project::revoke(&app, id, server).await?;
    Ok(Code::NO_CONTENT)
}
