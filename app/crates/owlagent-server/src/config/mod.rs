//! The typed source tree is accepted atomically as a content-addressed generation.
mod schema;
pub use schema::*;

use super::{db::Db, files};
use anyhow::{Context, Result, ensure};
use notify::{RecursiveMode, Watcher};
use owlagent_protocol::{ConfigStatus, Project};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use tokio::sync::{mpsc, watch};
use tokio_util::sync::CancellationToken;
use url::Url;

const DIRS: [&str; 7] = [
    "providers",
    "subscription_groups",
    "agents",
    "projects",
    "devices",
    "mcp",
    "skills",
];

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ResolvedConfig {
    pub root: RootConfig,
    pub instructions: Option<String>,
    pub skills: BTreeMap<String, String>,
}

#[derive(Clone, Default)]
pub struct Config {
    pub resolved: Arc<ResolvedConfig>,
    pub status: ConfigStatus,
    pub origins: Vec<Url>,
    pub projects: Vec<Project>,
}

impl Config {
    pub fn default_model(&self, agent_id: &str, project_id: Option<&str>) -> Option<&str> {
        let root = &self.resolved.root;
        project_id
            .and_then(|id| root.projects.get(id))
            .and_then(|p| p.model.as_deref())
            .or_else(|| {
                root.agents
                    .get(agent_id)
                    .and_then(|agent| agent.model.as_deref())
            })
            .or(root.defaults.model.as_deref())
    }
}

impl RootConfig {
    pub fn route<'a>(
        &'a self,
        spec: &'a str,
    ) -> Result<(&'a str, &'a str, Option<&'a ModelPreset>)> {
        let preset = self.models.get(spec);
        let route = preset.map_or(spec, |p| p.route.as_str());
        let (provider, model) = route
            .split_once('/')
            .context("expected provider/model or preset")?;
        ensure!(
            !model.trim().is_empty() && !model.chars().any(char::is_whitespace),
            "invalid model ID"
        );
        ensure!(
            self.providers.contains_key(provider),
            "unknown provider {provider}"
        );
        Ok((provider, model, preset))
    }
}

fn typed<T: DeserializeOwned>(location: &Path, text: &str) -> Result<T> {
    let invalid = |e: yaml_serde::Error| {
        anyhow::anyhow!(
            "{}:{}: invalid or unknown configuration field",
            location.display(),
            e.location().map_or(0, |l| l.line())
        )
    };
    // YAML Value rejects duplicate mapping keys. Do not include parser literals in diagnostics.
    let raw: yaml_serde::Value = yaml_serde::from_str(text).map_err(invalid)?;
    ensure!(
        raw.is_mapping(),
        "{}: expected a mapping",
        location.display()
    );
    let public: Value = serde_json::to_value(&raw)
        .map_err(|_| anyhow::anyhow!("{}: expected string keys", location.display()))?;
    check_public(&public)?;
    yaml_serde::from_value(raw).map_err(invalid)
}

pub(crate) fn check_public(value: &Value) -> Result<()> {
    if let Value::Object(entries) = value {
        for (key, child) in entries {
            let field = key.to_ascii_lowercase().replace('-', "_");
            let reference = |v: &Value| {
                v.as_object().is_some_and(|o| {
                    o.len() == 1
                        && (o
                            .get("env")
                            .or_else(|| o.get("key_ref"))
                            .is_some_and(Value::is_string))
                })
            };
            if matches!(field.as_str(), "env_refs" | "header_refs") {
                ensure!(
                    child
                        .as_object()
                        .is_some_and(|refs| refs.values().all(reference)),
                    "expected credential references"
                );
                continue;
            }
            let sensitive = matches!(
                field.as_str(),
                "api_key" | "token" | "authorization" | "password" | "private_key"
            ) || [
                "_api_key",
                "_access_token",
                "_refresh_token",
                "_id_token",
                "_client_secret",
                "_password",
                "_token",
                "_private_key",
            ]
            .iter()
            .any(|suffix| field.ends_with(suffix))
                || matches!(
                    field.as_str(),
                    "access_token" | "refresh_token" | "client_secret" | "id_token"
                );
            ensure!(
                !sensitive || reference(child) || child.as_str().is_some_and(is_env_expression),
                "inline secret: use a credential reference"
            );
            if matches!(field.as_str(), "base_url" | "url" | "endpoint")
                && let Some(raw) = child.as_str()
            {
                public_url(raw)?;
            }
            check_public(child)?;
        }
    } else if let Value::Array(values) = value {
        for child in values {
            check_public(child)?;
        }
    }
    Ok(())
}

fn is_env_expression(raw: &str) -> bool {
    raw.strip_prefix("${")
        .and_then(|s| s.strip_suffix('}'))
        .is_some_and(valid_env)
}

fn valid_env(name: &str) -> bool {
    !name.is_empty()
        && !name.to_ascii_uppercase().starts_with("OWLAGENT_")
        && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

fn public_url(raw: &str) -> Result<Url> {
    let url = Url::parse(raw).context("invalid URL")?;
    ensure!(
        matches!(url.scheme(), "http" | "https")
            && url.has_host()
            && url.username().is_empty()
            && url.password().is_none()
            && url.query().is_none()
            && url.fragment().is_none(),
        "expected an HTTP(S) URL without credentials, query or fragment"
    );
    Ok(url)
}

fn agent(path: &Path, text: &str) -> Result<AgentConfig> {
    if path.extension().is_some_and(|e| e == "md") {
        let normalized = text.replace("\r\n", "\n");
        let (header, body) = normalized
            .strip_prefix("---\n")
            .and_then(|s| s.split_once("\n---\n"))
            .context("agent Markdown requires YAML frontmatter")?;
        let mut agent: AgentConfig = typed(path, header)?;
        ensure!(
            agent.instructions.is_empty(),
            "agent Markdown uses its body for instructions"
        );
        agent.instructions = body.into();
        Ok(agent)
    } else {
        typed(path, text)
    }
}

#[derive(Deserialize)]
#[serde(untagged)]
enum McpSource {
    Many(McpServersFile),
    Single(Box<McpServerConfig>),
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct McpServersFile {
    #[serde(rename = "mcpServers")]
    servers: BTreeMap<String, McpServerConfig>,
}

pub fn source_extension(kind: &str, extension: Option<&str>) -> bool {
    match kind {
        "providers" | "subscription_groups" | "projects" | "devices" => {
            matches!(extension, Some("yaml" | "yml"))
        }
        "agents" => matches!(extension, Some("yaml" | "yml" | "md")),
        "mcp" => matches!(extension, Some("yaml" | "yml" | "json")),
        _ => false,
    }
}

pub fn text_source(key: &str, path: &Path, text: &str) -> Result<()> {
    match key.split('/').next().unwrap_or_default() {
        "AGENTS.md" | "skills" | "computer" | "bot" => {
            if key == "bot/HEARTBEAT.md" {
                ensure!(
                    serde_json::to_vec(&serde_json::json!({"text":text}))?.len() <= 16 * 1024,
                    "heartbeat exceeds the Bot payload limit"
                );
            }
        }
        "providers" => {
            typed::<ProviderConfig>(path, text)?;
        }
        "subscription_groups" => {
            typed::<SubscriptionGroup>(path, text)?;
        }
        "agents" => {
            agent(path, text)?;
        }
        "mcp" => {
            typed::<McpSource>(path, text)?;
        }
        "projects" => {
            typed::<ProjectConfig>(path, text)?;
        }
        "devices" => {
            typed::<DeviceConfig>(path, text)?;
        }
        _ => {
            typed::<RootConfig>(path, text)?;
        }
    }
    Ok(())
}

fn insert<T>(map: &mut BTreeMap<String, T>, kind: &str, id: String, item: T) -> Result<()> {
    match map.entry(id) {
        std::collections::btree_map::Entry::Vacant(entry) => {
            entry.insert(item);
        }
        std::collections::btree_map::Entry::Occupied(entry) => {
            anyhow::bail!("duplicate resource {kind}/{}", entry.key())
        }
    }
    Ok(())
}

pub(crate) fn read(path: &Path) -> Result<ResolvedConfig> {
    let dir = path.parent().context("missing config directory")?;
    let mut resolved = ResolvedConfig::default();
    if path.try_exists()? {
        resolved.root = typed(path, &fs::read_to_string(path)?)?;
    }
    let guide = dir.join("AGENTS.md");
    if guide.try_exists()? {
        resolved.instructions = Some(fs::read_to_string(guide)?);
    }
    for kind in DIRS {
        let folder = dir.join(kind);
        if !folder.try_exists()? {
            continue;
        }
        let mut files = fs::read_dir(folder)?
            .map(|entry| entry.map(|e| e.path()))
            .collect::<std::io::Result<Vec<_>>>()?;
        files.sort_unstable();
        for file in files {
            if kind == "skills" {
                let skill = file.join("SKILL.md");
                if skill.is_file() {
                    let id = file
                        .file_name()
                        .and_then(|name| name.to_str())
                        .context("invalid skill ID")?;
                    resolved
                        .skills
                        .insert(id.into(), fs::read_to_string(skill)?);
                }
                continue;
            }
            if !source_extension(kind, file.extension().and_then(|e| e.to_str()))
                || !file.symlink_metadata()?.is_file()
            {
                continue;
            }
            let id = file
                .file_stem()
                .and_then(|e| e.to_str())
                .context("invalid resource ID")?
                .to_owned();
            let text = fs::read_to_string(&file)?;
            let root = &mut resolved.root;
            match kind {
                "providers" => insert(&mut root.providers, kind, id, typed(&file, &text)?)?,
                "subscription_groups" => insert(
                    &mut root.subscription_groups,
                    kind,
                    id,
                    typed(&file, &text)?,
                )?,
                "agents" => insert(&mut root.agents, kind, id, agent(&file, &text)?)?,
                "projects" => insert(&mut root.projects, kind, id, typed(&file, &text)?)?,
                "devices" => insert(&mut root.devices, kind, id, typed(&file, &text)?)?,
                "mcp" => match typed(&file, &text)? {
                    McpSource::Single(server) => insert(&mut root.mcp, kind, id, *server)?,
                    McpSource::Many(file) => {
                        for (id, server) in file.servers {
                            insert(&mut root.mcp, kind, id, server)?;
                        }
                    }
                },
                _ => unreachable!(),
            }
        }
    }
    add_builtins(&mut resolved.root);
    Ok(resolved)
}

fn add_builtins(root: &mut RootConfig) {
    use ProviderConfig as P;
    for (id, config) in [
        (
            "openai",
            P::Openai(ApiProviderConfig {
                api: Some(OpenAiApiDialect::Responses),
                ..Default::default()
            }),
        ),
        ("anthropic", P::Anthropic(ApiProviderConfig::default())),
        ("google", P::Google(ApiProviderConfig::default())),
        ("openrouter", P::Openrouter(ApiProviderConfig::default())),
        ("codex", P::Codex(SubscriptionPoolConfig::default())),
        ("chatgpt", P::Chatgpt(SubscriptionPoolConfig::default())),
        ("copilot", P::Copilot(SubscriptionPoolConfig::default())),
        ("grok", P::Grok(SubscriptionPoolConfig::default())),
        (
            "google_ai_plan",
            P::GoogleAiPlan(SubscriptionPoolConfig::default()),
        ),
    ] {
        root.providers.entry(id.into()).or_insert(config);
    }
    root.agents.entry("default".into()).or_default();
    for builtin in &root.defaults.builtin_subagents {
        root.agents.entry(builtin.id().into()).or_insert_with(|| AgentConfig {
            instructions: match builtin {
                BuiltinSubagent::Explorer => "Inspect the relevant files and report concrete evidence. Leave files unchanged.",
                BuiltinSubagent::Executor => "Implement the assigned bounded task and report validation and remaining issues.",
                BuiltinSubagent::CodeReviewer => "Review the changes for material defects and report evidence. Leave files unchanged.",
            }.into(),
            tools: (!matches!(builtin, BuiltinSubagent::Executor)).then(|| {
                ["file_stat", "file_read", "file_list", "file_search", "workspace_outline"]
                    .into_iter().map(str::to_owned).collect()
            }),
            ..Default::default()
        });
    }
    let default = root
        .agents
        .get_mut("default")
        .expect("implicit default agent");
    if default.runtime() == AgentRuntime::Native {
        for builtin in &root.defaults.builtin_subagents {
            if !default.subagents.iter().any(|id| id == builtin.id()) {
                default.subagents.push(builtin.id().to_owned());
            }
        }
    }
}

pub(crate) fn valid_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 128
        && id
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'_' | b'-' | b'.'))
        && !matches!(id, "." | "..")
}

pub(crate) fn valid_child_id(id: &str) -> bool {
    valid_id(id) && id.len() <= 64 && !id.contains('.')
}

pub(crate) fn enrolled_child_ids<'a>(root: &'a RootConfig, parent: &str) -> BTreeSet<&'a str> {
    root.agents
        .get(parent)
        .into_iter()
        .flat_map(|agent| agent.subagents.iter().map(String::as_str))
        .chain(root.agents.iter().filter_map(|(id, child)| {
            (child.import_parent.as_deref() == Some(parent)).then_some(id.as_str())
        }))
        .collect()
}

fn validate_automation(root: &RootConfig) -> Result<()> {
    ensure!(
        (1..=500).contains(&root.webui.schedules.retention_limit),
        "webui.schedules.retention_limit must be 1..=500"
    );
    let bot = &root.webui.bot;
    if let Some(agent) = bot
        .agent
        .as_deref()
        .or_else(|| bot.enabled.then_some(root.defaults.agent.as_str()))
    {
        ensure!(
            root.agents
                .get(agent)
                .is_some_and(|a| a.runtime() == AgentRuntime::Native),
            "webui.bot.agent must resolve to a Native agent"
        );
    }
    ensure!(
        bot.instructions.len() <= 1024 * 1024,
        "webui.bot.instructions exceeds 1 MiB"
    );
    ensure!(
        (60..=86_400).contains(&bot.interval_seconds),
        "webui.bot.interval_seconds must be 60..=86400"
    );
    ensure!(
        (1..=86_400).contains(&bot.inbox_interval_seconds),
        "webui.bot.inbox_interval_seconds must be 1..=86400"
    );
    ensure!(
        root.dictation.context_words <= 10_000,
        "dictation.context_words must be 0..=10000"
    );
    for spec in [
        &bot.model,
        &root.dictation.model,
        &root.dictation.cleanup_model,
    ]
    .into_iter()
    .flatten()
    {
        root.route(spec)?;
    }
    Ok(())
}

pub(crate) fn device_directory(mount: &DeviceMountConfig, cwd: &str) -> bool {
    let windows = matches!(mount.path_style, Some(RemotePathStyle::Windows));
    let normalize = |value: &str| {
        if windows {
            value.replace('\\', "/").to_ascii_lowercase()
        } else {
            value.to_owned()
        }
    };
    let base = normalize(&mount.root);
    let base = base.trim_end_matches('/');
    let cwd = normalize(cwd);
    let valid = |path: &str| {
        !path.contains('\0') && !path.split('/').any(|part| matches!(part, "." | ".."))
    };
    let absolute = if windows {
        cwd.strip_prefix("//").is_some_and(|rest| {
            rest.split_once('/').is_some_and(|(host, share)| {
                !host.is_empty() && !share.starts_with('/') && !share.is_empty()
            })
        }) || (cwd.as_bytes().first().is_some_and(u8::is_ascii_alphabetic)
            && cwd.as_bytes().get(1..3) == Some(b":/"))
    } else {
        cwd.starts_with('/')
    };
    absolute
        && valid(&cwd)
        && valid(base)
        && ((windows && mount.root.is_empty())
            || cwd == base
            || cwd
                .strip_prefix(base)
                .is_some_and(|rest| rest.starts_with('/')))
}

fn validate_devices(root: &RootConfig) -> Result<()> {
    if let Some(envd) = &root.envd {
        ensure!(
            (10..=60).contains(&envd.monitoring_interval_seconds),
            "envd.monitoring_interval_seconds must be 10..=60"
        );
        ensure!(
            !envd.sandbox.full_disk_read
                || (cfg!(windows) && matches!(envd.sandbox.mode, SandboxMode::Restricted)),
            "envd.sandbox.full_disk_read requires Windows restricted mode"
        );
    }
    let mut identities = BTreeSet::new();
    let mut paired = BTreeSet::new();
    for (id, device) in &root.devices {
        ensure!(
            !matches!(
                id.as_str(),
                "default" | "local" | "envd" | "sandbox" | "host" | "desktop"
            ),
            "device {id}: ID is reserved"
        );
        let identity = device.device_id.as_deref().unwrap_or(id);
        ensure!(
            valid_id(identity) && identities.insert(identity),
            "device {id}: invalid or duplicate identity"
        );
        ensure!(
            device.auth.is_some() != device.credential_ref.is_some(),
            "device {id}: expected exactly one authentication configuration"
        );
        if let Some(DeviceAuth::Paired {
            credential_sha256, ..
        }) = &device.auth
        {
            ensure!(
                matches!(device.transport, DeviceTransport::ReverseWs)
                    && valid_sha256(credential_sha256)
                    && paired.insert(credential_sha256),
                "device {id}: invalid paired authentication"
            );
        }
        if let DeviceTransport::Http { url } = &device.transport {
            let url = url::Url::parse(url).context("device HTTP URL")?;
            ensure!(
                url.scheme() == "https"
                    && url.host_str().is_some()
                    && url.username().is_empty()
                    && url.password().is_none()
                    && url.query().is_none()
                    && url.fragment().is_none(),
                "device {id}: expected a credential-free HTTPS endpoint"
            );
        }
    }
    Ok(())
}

pub(crate) fn valid_sha256(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
}

pub(crate) fn valid_browser_bindings(root: &RootConfig, keys: &[String]) -> bool {
    let mut unique = BTreeSet::new();
    keys.len() <= 64
        && keys.iter().all(|key| {
            valid_id(key)
                && unique.insert(key)
                && (matches!(key.as_str(), "host" | "desktop")
                    || root
                        .devices
                        .get(key)
                        .is_some_and(|device| device.transport == DeviceTransport::ReverseWs))
        })
}

#[expect(
    clippy::too_many_lines,
    reason = "validate one typed configuration with all cross-resource references visible"
)]
fn validate(root: &RootConfig) -> Result<()> {
    ensure!(
        (1..=60).contains(&root.tools.execution.foreground_wait_seconds),
        "tools.execution.foreground_wait_seconds must be between 1 and 60"
    );
    validate_automation(root)?;
    for id in root
        .agents
        .keys()
        .chain(root.providers.keys())
        .chain(root.subscription_groups.keys())
        .chain(root.models.keys())
        .chain(root.projects.keys())
        .chain(root.devices.keys())
        .chain(root.mcp.keys())
        .chain(root.content_plugins.iter())
    {
        ensure!(valid_id(id), "invalid resource ID");
    }
    validate_devices(root)?;
    if root.browser.mode == BrowserMode::ExternalCdp {
        ensure!(
            root.browser
                .cdp_url
                .as_deref()
                .and_then(crate::browser::config_url)
                .is_some(),
            "browser.external_cdp requires HTTPS/WSS or an explicit loopback HTTP/WS endpoint"
        );
    }
    let env = |id: &str| -> Result<()> {
        ensure!(
            matches!(id, "default" | "local" | "envd" | "sandbox") || root.devices.contains_key(id),
            "unknown environment profile {id}"
        );
        Ok(())
    };
    let model = |spec: Option<&str>| -> Result<()> {
        if let Some(spec) = spec {
            root.route(spec)?;
        }
        Ok(())
    };
    if let Some(computer) = &root.computer {
        model(computer.model.as_deref()).context("computer.model")?;
        model(computer.compaction_model.as_deref()).context("computer.compaction_model")?;
        ensure!(
            computer.instructions.len() <= 64 * 1024,
            "computer.instructions exceeds 64 KiB"
        );
    }
    let servers = |ids: &[String]| -> Result<()> {
        for id in ids {
            ensure!(root.mcp.contains_key(id), "unknown MCP server {id}");
        }
        Ok(())
    };
    ensure!(
        root.agents.contains_key(&root.defaults.agent),
        "unknown default agent"
    );
    if let Some(id) = &root.defaults.project {
        ensure!(root.projects.contains_key(id), "unknown default project");
    }
    env(&root.defaults.environment_profile)?;
    model(root.defaults.model.as_deref())?;
    model(root.input_prediction.model.as_deref())?;
    model(root.memory.auto_organize.model.as_deref())?;
    ensure!(
        (1..=64).contains(&root.subagents.max_concurrent),
        "subagents.max_concurrent must be 1..=64"
    );
    let allowed = &root.subagents.dynamic.allowed_models;
    ensure!(
        (!root.subagents.dynamic.enabled || !allowed.is_empty())
            && allowed.len() <= 64
            && allowed
                .iter()
                .collect::<std::collections::BTreeSet<_>>()
                .len()
                == allowed.len(),
        "subagents.dynamic.allowed_models must contain at most 64 unique models and cannot be empty when enabled"
    );
    for id in allowed {
        model(Some(id))?;
    }
    ensure!(
        root.memory.auto_organize.instructions.len() <= 65_536,
        "memory organizer instructions exceed 65536 bytes"
    );
    model(root.chat_title_model.as_deref())?;
    ensure!(
        root.chat_title_instructions.len() <= 16 * 1024,
        "chat_title_instructions exceeds 16384 bytes"
    );
    crate::model_controls::validate_layer(&root.defaults.model_controls)
        .context("defaults.model_controls")?;
    model(root.security.shell_review.model.as_deref())?;
    model(root.capabilities.compaction.model.as_deref())?;
    model(root.capabilities.media.understanding_model.as_deref())?;
    if let Some(WebSearchConfig::Searxng { endpoint }) = &root.capabilities.web.search {
        ensure!(
            crate::native_web::http_url(endpoint)
                && endpoint.query().is_none()
                && endpoint.fragment().is_none(),
            "invalid SearXNG endpoint: expected a literal HTTP(S) URL without user info, query or fragment"
        );
    }
    servers(&root.defaults.mcp_servers)?;
    for (id, group) in &root.subscription_groups {
        let mut accounts = BTreeSet::new();
        ensure!(
            (1..=256).contains(&group.accounts.len())
                && group.accounts.iter().all(|member| valid_id(&member.account)
                    && (1..=1000).contains(&member.weight)
                    && accounts.insert(&member.account)),
            "subscription group {id}: expected 1 to 256 unique accounts with weights 1 to 1000"
        );
        ensure!(
            group.cooldown_seconds <= 86_400,
            "subscription group {id}: invalid cooldown"
        );
    }
    for (id, preset) in &root.models {
        let (provider, _, _) = root.route(id)?;
        let provider = &root.providers[provider];
        if let Some(group_id) = &preset.subscription_group {
            let group = root
                .subscription_groups
                .get(group_id)
                .with_context(|| format!("model {id}: unknown subscription group {group_id}"))?;
            ensure!(
                matches!(
                    (provider, group.provider),
                    (ProviderConfig::Codex(_), GroupProvider::Codex)
                        | (ProviderConfig::Grok(_), GroupProvider::Grok)
                ),
                "model {id}: subscription group provider must match the model route"
            );
        }
        validate_preset(id, preset, provider)?;
        crate::model_controls::validate_layer(&preset.model_controls)
            .with_context(|| format!("model {id}: model_controls"))?;
    }
    for (id, project) in &root.projects {
        ensure!(
            (!project.roots.is_empty() || !project.remote_roots.is_empty())
                && project.roots.len() <= 64
                && project.remote_roots.len() <= 64
                && project.roots.iter().all(|root| !root.trim().is_empty())
                && project
                    .name
                    .as_ref()
                    .is_none_or(|name| !name.trim().is_empty() && name.len() <= 512),
            "project {id}: expected roots"
        );
        ensure!(
            valid_browser_bindings(root, project.browsers.as_deref().unwrap_or_default()),
            "project {id}: invalid or duplicate browser binding"
        );
        let aliases = project.mount_aliases();
        ensure!(
            aliases.iter().collect::<BTreeSet<_>>().len() == aliases.len()
                && aliases.iter().all(|alias| valid_id(alias)),
            "project {id}: invalid or duplicate mount alias"
        );
        let mut remote = BTreeSet::new();
        for binding in &project.remote_roots {
            ensure!(
                remote.insert((&binding.device_id, &binding.working_directory)),
                "project {id}: duplicate device root"
            );
            let device = root
                .devices
                .get(&binding.device_id)
                .or_else(|| {
                    root.devices
                        .values()
                        .find(|device| device.device_id.as_ref() == Some(&binding.device_id))
                })
                .with_context(|| format!("project {id}: unknown device"))?;
            ensure!(
                device_directory(&device.mount, &binding.working_directory),
                "project {id}: directory outside device root"
            );
        }
        if let Some(default) = &project.default_environment {
            ensure!(
                project.mount_aliases().contains(default),
                "project {id}: unknown default environment"
            );
        }
        if let Some(agent) = &project.agent {
            ensure!(
                root.agents.contains_key(agent),
                "project {id}: unknown agent"
            );
        }
        if let Some(profile) = &project.environment_profile {
            env(profile)?;
        }
        model(project.model.as_deref())?;
        servers(project.mcp_servers.as_deref().unwrap_or_default())?;
    }
    ensure!(
        root.content_plugins.len() <= 256,
        "too many enabled content plugins"
    );
    for (id, agent) in &root.agents {
        ensure!(
            agent.imported_from.as_deref().is_none_or(|source| matches!(
                source,
                "claude-code" | "cursor" | "codex" | "markdown"
            )),
            "agent {id}: invalid import source"
        );
        ensure!(
            agent
                .import_project
                .as_ref()
                .is_none_or(|project| root.projects.contains_key(project)),
            "agent {id}: unknown import project"
        );
        ensure!(
            agent.import_parent.as_ref().is_none_or(|parent| root
                .agents
                .get(parent)
                .is_some_and(|p| p.imported_from.is_none() && p.runtime() == AgentRuntime::Native)),
            "agent {id}: invalid import parent"
        );
        if agent.import_parent.is_some() {
            ensure!(
                valid_child_id(id),
                "agent {id}: invalid enrolled subagent name"
            );
        }
        ensure!(
            enrolled_child_ids(root, id).len() <= 64,
            "agent {id}: at most 64 enrolled subagents are allowed"
        );
        crate::model_controls::validate_layer(&agent.model_controls)
            .with_context(|| format!("agent {id}: model_controls"))?;
        match agent.runtime() {
            AgentRuntime::Native => {
                ensure!(
                    agent.preset.is_none()
                        && agent.command.is_none()
                        && agent.args.is_none()
                        && agent.env.is_empty()
                        && agent.env_refs.is_empty()
                        && agent.default_options.is_empty()
                        && agent.authenticate.is_none(),
                    "agent {id}: unexpected ACP field"
                );
                model(agent.model.as_deref())?;
            }
            AgentRuntime::Acp => {
                ensure!(
                    agent.model.is_none()
                        && agent.capabilities.as_ref().is_none_or(|patch| *patch
                            == AgentCapabilitiesPatch {
                                inbox: patch.inbox,
                                ..Default::default()
                            })
                        && agent.tools.is_none()
                        && agent.subagents.is_empty()
                        && agent.skill_rules.is_empty()
                        && agent.tool_permissions.is_empty(),
                    "agent {id}: unexpected native field"
                );
                ensure!(
                    agent.command.as_ref().is_some_and(|s| !s.trim().is_empty())
                        || agent
                            .preset
                            .is_some_and(|preset| preset != AcpPreset::Custom),
                    "agent {id}: ACP command or preset required"
                );
            }
        }
        servers(agent.mcp_servers.as_deref().unwrap_or_default())?;
        ensure!(
            agent.subagents.len() <= 64,
            "agent {id}: too many subagents"
        );
        let mut names = BTreeSet::new();
        for child in &agent.subagents {
            ensure!(
                valid_child_id(child) && names.insert(child),
                "agent {id}: invalid or duplicate subagent name {child}"
            );
            ensure!(
                root.agents.contains_key(child),
                "agent {id}: unknown subagent {child}"
            );
        }
    }
    let mut checked = BTreeSet::new();
    while checked.len() < root.agents.len() {
        let old = checked.len();
        for (id, agent) in &root.agents {
            if agent.subagents.iter().all(|child| checked.contains(child)) {
                checked.insert(id.clone());
            }
        }
        ensure!(checked.len() > old, "cyclic subagent references");
    }
    for (id, server) in &root.mcp {
        crate::mcp::validate_transport(server).with_context(|| format!("MCP server {id}"))?;
    }
    Ok(())
}

fn validate_preset(id: &str, preset: &ModelPreset, provider: &ProviderConfig) -> Result<()> {
    ensure!(
        preset.temperature.is_none(),
        "model {id}: temperature is unsupported for unary runs"
    );
    // The SDK Codex adapter uses this identifier in both the body and the routing hint.
    if let Some(tier) = preset.service_tier.as_deref() {
        ensure!(
            matches!(provider, ProviderConfig::Codex(_))
                && !tier.is_empty()
                && tier
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_')),
            "model {id}: service_tier requires a Codex route and a valid tier identifier"
        );
    }
    if let Some(retained) = preset
        .prompt_cache
        .as_ref()
        .and_then(|cache| cache.retained.as_deref())
    {
        let responses = matches!(provider, ProviderConfig::Openai(api)
            | ProviderConfig::OpenaiCompatible(api) | ProviderConfig::Openrouter(api)
            if api.api == Some(OpenAiApiDialect::Responses))
            || matches!(
                provider,
                ProviderConfig::Codex(_) | ProviderConfig::Chatgpt(_)
            );
        ensure!(
            responses
                && matches!(retained, "in_memory" | "24h")
                && preset
                    .capabilities_override
                    .prompt_cache_retentions
                    .as_ref()
                    .is_none_or(|values| values.contains(retained)),
            "model {id}: prompt_cache.retained requires in_memory or 24h on an OpenAI Responses route"
        );
    }
    Ok(())
}

pub(crate) fn finish(mut resolved: ResolvedConfig) -> Result<Config> {
    add_builtins(&mut resolved.root);
    validate(&resolved.root)?;
    let origins = resolved
        .root
        .webui
        .allowed_origins
        .iter()
        .map(|raw| {
            let url = public_url(raw)?;
            ensure!(
                url.origin().ascii_serialization() == *raw,
                "expected an HTTP(S) origin"
            );
            Ok(url)
        })
        .collect::<Result<_>>()?;
    let projects = resolved
        .root
        .projects
        .iter()
        .map(|(id, config)| Project {
            project_id: id.clone(),
            roots: config.roots.clone(),
            name: config.name.clone(),
            environment_bindings: config
                .remote_roots
                .iter()
                .enumerate()
                .map(
                    |(i, binding)| owlagent_protocol::ProjectEnvironmentBinding {
                        device_id: binding.device_id.clone(),
                        working_directory: binding.working_directory.clone(),
                        alias: binding
                            .alias
                            .clone()
                            .unwrap_or_else(|| format!("device_{i}")),
                    },
                )
                .collect(),
            default_mount: config.default_environment.clone(),
            browsers: config.browsers.clone(),
            agent: config.agent.clone(),
            model: config.model.clone(),
            environment_profile: config.environment_profile.clone(),
            mcp_servers: config.mcp_servers.clone(),
        })
        .collect();
    // Validate the rule shape and provider references independently of stored OAuth accounts.
    resolved
        .root
        .pricing
        .overlay(&resolved.root.providers, |_, id| Some(id.to_owned()))?;
    Ok(Config {
        resolved: Arc::new(resolved),
        origins,
        projects,
        status: ConfigStatus::default(),
    })
}

/// Validate the editable configuration tree without publishing a generation or running the server.
///
/// # Errors
/// Returns an error if a source cannot be read or does not satisfy the configuration contract.
pub fn validate_file(path: &Path) -> Result<()> {
    validate_file_at(path, &path.with_file_name("data"))
}

/// Validate editable configuration against the specified daemon data root.
///
/// # Errors
/// Returns an error if a configuration or account registry is unreadable or invalid.
pub fn validate_file_at(path: &Path, data: &Path) -> Result<()> {
    let config = finish(read(path)?)?;
    crate::credentials::validate_groups(data, &config.resolved.root)
}

pub(crate) fn generation(root: &Path, digest: &str) -> Result<Config> {
    ensure!(
        digest.len() == 64 && digest.bytes().all(|b| b.is_ascii_hexdigit()),
        "invalid generation ID"
    );
    let bytes = fs::read(root.join("cas/generations").join(format!("{digest}.json")))?;
    ensure!(
        hex::encode(Sha256::digest(&bytes)) == digest,
        "invalid configuration digest"
    );
    let mut snapshot = finish(serde_json::from_slice(&bytes)?)?;
    snapshot.status.generation = Some(digest.into());
    Ok(snapshot)
}

fn candidate(path: &Path, dir: &Path) -> Result<Config> {
    let mut config = finish(read(path)?)?;
    let data = dir
        .parent()
        .and_then(Path::parent)
        .context("missing data root")?;
    crate::credentials::validate_groups(data, &config.resolved.root)?;
    let bytes = serde_json::to_vec(config.resolved.as_ref())?;
    ensure!(
        serde_json::to_vec(&read(path)?)? == bytes,
        "configuration changed while reading"
    );
    let digest = hex::encode(Sha256::digest(&bytes));
    let file = dir.join(format!("{digest}.json"));
    if file.try_exists()? {
        ensure!(fs::read(file)? == bytes, "corrupt configuration snapshot");
    } else {
        files::publish(&file, &bytes)?;
    }
    config.status.generation = Some(digest);
    Ok(config)
}

async fn refresh(db: &Db, path: &Path, dir: &Path) -> Result<Config> {
    let (path, dir) = (path.to_owned(), dir.to_owned());
    let current = db.current().await?;
    let (next, dir) = tokio::task::spawn_blocking(move || (candidate(&path, &dir), dir)).await?;
    match next {
        Ok(config) => {
            if config.status.generation != current {
                db.accept(config.status.generation.clone().context("missing digest")?)
                    .await?;
            }
            Ok(config)
        }
        Err(error) => {
            let mut config = if let Some(digest) = &current {
                let bytes = fs::read(dir.join(format!("{digest}.json")))?;
                ensure!(
                    hex::encode(Sha256::digest(&bytes)) == *digest,
                    "invalid configuration digest"
                );
                finish(serde_json::from_slice(&bytes)?)?
            } else {
                finish(ResolvedConfig::default())?
            };
            config.status = ConfigStatus {
                generation: current,
                diagnostics: vec![error.to_string()],
            };
            Ok(config)
        }
    }
}

pub async fn start(
    db: Db,
    path: PathBuf,
    root: &Path,
    stop: CancellationToken,
) -> Result<(watch::Receiver<Config>, tokio::task::JoinHandle<()>)> {
    let dir = root.join("cas/generations");
    files::private_dir(&dir)?;
    let parent = path.parent().context("invalid config path")?.to_owned();
    fs::create_dir_all(&parent)?;
    let (tx, mut events) = mpsc::channel(1);
    let source_path = path.clone();
    let base = parent.clone();
    let watcher = notify::recommended_watcher(move |event: notify::Result<notify::Event>| {
        if let Ok(event) = event
            && !event.kind.is_access()
            && event.paths.iter().any(|p| {
                p == &source_path
                    || p == &base.join("AGENTS.md")
                    || DIRS.iter().any(|d| p.starts_with(base.join(d)))
            })
        {
            let _ = tx.try_send(());
        }
    })
    .and_then(|mut watcher| {
        watcher.watch(&parent, RecursiveMode::Recursive)?;
        Ok(watcher)
    });
    // Native watch quotas are shared with editors and other daemons. Keep discovery
    // and config reload available without polling the entire data directory.
    if let Err(error) = &watcher {
        eprintln!("Config watcher unavailable ({error}); checking sources every two seconds");
    }
    let (send, receive) = watch::channel(refresh(&db, &path, &dir).await?);
    let task = tokio::spawn(async move {
        loop {
            tokio::select! {
                biased;
                () = stop.cancelled() => break,
                Some(()) = events.recv(), if watcher.is_ok() => {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                () = tokio::time::sleep(Duration::from_secs(2)), if watcher.is_err() => (),
            }
            match refresh(&db, &path, &dir).await {
                Ok(config) => {
                    send.send_replace(config);
                }
                Err(e) => {
                    send.send_modify(|config| config.status.diagnostics = vec![e.to_string()]);
                }
            }
        }
        drop(watcher);
    });
    Ok((receive, task))
}

#[tokio::test]
async fn invalid_edits_retain_the_persisted_head() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path();
    let file = dir.join("owlagent.yaml");
    fs::write(&file, "webui: {allowed_origins: []}").unwrap();
    fs::create_dir(dir.join("projects")).unwrap();
    fs::write(dir.join("projects/p.yaml"), "roots: [/work]").unwrap();
    let (db, writer) = Db::open(&dir.join("state.db")).unwrap();
    let stop = CancellationToken::new();
    let (mut config, watcher) = start(db.clone(), file.clone(), dir, stop.clone())
        .await
        .unwrap();
    let digest = config.borrow().status.generation.clone().unwrap();
    assert!(dir.join(format!("cas/generations/{digest}.json")).is_file());
    fs::write(&file, "webui: [").unwrap();
    tokio::time::timeout(
        Duration::from_secs(5),
        config.wait_for(|c| !c.status.diagnostics.is_empty()),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(
        config.borrow().status.generation.as_deref(),
        Some(digest.as_str())
    );
    stop.cancel();
    watcher.await.unwrap();
    fs::write(&file, "webui: {allowed_origins: [invalid]}").unwrap();
    let restored = refresh(&db, &file, &dir.join("cas/generations"))
        .await
        .unwrap();
    assert_eq!(restored.status.diagnostics.len(), 1);
    assert_eq!(restored.projects[0].project_id, "p");
    assert_eq!(restored.status.generation, Some(digest));
    drop(db);
    writer.join().await.unwrap();
}

#[test]
fn resolve_inline_and_split_configuration() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let source = root.join("owlagent.yaml");
    fs::write(
        &source,
        r#"
defaults:
  model: astra-fast
providers:
  gateway:
    kind: openai_compatible
    api: responses
    base_url: https://gateway.example.test/v1
    auth: { key_ref: gateway }
  codex: { kind: codex, strategy: round_robin }
models:
  astra-fast: { route: gateway/gpt-6.3-astra, thinking: high }
agents:
  agy: { runtime: acp, preset: antigravity, default_options: { model: gemini-carbon } }
mcp:
  github:
    command: npx
    args: ["-y", "fixture"]
    env_refs: { GITHUB_PERSONAL_ACCESS_TOKEN: { key_ref: github_pat } }
    exposure: lazy
"#,
    )
    .unwrap();
    fs::create_dir(root.join("agents")).unwrap();
    fs::write(
        root.join("agents/read.md"),
        "---\nname: Reader\n---\nRead the workspace.",
    )
    .unwrap();
    fs::create_dir(root.join("mcp")).unwrap();
    fs::write(
        root.join("mcp/multiple.json"),
        r#"{"mcpServers":{"remote":{"url":"https://mcp.example.test"}}}"#,
    )
    .unwrap();
    fs::create_dir(root.join("devices")).unwrap();
    fs::write(root.join("devices/remote.yaml"), "transport: reverse_ws\ncredential_ref: remote\ngeneration: 1\npath_style: posix\nroot: /test\n").unwrap();
    let resolved = finish(read(&source).unwrap()).unwrap();
    let config = &resolved.resolved.root;
    assert_eq!(config.route("astra-fast").unwrap().0, "gateway");
    assert_eq!(
        config.route("openrouter/anthropic/claude").unwrap().1,
        "anthropic/claude"
    );
    assert_eq!(config.agents["agy"].runtime(), AgentRuntime::Acp);
    assert_eq!(config.agents["read"].instructions, "Read the workspace.");
    assert!(config.mcp.contains_key("remote"));
    assert_eq!(config.devices["remote"].mount.root, "/test");
    fs::write(root.join("agents/agy.yaml"), "instructions: duplicate").unwrap();
    assert!(
        read(&source)
            .err()
            .unwrap()
            .to_string()
            .contains("duplicate resource agents/agy")
    );
}

#[test]
fn rejects_invalid_and_secret_configuration() {
    let path = Path::new("owlagent.yaml");
    for source in [
        "models: {}\nmodels: {}\n",
        "defaults: { modem: codex/gpt }",
        "providers: { example: { kind: openai, auth: { token: private } } }",
        "providers: { example: { kind: openai, auth: { env: VAR, key_ref: vault } } }",
        "mcp: { example: { command: fixture, env: { GITHUB_TOKEN: private } } }",
        "mcp: { example: { command: fixture, env_refs: { GITHUB_TOKEN: private } } }",
        "mcp: { example: { url: 'https://user:pass@mcp.example.test/' } }",
        "mcp: { example: { command: fixture, args: [], unrecognized: 1 } }",
    ] {
        assert!(
            text_source("owlagent.yaml", path, source).is_err(),
            "accepted {source}"
        );
    }
    let path = Path::new("remote.yaml");
    assert!(
        text_source(
            "devices/remote.yaml",
            path,
            "transport: reverse_ws\ncredential_ref: remote\ngeneration: 1\nunknown: false\n"
        )
        .is_err()
    );
}

#[cfg(test)]
#[test]
fn validation_rejects_unprojectable_model_presets_without_provider_access() {
    use serde_json::json;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("owlagent.yaml");
    for (preset, rejected) in [
        (
            json!({"route":"openai/gpt-5","temperature":0.8}),
            Some("temperature"),
        ),
        (
            json!({"route":"openai/gpt-5","service_tier":"auto"}),
            Some("service_tier"),
        ),
        (
            json!({"route":"codex/gpt-5","service_tier":"invalid tier"}),
            Some("service_tier"),
        ),
        (json!({"route":"codex/gpt-5","service_tier":"fast"}), None),
        (
            json!({"route":"openrouter/auto","prompt_cache":{"retained":"24h"}}),
            Some("prompt_cache.retained"),
        ),
        (
            json!({"route":"openai/gpt-5","prompt_cache":{"retained":"30d"}}),
            Some("prompt_cache.retained"),
        ),
        (
            json!({"route":"openai/gpt-5","prompt_cache":{"retained":"24h"},
            "capabilities_override":{"prompt_cache_retentions":["in_memory"]}}),
            Some("prompt_cache.retained"),
        ),
        (json!({"route":"codex/gpt-5","service_tier":"auto"}), None),
        (
            json!({"route":"openai/gpt-5","prompt_cache":{"retained":"in_memory"}}),
            None,
        ),
        (
            json!({"route":"openai/gpt-5","prompt_cache":{"retained":"24h"}}),
            None,
        ),
    ] {
        fs::write(&path, json!({"models":{"fixture":preset}}).to_string()).unwrap();
        let result = validate_file(&path);
        if let Some(reason) = rejected {
            let error = result.unwrap_err();
            assert!(format!("{error:#}").contains(reason), "{error:#}");
        } else {
            result.unwrap();
        }
    }
}

#[test]
fn validates_dynamic_allowlist_and_enrolled_child_constraints() -> Result<()> {
    use serde_json::json;
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("owlagent.yaml");
    let check = |config: Value| -> Result<()> {
        fs::write(&path, serde_json::to_vec(&config)?)?;
        validate_file(&path)
    };
    let invalid = |config| check(config).unwrap_err().to_string();
    assert!(invalid(json!({"subagents":{"dynamic":{"enabled":true}}})).contains("allowed_models"));
    check(json!({"subagents":{"dynamic":{"enabled":true,"allowed_models":["codex/gpt-5"]}}}))?;
    for id in ["bad.id".to_owned(), "x".repeat(65)] {
        assert!(
            invalid(
                json!({"agents":{(id):{"imported_from":"claude-code","import_parent":"default"}}})
            )
            .contains("enroll")
        );
    }
    let agents: serde_json::Map<String, Value> = (0..65)
        .map(|n| {
            (
                format!("child-{n}"),
                json!({"imported_from":"claude-code","import_parent":"default"}),
            )
        })
        .collect();
    assert!(invalid(json!({"agents":agents})).contains("64"));
    Ok(())
}
