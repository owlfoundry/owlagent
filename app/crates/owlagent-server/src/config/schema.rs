use owlagent::{
    core::{PricingRuleFamily, PrivateNetworkAccess},
    harness::tools::PermissionMode,
    model::ModelProfileOverride,
};
pub use owlagent_protocol::{AcpOptionValue, AgentRuntime, ModelControls};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    num::{NonZeroU32, NonZeroU64},
};
use url::Url;

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct RootConfig {
    pub defaults: GlobalDefaults,
    pub auto_prompt_cache: AutoPromptCache,
    pub input_prediction: InputPrediction,
    pub auto_chat_title: AutoChatTitle,
    pub chat_title_model: Option<String>,
    pub chat_title_instructions: String,
    pub tools: ToolSettings,
    pub providers: BTreeMap<String, ProviderConfig>,
    pub subscription_groups: BTreeMap<String, SubscriptionGroup>,
    pub models: BTreeMap<String, ModelPreset>,
    pub agents: BTreeMap<String, AgentConfig>,
    pub mcp: BTreeMap<String, McpServerConfig>,
    pub projects: BTreeMap<String, ProjectConfig>,
    pub devices: BTreeMap<String, DeviceConfig>,
    pub capabilities: CapabilitiesConfig,
    pub memory: MemoryConfig,
    pub subagents: SubagentsConfig,
    pub content_plugins: Vec<String>,
    pub security: SecurityConfig,
    pub retention: RetentionConfig,
    pub pricing: PricingConfig,
    pub webui: WebUiConfig,
    pub dictation: DictationConfig,
    pub envd: Option<LocalDeviceConfig>,
    pub browser: BrowserConfig,
    pub computer: Option<ComputerConfig>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct SubagentsConfig {
    pub max_concurrent: usize,
    pub dynamic: DynamicSubagents,
}

impl Default for SubagentsConfig {
    fn default() -> Self {
        Self {
            max_concurrent: 8,
            dynamic: DynamicSubagents::default(),
        }
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct DynamicSubagents {
    pub enabled: bool,
    pub allowed_models: Vec<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct MemoryConfig {
    pub enabled: bool,
    pub auto_organize: MemoryOrganize,
}

impl Default for MemoryConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            auto_organize: MemoryOrganize::default(),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct MemoryOrganize {
    pub enabled: bool,
    pub model: Option<String>,
    pub instructions: String,
}

impl Default for MemoryOrganize {
    fn default() -> Self {
        Self {
            enabled: true,
            model: None,
            instructions: String::new(),
        }
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct InputPrediction {
    pub enabled: bool,
    pub model: Option<String>,
    pub include_workers: bool,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(transparent)]
pub struct AutoChatTitle(pub bool);
impl Default for AutoChatTitle {
    fn default() -> Self {
        Self(true)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ToolSettings {
    pub interaction_timeout_seconds: NonZeroU32,
    pub execution: ToolExecutionSettings,
    pub enable_codeact: bool,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ToolExecutionMode {
    #[default]
    Auto,
    Inline,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ToolExecutionSettings {
    pub mode: ToolExecutionMode,
    pub foreground_wait_seconds: u64,
}

impl Default for ToolExecutionSettings {
    fn default() -> Self {
        Self {
            mode: ToolExecutionMode::Auto,
            foreground_wait_seconds: 5,
        }
    }
}

impl ToolExecutionSettings {
    pub(crate) fn legacy() -> Self {
        Self {
            mode: ToolExecutionMode::Inline,
            ..Self::default()
        }
    }

    pub(crate) fn auto_wait(self) -> Option<std::time::Duration> {
        (self.mode == ToolExecutionMode::Auto)
            .then(|| std::time::Duration::from_secs(self.foreground_wait_seconds))
    }
}

impl Default for ToolSettings {
    fn default() -> Self {
        Self {
            interaction_timeout_seconds: NonZeroU32::new(120).expect("nonzero default"),
            execution: ToolExecutionSettings::default(),
            enable_codeact: true,
        }
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(untagged)]
pub enum AutoPromptCache {
    Enabled(bool),
    Mode(PromptCacheMode),
    Providers(PromptCacheProviders),
}

impl Default for AutoPromptCache {
    fn default() -> Self {
        Self::Enabled(true)
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PromptCacheMode {
    All,
    Off,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(untagged)]
pub enum PromptCacheSwitch {
    Enabled(bool),
    Mode(PromptCacheMode),
}

impl PromptCacheSwitch {
    const fn enabled(self) -> bool {
        matches!(self, Self::Enabled(true) | Self::Mode(PromptCacheMode::All))
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PromptCacheProviders {
    default: PromptCacheSwitch,
    anthropic: Option<PromptCacheSwitch>,
    openai: Option<PromptCacheSwitch>,
}

impl AutoPromptCache {
    pub const fn enabled(self, anthropic: bool) -> bool {
        match self {
            Self::Enabled(enabled) => enabled,
            Self::Mode(mode) => PromptCacheSwitch::Mode(mode).enabled(),
            Self::Providers(config) => match if anthropic {
                config.anthropic
            } else {
                config.openai
            } {
                Some(mode) => mode.enabled(),
                None => config.default.enabled(),
            },
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
#[expect(
    clippy::struct_field_names,
    reason = "public configuration keys include the unit"
)]
pub struct RetentionConfig {
    #[serde(with = "retention_days")]
    pub inactivity_archive_days: Option<NonZeroU32>,
    #[serde(with = "retention_days")]
    pub archived_delete_days: Option<NonZeroU32>,
    #[serde(with = "retention_days")]
    pub subagent_detail_retention_days: Option<NonZeroU32>,
}

impl Default for RetentionConfig {
    fn default() -> Self {
        Self {
            inactivity_archive_days: None,
            archived_delete_days: None,
            subagent_detail_retention_days: NonZeroU32::new(7),
        }
    }
}

mod retention_days {
    use serde::{Deserialize, Deserializer, Serializer, de::Error as _};
    use std::num::NonZeroU32;

    #[expect(
        clippy::ref_option,
        clippy::trivially_copy_pass_by_ref,
        reason = "serde with requires the field by reference"
    )]
    pub fn serialize<S: Serializer>(days: &Option<NonZeroU32>, out: S) -> Result<S::Ok, S::Error> {
        match days {
            Some(days) => out.serialize_u32(days.get()),
            None => out.serialize_str("never"),
        }
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(
        input: D,
    ) -> Result<Option<NonZeroU32>, D::Error> {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Days {
            Count(NonZeroU32),
            Disabled(String),
        }
        match Days::deserialize(input)? {
            Days::Count(n) => Ok(Some(n)),
            Days::Disabled(s) if s == "never" => Ok(None),
            Days::Disabled(_) => Err(D::Error::custom(
                "retention expects positive days or 'never'",
            )),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct GlobalDefaults {
    pub model: Option<String>,
    pub model_controls: ModelControls,
    pub agent: String,
    pub project: Option<String>,
    pub environment_profile: String,
    pub mcp_servers: Vec<String>,
    pub builtin_subagents: Vec<BuiltinSubagent>,
}

impl Default for GlobalDefaults {
    fn default() -> Self {
        Self {
            model: None,
            model_controls: ModelControls::default(),
            agent: "default".into(),
            project: None,
            environment_profile: "default".into(),
            mcp_servers: Vec::new(),
            builtin_subagents: vec![
                BuiltinSubagent::Explorer,
                BuiltinSubagent::Executor,
                BuiltinSubagent::CodeReviewer,
            ],
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum BuiltinSubagent {
    Explorer,
    Executor,
    CodeReviewer,
}

impl BuiltinSubagent {
    pub fn id(self) -> &'static str {
        match self {
            Self::Explorer => "explorer",
            Self::Executor => "executor",
            Self::CodeReviewer => "code-reviewer",
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ProviderConfig {
    Openai(ApiProviderConfig),
    OpenaiCompatible(ApiProviderConfig),
    Anthropic(ApiProviderConfig),
    Google(ApiProviderConfig),
    Openrouter(ApiProviderConfig),
    Codex(SubscriptionPoolConfig),
    Chatgpt(SubscriptionPoolConfig),
    Copilot(SubscriptionPoolConfig),
    Grok(SubscriptionPoolConfig),
    GoogleAiPlan(SubscriptionPoolConfig),
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ApiProviderConfig {
    pub api: Option<OpenAiApiDialect>,
    pub base_url: Option<String>,
    pub auth: Option<SecretRef>,
    pub session_affinity_header: Option<String>,
    pub allow_loopback: bool,
    pub extra_headers: BTreeMap<String, ValueSource>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OpenAiApiDialect {
    Responses,
    ChatCompletions,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(untagged, deny_unknown_fields)]
pub enum SecretRef {
    Env { env: String },
    Key { key_ref: String },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(untagged)]
pub enum ValueSource {
    Literal(String),
    Secret(SecretRef),
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct SubscriptionPoolConfig {
    pub accounts: Vec<String>,
    pub strategy: PoolStrategy,
    pub cooldown_seconds: u64,
}

impl Default for SubscriptionPoolConfig {
    fn default() -> Self {
        Self {
            accounts: Vec::new(),
            strategy: PoolStrategy::Ordered,
            cooldown_seconds: 60,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PoolStrategy {
    #[default]
    Ordered,
    RoundRobin,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GroupProvider {
    Codex,
    Grok,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GroupStrategy {
    #[default]
    Ordered,
    Weighted,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WeightedAccount {
    pub account: String,
    pub weight: u16,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SubscriptionGroup {
    pub name: Option<String>,
    pub provider: GroupProvider,
    #[serde(default)]
    pub strategy: GroupStrategy,
    pub accounts: Vec<WeightedAccount>,
    #[serde(default)]
    pub allow_credits: bool,
    #[serde(default = "group_cooldown")]
    pub cooldown_seconds: u64,
}

fn group_cooldown() -> u64 {
    60
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ModelPreset {
    pub route: String,
    pub subscription_group: Option<String>,
    pub display_name: Option<String>,
    pub description: Option<String>,
    pub thinking: Option<String>,
    pub service_tier: Option<String>,
    #[serde(default)]
    pub model_controls: ModelControls,
    pub temperature: Option<f64>,
    pub max_output_tokens: Option<u64>,
    pub context_window: Option<u64>,
    pub prompt_cache: Option<PromptCacheSetting>,
    #[serde(default)]
    pub capabilities_override: ModelProfileOverride,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PromptCacheSetting {
    pub retained: Option<String>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct AgentConfig {
    pub name: Option<String>,
    pub imported_from: Option<String>,
    pub import_project: Option<String>,
    pub import_parent: Option<String>,
    pub description: Option<String>,
    pub runtime: Option<AgentRuntime>,
    pub instructions: String,
    pub model: Option<String>,
    pub model_controls: ModelControls,
    pub capabilities: Option<AgentCapabilitiesPatch>,
    pub tools: Option<Vec<String>>,
    pub subagents: Vec<String>,
    pub skill_rules: Vec<SkillRuleConfig>,
    pub tool_permissions: BTreeMap<String, PermissionModeConfig>,
    pub preset: Option<AcpPreset>,
    pub command: Option<String>,
    pub args: Option<Vec<String>>,
    pub env: BTreeMap<String, String>,
    pub env_refs: BTreeMap<String, SecretRef>,
    pub default_options: BTreeMap<String, AcpOptionValue>,
    pub authenticate: Option<String>,
    pub mcp_servers: Option<Vec<String>>,
    pub private_network_access: Option<PrivateNetworkAccess>,
}

impl AgentConfig {
    pub fn runtime(&self) -> AgentRuntime {
        self.runtime
            .unwrap_or(if self.preset.is_some() || self.command.is_some() {
                AgentRuntime::Acp
            } else {
                AgentRuntime::Native
            })
    }
}

pub use owlagent_protocol::AcpPreset;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SkillRuleConfig {
    pub pattern: String,
    pub enabled: bool,
}

#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PermissionModeConfig {
    #[default]
    Inherit,
    Allow,
    Deny,
    Ask,
    Review,
}

impl From<PermissionModeConfig> for PermissionMode {
    fn from(value: PermissionModeConfig) -> Self {
        match value {
            PermissionModeConfig::Inherit => Self::Inherit,
            PermissionModeConfig::Allow => Self::Allow,
            PermissionModeConfig::Deny => Self::Deny,
            PermissionModeConfig::Ask => Self::Ask,
            PermissionModeConfig::Review => Self::Review,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct McpServerConfig {
    pub name: Option<String>,
    pub description: Option<String>,
    pub command: Option<String>,
    pub args: Vec<String>,
    pub cwd: Option<String>,
    pub env: BTreeMap<String, String>,
    pub env_refs: BTreeMap<String, SecretRef>,
    pub url: Option<String>,
    pub headers: BTreeMap<String, String>,
    pub header_refs: BTreeMap<String, SecretRef>,
    pub oauth: Option<McpOAuthConfig>,
    pub init_timeout_secs: Option<u64>,
    pub protocol: McpProtocolMode,
    pub exposure: McpExposure,
    pub codeact: McpCodeActMode,
    pub on_error: McpErrorPolicy,
    pub tool_prefix: Option<String>,
    pub tools: Option<Vec<String>>,
    pub respect_annotations: bool,
    pub default_permission: PermissionModeConfig,
    pub tool_permissions: BTreeMap<String, PermissionModeConfig>,
    pub task_release_after_secs: Option<u64>,
}

impl Default for McpServerConfig {
    fn default() -> Self {
        Self {
            name: None,
            description: None,
            command: None,
            args: Vec::new(),
            cwd: None,
            env: BTreeMap::new(),
            env_refs: BTreeMap::new(),
            url: None,
            headers: BTreeMap::new(),
            header_refs: BTreeMap::new(),
            oauth: None,
            init_timeout_secs: None,
            protocol: McpProtocolMode::Auto,
            exposure: McpExposure::Eager,
            codeact: McpCodeActMode::Deny,
            on_error: McpErrorPolicy::Skip,
            tool_prefix: None,
            tools: None,
            respect_annotations: false,
            default_permission: PermissionModeConfig::Inherit,
            tool_permissions: BTreeMap::new(),
            task_release_after_secs: Some(15),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct McpOAuthConfig {
    pub scope: Option<String>,
}

#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize)]
pub enum McpProtocolMode {
    #[default]
    #[serde(rename = "auto")]
    Auto,
    #[serde(rename = "2026-07-28")]
    Current,
    #[serde(rename = "2025-11-25")]
    November2025,
    #[serde(rename = "2025-06-18")]
    June2025,
    #[serde(rename = "2025-03-26")]
    March2025,
}

#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum McpExposure {
    #[default]
    Eager,
    Lazy,
}

#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum McpCodeActMode {
    #[default]
    Deny,
    Inline,
}

#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum McpErrorPolicy {
    #[default]
    Skip,
    Fail,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ProjectConfig {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(
        rename = "environment_bindings",
        alias = "remote_roots",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub remote_roots: Vec<ProjectRemoteRoot>,
    #[serde(
        rename = "default_mount",
        alias = "default_environment",
        skip_serializing_if = "Option::is_none"
    )]
    pub default_environment: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub browsers: Option<Vec<String>>,
    pub roots: Vec<String>,
    pub agent: Option<String>,
    pub model: Option<String>,
    pub environment_profile: Option<String>,
    pub mcp_servers: Option<Vec<String>>,
}

impl ProjectConfig {
    pub fn mount_aliases(&self) -> Vec<String> {
        let local = (0..self.roots.len()).map(|i| {
            if i == 0 {
                "workspace".into()
            } else {
                format!("workspace_{i}")
            }
        });
        let remote = self.remote_roots.iter().enumerate().map(|(i, binding)| {
            binding
                .alias
                .clone()
                .unwrap_or_else(|| format!("device_{i}"))
        });
        local.chain(remote).collect()
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProjectRemoteRoot {
    pub device_id: String,
    pub working_directory: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub alias: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ceiling: Option<std::collections::BTreeSet<owlagent::harness::environment::Action>>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeviceConfig {
    pub name: Option<String>,
    pub transport: DeviceTransport,
    pub device_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub credential_ref: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub auth: Option<DeviceAuth>,
    pub generation: Option<NonZeroU64>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub full_control: bool,
    #[serde(flatten)]
    pub mount: DeviceMountConfig,
}

impl DeviceConfig {
    pub fn revoked(&self) -> bool {
        matches!(
            self.auth,
            Some(
                DeviceAuth::Paired { revoked: true, .. }
                    | DeviceAuth::CredentialRef { revoked: true, .. }
            )
        )
    }

    pub fn key_ref(&self) -> Option<&str> {
        match &self.auth {
            Some(DeviceAuth::CredentialRef { credential_ref, .. }) => Some(credential_ref),
            Some(DeviceAuth::Paired { .. }) => None,
            None => self.credential_ref.as_deref(),
        }
    }

    pub fn matches_identity(
        &self,
        profile: &str,
        identity: &owlagent::envd_client::session::DeviceIdentity,
    ) -> bool {
        self.device_id.as_deref().unwrap_or(profile) == identity.id
            && self
                .generation
                .is_none_or(|expected| expected == identity.generation)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeviceTransport {
    ReverseWs,
    Http { url: String },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum DeviceAuth {
    Paired {
        credential_sha256: String,
        #[serde(default)]
        revoked: bool,
    },
    CredentialRef {
        credential_ref: String,
        #[serde(default)]
        revoked: bool,
    },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LocalDeviceConfig {
    pub binary: Option<String>,
    pub args: Option<Vec<String>>,
    #[serde(default)]
    pub computer_use: bool,
    #[serde(default = "monitor_interval")]
    pub monitoring_interval_seconds: u8,
    #[serde(default)]
    pub sandbox: SandboxConfig,
    #[serde(flatten)]
    pub mount: DeviceMountConfig,
}

pub const fn monitor_interval() -> u8 {
    60
}

#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SandboxMode {
    #[default]
    Restricted,
    Filesystem,
    Disabled,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct SandboxConfig {
    pub mode: SandboxMode,
    pub full_disk_read: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct DeviceMountConfig {
    pub configuration: serde_json::Value,
    pub path_style: Option<RemotePathStyle>,
    pub root: String,
    pub shell_profile: Option<String>,
}

impl Default for DeviceMountConfig {
    fn default() -> Self {
        Self {
            configuration: serde_json::json!({"commands":false}),
            path_style: None,
            root: String::new(),
            shell_profile: None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RemotePathStyle {
    Posix,
    Windows,
}

impl RemotePathStyle {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Posix => "posix",
            Self::Windows => "windows",
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ComputerConfig {
    pub enabled: bool,
    pub model: Option<String>,
    pub compaction_model: Option<String>,
    pub default_mode: ComputerMode,
    pub files_enabled: bool,
    pub shell_enabled: bool,
    pub instructions: String,
}

impl Default for ComputerConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            model: None,
            compaction_model: None,
            default_mode: ComputerMode::Guide,
            files_enabled: true,
            shell_enabled: true,
            instructions: String::new(),
        }
    }
}

#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ComputerMode {
    #[default]
    Guide,
    Control,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BrowserMode {
    #[default]
    Auto,
    Disabled,
    ExternalCdp,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct BrowserConfig {
    pub mode: BrowserMode,
    pub executable: Option<String>,
    pub headless: bool,
    pub no_sandbox: bool,
    pub cdp_url: Option<String>,
    pub auth: Option<String>,
}

impl Default for BrowserConfig {
    fn default() -> Self {
        Self {
            mode: BrowserMode::Auto,
            executable: None,
            headless: true,
            no_sandbox: false,
            cdp_url: None,
            auth: None,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "each flag is an independent configuration switch"
)]
pub struct CapabilitiesConfig {
    pub working_state: bool,
    pub handoff: bool,
    pub compaction: CompactionConfig,
    pub runtime_context: bool,
    pub file_context: bool,
    pub workspace_outline: bool,
    pub skills: bool,
    pub file_memory: bool,
    pub record_memory: Option<RecordMemoryConfig>,
    pub web: WebConfig,
    pub media: MediaConfig,
    pub codeact: bool,
    pub documents: bool,
    pub user_interaction: bool,
    pub inbox: bool,
    pub detect_loops: bool,
}

impl Default for CapabilitiesConfig {
    fn default() -> Self {
        Self {
            working_state: true,
            handoff: true,
            compaction: CompactionConfig::default(),
            runtime_context: true,
            file_context: true,
            workspace_outline: true,
            skills: true,
            file_memory: true,
            record_memory: None,
            web: WebConfig::default(),
            media: MediaConfig::default(),
            codeact: true,
            documents: true,
            user_interaction: true,
            inbox: true,
            detect_loops: true,
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct AgentCapabilitiesPatch {
    pub working_state: Option<bool>,
    pub handoff: Option<bool>,
    pub compaction: Option<bool>,
    pub runtime_context: Option<bool>,
    pub file_context: Option<bool>,
    pub workspace_outline: Option<bool>,
    pub skills: Option<bool>,
    pub file_memory: Option<bool>,
    pub record_memory: Option<bool>,
    pub web: Option<bool>,
    pub media: Option<bool>,
    pub codeact: Option<bool>,
    pub documents: Option<bool>,
    pub user_interaction: Option<bool>,
    pub inbox: Option<bool>,
    pub detect_loops: Option<bool>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct CompactionConfig {
    pub enabled: bool,
    pub background: bool,
    pub model: Option<String>,
}

impl Default for CompactionConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            background: true,
            model: None,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RecordMemoryConfig {
    pub endpoint: String,
    pub auth: SecretRef,
    #[serde(default)]
    pub backend: Mem0BackendConfig,
}

#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Mem0BackendConfig {
    #[default]
    Platform,
    Oss,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct WebConfig {
    pub enabled: bool,
    pub search: Option<WebSearchConfig>,
}
impl Default for WebConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            search: None,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "provider", rename_all = "snake_case", deny_unknown_fields)]
pub enum WebSearchConfig {
    Tavily { auth: SecretRef },
    Brave { auth: SecretRef },
    Exa { auth: SecretRef },
    Searxng { endpoint: Url },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct MediaConfig {
    pub enabled: bool,
    pub understanding_model: Option<String>,
}
impl Default for MediaConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            understanding_model: None,
        }
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct SecurityConfig {
    pub shell_review: ShellReviewConfig,
}
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ShellReviewConfig {
    pub enabled: bool,
    pub model: Option<String>,
    pub threshold: Option<ReviewThreshold>,
}
#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReviewThreshold {
    Low,
    Medium,
    High,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct PricingConfig {
    pub auto_refresh: bool,
    pub overrides: BTreeMap<String, Vec<PricingRuleFamily>>,
}
impl Default for PricingConfig {
    fn default() -> Self {
        Self {
            auto_refresh: true,
            overrides: BTreeMap::new(),
        }
    }
}
impl PricingConfig {
    pub fn overlay(
        &self,
        providers: &BTreeMap<String, ProviderConfig>,
        subject: impl Fn(&str, &str) -> Option<String>,
    ) -> anyhow::Result<owlagent::prices::PriceOverlay> {
        use anyhow::{Context as _, ensure};
        use owlagent::prices::{PriceKey, PriceOverlay};
        let mut cards: BTreeMap<_, Vec<PricingRuleFamily>> = BTreeMap::new();
        for (route, rules) in &self.overrides {
            let (id, model) = route
                .split_once('/')
                .context("expected pricing provider/model key")?;
            let provider = providers
                .get(id)
                .with_context(|| format!("unknown pricing provider {id}"))?;
            let (adapter, origins) =
                crate::credentials::pricing_route(id, model, provider, &subject);
            let model = if matches!(provider, ProviderConfig::GoogleAiPlan(_))
                && model == "gemini-flash-lite-latest"
            {
                "gemini-3.5-flash-lite"
            } else {
                model
            };
            if rules.is_empty() {
                cards.entry((adapter, model)).or_default();
            }
            for mut rule in rules.iter().cloned() {
                ensure!(
                    rule.matcher
                        .provider
                        .as_deref()
                        .is_none_or(|p| p == id || p == adapter)
                        && rule.matcher.model.as_deref().is_none_or(|m| m == model),
                    "pricing rule does not match {route}"
                );
                rule.matcher.provider = Some(adapter.into());
                rule.matcher.model = Some(model.into());
                if let Some(origins) = &origins
                    && rule.matcher.route.is_none()
                {
                    for origin in origins {
                        let mut scoped = rule.clone();
                        scoped.matcher.route = Some(origin.clone());
                        cards.entry((adapter, model)).or_default().push(scoped);
                    }
                } else {
                    cards.entry((adapter, model)).or_default().push(rule);
                }
            }
        }
        let mut overlay = PriceOverlay::default();
        for ((adapter, model), rules) in cards {
            overlay.set(PriceKey::new(adapter, model), rules)?;
        }
        Ok(overlay)
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct WebUiConfig {
    pub allowed_origins: Vec<String>,
    pub theme: Option<String>,
    pub plugins: WebPluginConfig,
    pub mcp_apps: McpAppsConfig,
    pub schedules: SchedulesConfig,
    pub bot: BotConfig,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct WebPluginConfig {
    pub enabled: Option<std::collections::BTreeSet<String>>,
    pub disabled: std::collections::BTreeSet<String>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct McpAppsConfig {
    pub enabled: bool,
    pub servers: std::collections::BTreeSet<String>,
    pub sandbox: McpSandboxConfig,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct McpSandboxConfig {
    pub bind: std::net::IpAddr,
    pub port: u16,
    pub public_url: Option<String>,
}
impl Default for McpSandboxConfig {
    fn default() -> Self {
        Self {
            bind: std::net::Ipv4Addr::LOCALHOST.into(),
            port: 0,
            public_url: None,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct SchedulesConfig {
    pub retention_limit: u16,
}

impl Default for SchedulesConfig {
    fn default() -> Self {
        Self {
            retention_limit: 20,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct BotConfig {
    pub enabled: bool,
    pub agent: Option<String>,
    pub model: Option<String>,
    pub files_enabled: Option<bool>,
    pub shell_enabled: Option<bool>,
    pub computer_enabled: Option<bool>,
    pub instructions: String,
    pub heartbeat_enabled: bool,
    pub interval_seconds: u32,
    #[serde(alias = "connector_interval_seconds")]
    pub inbox_interval_seconds: u32,
}

impl Default for BotConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            agent: None,
            model: None,
            files_enabled: None,
            shell_enabled: None,
            computer_enabled: None,
            instructions: String::new(),
            heartbeat_enabled: true,
            interval_seconds: 3600,
            inbox_interval_seconds: 60,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DictationBackend {
    #[default]
    Auto,
    Model,
    Codex,
    OpenaiTranscribe,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct DictationConfig {
    pub backend: DictationBackend,
    pub model: Option<String>,
    pub cleanup_model: Option<String>,
    pub context_words: usize,
}

impl Default for DictationConfig {
    fn default() -> Self {
        Self {
            backend: DictationBackend::Auto,
            model: None,
            cleanup_model: None,
            context_words: 2000,
        }
    }
}

#[test]
fn prompt_cache_config_accepts_only_defined_switches_and_provider_overrides() {
    for (input, anthropic, openai) in [
        ("{}", true, true),
        (r#"{"auto_prompt_cache":"off"}"#, false, false),
        (r#"{"auto_prompt_cache":true}"#, true, true),
        (
            r#"{"auto_prompt_cache":{"default":"off","anthropic":"all"}}"#,
            true,
            false,
        ),
        (
            r#"{"auto_prompt_cache":{"default":true,"openai":false}}"#,
            true,
            false,
        ),
    ] {
        let config: RootConfig = serde_json::from_str(input).unwrap();
        assert_eq!(config.auto_prompt_cache.enabled(true), anthropic);
        assert_eq!(config.auto_prompt_cache.enabled(false), openai);
    }
    for value in [
        r#""on""#,
        "null",
        "3600",
        r#"{"default":true,"google":"all"}"#,
    ] {
        assert!(serde_json::from_str::<AutoPromptCache>(value).is_err());
    }
}
