use std::collections::{BTreeMap, BTreeSet};
use std::{
    fmt,
    sync::{Arc, OnceLock},
};

use owlagent_core::{
    BytesValue, CanonicalHistory, Content, ErrorKind, MediaSource, Message, ModelResponse,
    PartRange, ProviderOrigin, ReasoningTextKind, RequestPart, ResponseId, ResponsePart,
    SafeFailure,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::{
    LocatorTarget, MediaTarget, ModelProfile, ModelRoute, PartTarget, Rejection, Support,
    Transport, failure,
};

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Strictness {
    #[default]
    Auto,
    Required,
    Off,
}

impl Strictness {
    pub(crate) const fn enabled(self, capability: Support) -> bool {
        match self {
            Self::Auto => matches!(capability, Support::Yes),
            Self::Required => true,
            Self::Off => false,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum ToolDefinition {
    Function {
        name: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        description: Option<String>,
        input_schema: Value,
        strict: Strictness,
        #[serde(default)]
        defer_loading: bool,
    },
    Native {
        name: String,
        kind: String,
        options: Value,
    },
}

impl ToolDefinition {
    #[must_use]
    pub fn name(&self) -> &str {
        match self {
            Self::Function { name, .. } | Self::Native { name, .. } => name,
        }
    }

    #[must_use]
    pub const fn input_schema(&self) -> Option<&Value> {
        match self {
            Self::Function { input_schema, .. } => Some(input_schema),
            Self::Native { .. } => None,
        }
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize)]
pub enum OutputRequirement {
    #[default]
    Text,
    /// `None` requests the native JSON-object mode; `Some` requests JSON Schema.
    Native {
        schema: Option<Value>,
    },
    Prompted {
        schema: Value,
    },
    OutputTool {
        declarations: Vec<ToolDefinition>,
        forced_choice: Option<String>,
    },
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize)]
pub enum InstructionStability {
    Static,
    AppendOnChange,
    Dynamic,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct TransientInstruction {
    pub role: Option<String>,
    pub content: Vec<Content>,
    pub stability: InstructionStability,
}

impl TransientInstruction {
    #[must_use]
    pub fn text(text: impl Into<String>) -> Self {
        Self {
            role: None,
            content: vec![Content::Text(text.into())],
            stability: InstructionStability::Static,
        }
    }

    #[must_use]
    pub fn dynamic(text: impl Into<String>) -> Self {
        Self::text(text).with_stability(InstructionStability::Dynamic)
    }

    #[must_use]
    pub fn with_role(mut self, role: impl Into<String>) -> Self {
        self.role = Some(role.into());
        self
    }

    #[must_use]
    pub const fn with_stability(mut self, stability: InstructionStability) -> Self {
        self.stability = stability;
        self
    }
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize)]
pub enum CacheTtl {
    FiveMinutes,
    OneHour,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize)]
pub struct PromptCacheConfig {
    pub tools: Option<CacheTtl>,
    pub system: Option<CacheTtl>,
    pub messages: Option<CacheTtl>,
}

impl PromptCacheConfig {
    pub const OFF: Self = Self {
        tools: None,
        system: None,
        messages: None,
    };

    #[must_use]
    pub const fn all(ttl: CacheTtl) -> Self {
        Self {
            tools: Some(ttl),
            system: Some(ttl),
            messages: Some(ttl),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
pub enum PromptCacheRetention {
    InMemory,
    Hours24,
}

impl PromptCacheRetention {
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::InMemory => "in_memory",
            Self::Hours24 => "24h",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
pub enum Deferral {
    Standalone,
    WithToolSearch,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
pub enum ToolSearch {
    Native,
    Client,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
pub enum ToolAddition {
    ByReference,
    WithDefinitions,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub enum ToolChoice {
    Auto,
    None,
    Required,
    Named(String),
}

/// Responses execution mode, independent of reasoning effort.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReasoningMode {
    Standard,
    Pro,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize)]
pub struct RequestSettings {
    pub transport: Option<Transport>,
    pub input_tokens: Option<u64>,
    /// Sampling temperature for Gemini Live (0 through 2).
    pub temperature: Option<serde_json::Number>,
    /// Subscription Responses tier. The native setting takes precedence over the unified value.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub openai_service_tier: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub service_tier: Option<String>,
    pub max_output_tokens: Option<u64>,
    pub anthropic_cache: Option<PromptCacheConfig>,
    pub parallel_tools: Option<bool>,
    pub tool_choice: Option<ToolChoice>,
    pub deferral: Option<Deferral>,
    pub search: Option<ToolSearch>,
    pub addition: Option<ToolAddition>,
    pub schema_dialect: Option<String>,
    pub reasoning: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reasoning_mode: Option<ReasoningMode>,
    pub thinking: Option<String>,
    pub predecessor: Option<String>,
    pub prompt_cache_key: Option<String>,
    pub prompt_cache_retention: Option<PromptCacheRetention>,
    pub conversation: Option<String>,
    pub duplex: bool,
}

/// Header defaults and permissions under the owning Host/route binding.
#[derive(Clone, Default)]
pub struct HeaderPolicy {
    pub defaults: BTreeMap<String, String>,
    pub allowlisted: BTreeSet<String>,
    pub protected: BTreeSet<String>,
}

/// Exact provenance of reusable response locators and original indices of required replay parts.
#[derive(Clone, Debug, Default)]
pub struct ReplayRequirements {
    pub response_origins: BTreeMap<ResponseId, ProviderOrigin>,
    pub required_parts: BTreeMap<ResponseId, BTreeSet<u32>>,
}

/// An instruction overlay can be evicted only when explicitly marked stale and replaceable.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct InstructionOverlay {
    pub stale: bool,
    pub replaceable: bool,
    pub priority: i32,
}

/// Host authorization for a provider-owned file on a concrete serving route.
pub type ProviderFileAuthorizer = dyn Fn(&ModelRoute, &str, &str) -> bool + Send + Sync;

#[derive(Clone, Default)]
pub struct ProjectionOptions {
    /// Current read-only authority. Absent authority denies all provider file uses.
    pub provider_file_authorizer: Option<Arc<ProviderFileAuthorizer>>,
    pub requested_id: String,
    pub instructions: Vec<TransientInstruction>,
    /// Keys are indices in `instructions`. Unmarked instructions are required.
    pub overlays: BTreeMap<usize, InstructionOverlay>,
    /// Exact canonical request media positions for which a text notice is authorized.
    pub lossy_media: BTreeSet<MediaTarget>,
    pub requires_predecessor: bool,
    pub tools: Vec<ToolDefinition>,
    pub output: OutputRequirement,
    pub settings: RequestSettings,
    pub replay: ReplayRequirements,
    pub header_policy: HeaderPolicy,
    pub request_headers: BTreeMap<String, String>,
}

/// Detached, route-bound Model input, readable by the adapter and constructed by `prepare`.
#[derive(Clone, Eq, PartialEq)]
pub struct PreparedModelRequest(Arc<Prepared>);

#[derive(Clone, Eq, PartialEq)]
struct Prepared {
    profile: ModelProfile,
    requested_id: String,
    history: Arc<CanonicalHistory>,
    instructions: Vec<TransientInstruction>,
    history_instruction_role: Option<&'static str>,
    tools: Vec<ToolDefinition>,
    output: OutputRequirement,
    settings: RequestSettings,
    headers: BTreeMap<String, String>,
    protected_headers: BTreeSet<String>,
    overlays: BTreeMap<usize, InstructionOverlay>,
    required_parts: BTreeSet<PartTarget>,
    lossy_media: BTreeSet<MediaTarget>,
    requires_predecessor: bool,
    suppress_retained_prefix: bool,
    overlay_trim_origin: Option<PreparedModelRequest>,
    canonical: CanonicalDigestSource,
}

/// Versioned identity of the projection authorized for one suspended generation.
#[derive(Clone, Debug, Eq, PartialEq, serde::Deserialize, Serialize)]
pub(crate) enum ContinuationProjection {
    #[serde(rename = "V1")]
    Digest([u8; 32]),
}

impl fmt::Debug for PreparedModelRequest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PreparedModelRequest")
            .field("profile", &self.profile())
            .field("requested_id", &self.requested_id())
            .field("message_count", &self.history().messages.len())
            .field("tool_count", &self.tools().len())
            .finish_non_exhaustive()
    }
}

macro_rules! request_accessors {
    ($($name:ident: $ty:ty),+ $(,)?) => { $(
        #[must_use] pub fn $name(&self) -> &$ty { &self.0.$name }
    )+ };
}

impl PreparedModelRequest {
    request_accessors! {
        profile: ModelProfile, requested_id: str, history: CanonicalHistory,
        instructions: [TransientInstruction], tools: [ToolDefinition], output: OutputRequirement,
        settings: RequestSettings, headers: BTreeMap<String, String>,
        overlays: BTreeMap<usize, InstructionOverlay>, required_parts: BTreeSet<PartTarget>,
        lossy_media: BTreeSet<MediaTarget>,
    }

    #[must_use]
    pub fn requires_predecessor(&self) -> bool {
        self.0.requires_predecessor
    }

    pub(crate) fn history_instruction_role(&self) -> Option<&'static str> {
        self.0.history_instruction_role
    }

    pub(crate) fn canonical_digests(&self, through: usize) -> Result<&[[u8; 32]], SafeFailure> {
        if through == 0 {
            return Ok(&[]);
        }
        self.0
            .canonical
            .digests()
            .map_err(Clone::clone)?
            .get(..through)
            .ok_or_else(|| projection_failure("provider_prefix_unavailable"))
    }

    pub(crate) fn suppress_retained_prefix(&self) -> bool {
        self.0.suppress_retained_prefix
    }

    pub(crate) fn overlay_trim_origin(&self) -> Option<&Self> {
        self.0.overlay_trim_origin.as_ref()
    }

    pub(crate) fn without_overlays(
        &self,
        order: impl Iterator<Item = usize>,
        removed: &BTreeSet<usize>,
    ) -> Self {
        let mut next = (*self.0).clone();
        next.instructions.clear();
        next.overlays.clear();
        next.suppress_retained_prefix = true;
        next.overlay_trim_origin = Some(self.clone());
        for index in order.filter(|index| !removed.contains(index)) {
            if let Some(overlay) = self.overlays().get(&index) {
                next.overlays.insert(next.instructions.len(), *overlay);
            }
            next.instructions.push(self.instructions()[index].clone());
        }
        Self(Arc::new(next))
    }

    pub(crate) fn exact_repair(&self, rejection: Rejection) -> Option<Self> {
        let mut next = (*self.0).clone();
        match rejection {
            Rejection::InvalidLocator {
                target: LocatorTarget::Predecessor,
            } => {
                if next.requires_predecessor {
                    return None;
                }
                if next.settings.predecessor.take().is_none() && next.suppress_retained_prefix {
                    return None;
                }
            }
            Rejection::InvalidLocator {
                target: LocatorTarget::Conversation,
            } => {
                next.settings.conversation.take()?;
            }
            Rejection::InvalidLocator {
                target: LocatorTarget::Response { message },
            } => {
                let Message::Response(response) =
                    Arc::make_mut(&mut next.history).messages.get_mut(message)?
                else {
                    return None;
                };
                response.provider_response_id.take()?;
            }
            Rejection::InvalidLocator {
                target: LocatorTarget::Part(target),
            }
            | Rejection::StaleReasoning { target }
            | Rejection::InvalidThinking { target } => repair_group(&mut next, target, rejection)?,
            Rejection::InlineMedia { target } => {
                if !next.lossy_media.contains(&target) {
                    return None;
                }
                let media = media_content(Arc::make_mut(&mut next.history), target)?;
                if !inline_media(media) {
                    return None;
                }
                *media = Content::Text("[inline media omitted]".into());
            }
            Rejection::Availability | Rejection::InputCount { .. } => return None,
        }
        next.suppress_retained_prefix = true;
        next.overlay_trim_origin = None;
        Some(Self(Arc::new(next)))
    }

    pub(crate) fn continuation_projection(
        &self,
        transport: Transport,
    ) -> Result<ContinuationProjection, SafeFailure> {
        #[derive(Serialize)]
        struct Projection<'a> {
            profile: &'a ModelProfile,
            requested_id: &'a str,
            history: &'a CanonicalHistory,
            instructions: &'a [TransientInstruction],
            tools: &'a [ToolDefinition],
            output: &'a OutputRequirement,
            settings: RequestSettings,
            transport: Transport,
            headers: BTreeMap<&'a str, &'a str>,
        }

        // Only the provider predecessor advances; protected transport headers are Host-bound.
        let mut settings = self.settings().clone();
        settings.predecessor = None;
        let projection = Projection {
            profile: self.profile(),
            requested_id: self.requested_id(),
            history: self.history(),
            instructions: self.instructions(),
            tools: self.tools(),
            output: self.output(),
            settings,
            transport,
            headers: self
                .headers()
                .iter()
                .filter(|(name, _)| !self.0.protected_headers.contains(*name))
                .map(|(name, value)| (name.as_str(), value.as_str()))
                .collect(),
        };
        let mut digest = Sha256::new();
        digest.update(b"owlagent:model-continuation:v1\0");
        serde_json::to_writer(ProjectionDigest(&mut digest), &projection)
            .map_err(|_| projection_failure("invalid_continuation_projection"))?;
        Ok(ContinuationProjection::Digest(digest.finalize().into()))
    }
}

pub(crate) fn projection_digest(
    domain: &[u8],
    value: &impl Serialize,
) -> Result<[u8; 32], SafeFailure> {
    let mut digest = Sha256::new();
    digest.update(domain);
    serde_json::to_writer(ProjectionDigest(&mut digest), value)
        .map_err(|_| projection_failure("invalid_projection_digest"))?;
    Ok(digest.finalize().into())
}

// Preserve the preprojection identity without hashing it until a Responses prefix
// actually needs it. Unchanged messages share the original prepared allocation.
#[derive(Clone)]
struct CanonicalDigestSource(Arc<CanonicalDigestInput>);

struct CanonicalDigestInput {
    projected: Arc<CanonicalHistory>,
    originals: BTreeMap<usize, Message>,
    digests: OnceLock<Result<Vec<[u8; 32]>, SafeFailure>>,
}

impl PartialEq for CanonicalDigestSource {
    fn eq(&self, other: &Self) -> bool {
        if Arc::ptr_eq(&self.0, &other.0) {
            return true;
        }
        // Structural JSON equality merges signed zero; reuse requires serialized identity.
        matches!((self.digests(), other.digests()), (Ok(left), Ok(right)) if left == right)
    }
}

impl Eq for CanonicalDigestSource {}

impl CanonicalDigestSource {
    fn new(projected: Arc<CanonicalHistory>, originals: BTreeMap<usize, Message>) -> Self {
        Self(Arc::new(CanonicalDigestInput {
            projected,
            originals,
            digests: OnceLock::new(),
        }))
    }

    fn digests(&self) -> Result<&[[u8; 32]], &SafeFailure> {
        self.0.digests.get_or_init(|| self.0.compute()).as_deref()
    }
}

impl CanonicalDigestInput {
    fn compute(&self) -> Result<Vec<[u8; 32]>, SafeFailure> {
        self.projected
            .messages
            .iter()
            .enumerate()
            .map(|(index, message)| {
                projection_digest(
                    b"owlagent:canonical-message:v1\0",
                    self.originals.get(&index).unwrap_or(message),
                )
            })
            .collect()
    }
}

struct ProjectionDigest<'a>(&'a mut Sha256);

impl std::io::Write for ProjectionDigest<'_> {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.update(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Projects resolved canonical content for one authorized serving route without mutating history.
///
/// # Errors
/// Rejects unresolved content or requirements the bound route cannot affirmatively satisfy.
#[expect(
    clippy::too_many_lines,
    reason = "one preparation pass validates and assembles the complete detached request"
)]
pub fn prepare(
    history: &CanonicalHistory,
    profile: &ModelProfile,
    options: ProjectionOptions,
) -> Result<PreparedModelRequest, SafeFailure> {
    let ProjectionOptions {
        requested_id,
        instructions,
        overlays,
        lossy_media,
        requires_predecessor,
        tools,
        output,
        settings,
        replay,
        header_policy,
        request_headers,
        provider_file_authorizer,
    } = options;
    if !profile.route.valid() || requested_id.is_empty() {
        return Err(projection_failure("invalid_model_route"));
    }
    owlagent_core::validate_history(&history.scope, history, &BTreeSet::new(), None)
        .map_err(|_| projection_failure("invalid_canonical_history"))?;
    #[cfg(feature = "oauth")]
    let (settings, header_policy, request_headers) =
        super::oauth::subscription::normalize(profile, settings, header_policy, request_headers);
    validate_settings(profile, &settings)?;
    validate_tools(profile, &tools, &output, &settings)?;
    let authorizer = provider_file_authorizer.as_deref();
    let (instructions, overlays) =
        prepare_instructions(profile, &output, instructions, overlays, authorizer)?;
    let canonical = history;
    let mut history = canonical.clone();
    let mut originals = BTreeMap::new();
    if lossy_media.iter().any(|&target| {
        !media_content(&mut history, target).is_some_and(|value| inline_media(value))
    }) {
        return Err(projection_failure("invalid_projection_provenance"));
    }
    let mut history_instruction_role = None;
    let mut required = replay.required_parts;
    let mut projected_required = BTreeSet::new();
    for (index, message) in history.messages.iter_mut().enumerate() {
        match message {
            Message::Request(request) => {
                for part in &request.parts {
                    let content = match part {
                        RequestPart::Instructions { content, .. } => {
                            if history_instruction_role.is_none() {
                                history_instruction_role = Some(instruction_role(profile, None)?);
                            }
                            content
                        }
                        RequestPart::UserInput { content, .. }
                        | RequestPart::RetryPrompt { content, .. } => content,
                        RequestPart::ToolReturn(part) => &part.content,
                        RequestPart::Continuation { context, .. } => context,
                    };
                    validate_content(profile, content, authorizer)?;
                }
            }
            Message::Response(response) => {
                let required = required.remove(&response.id).unwrap_or_default();
                let (projected, changed) = project_response(
                    response,
                    profile,
                    &required,
                    replay.response_origins.get(&response.id),
                )?;
                if changed {
                    originals.insert(index, canonical.messages[index].clone());
                }
                projected_required.extend(projected.into_iter().map(|part| PartTarget {
                    message: index,
                    part,
                }));
                for part in &response.parts {
                    if let ResponsePart::Content(content) = part {
                        validate_content(profile, std::slice::from_ref(content), authorizer)?;
                    }
                }
            }
        }
    }
    if !required.is_empty() {
        return Err(projection_failure("required_replay_unavailable"));
    }
    let protected_headers = protected_headers(&header_policy);
    let history = Arc::new(history);
    let canonical = CanonicalDigestSource::new(history.clone(), originals);
    Ok(PreparedModelRequest(Arc::new(Prepared {
        profile: profile.clone(),
        requested_id,
        history,
        instructions,
        history_instruction_role,
        tools,
        output,
        settings,
        headers: merge_headers(header_policy, &protected_headers, request_headers)?,
        protected_headers,
        overlays,
        required_parts: projected_required,
        lossy_media,
        requires_predecessor,
        suppress_retained_prefix: false,
        overlay_trim_origin: None,
        canonical,
    })))
}

pub(crate) fn instruction_role<'a>(
    profile: &ModelProfile,
    explicit: Option<&'a str>,
) -> Result<&'a str, SafeFailure> {
    let roles = profile.capabilities.instruction_roles.as_ref();
    let role = explicit.unwrap_or_else(|| {
        if profile.route.origin.adapter == "openai"
            && roles.is_some_and(|roles| roles.contains("developer"))
        {
            "developer"
        } else {
            "system"
        }
    });
    require_set(roles, role, "unsupported_instruction_role")?;
    Ok(role)
}

fn prepare_instructions(
    profile: &ModelProfile,
    output: &OutputRequirement,
    instructions: Vec<TransientInstruction>,
    mut overlays: BTreeMap<usize, InstructionOverlay>,
    authorizer: Option<&ProviderFileAuthorizer>,
) -> Result<
    (
        Vec<TransientInstruction>,
        BTreeMap<usize, InstructionOverlay>,
    ),
    SafeFailure,
> {
    if overlays.keys().any(|&index| index >= instructions.len()) {
        return Err(projection_failure("invalid_projection_provenance"));
    }
    let mut entries = Vec::with_capacity(instructions.len());
    for (index, mut instruction) in instructions.into_iter().enumerate() {
        let role = instruction_role(profile, instruction.role.as_deref())?;
        if instruction.role.is_none() {
            instruction.role = Some(role.into());
        }
        validate_content(profile, &instruction.content, authorizer)?;
        entries.push((instruction, overlays.remove(&index)));
    }
    if let OutputRequirement::Prompted { schema } = output {
        let role = instruction_role(profile, None)?;
        let index = entries
            .iter()
            .take_while(|(item, _)| item.role.as_deref() == Some(role))
            .count();
        entries.insert(
            index,
            (
                TransientInstruction::text(format!("Return JSON matching this schema: {schema}"))
                    .with_role(role),
                None,
            ),
        );
    }
    for peers in entries.chunk_by_mut(|(left, _), (right, _)| left.role == right.role) {
        peers.sort_by_key(|(instruction, _)| instruction.stability);
    }
    let instructions = entries
        .into_iter()
        .enumerate()
        .map(|(index, (instruction, overlay))| {
            if let Some(overlay) = overlay {
                overlays.insert(index, overlay);
            }
            instruction
        })
        .collect();
    Ok((instructions, overlays))
}

fn require(support: Support, code: &str) -> Result<(), SafeFailure> {
    if support == Support::Yes {
        Ok(())
    } else {
        Err(projection_failure(code))
    }
}

fn require_set(set: Option<&BTreeSet<String>>, value: &str, code: &str) -> Result<(), SafeFailure> {
    if set.is_some_and(|set| set.contains(value)) {
        Ok(())
    } else {
        Err(projection_failure(code))
    }
}

pub(crate) fn official_https_host(url: &reqwest::Url, host: &str) -> bool {
    url.scheme() == "https"
        && url.host_str() == Some(host)
        && url.port_or_known_default() == Some(443)
}

fn official_family(profile: &ModelProfile, adapter: &str, family: &str, host: &str) -> bool {
    let origin = &profile.route.origin;
    origin.adapter == adapter
        && origin.api_family == family
        && reqwest::Url::parse(&origin.endpoint_or_deployment)
            .is_ok_and(|url| official_https_host(&url, host))
}

fn validate_service_tier(
    profile: &ModelProfile,
    settings: &RequestSettings,
) -> Result<(), SafeFailure> {
    let origin = &profile.route.origin;
    if origin.adapter == "openai" && origin.api_family == "codex" {
        let tier = settings
            .openai_service_tier
            .as_deref()
            .or(settings.service_tier.as_deref());
        return if tier.is_none_or(|tier| matches!(tier, "auto" | "default" | "flex" | "priority")) {
            Ok(())
        } else {
            Err(projection_failure("invalid_service_tier"))
        };
    }
    let unsupported = || projection_failure("unsupported_service_tier");
    if settings.openai_service_tier.is_some() {
        return Err(unsupported());
    }
    let Some(tier) = settings.service_tier.as_deref() else {
        return Ok(());
    };
    let allowed = if official_family(profile, "openai", "responses", "api.openai.com")
        || official_family(profile, "openai", "chat", "api.openai.com")
    {
        matches!(
            tier,
            "auto" | "default" | "flex" | "scale" | "priority" | "fast"
        ) || (tier == "ultrafast"
            && origin.api_family == "responses"
            && matches!(
                profile.route.model_id.as_str(),
                "gpt-6.2-astra" | "gpt-6.2-sol" | "gpt-6-astra" | "gpt-6.1-sol"
            ))
    } else if official_family(
        profile,
        "google",
        "google-gla",
        "generativelanguage.googleapis.com",
    ) {
        matches!(tier, "unspecified" | "standard" | "flex" | "priority")
    } else if official_family(
        profile,
        "anthropic",
        "anthropic-messages",
        "api.anthropic.com",
    ) {
        tier == "standard"
            || (tier == "fast"
                && matches!(
                    profile.route.model_id.as_str(),
                    "claude-fable-5-2" | "claude-mythos-5-2" | "claude-opus-5-5" | "claude-opus-5"
                ))
    } else {
        return Err(unsupported());
    };
    if !allowed {
        return Err(projection_failure("invalid_service_tier"));
    }
    Ok(())
}

fn validate_reasoning(
    profile: &ModelProfile,
    settings: &RequestSettings,
) -> Result<(), SafeFailure> {
    if settings.reasoning_mode.is_some() {
        if !official_family(profile, "openai", "responses", "api.openai.com") {
            return Err(projection_failure("unsupported_reasoning_mode"));
        }
        require(
            profile.capabilities.reasoning_mode_control,
            "unsupported_reasoning_mode",
        )?;
    }
    if profile.route.origin.adapter == "openai"
        && profile.route.origin.api_family == "codex"
        && settings.reasoning.as_deref().is_some_and(|effort| {
            !matches!(
                effort,
                "none"
                    | "minimal"
                    | "low"
                    | "medium"
                    | "high"
                    | "xhigh"
                    | "max"
                    | "ultra"
                    | "persistent"
            )
        })
    {
        return Err(projection_failure("invalid_reasoning_effort"));
    }
    Ok(())
}

fn validate_settings(
    profile: &ModelProfile,
    settings: &RequestSettings,
) -> Result<(), SafeFailure> {
    let cap = &profile.capabilities;
    let adapter = profile.route.origin.adapter.as_str();
    validate_service_tier(profile, settings)?;
    validate_reasoning(profile, settings)?;
    if settings.temperature.is_some() {
        return Err(projection_failure("unsupported_temperature"));
    }
    if let Some(cache) = settings.anthropic_cache
        && (adapter != "anthropic"
            || (cache != PromptCacheConfig::OFF && cap.cache_breakpoints != Support::Yes))
    {
        return Err(projection_failure("unsupported_anthropic_cache"));
    }
    if let Some(retention) = settings.prompt_cache_retention {
        if adapter != "openai" {
            return Err(projection_failure("unsupported_prompt_cache_retention"));
        }
        require_set(
            cap.prompt_cache_retentions.as_ref(),
            retention.as_str(),
            "unsupported_prompt_cache_retention",
        )?;
    }
    if let Some(transport) = settings.transport {
        require(transport.support(cap), "unsupported_transport")?;
    }
    for (required, support, code) in [
        (
            settings.predecessor.is_some(),
            cap.predecessor,
            "unsupported_predecessor",
        ),
        (
            settings.conversation.is_some(),
            cap.conversation,
            "unsupported_conversation",
        ),
        (
            settings.reasoning.is_some(),
            cap.reasoning_control,
            "unsupported_reasoning_control",
        ),
        (
            settings.thinking.is_some(),
            cap.thinking_control,
            "unsupported_thinking_control",
        ),
        (settings.duplex, cap.duplex, "unsupported_duplex"),
        (
            settings.parallel_tools.is_some(),
            cap.parallel_tools,
            "unsupported_parallel_tools",
        ),
    ] {
        if required {
            require(support, code)?;
        }
    }
    if settings.predecessor.is_some() && settings.conversation.is_some() {
        return Err(projection_failure("conflicting_continuation_settings"));
    }
    if let Some(dialect) = &settings.schema_dialect {
        require_set(
            cap.schema_dialects.as_ref(),
            dialect,
            "unsupported_schema_dialect",
        )?;
    }
    if let Some(deferral) = settings.deferral {
        require(
            match deferral {
                Deferral::Standalone => cap.defer_standalone,
                Deferral::WithToolSearch => cap.defer_with_tool_search,
            },
            "unsupported_deferral",
        )?;
    }
    if let Some(search) = settings.search {
        require(
            match search {
                ToolSearch::Native => cap.search_native,
                ToolSearch::Client => cap.search_client,
            },
            "unsupported_tool_search",
        )?;
    }
    if let Some(addition) = settings.addition {
        require(
            match addition {
                ToolAddition::ByReference => cap.add_by_reference,
                ToolAddition::WithDefinitions => cap.add_with_definitions,
            },
            "unsupported_tool_addition",
        )?;
    }
    validate_limits(cap, settings)
}

fn validate_limits(
    cap: &crate::ModelCapabilities,
    settings: &RequestSettings,
) -> Result<(), SafeFailure> {
    let output = settings.max_output_tokens.unwrap_or_default();
    let context = settings
        .input_tokens
        .unwrap_or_default()
        .checked_add(output);
    if cap.output_limit.is_some_and(|limit| output > limit)
        || context.is_none()
        || cap
            .context_limit
            .zip(context)
            .is_some_and(|(limit, context)| context > limit)
    {
        return Err(projection_failure("model_context_limit_exceeded"));
    }
    Ok(())
}

fn valid_name(name: &str) -> bool {
    !name.is_empty()
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-' || b == b'.')
}

fn validate_tools(
    profile: &ModelProfile,
    tools: &[ToolDefinition],
    output: &OutputRequirement,
    settings: &RequestSettings,
) -> Result<(), SafeFailure> {
    let cap = &profile.capabilities;
    let mut names = BTreeSet::new();
    for tool in tools {
        if !valid_name(tool.name()) || !names.insert(tool.name()) {
            return Err(projection_failure("invalid_tool_name"));
        }
        match tool {
            ToolDefinition::Function {
                strict,
                defer_loading,
                ..
            } => {
                require(cap.function_tools, "unsupported_function_tools")?;
                if *strict == Strictness::Required {
                    require(cap.strict_tools, "unsupported_strict_tools")?;
                }
                if *defer_loading
                    && (settings.deferral.is_none()
                        || matches!(&settings.tool_choice, Some(ToolChoice::Named(name)) if name == tool.name()))
                {
                    return Err(projection_failure("inactive_deferred_tool"));
                }
            }
            ToolDefinition::Native { kind, .. } => {
                require(cap.native_tools, "unsupported_native_tools")?;
                require_set(
                    cap.native_tool_kinds.as_ref(),
                    kind,
                    "unsupported_native_tool_kind",
                )?;
            }
        }
    }
    if let Some(choice) = &settings.tool_choice {
        require(cap.tool_choice, "unsupported_tool_choice")?;
        if matches!(choice, ToolChoice::Named(name) if !names.contains(name.as_str()))
            || matches!(choice, ToolChoice::Required if names.is_empty())
        {
            return Err(projection_failure("invalid_tool_choice"));
        }
    }
    match output {
        OutputRequirement::Native { schema: None } => {
            require(cap.native_json_object, "unsupported_native_json_object")?;
        }
        OutputRequirement::Native { .. } => {
            require(cap.native_json_schema, "unsupported_native_json_schema")?;
        }
        OutputRequirement::OutputTool {
            declarations,
            forced_choice,
        } => {
            require(cap.output_tool, "unsupported_output_tool")?;
            if declarations.is_empty() {
                return Err(projection_failure("missing_output_tool"));
            }
            for tool in declarations {
                let ToolDefinition::Function {
                    strict,
                    defer_loading: false,
                    ..
                } = tool
                else {
                    return Err(projection_failure("invalid_output_tool"));
                };
                if *strict == Strictness::Required {
                    require(cap.strict_tools, "unsupported_strict_tools")?;
                }
                if !valid_name(tool.name()) || !names.insert(tool.name()) {
                    return Err(projection_failure("invalid_output_tool"));
                }
            }
            if let Some(name) = forced_choice {
                require(cap.forced_output_choice, "unsupported_forced_output_choice")?;
                if !declarations.iter().any(|tool| tool.name() == name)
                    || settings.tool_choice.is_some()
                {
                    return Err(projection_failure("invalid_forced_output_choice"));
                }
            }
        }
        OutputRequirement::Text | OutputRequirement::Prompted { .. } => (),
    }
    Ok(())
}

/// Validate an ordinary native media URL before disclosure or acquisition.
///
/// # Errors
/// Rejects non-HTTP(S), malformed or credential-bearing URLs, and provider file hosts.
pub fn validate_media_url(raw: &str) -> Result<(), SafeFailure> {
    let denied = || projection_failure("invalid_media_url");
    let url = reqwest::Url::parse(raw).map_err(|_| denied())?;
    let (_, address) = raw.split_once("://").ok_or_else(denied)?;
    let authority = address.split(['/', '?', '#']).next().unwrap_or_default();
    if !matches!(url.scheme(), "http" | "https")
        || authority.is_empty()
        || authority.contains('@')
        || raw.contains('\\')
        || raw.chars().any(|c| c.is_control() || c.is_whitespace())
        || url.fragment().is_some()
    {
        return Err(denied());
    }
    let host = url.host_str().ok_or_else(denied)?.trim_end_matches('.');
    if [
        "generativelanguage.googleapis.com",
        "generativelanguage.mtls.googleapis.com",
        "storage.googleapis.com",
        "storage.mtls.googleapis.com",
        "storage.cloud.google.com",
        "content-storage.googleapis.com",
    ]
    .into_iter()
    .any(|domain| {
        host == domain
            || host
                .strip_suffix(domain)
                .is_some_and(|prefix| prefix.ends_with('.'))
    }) {
        return Err(denied());
    }
    Ok(())
}

fn validate_content(
    profile: &ModelProfile,
    content: &[Content],
    authorizer: Option<&ProviderFileAuthorizer>,
) -> Result<(), SafeFailure> {
    use crate::adapters::google::{GLA_DIALECT, VERTEX_DIALECT, provider_file_allowed};

    let cap = &profile.capabilities;
    for value in content {
        let (media_type, source, types) = match value {
            Content::Image {
                media_type, source, ..
            } => (media_type, source, &cap.image_mime),
            Content::Audio {
                media_type, source, ..
            } => (media_type, source, &cap.audio_mime),
            Content::Video {
                media_type, source, ..
            } => (media_type, source, &cap.video_mime),
            Content::Document {
                media_type, source, ..
            } => (media_type, source, &cap.document_mime),
            Content::ProviderFile {
                origin,
                file_id,
                media_type,
                ..
            } => {
                require(cap.provider_file, "unsupported_provider_file")?;
                let mime = media_type.as_deref().filter(|mime| {
                    [
                        &cap.image_mime,
                        &cap.audio_mime,
                        &cap.video_mime,
                        &cap.document_mime,
                    ]
                    .into_iter()
                    .flatten()
                    .any(|set| set.contains(*mime))
                });
                let Some(mime) = mime.filter(|_| {
                    !file_id.trim().is_empty()
                        && !file_id.chars().any(char::is_control)
                        && origin.is_compatible_with(&profile.route.origin)
                }) else {
                    return Err(projection_failure("unsupported_provider_file"));
                };
                let dialect = profile.route.dialect.as_str();
                if matches!(dialect, GLA_DIALECT | VERTEX_DIALECT)
                    && !provider_file_allowed(file_id, mime, dialect == VERTEX_DIALECT)
                {
                    return Err(projection_failure("unsupported_provider_file"));
                }
                if !authorizer.is_some_and(|allow| allow(&profile.route, file_id, mime)) {
                    return Err(projection_failure("provider_file_not_authorized"));
                }
                continue;
            }
            Content::Object { .. } => return Err(projection_failure("unresolved_content")),
            Content::Text(_) | Content::Structured { .. } | Content::Speech { .. } => continue,
        };
        require_set(types.as_ref(), media_type, "unsupported_media_type")?;
        match source {
            MediaSource::Bytes(BytesValue::Ref(_)) => {
                return Err(projection_failure("unresolved_content"));
            }
            MediaSource::Bytes(BytesValue::Inline(_)) => {
                require(cap.media_bytes, "unsupported_media_bytes")?;
            }
            MediaSource::Url(url) => {
                validate_media_url(url)?;
                require(cap.media_url, "unsupported_media_url")?;
            }
        }
    }
    Ok(())
}

fn protected_headers(policy: &HeaderPolicy) -> BTreeSet<String> {
    policy
        .protected
        .iter()
        .map(|name| name.to_ascii_lowercase())
        .collect()
}

/// Names are canonical lowercase at both projection and sender boundaries.
pub(crate) fn is_protected_header(name: &str) -> bool {
    matches!(
        name,
        "authorization"
            | "proxy-authorization"
            | "host"
            | "cookie"
            | "cookie2"
            | "set-cookie"
            | "api-key"
            | "x-api-key"
            | "x-goog-api-key"
            | "x-account"
            | "openai-organization"
            | "openai-project"
            | "chatgpt-account-id"
            | "openai-version"
            | "openai-beta"
            | "anthropic-version"
            | "anthropic-beta"
            | "x-goog-user-project"
            | "x-goog-request-params"
            | "x-vertex-ai-endpoint-id"
            | "x-vertex-ai-llm-request-type"
            | "x-vertex-ai-llm-shared-request-type"
            | "x-codex-turn-state"
            | "x-codex-turn-metadata"
            | "x-openai-turn-state"
            | "session-id"
            | "x-session-id"
            | "x-openai-session-id"
            | "x-request-routing"
            | "forwarded"
            | "via"
            | "x-http-method-override"
            | "content-length"
            | "content-type"
            | "content-encoding"
            | "accept"
            | "accept-encoding"
            | "transfer-encoding"
            | "connection"
            | "upgrade"
            | "keep-alive"
            | "te"
            | "trailer"
            | "expect"
            | "proxy-connection"
    ) || name.starts_with("sec-websocket-")
        || name.starts_with("x-forwarded-")
}

fn merge_headers(
    policy: HeaderPolicy,
    protected: &BTreeSet<String>,
    overrides: BTreeMap<String, String>,
) -> Result<BTreeMap<String, String>, SafeFailure> {
    fn normalize(
        entries: BTreeMap<String, String>,
    ) -> Result<BTreeMap<String, String>, SafeFailure> {
        let mut normalized = BTreeMap::new();
        for (name, value) in entries {
            if name.is_empty()
                || !name
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&b))
                || value.bytes().any(|b| b < b' ' && b != b'\t' || b == 127)
                || normalized
                    .insert(name.to_ascii_lowercase(), value)
                    .is_some()
            {
                return Err(projection_failure("invalid_model_header"));
            }
        }
        Ok(normalized)
    }
    let mut result = normalize(policy.defaults)?;
    if result
        .keys()
        .any(|name| is_protected_header(name) || protected.contains(name))
    {
        return Err(projection_failure("protected_model_header"));
    }
    for (name, value) in normalize(overrides)? {
        if is_protected_header(&name)
            || protected.contains(&name)
            || !policy
                .allowlisted
                .iter()
                .any(|x| x.eq_ignore_ascii_case(&name))
        {
            return Err(projection_failure("protected_model_header"));
        }
        result.insert(name, value);
    }
    Ok(result)
}

pub(crate) fn projection_failure(code: &str) -> SafeFailure {
    failure(
        ErrorKind::InputOrBinding,
        code,
        "The bound Model cannot prepare this request.",
    )
}

pub(crate) fn restricted_range(part: &ResponsePart) -> Option<PartRange> {
    match part {
        ResponsePart::ThoughtSignature(part) => Some(part.associated_parts),
        ResponsePart::OpaqueReplayArtifact(part) => Some(part.associated_parts),
        _ => None,
    }
}

fn set_range(part: &mut ResponsePart, range: PartRange) {
    match part {
        ResponsePart::ThoughtSignature(part) => part.associated_parts = range,
        ResponsePart::OpaqueReplayArtifact(part) => part.associated_parts = range,
        _ => (),
    }
}

pub(crate) fn restricted_origin(part: &ResponsePart) -> Option<(&ProviderOrigin, bool)> {
    match part {
        ResponsePart::PrivateReasoning(part) => {
            Some((&part.origin, matches!(part.payload, BytesValue::Inline(_))))
        }
        ResponsePart::ThoughtSignature(part) => Some((
            &part.origin,
            matches!(part.signature, BytesValue::Inline(_)),
        )),
        ResponsePart::OpaqueReplayArtifact(part) => {
            Some((&part.origin, matches!(part.payload, BytesValue::Inline(_))))
        }
        ResponsePart::PublicEncryptedReasoning(part) => {
            Some((&part.origin, !part.disclosure_designation.is_empty()))
        }
        ResponsePart::NativeToolCall(part) => Some((&part.origin, true)),
        ResponsePart::NativeToolResult(part) => Some((&part.origin, true)),
        _ => None,
    }
}

fn local_provider_locator(part: &ResponsePart) -> bool {
    match part {
        ResponsePart::ToolCall(call) => call.provider_call_id.is_some(),
        ResponsePart::OutputCall(call) => call.provider_call_id.is_some(),
        _ => false,
    }
}

/// An attachment joins every member of its original range. Native pairs join by `CallKey`.
/// Removing any member invalidates the connected restricted group, not portable neighbors.
fn project_response(
    response: &mut ModelResponse,
    profile: &ModelProfile,
    required: &BTreeSet<u32>,
    response_origin: Option<&ProviderOrigin>,
) -> Result<(Vec<usize>, bool), SafeFailure> {
    let parts = &response.parts;
    let mut groups = Groups::new(parts.len());
    let mut invalid = vec![false; parts.len()];
    let mut native = BTreeMap::new();
    let route = &profile.route.origin;
    let compatible_locator = response_origin.is_some_and(|origin| origin.is_compatible_with(route));
    for (i, part) in parts.iter().enumerate() {
        if let Some((origin, materialized)) = restricted_origin(part) {
            let supported = match part {
                ResponsePart::NativeToolCall(call) => {
                    profile.capabilities.native_tools == Support::Yes
                        && profile
                            .capabilities
                            .native_tool_kinds
                            .as_ref()
                            .is_some_and(|set| {
                                set.iter()
                                    .any(|kind| profile.matches_native_kind(kind, &call.kind))
                            })
                }
                ResponsePart::NativeToolResult(_) => {
                    profile.capabilities.native_tools == Support::Yes
                }
                _ => profile.capabilities.reasoning_replay == Support::Yes,
            };
            let needs_response_origin = matches!(
                origin.api_family.as_str(),
                "anthropic-messages" | "google-gla" | "google-vertex" | "google-ai-plan"
            );
            invalid[i] = !origin.is_compatible_with(route)
                || !materialized
                || !supported
                || (needs_response_origin && !compatible_locator);
        }
        if let Some(range) = restricted_range(part) {
            let range = range.start as usize..range.end as usize;
            if range.is_empty() || range.end > parts.len() || range.contains(&i) {
                invalid[i] = true;
            } else {
                for neighbor in range {
                    groups.join(i, neighbor);
                    invalid[i] |= !compatible_locator && local_provider_locator(&parts[neighbor]);
                }
            }
        }
        match part {
            ResponsePart::Reasoning {
                kind: ReasoningTextKind::Raw,
                ..
            } => invalid[i] = true,
            ResponsePart::NativeToolCall(call) => {
                if let Some(prior) = native.insert(&call.key, (i, call)) {
                    groups.join(i, prior.0);
                    invalid[i] = true;
                }
            }
            ResponsePart::NativeToolResult(result) => {
                if let Some((j, call)) = native.remove(&result.call_key) {
                    groups.join(i, j);
                    invalid[i] |= result.provider_call_id != call.provider_call_id
                        || !result.origin.is_compatible_with(&call.origin);
                } else {
                    invalid[i] = true;
                }
            }
            _ => (),
        }
    }
    for (_, (i, _)) in native {
        invalid[i] = true;
    }
    let invalid_groups: BTreeSet<_> = invalid
        .iter()
        .enumerate()
        .filter(|(_, bad)| **bad)
        .map(|(i, _)| groups.root(i))
        .collect();
    let keep: Vec<_> = parts
        .iter()
        .enumerate()
        .map(|(i, part)| {
            (!invalid[i] && restricted_origin(part).is_none())
                || !invalid_groups.contains(&groups.root(i))
        })
        .collect();
    if required.iter().any(|&i| {
        keep.get(i as usize) != Some(&true) || invalid_groups.contains(&groups.root(i as usize))
    }) {
        return Err(projection_failure("required_replay_unavailable"));
    }
    let offsets = retained_offsets(keep.iter().copied());
    let changed = retain_projected_response(response, &keep, compatible_locator);
    Ok((
        required
            .iter()
            .map(|&part| offsets[part as usize] as usize)
            .collect(),
        changed,
    ))
}

fn retain_projected_response(
    response: &mut ModelResponse,
    keep: &[bool],
    compatible_locator: bool,
) -> bool {
    let mut changed = keep.contains(&false);
    if changed || !compatible_locator {
        changed |= response.provider_response_id.take().is_some();
    }
    retain_parts(&mut response.parts, keep);
    if !compatible_locator {
        for part in &mut response.parts {
            match part {
                ResponsePart::ToolCall(call) => changed |= call.provider_call_id.take().is_some(),
                ResponsePart::OutputCall(call) => changed |= call.provider_call_id.take().is_some(),
                _ => (),
            }
        }
    }
    changed
}

pub(crate) fn retained_offsets(keep: impl Iterator<Item = bool>) -> Vec<u32> {
    let mut count = 0;
    std::iter::once(0)
        .chain(keep.map(|keep| {
            count += u32::from(keep);
            count
        }))
        .collect()
}

pub(crate) fn remap_range(part: &mut ResponsePart, offsets: &[u32]) {
    if let Some(range) = restricted_range(part) {
        set_range(
            part,
            PartRange {
                start: offsets[range.start as usize],
                end: offsets[range.end as usize],
            },
        );
    }
}

pub(crate) fn retain_parts(parts: &mut Vec<ResponsePart>, keep: &[bool]) {
    let offsets = retained_offsets(keep.iter().copied());
    let mut index = 0;
    parts.retain_mut(|part| {
        let retained = keep[index];
        index += 1;
        if retained {
            remap_range(part, &offsets);
        }
        retained
    });
}

pub(crate) struct Groups(Vec<usize>);
impl Groups {
    pub(crate) fn new(size: usize) -> Self {
        Self((0..size).collect())
    }
    pub(crate) fn root(&mut self, mut i: usize) -> usize {
        while self.0[i] != i {
            self.0[i] = self.0[self.0[i]];
            i = self.0[i];
        }
        i
    }
    pub(crate) fn join(&mut self, a: usize, b: usize) {
        let a = self.root(a);
        let b = self.root(b);
        self.0[a] = b;
    }
}

fn media_content(history: &mut CanonicalHistory, target: MediaTarget) -> Option<&mut Content> {
    let Message::Request(request) = history.messages.get_mut(target.part.message)? else {
        return None;
    };
    let content = match request.parts.get_mut(target.part.part)? {
        RequestPart::Instructions { content, .. }
        | RequestPart::UserInput { content, .. }
        | RequestPart::RetryPrompt { content, .. } => content,
        RequestPart::ToolReturn(part) => &mut part.content,
        RequestPart::Continuation { context, .. } => context,
    };
    content.get_mut(target.content)
}

fn inline_media(content: &Content) -> bool {
    let (Content::Image { source, .. }
    | Content::Audio { source, .. }
    | Content::Video { source, .. }
    | Content::Document { source, .. }) = content
    else {
        return false;
    };
    matches!(source, MediaSource::Bytes(BytesValue::Inline(_)))
}

fn repair_group(next: &mut Prepared, target: PartTarget, rejection: Rejection) -> Option<()> {
    let Message::Response(response) = Arc::make_mut(&mut next.history)
        .messages
        .get_mut(target.message)?
    else {
        return None;
    };
    let selected = response.parts.get(target.part)?;
    let compatible_target = match rejection {
        Rejection::StaleReasoning { .. } | Rejection::InvalidThinking { .. } => matches!(
            selected,
            ResponsePart::PrivateReasoning(_)
                | ResponsePart::ThoughtSignature(_)
                | ResponsePart::OpaqueReplayArtifact(_)
                | ResponsePart::PublicEncryptedReasoning(_)
        ),
        Rejection::InvalidLocator { .. } => {
            restricted_origin(selected).is_some() || local_provider_locator(selected)
        }
        _ => false,
    };
    if !compatible_target {
        return None;
    }
    let mut groups = Groups::new(response.parts.len());
    let mut native = BTreeMap::new();
    for (index, part) in response.parts.iter().enumerate() {
        if let Some(range) = restricted_range(part) {
            for neighbor in range.start as usize..range.end as usize {
                groups.join(index, neighbor);
            }
        }
        match part {
            ResponsePart::NativeToolCall(call) => {
                native.insert(&call.key, index);
            }
            ResponsePart::NativeToolResult(result) => {
                if let Some(&call) = native.get(&result.call_key) {
                    groups.join(index, call);
                }
            }
            _ => (),
        }
    }
    let root = groups.root(target.part);
    if next
        .required_parts
        .iter()
        .any(|part| part.message == target.message && groups.root(part.part) == root)
    {
        return None;
    }
    let keep: Vec<_> = response
        .parts
        .iter()
        .enumerate()
        .map(|(i, part)| groups.root(i) != root || restricted_origin(part).is_none())
        .collect();
    if let Rejection::InvalidLocator { .. } = rejection {
        match &mut response.parts[target.part] {
            ResponsePart::ToolCall(call) => call.provider_call_id = None,
            ResponsePart::OutputCall(call) => call.provider_call_id = None,
            _ => (),
        }
    }
    if response.provider_response_id.is_some()
        && response.provider_response_id == next.settings.predecessor
    {
        if next.requires_predecessor {
            return None;
        }
        next.settings.predecessor = None;
    }
    response.provider_response_id = None;
    let offsets = retained_offsets(keep.iter().copied());
    retain_parts(&mut response.parts, &keep);
    next.required_parts = next
        .required_parts
        .iter()
        .map(|part| {
            if part.message == target.message {
                PartTarget {
                    part: offsets[part.part] as usize,
                    ..*part
                }
            } else {
                *part
            }
        })
        .collect();
    Some(())
}

#[cfg(test)]
#[test]
fn protected_headers_reject_defaults_and_allowlisted_overrides_without_leaking_values() {
    for name in [
        "x-Goog-Api-Key",
        "Host",
        "OpenAI-Project",
        "Anthropic-Beta",
        "Sec-WebSocket-Protocol",
        "Transfer-Encoding",
        "x-codex-turn-state",
        "x-goog-request-params",
        "X-Vertex-Ai-Llm-Request-Type",
        "X-Vertex-AI-LLM-Shared-Request-Type",
        "authorization",
        "anthropic-version",
        "x-goog-user-project",
        "x-vertex-ai-endpoint-id",
    ] {
        let headers = BTreeMap::from([(name.into(), "secret".into())]);
        for (defaults, overrides) in [
            (headers.clone(), BTreeMap::new()),
            (BTreeMap::new(), headers),
        ] {
            let policy = HeaderPolicy {
                defaults,
                allowlisted: BTreeSet::from([name.into()]),
                ..HeaderPolicy::default()
            };
            let error = merge_headers(policy, &BTreeSet::new(), overrides).unwrap_err();
            assert_eq!(error.code, "protected_model_header", "{name}");
            assert!(!format!("{error:?}").contains("secret"));
        }
    }
}

#[cfg(test)]
mod digest_tests {
    use super::*;
    use crate::{AdmittedGeneration, GenerationBinding, PreDispatchReuseProof};
    use owlagent_core::{
        ContributionKey, HistoryScope, LineageId, ModelAttemptId, ModelCallId, ResponseStatus,
        RunId, ThreadId, UsageId, UsageRecordId,
    };

    #[test]
    fn lazy_digest_keeps_original_history_even_when_projection_changes_it() {
        let history = CanonicalHistory {
            scope: HistoryScope {
                thread_id: ThreadId::new("thread"),
                lineage_id: LineageId::new("lineage"),
            },
            messages: vec![Message::Response(ModelResponse {
                id: ResponseId::new("response"),
                provider_response_id: Some("remote".into()),
                status: ResponseStatus::Accepted,
                parts: vec![ResponsePart::Content(Content::Text("text".into()))],
                annotations: BTreeMap::new(),
            })],
        };
        let profile = crate::testing::fixture_profile();
        let opts = ProjectionOptions {
            requested_id: "model".into(),
            ..ProjectionOptions::default()
        };
        let prepared = prepare(&history, &profile, opts.clone()).unwrap();
        assert_ne!(prepared.history(), &history);
        assert_eq!(prepared.canonical_digests(0).unwrap(), &[] as &[[u8; 32]]);
        assert!(prepared.0.canonical.0.digests.get().is_none());
        let expected =
            projection_digest(b"owlagent:canonical-message:v1\0", &history.messages[0]).unwrap();
        assert_eq!(prepared.canonical_digests(1).unwrap(), [expected]);

        let independent = prepare(&history, &profile, opts).unwrap();
        assert!(independent.0.canonical.0.digests.get().is_none());
        let binding = GenerationBinding {
            run: RunId::new("run"),
            attempt: ModelAttemptId::new("attempt"),
            response: ResponseId::new("response"),
            route: profile.route,
            contribution: ContributionKey {
                usage_id: UsageId::new("usage"),
                record_id: UsageRecordId::new("record"),
                response_ordinal: 0,
            },
        };
        let admission = AdmittedGeneration::new(
            binding.clone(),
            ModelCallId::new("call").unwrap(),
            None,
            |_| {},
        );
        let proof = PreDispatchReuseProof::new(admission.into_guard(), prepared);
        assert!(proof.allows(&binding, &independent));
    }
}
