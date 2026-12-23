use std::collections::{BTreeMap, BTreeSet};
use std::{fmt, sync::Arc};

use owlagent_core::{
    BytesValue, CanonicalHistory, Content, ErrorKind, MediaSource, Message, ModelResponse,
    PartRange, ProviderOrigin, RequestPart, ResponseId, ResponsePart, SafeFailure,
};
use serde::Serialize;
use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::{ModelProfile, Support, Transport, failure};

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct ToolSchemaSpec {
    pub name: String,
    pub schema: Value,
    pub kind: ToolKind,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub enum ToolKind {
    Function,
    Proxy,
    Native { kind: String },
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
        declarations: Vec<ToolSchemaSpec>,
        forced_choice: Option<String>,
    },
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct TransientInstruction {
    pub role: String,
    pub content: Vec<Content>,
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

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize)]
pub struct RequestSettings {
    pub transport: Option<Transport>,
    pub input_tokens: Option<u64>,
    pub max_output_tokens: Option<u64>,
    pub cache_breakpoints: Option<u64>,
    pub parallel_tools: Option<bool>,
    pub tool_choice: Option<ToolChoice>,
    pub deferral: Option<Deferral>,
    pub search: Option<ToolSearch>,
    pub addition: Option<ToolAddition>,
    pub schema_dialect: Option<String>,
    pub reasoning: Option<String>,
    pub thinking: Option<String>,
    pub predecessor: Option<String>,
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

#[derive(Clone, Default)]
pub struct ProjectionOptions {
    pub requested_id: String,
    pub instructions: Vec<TransientInstruction>,
    pub tools: Vec<ToolSchemaSpec>,
    pub output: OutputRequirement,
    pub settings: RequestSettings,
    pub replay: ReplayRequirements,
    pub header_policy: HeaderPolicy,
    pub request_headers: BTreeMap<String, String>,
}

/// Detached, route-bound Model input, readable by the adapter and constructed by `prepare`.
#[derive(Clone, Eq, PartialEq)]
pub struct PreparedModelRequest(Arc<Prepared>);

#[derive(Eq, PartialEq)]
struct Prepared {
    profile: ModelProfile,
    requested_id: String,
    history: CanonicalHistory,
    instructions: Vec<TransientInstruction>,
    tools: Vec<ToolSchemaSpec>,
    output: OutputRequirement,
    settings: RequestSettings,
    headers: BTreeMap<String, String>,
    protected_headers: BTreeSet<String>,
}

/// Versioned identity of the projection authorized for one suspended generation.
#[derive(Clone, Debug, Eq, PartialEq, serde::Deserialize, Serialize)]
pub(crate) enum ContinuationProjection {
    V1([u8; 32]),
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
        instructions: [TransientInstruction], tools: [ToolSchemaSpec], output: OutputRequirement,
        settings: RequestSettings, headers: BTreeMap<String, String>,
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
            tools: &'a [ToolSchemaSpec],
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
        Ok(ContinuationProjection::V1(digest.finalize().into()))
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
pub fn prepare(
    history: &CanonicalHistory,
    profile: &ModelProfile,
    options: ProjectionOptions,
) -> Result<PreparedModelRequest, SafeFailure> {
    let ProjectionOptions {
        requested_id,
        instructions,
        tools,
        output,
        settings,
        replay,
        header_policy,
        request_headers,
    } = options;
    if !profile.route.valid() || requested_id.is_empty() {
        return Err(projection_failure("invalid_model_route"));
    }
    validate_settings(profile, &settings)?;
    validate_tools(profile, &tools, &output, &settings)?;
    for instruction in &instructions {
        require_set(
            profile.capabilities.instruction_roles.as_ref(),
            &instruction.role,
            "unsupported_instruction_role",
        )?;
        validate_content(profile, &instruction.content)?;
    }
    let mut history = history.clone();
    let mut required = replay.required_parts;
    for message in &mut history.messages {
        match message {
            Message::Request(request) => {
                for part in &request.parts {
                    let content = match part {
                        RequestPart::Instructions { content, .. } => {
                            require_set(
                                profile.capabilities.instruction_roles.as_ref(),
                                "system",
                                "unsupported_instruction_role",
                            )?;
                            content
                        }
                        RequestPart::UserInput { content, .. }
                        | RequestPart::RetryPrompt { content, .. } => content,
                        RequestPart::ToolReturn(part) => &part.content,
                        RequestPart::Continuation { context, .. } => context,
                    };
                    validate_content(profile, content)?;
                }
            }
            Message::Response(response) => {
                let required = required.remove(&response.id).unwrap_or_default();
                project_response(
                    response,
                    profile,
                    &required,
                    replay.response_origins.get(&response.id),
                )?;
                for part in &response.parts {
                    if let ResponsePart::Content(content) = part {
                        validate_content(profile, std::slice::from_ref(content))?;
                    }
                }
            }
        }
    }
    if !required.is_empty() {
        return Err(projection_failure("required_replay_unavailable"));
    }
    let protected_headers = protected_headers(&header_policy);
    Ok(PreparedModelRequest(Arc::new(Prepared {
        profile: profile.clone(),
        requested_id,
        history,
        instructions,
        tools,
        output,
        settings,
        headers: merge_headers(header_policy, &protected_headers, request_headers)?,
        protected_headers,
    })))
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

fn validate_settings(
    profile: &ModelProfile,
    settings: &RequestSettings,
) -> Result<(), SafeFailure> {
    let cap = &profile.capabilities;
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
        (
            settings.cache_breakpoints.is_some_and(|count| count != 0),
            cap.cache_breakpoints,
            "unsupported_cache_breakpoints",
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
    if cap
        .max_cache_breakpoints
        .zip(settings.cache_breakpoints)
        .is_some_and(|(limit, count)| count > limit)
    {
        return Err(projection_failure("cache_breakpoint_limit_exceeded"));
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
    tools: &[ToolSchemaSpec],
    output: &OutputRequirement,
    settings: &RequestSettings,
) -> Result<(), SafeFailure> {
    let cap = &profile.capabilities;
    let mut names = BTreeSet::new();
    for tool in tools {
        if !valid_name(&tool.name) || !names.insert(tool.name.as_str()) {
            return Err(projection_failure("invalid_tool_name"));
        }
        match &tool.kind {
            ToolKind::Function | ToolKind::Proxy => {
                require(cap.function_tools, "unsupported_function_tools")?;
            }
            ToolKind::Native { kind } => {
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
                if tool.kind != ToolKind::Function
                    || !valid_name(&tool.name)
                    || !names.insert(tool.name.as_str())
                {
                    return Err(projection_failure("invalid_output_tool"));
                }
            }
            if let Some(name) = forced_choice {
                require(cap.forced_output_choice, "unsupported_forced_output_choice")?;
                if !declarations.iter().any(|tool| &tool.name == name)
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

fn validate_content(profile: &ModelProfile, content: &[Content]) -> Result<(), SafeFailure> {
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
                origin, media_type, ..
            } => {
                require(cap.provider_file, "unsupported_provider_file")?;
                if !origin.is_compatible_with(&profile.route.origin)
                    || !media_type.as_ref().is_some_and(|mime| {
                        [
                            &cap.image_mime,
                            &cap.audio_mime,
                            &cap.video_mime,
                            &cap.document_mime,
                        ]
                        .into_iter()
                        .flatten()
                        .any(|set| set.contains(mime))
                    })
                {
                    return Err(projection_failure("unsupported_provider_file"));
                }
                continue;
            }
            Content::Object(_) => return Err(projection_failure("unresolved_content")),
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
            MediaSource::Url(_) => require(cap.media_url, "unsupported_media_url")?,
        }
    }
    Ok(())
}

fn protected_headers(policy: &HeaderPolicy) -> BTreeSet<String> {
    [
        "authorization",
        "proxy-authorization",
        "host",
        "cookie",
        "api-key",
        "x-api-key",
        "content-length",
        "transfer-encoding",
        "connection",
        "upgrade",
    ]
    .into_iter()
    .map(str::to_owned)
    .chain(
        policy
            .protected
            .iter()
            .map(|name| name.to_ascii_lowercase()),
    )
    .collect()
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
    for (name, value) in normalize(overrides)? {
        if protected.contains(&name)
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
) -> Result<(), SafeFailure> {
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
                            .is_some_and(|set| set.contains(&call.kind))
                }
                ResponsePart::NativeToolResult(_) => {
                    profile.capabilities.native_tools == Support::Yes
                }
                _ => profile.capabilities.reasoning_replay == Support::Yes,
            };
            invalid[i] = !origin.is_compatible_with(route) || !materialized || !supported;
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
            restricted_origin(part).is_none() || !invalid_groups.contains(&groups.root(i))
        })
        .collect();
    if required.iter().any(|&i| {
        keep.get(i as usize) != Some(&true) || invalid_groups.contains(&groups.root(i as usize))
    }) {
        return Err(projection_failure("required_replay_unavailable"));
    }
    if keep.contains(&false) || !compatible_locator {
        response.provider_response_id = None;
    }
    retain_parts(&mut response.parts, &keep);
    if !compatible_locator {
        for part in &mut response.parts {
            match part {
                ResponsePart::ToolCall(call) => call.provider_call_id = None,
                ResponsePart::OutputCall(call) => call.provider_call_id = None,
                _ => (),
            }
        }
    }
    Ok(())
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
