use std::{
    borrow::Cow,
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex},
};

use base64::{Engine, engine::general_purpose::STANDARD};
use owlagent_core::{
    BytesValue, CallArguments, CallKey, Content, HistoryScope, MediaSource, Message,
    ProviderOrigin, ReasoningTextKind, RequestPart, ResponsePart, ResponseStatus, SafeFailure,
};
use serde::{Serialize, Serializer};
use serde_json::{Map, Value, json};

use crate::{
    InstructionStability, MediaTarget, OutputRequirement, PartTarget, PreparedModelRequest,
    Support, ToolChoice, ToolDefinition, TransientInstruction, Transport,
    projection::{instruction_role, projection_digest, projection_failure},
    stream::{REASONING_ITEM, REASONING_RAW_INDEX, REASONING_SUMMARY_INDEX},
};

use super::{
    ChatCompletionsOptions, ModelAffinity, PromptCacheKeyPolicy, REASONING_REPLAY_ARTIFACT,
    ResponsesOptions,
};

/// A Host-confirmed, exact provider-retained prefix ending at an accepted response.
#[derive(Clone)]
pub struct RetainedPrefix {
    origin: ProviderOrigin,
    destination: [u8; 32],
    scope: HistoryScope,
    locator: PrefixLocator,
    through: usize,
    digest: [u8; 32],
    conversation_use: Option<Arc<Mutex<ConversationUse>>>,
}

#[derive(Clone, Eq, PartialEq)]
pub(super) enum PrefixLocator {
    Predecessor(String),
    Conversation(String),
}

#[derive(Default)]
enum ConversationUse {
    #[default]
    Fresh,
    Consumed,
    TrimAvailable(PreparedModelRequest),
}

pub(super) struct ConversationDispatch {
    state: Arc<Mutex<ConversationUse>>,
    prepared: PreparedModelRequest,
    is_trim: bool,
    empty: bool,
}

impl ConversationDispatch {
    pub(super) fn claim(&self) -> Result<(), SafeFailure> {
        let mut state = self
            .state
            .lock()
            .expect("no callbacks in conversation claim");
        match &*state {
            ConversationUse::Fresh if !self.is_trim => (),
            ConversationUse::TrimAvailable(original)
                if self.is_trim && original == &self.prepared => {}
            _ => return Err(projection_failure("provider_conversation_proof_consumed")),
        }
        *state = ConversationUse::Consumed;
        Ok(())
    }

    pub(super) fn allow_exact_trim(&self) {
        if self.empty && !self.is_trim {
            // A confirmed no-generation item-count rejection leaves the empty seed unchanged.
            // Admit only a trim of this exact rejected request, not another ordinary create.
            let mut state = self
                .state
                .lock()
                .expect("no callbacks in conversation claim");
            *state = ConversationUse::TrimAvailable(self.prepared.clone());
        }
    }
}

impl PrefixLocator {
    pub(super) fn explicit(prepared: &PreparedModelRequest) -> Option<Self> {
        let settings = prepared.settings();
        settings
            .predecessor
            .clone()
            .map(Self::Predecessor)
            .or_else(|| settings.conversation.clone().map(Self::Conversation))
    }
}

impl RetainedPrefix {
    pub(super) fn confirm(
        prepared: &PreparedModelRequest,
        locator: PrefixLocator,
        through: usize,
        destination: [u8; 32],
    ) -> Result<Self, SafeFailure> {
        let invalid = || projection_failure("provider_prefix_unavailable");
        let explicit = PrefixLocator::explicit(prepared);
        if explicit.as_ref().is_some_and(|value| value != &locator)
            || (through == 0 && explicit.is_none())
        {
            return Err(invalid());
        }
        match &locator {
            PrefixLocator::Predecessor(id) => {
                if id.is_empty()
                    || prepared.profile().capabilities.predecessor != crate::Support::Yes
                {
                    return Err(invalid());
                }
                if let Some(last) = through.checked_sub(1) {
                    let Some(Message::Response(response)) = prepared.history().messages.get(last)
                    else {
                        return Err(invalid());
                    };
                    if response.status != ResponseStatus::Accepted
                        || response.provider_response_id.as_ref() != Some(id)
                    {
                        return Err(invalid());
                    }
                }
            }
            PrefixLocator::Conversation(id) => {
                if id.is_empty()
                    || explicit.is_none()
                    || prepared.profile().capabilities.conversation != crate::Support::Yes
                {
                    return Err(invalid());
                }
            }
        }
        let conversation_use = matches!(locator, PrefixLocator::Conversation(_))
            .then(|| Arc::new(Mutex::new(ConversationUse::Fresh)));
        Ok(Self {
            conversation_use,
            origin: prepared.profile().route.origin.clone(),
            destination,
            scope: prepared.history().scope.clone(),
            locator,
            through,
            digest: prefix_digest(prepared, through)?,
        })
    }

    fn matches(&self, prepared: &PreparedModelRequest, destination: [u8; 32]) -> bool {
        self.destination == destination
            && self
                .origin
                .is_compatible_with(&prepared.profile().route.origin)
            && self.scope == prepared.history().scope
            && prefix_digest(prepared, self.through).is_ok_and(|digest| digest == self.digest)
    }
}

fn prefix_digest(prepared: &PreparedModelRequest, through: usize) -> Result<[u8; 32], SafeFailure> {
    let invalid = || projection_failure("provider_prefix_unavailable");
    let mut settings = prepared.settings().clone();
    settings.predecessor = None;
    settings.conversation = None;
    settings.input_tokens = None;
    projection_digest(
        b"owlagent:openai-responses-prefix:v1\0",
        &(
            prepared.profile(),
            prepared
                .history()
                .messages
                .get(..through)
                .ok_or_else(invalid)?,
            prepared.canonical_digests(through)?,
            ResponsesInstructions(prepared),
            prepared.tools(),
            prepared.output(),
            settings,
            prepared.headers(),
        ),
    )
}

/// Shared retained/request-local split for the wire projection and both reuse identities.
struct ResponsesInstructions<'a>(&'a PreparedModelRequest);

impl<'a> ResponsesInstructions<'a> {
    fn retained(&self) -> impl Iterator<Item = (usize, &'a TransientInstruction)> {
        let retained = self
            .0
            .instructions()
            .iter()
            .enumerate()
            .filter(|(_, item)| item.stability != InstructionStability::Dynamic);
        let mut ordered = Vec::new();
        // Local instructions cannot separate adjacent retained peers. A trim already carries
        // the original emitted order with only the rejected overlays removed.
        let reorder = self.0.overlay_trim_origin().is_none()
            && retained
                .clone()
                .zip(retained.clone().skip(1))
                .any(|((_, left), (_, right))| {
                    left.role == right.role && left.stability > right.stability
                });
        if reorder {
            ordered.extend(retained.clone());
            for peers in ordered.chunk_by_mut(|(_, left), (_, right)| left.role == right.role) {
                peers.sort_by_key(|(_, item)| item.stability);
            }
        }
        ordered
            .into_iter()
            .chain((!reorder).then_some(retained).into_iter().flatten())
    }

    fn local(&self) -> Result<Option<String>, SafeFailure> {
        let mut text = String::new();
        for item in self
            .0
            .instructions()
            .iter()
            .filter(|item| item.stability == InstructionStability::Dynamic)
        {
            let profile = self.0.profile();
            if profile.capabilities.request_local_instructions != Support::Yes {
                return Err(projection_failure("unsupported_request_local_instructions"));
            }
            if item.role.as_deref() != Some(instruction_role(profile, None)?) {
                return Err(projection_failure(
                    "unsupported_request_local_instruction_role",
                ));
            }
            for part in &item.content {
                let Some(part) = text_content(part) else {
                    return Err(projection_failure(
                        "unsupported_request_local_instruction_content",
                    ));
                };
                if !part.is_empty() {
                    if !text.is_empty() {
                        text.push_str("\n\n");
                    }
                    text.push_str(&part);
                }
            }
        }
        Ok((!text.is_empty()).then_some(text))
    }
}

impl Serialize for ResponsesInstructions<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_seq(self.retained().map(|(_, instruction)| instruction))
    }
}

pub(super) fn websocket_session(prepared: &PreparedModelRequest) -> Result<[u8; 32], SafeFailure> {
    let mut settings = prepared.settings().clone();
    settings.input_tokens = None;
    projection_digest(
        b"owlagent:openai-websocket-lane:v1\0",
        &(
            prepared.profile(),
            &prepared.history().scope,
            settings,
            ResponsesInstructions(prepared),
            prepared.tools(),
            prepared.output(),
            prepared.headers(),
        ),
    )
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub(super) enum InputSource {
    Overlay(usize),
    Request(PartTarget),
    Response(PartTarget),
    Generated,
}

pub(super) struct ResponsesRequest {
    pub(super) body: Value,
    pub(super) sources: Vec<InputSource>,
    pub(super) automatic_prefix: bool,
    pub(super) conversation: Option<ConversationDispatch>,
}

impl ResponsesRequest {
    pub(super) fn inline_target(&self, input: usize, content: usize) -> Option<MediaTarget> {
        let InputSource::Request(part) = *self.sources.get(input)? else {
            return None;
        };
        // Only image and file representations backed by actual inline bytes have these fields.
        let item = self
            .body
            .get("input")?
            .get(input)?
            .get("content")?
            .get(content)?;
        let inline = item.get("file_data").is_some()
            || item
                .get("image_url")
                .and_then(Value::as_str)
                .is_some_and(|url| url.starts_with("data:"));
        inline.then_some(MediaTarget { part, content })
    }
}

pub(super) fn responses(
    prepared: &PreparedModelRequest,
    options: &ResponsesOptions,
    transport: Transport,
    destination: [u8; 32],
) -> Result<ResponsesRequest, SafeFailure> {
    let settings = prepared.settings();
    if settings.thinking.is_some() || settings.duplex || settings.addition.is_some() {
        return Err(unsupported());
    }
    let explicit = PrefixLocator::explicit(prepared);
    let prefix = options.retained_prefix.as_ref().filter(|prefix| {
        let relevant = explicit.as_ref().map_or_else(
            || prefix.through != 0 && matches!(prefix.locator, PrefixLocator::Predecessor(_)),
            |locator| *locator == prefix.locator,
        );
        if !relevant {
            return false;
        }
        if prepared.suppress_retained_prefix() {
            return prefix.through == 0
                && !prepared.requires_predecessor()
                && prepared
                    .overlay_trim_origin()
                    .is_some_and(|original| prefix.matches(original, destination));
        }
        prefix.matches(prepared, destination)
    });
    if prefix.is_none() && (explicit.is_some() || prepared.requires_predecessor()) {
        return Err(projection_failure("provider_prefix_unavailable"));
    }
    let locator = prefix.map(|proof| &proof.locator);
    if prepared.requires_predecessor() && !matches!(locator, Some(PrefixLocator::Predecessor(_))) {
        return Err(projection_failure("provider_prefix_unavailable"));
    }
    let through = prefix.map_or(0, |prefix| prefix.through);
    let mut input = HistoryLower::new(Dialect::Responses);
    let instructions = ResponsesInstructions(prepared);
    if through == 0 {
        input.instructions(instructions.retained())?;
    }
    input.history(prepared, through)?;
    let mut body = json!({"model": prepared.profile().route.model_id, "input": input.items});
    if let Some(local) = instructions.local()? {
        body["instructions"] = local.into();
    }
    match transport {
        Transport::Http => body["stream"] = Value::Bool(true),
        Transport::WebSocket => body["type"] = json!("response.create"),
        Transport::InMemory => return Err(unsupported()),
    }
    if options.background {
        if transport != Transport::Http {
            return Err(unsupported());
        }
        body["background"] = json!(true);
        body["store"] = json!(true);
    }
    if prepared.profile().capabilities.reasoning_replay == crate::Support::Yes {
        body["include"] = json!(["reasoning.encrypted_content"]);
    }
    if let Some(value) = settings.reasoning.as_deref() {
        body["reasoning"] = json!({"effort": value});
    }
    if let Some(mode) = settings.reasoning_mode {
        body["reasoning"]["mode"] = json!(mode);
    }
    if prepared.profile().route.origin.api_family == "responses"
        && let Some(tier) = &settings.service_tier
    {
        body["service_tier"] = json!(tier);
    }
    match locator {
        Some(PrefixLocator::Predecessor(id)) => body["previous_response_id"] = json!(id),
        Some(PrefixLocator::Conversation(id)) => body["conversation"] = json!(id),
        None => (),
    }
    if let Some(value) = cache_key(prepared, options.prompt_cache_key) {
        body["prompt_cache_key"] = json!(value);
    }
    if let Some(retention) = settings.prompt_cache_retention {
        body["prompt_cache_retention"] = retention.as_str().into();
    }
    if let Some(value) = settings.max_output_tokens {
        body["max_output_tokens"] = value.into();
    }
    lower_tools_output(prepared, &mut body, Dialect::Responses)?;
    let conversation = prefix.and_then(|prefix| {
        let state = prefix.conversation_use.as_ref()?.clone();
        let origin = prepared.overlay_trim_origin();
        Some(ConversationDispatch {
            state,
            prepared: origin.unwrap_or(prepared).clone(),
            is_trim: origin.is_some(),
            empty: prefix.through == 0,
        })
    });
    Ok(ResponsesRequest {
        body,
        sources: input.sources,
        automatic_prefix: explicit.is_none() && prefix.is_some(),
        conversation,
    })
}

pub(super) fn chat(
    prepared: &PreparedModelRequest,
    options: &ChatCompletionsOptions,
) -> Result<Value, SafeFailure> {
    let settings = prepared.settings();
    if settings.predecessor.is_some()
        || settings.conversation.is_some()
        || prepared.requires_predecessor()
        || settings.thinking.is_some()
        || settings.duplex
        || settings.deferral.is_some()
        || settings.addition.is_some()
        || settings.search.is_some()
    {
        return Err(unsupported());
    }
    let mut history = HistoryLower::new(Dialect::Chat);
    history.instructions(prepared.instructions().iter().enumerate())?;
    history.history(prepared, 0)?;
    let mut body = json!({"model": prepared.profile().route.model_id, "messages": history.items, "n": 1, "stream": true});
    if options.include_usage {
        body["stream_options"] = json!({"include_usage": true});
    }
    if let Some(value) = settings.max_output_tokens {
        body["max_completion_tokens"] = value.into();
    }
    if let Some(value) = settings.reasoning.as_deref() {
        body["reasoning_effort"] = json!(value);
    }
    if let Some(tier) = &settings.service_tier {
        body["service_tier"] = json!(tier);
    }
    if let Some(value) = cache_key(prepared, options.prompt_cache_key) {
        body["prompt_cache_key"] = json!(value);
    }
    if let Some(retention) = settings.prompt_cache_retention {
        body["prompt_cache_retention"] = retention.as_str().into();
    }
    lower_tools_output(prepared, &mut body, Dialect::Chat)?;
    Ok(body)
}

fn unsupported() -> SafeFailure {
    projection_failure("unsupported_openai_projection")
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum Dialect {
    Responses,
    Chat,
}

fn lower_tools_output(
    prepared: &PreparedModelRequest,
    body: &mut Value,
    dialect: Dialect,
) -> Result<(), SafeFailure> {
    let (output_tools, forced_choice) = match prepared.output() {
        OutputRequirement::OutputTool {
            declarations,
            forced_choice,
        } => (declarations.as_slice(), forced_choice.as_ref()),
        OutputRequirement::Native { schema } => {
            let format = match (schema, dialect) {
                (Some(schema), Dialect::Chat) => {
                    json!({"type":"json_schema","json_schema":{"name":"owlagent_output","schema": schema}})
                }
                (Some(schema), Dialect::Responses) => {
                    json!({"type":"json_schema","name":"owlagent_output","schema": schema})
                }
                (None, _) => json!({"type":"json_object"}),
            };
            match dialect {
                Dialect::Chat => body["response_format"] = format,
                Dialect::Responses => body["text"] = json!({"format":format}),
            }
            (&[][..], None)
        }
        _ => (&[][..], None),
    };
    let tools = prepared
        .tools()
        .iter()
        .chain(output_tools)
        .map(|tool| lower_tool(tool, dialect, prepared.profile().capabilities.strict_tools))
        .collect::<Result<Vec<_>, _>>()?;
    if !tools.is_empty() {
        body["tools"] = Value::Array(tools);
    }
    let settings = prepared.settings();
    if let Some(value) = settings.parallel_tools {
        body["parallel_tool_calls"] = json!(value);
    }
    let named = |name: &str| match dialect {
        Dialect::Chat => json!({"type":"function","function":{"name":name}}),
        Dialect::Responses => json!({"type":"function","name":name}),
    };
    let choice = forced_choice.map(|name| named(name)).or_else(|| {
        settings.tool_choice.as_ref().map(|choice| match choice {
            ToolChoice::Auto => json!("auto"),
            ToolChoice::None => json!("none"),
            ToolChoice::Required => json!("required"),
            ToolChoice::Named(name) => prepared
                .tools()
                .iter()
                .find_map(|tool| match tool {
                    ToolDefinition::Native {
                        name: native_name,
                        kind,
                        ..
                    } if native_name == name => Some(json!({"type":kind})),
                    _ => None,
                })
                .unwrap_or_else(|| named(name)),
        })
    });
    if let Some(choice) = choice {
        body["tool_choice"] = choice;
    }
    Ok(())
}

fn cache_key(prepared: &PreparedModelRequest, policy: PromptCacheKeyPolicy) -> Option<String> {
    prepared.settings().prompt_cache_key.clone().or_else(|| {
        (policy == PromptCacheKeyPolicy::Auto
            && prepared.profile().capabilities.prompt_cache_key == Support::Yes)
            .then(|| ModelAffinity::from_thread(&prepared.history().scope.thread_id).to_string())
    })
}

fn lower_tool(
    tool: &ToolDefinition,
    dialect: Dialect,
    strict_capability: Support,
) -> Result<Value, SafeFailure> {
    match tool {
        ToolDefinition::Native { kind, options, .. } => {
            if dialect != Dialect::Responses
                || !matches!(
                    kind.as_str(),
                    "tool_search"
                        | "mcp"
                        | "web_search"
                        | "web_search_preview"
                        | "file_search"
                        | "code_interpreter"
                        | "image_generation"
                )
            {
                return Err(unsupported());
            }
            let mut definition = options.as_object().cloned().ok_or_else(unsupported)?;
            if kind == "tool_search" && !super::responses::server_search(options)
                || kind == "mcp" && options["require_approval"] != "never"
                || definition.insert("type".into(), json!(kind)).is_some()
            {
                return Err(unsupported());
            }
            Ok(Value::Object(definition))
        }
        ToolDefinition::Function {
            name,
            description,
            input_schema,
            strict,
            defer_loading,
        } => {
            let mut function = json!({"name":name,"parameters":input_schema,"strict":strict.enabled(strict_capability)});
            if let Some(description) = description {
                function["description"] = json!(description);
            }
            if dialect == Dialect::Chat {
                return Ok(json!({"type":"function","function":function}));
            }
            function["type"] = json!("function");
            if *defer_loading {
                function["defer_loading"] = json!(true);
            }
            Ok(function)
        }
    }
}

#[derive(Default)]
struct ReasoningReplay<'a> {
    summaries: Vec<(Option<u64>, &'a str)>,
    raw: Vec<(Option<u64>, &'a str)>,
    encrypted: Option<EncryptedReplay<'a>>,
    public: Option<(usize, &'a str)>,
    required: bool,
    invalid: bool,
}

struct EncryptedReplay<'a> {
    index: usize,
    payload: &'a BytesValue,
    attached_to: Option<usize>,
}

impl ReasoningReplay<'_> {
    fn wire_item(&mut self) -> Result<Option<(usize, Value)>, SafeFailure> {
        self.summaries.sort_by_key(|(index, _)| *index);
        self.raw.sort_by_key(|(index, _)| *index);
        let item = self.encrypted.as_ref().and_then(|encrypted| {
            if self.invalid || encrypted.attached_to != self.public.map(|(index, _)| index) {
                return None;
            }
            let item = replay_reasoning(encrypted.payload).ok()?;
            let matches = |key, kind, normalized: &[(Option<u64>, &str)]| {
                let parts = item[key].as_array().map_or(&[][..], Vec::as_slice);
                parts.len() == normalized.len()
                    && parts.iter().zip(normalized).enumerate().all(
                        |(index, (raw, (order, text)))| {
                            *order == Some(index as u64)
                                && raw["type"] == kind
                                && raw["text"].as_str() == Some(*text)
                        },
                    )
            };
            if !matches("summary", "summary_text", &self.summaries)
                || !matches("content", "reasoning_text", &self.raw)
                || self
                    .public
                    .is_some_and(|(_, value)| item["encrypted_content"].as_str() != Some(value))
            {
                return None;
            }
            Some((encrypted.index, item))
        });
        if item.is_none()
            && self.required
            && (self.invalid || self.encrypted.is_some() || self.public.is_some())
        {
            return Err(projection_failure("required_replay_unavailable"));
        }
        Ok(item)
    }
}

fn reasoning_index(part: &ResponsePart) -> Option<u64> {
    let annotations = match part {
        ResponsePart::Reasoning {
            kind: ReasoningTextKind::Summary,
            provenance,
            annotations,
            ..
        } if provenance == "openai_responses" => annotations,
        ResponsePart::PrivateReasoning(part) => &part.annotations,
        ResponsePart::PublicEncryptedReasoning(part) => &part.annotations,
        _ => return None,
    };
    annotations.get(REASONING_ITEM)?.as_u64()
}

fn replay_reasoning(payload: &BytesValue) -> Result<Value, SafeFailure> {
    let BytesValue::Inline(payload) = payload else {
        return Err(unsupported());
    };
    let item: Value = serde_json::from_slice(payload.as_ref()).map_err(|_| unsupported())?;
    if item["type"] != "reasoning"
        || item["id"].as_str().is_none_or(str::is_empty)
        || !item["summary"].is_array()
        || item["encrypted_content"].as_str().is_none_or(str::is_empty)
    {
        return Err(unsupported());
    }
    Ok(item)
}

fn collect_reasoning<'a>(
    parts: &'a [ResponsePart],
    message: usize,
    required: &BTreeSet<PartTarget>,
) -> Result<BTreeMap<u64, ReasoningReplay<'a>>, SafeFailure> {
    let mut groups = BTreeMap::<_, ReasoningReplay<'_>>::new();
    for (index, part) in parts.iter().enumerate() {
        let required = required.contains(&PartTarget {
            message,
            part: index,
        });
        if let ResponsePart::OpaqueReplayArtifact(artifact) = part
            && artifact.kind == REASONING_REPLAY_ARTIFACT
        {
            let target = artifact.associated_parts.start as usize;
            let linked = parts.get(target).and_then(|part| {
                let ResponsePart::PublicEncryptedReasoning(public) = part else {
                    return None;
                };
                let item = reasoning_index(part)?;
                let exact = artifact.associated_parts.end as usize == target + 1
                    && artifact.origin == public.origin;
                Some((item, exact))
            });
            if let Some((item, exact)) = linked {
                let group = groups.entry(item).or_default();
                group.required |= required;
                if !exact
                    || group
                        .encrypted
                        .replace(EncryptedReplay {
                            index,
                            payload: &artifact.payload,
                            attached_to: Some(target),
                        })
                        .is_some()
                {
                    group.invalid = true;
                }
            } else if required {
                return Err(projection_failure("required_replay_unavailable"));
            }
        }
        let Some(item) = reasoning_index(part) else {
            continue;
        };
        let group = groups.entry(item).or_default();
        group.required |= required;
        match part {
            ResponsePart::Reasoning {
                kind,
                annotations,
                text,
                ..
            } => {
                let (group, key) = match kind {
                    ReasoningTextKind::Summary => (&mut group.summaries, REASONING_SUMMARY_INDEX),
                    ReasoningTextKind::Raw => (&mut group.raw, REASONING_RAW_INDEX),
                };
                group.push((annotations.get(key).and_then(Value::as_u64), text));
            }
            ResponsePart::PrivateReasoning(part) => {
                group.invalid |= group
                    .encrypted
                    .replace(EncryptedReplay {
                        index,
                        payload: &part.payload,
                        attached_to: None,
                    })
                    .is_some();
            }
            ResponsePart::PublicEncryptedReasoning(part) => {
                group.invalid |= group
                    .public
                    .replace((index, &part.encrypted_value))
                    .is_some();
            }
            _ => (),
        }
    }
    Ok(groups)
}

struct HistoryLower {
    dialect: Dialect,
    items: Vec<Value>,
    sources: Vec<InputSource>,
    calls: BTreeMap<CallKey, String>,
    ids: BTreeSet<String>,
}

impl HistoryLower {
    fn new(dialect: Dialect) -> Self {
        Self {
            dialect,
            items: Vec::new(),
            sources: Vec::new(),
            calls: BTreeMap::new(),
            ids: BTreeSet::new(),
        }
    }

    fn push(&mut self, item: Value, source: InputSource) {
        self.items.push(item);
        self.sources.push(source);
    }

    fn instructions<'a>(
        &mut self,
        instructions: impl Iterator<Item = (usize, &'a TransientInstruction)>,
    ) -> Result<(), SafeFailure> {
        for (index, instruction) in instructions {
            if instruction
                .content
                .iter()
                .all(|part| matches!(part, Content::Text(text) if text.is_empty()))
            {
                continue;
            }
            let role = instruction
                .role
                .as_deref()
                .expect("prepared instruction role");
            if !matches!(role, "system" | "developer") {
                return Err(unsupported());
            }
            self.message(role, &instruction.content, InputSource::Overlay(index))?;
        }
        Ok(())
    }

    fn history(&mut self, prepared: &PreparedModelRequest, skip: usize) -> Result<(), SafeFailure> {
        for (message, entry) in prepared.history().messages.iter().enumerate() {
            let emit = message >= skip;
            match entry {
                Message::Request(request) if emit => {
                    for (part, entry) in request.parts.iter().enumerate() {
                        let source = InputSource::Request(PartTarget { message, part });
                        match entry {
                            RequestPart::Instructions { content, .. } => {
                                let role = prepared
                                    .history_instruction_role()
                                    .expect("prepared history instruction role");
                                self.message(role, content, source)?;
                            }
                            RequestPart::UserInput { content, .. }
                            | RequestPart::Continuation {
                                context: content, ..
                            }
                            | RequestPart::RetryPrompt {
                                call: None,
                                content,
                                ..
                            } => self.message("user", content, source)?,
                            RequestPart::ToolReturn(reply) => self.reply(
                                &reply.call,
                                &reply.content,
                                Some(&reply.disposition),
                                source,
                            )?,
                            RequestPart::RetryPrompt {
                                call: Some(call),
                                content,
                                ..
                            } => self.reply(call, content, None, source)?,
                        }
                    }
                }
                Message::Request(request) => {
                    // Do not allow a later return to bind a slot already handled in the prefix.
                    for part in &request.parts {
                        if let RequestPart::ToolReturn(reply) = part {
                            self.calls.remove(&reply.call);
                        }
                        if let RequestPart::RetryPrompt {
                            call: Some(call), ..
                        } = part
                        {
                            self.calls.remove(call);
                        }
                    }
                }
                Message::Response(response) => {
                    self.response(message, &response.parts, emit, prepared.required_parts())?;
                }
            }
        }
        Ok(())
    }

    fn message(
        &mut self,
        role: &str,
        content: &[Content],
        source: InputSource,
    ) -> Result<(), SafeFailure> {
        if content.is_empty() {
            return Ok(());
        }
        if !matches!(role, "system" | "developer" | "user" | "assistant") {
            return Err(unsupported());
        }
        let values = content
            .iter()
            .map(|part| lower_content(part, role, self.dialect))
            .collect::<Result<Vec<_>, _>>()?;
        self.push(json!({"role":role,"content":values}), source);
        Ok(())
    }

    fn reply(
        &mut self,
        key: &CallKey,
        content: &[Content],
        disposition: Option<&owlagent_core::CallDisposition>,
        source: InputSource,
    ) -> Result<(), SafeFailure> {
        let id = self
            .calls
            .remove(key)
            .ok_or_else(|| projection_failure("orphan_openai_tool_return"))?;
        let fallback = || {
            disposition
                .map_or_else(|| json!("retry requested"), |value| json!(value))
                .to_string()
        };
        let (text, text_output) = if content.is_empty() {
            (fallback(), true)
        } else if let Some(owlagent_core::CallDisposition::Denied { reason: code }) = disposition {
            let untrusted_content = content
                .iter()
                .map(text_content)
                .collect::<Option<Vec<_>>>()
                .ok_or_else(unsupported)?;
            (
                json!({"status":"denied","code":code,"untrusted_content":untrusted_content})
                    .to_string(),
                true,
            )
        } else {
            let text = content
                .iter()
                .map(text_content)
                .collect::<Option<Vec<_>>>()
                .map_or_default(|pieces| pieces.join("\n"));
            (text, false)
        };
        let body = match self.dialect {
            Dialect::Chat => {
                if !content.is_empty() && content.iter().any(|part| text_content(part).is_none()) {
                    return Err(unsupported());
                }
                json!({"role":"tool","tool_call_id":id,"content":text})
            }
            Dialect::Responses => {
                let output = if text_output {
                    json!(text)
                } else {
                    json!(
                        content
                            .iter()
                            .map(|part| lower_content(part, "user", self.dialect))
                            .collect::<Result<Vec<_>, _>>()?
                    )
                };
                json!({"type":"function_call_output","call_id":id,"output":output})
            }
        };
        self.push(body, source);
        Ok(())
    }

    fn call_id(
        &mut self,
        key: &CallKey,
        provider_id: Option<&str>,
        emit: bool,
    ) -> Result<String, SafeFailure> {
        let id = if !emit {
            // Retained calls have their existing provider IDs, not IDs we would synthesize on replay.
            let id = provider_id.ok_or_else(unsupported)?;
            if self.calls.values().any(|active| active == id) {
                return Err(unsupported());
            }
            self.ids.insert(id.to_owned());
            id.to_owned()
        } else if let Some(id) = provider_id.filter(|id| !self.ids.contains(*id)) {
            self.ids.insert(id.to_owned());
            id.to_owned()
        } else {
            let mut suffix = 0_u32;
            loop {
                let seed = if suffix == 0 {
                    serde_json::to_vec(key)
                } else {
                    serde_json::to_vec(&(key, suffix))
                }
                .map_err(|_| unsupported())?;
                let id = format!(
                    "call_{}",
                    uuid::Uuid::new_v5(&uuid::uuid!("79db290e-b446-4147-b3c4-cdf1089a939c"), &seed)
                        .simple()
                );
                if self.ids.insert(id.clone()) {
                    break id;
                }
                suffix = suffix.checked_add(1).ok_or_else(unsupported)?;
            }
        };
        if id.is_empty() || self.calls.insert(key.clone(), id.clone()).is_some() {
            return Err(unsupported());
        }
        Ok(id)
    }

    fn response(
        &mut self,
        message: usize,
        parts: &[ResponsePart],
        emit: bool,
        required: &BTreeSet<PartTarget>,
    ) -> Result<(), SafeFailure> {
        let mut response_ids = BTreeSet::new();
        let mut reasoning = if emit && self.dialect == Dialect::Responses {
            collect_reasoning(parts, message, required)?
        } else {
            BTreeMap::new()
        };
        let mut chat_calls = Vec::new();
        let mut chat_content = Vec::new();
        for (index, part) in parts.iter().enumerate() {
            let source = InputSource::Response(PartTarget {
                message,
                part: index,
            });
            if emit
                && self.dialect == Dialect::Responses
                && let Some(item) = reasoning_index(part)
            {
                if let Some(mut group) = reasoning.remove(&item) {
                    if let Some((index, wire_item)) = group.wire_item()? {
                        self.push(
                            wire_item,
                            InputSource::Response(PartTarget {
                                message,
                                part: index,
                            }),
                        );
                    } else {
                        let summary: Vec<_> = group
                            .summaries
                            .into_iter()
                            .map(|(_, text)| Content::Text(text.into()))
                            .collect();
                        self.message("assistant", &summary, source)?;
                    }
                }
                continue;
            }
            let call = match part {
                ResponsePart::ToolCall(call) => Some((
                    &call.key,
                    call.provider_call_id.as_deref(),
                    &call.tool_name,
                    call.arguments.as_ref(),
                )),
                ResponsePart::OutputCall(call) => Some((
                    &call.key,
                    call.provider_call_id.as_deref(),
                    &call.output_name,
                    call.arguments.as_ref(),
                )),
                _ => None,
            };
            if let Some((key, provider_id, name, arguments)) = call {
                if provider_id.is_some_and(|id| id.is_empty() || !response_ids.insert(id)) {
                    return Err(unsupported());
                }
                let id = self.call_id(key, provider_id, emit)?;
                if emit {
                    let arguments = arguments.map_or_else(String::new, |value| match value {
                        CallArguments::Json(value) => value.to_string(),
                        CallArguments::InvalidRaw(raw) => raw.clone(),
                    });
                    match self.dialect {
                        Dialect::Chat => chat_calls.push(json!({"id":id,"type":"function","function":{"name":name,"arguments": arguments}})),
                        Dialect::Responses => self.push(json!({"type":"function_call","call_id":id,"name":name,"arguments":arguments}), source),
                    }
                }
            } else if emit {
                // Generated bytes are a local projection of the completed native item,
                // not a separate assistant image input.
                if self.dialect == Dialect::Responses
                    && matches!(part, ResponsePart::Content(Content::Image { .. }))
                    && matches!(&parts[..index], [.., ResponsePart::NativeToolResult(result)] if result.payload["type"] == "image_generation_call")
                {
                    continue;
                }
                self.response_content(part, source, &mut chat_content)?;
            }
        }
        if !chat_calls.is_empty() || !chat_content.is_empty() {
            let mut item = json!({"role":"assistant","content":if chat_content.is_empty() { Value::Null } else { Value::Array(chat_content) }});
            if !chat_calls.is_empty() {
                item["tool_calls"] = json!(chat_calls);
            }
            self.push(item, InputSource::Generated);
        }
        Ok(())
    }

    fn response_content(
        &mut self,
        part: &ResponsePart,
        source: InputSource,
        chat_content: &mut Vec<Value>,
    ) -> Result<(), SafeFailure> {
        match (self.dialect, part) {
            (Dialect::Chat, ResponsePart::Content(value)) => {
                chat_content.push(lower_content(value, "assistant", self.dialect)?);
            }
            (
                Dialect::Chat,
                ResponsePart::Reasoning {
                    kind: ReasoningTextKind::Summary,
                    text,
                    ..
                },
            ) => {
                chat_content.push(json!({"type":"text","text":text}));
            }
            (Dialect::Responses, ResponsePart::Content(value)) => {
                self.message("assistant", std::slice::from_ref(value), source)?;
            }
            (
                Dialect::Responses,
                ResponsePart::Reasoning {
                    kind: ReasoningTextKind::Summary,
                    text,
                    ..
                },
            ) => {
                self.message("assistant", &[Content::Text(text.clone())], source)?;
            }
            (Dialect::Responses, ResponsePart::PrivateReasoning(part)) => {
                self.push(replay_reasoning(&part.payload)?, source);
            }
            (Dialect::Responses, ResponsePart::OpaqueReplayArtifact(part))
                if part.kind == REASONING_REPLAY_ARTIFACT => {}
            (Dialect::Responses, ResponsePart::NativeToolCall(call)) => {
                let kind = call.payload["type"].as_str().ok_or_else(unsupported)?;
                if super::responses::native_kind(kind) != Some(call.kind.as_str())
                    || (call.payload["id"] != call.provider_call_id
                        && !(kind == "tool_search_call" && call.payload["id"].is_null()))
                    || kind == "tool_search_call" && !super::responses::server_search(&call.payload)
                    || (call.payload["status"] != "completed"
                        && !(call.kind == "mcp" && call.payload["status"].is_null()))
                {
                    return Err(unsupported());
                }
                self.push(call.payload.clone(), source);
            }
            (Dialect::Responses, ResponsePart::NativeToolResult(result))
                if result.payload["type"] == "tool_search_output" =>
            {
                if !super::responses::server_search(&result.payload)
                    || !result.payload["tools"].is_array()
                {
                    return Err(unsupported());
                }
                self.push(result.payload.clone(), source);
            }
            (Dialect::Responses, ResponsePart::NativeToolResult(_)) => (), // The completed native item carries the result.
            _ => return Err(unsupported()),
        }
        Ok(())
    }
}

fn text_content(value: &Content) -> Option<Cow<'_, str>> {
    match value {
        Content::Text(text)
        | Content::Speech {
            transcript: text, ..
        } => Some(Cow::Borrowed(text)),
        Content::Structured { value, .. } => Some(Cow::Owned(value.to_string())),
        _ => None,
    }
}

fn lower_content(value: &Content, role: &str, dialect: Dialect) -> Result<Value, SafeFailure> {
    if let Some(text) = text_content(value) {
        return Ok(match (dialect, role) {
            (Dialect::Responses, "assistant") => {
                json!({"type":"output_text","text":text,"annotations":[]})
            }
            (Dialect::Responses, _) => json!({"type":"input_text","text":text}),
            (Dialect::Chat, _) => json!({"type":"text","text":text}),
        });
    }
    if role != "user" {
        return Err(unsupported());
    }
    match value {
        Content::Image {
            media_type,
            source,
            detail,
        } => {
            let url = match source {
                MediaSource::Url(url) => url.clone(),
                MediaSource::Bytes(BytesValue::Inline(data)) => format!(
                    "data:{media_type};base64,{}",
                    STANDARD.encode(data.as_ref())
                ),
                MediaSource::Bytes(BytesValue::Ref(_)) => return Err(unsupported()),
            };
            let mut image = Map::new();
            match dialect {
                Dialect::Responses => {
                    image.insert("type".into(), json!("input_image"));
                    image.insert("image_url".into(), json!(url));
                    image.insert("detail".into(), json!(detail.as_deref().unwrap_or("auto")));
                    Ok(Value::Object(image))
                }
                Dialect::Chat => {
                    image.insert("url".into(), json!(url));
                    if let Some(detail) = detail {
                        image.insert("detail".into(), json!(detail));
                    }
                    Ok(json!({"type":"image_url","image_url":image}))
                }
            }
        }
        Content::Audio {
            source: MediaSource::Bytes(BytesValue::Inline(data)),
            format: Some(format),
            ..
        } if dialect == Dialect::Chat => Ok(
            json!({"type":"input_audio","input_audio":{"data":STANDARD.encode(data.as_ref()),"format":format}}),
        ),
        Content::Document {
            source,
            media_type,
            display_name,
        } if dialect == Dialect::Responses => match source {
            MediaSource::Url(url) => Ok(json!({"type":"input_file","file_url":url})),
            MediaSource::Bytes(BytesValue::Inline(data)) => Ok(
                json!({"type":"input_file","filename":display_name.as_deref().unwrap_or("document"),"file_data":format!("data:{media_type};base64,{}", STANDARD.encode(data.as_ref()))}),
            ),
            MediaSource::Bytes(BytesValue::Ref(_)) => Err(unsupported()),
        },
        Content::ProviderFile { file_id, .. } if dialect == Dialect::Responses => {
            Ok(json!({"type":"input_file","file_id":file_id}))
        }
        _ => Err(unsupported()),
    }
}
