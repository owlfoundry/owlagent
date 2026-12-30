use std::collections::BTreeSet;

use owlagent_core::{
    Content, MediaSource, Message, ModelResponse, ReasoningTextKind, RequestPart, ResponsePart,
    SafeFailure,
};
use serde_json::{Value, json};

use crate::{
    CacheTtl, InstructionStability, OutputRequirement, PreparedModelRequest, PromptCacheConfig,
    Support, ToolChoice, ToolDefinition,
    projection::{projection_digest, projection_failure},
    stream::REPLAY_BINDING,
};

use super::super::history::{
    Call, Reply, authenticated_url, batch, bytes, output_limit, plain_part, portable_text, private,
    required, turn, unsupported,
};
use super::{MessagesOptions, decode::PausedTurn};

#[expect(
    clippy::too_many_lines,
    reason = "assemble one provider request with all projection settings"
)]
pub(super) fn request(
    prepared: &PreparedModelRequest,
    options: &MessagesOptions,
    partial: Option<&PausedTurn>,
) -> Result<Value, SafeFailure> {
    let settings = prepared.settings();
    let cache = settings.anthropic_cache.unwrap_or(options.prompt_cache);
    let capabilities = &prepared.profile().capabilities;
    if cache != PromptCacheConfig::OFF && capabilities.cache_breakpoints != Support::Yes {
        return Err(projection_failure("unsupported_anthropic_cache"));
    }
    let limit = capabilities.max_cache_breakpoints.unwrap_or(4).min(4) as usize;
    let output = output_limit(prepared)?
        .ok_or_else(|| projection_failure("anthropic_max_tokens_required"))?;
    let mut body =
        json!({"model": prepared.profile().route.model_id, "max_tokens": output, "stream": true});
    tools(prepared, &mut body)?;
    if let Some(speed) = &settings.service_tier {
        body["speed"] = json!(speed);
        if speed == "fast"
            && prepared.profile().route.model_id == "claude-opus-5"
            && !options.beta.as_deref().is_some_and(|beta| {
                beta.split(',')
                    .any(|option| option.trim() == "fast-mode-2026-02-01")
            })
        {
            return Err(projection_failure("anthropic_fast_mode_requires_beta"));
        }
    }
    if let Some(thinking) = &settings.thinking {
        body["thinking"] = match thinking.as_str() {
            "disabled" => json!({"type":"disabled"}),
            "adaptive" => json!({"type":"adaptive"}),
            value => {
                let budget = value
                    .parse::<u64>()
                    .ok()
                    .filter(|&budget| budget >= 1024 && budget < output)
                    .ok_or_else(unsupported)?;
                json!({"type":"enabled", "budget_tokens": budget})
            }
        };
        if thinking != "disabled"
            && matches!(body["tool_choice"]["type"].as_str(), Some("tool" | "any"))
        {
            return Err(projection_failure(
                "anthropic_thinking_tool_choice_conflict",
            ));
        }
    }
    let mut system = Vec::new();
    let mut static_tail = None;
    let mut dynamic_system = false;
    for instruction in prepared.instructions() {
        if instruction.role.as_deref() != Some("system") {
            return Err(unsupported());
        }
        let start = system.len();
        dynamic_system |= instruction.stability == InstructionStability::Dynamic;
        for content in &instruction.content {
            if !matches!(content, Content::Text(text) if text.is_empty()) {
                system.push(system_block(content)?);
            }
        }
        if !dynamic_system
            && instruction.stability == InstructionStability::Static
            && system.len() > start
        {
            static_tail = Some(system.len() - 1);
        }
    }
    let mut turns = Vec::new();
    let mut pending = Vec::new();
    let mut ephemeral = BTreeSet::new();
    for (index, message) in prepared.history().messages.iter().enumerate() {
        match message {
            Message::Request(request) => {
                let (replies, parts) = batch(request, pending.len())?;
                let mut user = settle(&pending, replies)?;
                pending.clear();
                let (turn_index, offset) = turns
                    .last()
                    .filter(|turn: &&Value| turn["role"] == "user")
                    .map_or((turns.len(), 0), |turn| {
                        (
                            turns.len() - 1,
                            turn["content"].as_array().map_or(0, Vec::len),
                        )
                    });
                for part in parts {
                    let annotations = match part {
                        RequestPart::Instructions { annotations, .. }
                        | RequestPart::UserInput { annotations, .. }
                        | RequestPart::RetryPrompt { annotations, .. }
                        | RequestPart::Continuation { annotations, .. } => annotations,
                        RequestPart::ToolReturn(part) => &part.annotations,
                    };
                    let dynamic = annotations
                        .get("owlagent.cache_ephemeral")
                        .is_some_and(|value| value == true);
                    let (instruction, content) = plain_part(part)?;
                    if instruction {
                        system.extend(
                            content
                                .iter()
                                .map(system_block)
                                .collect::<Result<Vec<_>, _>>()?,
                        );
                    } else {
                        if dynamic {
                            ephemeral.extend(
                                (user.len()..user.len() + content.len())
                                    .map(|index| (turn_index, offset + index)),
                            );
                        }
                        user.extend(content.iter().map(block).collect::<Result<Vec<_>, _>>()?);
                    }
                }
                turn(&mut turns, "user", "content", user, true);
            }
            Message::Response(response) => {
                if !pending.is_empty() {
                    return Err(projection_failure("invalid_tool_reply_batch"));
                }
                let assistant = assistant(prepared, options, response, index, &mut pending)?;
                // Each signed replay group retains the original message boundary.
                turn(&mut turns, "assistant", "content", assistant, false);
            }
        }
    }
    if !pending.is_empty() {
        return Err(projection_failure("invalid_tool_reply_batch"));
    }
    if turns.first().is_none_or(|turn| turn["role"] != "user") {
        return Err(projection_failure("anthropic_user_message_required"));
    }
    if !system.is_empty() {
        body["system"] = Value::Array(system);
    }
    body["messages"] = Value::Array(turns);
    if cache != PromptCacheConfig::OFF && limit > 0 {
        mark_cache(&mut body, cache, limit, static_tail, &ephemeral);
    }
    if let Some(paused) = partial {
        if let Some(container) = &paused.container {
            body["container"] = container.as_str().into();
        }
        body["messages"]
            .as_array_mut()
            .expect("built messages")
            .push(json!({"role":"assistant","content":paused.blocks}));
    }
    Ok(body)
}

fn tools(prepared: &PreparedModelRequest, body: &mut Value) -> Result<(), SafeFailure> {
    let (out, force) = match prepared.output() {
        OutputRequirement::OutputTool {
            declarations,
            forced_choice,
        } => (declarations.as_slice(), forced_choice.as_deref()),
        OutputRequirement::Native {
            schema: Some(schema),
        } => {
            body["output_config"] = json!({"format": {"type":"json_schema", "schema":schema}});
            (&[][..], None)
        }
        OutputRequirement::Native { schema: None } => return Err(unsupported()),
        _ => (&[][..], None),
    };
    let mut tools = Vec::new();
    for tool in prepared.tools().iter().chain(out) {
        let item = match tool {
            ToolDefinition::Function {
                name,
                input_schema,
                description,
                strict,
                defer_loading,
            } => {
                if !input_schema.is_object() {
                    return Err(unsupported());
                }
                let mut item = json!({"name":name, "input_schema":input_schema});
                if let Some(description) = description {
                    item["description"] = json!(description);
                }
                if strict.enabled(prepared.profile().capabilities.strict_tools) {
                    item["strict"] = json!(true);
                }
                if *defer_loading {
                    item["defer_loading"] = json!(true);
                }
                item
            }
            ToolDefinition::Native {
                name,
                kind,
                options,
            } => {
                // The wire name is fixed by the versioned server declaration. Encrypted
                // search results and other server tools have no supported replay contract.
                if !matches!(kind.as_str(), "code_execution_20250522" | "code_execution")
                    || name != "code_execution"
                {
                    return Err(unsupported());
                }
                let mut definition = options.as_object().cloned().ok_or_else(unsupported)?;
                if definition.contains_key("type")
                    || definition.contains_key("name")
                    || definition.contains_key("cache_control")
                {
                    return Err(unsupported());
                }
                definition.insert("type".into(), json!("code_execution_20250522"));
                definition.insert("name".into(), json!(name));
                Value::Object(definition)
            }
        };
        tools.push(item);
    }
    if let Some(name) = force {
        if matches!(
            &prepared.settings().tool_choice,
            Some(ToolChoice::None | ToolChoice::Named(_))
        ) {
            return Err(unsupported());
        }
        body["tool_choice"] = json!({"type":"tool", "name":name});
    } else if let Some(choice) = &prepared.settings().tool_choice {
        body["tool_choice"] = match choice {
            ToolChoice::Auto => json!({"type":"auto"}),
            ToolChoice::None => json!({"type":"none"}),
            ToolChoice::Required => json!({"type":"any"}),
            ToolChoice::Named(name) => json!({"type":"tool", "name":name}),
        };
    }
    if let Some(parallel) = prepared.settings().parallel_tools {
        if tools.is_empty() || body["tool_choice"]["type"] == "none" {
            return Err(unsupported());
        }
        if body["tool_choice"].is_null() {
            body["tool_choice"] = json!({"type":"auto"});
        }
        body["tool_choice"]["disable_parallel_tool_use"] = json!(!parallel);
    }
    if !tools.is_empty() {
        body["tools"] = json!(tools);
    }
    Ok(())
}

fn system_block(content: &Content) -> Result<Value, SafeFailure> {
    let text = portable_text(content).ok_or_else(unsupported)?;
    Ok(json!({"type":"text", "text":text}))
}

fn block(content: &Content) -> Result<Value, SafeFailure> {
    let (kind, mime, source) = match content {
        Content::Image {
            media_type,
            source,
            detail: None,
        } if matches!(
            media_type.as_str(),
            "image/jpeg" | "image/png" | "image/gif" | "image/webp"
        ) =>
        {
            ("image", media_type, source)
        }
        Content::Document {
            media_type, source, ..
        } if media_type == "application/pdf" => ("document", media_type, source),
        _ => return system_block(content),
    };
    let source = match source {
        MediaSource::Bytes(value) => {
            json!({"type":"base64", "media_type":mime, "data":bytes(value)?})
        }
        MediaSource::Url(url) if authenticated_url(url, "https") => {
            json!({"type":"url", "url":url})
        }
        MediaSource::Url(_) => return Err(unsupported()),
    };
    let mut item = json!({"type":kind,"source":source});
    if let Content::Document {
        display_name: Some(title),
        ..
    } = content
    {
        item["title"] = json!(title);
    }
    Ok(item)
}

#[derive(Clone, Copy, Eq, Ord, PartialEq, PartialOrd)]
enum CacheSite {
    Tool(usize),
    System(usize),
    Message(usize, usize),
}

fn mark_cache(
    body: &mut Value,
    cache: PromptCacheConfig,
    limit: usize,
    static_tail: Option<usize>,
    ephemeral: &BTreeSet<(usize, usize)>,
) {
    let tool = cache.tools.and_then(|ttl| {
        let index = body["tools"]
            .as_array()?
            .iter()
            .rposition(|tool| tool["defer_loading"] != true)?;
        Some((CacheSite::Tool(index), ttl))
    });
    let system = cache
        .system
        .zip(static_tail)
        .map(|(ttl, index)| (CacheSite::System(index), ttl));
    let messages = body["messages"].as_array().expect("built messages");
    let (latest, previous) = cache.messages.map_or((None, None), |ttl| {
        let (latest, previous) = message_tails(messages, ephemeral);
        (
            latest.map(|site| (site, ttl)),
            previous.map(|site| (site, ttl)),
        )
    });
    // First select by priority, then lift TTLs in actual provider evaluation order.
    let mut selected = [tool, system, latest, previous];
    let count = selected.iter().flatten().count().min(limit);
    selected.sort_by_key(Option::is_none); // Compact in priority order.
    selected[..count].sort_unstable_by_key(|entry| entry.map(|(site, _)| site));
    let mut ttl = CacheTtl::FiveMinutes;
    for (site, configured) in selected[..count].iter().rev().flatten().copied() {
        ttl = ttl.max(configured);
        let block = match site {
            CacheSite::Tool(index) => &mut body["tools"][index],
            CacheSite::System(index) => &mut body["system"][index],
            CacheSite::Message(message, block) => &mut body["messages"][message]["content"][block],
        };
        block["cache_control"] = match ttl {
            CacheTtl::FiveMinutes => json!({"type":"ephemeral"}),
            CacheTtl::OneHour => json!({"type":"ephemeral", "ttl":"1h"}),
        };
    }
}

fn message_tails(
    messages: &[Value],
    ephemeral: &BTreeSet<(usize, usize)>,
) -> (Option<CacheSite>, Option<CacheSite>) {
    fn blocks(message: &Value) -> &[Value] {
        message["content"].as_array().expect("built message blocks")
    }
    let tail = |index: usize, message: &Value| {
        blocks(message)
            .iter()
            .enumerate()
            .rev()
            .find_map(|(block_index, block)| {
                if ephemeral.contains(&(index, block_index)) {
                    return None;
                }
                let stable = match block["type"].as_str() {
                    Some("text") => block["text"].as_str().is_some_and(|text| !text.is_empty()),
                    Some("image" | "document" | "tool_use" | "tool_result") => true,
                    _ => false,
                };
                stable.then_some(block_index)
            })
    };
    let Some((latest, new_tail)) = messages
        .iter()
        .enumerate()
        .rev()
        .find_map(|(index, message)| tail(index, message).map(|block| (index, block)))
    else {
        return (None, None);
    };
    let prior = &messages[..latest];
    let old_tail = (|| {
        if messages[latest]["role"] != "user" {
            return None;
        }
        let assistant = prior
            .iter()
            .rposition(|message| message["role"] == "assistant")?;
        let old = prior[..assistant]
            .iter()
            .rposition(|message| message["role"] == "user")?;
        let tail = tail(old, &prior[old])?;
        let gap = blocks(&prior[old]).len() - tail - 1
            + prior[old + 1..]
                .iter()
                .map(|message| blocks(message).len())
                .sum::<usize>()
            + new_tail
            + 1;
        (gap >= 18).then_some(CacheSite::Message(old, tail))
    })();
    (Some(CacheSite::Message(latest, new_tail)), old_tail)
}

fn call_id(call: &Call<'_>) -> String {
    call.id.map_or_else(|| call.generated_id(), str::to_owned)
}

fn settle(calls: &[Call<'_>], replies: Vec<Reply<'_>>) -> Result<Vec<Value>, SafeFailure> {
    calls
        .iter()
        .zip(replies)
        .map(|(call, reply)| {
            let mut content = reply
                .content
                .iter()
                .map(block)
                .collect::<Result<Vec<_>, _>>()?;
            if !matches!(
                reply.disposition,
                Some(owlagent_core::CallDisposition::Returned)
            ) {
                content.insert(
                    0,
                    json!({"type":"text", "text":format!("Tool disposition: {}", reply.status())}),
                );
            }
            let mut value =
                json!({"type":"tool_result", "tool_use_id":call_id(call), "content":content});
            if reply.is_error() {
                value["is_error"] = json!(true);
            }
            Ok(value)
        })
        .collect()
}

fn assistant<'a>(
    prepared: &PreparedModelRequest,
    options: &MessagesOptions,
    response: &'a ModelResponse,
    message: usize,
    calls: &mut Vec<Call<'a>>,
) -> Result<Vec<Value>, SafeFailure> {
    let mut ids = BTreeSet::new();
    let mut result = Vec::new();
    let mut block_index = 0;
    let mut i = 0;
    while let Some(part) = response.parts.get(i) {
        if private_part(part) {
            let start = i;
            while response.parts.get(i).is_some_and(private_part) {
                i += 1;
            }
            match replay_group(&response.parts[start..i], start, block_index, options) {
                Some(parts) => {
                    block_index += parts.len();
                    result.extend(parts);
                }
                None if (start..i).any(|part| required(prepared, message, part)) => {
                    return Err(projection_failure("required_replay_unavailable"));
                }
                None => {}
            }
            continue;
        }
        let value = match part {
            ResponsePart::Content(value) => block(value)?,
            ResponsePart::Reasoning {
                kind: ReasoningTextKind::Summary,
                text,
                ..
            } => json!({"type":"text", "text":text}),
            ResponsePart::ToolCall(_) | ResponsePart::OutputCall(_) => {
                let call = Call::from_part(part)?;
                let input = call
                    .arguments
                    .ok_or_else(|| projection_failure("unrepresentable_historical_call"))?;
                let id = call_id(&call);
                if id.is_empty() || !ids.insert(id.clone()) {
                    return Err(projection_failure("ambiguous_tool_call_id"));
                }
                let value = json!({"type":"tool_use", "id":id, "name":call.name, "input":input});
                calls.push(call);
                value
            }
            ResponsePart::NativeToolCall(call)
                if call.payload["type"] == "server_tool_use"
                    && call.payload["id"] == call.provider_call_id =>
            {
                call.payload.clone()
            }
            ResponsePart::NativeToolResult(result)
                if result.payload["type"] != "web_search_tool_result"
                    && result.payload["tool_use_id"] == result.provider_call_id =>
            {
                result.payload.clone()
            }
            _ => return Err(unsupported()),
        };
        result.push(value);
        block_index += 1;
        i += 1;
    }
    Ok(result)
}

fn private_part(part: &ResponsePart) -> bool {
    matches!(
        part,
        ResponsePart::PrivateReasoning(_)
            | ResponsePart::ThoughtSignature(_)
            | ResponsePart::PublicEncryptedReasoning(_)
            | ResponsePart::OpaqueReplayArtifact(_)
    )
}

pub(super) fn group_binding(block_index: usize, blocks: &[Value]) -> Result<Value, SafeFailure> {
    projection_digest(b"owlagent:anthropic-reasoning:v1\0", &(block_index, blocks))
        .map(|digest| json!(digest))
}

fn replay_group(
    parts: &[ResponsePart],
    start: usize,
    block_index: usize,
    options: &MessagesOptions,
) -> Option<Vec<Value>> {
    let mut i = 0;
    let mut result = Vec::new();
    let mut bindings = Vec::new();
    while let Some(part) = parts.get(i) {
        let block = match part {
            ResponsePart::PrivateReasoning(reasoning) => {
                let binding = reasoning.annotations.get(REPLAY_BINDING)?;
                let payload = private(&reasoning.payload)?;
                bindings.push(binding.get("group")?);
                match binding["kind"].as_str()? {
                    "redacted" => json!({"type":"redacted_thinking", "data":payload}),
                    "thinking" => {
                        let ResponsePart::ThoughtSignature(signature) = parts.get(i + 1)? else {
                            return None;
                        };
                        let position = u32::try_from(start + i).ok()?;
                        if signature.associated_parts.start != position
                            || signature.associated_parts.end != position + 1
                        {
                            return None;
                        }
                        bindings.push(signature.annotations.get(REPLAY_BINDING)?.get("group")?);
                        i += 1;
                        json!({"type":"thinking", "thinking":payload, "signature":private(&signature.signature)?})
                    }
                    _ => return None,
                }
            }
            ResponsePart::PublicEncryptedReasoning(reasoning) => {
                let grant = options.public_encrypted_reasoning.as_ref()?;
                if grant.value != reasoning.encrypted_value
                    || grant.designation != reasoning.disclosure_designation
                {
                    return None;
                }
                json!({"type":"redacted_thinking", "data":reasoning.encrypted_value})
            }
            _ => return None,
        };
        result.push(block);
        i += 1;
    }
    let expected = group_binding(block_index, &result).ok()?;
    bindings
        .into_iter()
        .all(|actual| actual == &expected)
        .then_some(result)
}
