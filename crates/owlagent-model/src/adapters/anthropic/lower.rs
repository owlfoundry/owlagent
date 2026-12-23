use std::collections::BTreeSet;

use owlagent_core::{Content, MediaSource, Message, ModelResponse, ResponsePart, SafeFailure};
use serde_json::{Value, json};

use crate::{
    OutputRequirement, PreparedModelRequest, ToolChoice, ToolKind,
    projection::{projection_digest, projection_failure, validate_content},
    stream::REPLAY_BINDING,
};

use super::super::history::{
    Call, Reply, authenticated_url, batch, bytes, output_limit, plain_part, portable_text, private,
    required, turn, unsupported,
};
use super::MessagesOptions;

pub(super) fn request(
    prepared: &PreparedModelRequest,
    options: &MessagesOptions,
) -> Result<Value, SafeFailure> {
    let settings = prepared.settings();
    let output = output_limit(prepared)?
        .ok_or_else(|| projection_failure("anthropic_max_tokens_required"))?;
    let mut body =
        json!({"model": prepared.profile().route.model_id, "max_tokens": output, "stream": true});
    tools(prepared, options, &mut body)?;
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
    for instruction in prepared.instructions() {
        if instruction.role != "system" {
            return Err(unsupported());
        }
        system.extend(
            instruction
                .content
                .iter()
                .map(system_block)
                .collect::<Result<Vec<_>, _>>()?,
        );
    }
    let mut turns = Vec::new();
    let mut pending = Vec::new();
    for (index, message) in prepared.history().messages.iter().enumerate() {
        match message {
            Message::Request(request) => {
                let (replies, parts) = batch(request, pending.iter())?;
                let mut user = settle(&pending, replies)?;
                pending.clear();
                for part in parts {
                    let (instruction, content) = plain_part(part)?;
                    if instruction {
                        system.extend(
                            content
                                .iter()
                                .map(system_block)
                                .collect::<Result<Vec<_>, _>>()?,
                        );
                    } else {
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
    mark_cache(prepared, &mut body)?;
    Ok(body)
}

fn tools(
    prepared: &PreparedModelRequest,
    options: &MessagesOptions,
    body: &mut Value,
) -> Result<(), SafeFailure> {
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
        let item = match &tool.kind {
            ToolKind::Function | ToolKind::Proxy => {
                if !tool.schema.is_object() {
                    return Err(unsupported());
                }
                let mut item = json!({"name":tool.name, "input_schema":tool.schema});
                if options.strict_tools {
                    item["strict"] = json!(true);
                }
                item
            }
            ToolKind::Native { kind } => {
                let mut definition = tool.schema.as_object().cloned().ok_or_else(unsupported)?;
                if definition.contains_key("type")
                    || definition.contains_key("name")
                    || definition.contains_key("cache_control")
                {
                    return Err(unsupported());
                }
                definition.insert("type".into(), json!(kind));
                definition.insert("name".into(), json!(tool.name));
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

fn mark_cache(prepared: &PreparedModelRequest, body: &mut Value) -> Result<(), SafeFailure> {
    let count = prepared.settings().cache_breakpoints.unwrap_or(0);
    let limit = prepared
        .profile()
        .capabilities
        .max_cache_breakpoints
        .unwrap_or(0)
        .min(4);
    if count > limit {
        return Err(projection_failure("cache_breakpoint_limit_exceeded"));
    }
    if count == 0 {
        return Ok(());
    }
    let mut remaining = count;
    let mut mark = |part: &mut Value| {
        if remaining > 0 {
            part["cache_control"] = json!({"type":"ephemeral"});
            remaining -= 1;
        }
    };
    for message in body["messages"]
        .as_array_mut()
        .expect("built messages")
        .iter_mut()
        .rev()
    {
        if let Some(tail) = message["content"].as_array_mut().and_then(|blocks| {
            blocks.iter_mut().rev().find(|block| {
                matches!(
                    block["type"].as_str(),
                    Some("text" | "image" | "document" | "tool_use" | "tool_result")
                )
            })
        }) {
            mark(tail);
        }
    }
    for key in ["system", "tools"] {
        if let Some(tail) = body[key].as_array_mut().and_then(|parts| parts.last_mut()) {
            mark(tail);
        }
    }
    if remaining != 0 {
        return Err(projection_failure("anthropic_cache_boundaries_unavailable"));
    }
    Ok(())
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
            ResponsePart::Content(value) => {
                validate_content(prepared.profile(), std::slice::from_ref(value))?;
                block(value)?
            }
            ResponsePart::ReasoningSummary { text, .. } => json!({"type":"text", "text":text}),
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
