use std::collections::{BTreeMap, BTreeSet};

use owlagent_core::{
    Content, MediaSource, Message, ModelResponse, ReasoningTextKind, ResponsePart, SafeFailure,
    ThoughtSignaturePart,
};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};

use crate::{
    OutputRequirement, PreparedModelRequest, Strictness, ToolChoice, ToolDefinition,
    projection::{projection_digest, projection_failure},
    stream::REPLAY_BINDING,
};

use super::super::history::{
    Call, Reply, authenticated_url, batch, bytes, output_limit, plain_part, portable_text, private,
    required, turn, unsupported,
};
use super::{GenerateContentOptions, GoogleDeployment, GoogleSchema};

pub(super) fn request(
    prepared: &PreparedModelRequest,
    deployment: &GoogleDeployment,
    options: &GenerateContentOptions,
) -> Result<Value, SafeFailure> {
    let mut body = json!({});
    configure(prepared, options, &mut body)?;
    if let Some(tier) = &prepared.settings().service_tier {
        body["serviceTier"] = json!(tier);
    }
    let mut system = Vec::new();
    for instruction in prepared.instructions() {
        if instruction.role.as_deref() != Some("system") {
            return Err(unsupported());
        }
        system.extend(
            instruction
                .content
                .iter()
                .map(system_part)
                .collect::<Result<Vec<_>, _>>()?,
        );
    }
    let mut contents = Vec::new();
    let mut pending: Vec<(Call<'_>, Option<String>)> = Vec::new();
    for (index, message) in prepared.history().messages.iter().enumerate() {
        match message {
            Message::Request(request) => {
                let (replies, parts) = batch(request, pending.len())?;
                let replies = pending
                    .iter()
                    .zip(replies)
                    .map(|((call, id), reply)| settle(call, id.as_deref(), reply, deployment))
                    .collect::<Result<Vec<_>, _>>()?;
                pending.clear();
                push_user_parts(&mut contents, replies, true);
                let mut user = Vec::new();
                for part in parts {
                    let (instruction, content) = plain_part(part)?;
                    if instruction {
                        system.extend(
                            content
                                .iter()
                                .map(system_part)
                                .collect::<Result<Vec<_>, _>>()?,
                        );
                    } else {
                        user.extend(
                            content
                                .iter()
                                .map(|value| wire_part(value, deployment))
                                .collect::<Result<Vec<_>, _>>()?,
                        );
                    }
                }
                push_user_parts(&mut contents, user, false);
            }
            Message::Response(response) => {
                if !pending.is_empty() {
                    return Err(projection_failure("invalid_tool_reply_batch"));
                }
                let model =
                    assistant(prepared, deployment, options, response, index, &mut pending)?;
                turn(&mut contents, "model", "parts", model, false);
            }
        }
    }
    if !pending.is_empty() {
        return Err(projection_failure("invalid_tool_reply_batch"));
    }
    if contents.is_empty() {
        return Err(projection_failure("google_contents_required"));
    }
    if !system.is_empty() {
        body["systemInstruction"] = json!({"parts":system});
    }
    body["contents"] = json!(contents);
    Ok(body)
}

fn push_user_parts(contents: &mut Vec<Value>, parts: Vec<Value>, is_reply: bool) {
    let merge = !is_reply
        && contents.last().is_some_and(|previous| {
            previous["role"] == "user" && previous["parts"][0].get("functionResponse").is_none()
        });
    turn(contents, "user", "parts", parts, merge);
}

#[expect(
    clippy::too_many_lines,
    reason = "apply the validated generation configuration together"
)]
fn configure(
    prepared: &PreparedModelRequest,
    options: &GenerateContentOptions,
    body: &mut Value,
) -> Result<(), SafeFailure> {
    let settings = prepared.settings();
    if settings.parallel_tools == Some(false) {
        return Err(unsupported());
    }
    let mut config = Map::new();
    if let Some(max) = output_limit(prepared)? {
        config.insert("maxOutputTokens".into(), json!(max));
    }
    if let Some(thinking) = &settings.thinking {
        let thinking = match thinking.as_str() {
            "minimal" | "low" | "medium" | "high" => {
                json!({"thinkingLevel":thinking.to_ascii_uppercase()})
            }
            other => {
                json!({"thinkingBudget":other.parse::<i32>().ok().filter(|&value| value >= -1).ok_or_else(unsupported)?})
            }
        };
        config.insert("thinkingConfig".into(), thinking);
    }
    let (out, forced) = match prepared.output() {
        OutputRequirement::Native { schema } => {
            match options.schema {
                GoogleSchema::ResponseSchema | GoogleSchema::ResponseJsonSchema => {
                    config.insert("responseMimeType".into(), json!("application/json"));
                    if let Some(schema) = schema {
                        let key = if matches!(options.schema, GoogleSchema::ResponseSchema) {
                            "responseSchema"
                        } else {
                            "responseJsonSchema"
                        };
                        config.insert(key.into(), schema.clone());
                    }
                }
                GoogleSchema::ResponseFormat => {
                    let mut text = json!({"mimeType":"APPLICATION_JSON"});
                    if let Some(schema) = schema {
                        text["schema"] = schema.clone();
                    }
                    config.insert("responseFormat".into(), json!({"text":text}));
                }
            }
            (&[][..], None)
        }
        OutputRequirement::OutputTool {
            declarations,
            forced_choice,
        } => (declarations.as_slice(), forced_choice.as_deref()),
        _ => (&[][..], None),
    };
    if !config.is_empty() {
        body["generationConfig"] = Value::Object(config);
    }
    let mut tools = Vec::new();
    let mut declarations = Vec::new();
    for tool in prepared.tools().iter().chain(out) {
        match tool {
            ToolDefinition::Function {
                name,
                input_schema,
                description,
                strict,
                defer_loading,
            } => {
                if !input_schema.is_object() || *defer_loading || *strict == Strictness::Required {
                    return Err(unsupported());
                }
                let mut declaration = json!({"name":name, "parametersJsonSchema":input_schema});
                if let Some(description) = description {
                    declaration["description"] = json!(description);
                }
                declarations.push(declaration);
            }
            ToolDefinition::Native { kind, options, .. }
                if options.as_object().is_some_and(Map::is_empty) =>
            {
                let key = match kind.as_str() {
                    "code_execution" => "codeExecution",
                    "google_search" => "googleSearch",
                    "url_context" => "urlContext",
                    _ => return Err(unsupported()),
                };
                tools.push(json!({(key):{}}));
            }
            ToolDefinition::Native { .. } => return Err(unsupported()),
        }
    }

    if !declarations.is_empty() {
        tools.push(json!({"functionDeclarations":declarations}));
    }
    if !tools.is_empty() {
        body["tools"] = json!(tools);
    }
    let forced_name = |name: &str| json!({"mode":"ANY", "allowedFunctionNames":[name]});
    let choice = if let Some(name) = forced {
        if matches!(
            &settings.tool_choice,
            Some(ToolChoice::None | ToolChoice::Named(_))
        ) {
            return Err(unsupported());
        }
        Some(forced_name(name))
    } else {
        settings.tool_choice.as_ref().map(|choice| match choice {
            ToolChoice::Auto => json!({"mode":"AUTO"}),
            ToolChoice::None => json!({"mode":"NONE"}),
            ToolChoice::Required => json!({"mode":"ANY"}),
            ToolChoice::Named(name) => forced_name(name),
        })
    };
    if let Some(choice) = choice {
        body["toolConfig"] = json!({"functionCallingConfig":choice});
    }
    Ok(())
}

fn system_part(content: &Content) -> Result<Value, SafeFailure> {
    Ok(json!({"text":portable_text(content).ok_or_else(unsupported)?}))
}

pub(super) fn media_class(mime: &str) -> Option<&str> {
    let (class, subtype) = mime.split_once('/')?;
    if subtype.is_empty()
        || !subtype
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b'+' | b'_'))
    {
        return None;
    }
    match (class, mime) {
        ("image" | "audio" | "video", _) => Some(class),
        ("text", _) | (_, "application/pdf") => Some("document"),
        _ => None,
    }
}

pub(crate) fn provider_file_allowed(uri: &str, mime: &str, vertex: bool) -> bool {
    if media_class(mime).is_none()
        || !uri.split_once("://").is_some_and(|(_, tail)| {
            !tail.split('/').next().unwrap_or_default().is_empty()
                && !tail.split('/').next().unwrap_or_default().contains('@')
        })
        || !(authenticated_url(uri, "https") || vertex && authenticated_url(uri, "gs"))
    {
        return false;
    }
    let Ok(url) = reqwest::Url::parse(uri) else {
        return false;
    };
    let Some(host) = url.host_str() else {
        return false;
    };
    let path = url.path().trim_start_matches('/');
    if url.port().is_some() || url.query().is_some() || path.is_empty() {
        return false;
    }
    let host = host.trim_end_matches('.');
    if vertex {
        url.scheme() == "gs"
            || host == "storage.googleapis.com"
            || host.ends_with(".storage.googleapis.com")
    } else {
        host == "generativelanguage.googleapis.com"
            && path
                .strip_prefix("v1beta/files/")
                .or_else(|| path.strip_prefix("v1/files/"))
                .is_some_and(super::segment)
    }
}

fn wire_part(content: &Content, deployment: &GoogleDeployment) -> Result<Value, SafeFailure> {
    let (class, mime, source) = match content {
        Content::Image {
            media_type,
            source,
            detail: None,
        } => ("image", media_type, source),
        Content::Audio {
            media_type,
            source,
            format: None,
            channels: None,
        } => ("audio", media_type, source),
        Content::Video {
            media_type,
            source,
            timing: None,
        } => ("video", media_type, source),
        Content::Document {
            media_type, source, ..
        } => ("document", media_type, source),
        Content::ProviderFile {
            file_id,
            media_type: Some(mime),
            ..
        } if provider_file_allowed(file_id, mime, deployment.is_vertex()) => {
            return Ok(json!({"fileData":{"mimeType":mime, "fileUri":file_id}}));
        }
        _ => return system_part(content),
    };
    if media_class(mime) != Some(class) {
        return Err(unsupported());
    }
    match source {
        MediaSource::Bytes(value) => {
            Ok(json!({"inlineData":{"mimeType":mime,"data":bytes(value)?}}))
        }
        MediaSource::Url(uri) if authenticated_url(uri, "https") => {
            Ok(json!({"fileData":{"mimeType":mime,"fileUri":uri}}))
        }
        MediaSource::Url(_) => Err(unsupported()),
    }
}

fn settle(
    call: &Call<'_>,
    id: Option<&str>,
    reply: Reply<'_>,
    deployment: &GoogleDeployment,
) -> Result<Value, SafeFailure> {
    let mut output = Vec::new();
    let mut media = Vec::new();
    for content in reply.content {
        match content {
            Content::Text(_) | Content::Structured { .. } if !media.is_empty() => {
                return Err(projection_failure("google_interleaved_tool_return"));
            }
            Content::Text(value) => output.push(json!(value)),
            Content::Structured { value, .. } => output.push(value.clone()),
            _ => media.push(wire_part(content, deployment)?),
        }
    }
    let status = reply.status();
    let response =
        if status == "returned" && media.is_empty() && output.len() == 1 && output[0].is_object() {
            output.pop().expect("one output object")
        } else {
            json!({"status":status, "output":output})
        };
    let mut value = json!({"name":call.name,"response":response});
    if let Some(id) = id {
        value["id"] = json!(id);
    }
    if !media.is_empty() {
        value["parts"] = json!(media);
    }
    Ok(json!({"functionResponse":value}))
}

pub(super) fn assistant<'a>(
    prepared: &PreparedModelRequest,
    deployment: &GoogleDeployment,
    options: &GenerateContentOptions,
    response: &'a ModelResponse,
    message: usize,
    pending: &mut Vec<(Call<'a>, Option<String>)>,
) -> Result<Vec<Value>, SafeFailure> {
    let signatures = signatures(prepared, response, message)?;
    let mut ids = BTreeSet::new();
    let mut result = Vec::new();
    let mut historical_wire_index = 0;
    for (index, part) in response.parts.iter().enumerate() {
        let signature = signatures.get(&index);
        let mut call = None;
        let mut value = match part {
            ResponsePart::Content(value) => wire_part(value, deployment)?,
            ResponsePart::Reasoning {
                kind: ReasoningTextKind::Summary,
                text,
                ..
            } => json!({"text":text}),
            ResponsePart::PrivateReasoning(reasoning) => {
                let Some(thinking) = private(&reasoning.payload) else {
                    if required(prepared, message, index)
                        || signature.is_some_and(|(part, _)| required(prepared, message, *part))
                    {
                        return Err(projection_failure("required_replay_unavailable"));
                    }
                    historical_wire_index += 1;
                    continue;
                };
                json!({"thought":true, "text":thinking})
            }
            ResponsePart::ToolCall(_) | ResponsePart::OutputCall(_) => {
                let candidate = Call::from_part(part)?;
                let mut function = json!({"name":candidate.name});
                if let Some(arguments) = candidate.arguments {
                    function["args"] = json!(arguments);
                }
                if let Some(id) = candidate.id {
                    function["id"] = json!(id);
                }
                call = Some(candidate);
                json!({"functionCall":function})
            }
            ResponsePart::NativeToolCall(call)
                if call.kind == "code_execution" && call.payload["executableCode"].is_object() =>
            {
                call.payload.clone()
            }
            ResponsePart::NativeToolResult(result)
                if result.payload["codeExecutionResult"].is_object() =>
            {
                result.payload.clone()
            }
            ResponsePart::ThoughtSignature(_) => continue,
            _ => {
                if required(prepared, message, index) {
                    return Err(projection_failure("required_replay_unavailable"));
                }
                continue;
            }
        };
        // Check the signature against its historical slot, independently of omissions in replay.
        let original_index = historical_wire_index;
        historical_wire_index += 1;
        if let Some(&(signature_index, signature)) = signature {
            let signed = if let Some((binding, count)) = answer_group(signature, original_index) {
                historical_wire_index = original_index + count;
                if let Some(fragments) =
                    signed_answer(original_index, count, part, binding, signature)?
                {
                    result.extend(fragments);
                    continue;
                }
                None
            } else {
                signed_part(original_index, &value, signature)?
            };
            if let Some(signed) = signed {
                value = signed;
            } else if required(prepared, message, signature_index)
                || required(prepared, message, index)
            {
                return Err(projection_failure("required_replay_unavailable"));
            } else if matches!(part, ResponsePart::PrivateReasoning(_)) {
                continue;
            }
        }
        if let Some(call) = call {
            let id = function_id(options, &call, &mut value, &mut ids)?;
            pending.push((call, id));
        }
        result.push(value);
    }
    Ok(result)
}

fn function_id(
    options: &GenerateContentOptions,
    call: &Call<'_>,
    value: &mut Value,
    ids: &mut BTreeSet<String>,
) -> Result<Option<String>, SafeFailure> {
    let mut id = call.id.map(str::to_owned);
    if options.require_function_ids && id.is_none() {
        if value["thoughtSignature"].is_string() {
            return Err(projection_failure("google_signed_call_without_required_id"));
        }
        let generated = call.generated_id();
        value["functionCall"]["id"] = json!(generated);
        id = Some(generated);
    }
    if id
        .as_ref()
        .is_some_and(|id| id.is_empty() || !ids.insert(id.clone()))
    {
        return Err(projection_failure("ambiguous_tool_call_id"));
    }
    Ok(id)
}

fn signed_part(
    original_index: usize,
    value: &Value,
    signature: &ThoughtSignaturePart,
) -> Result<Option<Value>, SafeFailure> {
    let (Some(binding), Some(signature)) = (
        signature.annotations.get(REPLAY_BINDING),
        private(&signature.signature),
    ) else {
        return Ok(None);
    };
    let mut signed = value.clone();
    if binding["omit_text"] == true && signed["text"] == "" {
        signed
            .as_object_mut()
            .expect("constructed object")
            .remove("text");
    }
    if binding["explicit_false"] == true && signed["thought"].is_null() {
        signed["thought"] = json!(false);
    }
    signed["thoughtSignature"] = json!(signature);
    let wire = binding["wire_start"]
        .as_u64()
        .and_then(|wire| usize::try_from(wire).ok())
        .unwrap_or(original_index);
    Ok((*binding == signature_binding(wire, original_index, &signed)?).then_some(signed))
}

fn signatures<'a>(
    prepared: &PreparedModelRequest,
    response: &'a ModelResponse,
    message: usize,
) -> Result<BTreeMap<usize, (usize, &'a ThoughtSignaturePart)>, SafeFailure> {
    let mut signatures = BTreeMap::new();
    for (index, part) in response.parts.iter().enumerate() {
        if let ResponsePart::ThoughtSignature(signature) = part {
            let at = signature.associated_parts.start as usize;
            if signature.associated_parts.end as usize == index && at + 1 == index {
                signatures.insert(at, (index, signature));
            } else if required(prepared, message, index) || required(prepared, message, at) {
                return Err(projection_failure("required_replay_unavailable"));
            }
        }
    }
    Ok(signatures)
}

pub(super) fn signature_binding(
    wire: usize,
    slot: usize,
    value: &Value,
) -> Result<Value, SafeFailure> {
    if wire == slot {
        let digest = projection_digest(b"owlagent:google-thought-signature:v1\0", &(slot, value))?;
        Ok(
            json!({"digest":digest, "omit_text":value.get("text").is_none(), "explicit_false":value["thought"] == false}),
        )
    } else {
        // An unsigned text group before this part was compacted in public history.
        let digest = projection_digest(
            b"owlagent:google-thought-signature:slot:v1\0",
            &(wire, slot, value),
        )?;
        Ok(
            json!({"digest":digest, "wire_start":wire, "omit_text":value.get("text").is_none(), "explicit_false":value["thought"] == false}),
        )
    }
}

pub(super) fn answer_binding(
    wire: usize,
    slot: usize,
    count: usize,
    content: &Content,
    raw: &[u8],
) -> Result<Value, SafeFailure> {
    let digest = projection_digest(
        b"owlagent:google-signed-answer:v2\0",
        &(wire, slot, count, content, raw),
    )?;
    Ok(json!({"digest":digest, "wire_start":wire, "part_count":count}))
}

/// Only these wire fields belong to a grouped public answer replay artifact.
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct AnswerFragment {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub text: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub thought: Option<bool>,
    #[serde(rename = "thoughtSignature", skip_serializing_if = "Option::is_none")]
    pub signature: Option<String>,
}

impl AnswerFragment {
    pub(super) fn text(fragments: &[Self]) -> String {
        fragments
            .iter()
            .filter_map(|part| part.text.as_deref())
            .collect()
    }
}

fn answer_group(signature: &ThoughtSignaturePart, slot: usize) -> Option<(&Value, usize)> {
    let binding = signature.annotations.get(REPLAY_BINDING)?;
    let count = usize::try_from(binding["part_count"].as_u64()?).ok()?;
    // The annotations can be edited. Leave room to advance subsequent slots.
    (count > 0 && slot.checked_add(count)? < usize::MAX / 2).then_some((binding, count))
}

fn signed_answer(
    slot: usize,
    count: usize,
    part: &ResponsePart,
    binding: &Value,
    signature: &ThoughtSignaturePart,
) -> Result<Option<Vec<Value>>, SafeFailure> {
    let ResponsePart::Content(content) = part else {
        return Ok(None);
    };
    let Some(wire) = binding["wire_start"]
        .as_u64()
        .and_then(|wire| usize::try_from(wire).ok())
    else {
        return Ok(None);
    };
    let Some(raw) = private(&signature.signature) else {
        return Ok(None);
    };
    if *binding != answer_binding(wire, slot, count, content, raw.as_bytes())? {
        return Ok(None);
    }
    let Some(fragments) = serde_json::from_str::<Vec<AnswerFragment>>(raw)
        .ok()
        .filter(|fragments| fragments.len() == count)
    else {
        return Ok(None);
    };
    let text = AnswerFragment::text(&fragments);
    let matches_content = match content {
        Content::Text(public) => *public == text,
        Content::Structured { value, .. } => {
            serde_json::from_str::<Value>(&text).is_ok_and(|raw| raw == *value)
        }
        _ => false,
    };
    if !matches_content
        || fragments
            .iter()
            .any(|part| part.thought == Some(true) || part.signature.as_deref() == Some(""))
    {
        return Ok(None);
    }
    fragments
        .into_iter()
        .map(|fragment| {
            serde_json::to_value(fragment)
                .map_err(|_| projection_failure("required_replay_unavailable"))
        })
        .collect::<Result<Vec<_>, _>>()
        .map(Some)
}
