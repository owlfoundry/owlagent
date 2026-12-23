use std::collections::{BTreeMap, BTreeSet};

use base64::{Engine, engine::general_purpose::STANDARD};
use owlagent_core::{
    BytesValue, CallArguments, CallKey, Content, HistoryScope, MediaSource, Message,
    ProviderOrigin, RequestPart, ResponsePart, ResponseStatus, SafeFailure,
};
use serde_json::{Map, Value, json};

use crate::{
    MediaTarget, OutputRequirement, PartTarget, PreparedModelRequest, ToolChoice, ToolKind,
    ToolSchemaSpec, Transport,
    projection::{projection_digest, projection_failure},
};

use super::{ModelAffinity, ResponsesOptions};

/// A Host-confirmed, exact provider-retained prefix ending at an accepted response.
#[derive(Clone)]
pub struct RetainedPrefix {
    origin: ProviderOrigin,
    destination: [u8; 32],
    scope: HistoryScope,
    response_id: String,
    through: usize,
    digest: [u8; 32],
}

impl RetainedPrefix {
    pub(super) fn confirm(
        prepared: &PreparedModelRequest,
        response_id: &str,
        through: usize,
        destination: [u8; 32],
    ) -> Result<Self, SafeFailure> {
        let invalid = || projection_failure("provider_prefix_unavailable");
        let Message::Response(response) = prepared
            .history()
            .messages
            .get(through.checked_sub(1).ok_or_else(invalid)?)
            .ok_or_else(invalid)?
        else {
            return Err(invalid());
        };
        if response_id.is_empty()
            || response.status != ResponseStatus::Accepted
            || response.provider_response_id.as_deref() != Some(response_id)
            || prepared.settings().conversation.is_some()
            || prepared.settings().predecessor.is_some()
            || prepared.profile().capabilities.predecessor != crate::Support::Yes
        {
            return Err(invalid());
        }
        Ok(Self {
            origin: prepared.profile().route.origin.clone(),
            destination,
            scope: prepared.history().scope.clone(),
            response_id: response_id.to_owned(),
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
    projection_digest(
        b"owlagent:openai-responses-prefix:v1\0",
        &(
            prepared.profile(),
            prepared
                .history()
                .messages
                .get(..through)
                .ok_or_else(invalid)?,
            prepared
                .canonical_digests()
                .get(..through)
                .ok_or_else(invalid)?,
            prepared.instructions(),
            prepared.tools(),
            prepared.output(),
            prepared.settings(),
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
    if settings.thinking.is_some()
        || settings.duplex
        || settings.deferral.is_some()
        || settings.cache_breakpoints.is_some_and(|count| count != 0)
        || settings.addition.is_some()
        || settings.search.is_some()
    {
        return Err(unsupported());
    }
    let prefix = if settings.predecessor.is_none()
        && settings.conversation.is_none()
        && !prepared.suppress_retained_prefix()
    {
        options
            .retained_prefix
            .as_ref()
            .filter(|prefix| prefix.matches(prepared, destination))
    } else {
        None
    };
    let predecessor = settings
        .predecessor
        .as_deref()
        .or_else(|| prefix.map(|prefix| prefix.response_id.as_str()));
    if predecessor.is_none() && prepared.requires_predecessor() {
        return Err(projection_failure("provider_prefix_unavailable"));
    }
    let mut input = HistoryLower::new(Dialect::Responses);
    input.instructions(prepared)?;
    input.history(prepared, prefix.map_or(0, |prefix| prefix.through))?;
    let mut body = json!({"model": prepared.profile().route.model_id, "input": input.items});
    match transport {
        Transport::Http => body["stream"] = Value::Bool(true),
        Transport::WebSocket => body["type"] = json!("response.create"),
        Transport::InMemory => return Err(unsupported()),
    }
    if prepared.profile().capabilities.reasoning_replay == crate::Support::Yes {
        body["include"] = json!(["reasoning.encrypted_content"]);
    }
    if let Some(value) = settings.reasoning.as_deref() {
        body["reasoning"] = json!({"effort": value});
    }
    if let Some(value) = predecessor {
        body["previous_response_id"] = json!(value);
    }
    if let Some(value) = settings.conversation.as_deref() {
        body["conversation"] = json!(value);
    }
    if let Some(value) = settings.prompt_cache_key.clone().or_else(|| {
        options
            .prompt_cache_key
            .then(|| ModelAffinity::from_thread(&prepared.history().scope.thread_id).to_string())
    }) {
        body["prompt_cache_key"] = json!(value);
    }
    if let Some(value) = settings.max_output_tokens {
        body["max_output_tokens"] = value.into();
    }
    lower_tools_output(prepared, &mut body, Dialect::Responses)?;
    Ok(ResponsesRequest {
        body,
        sources: input.sources,
        automatic_prefix: prefix.is_some(),
    })
}

pub(super) fn chat(
    prepared: &PreparedModelRequest,
    include_usage: bool,
) -> Result<Value, SafeFailure> {
    let settings = prepared.settings();
    if settings.predecessor.is_some()
        || settings.conversation.is_some()
        || prepared.requires_predecessor()
        || settings.thinking.is_some()
        || settings.duplex
        || settings.deferral.is_some()
        || settings.cache_breakpoints.is_some_and(|count| count != 0)
        || settings.addition.is_some()
        || settings.search.is_some()
    {
        return Err(unsupported());
    }
    let mut history = HistoryLower::new(Dialect::Chat);
    history.instructions(prepared)?;
    history.history(prepared, 0)?;
    let mut body = json!({"model": prepared.profile().route.model_id, "messages": history.items, "n": 1, "stream": true});
    if include_usage {
        body["stream_options"] = json!({"include_usage": true});
    }
    if let Some(value) = settings.max_output_tokens {
        body["max_completion_tokens"] = value.into();
    }
    if let Some(value) = settings.reasoning.as_deref() {
        body["reasoning_effort"] = json!(value);
    }
    if let Some(value) = settings.prompt_cache_key.as_deref() {
        body["prompt_cache_key"] = json!(value);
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
        .map(|tool| lower_tool(tool, dialect))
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
                .find_map(|tool| match &tool.kind {
                    ToolKind::Native { kind } if tool.name == *name => Some(json!({"type":kind})),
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

fn lower_tool(tool: &ToolSchemaSpec, dialect: Dialect) -> Result<Value, SafeFailure> {
    match &tool.kind {
        ToolKind::Native { kind } => {
            if dialect != Dialect::Responses
                || !matches!(
                    kind.as_str(),
                    "web_search" | "web_search_preview" | "file_search" | "code_interpreter"
                )
            {
                return Err(unsupported());
            }
            // These fields configure only this explicitly declared tool, not the entire request.
            let mut definition = tool.schema.as_object().cloned().ok_or_else(unsupported)?;
            if definition.insert("type".into(), json!(kind)).is_some() {
                return Err(unsupported());
            }
            Ok(Value::Object(definition))
        }
        ToolKind::Function | ToolKind::Proxy => Ok(match dialect {
            Dialect::Chat => {
                json!({"type":"function","function":{"name":tool.name,"parameters":tool.schema}})
            }
            Dialect::Responses => {
                json!({"type":"function","name":tool.name,"parameters":tool.schema,"strict":false})
            }
        }),
    }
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

    fn instructions(&mut self, prepared: &PreparedModelRequest) -> Result<(), SafeFailure> {
        for (index, overlay) in prepared.instructions().iter().enumerate() {
            self.message(&overlay.role, &overlay.content, InputSource::Overlay(index))?;
        }
        if let OutputRequirement::Prompted { schema } = prepared.output() {
            let text = format!("Return JSON matching this schema: {schema}");
            self.message("developer", &[Content::Text(text)], InputSource::Generated)?;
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
                                self.message("system", content, source)?;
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
                    // Effective persistent instructions also apply to the successor request.
                    for (part, entry) in request.parts.iter().enumerate() {
                        if let RequestPart::Instructions { content, .. } = entry {
                            self.message(
                                "system",
                                content,
                                InputSource::Request(PartTarget { message, part }),
                            )?;
                        }
                    }
                }
                Message::Response(response) => self.response(message, &response.parts, emit)?,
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
        let text = if content.is_empty() {
            fallback()
        } else {
            content
                .iter()
                .map(text_content)
                .collect::<Option<Vec<_>>>()
                .map_or_default(|pieces| pieces.join("\n"))
        };
        let body = match self.dialect {
            Dialect::Chat => {
                if !content.is_empty() && content.iter().any(|part| text_content(part).is_none()) {
                    return Err(unsupported());
                }
                json!({"role":"tool","tool_call_id":id,"content":text})
            }
            Dialect::Responses => {
                let output = if content.is_empty() {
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

    fn call_id(&mut self, key: &CallKey, provider_id: Option<&str>) -> Result<String, SafeFailure> {
        let id = if let Some(id) = provider_id {
            id.to_owned()
        } else {
            format!(
                "call_{}",
                uuid::Uuid::new_v5(
                    &uuid::uuid!("79db290e-b446-4147-b3c4-cdf1089a939c"),
                    &serde_json::to_vec(key).map_err(|_| unsupported())?
                )
                .simple()
            )
        };
        if id.is_empty()
            || !self.ids.insert(id.clone())
            || self.calls.insert(key.clone(), id.clone()).is_some()
        {
            return Err(unsupported());
        }
        Ok(id)
    }

    fn response(
        &mut self,
        message: usize,
        parts: &[ResponsePart],
        emit: bool,
    ) -> Result<(), SafeFailure> {
        let mut chat_calls = Vec::new();
        let mut chat_content = Vec::new();
        for (index, part) in parts.iter().enumerate() {
            let source = InputSource::Response(PartTarget {
                message,
                part: index,
            });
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
                let id = self.call_id(key, provider_id)?;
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
                match (self.dialect, part) {
                    (Dialect::Chat, ResponsePart::Content(value)) => {
                        chat_content.push(lower_content(value, "assistant", self.dialect)?);
                    }
                    (Dialect::Chat, ResponsePart::ReasoningSummary { text, .. }) => {
                        chat_content.push(json!({"type":"text","text":text}));
                    }
                    (Dialect::Responses, ResponsePart::Content(value)) => {
                        self.message("assistant", std::slice::from_ref(value), source)?;
                    }
                    (Dialect::Responses, ResponsePart::ReasoningSummary { text, .. }) => self.push(
                        json!({"type":"reasoning","summary":[{"type":"summary_text","text":text}]}),
                        source,
                    ),
                    (Dialect::Responses, ResponsePart::PrivateReasoning(part)) => {
                        let BytesValue::Inline(payload) = &part.payload else {
                            return Err(unsupported());
                        };
                        let item: Value =
                            serde_json::from_slice(payload.as_ref()).map_err(|_| unsupported())?;
                        if item["type"] != "reasoning"
                            || item["encrypted_content"].as_str().is_none()
                        {
                            return Err(unsupported());
                        }
                        self.push(item, source);
                    }
                    (Dialect::Responses, ResponsePart::PublicEncryptedReasoning(part)) => {
                        self.push(json!({"type":"reasoning","encrypted_content":part.encrypted_value,"summary":[]}), source);
                    }
                    (Dialect::Responses, ResponsePart::NativeToolCall(call)) => {
                        if call.payload["id"] != call.provider_call_id
                            || call.payload["type"] != format!("{}_call", call.kind)
                            || call.payload["status"] != "completed"
                        {
                            return Err(unsupported());
                        }
                        self.push(call.payload.clone(), source);
                    }
                    (Dialect::Responses, ResponsePart::NativeToolResult(_)) => (), // The completed native item carries the result.
                    _ => return Err(unsupported()),
                }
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
}

fn text_content(value: &Content) -> Option<String> {
    match value {
        Content::Text(text)
        | Content::Speech {
            transcript: text, ..
        } => Some(text.clone()),
        Content::Structured { value, .. } => Some(value.to_string()),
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
