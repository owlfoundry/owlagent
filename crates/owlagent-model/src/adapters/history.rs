use std::collections::BTreeMap;

use base64::{Engine as _, engine::general_purpose::STANDARD};
use owlagent_core::{
    BytesValue, CallArguments, CallDisposition, CallKey, Content, ModelRequest, OutputSettlement,
    RequestPart, ResponsePart, SafeFailure,
};
use reqwest::Url;
use serde_json::{Value, json};

use crate::{
    OutputRequirement, PartKind, PartTarget, PreparedModelRequest, projection::projection_failure,
};

pub(super) fn unsupported() -> SafeFailure {
    projection_failure("unsupported_provider_projection")
}

pub(super) struct Call<'a> {
    pub key: &'a CallKey,
    pub name: &'a str,
    pub id: Option<&'a str>,
    pub arguments: Option<&'a Value>,
    pub output: bool,
}

impl<'a> Call<'a> {
    pub fn from_part(part: &'a ResponsePart) -> Result<Self, SafeFailure> {
        let (key, name, id, arguments, output) = match part {
            ResponsePart::ToolCall(call) => (
                &call.key,
                &call.tool_name,
                &call.provider_call_id,
                &call.arguments,
                false,
            ),
            ResponsePart::OutputCall(call) => (
                &call.key,
                &call.output_name,
                &call.provider_call_id,
                &call.arguments,
                true,
            ),
            _ => return Err(unsupported()),
        };
        let arguments = match arguments {
            None => None,
            Some(CallArguments::Json(value)) if value.is_object() => Some(value),
            // An invalid historical call cannot be represented truthfully as a function call with object arguments.
            _ => return Err(projection_failure("unrepresentable_historical_call")),
        };
        Ok(Self {
            key,
            name,
            id: id.as_deref(),
            arguments,
            output,
        })
    }

    pub fn generated_id(&self) -> String {
        let key = format!("{}:{}", self.key.response_id.as_str(), self.key.ordinal);
        let id = uuid::Uuid::new_v5(&uuid::Uuid::NAMESPACE_OID, key.as_bytes());
        format!("call_{}", id.simple())
    }
}

pub(super) fn call_kind(
    output: &OutputRequirement,
    name: String,
    provider_call_id: Option<String>,
) -> PartKind {
    if matches!(output, OutputRequirement::OutputTool { declarations, .. } if declarations.iter().any(|tool| tool.name == name))
    {
        PartKind::OutputCall {
            name,
            provider_call_id,
        }
    } else {
        PartKind::FunctionCall {
            name,
            provider_call_id,
        }
    }
}

#[derive(Clone, Copy)]
pub(super) struct Reply<'a> {
    pub content: &'a [Content],
    pub disposition: Option<&'a CallDisposition>,
}

impl Reply<'_> {
    pub fn is_error(&self) -> bool {
        !matches!(
            self.disposition,
            Some(
                CallDisposition::Returned
                    | CallDisposition::Retained { .. }
                    | CallDisposition::Output(
                        OutputSettlement::Selected
                            | OutputSettlement::Unused
                            | OutputSettlement::Suppressed
                    )
            )
        )
    }

    pub fn status(&self) -> &'static str {
        match self.disposition {
            Some(CallDisposition::Returned) => "returned",
            Some(
                CallDisposition::Failed(_) | CallDisposition::Output(OutputSettlement::Failed(_)),
            ) => "failed",
            Some(CallDisposition::Denied { .. }) => "denied",
            Some(CallDisposition::Skipped { .. }) => "skipped",
            Some(CallDisposition::Retained { .. }) => "retained",
            Some(CallDisposition::Interrupted { .. }) => "interrupted",
            Some(CallDisposition::Output(OutputSettlement::Selected)) => "selected",
            Some(CallDisposition::Output(OutputSettlement::Unused)) => "unused",
            Some(CallDisposition::Output(OutputSettlement::Suppressed)) => "suppressed",
            None => "retry",
        }
    }
}

pub(super) fn batch<'a, 'b, 'c: 'b>(
    request: &'a ModelRequest,
    calls: impl ExactSizeIterator<Item = &'b Call<'c>>,
) -> Result<(Vec<Reply<'a>>, &'a [RequestPart]), SafeFailure> {
    let invalid = || projection_failure("invalid_tool_reply_batch");
    let mut ready = BTreeMap::new();
    let mut index = 0;
    for part in &request.parts {
        let (key, content, disposition) = match part {
            RequestPart::ToolReturn(reply) => (
                &reply.call,
                reply.content.as_slice(),
                Some(&reply.disposition),
            ),
            RequestPart::RetryPrompt {
                call: Some(key),
                content,
                ..
            } => (key, content.as_slice(), None),
            _ => break,
        };
        if ready
            .insert(
                key,
                Reply {
                    content,
                    disposition,
                },
            )
            .is_some()
        {
            return Err(invalid());
        }
        index += 1;
    }
    if ready.len() != calls.len() {
        return Err(invalid());
    }
    let replies = calls
        .map(|call| {
            let reply = ready.remove(call.key).ok_or_else(invalid)?;
            if reply
                .disposition
                .is_some_and(|value| matches!(value, CallDisposition::Output(_)) != call.output)
            {
                return Err(invalid());
            }
            Ok(reply)
        })
        .collect::<Result<_, _>>()?;
    Ok((replies, &request.parts[index..]))
}

pub(super) fn plain_part(part: &RequestPart) -> Result<(bool, &[Content]), SafeFailure> {
    match part {
        RequestPart::Instructions { content, .. } => Ok((true, content)),
        RequestPart::UserInput { content, .. }
        | RequestPart::RetryPrompt {
            call: None,
            content,
            ..
        }
        | RequestPart::Continuation {
            context: content, ..
        } => Ok((false, content)),
        _ => Err(projection_failure("invalid_tool_reply_batch")),
    }
}

pub(super) fn portable_text(content: &Content) -> Option<String> {
    match content {
        Content::Text(text) => Some(text.clone()),
        Content::Structured { value, .. } => Some(value.to_string()),
        _ => None,
    }
}

pub(super) fn bytes(value: &BytesValue) -> Result<String, SafeFailure> {
    match value {
        BytesValue::Inline(bytes) if !bytes.is_empty() => Ok(STANDARD.encode(bytes)),
        _ => Err(projection_failure("unresolved_content")),
    }
}

pub(super) fn private(value: &BytesValue) -> Option<&str> {
    match value {
        BytesValue::Inline(bytes) => std::str::from_utf8(bytes).ok(),
        BytesValue::Ref(_) => None,
    }
}

pub(super) fn authenticated_url(value: &str, scheme: &str) -> bool {
    !value.contains('\\')
        && !value
            .chars()
            .any(|character| character.is_control() || character.is_whitespace())
        && Url::parse(value).is_ok_and(|url| {
            url.scheme() == scheme
                && url.host_str().is_some()
                && url.username().is_empty()
                && url.password().is_none()
                && url.fragment().is_none()
        })
}

pub(super) fn output_limit(prepared: &PreparedModelRequest) -> Result<Option<u64>, SafeFailure> {
    let settings = prepared.settings();
    let capabilities = &prepared.profile().capabilities;
    let mut limit = settings.max_output_tokens.or(capabilities.output_limit);
    if settings.max_output_tokens.is_none()
        && let (Some(input), Some(context)) = (settings.input_tokens, capabilities.context_limit)
    {
        let remaining = context.saturating_sub(input);
        limit = Some(limit.map_or(remaining, |limit| limit.min(remaining)));
    }
    if limit == Some(0) {
        return Err(projection_failure("model_context_limit_exceeded"));
    }
    Ok(limit)
}

pub(super) fn required(prepared: &PreparedModelRequest, message: usize, part: usize) -> bool {
    prepared
        .required_parts()
        .contains(&PartTarget { message, part })
}

pub(super) fn turn(
    turns: &mut Vec<Value>,
    role: &str,
    parts_key: &str,
    mut parts: Vec<Value>,
    merge: bool,
) {
    if parts.is_empty() {
        return;
    }
    if merge
        && let Some(prior) = turns.last_mut().filter(|prior| prior["role"] == role)
        && let Some(prior) = prior[parts_key].as_array_mut()
    {
        prior.append(&mut parts);
    } else {
        turns.push(json!({"role": role, (parts_key): parts}));
    }
}
