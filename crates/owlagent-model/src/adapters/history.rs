use base64::{Engine as _, engine::general_purpose::STANDARD};
use owlagent_core::{
    BytesValue, CallArguments, CallDisposition, CallKey, Content, ModelRequest, OutputSettlement,
    RequestPart, ResponsePart, SafeFailure,
};
use reqwest::Url;
use serde_json::{Value, json};

use crate::{PartTarget, PreparedModelRequest, projection::projection_failure};

pub(super) fn unsupported() -> SafeFailure {
    projection_failure("unsupported_provider_projection")
}

pub(super) struct Call<'a> {
    pub key: &'a CallKey,
    pub name: &'a str,
    pub id: Option<&'a str>,
    pub arguments: Option<&'a Value>,
}

impl<'a> Call<'a> {
    pub fn from_part(part: &'a ResponsePart) -> Result<Self, SafeFailure> {
        let (key, name, id, arguments) = match part {
            ResponsePart::ToolCall(call) => (
                &call.key,
                &call.tool_name,
                &call.provider_call_id,
                &call.arguments,
            ),
            ResponsePart::OutputCall(call) => (
                &call.key,
                &call.output_name,
                &call.provider_call_id,
                &call.arguments,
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
        })
    }

    pub fn generated_id(&self) -> String {
        let key = format!("{}:{}", self.key.response_id.as_str(), self.key.ordinal);
        let id = uuid::Uuid::new_v5(&uuid::Uuid::NAMESPACE_OID, key.as_bytes());
        format!("call_{}", id.simple())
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

pub(super) fn batch(
    request: &ModelRequest,
    count: usize,
) -> Result<(Vec<Reply<'_>>, &[RequestPart]), SafeFailure> {
    let invalid = || projection_failure("invalid_tool_reply_batch");
    if request.parts.len() < count {
        return Err(invalid());
    }
    let replies = request.parts[..count]
        .iter()
        .map(|part| match part {
            RequestPart::ToolReturn(reply) => Ok(Reply {
                content: reply.content.as_slice(),
                disposition: Some(&reply.disposition),
            }),
            RequestPart::RetryPrompt {
                call: Some(_),
                content,
                ..
            } => Ok(Reply {
                content: content.as_slice(),
                disposition: None,
            }),
            _ => Err(invalid()),
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok((replies, &request.parts[count..]))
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
