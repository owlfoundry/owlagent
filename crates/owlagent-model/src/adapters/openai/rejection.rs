use owlagent_core::{ErrorKind, SafeFailure};
use reqwest::StatusCode;
use serde::de;
use serde_json::{Value, value::RawValue};

use crate::{DispatchError, DispatchFailure, LocatorTarget, Rejection, stream::protocol};

use super::lower::{InputSource, ResponsesRequest};

pub(super) fn consumption_fields(value: &Value) -> bool {
    [
        "id",
        "response_id",
        "response",
        "usage",
        "output",
        "item",
        "choices",
        "native_effects",
        "tool_calls",
    ]
    .into_iter()
    .any(|key| value.get(key).is_some())
}

/// Error envelopes used to prove non-consumption must be unambiguous objects.
pub(super) fn unique_object(bytes: &[u8]) -> bool {
    struct UniqueObject;
    impl<'de> de::Visitor<'de> for UniqueObject {
        type Value = ();
        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("an object with unique keys and no arrays")
        }
        fn visit_map<M: de::MapAccess<'de>>(self, mut map: M) -> Result<(), M::Error> {
            let mut keys = std::collections::BTreeSet::new();
            while let Some((key, value)) = map.next_entry::<String, &RawValue>()? {
                if !keys.insert(key) || !unique_value(value.get()) {
                    return Err(de::Error::custom("ambiguous error envelope"));
                }
            }
            Ok(())
        }
    }
    fn unique_value(raw: &str) -> bool {
        match raw.trim_start().as_bytes().first() {
            Some(b'{') => unique_object(raw.as_bytes()),
            Some(b'[') => false,
            _ => true,
        }
    }
    let mut decoder = serde_json::Deserializer::from_slice(bytes);
    de::Deserializer::deserialize_map(&mut decoder, UniqueObject).is_ok() && decoder.end().is_ok()
}

pub(super) fn http_availability(status: StatusCode, body: Option<&Value>, bytes: &[u8]) -> bool {
    if !matches!(
        status,
        StatusCode::TOO_MANY_REQUESTS | StatusCode::SERVICE_UNAVAILABLE
    ) {
        return false;
    }
    if let Some(body) = body {
        return unique_object(bytes)
            && !consumption_fields(body)
            && !consumption_fields(&body["error"]);
    }
    let Ok(text) = std::str::from_utf8(bytes) else {
        return false;
    };
    let text = text.trim_start();
    text.is_empty()
        || (status == StatusCode::SERVICE_UNAVAILABLE
            && ["<!doctype html", "<html"].into_iter().any(|prefix| {
                text.get(..prefix.len())
                    .is_some_and(|start| start.eq_ignore_ascii_case(prefix))
            }))
}

pub(super) fn classify(
    status: Option<StatusCode>,
    frame: &Value,
    lowered: Option<&ResponsesRequest>,
) -> Option<Rejection> {
    // Read only one error record. Never combine the code and target from different records.
    let error = match frame.get("error") {
        Some(value) => value,
        None if status.is_none() && frame.get("type")?.as_str()? == "error" => frame,
        None => return None,
    };
    if ["id", "response", "usage", "output", "item", "choices"]
        .into_iter()
        .any(|key| !frame[key].is_null() || !error[key].is_null())
    {
        return None;
    }
    let code = error.get("code")?.as_str()?;
    let param = error.get("param").and_then(Value::as_str);
    if status == Some(StatusCode::BAD_REQUEST)
        && code == "array_above_max_length"
        && param == Some("input")
        && lowered.is_some()
    {
        let max = error
            .get("max")
            .or_else(|| error.get("max_length"))
            .and_then(Value::as_u64)
            .and_then(|value| usize::try_from(value).ok());
        return Some(Rejection::InputCount { max });
    }
    if status.is_none()
        && matches!(
            code,
            "rate_limit_exceeded" | "server_overloaded" | "service_unavailable"
        )
    {
        return Some(Rejection::Availability);
    }
    if !matches!(
        status,
        Some(StatusCode::BAD_REQUEST | StatusCode::NOT_FOUND) | None
    ) {
        return None;
    }
    let lowered = lowered?;
    let target = param?;
    if code == "previous_response_not_found"
        && target == "previous_response_id"
        && lowered.body.get(target).is_some()
    {
        return Some(Rejection::InvalidLocator {
            target: LocatorTarget::Predecessor,
        });
    }
    if code == "conversation_not_found"
        && target == "conversation"
        && lowered.body.get(target).is_some()
    {
        return Some(Rejection::InvalidLocator {
            target: LocatorTarget::Conversation,
        });
    }
    let (index, suffix) = indexed(target, "input")?;
    match (code, suffix, lowered.sources.get(index)?) {
        (
            "invalid_encrypted_content" | "stale_reasoning",
            "" | ".encrypted_content",
            InputSource::Response(target),
        ) => Some(Rejection::StaleReasoning { target: *target }),
        (
            "item_not_found" | "invalid_item_reference",
            "" | ".id",
            InputSource::Response(target),
        ) => Some(Rejection::InvalidLocator {
            target: LocatorTarget::Part(*target),
        }),
        ("image_too_large" | "file_too_large" | "inline_data_too_large", _, _) => {
            let (content, suffix) = indexed(suffix, ".content")?;
            if !matches!(suffix, "" | ".image_url" | ".file_data") {
                return None;
            }
            Some(Rejection::InlineMedia {
                target: lowered.inline_target(index, content)?,
            })
        }
        _ => None,
    }
}

fn indexed<'a>(value: &'a str, prefix: &str) -> Option<(usize, &'a str)> {
    let (index, rest) = value
        .strip_prefix(prefix)?
        .strip_prefix('[')?
        .split_once(']')?;
    if index.is_empty() || !index.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    Some((index.parse().ok()?, rest))
}

pub(super) fn context_limit(code: Option<&str>) -> bool {
    matches!(
        code,
        Some("context_length_exceeded" | "context_window_exceeded")
    )
}

pub(super) fn failure(
    status: Option<StatusCode>,
    code: Option<&str>,
    default: &str,
) -> SafeFailure {
    if (status.is_none() || status == Some(StatusCode::BAD_REQUEST)) && context_limit(code) {
        SafeFailure {
            kind: ErrorKind::OutputOrLimit,
            message: "The provider context window is exhausted.".into(),
            ..protocol("model_context_exhausted")
        }
    } else if status == Some(StatusCode::UNAUTHORIZED) {
        SafeFailure {
            kind: ErrorKind::InputOrBinding,
            message: "The provider rejected the bound credentials.".into(),
            ..protocol("openai_credentials_rejected")
        }
    } else {
        protocol(default)
    }
}

pub(super) fn error(
    status: Option<StatusCode>,
    code: Option<&str>,
    rejection: Option<Rejection>,
) -> DispatchError {
    DispatchError {
        failure: Box::new(failure(
            status,
            code,
            match rejection {
                Some(Rejection::Availability) => "openai_unavailable",
                Some(Rejection::InputCount { .. }) => "openai_input_item_limit",
                Some(_) => "openai_exact_rejection",
                None => "openai_unclassified_rejection",
            },
        )),
        disposition: rejection.map_or(DispatchFailure::Uncertain, DispatchFailure::Rejected),
    }
}
