use owlagent_core::{ErrorKind, SafeFailure};
use reqwest::StatusCode;
use serde_json::Value;

use crate::{
    DispatchDisposition, DispatchError, LocatorTarget, PrimaryFailureCause, PrimaryFailureKind,
    Rejection, stream::protocol,
};

use super::super::http::{extract_http_cause, non_consumption_envelope, stream_error_cause};

use super::lower::{InputSource, ResponsesRequest};

pub(super) fn http_availability(status: StatusCode, body: Option<&Value>, bytes: &[u8]) -> bool {
    if !matches!(
        status,
        StatusCode::TOO_MANY_REQUESTS | StatusCode::SERVICE_UNAVAILABLE
    ) {
        return false;
    }
    if body.is_some() {
        return non_consumption_envelope(bytes);
    }
    std::str::from_utf8(bytes).is_ok_and(|text| {
        let text = text.trim_start_matches('\u{feff}').trim_start();
        !text.starts_with(['{', '['])
            && !text.lines().any(|line| {
                ["data:", "event:", "id:", "retry:", ":"]
                    .iter()
                    .any(|prefix| line.trim_start().starts_with(prefix))
            })
    })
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
        && !stream_error_cause(frame).is_some_and(|cause| cause.kind.is_permanent())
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
        cause: status
            .map(|status| extract_http_cause(status, None))
            .or_else(|| {
                (rejection == Some(Rejection::Availability))
                    .then_some(PrimaryFailureCause::new(PrimaryFailureKind::Availability))
            }),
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
        disposition: rejection.map_or(
            DispatchDisposition::Uncertain,
            DispatchDisposition::Rejected,
        ),
    }
}

#[cfg(test)]
#[test]
fn availability_requires_an_eligible_http_status_and_non_consumption_body() {
    for (status, expected) in [(429, true), (503, true), (502, false), (504, false)] {
        let status = StatusCode::from_u16(status).unwrap();
        for body in [
            "<!DOCTYPE html><html>Unavailable</html>",
            "no healthy upstream",
            "Too Many Requests",
            r#"{"error":{"code":null,"type":"rate_limit_error"}}"#,
        ] {
            let json = serde_json::from_str(body).ok();
            assert_eq!(
                http_availability(status, json.as_ref(), body.as_bytes()),
                expected,
                "{status} {body}"
            );
        }
    }
    for body in [
        "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"r\",\"usage\":{\"input_tokens\":3}}}\n\n",
        "\u{feff} {\"usage\":{\"input_tokens\":3}}",
        "\u{feff}[{",
        "unavailable\n  event: response.created",
        "unavailable\n  id: r",
        "unavailable\nretry: 1",
        "unavailable\n  : heartbeat",
        "{",
        r#"{"error":{"code":null},"usage":{"input_tokens":3}}"#,
        r#"{"error":{"code":null},"output":[{"type":"web_search_call","id":"search","status":"completed"}]}"#,
        r#"{"error":{"code":"invalid_token","details":{"usage":{"input_tokens":3}}}}"#,
        r#"{"type":"response.web_search_call.completed","output_index":0,"item_id":"ws_1"}"#,
        r#"{"error":{"details":[{"code":1,"code":2}]}}"#,
        r#"{"error":{"details":[{"type":"response.in_progress"}]}}"#,
    ] {
        let json = serde_json::from_str(body).ok();
        for status in [
            StatusCode::TOO_MANY_REQUESTS,
            StatusCode::SERVICE_UNAVAILABLE,
        ] {
            assert!(
                !http_availability(status, json.as_ref(), body.as_bytes()),
                "{status} {body}"
            );
        }
    }
}
