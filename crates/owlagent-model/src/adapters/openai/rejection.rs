use std::collections::BTreeSet;

use owlagent_core::{ErrorKind, SafeFailure};
use reqwest::StatusCode;
use serde::de;
use serde_json::Value;

use crate::{DispatchError, DispatchFailure, LocatorTarget, Rejection, stream::protocol};

use super::lower::{InputSource, ResponsesRequest};

/// A non-consumption proof must be a complete object without ambiguous keys or evidence.
pub(super) fn non_consumption_envelope(bytes: &[u8]) -> bool {
    struct EnvelopeValue {
        event_type: bool,
    }

    impl<'de> de::DeserializeSeed<'de> for EnvelopeValue {
        type Value = ();

        fn deserialize<D: de::Deserializer<'de>>(self, decoder: D) -> Result<(), D::Error> {
            decoder.deserialize_any(self)
        }
    }

    impl<'de> de::Visitor<'de> for EnvelopeValue {
        type Value = ();

        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("an unambiguous error envelope without consumption evidence")
        }

        fn visit_map<M: de::MapAccess<'de>>(self, mut map: M) -> Result<(), M::Error> {
            let mut keys = BTreeSet::new();
            while let Some(key) = map.next_key::<String>()? {
                if matches!(
                    key.as_str(),
                    "id" | "response_id"
                        | "response"
                        | "usage"
                        | "output"
                        | "output_index"
                        | "item"
                        | "item_id"
                        | "choices"
                        | "native_effects"
                        | "tool_calls"
                ) {
                    return Err(de::Error::custom("consumption evidence in error envelope"));
                }
                let event_type = key == "type";
                if !keys.insert(key) {
                    return Err(de::Error::custom("duplicate key in error envelope"));
                }
                map.next_value_seed(Self { event_type })?;
            }
            Ok(())
        }

        fn visit_seq<S: de::SeqAccess<'de>>(self, mut seq: S) -> Result<(), S::Error> {
            while seq.next_element_seed(Self { event_type: false })?.is_some() {}
            Ok(())
        }

        fn visit_str<E: de::Error>(self, value: &str) -> Result<(), E> {
            if self.event_type && value.starts_with("response.") {
                return Err(E::custom("response event in error envelope"));
            }
            Ok(())
        }

        fn visit_bool<E: de::Error>(self, _: bool) -> Result<(), E> {
            Ok(())
        }
        fn visit_i64<E: de::Error>(self, _: i64) -> Result<(), E> {
            Ok(())
        }
        fn visit_u64<E: de::Error>(self, _: u64) -> Result<(), E> {
            Ok(())
        }
        fn visit_f64<E: de::Error>(self, _: f64) -> Result<(), E> {
            Ok(())
        }
        fn visit_unit<E: de::Error>(self) -> Result<(), E> {
            Ok(())
        }
    }

    let mut decoder = serde_json::Deserializer::from_slice(bytes);
    de::Deserializer::deserialize_map(&mut decoder, EnvelopeValue { event_type: false }).is_ok()
        && decoder.end().is_ok()
}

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
