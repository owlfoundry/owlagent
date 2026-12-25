//! The same enforcement boundary serves live frames, replay and run input.

use serde_json::Value;

use super::{Event, RunAgentInput};

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum WireWarning {
    UnknownEvent(String),
    UnknownVariant { field: &'static str, value: String },
    Compatibility(&'static str),
    StateNeedsSnapshot,
    ActivityNeedsSnapshot(String),
    UnknownEncryptedTarget(String),
}

#[derive(Debug, thiserror::Error)]
pub enum DecodeError {
    #[error("malformed AG-UI payload: {0}")]
    Json(#[from] serde_json::Error),
    #[error("AG-UI event requires a string type")]
    MissingType,
    #[error("consumer middleware rejected the input: {0}")]
    Middleware(String),
}

pub type DecodeWarnings = Vec<WireWarning>;

/// Process one decoded JSON event. Middleware sees the compatibility-translated value before
/// closed objects and unions are enforced by the typed wire decoder.
///
/// # Errors
/// Returns an error for middleware failure or an invalid known field.
pub fn decode_event(
    mut value: Value,
    middleware: impl FnOnce(&mut Value) -> Result<(), String>,
) -> Result<(Option<Event>, DecodeWarnings), DecodeError> {
    let mut warnings = Vec::new();
    compatibility(&mut value, &mut warnings);
    middleware(&mut value).map_err(DecodeError::Middleware)?;
    let kind = value
        .get("type")
        .and_then(Value::as_str)
        .ok_or(DecodeError::MissingType)?;
    if !super::event::EVENT_TYPES.contains(&kind) {
        warnings.push(WireWarning::UnknownEvent(kind.into()));
        return Ok((None, warnings));
    }
    match kind {
        "RUN_STARTED" => {
            if let Some(input) = value.get_mut("input") {
                sanitize_input(input, &mut warnings);
            }
        }
        "RUN_FINISHED" | "SUBAGENT_FINISHED" => {
            let kinds: &[_] = if kind == "RUN_FINISHED" {
                &["success", "interrupt", "cancelled"]
            } else {
                &["success", "suspended"]
            };
            if value
                .get("outcome")
                .is_some_and(|o| unknown(o.get("type"), "outcome.type", kinds, &mut warnings))
                && let Some(o) = value.as_object_mut()
            {
                o.remove("outcome");
            }
        }
        "TEXT_MESSAGE_START" | "TEXT_MESSAGE_CHUNK" => {
            if unknown(
                value.get("role"),
                "role",
                &["developer", "system", "assistant", "user"],
                &mut warnings,
            ) && let Some(o) = value.as_object_mut()
            {
                o.remove("role");
            }
        }
        "REASONING_ENCRYPTED_VALUE"
            if unknown(
                value.get("subtype"),
                "subtype",
                &["tool-call", "message"],
                &mut warnings,
            ) =>
        {
            return Ok((None, warnings));
        }
        "MESSAGES_SNAPSHOT" => sanitize_messages(&mut value, &mut warnings),
        "TOOL_CALL_RESULT" => sanitize_content(&mut value, &mut warnings),
        _ => (),
    }
    Ok((Some(serde_json::from_value(value)?), warnings))
}

/// Apply middleware and enforcement to input. Use `RunAgentInput::for_run` before sending it.
///
/// # Errors
/// Returns an error for middleware failure or an invalid known field.
pub fn decode_run_input(
    mut value: Value,
    middleware: impl FnOnce(&mut Value) -> Result<(), String>,
) -> Result<(RunAgentInput, DecodeWarnings), DecodeError> {
    let mut warnings = Vec::new();
    middleware(&mut value).map_err(DecodeError::Middleware)?;
    sanitize_input(&mut value, &mut warnings);
    Ok((serde_json::from_value(value)?, warnings))
}

fn unknown(
    value: Option<&Value>,
    field: &'static str,
    allowed: &[&str],
    warnings: &mut DecodeWarnings,
) -> bool {
    if let Some(value) = value
        .and_then(Value::as_str)
        .filter(|s| !allowed.contains(s))
    {
        warnings.push(WireWarning::UnknownVariant {
            field,
            value: value.into(),
        });
        true
    } else {
        false
    }
}

fn sanitize_input(value: &mut Value, warnings: &mut DecodeWarnings) {
    sanitize_messages(value, warnings);
    if let Some(resume) = value.get_mut("resume").and_then(Value::as_array_mut) {
        resume.retain(|entry| {
            !unknown(
                entry.get("status"),
                "resume.status",
                &["resolved", "cancelled"],
                warnings,
            )
        });
    }
}

fn sanitize_messages(value: &mut Value, warnings: &mut DecodeWarnings) {
    let Some(messages) = value.get_mut("messages").and_then(Value::as_array_mut) else {
        return;
    };
    messages.retain_mut(|message| {
        if unknown(
            message.get("role"),
            "messages.role",
            &[
                "user",
                "assistant",
                "system",
                "developer",
                "reasoning",
                "activity",
                "tool",
            ],
            warnings,
        ) {
            return false;
        }
        match message.get("role").and_then(Value::as_str) {
            Some("user" | "tool") => sanitize_content(message, warnings),
            Some("assistant") => {
                if let Some(calls) = message.get_mut("toolCalls").and_then(Value::as_array_mut) {
                    calls.retain(|call| {
                        !unknown(
                            call.get("type"),
                            "messages.toolCalls.type",
                            &["function"],
                            warnings,
                        )
                    });
                }
            }
            _ => (),
        }
        true
    });
}

fn sanitize_content(value: &mut Value, warnings: &mut DecodeWarnings) {
    let Some(parts) = value.get_mut("content").and_then(Value::as_array_mut) else {
        return;
    };
    parts.retain(|part| {
        !unknown(
            part.get("type"),
            "content.type",
            &["text", "audio", "image", "video", "document"],
            warnings,
        ) && (!matches!(
            part.get("type").and_then(Value::as_str),
            Some("audio" | "image" | "video" | "document")
        ) || !unknown(
            part.get("source").and_then(|source| source.get("type")),
            "content.source.type",
            &["data", "file", "url"],
            warnings,
        ))
    });
}

fn compatibility(value: &mut Value, warnings: &mut DecodeWarnings) {
    let Some(object) = value.as_object_mut() else {
        return;
    };
    // Older reasoning spans were called THINKING. Only convert the retired shapes.
    let replacement = match object.get("type").and_then(Value::as_str) {
        Some("THINKING_START") => "REASONING_START",
        Some("THINKING_END") => "REASONING_END",
        Some("THINKING_TEXT_MESSAGE_START") => "REASONING_MESSAGE_START",
        Some("THINKING_TEXT_MESSAGE_CONTENT") => "REASONING_MESSAGE_CONTENT",
        Some("THINKING_TEXT_MESSAGE_END") => "REASONING_MESSAGE_END",
        _ => return,
    };
    object.insert("type".into(), replacement.into());
    if replacement == "REASONING_MESSAGE_START" {
        object
            .entry("role")
            .or_insert(Value::String("reasoning".into()));
    }
    warnings.push(WireWarning::Compatibility(replacement));
}
