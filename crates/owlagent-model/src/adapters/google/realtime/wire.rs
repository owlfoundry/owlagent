use base64::{Engine as _, engine::general_purpose::STANDARD};
use owlagent_core::{RequestUsage, SafeFailure};
use serde_json::{Map, Value, json};

use super::{super::decode::GoogleUsage, GoogleRealtimeOptions};
use crate::{
    ToolDefinition,
    projection::projection_failure,
    realtime::{
        OutputMode, RealtimeConfig, RealtimeHistoryRole, RealtimeHistoryTurn, RealtimeToolResult,
        RealtimeTruncation,
    },
    stream::protocol,
};

pub(super) fn encode(value: &Value, limit: usize) -> Result<String, SafeFailure> {
    let text = value.to_string();
    if text.len() > limit {
        return Err(protocol("google_live_frame_limit"));
    }
    Ok(text)
}

pub(super) fn setup(
    model: &str,
    options: &GoogleRealtimeOptions,
    config: &RealtimeConfig,
    context_limit: Option<u64>,
) -> Result<Value, SafeFailure> {
    let modality = match config.output {
        OutputMode::Audio => "AUDIO",
        OutputMode::Text => "TEXT",
    };
    let mut setup = json!({
        "model": model,
        "generationConfig": {"responseModalities": [modality]},
        "realtimeInputConfig": {"automaticActivityDetection": {"disabled": true}, "activityHandling": "START_OF_ACTIVITY_INTERRUPTS", "turnCoverage": "TURN_INCLUDES_ALL_INPUT"},
        "contextWindowCompression": {"slidingWindow": {}},
        "sessionResumption": {},
    });
    if let (Some(limit), RealtimeTruncation::RetentionRatio(ratio)) =
        (context_limit, config.truncation)
    {
        let target = (limit.saturating_mul(u64::from(ratio)) / 100).max(1);
        setup["contextWindowCompression"] = json!({"triggerTokens": limit.to_string(), "slidingWindow": {"targetTokens": target.to_string()}});
    }
    if !config.instructions.is_empty() {
        setup["systemInstruction"] = json!({"parts":[{"text": config.instructions}]});
    }
    if let Some(temperature) = &config.temperature {
        setup["generationConfig"]["temperature"] = json!(temperature);
    }
    if let Some(tokens) = config.max_output_tokens {
        setup["generationConfig"]["maxOutputTokens"] = json!(tokens);
    }
    if let Some(budget) = options.thinking_budget {
        setup["generationConfig"]["thinkingConfig"] = json!({"thinkingBudget": budget});
    }
    if config.input_transcription {
        setup["inputAudioTranscription"] = json!({});
    }
    if config.output == OutputMode::Audio && config.output_transcription {
        setup["outputAudioTranscription"] = json!({});
    }
    if options.proactive_audio {
        setup["proactivity"] = json!({"proactiveAudio": true});
    }
    let behavior = if options.non_blocking_tools {
        "NON_BLOCKING"
    } else {
        "BLOCKING"
    };
    let functions = config.tools.iter().map(|definition| {
        let ToolDefinition::Function { name, description, input_schema, .. } = definition else {
            return Err(projection_failure("google_live_unsupported_tool"));
        };
        let mut tool = json!({"name": name, "parameters": schema(input_schema, input_schema, 0)?, "behavior": behavior});
        if let Some(description) = description { tool["description"] = description.as_str().into(); }
        Ok(tool)
    }).collect::<Result<Vec<_>, SafeFailure>>()?;
    if !functions.is_empty() {
        setup["tools"] = json!([{"functionDeclarations": functions}]);
    }
    Ok(json!({"setup": setup}))
}

fn schema(value: &Value, root: &Value, depth: u8) -> Result<Value, SafeFailure> {
    let invalid = || projection_failure("google_live_unsupported_tool_schema");
    if depth >= 40 {
        return Err(invalid());
    }
    let object = value.as_object().ok_or_else(invalid)?;
    if let Some(reference) = object.get("$ref") {
        let pointer = reference
            .as_str()
            .and_then(|reference| reference.strip_prefix('#'))
            .ok_or_else(invalid)?;
        return schema(root.pointer(pointer).ok_or_else(invalid)?, root, depth + 1);
    }
    let mut result = Map::new();
    if let Some(variants) = object.get("anyOf") {
        let variants = variants.as_array().ok_or_else(invalid)?;
        let (nullable, nonnull): (Vec<_>, Vec<_>) = variants
            .iter()
            .partition(|variant| variant.get("type").and_then(Value::as_str) == Some("null"));
        if nullable.len() == 1 && nonnull.len() == 1 {
            let Value::Object(converted) = schema(nonnull[0], root, depth + 1)? else {
                return Err(invalid());
            };
            result = converted;
            result.insert("nullable".into(), true.into());
        } else {
            return Err(invalid());
        }
    }
    if let Some(kind) = object.get("type") {
        let kind = if let Some(kind) = kind.as_str() {
            kind
        } else {
            let variants = kind
                .as_array()
                .filter(|values| values.len() == 2 && values.contains(&json!("null")))
                .ok_or_else(invalid)?;
            result.insert("nullable".into(), true.into());
            variants
                .iter()
                .find_map(|value| value.as_str().filter(|kind| *kind != "null"))
                .ok_or_else(invalid)?
        };
        if !matches!(
            kind,
            "boolean" | "integer" | "number" | "string" | "array" | "object"
        ) {
            return Err(invalid());
        }
        result.insert("type".into(), kind.to_ascii_uppercase().into());
    }
    for key in [
        "description",
        "format",
        "title",
        "enum",
        "required",
        "nullable",
        "minimum",
        "maximum",
        "minItems",
        "maxItems",
        "minLength",
        "maxLength",
        "pattern",
        "minProperties",
        "maxProperties",
        "propertyOrdering",
    ] {
        if let Some(value) = object.get(key) {
            result.insert(key.into(), value.clone());
        }
    }
    if let Some(properties) = object.get("properties") {
        let properties = properties.as_object().ok_or_else(invalid)?;
        let mapped = properties
            .iter()
            .map(|(name, value)| Ok((name.clone(), schema(value, root, depth + 1)?)))
            .collect::<Result<Map<_, _>, SafeFailure>>()?;
        result.insert("properties".into(), mapped.into());
    }
    if let Some(items) = object.get("items") {
        result.insert("items".into(), schema(items, root, depth + 1)?);
    }
    if !result.contains_key("type") {
        return Err(invalid());
    }
    Ok(result.into())
}

pub(super) fn seed(history: &[RealtimeHistoryTurn]) -> Value {
    let turns = history
        .iter()
        .map(|turn| {
            let role = match turn.role {
                RealtimeHistoryRole::User => "user",
                RealtimeHistoryRole::Assistant => "model",
            };
            json!({"role": role, "parts": [{"text": turn.text}]})
        })
        .collect::<Vec<_>>();
    json!({"clientContent": {"turns": turns, "turnComplete": false}})
}

pub(super) fn audio(rate: u32, bytes: &[u8]) -> Value {
    json!({"realtimeInput": {"audio": blob(&format!("audio/pcm;rate={rate}"), bytes)}})
}

pub(super) fn video(bytes: &[u8]) -> Value {
    json!({"realtimeInput": {"video": blob("image/jpeg", bytes)}})
}

fn blob(mime: &str, bytes: &[u8]) -> Value {
    json!({"mimeType": mime, "data": STANDARD.encode(bytes)})
}

pub(super) fn result(
    id: &str,
    name: &str,
    result: &RealtimeToolResult,
    non_blocking: bool,
) -> Result<Value, SafeFailure> {
    let mut response = json!({"id": id, "name": name, "response": {"output": result.output}});
    if non_blocking {
        response["scheduling"] = "INTERRUPT".into();
    }
    if !result.images.is_empty() {
        response["parts"] = result
            .images
            .iter()
            .map(|image| {
                if !matches!(
                    image.mime.as_str(),
                    "image/jpeg" | "image/png" | "image/webp"
                ) || image.bytes.is_empty()
                {
                    return Err(projection_failure("google_live_invalid_result_image"));
                }
                Ok(json!({"inlineData": blob(&image.mime, &image.bytes)}))
            })
            .collect::<Result<Vec<_>, SafeFailure>>()?
            .into();
    }
    Ok(json!({"toolResponse": {"functionResponses": [response]}}))
}

pub(super) fn usage(
    state: &mut GoogleUsage,
    value: &Value,
    thought: bool,
) -> Result<RequestUsage, SafeFailure> {
    let mut value = value.clone();
    let fields = value
        .as_object_mut()
        .ok_or_else(|| protocol("provider_invalid_usage"))?;
    for (live, generate) in [
        ("responseTokenCount", "candidatesTokenCount"),
        ("responseTokensDetails", "candidatesTokensDetails"),
    ] {
        if let Some(value) = fields.remove(live) {
            fields.insert(generate.into(), value);
        }
    }
    state.update(&value, thought)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalizes_nullable_tool_parameters_and_strips_json_schema_extensions() {
        let input = json!({"type":"object", "additionalProperties":false, "properties":{
            "size":{"anyOf":[{"type":"integer", "minimum":1}, {"type":"null"}], "default":1},
            "color":{"$ref":"#/$defs/color"}
        }, "$defs":{"color":{"type":"string", "enum":["red","blue"]}}});
        assert_eq!(
            schema(&input, &input, 0).unwrap(),
            json!({"type":"OBJECT", "properties":{
                "size":{"type":"INTEGER", "minimum":1, "nullable":true},
                "color":{"type":"STRING", "enum":["red", "blue"]}
            }})
        );
    }
}
