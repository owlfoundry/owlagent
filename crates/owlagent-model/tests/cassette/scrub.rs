//! Fail-closed scrubber for the fixed text-only recording recipes.
//! Unknown fields or enum values require an explicit review before recording can proceed.
use std::collections::BTreeMap;

use base64::{Engine as _, engine::general_purpose::STANDARD};
use serde_json::Value;

use super::schema::{End, Http, Result, parse_json};

pub const MAX_BYTES: usize = 2 * 1024 * 1024;
pub const MAX_FRAME: usize = 256 * 1024;
pub const SENTINEL: &str = "OWLAGENT_PRIVATE_SENTINEL";

#[derive(Default)]
pub struct Scrub {
    ids: BTreeMap<&'static str, BTreeMap<String, String>>,
}

impl Scrub {
    pub fn frame(&mut self, raw: &str, model: &str, protocol: Protocol) -> Result<Value> {
        if raw.len() > MAX_FRAME {
            return Err("upstream event exceeds recording limit".into());
        }
        let mut value = parse_json(raw)?;
        let accepted = match protocol {
            Protocol::Chat => value["object"] == "chat.completion.chunk",
            Protocol::Responses => matches!(
                value["type"].as_str(),
                Some(
                    "response.created"
                        | "response.in_progress"
                        | "response.output_item.added"
                        | "response.output_item.done"
                        | "response.content_part.added"
                        | "response.content_part.done"
                        | "response.output_text.delta"
                        | "response.output_text.done"
                        | "response.completed"
                )
            ),
            Protocol::Google => {
                value.get("candidates").is_some() || value.get("usageMetadata").is_some()
            }
        };
        if !accepted || value.get("error").is_some_and(|error| !error.is_null()) {
            return Err("upstream event is outside the recording recipe".into());
        }
        self.object(&mut value, model, protocol.root(), 0)?;
        Ok(value)
    }

    pub fn http(&mut self, raw: &[u8], model: &str, protocol: Protocol) -> Result<Http> {
        if raw.len() > MAX_BYTES {
            return Err("upstream body exceeds recording limit".into());
        }
        let raw = std::str::from_utf8(raw).map_err(|_| "invalid upstream SSE UTF-8")?;
        let mut rest = raw.strip_prefix('\u{feff}').unwrap_or(raw);
        let mut body = String::new();
        let mut cuts = vec![];
        let mut data = Vec::new();
        let mut data_ending = "";
        let mut done = false;
        let mut frames = 0;
        let mut terminal = false;
        while !rest.is_empty() {
            let (line, eol, tail) = line(rest)?;
            rest = tail;
            if line.is_empty() {
                if !data.is_empty() {
                    if done {
                        return Err("unexpected SSE data after terminal marker".into());
                    }
                    let event = data.join("\n");
                    let safe = if event == "[DONE]" && matches!(protocol, Protocol::Chat) {
                        done = true;
                        "[DONE]".into()
                    } else {
                        let safe = self.frame(&event, model, protocol)?;
                        terminal |= matches!(protocol, Protocol::Google)
                            && safe["candidates"].as_array().is_some_and(|items| {
                                items.iter().any(|item| item["finishReason"] == "STOP")
                            });
                        frames += 1;
                        safe.to_string()
                    };
                    body.push_str("data: ");
                    body.push_str(&safe);
                    body.push_str(data_ending);
                    data.clear();
                }
                body.push_str(eol);
                cuts.push(body.len());
            } else if let Some(tail) = line.strip_prefix("data:") {
                if data.is_empty() {
                    data_ending = eol;
                }
                data.push(tail.strip_prefix(' ').unwrap_or(tail));
            } else if line.starts_with(':') && data.is_empty() {
                body.push_str(": cassette");
                body.push_str(eol);
            } else {
                return Err("unsupported upstream SSE field".into());
            }
        }
        if !data.is_empty() || frames == 0 || !(done || terminal) || body.len() > MAX_BYTES {
            return Err("incomplete or over-limit upstream SSE transcript".into());
        }
        cuts.retain(|&cut| cut < body.len());
        Ok(Http {
            body,
            cuts,
            end: End::Eof,
        })
    }

    fn object(&mut self, value: &mut Value, model: &str, shape: Shape, depth: usize) -> Result<()> {
        if depth > 16 {
            return Err("upstream JSON exceeds recording depth".into());
        }
        let map = value
            .as_object_mut()
            .ok_or("unexpected upstream JSON structure")?;
        // These fields are not inputs to text-only replay. Remove them before recursing.
        map.retain(|key, _| {
            !matches!(
                key.as_str(),
                "authorization"
                    | "x-api-key"
                    | "x-goog-api-key"
                    | "api_key"
                    | "cookie"
                    | "set-cookie"
                    | "account"
                    | "account_id"
                    | "organization"
                    | "organization_id"
                    | "project"
                    | "project_id"
                    | "sec-websocket-key"
                    | "sec-websocket-accept"
                    | "system_fingerprint"
                    | "safety_identifier"
                    | "prompt_cache_key"
                    | "user"
                    | "token"
                    | "access_token"
                    | "refresh_token"
                    | "encrypted_content"
                    | "signed_url"
            )
        });
        for (key, value) in map {
            match shape
                .rule(key)
                .ok_or("unknown field in upstream recording schema")?
            {
                Rule::Id(domain) => {
                    if !value.is_null() {
                        *value = Value::String(
                            self.id(domain, value.as_str().ok_or("invalid upstream ID")?),
                        );
                    }
                }
                Rule::Signature => {
                    let raw = value
                        .as_str()
                        .filter(|s| !s.is_empty())
                        .ok_or("invalid thought signature")?;
                    *value = Value::String(STANDARD.encode(self.id("signature", raw)));
                }
                Rule::Text => {
                    if !value.is_null()
                        && !value.as_str().ok_or("invalid upstream text")?.is_empty()
                    {
                        *value = Value::String("fixture output".into());
                    }
                }
                Rule::Fragment => {
                    if !value.is_null() {
                        let raw = value.as_str().ok_or("invalid upstream text fragment")?;
                        // Preserve delta/final equality without retaining any original character.
                        *value = Value::String("x".repeat(raw.chars().count()));
                    }
                }
                Rule::Model
                    if value
                        .as_str()
                        .is_some_and(|served| model_matches(model, served)) => {}
                Rule::Count if value.is_null() || value.is_u64() => (),
                Rule::Bool if value.is_null() || value.is_boolean() => (),
                Rule::Null if value.is_null() => (),
                Rule::Empty
                    if value.as_array().is_some_and(Vec::is_empty)
                        || value.as_object().is_some_and(serde_json::Map::is_empty) => {}
                Rule::Float if value.is_null() || value.is_number() => (),
                Rule::Enum(tokens)
                    if value.is_null()
                        || value.as_str().is_some_and(|token| tokens.contains(&token)) => {}
                Rule::Object(child) if !value.is_null() => {
                    self.object(value, model, child, depth + 1)?;
                }
                Rule::Object(_) => (),
                Rule::Array(child) => {
                    for item in value.as_array_mut().ok_or("expected upstream array")? {
                        self.object(item, model, child, depth + 1)?;
                    }
                }
                _ => return Err("unexpected upstream value in recording schema".into()),
            }
        }
        Ok(())
    }

    fn id(&mut self, domain: &'static str, original: &str) -> String {
        let names = self.ids.entry(domain).or_default();
        let n = names.len() + 1;
        names
            .entry(original.into())
            .or_insert_with(|| format!("{domain}_fixture_{n}"))
            .clone()
    }
}

#[derive(Clone, Copy)]
pub enum Protocol {
    Chat,
    Responses,
    Google,
}

impl Protocol {
    fn root(self) -> Shape {
        match self {
            Self::Chat => Shape::Chat,
            Self::Responses => Shape::Event,
            Self::Google => Shape::Google,
        }
    }
}

#[derive(Clone, Copy)]
enum Shape {
    Chat,
    Choice,
    Delta,
    Usage,
    TokenDetails,
    Event,
    Response,
    Item,
    Part,
    Reasoning,
    TextConfig,
    Format,
    Google,
    Candidate,
    Content,
    GooglePart,
    GoogleUsage,
    Modality,
}

#[derive(Clone, Copy)]
enum Rule {
    Id(&'static str),
    Signature,
    Text,
    Fragment,
    Model,
    Count,
    Bool,
    Null,
    Empty,
    Float,
    Enum(&'static [&'static str]),
    Object(Shape),
    Array(Shape),
}

impl Shape {
    #[expect(
        clippy::match_same_arms,
        clippy::too_many_lines,
        reason = "keep the closed field schema grouped by wire shape"
    )]
    fn rule(self, key: &str) -> Option<Rule> {
        use Rule::{
            Array, Bool, Count, Empty, Enum, Float, Fragment, Id, Model, Null, Object, Signature,
            Text,
        };
        let result = match (self, key) {
            (Self::Chat | Self::Response, "id") | (Self::Google, "responseId") => Id("resp"),
            (Self::Chat | Self::Response, "model") | (Self::Google, "modelVersion") => Model,
            (Self::Chat, "object") => Enum(&["chat.completion.chunk"]),
            (Self::Chat, "choices") => Array(Self::Choice),
            (Self::Chat | Self::Response, "created" | "created_at" | "completed_at") => Count,
            (Self::Chat | Self::Response, "service_tier") => {
                Enum(&["default", "auto", "priority", "flex", "scale"])
            }
            (Self::Chat | Self::Response, "usage") => Object(Self::Usage),
            (Self::Choice | Self::Candidate, "index") => Count,
            (Self::Choice, "delta") => Object(Self::Delta),
            (Self::Choice, "finish_reason") => Enum(&["stop", "length", "content_filter"]),
            (Self::Choice, "logprobs") => Null,
            (Self::Delta | Self::Item | Self::Content, "role") => Enum(&["assistant", "model"]),
            (Self::Delta, "content" | "refusal" | "reasoning_content") => Text,
            (
                Self::Usage,
                "input_tokens" | "output_tokens" | "prompt_tokens" | "completion_tokens"
                | "total_tokens",
            ) => Count,
            (
                Self::Usage,
                "input_tokens_details"
                | "output_tokens_details"
                | "prompt_tokens_details"
                | "completion_tokens_details",
            ) => Object(Self::TokenDetails),
            (
                Self::TokenDetails,
                "cached_tokens"
                | "audio_tokens"
                | "reasoning_tokens"
                | "accepted_prediction_tokens"
                | "rejected_prediction_tokens",
            ) => Count,
            (Self::Event, "type") => Enum(&[
                "response.created",
                "response.in_progress",
                "response.output_item.added",
                "response.output_item.done",
                "response.content_part.added",
                "response.content_part.done",
                "response.output_text.delta",
                "response.output_text.done",
                "response.completed",
            ]),
            (Self::Event, "event_id") => Id("event"),
            (Self::Event, "response_id") | (Self::Response, "previous_response_id") => Id("resp"),
            (Self::Event, "item_id") | (Self::Item, "id") => Id("item"),
            (Self::Event, "output_index" | "content_index" | "sequence_number") => Count,
            (Self::Event, "response") => Object(Self::Response),
            (Self::Event, "item") => Object(Self::Item),
            (Self::Event, "part") => Object(Self::Part),
            (Self::Event, "delta" | "text") | (Self::Part, "text") => Fragment,
            (Self::GooglePart, "text") => Text,
            (Self::Response, "object") => Enum(&["response"]),
            (Self::Response | Self::Item, "status") => Enum(&["in_progress", "completed"]),
            (Self::Response, "output") => Array(Self::Item),
            (
                Self::Response,
                "error"
                | "incomplete_details"
                | "conversation"
                | "prompt"
                | "prompt_cache_retention",
            ) => Null,
            (Self::Response, "instructions") => Text,
            (Self::Response, "parallel_tool_calls" | "store" | "background")
            | (Self::GooglePart, "thought") => Bool,
            (Self::Response, "max_output_tokens" | "max_tool_calls" | "top_logprobs") => Count,
            (
                Self::Response,
                "temperature" | "top_p" | "frequency_penalty" | "presence_penalty",
            ) => Float,
            (Self::Response, "tools" | "metadata")
            | (Self::Part, "annotations")
            | (Self::Event | Self::Part, "logprobs") => Empty,
            (Self::Response, "tool_choice") => Enum(&["auto", "none"]),
            (Self::Response, "truncation") => Enum(&["disabled", "auto"]),
            (Self::Response, "text") => Object(Self::TextConfig),
            (Self::Response, "reasoning") => Object(Self::Reasoning),
            (Self::Reasoning, "effort") => {
                Enum(&["none", "minimal", "low", "medium", "high", "xhigh"])
            }
            (Self::Reasoning, "summary") => Null,
            (Self::TextConfig, "format") => Object(Self::Format),
            (Self::TextConfig, "verbosity") => Enum(&["low", "medium", "high"]),
            (Self::Format, "type") => Enum(&["text"]),
            (Self::Item, "type") => Enum(&["message", "reasoning"]),
            (Self::Item, "content") => Array(Self::Part),
            (Self::Item, "summary") => Array(Self::Part),
            (Self::Part, "type") => Enum(&["output_text", "summary_text", "reasoning_text"]),
            (Self::Google, "candidates") => Array(Self::Candidate),
            (Self::Google, "usageMetadata") => Object(Self::GoogleUsage),
            (Self::Candidate, "finishReason") => Enum(&["STOP"]),
            (Self::Candidate, "content") => Object(Self::Content),
            (Self::Content, "parts") => Array(Self::GooglePart),
            (Self::GooglePart, "thoughtSignature") => Signature,
            (
                Self::GoogleUsage,
                "promptTokenCount"
                | "candidatesTokenCount"
                | "thoughtsTokenCount"
                | "cachedContentTokenCount"
                | "totalTokenCount"
                | "toolUsePromptTokenCount",
            ) => Count,
            (
                Self::GoogleUsage,
                "promptTokensDetails"
                | "cacheTokensDetails"
                | "candidatesTokensDetails"
                | "toolUsePromptTokensDetails",
            ) => Array(Self::Modality),
            (Self::Modality, "modality") => Enum(&["TEXT", "IMAGE", "AUDIO", "VIDEO", "DOCUMENT"]),
            (Self::Modality, "tokenCount") => Count,
            _ => return None,
        };
        Some(result)
    }
}

fn model_matches(model: &str, served: &str) -> bool {
    served == model
        || served.strip_prefix(model).is_some_and(|suffix| {
            // Preserve a provider's dated deployment, but not arbitrary suffixes or account IDs.
            suffix.len() == 11
                && suffix.bytes().enumerate().all(|(i, c)| {
                    if [0, 5, 8].contains(&i) {
                        c == b'-'
                    } else {
                        c.is_ascii_digit()
                    }
                })
        })
}

fn line(input: &str) -> Result<(&str, &str, &str)> {
    let i = input.find(['\r', '\n']).ok_or("unterminated SSE line")?;
    let tail = &input[i..];
    let size = if tail.starts_with("\r\n") { 2 } else { 1 };
    Ok((&input[..i], &tail[..size], &tail[size..]))
}
