use std::{borrow::Cow, collections::BTreeMap};

use base64::{Engine, engine::general_purpose::STANDARD};
use owlagent_core::{
    ModalityUsage, ModelCallId, RawUsageReport, SafeFailure, SubsetInclusion, Usage, UsageCounter,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, value::RawValue};

use crate::{ToolDefinition, projection::projection_failure, stream::protocol};

use crate::realtime::{
    OutputMode, Playback, RealtimeConfig, RealtimeResultImage, RealtimeTruncation, ResponseEnd,
};

#[derive(Serialize)]
#[serde(tag = "type")]
pub(super) enum ClientEvent<'a> {
    #[serde(rename = "session.update")]
    SessionUpdate { session: SessionUpdate<'a> },
    #[serde(rename = "conversation.item.create")]
    Item { item: ClientItem<'a> },
    #[serde(rename = "input_audio_buffer.commit")]
    Commit,
    #[serde(rename = "input_audio_buffer.clear")]
    Clear,
    #[serde(rename = "response.create")]
    Create {
        response: CreateResponse<'a>,
        event_id: &'a str,
    },
    #[serde(rename = "response.cancel")]
    Cancel {
        response_id: &'a str,
        event_id: &'a str,
    },
    #[serde(rename = "conversation.item.truncate")]
    Truncate {
        #[serde(flatten)]
        playback: &'a Playback,
    },
}

impl ClientEvent<'_> {
    pub(super) fn encode(&self, limit: usize) -> Result<String, SafeFailure> {
        let json = serde_json::to_string(self)
            .map_err(|_| projection_failure("invalid_realtime_event"))?;
        if json.len() > limit {
            return Err(projection_failure("realtime_event_too_large"));
        }
        Ok(json)
    }
}

#[derive(Serialize)]
pub(super) struct CreateResponse<'a> {
    metadata: Correlation<'a>,
    #[serde(skip_serializing_if = "Option::is_none")]
    max_output_tokens: Option<u64>,
}

#[derive(Serialize)]
struct Correlation<'a> {
    owlagent_call_id: &'a str,
}

impl<'a> CreateResponse<'a> {
    pub(super) fn new(call: &'a ModelCallId, max_output_tokens: Option<u64>) -> Self {
        Self {
            metadata: Correlation {
                owlagent_call_id: call.as_str(),
            },
            max_output_tokens,
        }
    }
}

#[derive(Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub(super) enum ClientItem<'a> {
    Message {
        id: &'a str,
        role: &'static str,
        content: [InputContent<'a>; 1],
    },
    FunctionCallOutput {
        id: &'a str,
        call_id: &'a str,
        output: &'a str,
    },
}

#[derive(Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub(super) enum InputContent<'a> {
    InputText { text: &'a str },
    OutputText { text: &'a str },
}

#[derive(Serialize)]
pub(super) struct SessionUpdate<'a> {
    #[serde(rename = "type")]
    kind: &'static str,
    instructions: &'a str,
    tools: Vec<Tool<'a>>,
    tool_choice: &'static str,
    output_modalities: [&'static str; 1],
    audio: SessionAudio,
    truncation: Value,
}

impl<'a> SessionUpdate<'a> {
    pub(super) fn new(config: &'a RealtimeConfig, pcm_input: bool) -> Self {
        let pcm_output = matches!(config.output, OutputMode::Audio);
        Self {
            kind: "realtime",
            instructions: &config.instructions,
            tools: config.tools.iter().map(Tool::from).collect(),
            tool_choice: if config.tools.is_empty() {
                "none"
            } else {
                "auto"
            },
            output_modalities: [if pcm_output { "audio" } else { "text" }],
            truncation: match config.truncation {
                RealtimeTruncation::Auto => serde_json::json!("auto"),
                RealtimeTruncation::RetentionRatio(ratio) => {
                    serde_json::json!({"type":"retention_ratio","retention_ratio": f64::from(ratio) / 100.0})
                }
            },
            audio: SessionAudio {
                input: SessionInput {
                    format: pcm_input.then_some(Pcm::FORMAT),
                    turn_detection: (),
                    transcription: config
                        .input_transcription
                        .then(|| serde_json::json!({"model":"gpt-4o-mini-transcribe"})),
                },
                output: pcm_output.then_some(SessionOutput {
                    format: Pcm::FORMAT,
                }),
            },
        }
    }
}

#[derive(Serialize)]
struct Tool<'a> {
    #[serde(rename = "type")]
    kind: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    name: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    parameters: Option<&'a Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    description: Option<&'a str>,
}

impl<'a> From<&'a ToolDefinition> for Tool<'a> {
    fn from(spec: &'a ToolDefinition) -> Self {
        match spec {
            ToolDefinition::Function {
                name,
                input_schema,
                description,
                ..
            } => Self {
                kind: "function",
                name: Some(name),
                parameters: Some(input_schema),
                description: description.as_deref(),
            },
            ToolDefinition::Native { kind, .. } => Self {
                kind,
                name: None,
                parameters: None,
                description: None,
            },
        }
    }
}

#[derive(Serialize)]
struct SessionAudio {
    input: SessionInput,
    #[serde(skip_serializing_if = "Option::is_none")]
    output: Option<SessionOutput>,
}

#[derive(Serialize)]
struct SessionInput {
    #[serde(skip_serializing_if = "Option::is_none")]
    format: Option<Pcm>,
    turn_detection: (),
    transcription: Option<Value>,
}

#[derive(Serialize)]
struct SessionOutput {
    format: Pcm,
}

#[derive(Serialize)]
struct Pcm {
    #[serde(rename = "type")]
    kind: &'static str,
    rate: u16,
}

impl Pcm {
    const FORMAT: Self = Self {
        kind: "audio/pcm",
        rate: 24_000,
    };
}

const AUDIO_PREFIX: &str = r#"{"type":"input_audio_buffer.append","audio":""#;
const AUDIO_SUFFIX: &str = r#""}"#;

pub(super) fn audio_chunk_size(limit: usize) -> usize {
    let raw = limit.saturating_sub(AUDIO_PREFIX.len() + AUDIO_SUFFIX.len()) / 4 * 3;
    raw & !1 // one 16-bit PCM sample, even when base64 makes room for an odd byte count
}

pub(super) fn audio(bytes: &[u8]) -> String {
    base64_event(&[AUDIO_PREFIX], bytes, AUDIO_SUFFIX, usize::MAX)
        .expect("audio chunks fit the envelope")
}

pub(super) fn image(
    id: &str,
    mime: &str,
    bytes: &[u8],
    limit: usize,
) -> Result<String, SafeFailure> {
    // All three interpolated values are generated or selected by the adapter (ASCII, no escapes).
    base64_event(
        &[
            r#"{"type":"conversation.item.create","item":{"id":""#,
            id,
            r#"","type":"message","role":"user","content":[{"type":"input_image","image_url":"data:"#,
            mime,
            ";base64,",
        ],
        bytes,
        r#""}]}}"#,
        limit,
    )
}

pub(super) fn tool_supplement(
    id: &str,
    output_id: &str,
    call_id: &str,
    images: &[RealtimeResultImage],
    limit: usize,
) -> Result<String, SafeFailure> {
    use serde_json::json;

    let too_large = || projection_failure("realtime_event_too_large");
    let mut image_ids = std::collections::BTreeSet::new();
    let mut encoded = 0usize;
    for image in images {
        if image.id.is_empty()
            || image.id.len() > 128
            || !image
                .id
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
            || !image_ids.insert(image.id.as_str())
        {
            return Err(projection_failure("invalid_realtime_result_image_id"));
        }
        encoded = base64::encoded_len(image.bytes.len(), true)
            .and_then(|size| encoded.checked_add(size))
            .and_then(|size| size.checked_add(128 + image.id.len()))
            .filter(|size| *size <= limit)
            .ok_or_else(too_large)?;
    }
    let mut content = vec![json!({
        "type": "input_text",
        "text": format!("Tool-generated images for function call {call_id}, following result {output_id}. This is tool output, not a message from the user.")
    })];
    for image in images {
        let mut data_url = format!("data:{};base64,", image.mime);
        STANDARD.encode_string(&image.bytes, &mut data_url);
        content.push(json!({"type":"input_text", "text": format!("Tool image ID: {}", image.id)}));
        content.push(json!({"type":"input_image", "image_url":data_url}));
    }
    let wire = json!({
        "type":"conversation.item.create",
        "previous_item_id":output_id,
        "item":{"type":"message", "id":id, "role":"user", "content":content}
    })
    .to_string();
    if wire.len() > limit {
        return Err(too_large());
    }
    Ok(wire)
}

fn base64_event(
    prefix: &[&str],
    bytes: &[u8],
    suffix: &str,
    limit: usize,
) -> Result<String, SafeFailure> {
    let fixed = prefix.iter().map(|part| part.len()).sum::<usize>() + suffix.len();
    let size = base64::encoded_len(bytes.len(), true)
        .and_then(|encoded| fixed.checked_add(encoded))
        .filter(|size| *size <= limit)
        .ok_or_else(|| projection_failure("realtime_event_too_large"))?;
    let mut json = String::with_capacity(size);
    for part in prefix {
        json.push_str(part);
    }
    STANDARD.encode_string(bytes, &mut json);
    json.push_str(suffix);
    Ok(json)
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub(super) enum EventKind {
    SessionCreated,
    SessionUpdated,
    Error,
    ResponseCreated,
    ResponseDone,
    ItemAdded,
    ItemDone,
    InputCommitted,
    InputCleared,
    ItemTruncated,
    TextDelta,
    TextDone,
    AudioDelta,
    AudioDone,
    TranscriptDelta,
    TranscriptDone,
    FunctionArgumentsDelta,
    FunctionArgumentsDone,
    OutputItemDone,
    McpInProgress,
    McpCompleted,
    McpFailed,
    OtherResponse,
    InputTranscriptDelta,
    InputTranscriptDone,
    InputTranscription,
    Other,
}

impl EventKind {
    pub(super) fn is_response(self) -> bool {
        !matches!(
            self,
            Self::SessionCreated
                | Self::SessionUpdated
                | Self::Error
                | Self::InputTranscription
                | Self::InputTranscriptDelta
                | Self::InputTranscriptDone
                | Self::ItemAdded
                | Self::ItemDone
                | Self::ItemTruncated
                | Self::InputCommitted
                | Self::InputCleared
                | Self::Other
        )
    }
}

fn event_kind<'de, D>(decoder: D) -> Result<EventKind, D::Error>
where
    D: serde::Deserializer<'de>,
{
    #[derive(Deserialize)]
    struct Tag<'a>(#[serde(borrow)] Cow<'a, str>);
    let Tag(kind) = Tag::deserialize(decoder)?;
    Ok(match kind.as_ref() {
        "session.created" => EventKind::SessionCreated,
        "session.updated" => EventKind::SessionUpdated,
        "error" => EventKind::Error,
        "response.created" => EventKind::ResponseCreated,
        "response.done" => EventKind::ResponseDone,
        "conversation.item.added" => EventKind::ItemAdded,
        "conversation.item.done" => EventKind::ItemDone,
        "input_audio_buffer.committed" => EventKind::InputCommitted,
        "input_audio_buffer.cleared" => EventKind::InputCleared,
        "conversation.item.truncated" => EventKind::ItemTruncated,
        "response.output_text.delta" => EventKind::TextDelta,
        "response.output_text.done" => EventKind::TextDone,
        "response.output_audio.delta" => EventKind::AudioDelta,
        "response.output_audio.done" => EventKind::AudioDone,
        "response.output_audio_transcript.delta" => EventKind::TranscriptDelta,
        "response.output_audio_transcript.done" => EventKind::TranscriptDone,
        "response.function_call_arguments.delta" => EventKind::FunctionArgumentsDelta,
        "response.function_call_arguments.done" => EventKind::FunctionArgumentsDone,
        "response.output_item.done" => EventKind::OutputItemDone,
        "response.mcp_call.in_progress" => EventKind::McpInProgress,
        "response.mcp_call.completed" => EventKind::McpCompleted,
        "response.mcp_call.failed" => EventKind::McpFailed,
        "conversation.item.input_audio_transcription.delta" => EventKind::InputTranscriptDelta,
        "conversation.item.input_audio_transcription.completed" => EventKind::InputTranscriptDone,
        kind if kind.starts_with("response.") => EventKind::OtherResponse,
        kind if kind.starts_with("conversation.item.input_audio_transcription.") => {
            EventKind::InputTranscription
        }
        _ => EventKind::Other,
    })
}

// One parse directly from the socket's UTF-8 buffer. Escaped strings are owned by serde and
// moved into events; unescaped strings are borrowed until we actually need to keep them.
#[derive(Deserialize)]
pub(super) struct Frame<'a> {
    #[serde(rename = "type", deserialize_with = "event_kind")]
    pub kind: EventKind,
    #[serde(borrow)]
    pub response: Option<Response<'a>>,
    #[serde(borrow)]
    pub item: Option<Item<'a>>,
    #[serde(borrow, default, deserialize_with = "string")]
    pub response_id: Option<Cow<'a, str>>,
    #[serde(borrow, default, deserialize_with = "string")]
    pub item_id: Option<Cow<'a, str>>,
    pub content_index: Option<u32>,
    pub audio_end_ms: Option<u32>,
    #[serde(borrow, default, deserialize_with = "string")]
    pub call_id: Option<Cow<'a, str>>,
    #[serde(borrow, default, deserialize_with = "string")]
    pub delta: Option<Cow<'a, str>>,
    #[serde(borrow, default, deserialize_with = "string")]
    pub text: Option<Cow<'a, str>>,
    #[serde(borrow, default, deserialize_with = "string")]
    pub transcript: Option<Cow<'a, str>>,
    #[serde(borrow, default, deserialize_with = "string")]
    pub arguments: Option<Cow<'a, str>>,
    #[serde(borrow, default, deserialize_with = "string")]
    pub model: Option<Cow<'a, str>>,
    #[serde(borrow, default, deserialize_with = "string")]
    pub service_tier: Option<Cow<'a, str>>,
    #[serde(borrow, default, deserialize_with = "string")]
    pub speed: Option<Cow<'a, str>>,
    #[serde(borrow, default, deserialize_with = "string")]
    pub processing: Option<Cow<'a, str>>,
    pub usage: Option<TokenUsage>,
    #[serde(borrow)]
    pub error: Option<ServerError<'a>>,
    #[serde(borrow)]
    session: Option<Session<'a>>,
}

// serde only enables borrowing for a Cow directly, not an Option<Cow>.
fn string<'de, D>(decoder: D) -> Result<Option<Cow<'de, str>>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    #[derive(Deserialize)]
    struct Text<'a>(#[serde(borrow)] Cow<'a, str>);
    Option::<Text>::deserialize(decoder).map(|value| value.map(|text| text.0))
}

#[derive(Deserialize)]
pub(super) struct ServerError<'a> {
    #[serde(borrow, default, deserialize_with = "string")]
    pub code: Option<Cow<'a, str>>,
    #[serde(borrow, default, deserialize_with = "string")]
    pub event_id: Option<Cow<'a, str>>,
}

#[derive(Deserialize)]
pub(super) struct Response<'a> {
    #[serde(borrow, default, deserialize_with = "string")]
    pub id: Option<Cow<'a, str>>,
    #[serde(borrow, default, deserialize_with = "string")]
    status: Option<Cow<'a, str>>,
    #[serde(borrow, default, deserialize_with = "string")]
    pub model: Option<Cow<'a, str>>,
    #[serde(borrow, default, deserialize_with = "string")]
    pub service_tier: Option<Cow<'a, str>>,
    #[serde(borrow, default, deserialize_with = "string")]
    pub speed: Option<Cow<'a, str>>,
    #[serde(borrow, default, deserialize_with = "string")]
    pub processing: Option<Cow<'a, str>>,
    #[serde(default, borrow)]
    pub output: Vec<Item<'a>>,
    #[serde(borrow)]
    pub metadata: Option<ServerCorrelation<'a>>,
    pub usage: Option<TokenUsage>,
}

impl Response<'_> {
    pub(super) fn end(&self) -> Option<ResponseEnd> {
        match self.status.as_deref()? {
            "completed" => Some(ResponseEnd::Completed),
            "cancelled" => Some(ResponseEnd::Interrupted),
            "incomplete" => Some(ResponseEnd::Incomplete),
            "failed" => Some(ResponseEnd::Failed),
            _ => None,
        }
    }
}

#[derive(Deserialize)]
pub(super) struct ServerCorrelation<'a> {
    #[serde(borrow, default, deserialize_with = "string")]
    pub owlagent_call_id: Option<Cow<'a, str>>,
}

#[derive(Deserialize)]
pub(super) struct Item<'a> {
    #[serde(rename = "type", borrow)]
    pub kind: Cow<'a, str>,
    #[serde(borrow, default, deserialize_with = "string")]
    pub id: Option<Cow<'a, str>>,
    #[serde(borrow, default, deserialize_with = "string")]
    pub call_id: Option<Cow<'a, str>>,
    #[serde(borrow, default, deserialize_with = "string")]
    pub status: Option<Cow<'a, str>>,
    #[serde(borrow, default, deserialize_with = "string")]
    pub role: Option<Cow<'a, str>>,
    #[serde(borrow, default, deserialize_with = "string")]
    pub name: Option<Cow<'a, str>>,
    #[serde(borrow, default, deserialize_with = "string")]
    pub arguments: Option<Cow<'a, str>>,
}

impl Item<'_> {
    pub(super) fn is_native(&self) -> bool {
        let kind = self.kind.as_ref();
        kind != "function_call" && (kind.ends_with("_call") || kind == "mcp_approval_request")
    }
}

#[derive(Deserialize)]
struct Session<'a> {
    #[serde(borrow)]
    audio: Option<EffectiveAudio<'a>>,
}

#[derive(Deserialize)]
struct EffectiveAudio<'a> {
    #[serde(borrow)]
    input: Option<EffectiveInput<'a>>,
}

#[derive(Deserialize)]
struct EffectiveInput<'a> {
    #[serde(borrow, default, deserialize_with = "present")]
    turn_detection: Option<&'a RawValue>,
    #[serde(borrow, default, deserialize_with = "present")]
    transcription: Option<&'a RawValue>,
}

fn present<'de, D>(decoder: D) -> Result<Option<&'de RawValue>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    <&RawValue>::deserialize(decoder).map(Some)
}

impl Frame<'_> {
    pub(super) fn assert_manual(&self, expected_transcription: bool) -> Result<(), SafeFailure> {
        self.session
            .as_ref()
            .and_then(|session| session.audio.as_ref())
            .and_then(|audio| audio.input.as_ref())
            .filter(|input| {
                input
                    .turn_detection
                    .is_some_and(|field| field.get() == "null")
                    && if expected_transcription {
                        input.transcription.is_some_and(|field| {
                            serde_json::from_str::<Value>(field.get())
                                .is_ok_and(|value| value["model"] == "gpt-4o-mini-transcribe")
                        })
                    } else {
                        input
                            .transcription
                            .is_none_or(|field| field.get() == "null")
                    }
            })
            .map(|_| ())
            .ok_or_else(|| protocol("realtime_manual_mode_unconfirmed"))
    }
}

#[derive(Deserialize)]
pub(super) struct TokenUsage {
    input_tokens: Option<u64>,
    output_tokens: Option<u64>,
    input_token_details: Option<TokenDetails>,
    output_token_details: Option<TokenDetails>,
}

#[derive(Default, Deserialize)]
struct TokenDetails {
    cached_tokens: Option<u64>,
    audio_tokens: Option<u64>,
    image_tokens: Option<u64>,
    cached_tokens_details: Option<CacheDetails>,
}

#[derive(Default, Deserialize)]
struct CacheDetails {
    audio_tokens: Option<u64>,
    image_tokens: Option<u64>,
}

impl TokenUsage {
    pub(super) fn into_raw(self) -> RawUsageReport {
        let input = self.input_token_details.unwrap_or_default();
        let output = self.output_token_details.unwrap_or_default();
        let cached = input.cached_tokens_details.unwrap_or_default();
        let counts = Usage {
            input_tokens: self.input_tokens,
            output_tokens: self.output_tokens,
            cache_read_tokens: input.cached_tokens,
            input_modalities: ModalityUsage {
                audio_tokens: input.audio_tokens,
                other_tokens: input.image_tokens,
            },
            output_modalities: ModalityUsage {
                audio_tokens: output.audio_tokens,
                other_tokens: output.image_tokens,
            },
            intersections: owlagent_core::UsageIntersections {
                cache_read_audio: cached.audio_tokens,
                cache_read_other: cached.image_tokens,
                ..Default::default()
            },
            ..Default::default()
        };
        RawUsageReport {
            counts,
            inclusion: BTreeMap::from([
                (UsageCounter::CacheRead, SubsetInclusion::Inclusive),
                (UsageCounter::InputAudio, SubsetInclusion::Inclusive),
                (UsageCounter::InputOther, SubsetInclusion::Inclusive),
                (UsageCounter::OutputAudio, SubsetInclusion::Inclusive),
                (UsageCounter::OutputOther, SubsetInclusion::Inclusive),
            ]),
        }
    }
}
