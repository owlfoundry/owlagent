//! Google AI Plan uses typed Interactions steps; signed part bindings are shared with Gemini.
use super::super::{
    AuthSource, EndpointPolicy, TransportLimits,
    generate::{Decoder, Events, HttpModel, identity, metadata, terminal, text},
    history::{Call, batch, output_limit, plain_part, portable_text, unsupported},
    http::before_send,
};
use super::{
    GenerateContentOptions, GoogleDeployment,
    decode::{GoogleDecoder, GoogleUsage},
    lower,
};
use crate::{
    CancellationToken, EstablishError, FinishReason, GenerationAdmission, Model, ModelFuture,
    ModelProfile, ModelStream, ModelStreamRequest, PreparedModelRequest, Support, ToolChoice,
    ToolDefinition, stream::protocol,
};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use owlagent_core::{BytesValue, Content, MediaSource, Message, SafeFailure};
use reqwest::header::{HeaderMap, HeaderValue};
use serde_json::{Value, json};
use std::{collections::BTreeMap, sync::Arc};

pub struct GoogleAiPlan {
    model: HttpModel,
    headers: HeaderMap,
}
impl GoogleAiPlan {
    pub(crate) fn bind(
        mut profile: ModelProfile,
        policy: &EndpointPolicy,
        limits: TransportLimits,
        auth: Arc<dyn AuthSource>,
    ) -> Result<Self, SafeFailure> {
        let url = profile.route.origin.endpoint_or_deployment.clone();
        profile.capabilities.reasoning_replay = Support::Yes;
        profile.capabilities.native_json_schema = Support::No;
        let model = HttpModel::bind(
            profile,
            &url,
            "google",
            "google-ai-plan",
            policy,
            limits,
            auth,
        )?;
        let mut headers = HeaderMap::new();
        headers.insert(
            "user-agent",
            HeaderValue::from_static(concat!("owlagent/", env!("CARGO_PKG_VERSION"))),
        );
        headers.insert("accept-encoding", HeaderValue::from_static("identity"));
        Ok(Self { model, headers })
    }
    #[must_use]
    pub fn into_binding(self) -> crate::ModelBinding<'static> {
        let egress = self.model.egress();
        crate::ModelBinding::new(Arc::new(self), egress)
    }
}
impl Model for GoogleAiPlan {
    fn profile(&self) -> &ModelProfile {
        &self.model.profile
    }
    fn private_network_access(&self) -> Option<owlagent_core::PrivateNetworkAccess> {
        Some(self.model.private_network_access())
    }
    fn stream<'a>(
        &'a self,
        request: ModelStreamRequest,
        admission: &'a dyn GenerationAdmission,
        cancel: CancellationToken,
    ) -> ModelFuture<'a, Result<ModelStream, EstablishError>> {
        Box::pin(self.model.stream(
            request,
            admission,
            cancel,
            &self.headers,
            &["authorization"],
            |dispatch| {
                let body = project(&dispatch.prepared).map_err(before_send)?;
                Ok((
                    body,
                    Interactions {
                        parts: GoogleDecoder::new(dispatch, false),
                        steps: BTreeMap::new(),
                        position: 0,
                        complete: false,
                        thought: false,
                    },
                ))
            },
        ))
    }
}
fn texts(content: &[Content]) -> Result<Vec<String>, SafeFailure> {
    content
        .iter()
        .map(|c| portable_text(c).ok_or_else(unsupported))
        .collect()
}
fn blocks(content: &[Content], documents: bool) -> Result<Vec<Value>, SafeFailure> {
    content
        .iter()
        .map(|part| {
            if let Some(text) = portable_text(part) {
                return Ok(json!({"type":"text","text":text}));
            }
            let (kind, mime, source) = match part {
                Content::Image {
                    media_type, source, ..
                } => ("image", media_type, source),
                Content::Document {
                    media_type, source, ..
                } if documents => ("document", media_type, source),
                _ => return Err(unsupported()),
            };
            match source {
                MediaSource::Bytes(BytesValue::Inline(bytes)) => {
                    Ok(json!({"type":kind,"mime_type":mime,"data":STANDARD.encode(bytes.as_ref())}))
                }
                _ => Err(unsupported()),
            }
        })
        .collect()
}
fn project(prepared: &PreparedModelRequest) -> Result<Value, SafeFailure> {
    if prepared.settings().parallel_tools == Some(false) {
        return Err(unsupported());
    }
    let mut steps = vec![];
    let mut system = vec![];
    let mut pending: Vec<(Call<'_>, Option<String>)> = vec![];
    let options = GenerateContentOptions {
        require_function_ids: true,
        ..GenerateContentOptions::default()
    };
    for (index, message) in prepared.history().messages.iter().enumerate() {
        match message {
            Message::Request(req) => {
                let (replies, parts) = batch(req, pending.len())?;
                for ((call, id), reply) in pending.drain(..).zip(replies) {
                    steps.push(json!({"type":"function_result","call_id":id,"name":call.name,"result":blocks(reply.content, false)?,"is_error":reply.is_error()}));
                }
                for part in parts {
                    let (instruction, content) = plain_part(part)?;
                    if instruction {
                        system.extend(texts(content)?);
                    } else {
                        steps.push(json!({"type":"user_input","content":blocks(content, true)?}));
                    }
                }
            }
            Message::Response(response) => {
                if !pending.is_empty() {
                    return Err(unsupported());
                }
                let mut signed = false;
                for part in lower::assistant(
                    prepared,
                    &GoogleDeployment::GenerativeLanguage,
                    &options,
                    response,
                    index,
                    &mut pending,
                )? {
                    if part["thought"] == true {
                        if let Some(signature) = part["thoughtSignature"].as_str() {
                            steps.push(json!({"type":"thought","signature":signature,"summary":[{"type":"text","text":part["text"]}]}));
                            signed = true;
                        }
                    } else if let Some(call) = part.get("functionCall") {
                        if !signed {
                            steps.push(json!({"type":"thought","signature":"skip_thought_signature_validator"}));
                            signed = true;
                        }
                        steps.push(json!({"type":"function_call","id":call["id"],"name":call["name"],"arguments":call.get("args").cloned().unwrap_or_else(||json!({}))}));
                    } else if let Some(text) = part["text"].as_str() {
                        steps.push(
                            json!({"type":"model_output","content":[{"type":"text","text":text}]}),
                        );
                    } else {
                        return Err(unsupported());
                    }
                }
            }
        }
    }
    if !pending.is_empty() || steps.is_empty() {
        return Err(unsupported());
    }
    for part in prepared.instructions() {
        system.extend(texts(&part.content)?);
    }
    let mut body = json!({"model":prepared.profile().route.model_id,"input":steps,"stream":true,"store":false});
    if !system.is_empty() {
        body["system_instruction"] = system.join("\n\n").into();
    }
    add_tools(prepared, &mut body)?;
    if let Some(max) = output_limit(prepared)? {
        body["generation_config"]["max_output_tokens"] = max.into();
    }
    if let Some(level) = &prepared.settings().thinking {
        if !matches!(level.as_str(), "minimal" | "low" | "medium" | "high") {
            return Err(unsupported());
        }
        body["generation_config"]["thinking_level"] = level.as_str().into();
        body["generation_config"]["thinking_summaries"] = "auto".into();
    }
    Ok(body)
}

fn add_tools(prepared: &PreparedModelRequest, body: &mut Value) -> Result<(), SafeFailure> {
    let mut tools = vec![];
    for tool in prepared.tools() {
        let ToolDefinition::Function {
            name,
            description,
            input_schema,
            ..
        } = tool
        else {
            return Err(unsupported());
        };
        tools.push(json!({"type":"function","name":name,"description":description.as_deref().unwrap_or_default(),"parameters":input_schema}));
    }
    if !tools.is_empty() {
        body["tools"] = tools.into();
    }
    let choice = match &prepared.settings().tool_choice {
        Some(ToolChoice::Auto) => Some(json!("auto")),
        Some(ToolChoice::None) => Some(json!("none")),
        Some(ToolChoice::Required) => Some(json!("any")),
        Some(ToolChoice::Named(name)) => {
            Some(json!({"allowed_tools":{"mode":"any","tools":[name]}}))
        }
        None if body.get("tools").is_some() => Some(json!("auto")),
        None => None,
    };
    if let Some(choice) = choice {
        body["generation_config"]["tool_choice"] = choice;
    }
    Ok(())
}

enum Step {
    Output,
    Thought {
        summary: String,
        signature: String,
    },
    Call {
        id: String,
        name: String,
        args: String,
    },
}
struct Interactions {
    parts: GoogleDecoder,
    steps: BTreeMap<u64, Step>,
    position: u64,
    complete: bool,
    thought: bool,
}
fn invalid() -> SafeFailure {
    protocol("google_invalid_interaction")
}
impl Interactions {
    fn start(&mut self, value: &Value, events: &mut Events) -> Result<Step, SafeFailure> {
        let field = |key| value[key].as_array().map_or(&[][..], Vec::as_slice);
        match identity(value, "type")? {
            "model_output" => {
                for block in field("content") {
                    if block["type"] != "text" {
                        return Err(invalid());
                    }
                    self.parts
                        .part(&json!({"text":text(block,"text")?}), events)?;
                }
                Ok(Step::Output)
            }
            "thought" => {
                self.thought = true;
                let mut summary = String::new();
                for block in field("summary") {
                    summary.push_str(text(block, "text")?);
                }
                Ok(Step::Thought {
                    summary,
                    signature: value["signature"].as_str().unwrap_or_default().into(),
                })
            }
            "function_call" => {
                let args = match value.get("arguments") {
                    None => String::new(),
                    Some(Value::Object(map)) if map.is_empty() => String::new(),
                    Some(v) if v.is_object() => v.to_string(),
                    _ => return Err(invalid()),
                };
                Ok(Step::Call {
                    id: identity(value, "id")?.into(),
                    name: identity(value, "name")?.into(),
                    args,
                })
            }
            _ => Err(invalid()),
        }
    }
    fn stop(&mut self, step: Step, events: &mut Events) -> Result<(), SafeFailure> {
        let part = match step {
            Step::Output => return Ok(()),
            Step::Thought { summary, signature } => {
                let mut part = json!({"thought":true,"text":summary});
                if !signature.is_empty() {
                    part["thoughtSignature"] = signature.into();
                }
                part
            }
            Step::Call { id, name, args } => {
                let args = if args.is_empty() {
                    json!({})
                } else {
                    serde_json::from_str(&args).map_err(|_| invalid())?
                };
                json!({"functionCall":{"id":id,"name":name,"args":args}})
            }
        };
        self.parts.part(&part, events)
    }
}
impl Decoder for Interactions {
    fn evidence(&mut self, value: &Value, events: &mut Events) -> Result<(), SafeFailure> {
        let interaction = &value["interaction"];
        let raw = &interaction["usage"];
        let usage = if raw.is_null() {
            None
        } else {
            if !raw.is_object() {
                return Err(invalid());
            }
            let counts = json!({"promptTokenCount":raw["total_input_tokens"],"candidatesTokenCount":raw["total_output_tokens"],"thoughtsTokenCount":raw["total_thought_tokens"],"cachedContentTokenCount":raw["total_cached_tokens"]});
            Some(GoogleUsage::default().update(&counts, self.thought)?)
        };
        metadata(
            events,
            crate::ProviderMetadataUpdate {
                provider_response_id: interaction["id"].as_str().map(str::to_owned),
                ..Default::default()
            },
            usage,
            &mut self.position,
            vec![],
        );
        Ok(())
    }
    fn frame(
        &mut self,
        event: Option<&str>,
        value: &Value,
        events: &mut Events,
    ) -> Result<(), SafeFailure> {
        let kind = value["event_type"].as_str().or(event).ok_or_else(invalid)?;
        let index = || value["index"].as_u64().ok_or_else(invalid);
        match kind {
            "interaction.start" | "interaction.status_update" | "ping" => (),
            "step.start" => {
                let i = index()?;
                let step = self.start(&value["step"], events)?;
                if self.steps.insert(i, step).is_some() {
                    return Err(invalid());
                }
            }
            "step.delta" => {
                let delta = &value["delta"];
                match (
                    self.steps.get_mut(&index()?).ok_or_else(invalid)?,
                    identity(delta, "type")?,
                ) {
                    (Step::Output, "text") => self
                        .parts
                        .part(&json!({"text":text(delta,"text")?}), events)?,
                    (Step::Thought { summary, .. }, "thought_summary") => {
                        summary.push_str(text(&delta["content"], "text")?);
                    }
                    (Step::Thought { signature, .. }, "thought_signature") => {
                        signature.push_str(text(delta, "signature")?);
                    }
                    (Step::Call { args, .. }, "arguments_delta") => {
                        args.push_str(text(delta, "arguments")?);
                    }
                    _ => return Err(invalid()),
                }
            }
            "step.stop" => {
                let step = self.steps.remove(&index()?).ok_or_else(invalid)?;
                self.stop(step, events)?;
            }
            "interaction.completed" => {
                let reason = match identity(&value["interaction"], "status")? {
                    "completed" => FinishReason::Stop,
                    "requires_action" => FinishReason::ToolRequest,
                    "incomplete" => FinishReason::OutputLimit,
                    _ => return Err(invalid()),
                };
                for step in std::mem::take(&mut self.steps).into_values() {
                    self.stop(step, events)?;
                }
                terminal(events, reason);
                self.complete = true;
            }
            _ => return Err(invalid()),
        }
        Ok(())
    }
    fn eof(&mut self, _: &mut Events) -> Result<(), SafeFailure> {
        if self.complete {
            Ok(())
        } else {
            Err(protocol("google_missing_interaction_completed"))
        }
    }
}

/// Only a classified pre-stream refusal can re-enter Host-authorized admission reuse.
pub(in crate::adapters) async fn burst_rejection(
    response: super::super::http::HttpRejection,
    attempt: &super::super::replay::ReplayAttempt,
    decoder: &mut impl Decoder,
) -> crate::DispatchError {
    use super::super::http::{
        account_refusal_envelope, after_send, extract_http_cause, non_consumption_envelope,
    };
    use crate::{DispatchDisposition, DispatchError};
    let status = response.status();
    let seconds = response
        .headers()
        .get("retry-after")
        .and_then(|v| v.to_str().ok()?.parse::<u64>().ok())
        .unwrap_or(60)
        .clamp(15, 60);
    let result = response
        .read(attempt, |body, bytes| {
            let cause = extract_http_cause(status, body);
            (
                !cause.kind.is_permanent()
                    && body.is_some_and(burst)
                    && non_consumption_envelope(bytes),
                cause,
                account_refusal_envelope("google-ai-plan", cause, body, bytes),
            )
        })
        .await;
    let (body, (retry, cause, account_refused)) = match result {
        Ok(result) => result,
        Err(e) => return e,
    };
    if !retry {
        return super::super::generate::rejected(
            status,
            body.as_ref(),
            decoder,
            cause,
            account_refused,
        );
    }
    if let Err(failure) = attempt
        .io
        .run(tokio::time::sleep(std::time::Duration::from_secs(seconds)))
        .await
    {
        return after_send(failure);
    }
    attempt.record_burst();
    DispatchError::new(
        protocol("google_plan_quota"),
        DispatchDisposition::ReplayableNeverStarted,
    )
    .with_cause(cause)
}
fn burst(body: &Value) -> bool {
    let error = &body["error"];
    let message = error["message"]
        .as_str()
        .unwrap_or_default()
        .to_ascii_lowercase();
    if [
        "monthly",
        "per month",
        "this month",
        "zero-quota",
        "limit: 0",
        "not supported",
        "ineligible",
    ]
    .iter()
    .any(|s| message.contains(s))
    {
        return false;
    }
    let mut matched = ["per minute", "one-minute", "1-minute", "burst"]
        .iter()
        .any(|s| message.contains(s));
    for detail in error["details"].as_array().into_iter().flatten() {
        match detail["reason"].as_str() {
            Some("BURST_LIMIT_EXCEEDED" | "RATE_LIMIT_EXCEEDED" | "PER_MINUTE_QUOTA_EXCEEDED") => {
                matched = true;
            }
            Some(_) => return false,
            None => (),
        }
        for violation in detail["violations"].as_array().into_iter().flatten() {
            if violation["quotaValue"] == 0 || violation["quotaValue"] == "0" {
                return false;
            }
            for field in ["quotaId", "quotaMetric"] {
                let metric = violation[field]
                    .as_str()
                    .unwrap_or_default()
                    .to_ascii_lowercase();
                if metric.contains("month") {
                    return false;
                }
                matched |= metric.contains("perminute");
            }
        }
    }
    matched
}
