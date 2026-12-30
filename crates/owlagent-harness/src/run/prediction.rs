use std::collections::{BTreeMap, BTreeSet};

use owlagent_core::{
    CanonicalHistory, Content, ContinuationSource, ContributionKey, ErrorKind, Message,
    ModelAttemptId, ModelRequest, ModelResponse, PrivateNetworkAccess, RequestPart, ResponseId,
    ResponsePart, ResponseStatus, RunId, SafeFailure, UsageId, UsageRecordId,
};
use owlagent_model::{
    CancellationToken, FinishReason, GenerationAdmission, GenerationBinding, GenerationEvidence,
    GenerationLimits, GenerationPath, ModelBinding, ModelProfileOverride, ModelRoute,
    ModelSelector, ModelStreamRequest, NewGenerationReason, OutputRequirement,
    PreparedModelRequest, ProjectionOptions, PromptCacheConfig, PromptCacheRetention,
    RequestSettings, StreamDisposition, ToolChoice, TransientInstruction, prepare,
};

const MAX_PREFIX_BYTES: usize = 1024 * 1024;
const MAX_PROMPT_BYTES: usize = 16 * 1024;
const MAX_OUTPUT_BYTES: usize = 8 * 1024;

/// Opt-in, process-local effective text prefix from a completed unary Run.
/// It may contain private context. It is not a guest transcript or an authority to send it.
/// No credentials, adapters, headers, provider session IDs, or replay artifacts are retained.
pub struct SettledTextPrefix(Box<ReplayPrefix>);

struct ReplayPrefix {
    source_run: RunId,
    route: ModelRoute,
    selector: ModelSelector,
    history: CanonicalHistory,
    instructions: Vec<TransientInstruction>,
    anthropic_cache: Option<PromptCacheConfig>,
    cache_retention: Option<PromptCacheRetention>,
}

/// Current authorization and independent generation accounting for exactly one text replay.
pub struct TextReplayBindings<'a> {
    pub run: RunId,
    pub model: ModelBinding<'a>,
    pub admission: &'a dyn GenerationAdmission,
    pub cancellation: CancellationToken,
    pub allowed_hosts: Option<&'a BTreeSet<String>>,
    pub private_network_access: PrivateNetworkAccess,
}

/// The replay's own producer evidence, including usage from rejected or unusable generations.
pub struct TextReplayResult {
    pub text: Result<String, SafeFailure>,
    pub evidence: Option<GenerationEvidence>,
    pub cleanup_failure: Option<SafeFailure>,
}

impl SettledTextPrefix {
    pub(super) fn capture(
        prepared: &PreparedModelRequest,
        source_run: RunId,
        selector: ModelSelector,
    ) -> Option<Self> {
        if prepared.requires_predecessor()
            || prepared.profile().route.origin.session.is_some()
            || prepared
                .instructions()
                .iter()
                .any(|item| !text_only(&item.content))
        {
            return None;
        }
        let remaining = MAX_PREFIX_BYTES.checked_sub(crate::json_size::compact_bytes(
            &prepared.instructions(),
            MAX_PREFIX_BYTES,
        )?)?;
        let mut history = CanonicalHistory {
            scope: prepared.history().scope.clone(),
            messages: Vec::new(),
        };
        for message in &prepared.history().messages {
            history.messages.push(match message {
                Message::Request(request) => {
                    let mut parts = Vec::new();
                    for part in &request.parts {
                        let part = match part {
                            RequestPart::Instructions {
                                source,
                                scope,
                                content,
                                ..
                            } if text_only(content) => RequestPart::Instructions {
                                source: source.clone(),
                                scope: scope.clone(),
                                content: content.clone(),
                                annotations: BTreeMap::new(),
                            },
                            RequestPart::UserInput { input, content, .. } if text_only(content) => {
                                RequestPart::UserInput {
                                    input: input.clone(),
                                    content: content.clone(),
                                    annotations: BTreeMap::new(),
                                }
                            }
                            RequestPart::Continuation {
                                source,
                                reason,
                                context,
                                ..
                            } if text_only(context) => RequestPart::Continuation {
                                source: *source,
                                reason: reason.clone(),
                                context: context.clone(),
                                annotations: BTreeMap::new(),
                            },
                            _ => return None,
                        };
                        parts.push(part);
                    }
                    Message::Request(ModelRequest {
                        parts,
                        annotations: BTreeMap::new(),
                    })
                }
                Message::Response(response) => Message::Response(text_response(response)?),
            });
        }
        crate::json_size::compact_bytes(&history, remaining)?;
        Some(Self(Box::new(ReplayPrefix {
            source_run,
            route: prepared.profile().route.clone(),
            selector,
            history,
            instructions: prepared.instructions().to_vec(),
            anthropic_cache: prepared.settings().anthropic_cache,
            cache_retention: prepared.settings().prompt_cache_retention,
        })))
    }

    pub(super) fn settle(mut self, response: &ModelResponse) -> Option<Self> {
        let response = text_response(response)?;
        crate::json_size::compact_bytes(&response, MAX_OUTPUT_BYTES)?;
        self.0.history.messages.push(Message::Response(response));
        Some(self)
    }

    #[must_use]
    pub fn route(&self) -> &ModelRoute {
        &self.0.route
    }

    /// Consume the capture and issue one independently admitted request on its exact route.
    /// Replay does not attach any tools or enter a Run loop. Output must be unambiguous text.
    ///
    /// # Errors
    /// Rejects invalid input, reuse of the source Run identity, incompatible or unauthorized
    /// bindings and request projection failures before admitting a generation.
    pub async fn replay(
        self,
        prompt: String,
        bindings: TextReplayBindings<'_>,
    ) -> Result<TextReplayResult, SafeFailure> {
        let prefix = self.0;
        if prompt.trim().is_empty()
            || prompt.len() > MAX_PROMPT_BYTES
            || bindings.run == prefix.source_run
            || bindings.run.as_str().is_empty()
        {
            return Err(failure("text_replay_input_invalid"));
        }
        let (model, profile) = bindings.model.resolve(
            &prefix.selector,
            bindings.allowed_hosts,
            bindings.private_network_access,
            |profile| profile.route == prefix.route,
            &ModelProfileOverride::default(),
        )?;
        let mut history = prefix.history;
        history.messages.push(Message::Request(ModelRequest {
            parts: vec![RequestPart::Continuation {
                source: ContinuationSource::Driver,
                reason: "text_replay".into(),
                context: vec![Content::Text(prompt)],
                annotations: BTreeMap::new(),
            }],
            annotations: BTreeMap::new(),
        }));
        let prepared = prepare(
            &history,
            &profile,
            ProjectionOptions {
                requested_id: prefix.selector.id,
                instructions: prefix.instructions,
                settings: RequestSettings {
                    tool_choice: Some(ToolChoice::None),
                    max_output_tokens: Some(512),
                    anthropic_cache: prefix.anthropic_cache,
                    prompt_cache_retention: prefix.cache_retention,
                    ..Default::default()
                },
                output: OutputRequirement::Text,
                ..Default::default()
            },
        )?;
        let id = uuid::Uuid::new_v4().to_string();
        let request = ModelStreamRequest {
            prepared,
            binding: GenerationBinding {
                run: bindings.run,
                attempt: ModelAttemptId::new(id.clone()),
                response: ResponseId::new(id.clone()),
                route: profile.route,
                contribution: ContributionKey {
                    usage_id: UsageId::new(id.clone()),
                    record_id: UsageRecordId::new(id),
                    response_ordinal: 0,
                },
            },
            path: GenerationPath::NewGeneration(NewGenerationReason::Prediction),
            limits: GenerationLimits::default(),
            authorize_reuse: None,
        };
        Ok(
            match model
                .unary()?
                .stream(request, bindings.admission, bindings.cancellation)
                .await
            {
                Err(error) => TextReplayResult {
                    text: Err(*error.failure),
                    evidence: error.evidence.map(|value| *value),
                    cleanup_failure: error.cleanup_failure.map(|value| *value),
                },
                Ok(stream) => {
                    let result = stream.collect().await;
                    let text = if result.cleanup_failure.is_some()
                        || !result.evidence.native_effects.is_empty()
                    {
                        Err(failure("text_replay_unsettled"))
                    } else {
                        match result.disposition {
                            StreamDisposition::Completed(candidate)
                                if candidate.finish_reason == FinishReason::Stop
                                    && !candidate.invalid_structured_output =>
                            {
                                replay_text(&candidate.parts)
                            }
                            StreamDisposition::Interrupted { failure, .. } => Err(failure),
                            _ => Err(failure("text_replay_output_invalid")),
                        }
                    };
                    TextReplayResult {
                        text,
                        evidence: Some(result.evidence),
                        cleanup_failure: result.cleanup_failure,
                    }
                }
            },
        )
    }
}

fn text_only(content: &[Content]) -> bool {
    content.iter().all(|part| matches!(part, Content::Text(_)))
}

fn text_response(response: &ModelResponse) -> Option<ModelResponse> {
    if response.status != ResponseStatus::Accepted {
        return None;
    }
    let mut parts = Vec::new();
    for part in &response.parts {
        match part {
            ResponsePart::Content(Content::Text(_)) => parts.push(part.clone()),
            ResponsePart::PrivateReasoning(_)
            | ResponsePart::Reasoning { .. }
            | ResponsePart::ThoughtSignature(_)
            | ResponsePart::OpaqueReplayArtifact(_)
            | ResponsePart::PublicEncryptedReasoning(_) => (),
            _ => return None,
        }
    }
    (!parts.is_empty()).then(|| ModelResponse {
        id: response.id.clone(),
        provider_response_id: None,
        status: ResponseStatus::Accepted,
        parts,
        annotations: BTreeMap::new(),
    })
}

fn replay_text(parts: &[ResponsePart]) -> Result<String, SafeFailure> {
    let mut text = String::new();
    for part in parts {
        match part {
            ResponsePart::Content(Content::Text(segment))
                if text.len().saturating_add(segment.len()) <= MAX_OUTPUT_BYTES =>
            {
                text.push_str(segment);
            }
            ResponsePart::PrivateReasoning(_)
            | ResponsePart::Reasoning { .. }
            | ResponsePart::ThoughtSignature(_)
            | ResponsePart::OpaqueReplayArtifact(_)
            | ResponsePart::PublicEncryptedReasoning(_) => (),
            _ => return Err(failure("text_replay_output_invalid")),
        }
    }
    if text.trim().is_empty() {
        return Err(failure("text_replay_output_invalid"));
    }
    Ok(text)
}

fn failure(code: &str) -> SafeFailure {
    SafeFailure::new(
        ErrorKind::OutputOrLimit,
        code,
        "The settled text prefix could not be replayed.",
    )
}
