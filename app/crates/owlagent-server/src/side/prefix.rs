//! Capture only the last unary model dispatch of the live primary Run.
use super::SIDE_BOUNDARY;
use anyhow::{Context, Result, bail, ensure};
use futures_util::StreamExt;
use owlagent::{
    HistoryScope, LineageId, RunId, RunInput, ThreadId,
    core::{
        CanonicalHistory, ContributionKey, Message, ModelAttemptId, ModelCallId, ModelRequest,
        RequestPart, ResponseId, UsageId, UsageRecordId,
    },
    model::{
        AdmittedGeneration, EstablishError, FinishReason, GenerationAdmission,
        GenerationAdmissionRequest, GenerationBinding, GenerationLimits, GenerationPath,
        HeaderPolicy, Model, ModelAdapter, ModelBinding, ModelFuture, ModelProfile, ModelStream,
        ModelStreamEvent, ModelStreamRequest, NewGenerationReason, PartDelta, PartValue,
        PreparedModelRequest, ProjectionOptions, Rejection, RequestSettings, TransientInstruction,
        prepare,
    },
};
use owlagent_protocol::SideEvent;
use std::sync::{Arc, Mutex};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

#[derive(Clone, Default)]
pub(crate) struct Capture(Arc<Mutex<Option<Prefix>>>);

#[derive(Clone)]
pub(super) struct Prefix {
    adapter: Arc<dyn Model>,
    prepared: PreparedModelRequest,
}

struct Tap {
    adapter: Arc<dyn Model>,
    capture: Capture,
}

impl Capture {
    pub(crate) fn wrap(&self, binding: ModelBinding<'static>) -> ModelBinding<'static> {
        let ModelAdapter::Unary(adapter) = binding.adapter() else {
            return binding;
        };
        ModelBinding::new(
            Arc::new(Tap {
                adapter: adapter.clone(),
                capture: self.clone(),
            }),
            binding.egress().clone(),
        )
    }

    pub(super) fn get(&self) -> Option<Prefix> {
        self.0.lock().unwrap().clone()
    }
}

impl Model for Tap {
    fn profile(&self) -> &ModelProfile {
        self.adapter.profile()
    }

    fn private_network_access(&self) -> Option<owlagent::core::PrivateNetworkAccess> {
        self.adapter.private_network_access()
    }

    fn repair_projection(
        &self,
        original: &PreparedModelRequest,
        rejection: Rejection,
    ) -> Option<PreparedModelRequest> {
        self.adapter.repair_projection(original, rejection)
    }

    fn stream<'a>(
        &'a self,
        request: ModelStreamRequest,
        admission: &'a dyn GenerationAdmission,
        cancel: CancellationToken,
    ) -> ModelFuture<'a, Result<ModelStream, EstablishError>> {
        *self.capture.0.lock().unwrap() = Some(Prefix {
            adapter: self.adapter.clone(),
            prepared: request.prepared.clone(),
        });
        self.adapter.stream(request, admission, cancel)
    }
}

impl Prefix {
    pub(super) fn cold(
        app: &crate::http::Shared,
        snapshot: &crate::config::Config,
        thread: &owlagent_protocol::Thread,
        model: Option<&str>,
        controls: Option<&crate::model_controls::Resolved>,
        saved: Option<&owlagent::harness::checkpoint::CheckpointCandidate>,
    ) -> Result<Self> {
        let root = &snapshot.resolved.root;
        let model = model
            .or(thread.config.default_model_id.as_deref())
            .or_else(|| {
                snapshot.default_model(&thread.config.agent_id, thread.project_id.as_deref())
            })
            .or_else(|| app.credentials.fixture_model_id())
            .context("no side model")?;
        let thread_id = ThreadId::new(&thread.thread_id);
        let mut bindings = app.credentials.model(root, model, &thread_id)?.into_iter();
        let binding = if let Some(saved) = saved {
            let profile = &saved.state().model_profile;
            bindings.find(|binding| binding.adapter().profile() == profile)
        } else {
            bindings.next()
        }
        .context("pinned side model unavailable")?;
        let ModelAdapter::Unary(adapter) = binding.adapter() else {
            bail!("Side Chat requires a unary model")
        };
        let profile = adapter.profile();
        let mut patch = crate::runs::model_settings(root, model, &binding);
        let controls = controls.cloned().map_or_else(
            || crate::model_controls::resolve(root, &thread.config, Some(model), None),
            Ok,
        )?;
        crate::model_controls::lower(profile, &controls, &mut patch)?;
        let agent = root
            .agents
            .get(&thread.config.agent_id)
            .context("pinned side Agent unavailable")?;
        let context =
            crate::native::request_context(&snapshot.resolved, agent, root.models.get(model))?;
        let mut instructions = Vec::new();
        if !agent.instructions.is_empty() {
            instructions.push(TransientInstruction::text(&agent.instructions));
        }
        if context.capture.is_some()
            && let Some(global) = &snapshot.resolved.instructions
        {
            instructions.push(TransientInstruction::text(global));
        }
        let history = saved.map_or_else(
            || CanonicalHistory {
                scope: HistoryScope {
                    thread_id,
                    lineage_id: LineageId::new(crate::threads::new_id("side")),
                },
                messages: Vec::new(),
            },
            |cut| cut.state().history.clone(),
        );
        let prepared = prepare(
            &history,
            profile,
            ProjectionOptions {
                requested_id: binding.default_selector().id,
                instructions,
                settings: RequestSettings {
                    reasoning: patch.reasoning,
                    reasoning_mode: patch.reasoning_mode,
                    thinking: patch.thinking,
                    temperature: patch.temperature,
                    max_output_tokens: patch.max_output_tokens,
                    service_tier: patch.service_tier,
                    anthropic_cache: context.anthropic_cache,
                    prompt_cache_key: context.prompt_cache_key,
                    prompt_cache_retention: context.prompt_cache_retention,
                    ..Default::default()
                },
                ..Default::default()
            },
        )?;
        Ok(Self {
            adapter: adapter.clone(),
            prepared,
        })
    }

    fn side_request(&self, text: String) -> Result<PreparedModelRequest> {
        let mut history = self.prepared.history().clone();
        for item in &mut history.messages {
            if let Message::Response(response) = item {
                response.provider_response_id = None;
            }
        }
        let input = RunInput::text(text);
        let side = RequestPart::UserInput {
            input: input.key,
            content: input.content,
            annotations: std::collections::BTreeMap::new(),
        };
        if let Some(Message::Request(request)) = history.messages.last_mut() {
            request.parts.push(side);
        } else {
            history.messages.push(Message::Request(ModelRequest {
                parts: vec![side],
                annotations: std::collections::BTreeMap::new(),
            }));
        }
        let mut settings = self.prepared.settings().clone();
        settings.predecessor = None;
        settings.conversation = None;
        settings.parallel_tools = None;
        settings.tool_choice = None;
        settings.deferral = None;
        settings.search = None;
        settings.addition = None;
        settings.schema_dialect = None;
        settings.duplex = false;
        Ok(prepare(
            &history,
            self.prepared.profile(),
            ProjectionOptions {
                requested_id: self.prepared.requested_id().to_owned(),
                settings,
                instructions: self.prepared.instructions().to_vec(),
                overlays: self.prepared.overlays().clone(),
                lossy_media: self.prepared.lossy_media().clone(),
                header_policy: HeaderPolicy {
                    defaults: self.prepared.headers().clone(),
                    ..Default::default()
                },
                ..Default::default()
            },
        )?)
    }

    pub(super) async fn answer(
        &self,
        text: String,
        cancel: &CancellationToken,
        send: &mpsc::Sender<SideEvent>,
    ) -> Result<String> {
        let prepared = self.side_request(format!("{SIDE_BOUNDARY}\n{text}"))?;
        let id = crate::threads::new_id("side");
        let request = ModelStreamRequest {
            binding: GenerationBinding {
                run: RunId::new(&id),
                attempt: ModelAttemptId::new(&id),
                response: ResponseId::new(&id),
                route: prepared.profile().route.clone(),
                contribution: ContributionKey {
                    usage_id: UsageId::new(&id),
                    record_id: UsageRecordId::new(&id),
                    response_ordinal: 0,
                },
            },
            prepared,
            path: GenerationPath::NewGeneration(NewGenerationReason::Primary),
            limits: GenerationLimits::default(),
            authorize_reuse: None,
        };
        let mut stream = self
            .adapter
            .stream(request, &SideAdmission, cancel.clone())
            .await
            .map_err(|error| *error.failure)?;
        let mut answer = String::new();
        let mut left = 8192;
        let mut streamed = std::collections::BTreeSet::new();
        while let Some(event) = stream.next().await {
            let delta = match event {
                ModelStreamEvent::PartDelta {
                    id,
                    delta: PartDelta::Text(delta),
                } => {
                    streamed.insert(id);
                    Some(delta)
                }
                ModelStreamEvent::PartEnd {
                    id,
                    value: Some(PartValue::Text(text)),
                } if !streamed.contains(&id) => Some(text),
                ModelStreamEvent::Finished {
                    reason: FinishReason::Stop,
                    ..
                } => {
                    ensure!(!answer.is_empty(), "side generation returned no text");
                    return Ok(answer);
                }
                ModelStreamEvent::Finished { .. }
                | ModelStreamEvent::Interrupted(_)
                | ModelStreamEvent::Suspended(()) => break,
                _ => None,
            };
            if let Some(delta) = delta {
                let limit = delta
                    .char_indices()
                    .nth(left)
                    .map_or(delta.len(), |(at, _)| at);
                left = left.saturating_sub(delta[..limit].chars().count());
                answer.push_str(&delta[..limit]);
                send.send(SideEvent::Text { delta }).await?;
            }
        }
        bail!("side generation did not complete")
    }
}

// Side generations have their own identity and no main-Run write authority.
struct SideAdmission;

impl GenerationAdmission for SideAdmission {
    fn admit(
        &self,
        request: GenerationAdmissionRequest,
    ) -> ModelFuture<'_, Result<AdmittedGeneration, owlagent::SafeFailure>> {
        Box::pin(async move {
            let call = ModelCallId::new(crate::threads::new_id("side_call"))
                .expect("bounded side call ID");
            Ok(AdmittedGeneration::new(request.binding, call, None, |_| {}))
        })
    }
}
