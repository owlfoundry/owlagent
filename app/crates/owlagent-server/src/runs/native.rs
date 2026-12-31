//! Restore and bind the Native SDK Run.
use super::admission::Offer;
use super::admission::Prepared;
use crate::cas::{CasLease, Kind};
use crate::checkpoint::Owner;
use crate::collaboration;
use crate::http::Shared;
use crate::http::fail;
use crate::http::require;
use crate::mcp;
use crate::subagents;
use crate::thread_bus;
use crate::threads::new_id;
use anyhow::Context;
use anyhow::Result;
use anyhow::ensure;
use axum::http::StatusCode as Code;
use owlagent::Agent;
use owlagent::CheckpointBinding;
use owlagent::EnvironmentCapability;
use owlagent::ModelBinding;
use owlagent::RunAuthority;
use owlagent::RunBindings;
use owlagent::RunId;
use owlagent::RunIdentity;
use owlagent::RunOverrides;
use owlagent::RunStream;
use owlagent::WorkingStateCapability;
use owlagent::core::CutId;
use owlagent::core::Message;
use owlagent::core::PrivateNetworkAccess;
use owlagent::harness::browser::BrowserTool;
use owlagent::harness::capability::browser::BrowserCapability;
use owlagent::harness::capability::builtin::DetectLoopsCapability;
use owlagent::harness::capability::builtin::FileContextCapability;
use owlagent::harness::capability::builtin::HandoffCapability;
use owlagent::harness::capability::builtin::RuntimeContextCapability;
use owlagent::harness::capability::builtin::SkillsCapability;
use owlagent::harness::capability::builtin::ToolDiscoveryCapability;
use owlagent::harness::capability::builtin::WorkspaceOutlineCapability;
use owlagent::harness::capability::codeact::CodeActCapability;
use owlagent::harness::capability::codeact::CodeActRunner;
use owlagent::harness::capability::file_memory::FileMemoryCapability;
use owlagent::harness::checkpoint::BoundaryKind;
use owlagent::harness::checkpoint::CheckpointCandidate;
use owlagent::harness::checkpoint::CheckpointCompatibility;
use owlagent::harness::checkpoint::RestoreRequest;
use owlagent::harness::environment::Action;
use owlagent::harness::run::CheckpointBlobs;
use owlagent::harness::run::HostConfiguration;
use owlagent::harness::run::ModelRequirements;
use owlagent::harness::tools::ApprovalDecision;
use owlagent::harness::tools::DeferredFeedback;
use owlagent::harness::tools::DeferredRequestKind;
use owlagent::harness::tools::DeferredToolEntry;
use owlagent::harness::tools::DeferredToolResume;
use owlagent::harness::tools::ExternalResult;
use owlagent::harness::tools::ThreadOrdering;
use owlagent::harness::tools::ToolPermissions;
use owlagent::harness::tools::UserInteractionCapability;
use owlagent_protocol::{ApprovalChoice, ApprovalEntry, Decision};
use serde_json::json;
use std::collections::BTreeMap;
use std::sync::Arc;
use tokio_util::sync::CancellationToken;

fn approval(allow: bool, run: &str) -> DeferredFeedback {
    DeferredFeedback::Approval(if allow {
        ApprovalDecision::Approve {
            authorized_override: None,
            decision_ref: run.into(),
        }
    } else {
        ApprovalDecision::Deny
    })
}

fn legacy_feedback(
    choice: &Decision,
    req: &owlagent::harness::tools::DeferredRequest,
    run: &str,
    count: usize,
    expired: bool,
) -> Result<DeferredFeedback> {
    Ok(match (choice, &req.kind) {
        (Decision::Cancel, _) => DeferredFeedback::Cancelled,
        (Decision::Deny, _) if expired => DeferredFeedback::Cancelled,
        _ if expired => return Err(fail(Code::CONFLICT)),
        (Decision::Approve, DeferredRequestKind::Approval(_)) => approval(true, run),
        (Decision::Deny, DeferredRequestKind::Approval(_)) => approval(false, run),
        (Decision::Batch(choices), DeferredRequestKind::Approval(_)) => approval(
            *choices
                .get(&req.request_id)
                .ok_or_else(|| fail(Code::UNPROCESSABLE_ENTITY))?,
            run,
        ),
        (Decision::Answer(value), DeferredRequestKind::ExternalResult(_)) if count == 1 => {
            DeferredFeedback::External(ExternalResult::Answer(value.clone()))
        }
        _ => return Err(fail(Code::UNPROCESSABLE_ENTITY)),
    })
}

fn entry_feedback(
    choice: ApprovalEntry,
    request: &owlagent::harness::tools::DeferredRequest,
    run: &str,
    visible: &[owlagent::harness::tools::DeferredRequest],
) -> Result<DeferredFeedback> {
    let DeferredRequestKind::Approval(proposal) = &request.kind else {
        return Err(fail(Code::UNPROCESSABLE_ENTITY));
    };
    Ok(DeferredFeedback::Approval(match choice.decision {
        ApprovalChoice::Approve => {
            require(choice.deny_reason.is_none(), Code::UNPROCESSABLE_ENTITY)?;
            if let Some(arguments) = &choice.edited_arguments {
                require(
                    !matches!(
                        request.route,
                        owlagent::harness::tools::DeferredRoute::Gate { .. }
                    ) && arguments.is_object(),
                    Code::UNPROCESSABLE_ENTITY,
                )?;
                let public = visible
                    .iter()
                    .find(|item| {
                        item.request_id == request.request_id
                            && item.occurrence == request.occurrence
                    })
                    .and_then(|item| match &item.kind {
                        DeferredRequestKind::Approval(proposal) => Some(proposal),
                        DeferredRequestKind::ExternalResult(_) => None,
                    });
                require(
                    public.is_some_and(|shown| {
                        shown.requested == proposal.requested
                            && shown.normalized.is_some()
                            && shown.normalized == proposal.normalized
                    }),
                    Code::UNPROCESSABLE_ENTITY,
                )?;
            }
            ApprovalDecision::Approve {
                authorized_override: choice.edited_arguments,
                decision_ref: run.into(),
            }
        }
        ApprovalChoice::Deny => {
            require(
                choice.edited_arguments.is_none(),
                Code::UNPROCESSABLE_ENTITY,
            )?;
            if let Some(reason) = choice.deny_reason {
                require(
                    !reason.trim().is_empty() && reason.len() <= 4096,
                    Code::UNPROCESSABLE_ENTITY,
                )?;
                ApprovalDecision::DenyWithReason { reason }
            } else {
                ApprovalDecision::Deny
            }
        }
    }))
}

fn restore(cut: Arc<CheckpointCandidate>, offer: &mut Offer, run: &str) -> Result<RestoreRequest> {
    let mut request = RestoreRequest::new(cut);
    request.input = offer.prompt.take();
    if let Some((_, a)) = offer.approval.take() {
        let d = request
            .cut
            .state()
            .deferred
            .as_ref()
            .ok_or_else(|| fail(Code::CONFLICT))?;
        require(d.accepted.is_none(), Code::CONFLICT)?;
        let mut entries = Vec::new();
        let mut decisions = BTreeMap::new();
        if let Some(choices) = a.entries {
            require(choices.len() == d.targets.len(), Code::UNPROCESSABLE_ENTITY)?;
            for choice in choices {
                require(
                    decisions
                        .insert(choice.request_id.clone(), choice)
                        .is_none(),
                    Code::UNPROCESSABLE_ENTITY,
                )?;
            }
        }
        if let Some(Decision::Batch(choices)) = &a.decision {
            require(choices.len() == d.targets.len(), Code::UNPROCESSABLE_ENTITY)?;
        }
        for target in &d.targets {
            let req = &target.request;
            let expired = req.expires_at <= time::OffsetDateTime::now_utc();
            let feedback = if let Some(decision) = &a.decision {
                legacy_feedback(decision, req, run, d.targets.len(), expired)?
            } else {
                let choice = decisions
                    .remove(&req.request_id)
                    .ok_or_else(|| fail(Code::UNPROCESSABLE_ENTITY))?;
                require(!expired, Code::CONFLICT)?;
                entry_feedback(choice, req, run, &offer.approval_snapshot)?
            };
            entries.push(DeferredToolEntry {
                request_id: target.request.request_id.clone(),
                occurrence: target.request.occurrence.clone(),
                feedback,
            });
        }
        request.deferred = Some(DeferredToolResume {
            scope: d.scope.clone(),
            response_id: d.response_id.clone(),
            batch_id: d.batch_id.clone(),
            entries,
        });
    } else if let Some(batch) = &request.cut.state().deferred {
        require(
            batch.accepted.is_some() && offer.recovery.is_some(),
            Code::CONFLICT,
        )?;
    }
    Ok(request)
}
pub(super) struct Bound {
    pub(super) model: String,
    pub(super) stream: RunStream<String>,
    pub(super) composition: CasLease,
    pub(super) cancel: CancellationToken,
    pub(super) side: crate::side::Capture,
}

pub(super) struct Configured {
    pub(super) model: String,
    pub(super) agent: Agent,
    pub(super) bindings: RunBindings<'static>,
    pub(super) composition: CasLease,
    pub(super) cancel: CancellationToken,
    pub(super) side: crate::side::Capture,
}

pub(crate) fn permissions(agent: &crate::config::AgentConfig) -> ToolPermissions {
    ToolPermissions {
        rules: agent
            .tool_permissions
            .iter()
            .map(|(id, mode)| (id.clone(), (*mode).into()))
            .collect(),
        ..Default::default()
    }
}
fn host(
    app: &Shared,
    p: &Prepared,
    binding: ModelBinding<'static>,
    compatibility: CheckpointCompatibility,
    network: Option<PrivateNetworkAccess>,
    composition: &str,
    approved_edits: BTreeMap<String, serde_json::Value>,
) -> (RunBindings<'static>, CancellationToken) {
    let cancel = CancellationToken::new();
    let s = &p.selection;
    let owner = Arc::new(Owner {
        db: app.db.clone(),
        app: Arc::downgrade(app),
        selection: s.clone(),
        composition: composition.into(),
        revoked: cancel.clone(),
        approval: p.approval.clone(),
        approved_edits,
        takeover: p.cut.clone().filter(|c| {
            c.state()
                .deferred
                .as_ref()
                .is_some_and(|b| b.accepted.is_some())
        }),
        closing: p.closing,
    });
    let identity = RunIdentity {
        history: s.scope.clone(),
        run_id: s.writer_run.clone(),
        principal: "owner".into(),
    };
    let authority: Arc<RunAuthority> = Arc::new(|i, _| i.principal == "owner");
    let ordering = Arc::new(ThreadOrdering::new(
        s.scope.thread_id.clone(),
        authority.clone(),
    ));
    let bindings = RunBindings::new(identity, binding, authority, cancel.clone())
        .replace_host_configuration(HostConfiguration {
            deferred_tools_supported: true,
            limits: subagents::run_limits(p.limits.as_ref(), network),
            checkpoint_blobs: CheckpointBlobs::RequireStore,
            required_boundaries: [
                BoundaryKind::ReadyForModel,
                BoundaryKind::BeforeEffect,
                BoundaryKind::Waiting,
                BoundaryKind::Terminal,
                BoundaryKind::Interrupted,
            ]
            .into(),
            ..Default::default()
        })
        .with_execution_guards(ordering, owner.clone())
        .with_tool_execution_runtime(app.executions.clone())
        .with_checkpoint(CheckpointBinding::new(
            s.clone(),
            compatibility,
            owner.clone(),
            app.blobs.clone(),
        ))
        .with_restore_authority(owner);
    (bindings, cancel)
}
pub(crate) fn model_settings(
    root: &crate::config::RootConfig,
    reference: &str,
    binding: &ModelBinding<'_>,
) -> owlagent::harness::run::ModelSettingsPatch {
    use owlagent::{harness::run::ModelSettingsPatch, model::Support};
    let Some(preset) = root.models.get(reference) else {
        return ModelSettingsPatch::default();
    };
    let profile = binding.adapter().profile();
    let native_thinking = profile.capabilities.thinking_control == Support::Yes;
    ModelSettingsPatch {
        reasoning: (!native_thinking)
            .then(|| preset.thinking.clone())
            .flatten(),
        thinking: native_thinking.then(|| preset.thinking.clone()).flatten(),
        max_output_tokens: preset.max_output_tokens,
        service_tier: preset.service_tier.clone(),
        ..ModelSettingsPatch::default()
    }
}

fn select_profile(
    prepared: &mut Prepared,
    binding: &ModelBinding<'_>,
) -> Result<CheckpointCompatibility> {
    let compatibility = CheckpointCompatibility {
        definition: format!("app-v1:{}", prepared.thread.config.agent_id),
        output: "text-v1".into(),
    };
    let Some(cut) = &prepared.cut else {
        return Ok(compatibility);
    };
    let previous = cut.state();
    let next = binding.adapter().profile();
    if previous.compatibility.as_ref() == Some(&compatibility) && &previous.model_profile == next {
        return Ok(compatibility);
    }
    require(
        prepared.approval.is_none()
            && prepared.expected_composition.is_none()
            && previous.deferred.is_none()
            && previous.history_evidence.is_none()
            && previous.unresolved_primary.is_none(),
        Code::CONFLICT,
    )?;
    // The SDK keeps pending native output private, but exposes it in its v1 checkpoint format.
    let wire = serde_json::to_value(previous)?;
    require(
        wire["version"] == 1 && wire["pending_native"].is_null(),
        Code::CONFLICT,
    )?;
    let mut state = previous.clone();
    if !previous
        .model_profile
        .route
        .origin
        .is_compatible_with(&next.route.origin)
    {
        for message in &mut state.history.messages {
            if let Message::Response(response) = message {
                response.provider_response_id = None;
            }
        }
    }
    state.model_profile = next.clone();
    state.compatibility = Some(compatibility.clone());
    let mut selection = prepared.selection.clone();
    selection.writer_run = RunId::new(new_id("rebind"));
    let rebound = CheckpointCandidate::new(
        CutId::new(new_id("cut")),
        &selection,
        1,
        0,
        state,
        cut.incorporated_inputs().to_vec(),
    )
    .map_err(|_| fail(Code::CONFLICT))?;
    // A rebind only changes model/agent compatibility and replay identifiers.
    // The existing selected pin still owns the identical transitive blob set.
    ensure!(
        rebound.refs() == cut.refs(),
        "rebind changed checkpoint references"
    );
    prepared.rebind_bytes = Some(serde_json::to_vec(&rebound)?);
    prepared.selection.predecessor_cut_id = Some(rebound.cut_id().clone());
    prepared.selection.writer_epoch += 1;
    prepared.selection.base_revision += 1;
    prepared.cut = Some(Arc::new(rebound));
    Ok(compatibility)
}

fn select_models(app: &Shared, p: &Prepared, model: &str) -> Result<Vec<ModelBinding<'static>>> {
    let continuation = p.approval.is_some() || p.expected_composition.is_some();
    let retained = p
        .cut
        .as_ref()
        .filter(|_| continuation)
        .map(|cut| cut.state());
    if p.closing {
        let state = retained.ok_or_else(|| fail(Code::CONFLICT))?;
        return Ok(vec![crate::credentials::unavailable_model(
            state.model_profile.clone(),
        )]);
    }
    let mut models = app.credentials.model_candidates(
        &p.snapshot.resolved.root,
        model,
        &p.selection.scope.thread_id,
    )?;
    if let Some(state) = retained {
        let profile = &state.model_profile;
        if let Some(index) = models
            .iter()
            .position(|candidate| candidate.binding.adapter().profile() == profile)
        {
            models[..=index].rotate_right(1);
        } else {
            // A foreground continuation keeps its selected cut and original projection. A local
            // pre-dispatch refusal can pass control to an authorized account in the same pool.
            // Existing provider evidence is never replayed with a replacement account.
            require(
                state.unresolved_primary.is_none() && profile.route.origin.account.is_some(),
                Code::CONFLICT,
            )?;
            models.retain(|candidate| {
                let mut candidate = candidate.binding.adapter().profile().clone();
                candidate.route.origin.account.is_some() && {
                    candidate
                        .route
                        .origin
                        .account
                        .clone_from(&profile.route.origin.account);
                    &candidate == profile
                }
            });
            require(!models.is_empty(), Code::CONFLICT)?;
            models.insert(
                0,
                crate::credentials::unavailable_model(profile.clone()).into(),
            );
        }
    }
    Ok(crate::credentials::ModelCandidate::with_fallback_order(
        models,
    ))
}

#[expect(
    clippy::too_many_lines,
    reason = "assemble the SDK definition and its matching typed Host bindings in order"
)]
pub(super) async fn configure(app: &Shared, p: &mut Prepared, offer: &Offer) -> Result<Configured> {
    let snapshot = p.snapshot.clone();
    let root = &snapshot.resolved.root;
    let generation = &snapshot.status.generation;
    let conf = p.thread.config.clone();
    let agent = root
        .agents
        .get(&conf.agent_id)
        .ok_or_else(|| fail(Code::UNPROCESSABLE_ENTITY))?;
    require(
        agent.runtime() == crate::config::AgentRuntime::Native,
        Code::UNPROCESSABLE_ENTITY,
    )?;
    let inherited_model = p.model.clone();
    let model_id = offer
        .model
        .as_deref()
        .or(inherited_model.as_deref())
        .or(conf.default_model_id.as_deref())
        .or_else(|| snapshot.default_model(&conf.agent_id, p.thread.project_id.as_deref()))
        .or_else(|| app.credentials.fixture_model_id())
        .ok_or_else(|| fail(Code::UNPROCESSABLE_ENTITY))?;
    require(
        agent
            .import_project
            .as_ref()
            .is_none_or(|project| p.thread.project_id.as_ref() == Some(project)),
        Code::FORBIDDEN,
    )?;
    let dynamic_child = agent.imported_from.as_deref() == Some("dynamic");
    let mcp = if dynamic_child {
        Vec::new()
    } else {
        mcp::selected(app, &snapshot, &p.thread, agent).await?
    };
    let mcp_config: BTreeMap<_, _> = mcp.iter().map(mcp::Selected::revision).collect();
    let controls = match &p.model_controls {
        Some(controls) => controls.clone(),
        None if p.thread.kind == owlagent_protocol::ThreadKind::AsyncChild => {
            // Keep the profile lookup local: the SDK binding is not Send.
            let models = select_models(app, p, model_id)?;
            let binding = models
                .first()
                .ok_or_else(|| fail(Code::SERVICE_UNAVAILABLE))?;
            crate::model_controls::resolve_child(
                root,
                &conf,
                Some(model_id),
                offer.model_controls.as_ref(),
                binding.adapter().profile(),
            )?
        }
        None => crate::model_controls::resolve(
            root,
            &conf,
            Some(model_id),
            offer.model_controls.as_ref(),
        )?,
    };
    let mut composition = json!({"generation":generation,"config":conf,"project_id":p.thread.project_id,"model_id":model_id,"model_controls":controls});
    p.capture_execution(&mut composition);
    if !mcp_config.is_empty() {
        composition["mcp"] = json!(mcp_config);
    }
    if let Some(roots) = &p.workspace_roots {
        composition["workspace_roots_override"] = json!(roots);
    }
    if let Some(append) = &p.system_prompt_append {
        composition["system_prompt_append"] = json!(append);
    }
    if let Some(ancestry) = &p.acp_ancestry {
        composition["acp_ancestry"] = json!(ancestry);
    }
    let raw = serde_json::to_vec(&composition)?;
    let cas = app.db.cas.clone();
    let composition =
        tokio::task::spawn_blocking(move || cas.store(Kind::Composition, &raw)).await??;
    require(
        p.expected_composition
            .as_ref()
            .is_none_or(|d| d == composition.digest()),
        Code::CONFLICT,
    )?;
    let bot = p.thread.kind == owlagent_protocol::ThreadKind::Bot;
    let mounts = if dynamic_child || bot {
        None
    } else {
        app.envd
            .mounts(app, &snapshot, &p.thread, p.workspace_roots.as_deref())
            .await?
    };
    let file_memory = crate::native::file_memory(
        app,
        p.thread.project_id.as_deref(),
        &snapshot.resolved.root,
        agent,
        p.thread.kind == owlagent_protocol::ThreadKind::Bot,
    )
    .await?;
    let mut context = crate::native::request_context(
        &snapshot.resolved,
        agent,
        snapshot.resolved.root.models.get(model_id),
    )?;
    p.skills.bind(
        &mut context,
        offer.authored.as_ref().and_then(|a| a.skills.as_deref()),
    );
    let record_memory = crate::native::record_memory(
        app,
        &snapshot.resolved.root.capabilities,
        agent,
        p.thread.project_id.as_deref(),
    )?;
    let capabilities = &root.capabilities;
    let patch = agent.capabilities.as_ref();
    let catalog = if patch
        .and_then(|p| p.media)
        .unwrap_or(capabilities.media.enabled)
    {
        Some(
            app.objects
                .get(&app.root, p.selection.scope.thread_id.as_str())
                .await?,
        )
    } else {
        None
    };
    let schedule_tools = offer.schedule_tools(app, &p.thread.thread_id).await?;
    let mut models = select_models(app, p, model_id)?.into_iter();
    let binding = models
        .next()
        .ok_or_else(|| fail(Code::SERVICE_UNAVAILABLE))?;
    let mut settings = owlagent::harness::run::ModelSettingsPatch {
        max_output_tokens: root
            .models
            .get(model_id)
            .and_then(|preset| preset.max_output_tokens),
        ..Default::default()
    };
    crate::model_controls::lower(binding.adapter().profile(), &controls, &mut settings)?;
    let upstream_model = binding.adapter().profile().route.model_id.clone();
    let image_generation = binding
        .adapter()
        .profile()
        .capabilities
        .native_tool_kinds
        .as_ref()
        .is_some_and(|kinds| kinds.contains("image_generation"));
    let compaction = patch
        .and_then(|p| p.compaction)
        .unwrap_or(capabilities.compaction.enabled);
    require(
        compaction || offer.compact.is_none(),
        Code::UNPROCESSABLE_ENTITY,
    )?;
    let compaction_target = if compaction && !p.closing {
        capabilities
            .compaction
            .model
            .as_ref()
            .map(|reference| {
                let candidates = app.credentials.model_candidates(
                    root,
                    reference,
                    &p.selection.scope.thread_id,
                )?;
                // The background operator takes one target, but its group alternatives
                // still determine whether that target may spend credits.
                crate::credentials::ModelCandidate::with_fallback_order(candidates)
                    .into_iter()
                    .next()
                    .ok_or_else(|| fail(Code::SERVICE_UNAVAILABLE))
            })
            .transpose()?
            .or_else(|| Some(binding.clone()))
    } else {
        None
    };
    let compatibility = select_profile(p, &binding)?;
    let effective_network = subagents::run_limits(p.limits.as_ref(), agent.private_network_access)
        .private_network_access;
    let approved_edits = offer
        .approval
        .as_ref()
        .and_then(|(_, a)| a.entries.as_ref())
        .into_iter()
        .flatten()
        .filter_map(|entry| Some((entry.request_id.clone(), entry.edited_arguments.clone()?)))
        .collect();
    let side = crate::side::Capture::default();
    let (mut bindings, cancel) = host(
        app,
        p,
        side.wrap(binding),
        compatibility,
        effective_network,
        composition.digest(),
        approved_edits,
    );
    let allowed_overrides = models
        .as_slice()
        .iter()
        .map(ModelBinding::default_selector)
        .collect();
    for fallback in models {
        bindings = bindings.with_fallback_model(side.wrap(fallback));
    }
    let s = &p.selection;
    let goal_offer = offer
        .goal
        .as_ref()
        .map(|_| crate::goal::PendingDelivery::default());
    bindings = bindings
        .with_generation_admission(Arc::new(crate::native_usage::Admission {
            db: app.db.clone(),
            tasks: app.tasks.clone(),
            writer: s.writer_run.clone(),
            cancel: cancel.clone(),
            goal_offer: goal_offer.clone(),
        }))
        .with_usage_delta_reporter(Arc::new(crate::native_usage::UsageReporter(app.db.clone())));
    if p.snapshot.resolved.root.input_prediction.enabled
        && p.thread.kind == owlagent_protocol::ThreadKind::Root
        && offer.compact.is_none()
    {
        bindings = bindings.with_settled_text_prefix();
    }
    if let Some(target) = compaction_target {
        use owlagent::harness::run::{CompactionBinding, CompactionOperator, CompactionTarget};
        let timeout = std::time::Duration::from_secs(45);
        bindings = bindings.with_compaction(CompactionBinding {
            summary_timeout: Some(timeout),
            ..Default::default()
        });
        if capabilities.compaction.background {
            bindings = bindings.with_compaction_operator(CompactionOperator::new(
                CompactionTarget::new(target),
                timeout,
            ));
        } else if capabilities.compaction.model.is_some() {
            // A separate SDK compaction target is used only by the background operator.
            return Err(fail(Code::UNPROCESSABLE_ENTITY));
        }
    }
    let mut builder = Agent::builder(&conf.agent_id)
        .pricing(Arc::new(app.prices.handle()) as Arc<dyn owlagent::core::CostCatalogSource>)
        .model_settings(settings)
        .model_requirements(ModelRequirements {
            allowed_overrides,
            ..Default::default()
        })
        .instructions(p.system_prompt_append.as_ref().map_or_else(
            || agent.instructions.clone(),
            |append| format!("{}\n\n{}", agent.instructions, append),
        ));
    if bot {
        builder=builder.instructions(format!("{}\n\nYou are the instance owner's personal assistant. Incoming requests are a JSON array of inbox envelopes. Use finish_silently for quiet heartbeats.\n{}",agent.instructions,root.webui.bot.instructions));
    }
    macro_rules! enable {
        ($field:ident, $capability:expr) => {
            if patch.and_then(|p| p.$field).unwrap_or(capabilities.$field) {
                builder = builder.capability($capability);
            }
        };
    }
    if p.thread.kind == owlagent_protocol::ThreadKind::Root && offer.guest.is_none() {
        builder = builder.capability(collaboration::ThreadCollaborationCapability::new(
            app.clone(),
            thread_bus::Source {
                thread: p.thread.thread_id.clone(),
                run: s.writer_run.as_str().to_owned(),
            },
            collaboration::Surface {
                kind: p.thread.kind,
                role: p.thread.role,
                inbox: patch.and_then(|p| p.inbox).unwrap_or(capabilities.inbox),
                bot_reports: p.thread.role != owlagent_protocol::ThreadRole::Worker,
            },
            p.thread.coordinator_thread_id.as_deref(),
            offer.authored.is_some(),
        ));
    }
    if offer.guest.is_none() {
        builder = crate::executions_hosted::bind_native(
            builder,
            app,
            &RunIdentity {
                history: s.scope.clone(),
                run_id: s.writer_run.clone(),
                principal: "owner".into(),
            },
        );
    }
    if schedule_tools {
        builder = crate::schedules::ScheduleCapability::bind(
            builder,
            app,
            &p.thread.thread_id,
            s.writer_run.as_str(),
        );
    }
    // Only the sandbox gives its Environment read access to the Thread's attachments.
    let goal_files = mounts.is_some()
        && p.thread.config.environment_profile_id == "sandbox"
        && !matches!(
            agent.tool_permissions.get("view"),
            Some(crate::config::PermissionModeConfig::Deny)
        );
    builder = builder.capability(collaboration::GoalCapability::new(
        goal_offer.map(|pending| {
            (
                app.clone(),
                thread_bus::Source {
                    thread: p.thread.thread_id.clone(),
                    run: s.writer_run.as_str().to_owned(),
                },
                goal_files,
                pending,
            )
        }),
        offer.automatic,
        offer.silent.clone(),
    ));
    enable!(working_state, WorkingStateCapability);
    if p.thread.kind == owlagent_protocol::ThreadKind::AsyncChild {
        use owlagent::harness::tools::{Tool, ToolDeclaration};
        builder = builder.tool(Tool::adapted(
            ToolDeclaration::new("send_parent_message", json!({"type":"object","properties":{"message":{"type":"string","maxLength":16384}},"required":["message"],"additionalProperties":false}))
                .description("Send a progress update to the parent that started this execution."),
            subagents::SendParentTool(app.clone(), thread_bus::Source { thread: p.thread.thread_id.clone(), run: s.writer_run.as_str().to_owned() }),
        ));
    }
    if p.thread.kind != owlagent_protocol::ThreadKind::AsyncChild {
        enable!(user_interaction, UserInteractionCapability::default());
    }
    enable!(handoff, HandoffCapability::default());
    if patch
        .and_then(|patch| patch.runtime_context)
        .unwrap_or(capabilities.runtime_context)
    {
        let runtime = RuntimeContextCapability::default();
        bindings = bindings.with_capability_input(
            &runtime,
            BTreeMap::from([
                ("thread_id".into(), s.scope.thread_id.as_str().into()),
                ("model".into(), upstream_model),
            ]),
        );
        builder = builder.capability(runtime);
    }
    enable!(detect_loops, DetectLoopsCapability::default());
    enable!(skills, SkillsCapability::default());
    if let Some(mounts) = file_memory {
        let memory = FileMemoryCapability::default();
        bindings = bindings.with_capability_input(&memory, mounts);
        builder = builder.capability(memory);
    }
    if let Some(mounts) = record_memory {
        let memory =
            owlagent::harness::capability::record_memory::RecordMemoryCapability::default();
        bindings = bindings.with_capability_input(&memory, mounts);
        builder = builder.capability(memory);
    }
    if patch
        .and_then(|p| p.web)
        .unwrap_or(capabilities.web.enabled)
    {
        let web = owlagent::WebCapability;
        bindings = bindings.with_capability_input(
            &web,
            crate::native_web::ServerWebProvider::bind(app, capabilities.web.search.as_ref())?,
        );
        builder = builder.capability(web);
        for tool in [
            "web_search",
            "web_search_preview",
            "google_search",
            "url_context",
        ] {
            if crate::native::allows_tool(agent, tool) {
                bindings = bindings.allow_native_tool(tool);
            }
        }
    }
    if let Some(catalog) = catalog {
        use owlagent::harness::capability::media::{
            FileMediaReader, FileUnderstanding, MediaKind, MediaProjection, MediaUrlCapability,
        };
        let documents = owlagent::harness::capability::DocumentsCapability::default();
        bindings = bindings
            .with_capability_input(&documents, Arc::new(crate::native_documents::Converter));
        builder = builder.capability(documents);
        let objects = owlagent::harness::capability::ObjectStoreCapability::default();
        bindings = bindings
            .with_object_store(objects.owner().clone(), catalog.clone())
            .with_native_image_saver(Arc::new(crate::native_objects::ImageSaver {
                app: app.clone(),
                catalog,
                thread: s.scope.thread_id.as_str().into(),
                writer_run: s.writer_run.as_str().into(),
            }))
            .with_media_url_fetcher(Arc::new(crate::native_web::DirectMediaFetcher));
        builder = builder
            .capability(objects)
            .capability(MediaUrlCapability::default());
        if image_generation && crate::native::allows_tool(agent, "image_generation") {
            builder =
                builder.capability(owlagent::harness::capability::NativeImageGenerationCapability);
            bindings = bindings.allow_native_tool("image_generation");
        }
        if let Some(reference) = capabilities.media.understanding_model.as_deref() {
            let readers =
                app.credentials
                    .model(&snapshot.resolved.root, reference, &s.scope.thread_id)?;
            if let Some(reader) = readers.into_iter().next() {
                let route = reader.adapter().profile().route.clone();
                let history = s.scope.clone();
                let writer = s.writer_run.clone();
                let revision = format!("media-reader:{}:{reference}", composition.digest());
                let authorize: Arc<owlagent::harness::capability::media::MediaDisclosure> =
                    Arc::new(move |identity, request| {
                        (identity.principal == "owner"
                            && identity.history == history
                            && identity.run_id == writer
                            && *request.route == route)
                            .then(|| revision.clone())
                    });
                bindings = bindings.with_media_projection(MediaProjection {
                    file_understanding: Some(FileUnderstanding::default()),
                    ..Default::default()
                });
                for kind in [
                    MediaKind::Image,
                    MediaKind::Document,
                    MediaKind::Audio,
                    MediaKind::Video,
                ] {
                    bindings = bindings.with_file_media_understanding(
                        kind,
                        FileMediaReader {
                            model: reader.clone(),
                            authorize: authorize.clone(),
                        },
                    );
                }
            }
        }
    }
    bindings = bindings.with_request_context(context);
    let shell_review = &snapshot.resolved.root.security.shell_review;
    let shell_wait = std::time::Duration::from_secs(p.execution().foreground_wait_seconds);
    let has_environment = mounts.is_some() || bot;
    let borrowed_mount = mounts
        .as_ref()
        .and_then(|catalog| catalog.mount_id("workspace"));
    if bot {
        let mut environment = EnvironmentCapability::default()
            .with_shell_release_after(shell_wait)
            .with_codeact_actions(Action::ALL.iter().copied());
        if shell_review.enabled {
            environment =
                environment.with_shell_review_projection(crate::native_review::projection);
        }
        builder = builder
            .capability(environment)
            .capability(FileContextCapability::default());
        (bindings, builder) =
            crate::bot::bind(app, &snapshot, s.writer_run.as_str(), bindings, builder)?;
    }
    if let Some(mounts) = mounts {
        if offer.guest.is_none() {
            builder =
                builder.capability(owlagent::harness::environment::ComputerCapability::default());
        }
        let mut environment = EnvironmentCapability::default()
            .with_shell_release_after(shell_wait)
            .with_codeact_actions(Action::ALL.iter().copied());
        if shell_review.enabled {
            environment =
                environment.with_shell_review_projection(crate::native_review::projection);
        }
        builder = builder.capability(environment);
        enable!(file_context, FileContextCapability::default());
        enable!(workspace_outline, WorkspaceOutlineCapability::default());
        bindings = bindings.with_mounts(mounts);
    }
    if offer.guest.is_none() {
        let browser_keys = crate::browser::thread_keys(app, root, &p.thread);
        if !browser_keys.is_empty() {
            builder = builder
                .capability(BrowserCapability::default().with_codeact_tools(BrowserTool::ALL))
                .tool(crate::browser::handback_tool(
                    app,
                    &p.thread.thread_id,
                    &browser_keys,
                ));
            bindings = bindings.with_browsers(app.browsers.catalog(
                app,
                &p.thread.thread_id,
                &browser_keys,
            )?);
        }
    }
    if root.tools.enable_codeact
        && patch
            .and_then(|patch| patch.codeact)
            .unwrap_or(capabilities.codeact)
    {
        let runners = if has_environment {
            &[CodeActRunner::Inline, CodeActRunner::Program][..]
        } else {
            &[CodeActRunner::Inline][..]
        };
        let codeact = CodeActCapability::new(runners.iter().copied());
        builder = builder.capability(
            match p.execution().auto_wait().filter(|_| offer.guest.is_none()) {
                Some(wait) => codeact.with_release_after(wait),
                None => codeact,
            },
        );
        bindings = bindings.with_codeact_runtime(if offer.guest.is_none() {
            Arc::new(crate::codeact::ScopedRuntime {
                runtime: app.workers.clone(),
                db: app.db.clone(),
                scope: s.scope.clone(),
            })
        } else {
            app.workers.clone() as Arc<dyn owlagent::harness::capability::codeact::CodeActRuntime>
        });
    }
    let mut permissions = permissions(agent);
    if shell_review.enabled && has_environment {
        builder = builder.tool_review_policy(crate::native_review::enforce(
            &mut permissions,
            shell_review.threshold,
        ));
        bindings = crate::native_review::bind(
            app,
            &snapshot.resolved.root,
            &s.scope.thread_id,
            bindings,
            effective_network,
            cancel.clone(),
        )?;
    }
    let mut groups = BTreeMap::new();
    for server in mcp {
        let (capability, input) = server.binding(
            app,
            RunIdentity {
                history: s.scope.clone(),
                run_id: s.writer_run.clone(),
                principal: "owner".into(),
            },
            effective_network.unwrap_or_default(),
            offer.guest.is_none(),
            p.execution().auto_wait(),
        )?;
        bindings = bindings.with_capability_input(&capability, input);
        builder = builder.capability(capability);
        groups.extend(server.group());
        server.apply_tool_permissions(&mut permissions, agent);
    }
    if !groups.is_empty() {
        builder = builder
            .capability(ToolDiscoveryCapability::default())
            .tool_layer(mcp::McpGroupingLayer(groups));
    }
    if let Some(tools) = &agent.tools {
        builder = builder.tool_layer(crate::native::ToolAllowlist(tools.clone()));
    }
    let (mut subagents, inline) = subagents::roster(
        app,
        &snapshot,
        &conf,
        model_id,
        &s.scope.thread_id,
        borrowed_mount,
        p.thread.project_id.as_deref(),
    )?;
    subagents.acp_ancestry.clone_from(&p.acp_ancestry);
    subagents.workspace_roots.clone_from(&p.workspace_roots);
    let dynamic_spawn = p.thread.kind == owlagent_protocol::ThreadKind::Root
        && root.subagents.dynamic.enabled
        && !root.subagents.dynamic.allowed_models.is_empty();
    let operator = Arc::new(subagents);
    if dynamic_spawn {
        use owlagent::harness::tools::{Tool, ToolDeclaration};
        builder = builder.tool(Tool::adapted(
            ToolDeclaration::new("spawn_subagent", json!({"type":"object","properties":{"name":{"type":"string","pattern":"^[a-zA-Z0-9_-]{1,64}$"},"prompt":{"type":"string","maxLength":16384},"model":{"type":"string","enum":root.subagents.dynamic.allowed_models},"thinking":{"enum":["off","minimal","low","medium","high","xhigh"]}},"required":["name","prompt"],"additionalProperties":false}))
                .description("Start an independent, task-only child on an allowlisted model."),
            subagents::SpawnTool {
                operator: operator.clone(),
                identity: RunIdentity { history: s.scope.clone(), run_id: s.writer_run.clone(), principal: "owner".into() },
                limits: subagents::run_limits(p.limits.as_ref(), agent.private_network_access),
            },
        ));
    }
    if !operator.roster.is_empty() {
        for edge in operator.roster.values() {
            builder = builder.subagent_edge(edge.clone());
        }
        if p.thread.role != owlagent_protocol::ThreadRole::Worker {
            bindings = bindings.with_inline_host(Arc::new(inline));
        }
    }
    if dynamic_spawn || !operator.roster.is_empty() {
        bindings = bindings.with_subagent_operator(operator);
    }
    let agent = builder
        .tool_permissions(permissions)
        .build()
        .map_err(|_| fail(Code::UNPROCESSABLE_ENTITY))?;
    Ok(Configured {
        model: model_id.to_owned(),
        agent,
        bindings,
        composition,
        cancel,
        side,
    })
}

pub(super) async fn bind(app: &Shared, p: &mut Prepared, offer: &mut Offer) -> Result<Bound> {
    let Configured {
        model,
        agent,
        bindings,
        composition,
        cancel,
        side,
    } = configure(app, p, offer).await?;
    let opts = RunOverrides {
        deferred_tools: Some(true),
        ..Default::default()
    };
    let stream = if let Some(cut) = p.cut.clone() {
        agent
            .resume(restore(cut, offer, p.selection.writer_run.as_str())?)
            .overrides(opts)
            .host(bindings)
            .stream()
    } else {
        agent
            .run(offer.prompt.take().context("prompt")?)
            .overrides(opts)
            .host(bindings)
            .stream()
    };
    Ok(Bound {
        model,
        stream,
        composition,
        cancel,
        side,
    })
}

pub(super) async fn run_compaction(
    action: owlagent::harness::run::ManualCompaction,
    agent: Agent,
    bindings: RunBindings<'static>,
) -> super::drive::Terminal {
    use super::drive::Terminal;
    let opts = RunOverrides {
        deferred_tools: Some(true),
        ..Default::default()
    };
    let Ok(result) = action
        .run(agent.definition(), bindings.with_dependencies(()), opts)
        .await
    else {
        return Terminal::failure("stream_truncated");
    };
    let mut terminal = match result.view() {
        owlagent::RunResultView::Completed(_) => Terminal::new("completed"),
        owlagent::RunResultView::Cancelled => Terminal::new("cancelled"),
        owlagent::RunResultView::Failed(error) => Terminal::failure(&error.code),
        _ => Terminal::failure("context_compaction_failed"),
    };
    terminal.usage =
        Some(json!({"requests":result.usage.requests,"tokens":result.usage.tokens}).to_string());
    terminal
}
