use std::sync::Arc;

use owlagent_core::{
    BatchId, CallDisposition, CallReply, EffectDisposition, FrontierEvidence, Message,
    ModelResponse, PendingSlot, PendingSlotKind, ResponsePart, SafeFailure, TargetOccurrence,
    ToolCallPart, UnansweredCall,
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use time::Duration;

use super::{
    EnteredRun, RunIdentity, RunObservation, StepFacts,
    batch::{FunctionState, reply_policy, resolved_tool, skipped},
    bindings::{LiveRun, check_running, interrupted},
    driver::{RunDriver, StepEnd, checkpoint_reason},
    execution::{public_call_proposals, returned, slot_reply},
    pipeline::{
        PreparedCall, bind_invocation, denied, failed, new_operation, occurrence,
        passive_authority, plan_objects, review_environment, target_scope, validate_local,
    },
};
use crate::{
    checkpoint::{BoundarySink, DeferredClaim, Frontier, RestoreRequest, state_failure},
    environment::{DurableEnvironmentEvidence, ReviewedOperation},
    json_size::compact_bytes,
    tools::{
        AcceptedFeedback, ApprovalDecision, ApprovalProposal, ApprovalReason, DeferWhen,
        DeferredBatch, DeferredBinding, DeferredFeedback, DeferredRequest, DeferredRequestKind,
        DeferredTarget, DeferredToolEntry, DeferredVerification, ExternalContract, ExternalRequest,
        ExternalResult, PermissionMode, ReplayEligibility,
        deferred::{CodeActOutput, DeferredInput, deferred_failure},
        objects::ObjectPlan,
        permissions::covered,
        registration::ValidatedInvocation,
        surface::{PreparedSurface, Target},
    },
    usage::UsageCheckpoint,
};

const REQUEST_LIFETIME: Duration = Duration::minutes(15);

pub(super) struct DeferredRestore {
    pub(super) request: RestoreRequest,
    pub(super) frontier: Frontier,
    pub(super) execution: crate::tools::ExecutionState,
    pub(super) usage: Option<Box<UsageCheckpoint>>,
}

pub(super) struct AcceptedApproval {
    sink: Arc<dyn BoundarySink>,
    identity: RunIdentity,
    target: DeferredTarget,
    accepted: AcceptedFeedback,
    effective: Value,
}

impl AcceptedApproval {
    pub(super) fn decision_ref(&self) -> &str {
        match &self.accepted.feedback.feedback {
            DeferredFeedback::Approval(ApprovalDecision::Approve { decision_ref, .. }) => {
                decision_ref
            }
            _ => unreachable!("only an accepted approval binds an invocation"),
        }
    }

    pub(super) fn current(&self) -> bool {
        self.sink.deferred_now() < self.target.request.expires_at
            && incarnation(
                self.sink.as_ref(),
                &self.identity,
                &self.target.owner,
                &self.target.request.target,
                &self.effective,
                self.target.environment.as_ref(),
            )
            .as_ref()
                == Some(&self.target.incarnation)
            && environment_continuity(
                self.sink.as_ref(),
                &self.identity,
                &self.target,
                &self.effective,
            )
            && self.sink.deferred_decision_current(verification(
                &self.identity,
                &self.target,
                &self.accepted,
            ))
    }
}

impl RunDriver {
    #[expect(
        clippy::too_many_arguments,
        reason = "freeze exact environment evidence with the approval proposal"
    )]
    pub(super) async fn prepare_approval(
        &mut self,
        live: &LiveRun,
        target: &Target,
        occurrence: TargetOccurrence,
        input: DeferredInput,
        validated: Option<ValidatedInvocation>,
        reason: ApprovalReason,
        environment: Option<ReviewedOperation>,
        realtime: bool,
    ) -> Result<PreparedCall, SafeFailure> {
        if realtime {
            return Ok(PreparedCall::Reply(failed(
                &occurrence.call,
                "realtime_deferred_unavailable",
            )));
        }
        if !live.configuration.deferred_tools() {
            return Ok(denied(&occurrence.call, "approval_unsupported"));
        }
        let requested = input.proposal.clone();
        let operation = new_operation();
        let mut objects = json!({});
        let validated = if let Some(validated) = validated {
            validated
        } else if let Ok(validated) = validate_local(live, target, requested.clone()) {
            validated
        } else {
            return Ok(PreparedCall::Correct);
        };
        // A declared object visitor is the only authority for which operands are references.
        if target.candidate.tool.fields {
            let plan = match plan_objects(
                live,
                target,
                &operation,
                &validated.effective,
                &validated.references,
            )
            .await
            {
                Ok(plan) => plan,
                Err(error) => {
                    return Ok(PreparedCall::Reply(super::pipeline::failed_error(
                        &occurrence.call,
                        error,
                    )));
                }
            };
            objects = json!(plan.evidence());
        }
        let proposal = ApprovalProposal {
            requested,
            normalized: Some(validated.effective),
            target: environment.as_ref().map_or_else(
                || target_scope(target),
                |environment| environment.target(target.identity.clone()),
            ),
            grant: target.candidate.tool.declaration.grant.clone(),
            objects,
            reason,
            risk_hint: target.candidate.tool.risk_hint(),
        };
        let redact = &target.candidate.tool.redact;
        let public = ApprovalProposal {
            target: target_scope(target),
            requested: environment.as_ref().map_or_else(
                || redact(&proposal.requested),
                ReviewedOperation::native_operands,
            ),
            normalized: if environment.is_some() {
                None
            } else {
                proposal
                    .normalized
                    .as_ref()
                    .map(|value| redact(value))
                    .filter(|value| !value.is_null())
            },
            objects: json!({}),
            grant: proposal.grant.clone(),
            reason: proposal.reason,
            risk_hint: proposal.risk_hint,
        };
        self.prepare_deferred(
            live,
            target,
            occurrence,
            input,
            DeferredRequestKind::Approval(proposal),
            DeferredRequestKind::Approval(public),
            Some(operation),
            None,
            environment.map(|environment| environment.evidence),
        )
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "project the external proposal for the current driver"
    )]
    pub(super) fn prepare_external(
        &self,
        live: &LiveRun,
        target: &Target,
        occurrence: TargetOccurrence,
        input: DeferredInput,
        effective: Option<Value>,
        contract: &ExternalContract,
        realtime: bool,
    ) -> Result<PreparedCall, SafeFailure> {
        if realtime {
            return Ok(PreparedCall::Reply(failed(
                &occurrence.call,
                "realtime_deferred_unavailable",
            )));
        }
        if !live.configuration.deferred_tools() {
            return Ok(PreparedCall::Reply(failed(
                &occurrence.call,
                "deferred_tool_unsupported",
            )));
        }
        if !contract.valid() {
            return Err(deferred_failure("external_tool_contract_invalid"));
        }
        let requested = effective.unwrap_or_else(|| input.proposal.clone());
        let Ok(arguments) = external_arguments(contract, target, requested) else {
            return Ok(PreparedCall::Correct);
        };
        let public = ExternalRequest {
            arguments: (contract.public_input)(&arguments),
            result_schema: contract.return_schema.clone(),
        };
        let request = ExternalRequest {
            arguments,
            result_schema: contract.return_schema.clone(),
        };
        self.prepare_deferred(
            live,
            target,
            occurrence,
            input,
            DeferredRequestKind::ExternalResult(request),
            DeferredRequestKind::ExternalResult(public),
            None,
            Some(contract),
            None,
        )
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "freeze the private proposal and public projection together"
    )]
    fn prepare_deferred(
        &self,
        live: &LiveRun,
        target: &Target,
        occurrence: TargetOccurrence,
        input: DeferredInput,
        mut kind: DeferredRequestKind,
        public: DeferredRequestKind,
        operation: Option<owlagent_core::OperationId>,
        external: Option<&ExternalContract>,
        environment: Option<DurableEnvironmentEvidence>,
    ) -> Result<PreparedCall, SafeFailure> {
        let owner = target.candidate.owner.as_str();
        if target.candidate.tool.declaration.version.trim().is_empty() && external.is_none() {
            return Err(deferred_failure("deferred_tool_version_required"));
        }
        let sink = live
            .checkpoint
            .sink
            .as_deref()
            .ok_or_else(|| deferred_failure("deferred_sink_required"))?;
        let incarnation = incarnation(
            sink,
            &live.identity,
            owner,
            &target.identity,
            proposal_arguments(&kind),
            environment.as_ref(),
        )
        .ok_or_else(|| deferred_failure("deferred_binding_unverified"))?;
        if let DeferredRequestKind::Approval(proposal) = &mut kind
            && environment.is_none()
            && proposal.target.generation.is_none()
        {
            proposal.target.generation = Some(incarnation.clone());
        }
        Ok(PreparedCall::Deferred(Box::new(DeferredTarget {
            input,
            request: DeferredRequest {
                request_id: uuid::Uuid::new_v4().to_string(),
                occurrence,
                route: target.route(),
                target: target.identity.clone(),
                expires_at: sink.deferred_now() + REQUEST_LIFETIME,
                kind,
            },
            public,
            owner: owner.into(),
            contract: self.contract(live, target, external),
            incarnation,
            operation,
            effect: None,
            environment,
        })))
    }

    fn contract(
        &self,
        live: &LiveRun,
        target: &Target,
        external: Option<&ExternalContract>,
    ) -> String {
        let review = (target.permission == PermissionMode::Review).then(|| json!({
            "rule": self.definition.0.review_policy.effective_rule(&target.identity, target.candidate.tool.declaration.review.as_ref()),
            "code_reviewer":live.code_reviewer.as_ref().map(|r|r.revision()),"reviewer": live.reviewer.as_ref().map(|reviewer| json!({
                "instructions": reviewer.instructions, "task": reviewer.task, "timeout": reviewer.timeout,
            })),
        }));
        let object_limit = live
            .object_exports
            .get(&target.candidate.owner)
            .map(|export| {
                let declaration = &target.candidate.tool.declaration;
                (
                    export.max_dispatch_bytes,
                    export.rules.allows(
                        &declaration.source,
                        &declaration.name,
                        &target.identity,
                        declaration.supports_object_refs,
                    ),
                )
            });
        let contract = json!({
            "target": target.contract(), "review": review, "object_limit": object_limit,
            "external": external.map(|external| (&external.version, &external.return_schema)),
        });
        hex::encode(Sha256::digest(
            serde_json::to_vec(&contract).expect("contract serializes"),
        ))
    }

    pub(super) fn remember_deferred(
        &mut self,
        surface: &PreparedSurface,
        request: DeferredTarget,
        submitted: Option<Arc<CodeActOutput>>,
    ) -> Result<(), SafeFailure> {
        let response = last_response(&self.history)?;
        self.deferred
            .get_or_insert_with(|| DeferredBatch {
                scope: self.identity.history.clone(),
                origin_run: Some(self.identity.run_id.clone()),
                response_id: response.id.clone(),
                batch_id: BatchId::new(uuid::Uuid::new_v4().to_string()),
                reason: checkpoint_reason(self.next_reason),
                ordinal: self.step_ordinal,
                targets: Vec::new(),
                accepted: None,
                stop: None,
                output_contract: output_contract(surface, response),
                codeact_output: submitted,
                reply_policies: response
                    .parts
                    .iter()
                    .filter_map(|part| {
                        let ResponsePart::ToolCall(call) = part else {
                            return None;
                        };
                        let (target, _, _) = resolved_tool(surface, call)?;
                        Some((call.key.clone(), reply_policy(target)))
                    })
                    .collect(),
            })
            .targets
            .push(request);
        Ok(())
    }

    pub(super) async fn suspend_deferred(
        &mut self,
        run: &mut EnteredRun,
    ) -> Result<StepEnd, SafeFailure> {
        self.capture_reply_group(run.live()).await;
        let batch = self.deferred.as_ref().expect("nonempty deferred batch");
        let Some(FrontierEvidence::Interrupted {
            scope,
            response_id,
            completed_replies,
            unanswered,
        }) = self.history_evidence.take()
        else {
            return Err(state_failure("deferred_frontier_invalid"));
        };
        let pending_slots = unanswered
            .into_iter()
            .map(|slot| PendingSlot {
                kind: batch
                    .target(&slot.key)
                    .map_or(PendingSlotKind::AwaitingOutput, |target| {
                        target.request.slot()
                    }),
                key: slot.key,
            })
            .collect();
        self.history_evidence = Some(FrontierEvidence::PendingBatch {
            scope,
            response_id,
            batch_id: batch.batch_id.clone(),
            completed_replies,
            pending_slots,
        });
        // A required cut can fail definitively; publication must precede any actionable result.
        self.steering.close();
        self.save(run.live(), run.state(), Frontier::Waiting)
            .await?;
        self.deferred_confirmed = true;
        Ok(StepEnd::Suspended)
    }

    pub(super) async fn resume_deferred(
        &mut self,
        run: &mut EnteredRun,
        facts: &StepFacts,
    ) -> Result<StepEnd, SafeFailure> {
        let restore = self
            .deferred_restore
            .take()
            .expect("deferred restore branch");
        let (surface, _, _) = self.prepare_surface(run, facts).await?;
        let live = run.live().clone();
        let batch = self
            .deferred
            .clone()
            .ok_or_else(|| state_failure("deferred_frontier_invalid"))?;
        let response = last_response(&self.history)?.clone();
        let plan = tokio::select! {
            biased;
            error = interrupted(&live.cancellation, live.configuration.limits().deadline) => return Err(error),
            result = tokio::time::timeout(std::time::Duration::from_secs(5),
                self.preflight_deferred(&live, &surface, &response, &batch, &restore)) => {
                result.map_err(|_| deferred_failure("deferred_preflight_timeout"))??
            }
        };
        self.claim_batch(
            run,
            &batch,
            &restore,
            plan.iter().map(|entry| entry.accepted.clone()).collect(),
        )
        .await?;
        #[cfg(feature = "otel")]
        if batch.accepted.is_none()
            && let Some(otel) = &self.otel
        {
            use crate::otel::Decision;
            for entry in &plan {
                match &entry.accepted.feedback.feedback {
                    DeferredFeedback::Approval(ApprovalDecision::Approve { .. }) => {
                        otel.decision(Decision::Approve);
                    }
                    DeferredFeedback::Approval(
                        ApprovalDecision::Deny | ApprovalDecision::DenyWithReason { .. },
                    ) => {
                        otel.decision(Decision::Deny);
                    }
                    _ => (),
                }
            }
        }
        self.emit_started().await;
        self.open_deferred_frontier()?;
        let Some(FrontierEvidence::Interrupted { unanswered, .. }) = &self.history_evidence else {
            unreachable!("validated deferred frontier");
        };
        let mut calls = public_call_proposals(&response, &surface);
        calls.retain(|call| unanswered.iter().any(|slot| slot.key == call.key));
        if !calls.is_empty() {
            self.observed_calls
                .extend(calls.iter().map(|call| call.key.clone()));
            self.emit(
                RunObservation::DeferredCallsResumed {
                    origin_run: batch.origin_run.expect("authenticated cut supplies origin"),
                    response: response.id.clone(),
                    calls,
                },
                true,
            )
            .await;
        }
        self.steering.phase(crate::steering::Phase::Batch);
        self.reconcile_execution(&live, &restore.frontier, restore.execution)
            .await?;
        Box::pin(self.apply_deferred(run, &surface, &response, plan)).await
    }

    #[expect(
        clippy::too_many_lines,
        reason = "check the whole detached batch before observing replay or object metadata"
    )]
    async fn preflight_deferred<'a>(
        &mut self,
        live: &LiveRun,
        surface: &'a PreparedSurface,
        response: &'a ModelResponse,
        batch: &DeferredBatch,
        restore: &DeferredRestore,
    ) -> Result<Vec<Settlement<'a>>, SafeFailure> {
        if batch.output_contract != output_contract(surface, response)
            || batch.codeact_output.as_ref().is_some_and(|output| {
                !surface.output(&output.name)
                    || surface
                        .output_contract(std::iter::once(output.name.clone()))
                        .as_deref()
                        != Some(&output.contract)
            })
        {
            return Err(deferred_failure("deferred_output_contract_changed"));
        }
        let sink = live
            .checkpoint
            .sink
            .as_ref()
            .ok_or_else(|| deferred_failure("deferred_sink_required"))?;
        let mut plan = Vec::with_capacity(batch.targets.len());
        let now = sink.deferred_now();
        for (index, target) in batch.targets.iter().enumerate() {
            if already_closed(self, &target.request.occurrence) {
                continue;
            }
            let route = self.current_route(live, surface, response, target)?;
            let mut accepted = if let Some(accepted) = &batch.accepted {
                accepted[index].clone()
            } else {
                let entry = restore
                    .request
                    .deferred
                    .as_ref()
                    .expect("validated feedback")
                    .entries
                    .iter()
                    .find(|entry| entry.request_id == target.request.request_id)
                    .expect("all entries present")
                    .clone();
                if matches!(
                    target.request.route,
                    crate::tools::DeferredRoute::Gate { .. }
                ) && matches!(
                    &entry.feedback,
                    DeferredFeedback::Approval(ApprovalDecision::Approve {
                        authorized_override: Some(_),
                        ..
                    })
                ) {
                    return Err(deferred_failure("definition_gate_override_denied"));
                }
                if now >= target.request.expires_at && entry.feedback != DeferredFeedback::Cancelled
                {
                    return Err(deferred_failure("deferred_feedback_expired"));
                }
                let operation = if approves(&entry) {
                    target.operation.clone()
                } else {
                    None
                };
                let mut accepted = AcceptedFeedback {
                    validated_override: None,
                    feedback: entry,
                    operation,
                };
                sink.verify_deferred(verification(&live.identity, target, &accepted))
                    .await?;
                if let DeferredFeedback::External(result) = &mut accepted.feedback.feedback {
                    if !passive_authority(live, route.target, &target_scope(route.target)) {
                        return Err(deferred_failure("deferred_authority_denied"));
                    }
                    let contract = route.external.as_ref().expect("validated external route");
                    let DeferredRequestKind::ExternalResult(request) = &target.request.kind else {
                        unreachable!()
                    };
                    normalize_external(contract, route.target, &request.arguments, result)?;
                }
                accepted
            };
            let action = if let Some(operation) = &accepted.operation {
                if restore.execution.entries.iter().any(|entry| {
                    entry.admission.owner.call() == Some(&target.request.occurrence.call)
                        && entry
                            .operations
                            .iter()
                            .any(|entry| &entry.operation == operation)
                }) {
                    SettlementAction::Reconcile
                } else if batch.stop.is_some()
                    || (batch.accepted.is_some() && now >= target.request.expires_at)
                {
                    SettlementAction::Reply(denied_reply(&route.call.key, "approval_not_current"))
                } else if !passive_authority(live, route.target, &target_scope(route.target)) {
                    if batch.accepted.is_none() {
                        return Err(deferred_failure("deferred_authority_denied"));
                    }
                    SettlementAction::Reply(denied_reply(&route.call.key, "approval_not_current"))
                } else {
                    let proposed = approval_operands(target, &accepted.feedback);
                    let (proposed, validated) = if matches!(
                        accepted.feedback.feedback,
                        DeferredFeedback::Approval(ApprovalDecision::Approve {
                            authorized_override: Some(_),
                            ..
                        })
                    ) {
                        if let Some(frozen) = &accepted.validated_override {
                            (
                                frozen.clone(),
                                validate_local(live, route.target, frozen.clone())?,
                            )
                        } else {
                            let pair = live
                                .chain
                                .validate(
                                    &route.call.key,
                                    &route.target.identity,
                                    Some(proposed),
                                    false,
                                    |value| async move {
                                        let args =
                                            value.filter(Value::is_object).ok_or_else(|| {
                                                deferred_failure("deferred_approval_scope_changed")
                                            })?;
                                        let validated =
                                            validate_local(live, route.target, args.clone())?;
                                        Ok((args, validated))
                                    },
                                )
                                .await?;
                            accepted.validated_override = Some(pair.0.clone());
                            pair
                        }
                    } else {
                        let validated = validate_local(live, route.target, proposed.clone())?;
                        (proposed, validated)
                    };
                    check_approval_operands(live, target, route.target, &accepted, &validated)?;
                    if is_external_approval(route.target, &proposed, &validated.effective) {
                        // A local approval does not convert an external operation into a local one.
                        SettlementAction::Reply(denied_reply(
                            &route.call.key,
                            "approval_requires_external_result",
                        ))
                    } else {
                        SettlementAction::Approve(Box::new(ApprovalPlan {
                            proposed,
                            validated,
                            objects: None,
                            environment: None,
                        }))
                    }
                }
            } else {
                let reply = external_or_denied(target, &accepted.feedback);
                SettlementAction::Reply(reply)
            };
            if !approves(&accepted.feedback) {
                accepted.operation = None;
            }
            plan.push(Settlement {
                target: target.clone(),
                route,
                accepted,
                action,
            });
        }
        // Only enter metadata or replay checks after all routes and all feedback validate.
        for entry in &mut plan {
            if let SettlementAction::Approve(plan) = &mut entry.action {
                // All static routes, normalized operands and feedback have been checked. Only
                // approvals that would authorize new native work can open an environment.
                let scope =
                    review_environment(live, entry.route.target, &plan.validated.effective)?;
                let matches_approval = match (&scope, &entry.target.environment) {
                    (None, None) => true,
                    (Some(scope), Some(saved)) => scope.matches_approval(
                        saved,
                        covered(
                            proposal_arguments(&entry.target.request.kind),
                            &plan.validated.effective,
                        ),
                    ),
                    _ => false,
                };
                if !matches_approval
                    || !environment_continuity(
                        sink.as_ref(),
                        &live.identity,
                        &entry.target,
                        &plan.validated.effective,
                    )
                {
                    return Err(deferred_failure("deferred_environment_changed"));
                }
                plan.environment = scope;
            }
        }
        for entry in &mut plan {
            if let SettlementAction::Approve(plan) = &mut entry.action {
                if sink
                    .deferred_replay(verification(&live.identity, &entry.target, &entry.accepted))
                    .await
                    != ReplayEligibility::Eligible
                {
                    return Err(deferred_failure("deferred_replay_unproven"));
                }
                let operation = entry
                    .accepted
                    .operation
                    .as_ref()
                    .expect("approved operation");
                let objects = plan_objects(
                    live,
                    entry.route.target,
                    operation,
                    &plan.validated.effective,
                    &plan.validated.references,
                )
                .await?;
                let DeferredRequestKind::Approval(proposal) = &entry.target.request.kind else {
                    unreachable!()
                };
                if proposal.objects != json!(objects.evidence()) {
                    return Err(deferred_failure("deferred_objects_changed"));
                }
                plan.objects = Some(objects);
            }
        }
        for entry in &mut plan {
            if let SettlementAction::Approve(plan) = &mut entry.action
                && let Some(environment) = &mut plan.environment
            {
                environment
                    .ready(&live.cancellation)
                    .await
                    .map_err(|error| error.safe())?;
                if !entry
                    .target
                    .environment
                    .as_ref()
                    .is_some_and(|saved| environment.matches_approval(saved, false))
                {
                    return Err(deferred_failure("deferred_environment_changed"));
                }
                environment
                    .capture_sessions()
                    .map_err(|error| error.safe())?;
            }
        }
        Ok(plan)
    }

    fn current_route<'a>(
        &self,
        live: &LiveRun,
        surface: &'a PreparedSurface,
        response: &'a ModelResponse,
        saved: &DeferredTarget,
    ) -> Result<RestoredRoute<'a>, SafeFailure> {
        let invalid = || deferred_failure("deferred_target_changed");
        let call = response
            .parts
            .iter()
            .find_map(|part| match part {
                ResponsePart::ToolCall(call) if call.key == saved.request.occurrence.call => {
                    Some(call)
                }
                _ => None,
            })
            .ok_or_else(invalid)?;
        let (target, requested, forwarded) = resolved_tool(surface, call).ok_or_else(invalid)?;
        if call.arguments != saved.input.model
            || (surface.is_gate(&call.tool_name)
                && requested.as_ref() != Some(&saved.input.proposal))
        {
            return Err(invalid());
        }
        let requested = saved.input.proposal.clone();
        let external = match &saved.request.kind {
            DeferredRequestKind::Approval(proposal)
                if requested == proposal.requested && target.candidate.tool.is_local() =>
            {
                None
            }
            DeferredRequestKind::ExternalResult(request) => {
                let (contract, source) =
                    if let Some((contract, _)) = target.candidate.tool.external_contract() {
                        (contract.clone(), requested)
                    } else if let DeferWhen::External(contract) =
                        target.candidate.tool.classify(&requested)
                    {
                        (contract, requested)
                    } else {
                        let validated = validate_local(live, target, requested.clone())
                            .map_err(|_| invalid())?;
                        if covered(&requested, &validated.effective) {
                            return Err(invalid());
                        }
                        let DeferWhen::External(contract) =
                            target.candidate.tool.classify(&validated.effective)
                        else {
                            return Err(invalid());
                        };
                        (contract, validated.effective)
                    };
                if external_arguments(&contract, target, source)? != request.arguments {
                    return Err(invalid());
                }
                Some(contract)
            }
            DeferredRequestKind::Approval(_) => return Err(invalid()),
        };
        let sink = live.checkpoint.sink.as_deref().ok_or_else(invalid)?;
        if target.identity != saved.request.target
            || target.route() != saved.request.route
            || target.candidate.owner.as_str() != saved.owner
            || occurrence(&call.key, forwarded) != saved.request.occurrence
            || self.contract(live, target, external.as_ref()) != saved.contract
            || incarnation(
                sink,
                &live.identity,
                &saved.owner,
                &saved.request.target,
                proposal_arguments(&saved.request.kind),
                saved.environment.as_ref(),
            )
            .as_ref()
                != Some(&saved.incarnation)
        {
            return Err(invalid());
        }
        Ok(RestoredRoute {
            target,
            call,
            external,
        })
    }

    async fn claim_batch(
        &mut self,
        run: &mut EnteredRun,
        batch: &DeferredBatch,
        restore: &DeferredRestore,
        feedback: Vec<AcceptedFeedback>,
    ) -> Result<(), SafeFailure> {
        let live = run.live();
        check_running(&live.cancellation, live.configuration.limits().deadline)?;
        let (frontier, claim) = if batch.accepted.is_none() {
            (
                Frontier::Waiting,
                DeferredClaim::Consume {
                    resume_usage: restore.request.resume_usage,
                },
            )
        } else {
            (
                match &restore.frontier {
                    Frontier::Terminal { .. } => Frontier::Waiting,
                    frontier => frontier.clone(),
                },
                DeferredClaim::Takeover {
                    resume_usage: restore.request.resume_usage,
                },
            )
        };
        let (mut state, incorporated) = self.cut_state(live, run.state(), frontier)?;
        if batch.accepted.is_none() {
            state.deferred.as_mut().expect("deferred cut").accepted = Some(feedback);
        }
        state.execution.clone_from(&restore.execution);
        if let Some(usage) = &restore.usage {
            state.usage.clone_from(usage);
        }
        let batch = state.deferred.clone();
        let receipt = self
            .boundary
            .deliver(
                live,
                state,
                incorporated,
                self.delivery.sequence(),
                Some(claim),
            )
            .await
            .map_err(|issue| issue.failure)?;
        if receipt.is_none() {
            return Err(state_failure("deferred_claim_unconfirmed"));
        }
        self.deferred = batch;
        if let Some(usage) = &restore.usage {
            self.recovery
                .restore(*usage.clone(), &self.identity.history.lineage_id, None)?;
            self.usage_start = self.recovery.lock().snapshot.scope.sequence;
            self.displayed = self.usage_start;
            self.reporting.uncertain.clone_from(&usage.uncertain);
        }
        Ok(())
    }

    fn open_deferred_frontier(&mut self) -> Result<(), SafeFailure> {
        if let Some(FrontierEvidence::PendingBatch { .. }) = self.history_evidence {
            let Some(FrontierEvidence::PendingBatch {
                scope,
                response_id,
                completed_replies,
                pending_slots,
                ..
            }) = self.history_evidence.take()
            else {
                unreachable!();
            };
            self.history_evidence = Some(FrontierEvidence::Interrupted {
                scope,
                response_id,
                completed_replies,
                unanswered: pending_slots
                    .into_iter()
                    .map(|slot| UnansweredCall {
                        key: slot.key,
                        effect: None,
                        operations: Vec::new(),
                    })
                    .collect(),
            });
        }
        if !matches!(
            self.history_evidence,
            Some(FrontierEvidence::Interrupted { .. })
        ) {
            return Err(state_failure("deferred_frontier_invalid"));
        }
        Ok(())
    }

    #[expect(
        clippy::too_many_lines,
        reason = "settle restored occurrences in their existing ordering"
    )]
    async fn apply_deferred(
        &mut self,
        run: &mut EnteredRun,
        surface: &PreparedSurface,
        response: &ModelResponse,
        plan: Vec<Settlement<'_>>,
    ) -> Result<StepEnd, SafeFailure> {
        let live = &run.live().clone();
        let mut state = FunctionState::restored(
            live,
            self.history_evidence.as_ref(),
            self.deferred.as_ref().and_then(|batch| batch.stop.clone()),
        );
        state.codeact_output = self
            .deferred
            .as_ref()
            .and_then(|batch| batch.codeact_output.clone());
        let mut unknown = self.settle_recovered_siblings(live, response, &mut state)?;
        // First apply facts that cannot cause a local effect, in original slot order.
        let mut approvals = Vec::new();
        for entry in plan {
            let call = &entry.route.call.key;
            match entry.action {
                SettlementAction::Reply(reply) => {
                    #[cfg(feature = "otel")]
                    let tool = self.otel_operation(crate::otel::Kind::Tool, None);
                    self.apply_prepared(
                        run,
                        surface,
                        entry.route.call,
                        entry.route.target,
                        PreparedCall::Reply(reply),
                        &mut state,
                        #[cfg(feature = "otel")]
                        tool,
                    )
                    .await?;
                }
                SettlementAction::Reconcile => {
                    #[cfg(feature = "otel")]
                    let _tool = self.otel_operation(crate::otel::Kind::Tool, None);
                    let reply = slot_reply(live, self.unanswered_slot(call)?.clone(), None);
                    if unresolved_reply(&reply) {
                        unknown.get_or_insert("deferred_original_effect_unknown");
                    } else {
                        self.apply_reconciled(
                            live,
                            &reply_policy(entry.route.target),
                            reply,
                            &mut state,
                        )?;
                    }
                }
                SettlementAction::Approve(approval) => {
                    approvals.push((entry.target, entry.route, entry.accepted, approval));
                }
            }
        }
        if let Some(code) = unknown {
            return Err(deferred_failure(code));
        }
        state.recheck_receipts(live);
        for (target, route, accepted, approval) in approvals {
            self.fold_ready(live, &mut state)?;
            let declaration = &route.target.candidate.tool.declaration;
            let boundary = matches!(
                route.target.route(),
                crate::tools::DeferredRoute::Member { .. }
                    | crate::tools::DeferredRoute::Gate { .. }
            ) || matches!(
                declaration.ordering,
                crate::tools::OrderingPolicy::BatchSequential
                    | crate::tools::OrderingPolicy::Barrier
            );
            if boundary {
                self.drain_batch(run, &mut state).await?;
            }
            #[cfg(feature = "otel")]
            let tool = self.otel_operation(crate::otel::Kind::Tool, None);
            let prepared = self.bind_approval(
                live,
                &state,
                target,
                &route,
                accepted,
                *approval,
                #[cfg(feature = "otel")]
                tool.as_ref(),
            );
            if let Err(error) = self
                .apply_prepared(
                    run,
                    surface,
                    route.call,
                    route.target,
                    prepared,
                    &mut state,
                    #[cfg(feature = "otel")]
                    tool,
                )
                .await
            {
                state.stop(error);
            }
            if boundary {
                self.drain_batch(run, &mut state).await?;
            }
        }
        self.drain_batch(run, &mut state).await?;
        self.finish_deferred_batch(live, &response.parts, &mut state)
            .await
    }

    #[cfg_attr(
        feature = "otel",
        expect(
            clippy::too_many_arguments,
            reason = "bind the restored approval to its foreground occurrence"
        )
    )]
    fn bind_approval(
        &mut self,
        live: &LiveRun,
        state: &FunctionState,
        target: DeferredTarget,
        route: &RestoredRoute<'_>,
        accepted: AcceptedFeedback,
        approval: ApprovalPlan,
        #[cfg(feature = "otel")] tool: Option<&crate::otel::Operation>,
    ) -> PreparedCall {
        let approval_check = AcceptedApproval {
            sink: live.checkpoint.sink.clone().expect("verified sink"),
            identity: live.identity.clone(),
            target: target.clone(),
            accepted: accepted.clone(),
            effective: approval.validated.effective.clone(),
        };
        if state.stopped().is_some() {
            PreparedCall::Reply(super::batch::skipped(&route.call.key))
        } else if !approval_check.current()
            || !passive_authority(live, route.target, &target_scope(route.target))
        {
            denied(&route.call.key, "approval_not_current")
        } else {
            let ApprovalPlan {
                proposed,
                validated,
                objects,
                environment,
            } = approval;
            let mut scope = target_scope(route.target);
            if let Some(environment) = &environment {
                scope = environment.target(route.target.identity.clone());
            } else if scope.generation.is_none() {
                scope.generation = Some(target.incarnation.clone());
            }
            #[cfg(feature = "otel")]
            if let Some(tool) = tool {
                let arguments = (route.target.candidate.tool.is_handler()
                    && validated.references.is_empty()
                    && route.target.candidate.owner.as_str() != crate::subagents::DELEGATION_OWNER)
                    .then_some(&validated.effective);
                tool.tool(
                    &route.target.identity,
                    route.target.candidate.owner.as_str(),
                    arguments,
                );
            }
            let prepared = bind_invocation(
                live,
                route.target,
                route.call,
                scope,
                target.request.occurrence,
                &proposed,
                validated,
                None,
                accepted.operation.expect("approved operation"),
                objects.expect("objects checked at preflight"),
                Some(approval_check),
                environment,
                false,
            );
            let prepared = self.bind_delegation(
                live,
                route.target,
                route.call,
                prepared,
                #[cfg(feature = "otel")]
                tool,
            );
            if let PreparedCall::Invoke(invocation) = &prepared {
                let saved = self
                    .deferred
                    .as_mut()
                    .expect("consumed deferred batch")
                    .targets
                    .iter_mut()
                    .find(|saved| saved.request.occurrence.call == route.call.key)
                    .expect("original approval");
                saved.effect = Some(invocation.effect.clone());
            }
            prepared
        }
    }

    fn settle_recovered_siblings(
        &mut self,
        live: &LiveRun,
        response: &ModelResponse,
        state: &mut FunctionState,
    ) -> Result<Option<&'static str>, SafeFailure> {
        let calls: Vec<_> = response
            .parts
            .iter()
            .filter_map(|part| match part {
                ResponsePart::ToolCall(call)
                    if self
                        .deferred
                        .as_ref()
                        .and_then(|batch| batch.target(&call.key))
                        .is_none() =>
                {
                    self.unanswered_slot(&call.key).ok().cloned()
                }
                _ => None,
            })
            .collect();
        let mut unknown = None;
        for slot in calls {
            let policy = self.deferred.as_ref().and_then(|batch| {
                batch
                    .reply_policies
                    .iter()
                    .find_map(|(call, policy)| (call == &slot.key).then_some(policy.clone()))
            });
            let reply = if slot.operations.is_empty() && slot.effect.is_none() {
                skipped(&slot.key)
            } else {
                slot_reply(live, slot, None)
            };
            if unresolved_reply(&reply) {
                unknown = Some("deferred_sibling_effect_pending");
            } else if let Some(policy) = policy {
                self.apply_reconciled(live, &policy, reply, state)?;
            } else if matches!(&reply, CallReply::Return(part) if matches!(part.disposition, CallDisposition::Skipped { .. }))
            {
                self.settle_reply(reply)?;
            } else {
                return Err(state_failure("deferred_sibling_policy_missing"));
            }
        }
        Ok(unknown)
    }
}

pub(super) fn unresolved_reply(reply: &CallReply) -> bool {
    matches!(reply, CallReply::Return(part) if matches!(part.disposition,
        CallDisposition::Interrupted { effect: EffectDisposition::Dispatched | EffectDisposition::UnknownEffect, .. }))
}

struct RestoredRoute<'a> {
    target: &'a Target,
    call: &'a ToolCallPart,
    external: Option<ExternalContract>,
}

struct Settlement<'a> {
    target: DeferredTarget,
    route: RestoredRoute<'a>,
    accepted: AcceptedFeedback,
    action: SettlementAction,
}

enum SettlementAction {
    Reply(CallReply),
    Approve(Box<ApprovalPlan>),
    Reconcile,
}

struct ApprovalPlan {
    proposed: Value,
    validated: ValidatedInvocation,
    objects: Option<ObjectPlan>,
    environment: Option<ReviewedOperation>,
}

fn last_response(history: &owlagent_core::CanonicalHistory) -> Result<&ModelResponse, SafeFailure> {
    match history.messages.last() {
        Some(Message::Response(response)) => Ok(response),
        _ => Err(state_failure("deferred_frontier_invalid")),
    }
}

fn output_contract(surface: &PreparedSurface, response: &ModelResponse) -> Option<String> {
    surface.output_contract(response.parts.iter().filter_map(|part| match part {
        ResponsePart::OutputCall(call) => Some(call.output_name.clone()),
        _ => None,
    }))
}

fn incarnation(
    sink: &dyn BoundarySink,
    identity: &RunIdentity,
    owner: &str,
    target: &str,
    arguments: &Value,
    environment: Option<&DurableEnvironmentEvidence>,
) -> Option<String> {
    sink.deferred_incarnation(DeferredBinding {
        identity,
        owner,
        target,
        arguments,
        environment,
    })
    .filter(|value| !value.trim().is_empty())
}

fn environment_continuity(
    sink: &dyn BoundarySink,
    identity: &RunIdentity,
    target: &DeferredTarget,
    arguments: &Value,
) -> bool {
    target.environment.as_ref().is_none_or(|evidence| {
        sink.deferred_environment_continuity(DeferredBinding {
            identity,
            owner: &target.owner,
            target: &target.request.target,
            arguments,
            environment: Some(evidence),
        })
    })
}

fn proposal_arguments(kind: &DeferredRequestKind) -> &Value {
    match kind {
        DeferredRequestKind::Approval(proposal) => {
            proposal.normalized.as_ref().unwrap_or(&proposal.requested)
        }
        DeferredRequestKind::ExternalResult(request) => &request.arguments,
    }
}

pub(super) fn external_arguments(
    contract: &ExternalContract,
    target: &Target,
    arguments: Value,
) -> Result<Value, SafeFailure> {
    let arguments = (contract.input)(arguments)?;
    if !arguments.is_object()
        || target
            .candidate
            .tool
            .declaration
            .max_dispatch_bytes
            .is_some_and(|max| compact_bytes(&arguments, max).is_none())
    {
        return Err(deferred_failure("external_arguments_invalid"));
    }
    Ok(arguments)
}

pub(super) fn normalize_external(
    contract: &ExternalContract,
    target: &Target,
    arguments: &Value,
    result: &mut ExternalResult,
) -> Result<(), SafeFailure> {
    super::execution::validate_external_result(
        contract,
        target.candidate.tool.declaration.max_result_bytes,
        arguments,
        result,
    )
}

fn verification<'a>(
    identity: &'a RunIdentity,
    target: &'a DeferredTarget,
    accepted: &'a AcceptedFeedback,
) -> DeferredVerification<'a> {
    DeferredVerification {
        identity,
        target,
        feedback: &accepted.feedback,
        operation: accepted.operation.as_ref(),
    }
}

fn approves(entry: &DeferredToolEntry) -> bool {
    matches!(
        &entry.feedback,
        DeferredFeedback::Approval(ApprovalDecision::Approve { .. })
    )
}

fn approval_operands(target: &DeferredTarget, entry: &DeferredToolEntry) -> Value {
    if let DeferredFeedback::Approval(ApprovalDecision::Approve {
        authorized_override: Some(value),
        ..
    }) = &entry.feedback
    {
        return value.clone();
    }
    let DeferredRequestKind::Approval(proposal) = &target.request.kind else {
        unreachable!("only an approval has approved operands");
    };
    // Re-run the trusted decoder against the original value, never its normalized output.
    proposal.requested.clone()
}

fn check_approval_operands(
    live: &LiveRun,
    saved: &DeferredTarget,
    target: &Target,
    accepted: &AcceptedFeedback,
    validated: &ValidatedInvocation,
) -> Result<(), SafeFailure> {
    let covered_proposal = proposal_arguments(&saved.request.kind);
    let entry = &accepted.feedback;
    if let DeferredFeedback::Approval(ApprovalDecision::Approve {
        authorized_override: Some(value),
        ..
    }) = &entry.feedback
    {
        // The effective policy still requires review when a tool's own classifier asked.
        if !value.is_object()
            || !covered(value, &validated.effective)
            || (target.permission == PermissionMode::Review && !covered(covered_proposal, value))
        {
            return Err(deferred_failure("deferred_approval_scope_changed"));
        }
    } else if !covered(covered_proposal, &validated.effective) {
        return Err(deferred_failure("deferred_approval_scope_changed"));
    }
    let sink = live.checkpoint.sink.as_deref().expect("validated sink");
    if incarnation(
        sink,
        &live.identity,
        &saved.owner,
        &saved.request.target,
        &validated.effective,
        saved.environment.as_ref(),
    )
    .as_ref()
        != Some(&saved.incarnation)
    {
        return Err(deferred_failure("deferred_target_changed"));
    }
    Ok(())
}

fn is_external_approval(target: &Target, proposed: &Value, effective: &Value) -> bool {
    let classify = |value| {
        matches!(
            target.candidate.tool.classify(value),
            DeferWhen::External(_)
        )
    };
    classify(proposed) || (proposed != effective && classify(effective))
}

fn already_closed(driver: &RunDriver, occurrence: &TargetOccurrence) -> bool {
    matches!(&driver.history_evidence, Some(FrontierEvidence::Interrupted { completed_replies, .. })
        if completed_replies.iter().any(|reply| reply.call() == &occurrence.call))
}

fn denied_reply(call: &owlagent_core::CallKey, reason: &str) -> CallReply {
    returned(
        call.clone(),
        CallDisposition::Denied {
            reason: reason.into(),
        },
    )
}

fn external_or_denied(target: &DeferredTarget, entry: &DeferredToolEntry) -> CallReply {
    let call = &target.request.occurrence.call;
    match &entry.feedback {
        DeferredFeedback::Approval(ApprovalDecision::Deny) => denied_reply(call, "approval_denied"),
        DeferredFeedback::Approval(ApprovalDecision::DenyWithReason { reason }) => {
            CallReply::Return(owlagent_core::ToolReturnPart {
                call: call.clone(),
                disposition: CallDisposition::Denied {
                    reason: "approval_denied".into(),
                },
                content: vec![owlagent_core::Content::Text(reason.clone())],
                annotations: owlagent_core::Annotations::new(),
            })
        }
        DeferredFeedback::Cancelled
            if matches!(target.request.kind, DeferredRequestKind::Approval(_)) =>
        {
            denied_reply(call, "approval_cancelled")
        }
        DeferredFeedback::External(result) => super::execution::external_reply(call, result),
        DeferredFeedback::Cancelled => {
            super::execution::external_reply(call, &ExternalResult::Failure)
        }
        DeferredFeedback::Approval(ApprovalDecision::Approve { .. }) => {
            unreachable!("approve has operation")
        }
    }
}
