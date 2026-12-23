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
    EnteredRun, HarnessObservation, RunIdentity, StepFacts,
    batch::{FunctionState, resolved_tool},
    bindings::{LiveRun, check_running, interrupted},
    driver::{RunDriver, StepEnd, checkpoint_reason},
    execution::{returned, slot_reply},
    pipeline::{
        PreparedCall, bind_invocation, denied, failed, new_operation, occurrence,
        passive_authority, plan_objects, target_scope, validate_local,
    },
};
use crate::{
    checkpoint::{BoundarySink, DeferredClaim, Frontier, RestoreRequest, state_failure},
    tools::{
        AcceptedFeedback, ApprovalDecision, ApprovalProposal, ApprovalReason, DeferWhen,
        DeferredBatch, DeferredBinding, DeferredFeedback, DeferredRequest, DeferredRequestKind,
        DeferredTarget, DeferredToolEntry, DeferredVerification, ExternalContract, ExternalRequest,
        ExternalResult, PermissionMode, ReplayEligibility,
        deferred::deferred_failure,
        objects::ObjectPlan,
        permissions::covered,
        registration::ValidatedInvocation,
        surface::{PreparedSurface, Target},
    },
    usage::{UsageCheckpoint, compact_bytes},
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
        let DeferredRequestKind::Approval(proposal) = &self.target.request.kind else {
            return false;
        };
        self.sink.deferred_now() < self.target.request.expires_at
            && incarnation(
                self.sink.as_ref(),
                &self.identity,
                &self.target.owner,
                &self.target.request.target,
                &proposal.requested,
            )
            .as_ref()
                == Some(&self.target.incarnation)
            && self.sink.deferred_decision_current(verification(
                &self.identity,
                &self.target,
                &self.accepted,
            ))
    }
}

impl RunDriver {
    pub(super) async fn prepare_approval(
        &mut self,
        live: &LiveRun,
        target: &Target,
        occurrence: TargetOccurrence,
        requested: Value,
        mut validated: Option<ValidatedInvocation>,
        reason: ApprovalReason,
    ) -> Result<PreparedCall, SafeFailure> {
        if !live.configuration.deferred_tools() {
            return Ok(denied(&occurrence.call, "approval_unsupported"));
        }
        let operation = new_operation();
        let mut objects = json!({});
        // A declared object visitor is the only authority for which operands are references.
        // Decode first only when necessary to describe those exact references for approval.
        if target.candidate.tool.fields {
            if validated.is_none() {
                validated = match validate_local(live, target, requested.clone()) {
                    Ok(validated) => Some(validated),
                    Err(_) => return Ok(PreparedCall::Correct),
                };
            }
            let operands = validated.as_ref().expect("validated objects");
            let plan = match plan_objects(
                live,
                target,
                &operation,
                &operands.effective,
                &operands.references,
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
            normalized: validated.map(|validated| validated.effective),
            target: target_scope(target),
            grant: target.candidate.tool.declaration.grant.clone(),
            objects,
            reason,
        };
        let redact = &target.candidate.tool.redact;
        let public = ApprovalProposal {
            requested: redact(&proposal.requested),
            normalized: proposal.normalized.as_ref().map(|value| redact(value)),
            ..proposal.clone()
        };
        self.prepare_deferred(
            live,
            target,
            occurrence,
            DeferredRequestKind::Approval(proposal),
            DeferredRequestKind::Approval(public),
            Some(operation),
            None,
        )
    }

    pub(super) fn prepare_external(
        &self,
        live: &LiveRun,
        target: &Target,
        occurrence: TargetOccurrence,
        requested: Value,
        contract: &ExternalContract,
    ) -> Result<PreparedCall, SafeFailure> {
        if !live.configuration.deferred_tools() {
            return Ok(PreparedCall::Reply(failed(
                &occurrence.call,
                "deferred_tool_unsupported",
            )));
        }
        if !contract.valid() {
            return Err(deferred_failure("external_tool_contract_invalid"));
        }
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
            DeferredRequestKind::ExternalResult(request),
            DeferredRequestKind::ExternalResult(public),
            None,
            Some(contract),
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
        mut kind: DeferredRequestKind,
        public: DeferredRequestKind,
        operation: Option<owlagent_core::OperationId>,
        external: Option<&ExternalContract>,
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
        )
        .ok_or_else(|| deferred_failure("deferred_binding_unverified"))?;
        if let DeferredRequestKind::Approval(proposal) = &mut kind {
            proposal.target.generation = Some(incarnation.clone());
        }
        Ok(PreparedCall::Deferred(Box::new(DeferredTarget {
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
        })))
    }

    fn contract(
        &self,
        live: &LiveRun,
        target: &Target,
        external: Option<&ExternalContract>,
    ) -> String {
        let review = (target.permission == PermissionMode::Review).then(|| json!({
            "rule": self.definition.0.review_policy.effective_rule(&target.identity),
            "reviewer": live.reviewer.as_ref().map(|reviewer| json!({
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
    ) -> Result<(), SafeFailure> {
        let response = response(self)?;
        let batch = DeferredBatch {
            scope: self.identity.history.clone(),
            response_id: response.id.clone(),
            batch_id: BatchId::new(uuid::Uuid::new_v4().to_string()),
            reason: checkpoint_reason(self.next_reason),
            ordinal: self.step_ordinal,
            targets: Vec::new(),
            accepted: None,
            stop: None,
            output_contract: output_contract(surface, response),
        };
        self.deferred.get_or_insert(batch).targets.push(request);
        Ok(())
    }

    pub(super) async fn suspend_deferred(
        &mut self,
        run: &mut EnteredRun,
    ) -> Result<StepEnd, SafeFailure> {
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
        let response = response(self)?.clone();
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
        self.emit(HarnessObservation::RunStarted, true).await;
        self.open_deferred_frontier()?;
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
        if batch.output_contract != output_contract(surface, response) {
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
                    let validated = validate_local(live, route.target, proposed.clone())?;
                    if !approval_coverage(target, &accepted.feedback, &validated) {
                        return Err(deferred_failure("deferred_approval_scope_changed"));
                    }
                    // Check without acquiring a gate or reading any object payload. The
                    // operation binds this same typed decoder output after the Host claim.
                    SettlementAction::Approve(Box::new(ApprovalPlan {
                        proposed,
                        validated,
                        objects: None,
                    }))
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
        let requested = requested.ok_or_else(invalid)?;
        let external = match &saved.request.kind {
            DeferredRequestKind::Approval(proposal)
                if requested == proposal.requested && target.candidate.tool.is_local() =>
            {
                None
            }
            DeferredRequestKind::ExternalResult(request) => {
                let contract = target
                    .candidate
                    .tool
                    .external_contract()
                    .map(|(contract, _)| contract.clone())
                    .or_else(|| match target.candidate.tool.classify(&requested) {
                        DeferWhen::External(contract) => Some(contract),
                        _ => None,
                    })
                    .ok_or_else(invalid)?;
                if external_arguments(&contract, target, requested)? != request.arguments {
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
                restore.frontier.clone(),
                DeferredClaim::Takeover {
                    resume_usage: restore.request.resume_usage,
                },
            )
        };
        let mut state = self.cut_state(live, run.state(), frontier);
        if batch.accepted.is_none() {
            state.deferred.as_mut().expect("deferred cut").accepted = Some(feedback);
        }
        state.execution.clone_from(&restore.execution);
        if let Some(usage) = &restore.usage {
            state.usage.clone_from(usage);
        }
        let batch = state.deferred.clone();
        let evidence = state.history_evidence.clone();
        let receipt = self
            .boundary
            .deliver(
                live,
                state,
                self.incorporated.clone(),
                self.sequence,
                Some(claim),
            )
            .await
            .map_err(|issue| issue.failure)?;
        if receipt.is_none() {
            return Err(state_failure("deferred_claim_unconfirmed"));
        }
        self.deferred = batch;
        self.history_evidence = evidence;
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

    async fn apply_deferred(
        &mut self,
        run: &mut EnteredRun,
        surface: &PreparedSurface,
        response: &ModelResponse,
        plan: Vec<Settlement<'_>>,
    ) -> Result<StepEnd, SafeFailure> {
        let live = &run.live().clone();
        self.settle_recovered_siblings(live, response)?;
        let mut state = FunctionState::restored(
            self.history_evidence.as_ref(),
            self.deferred.as_ref().and_then(|batch| batch.stop.clone()),
        );
        // First apply facts that cannot cause a local effect, in original slot order.
        let mut approvals = Vec::new();
        for entry in plan {
            let call = &entry.route.call.key;
            match entry.action {
                SettlementAction::Reply(reply) => {
                    self.apply_prepared(
                        run,
                        surface,
                        entry.route.call,
                        entry.route.target,
                        PreparedCall::Reply(reply),
                        &mut state,
                    )
                    .await?;
                }
                SettlementAction::Reconcile => {
                    let reply = slot_reply(live, self.unanswered_slot(call)?.clone(), None);
                    if matches!(&reply, CallReply::Return(part) if matches!(part.disposition, CallDisposition::Interrupted { effect: EffectDisposition::Dispatched | EffectDisposition::UnknownEffect, .. }))
                    {
                        return Err(deferred_failure("deferred_original_effect_unknown"));
                    }
                    self.apply_reconciled(entry.route.target, reply, &mut state)?;
                }
                SettlementAction::Approve(approval) => {
                    approvals.push((entry.target, entry.route, entry.accepted, approval));
                }
            }
        }
        for (target, route, accepted, approval) in approvals {
            self.fold_ready(live, &mut state)?;
            let declaration = &route.target.candidate.tool.declaration;
            let boundary = matches!(
                route.target.route(),
                crate::tools::DeferredRoute::Member { .. }
            ) || matches!(
                declaration.ordering,
                crate::tools::OrderingPolicy::BatchSequential
                    | crate::tools::OrderingPolicy::Barrier
            );
            if boundary {
                self.drain_batch(live, &mut state).await?;
            }
            let prepared = self.bind_approval(live, &state, target, &route, accepted, *approval);
            if let Err(error) = self
                .apply_prepared(run, surface, route.call, route.target, prepared, &mut state)
                .await
            {
                state.stop(error);
            }
            if boundary {
                self.drain_batch(live, &mut state).await?;
            }
        }
        self.drain_batch(live, &mut state).await?;
        self.finish_deferred_batch(live, &response.parts, &mut state)
            .await
    }

    fn bind_approval(
        &mut self,
        live: &LiveRun,
        state: &FunctionState,
        target: DeferredTarget,
        route: &RestoredRoute<'_>,
        accepted: AcceptedFeedback,
        approval: ApprovalPlan,
    ) -> PreparedCall {
        let approval_check = AcceptedApproval {
            sink: live.checkpoint.sink.clone().expect("verified sink"),
            identity: live.identity.clone(),
            target: target.clone(),
            accepted: accepted.clone(),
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
            } = approval;
            let mut scope = target_scope(route.target);
            scope.generation = Some(target.incarnation.clone());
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
    ) -> Result<(), SafeFailure> {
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
        for slot in calls {
            let reply = slot_reply(live, slot, None);
            if matches!(&reply, CallReply::Return(part) if matches!(part.disposition, CallDisposition::Interrupted { effect: EffectDisposition::UnknownEffect | EffectDisposition::Dispatched, .. }))
            {
                return Err(deferred_failure("deferred_sibling_effect_pending"));
            }
            self.settle_reply(reply)?;
        }
        Ok(())
    }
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
}

fn response(driver: &RunDriver) -> Result<&ModelResponse, SafeFailure> {
    match driver.history.messages.last() {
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
) -> Option<String> {
    sink.deferred_incarnation(DeferredBinding {
        identity,
        owner,
        target,
        arguments,
    })
    .filter(|value| !value.trim().is_empty())
}

fn proposal_arguments(kind: &DeferredRequestKind) -> &Value {
    match kind {
        DeferredRequestKind::Approval(proposal) => &proposal.requested,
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
    proposal_arguments(&target.request.kind).clone()
}

fn approval_coverage(
    target: &DeferredTarget,
    entry: &DeferredToolEntry,
    validated: &ValidatedInvocation,
) -> bool {
    let DeferredRequestKind::Approval(proposal) = &target.request.kind else {
        return false;
    };
    if let DeferredFeedback::Approval(ApprovalDecision::Approve {
        authorized_override: Some(value),
        ..
    }) = &entry.feedback
    {
        // Review is scoped to its assessed operands. A different proposal needs fresh review
        // and cannot use this interrupt's decision to acquire that authority.
        return value.is_object()
            && covered(value, &validated.effective)
            && (proposal.reason != ApprovalReason::Review
                || covered(
                    proposal.normalized.as_ref().unwrap_or(&proposal.requested),
                    value,
                ));
    }
    covered(
        proposal.normalized.as_ref().unwrap_or(&proposal.requested),
        &validated.effective,
    )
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
