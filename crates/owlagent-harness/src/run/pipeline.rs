use std::{collections::BTreeMap, sync::Arc, time::Duration};

use owlagent_core::{
    CallArguments, CallDisposition, CallKey, CallReply, Content, EffectDisposition, ErrorKind,
    OccurrenceId, OperationId, SafeFailure, TargetOccurrence, TerminalEffectOutcome, ToolCallPart,
    ToolReturnPart,
};
use owlagent_model::{FinishReason, GenerationPath, NewGenerationReason};
use serde_json::{Value, json};

use super::{
    RunUse,
    bindings::{LiveRun, check_running, interrupted},
    deferred::AcceptedApproval,
    driver::RunDriver,
    execution::{
        Dispatch, DispatchCheck, DispatchContext, EffectSupervision, PreparedInvocation, returned,
    },
    generation::{GenerationEnd, GenerationPurpose, usage_limit},
    output,
};
use crate::{
    checkpoint::EffectFrontier,
    environment::{ComputerCommand, EnvironmentCall, EnvironmentError, ReviewedOperation},
    failure,
    tools::{
        ApprovalReason, Assessment, DeferWhen, DeferredTarget, EffectEvidence, EffectOwner,
        EffectTarget, ExternalDelivery, PermissionMode, ReviewAction, ReviewRequest, Risk,
        objects::{EncodedObjects, ObjectPlan},
        permissions::covered,
        registration::{ToolResult, ValidatedInvocation},
        surface::Target,
    },
    usage::measure,
};

pub(super) enum PreparedCall {
    Reply(CallReply),
    Correct,
    Invoke(Box<PreparedInvocation>),
    Deferred(Box<DeferredTarget>),
}

pub(super) enum CallSite {
    Graph,
    #[cfg(feature = "codeact")]
    Inline,
    Realtime,
}

impl CallSite {
    pub(super) const fn batch(realtime: bool) -> Self {
        if realtime {
            Self::Realtime
        } else {
            Self::Graph
        }
    }
}

impl RunDriver {
    #[expect(
        clippy::too_many_lines,
        reason = "keep permission, review, normalization and deferral in their dispatch order"
    )]
    #[cfg_attr(
        feature = "otel",
        expect(
            clippy::too_many_arguments,
            reason = "retain the occurrence span across review and delegation"
        )
    )]
    pub(super) async fn prepare_call(
        &mut self,
        live: &LiveRun,
        target: &Target,
        outer: &ToolCallPart,
        requested: Option<Value>,
        occurrence: TargetOccurrence,
        site: CallSite,
        #[cfg(feature = "otel")] tool: Option<&crate::otel::Operation>,
    ) -> Result<PreparedCall, SafeFailure> {
        #[cfg(feature = "codeact")]
        let inline = matches!(site, CallSite::Inline);
        #[cfg(not(feature = "codeact"))]
        let inline = false;
        let realtime = matches!(site, CallSite::Realtime);
        let can_request_deferred = realtime || live.configuration.deferred_tools();
        let candidate = &target.candidate;
        let browser = candidate.tool.is_browser();
        let inline_child = live.configuration.mode() == super::RunMode::InlineChild;
        let inline_call = inline || inline_child;
        let inline_denial = if inline {
            "codeact_defer_unresolved"
        } else {
            "approval_unsupported"
        };
        let computer = candidate.tool.computer_coordinates().is_some();
        let inline_approver = live
            .inline_approver
            .as_ref()
            .filter(|_| inline_child || computer);
        let local_approval = inline || inline_approver.is_some();
        let call = &outer.key;
        let scope = target_scope(target);
        if target.permission == PermissionMode::Deny
            || !(if computer {
                passive_grant(live, target)
            } else {
                passive_authority(live, target, &scope)
            })
        {
            return Ok(denied(call, "tool_permission_denied"));
        }
        #[cfg(feature = "otel")]
        if let Some(tool) = tool {
            tool.tool(&target.identity, candidate.owner.as_str(), None);
        }
        if computer
            && ((target.permission == PermissionMode::Ask && !local_approval)
                || candidate.tool.declaration.defer)
        {
            return Ok(denied(call, "approval_unsupported"));
        }
        if target.permission == PermissionMode::Ask
            && !browser
            && !local_approval
            && !can_request_deferred
        {
            return Ok(denied(call, "approval_unsupported"));
        }
        let Some(requested @ Value::Object(_)) = requested else {
            return Ok(PreparedCall::Correct);
        };
        let freeze = |proposal| crate::tools::deferred::DeferredInput {
            model: outer.arguments.clone(),
            proposal,
        };
        let mut environment = match review_environment(live, target, &requested) {
            Ok(value) => value,
            Err(error) => return Ok(PreparedCall::Reply(failed_error(call, error))),
        };
        let scope = environment.as_ref().map_or_else(
            || scope.clone(),
            |environment| environment.target(target.identity.clone()),
        );
        let accessibility_method = environment
            .as_ref()
            .and_then(ReviewedOperation::accessibility_action)
            .map(crate::environment::Action::name);
        let method = accessibility_method.unwrap_or(candidate.tool.declaration.name.as_str());
        let passive = || passive_effect(live, target, &scope, method);
        if computer && !passive() {
            return Ok(denied(call, "tool_permission_denied"));
        }
        if target.permission == PermissionMode::Ask && !browser && !local_approval {
            return self
                .prepare_approval(
                    live,
                    target,
                    occurrence,
                    freeze(requested),
                    None,
                    ApprovalReason::Permission,
                    environment,
                    realtime,
                )
                .await;
        }
        if let Some((contract, delivery)) = candidate.tool.external_contract() {
            if live.configuration.mode() == super::RunMode::InlineChild {
                return Ok(denied(call, "approval_unsupported"));
            }
            return match delivery {
                ExternalDelivery::Blocking => self.prepare_external(
                    live,
                    target,
                    occurrence,
                    freeze(requested),
                    None,
                    contract,
                    realtime,
                ),
                ExternalDelivery::Asynchronous => super::execution::prepare_external(
                    live, target, outer, occurrence, &requested, contract,
                ),
            };
        }
        let mut risk = None;
        let mut approval = approval_floor(target, browser || local_approval);
        if target.permission == PermissionMode::Review {
            let decision = self
                .review_arguments(
                    live,
                    target,
                    &occurrence,
                    &requested,
                    environment.as_ref(),
                    None,
                    #[cfg(feature = "otel")]
                    tool,
                )
                .await?;
            if let Err(action) = decision.apply(
                local_approval || browser || can_request_deferred,
                &mut risk,
                &mut approval,
            ) {
                return Ok(review_denied(call, action));
            }
        }
        if approval.is_none() || inline_call {
            match candidate.tool.classify(&requested) {
                DeferWhen::Continue => (),
                DeferWhen::Ask if approval.is_some() => (),
                DeferWhen::Ask if !local_approval && !can_request_deferred => {
                    return Ok(denied(call, "approval_unsupported"));
                }
                DeferWhen::Ask => approval = Some(ApprovalReason::Tool),
                DeferWhen::External(_) if inline_call => {
                    return Ok(denied(call, inline_denial));
                }
                DeferWhen::External(contract) => {
                    return self.prepare_external(
                        live,
                        target,
                        occurrence,
                        freeze(requested),
                        None,
                        &contract,
                        realtime,
                    );
                }
            }
        }
        // The only call to the local schema/typed decoder. `bind` carries that instance of A.
        let effective = environment
            .as_ref()
            .and_then(ReviewedOperation::computer_arguments)
            .unwrap_or(&requested)
            .clone();
        let Ok(validated) = validate_local(live, target, effective) else {
            return Ok(PreparedCall::Correct);
        };
        let effective_deferral = (inline_call && requested != validated.effective)
            .then(|| candidate.tool.classify(&validated.effective));
        if matches!(effective_deferral, Some(DeferWhen::External(_))) {
            return Ok(denied(call, inline_denial));
        }
        if !covered(&requested, &validated.effective) {
            if !passive() {
                return Ok(denied(call, "tool_permission_denied"));
            }
            if target.permission == PermissionMode::Review {
                let decision = self
                    .review_arguments(
                        live,
                        target,
                        &occurrence,
                        &validated.effective,
                        environment.as_ref(),
                        risk,
                        #[cfg(feature = "otel")]
                        tool,
                    )
                    .await?;
                if let Err(action) = decision.apply(
                    local_approval || browser || can_request_deferred,
                    &mut risk,
                    &mut approval,
                ) {
                    return Ok(review_denied(call, action));
                }
            }
            if approval.is_none() {
                match effective_deferral
                    .unwrap_or_else(|| candidate.tool.classify(&validated.effective))
                {
                    DeferWhen::Continue => (),
                    DeferWhen::Ask if !local_approval && !can_request_deferred => {
                        return Ok(denied(call, "approval_unsupported"));
                    }
                    DeferWhen::Ask => approval = Some(ApprovalReason::Tool),
                    DeferWhen::External(_) if inline_call => {
                        return Ok(denied(call, inline_denial));
                    }
                    DeferWhen::External(contract) => {
                        return self.prepare_external(
                            live,
                            target,
                            occurrence,
                            freeze(requested),
                            Some(validated.effective),
                            &contract,
                            realtime,
                        );
                    }
                }
            }
        }
        #[cfg(feature = "codeact")]
        if inline && let Some(reason) = approval.filter(|_| !browser) {
            let arguments = environment.as_ref().map_or_else(
                || validated.effective.clone(),
                crate::environment::ReviewedOperation::authorization_operands,
            );
            if !super::codeact::approve(
                live,
                &occurrence,
                &scope,
                &arguments,
                reason,
                #[cfg(feature = "otel")]
                tool,
            )
            .await?
            {
                return Ok(denied(call, "codeact_defer_unresolved"));
            }
        }
        if let Some(reason) = approval.filter(|_| !browser && !local_approval) {
            if computer {
                return Ok(denied(call, "approval_unsupported"));
            }
            return self
                .prepare_approval(
                    live,
                    target,
                    occurrence,
                    freeze(requested),
                    Some(validated),
                    reason,
                    environment,
                    realtime,
                )
                .await;
        }
        let operation = new_operation();
        #[cfg(feature = "browser")]
        let validated = {
            let mut validated = validated;
            if let Some(registration) = candidate.tool.browser() {
                let callback = if approval.is_some() {
                    let Some(callback) = live.browser_approval.clone() else {
                        return Ok(denied(call, "approval_unsupported"));
                    };
                    Some(callback)
                } else {
                    None
                };
                let wait = Arc::new(crate::capability::browser::BrowserWaitSlot::new(
                    self.browser_observations.0.clone(),
                    call.clone(),
                ));
                let declaration = &candidate.tool.declaration;
                let export = live
                    .object_exports
                    .get(&candidate.owner)
                    .filter(|export| {
                        export.rules.allows(
                            &declaration.source,
                            &declaration.name,
                            &target.identity,
                            true,
                        )
                    })
                    .cloned();
                validated.browser = Some(crate::capability::browser::BrowserInvocation::new(
                    registration.clone(),
                    callback,
                    export,
                    target.identity.clone(),
                    operation.clone(),
                    wait,
                    #[cfg(feature = "otel")]
                    tool.and_then(crate::otel::Operation::context).cloned(),
                ));
            }
            validated
        };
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
            Err(error) => return Ok(PreparedCall::Reply(failed_error(call, error))),
        };
        let inline_approval = if let Some((approve, reason)) = inline_approver
            .zip(approval)
            .filter(|_| !browser && !inline)
        {
            let proposal = crate::tools::ApprovalProposal {
                requested: requested.clone(),
                normalized: Some(environment.as_ref().map_or_else(
                    || validated.effective.clone(),
                    crate::environment::ReviewedOperation::authorization_operands,
                )),
                target: scope.clone(),
                grant: candidate.tool.declaration.grant.clone(),
                objects: json!(plan.evidence()),
                reason,
                risk_hint: risk,
            };
            let request = crate::subagents::InlineApprovalRequest {
                identity: live.identity.clone(),
                occurrence: occurrence.clone(),
                proposal,
            };
            let accepted = tokio::select! {
                biased;
                error = interrupted(&live.cancellation, live.configuration.limits().deadline) => return Err(error),
                result = approve(request) => result,
            };
            let Some(decision) = accepted.filter(|decision| {
                !decision.decision_ref.is_empty()
                    && decision.decision_ref.len() <= 256
                    && (decision.current)()
            }) else {
                return Ok(denied(call, "approval_denied"));
            };
            #[cfg(feature = "otel")]
            if let Some(tool) = tool {
                tool.decision(crate::otel::Decision::Approve);
            }
            Some(decision)
        } else {
            None
        };
        if let Some(environment) = &mut environment
            && let Err(error) = ready_environment(live, environment).await
        {
            return Ok(PreparedCall::Reply(failed_error(call, error)));
        }
        #[cfg(feature = "otel")]
        if let Some(tool) = tool
            && candidate.tool.is_handler()
            && validated.references.is_empty()
            && candidate.owner.as_str() != crate::subagents::DELEGATION_OWNER
        {
            tool.tool(
                &target.identity,
                candidate.owner.as_str(),
                Some(&validated.effective),
            );
        }
        let mut prepared = bind_invocation(
            live,
            target,
            outer,
            scope,
            occurrence,
            &requested,
            validated,
            risk,
            operation,
            plan,
            None,
            environment,
            inline,
        );
        if let (PreparedCall::Invoke(invocation), Some(decision)) = (&mut prepared, inline_approval)
        {
            Arc::make_mut(&mut invocation.effect.decision)["decision_ref"] =
                json!(decision.decision_ref);
            let authorize = std::mem::replace(&mut invocation.authorize, Box::new(|| false));
            invocation.authorize = Box::new(move || authorize() && (decision.current)());
        }
        Ok(self.bind_delegation(
            live,
            target,
            outer,
            prepared,
            #[cfg(feature = "otel")]
            tool,
        ))
    }

    pub(super) fn bind_delegation(
        &self,
        live: &LiveRun,
        target: &Target,
        outer: &ToolCallPart,
        mut prepared: PreparedCall,
        #[cfg(feature = "otel")] tool: Option<&crate::otel::Operation>,
    ) -> PreparedCall {
        let PreparedCall::Invoke(invocation) = &mut prepared else {
            return prepared;
        };
        if target.candidate.owner.as_str() != crate::subagents::DELEGATION_OWNER {
            return prepared;
        }
        let call = &outer.key;
        let Some(command) = crate::subagents::Command::parse(
            &target.candidate.tool.declaration.name,
            (*invocation.effect.operands).clone(),
        ) else {
            return PreparedCall::Correct;
        };
        let edge = if let Some((name, task)) = command.edge() {
            let Some(edge) = self.definition.0.children.get(name) else {
                return denied(call, "child_edge_unavailable");
            };
            let Some(context) = crate::subagents::AppliedContext::apply(
                &edge.projection,
                task.to_owned(),
                &self.history,
            ) else {
                return denied(call, "child_context_invalid");
            };
            Some((edge.clone(), context))
        } else {
            None
        };
        let delegation = crate::subagents::DelegationRun {
            inline: command
                .inline()
                .then(|| {
                    crate::subagents::DelegationRun::inline_run(
                        live,
                        self.children.clone(),
                        self.boundary.handle.clone(),
                        self.child_events.0.clone(),
                        #[cfg(feature = "otel")]
                        tool,
                    )
                })
                .flatten(),
            #[cfg(feature = "otel")]
            otel_link: (!command.inline())
                .then(|| tool.and_then(crate::otel::Operation::link))
                .flatten(),
            command,
            edge,
            caller: crate::subagents::ParentCall::new(&live.identity, call.clone()),
            operator: live.subagent_operator.clone(),
            steering: self.steering.clone(),
            limits: live.configuration.limits().clone(),
        };
        if delegation.command.observing()
            && matches!(&invocation.effect.owner, EffectOwner::Tool { occurrence, .. } if occurrence.path.len() == 1)
        {
            invocation.wait_mode = crate::run::execution::WaitMode::Observation;
        }
        invocation.transferable = false;
        invocation.release_at = None;
        invocation.observe_during_cleanup = delegation.command.inline();
        invocation.materialize = Box::new(move || {
            Box::pin(async move {
                Ok(Box::new(move |context: DispatchContext| {
                    Box::pin(delegation.run(context.cancellation))
                        as owlagent_core::BoxFuture<'static, EffectEvidence>
                }) as Dispatch)
            })
        });
        prepared
    }

    #[cfg_attr(
        feature = "otel",
        expect(
            clippy::too_many_arguments,
            reason = "review is scoped to the current tool occurrence"
        )
    )]
    pub(super) async fn review_arguments(
        &mut self,
        live: &LiveRun,
        target: &Target,
        occurrence: &TargetOccurrence,
        requested: &Value,
        environment: Option<&ReviewedOperation>,
        previous_risk: Option<Risk>,
        #[cfg(feature = "otel")] tool: Option<&crate::otel::Operation>,
    ) -> Result<ReviewDecision, SafeFailure> {
        let arguments = match environment {
            Some(environment) => {
                environment.review_operands(requested, target.candidate.tool.shell_review())
            }
            None => Some((target.candidate.tool.redact)(requested)),
        };
        let risk = if let Some(arguments) = arguments {
            let request = ReviewRequest {
                target: target.identity.clone(),
                occurrence: occurrence.clone(),
                arguments,
                schema: target.candidate.tool.declaration.schema.clone(),
                task: live
                    .reviewer
                    .as_ref()
                    .and_then(|reviewer| reviewer.task.clone()),
                previous_risk,
            };
            self.assess(
                live,
                &request,
                #[cfg(feature = "otel")]
                tool,
            )
            .await?
        } else {
            None
        };
        let decision = self.definition.0.review_policy.decision(
            &target.identity,
            target.candidate.tool.declaration.review.as_ref(),
            risk,
        );
        #[cfg(feature = "otel")]
        if let Some(tool) = tool
            && risk.is_some()
        {
            use crate::otel::Decision;
            tool.decision(match decision {
                None => Decision::Allow,
                Some(ReviewAction::Ask) => Decision::Ask,
                Some(ReviewAction::Deny) => Decision::Deny,
            });
        }
        Ok(decision.map_or(ReviewDecision::Allow(risk), ReviewDecision::Stop))
    }

    #[expect(
        clippy::too_many_lines,
        reason = "keep review admission, accounting and terminal error precedence in one phase"
    )]
    async fn assess(
        &mut self,
        live: &LiveRun,
        request: &ReviewRequest,
        #[cfg(feature = "otel")] tool: Option<&crate::otel::Operation>,
    ) -> Result<Option<Risk>, SafeFailure> {
        if let Some(reviewer) = &live.code_reviewer {
            return tokio::select! {biased;
                error=super::bindings::interrupted(&live.cancellation,live.configuration.limits().deadline)=>Err(error),
                result=tokio::time::timeout(Duration::from_secs(30),reviewer.review(request))=>Ok(result.ok().and_then(Result::ok))
            };
        }
        let Some(reviewer) = &live.reviewer else {
            return Ok(None);
        };
        let Some(prepared) = reviewer.prepare(
            &live.identity.history,
            &live.model.profile,
            &live.configuration.model().id,
            request,
        ) else {
            return Ok(None);
        };
        #[cfg(feature = "otel")]
        let review = self.otel_operation(
            crate::otel::Kind::Review,
            tool.and_then(crate::otel::Operation::context),
        );
        let requirement = prepared.output().clone();
        let now = tokio::time::Instant::now().into_std();
        let review_deadline = now + reviewer.timeout.min(Duration::from_secs(30));
        let deadline = live
            .configuration
            .limits()
            .deadline
            .map_or(review_deadline, |deadline| deadline.min(review_deadline));
        let reason = NewGenerationReason::Review;
        let binding = self.generation_binding(&live.model);
        let context = measure(&prepared, &super::projection::Sidecar::new());
        let issue_base = self.issues.len();
        self.reporting.resume();
        let generation = Box::pin(self.generate(
            live,
            binding,
            reason,
            GenerationPath::NewGeneration(reason),
            prepared,
            context,
            GenerationPurpose::Review {
                occurrence: &request.occurrence,
                deadline,
            },
            #[cfg(feature = "otel")]
            review.as_ref().and_then(crate::otel::Operation::context),
        ))
        .await;
        self.report_usage(
            live,
            live.configuration.requires_usage_reporting(),
            generation.is_err(),
        )
        .await;
        check_running(&live.cancellation, live.configuration.limits().deadline)?;
        if let Some(issue) = self.issues[issue_base..]
            .iter()
            .find(|issue| issue.required)
        {
            return Err(issue.failure.clone());
        }
        if live
            .configuration
            .limits()
            .budget
            .exhausted(&self.recovery.lock().totals())
        {
            return Err(usage_limit());
        }
        let candidate = match generation {
            Ok(GenerationEnd::Complete(candidate, false))
                if candidate.finish_reason == FinishReason::Stop
                    && candidate
                        .parts
                        .iter()
                        .all(|part| matches!(part, owlagent_core::ResponsePart::Content(_))) =>
            {
                candidate
            }
            Ok(GenerationEnd::Suspended(_)) => {
                return Err(failure(
                    ErrorKind::ModelOrTransport,
                    "review_suspension_unsupported",
                    "The reviewer suspended an inline generation.",
                ));
            }
            Err(error)
                if error.code != "run_deadline_elapsed"
                    && (error.kind == ErrorKind::InputOrBinding
                        || error.kind == ErrorKind::OutputOrLimit
                        || error.code == "model_call_check_failed") =>
            {
                return Err(error);
            }
            _ => return Ok(None),
        };
        let response_bytes = candidate
            .parts
            .iter()
            .filter_map(|part| match part {
                owlagent_core::ResponsePart::Content(Content::Text(text)) => Some(text.len()),
                _ => None,
            })
            .try_fold(0_usize, usize::checked_add);
        if response_bytes.is_none_or(|bytes| bytes > 4096) {
            return Ok(None);
        }
        let draft = output::draft(
            &requirement,
            &candidate.parts,
            candidate.invalid_structured_output,
        );
        let candidate = output::candidate(&requirement, draft).ok().flatten();
        let Some(crate::composition::OutputCandidate::Json(value)) = candidate else {
            return Ok(None);
        };
        Ok(serde_json::from_value::<Assessment>(value)
            .ok()
            .filter(|result| {
                result
                    .reason
                    .as_ref()
                    .is_none_or(|reason| reason.chars().count() <= 512)
            })
            .map(|result| result.risk))
    }
}

pub(super) fn occurrence(call: &CallKey, forwarded: bool) -> TargetOccurrence {
    let mut path = vec![OccurrenceId::new(format!("call-{}", call.ordinal))];
    if forwarded {
        path.push(OccurrenceId::new("forwarded-target"));
    }
    TargetOccurrence {
        call: call.clone(),
        path,
    }
}

pub(super) fn approval_floor(target: &Target, local: bool) -> Option<ApprovalReason> {
    (target.candidate.tool.declaration.approval_required
        || (local && target.permission == PermissionMode::Ask))
        .then_some(ApprovalReason::Permission)
}

pub(super) fn target_scope(target: &Target) -> EffectTarget {
    #[cfg(feature = "mcp")]
    if let Some(registration) = target.candidate.tool.mcp() {
        return registration.scope(target.identity.clone());
    }
    EffectTarget {
        surface: target.identity.clone(),
        provider: None,
        device: None,
        generation: None,
        session: None,
    }
}

pub(super) fn passive_authority(live: &LiveRun, target: &Target, scope: &EffectTarget) -> bool {
    passive_effect(live, target, scope, &target.candidate.tool.declaration.name)
}

fn passive_effect(live: &LiveRun, target: &Target, scope: &EffectTarget, method: &str) -> bool {
    passive_grant(live, target)
        && (live.authority)(
            &live.identity,
            RunUse::Effect {
                target: scope,
                method,
                execution: None,
            },
        )
}

pub(super) fn passive_grant(live: &LiveRun, target: &Target) -> bool {
    if !live.response_guard()() {
        return false;
    }
    let candidate = &target.candidate;
    let declaration = &candidate.tool.declaration;
    declaration
        .grant
        .as_deref()
        .is_none_or(|grant| live.check_grant(&candidate.owner, grant))
}

pub(super) fn new_operation() -> OperationId {
    OperationId::new(uuid::Uuid::new_v4().to_string())
}

pub(super) fn review_environment(
    live: &LiveRun,
    target: &Target,
    arguments: &Value,
) -> Result<Option<ReviewedOperation>, SafeFailure> {
    #[cfg(feature = "codeact")]
    if let Some(runner) = target.candidate.tool.codeact_runner()
        && runner.runner == crate::capability::codeact::CodeActRunner::Program
    {
        let selector = crate::environment::Selector {
            alias: arguments
                .get("alias")
                .and_then(Value::as_str)
                .map(str::to_owned),
            path: arguments
                .get("path")
                .and_then(Value::as_str)
                .map(str::to_owned),
            ..Default::default()
        };
        let view = live
            .environment_for(&target.candidate.owner)
            .ok_or_else(|| EnvironmentError::Denied.safe())?;
        return EnvironmentCall::program(selector, runner.bound.limits.source_bytes)
            .review(view)
            .map(Some)
            .map_err(|error| error.safe());
    }
    if let Some(import) = target.candidate.tool.object_import()
        && let Some(args) = import.arguments(arguments)?
    {
        let environment = live
            .environment_for(&target.candidate.owner)
            .ok_or_else(|| EnvironmentError::Denied.safe())?;
        return EnvironmentCall::import(import.clone(), args)
            .review(environment)
            .map(Some)
            .map_err(|error| error.safe());
    }
    let action = target.candidate.tool.environment_action();
    let facet = target.candidate.tool.accessibility_facet();
    if action.is_none() && facet.is_none() {
        return Ok(None);
    }
    let environment = live
        .environment_for(&target.candidate.owner)
        .ok_or_else(|| EnvironmentError::Denied.safe())?;
    if let Some(coordinates) = target.candidate.tool.computer_coordinates() {
        #[cfg(feature = "realtime")]
        if live.realtime_fence.is_some() && live.realtime_desktop.is_none() {
            return Err(EnvironmentError::Denied.safe());
        }
        let command = if let Some(facet) = facet {
            ComputerCommand::Accessibility(facet)
        } else {
            ComputerCommand::Atomic(action.expect("registered Computer action"))
        };
        return EnvironmentCall::computer(
            command,
            arguments,
            coordinates,
            environment,
            #[cfg(feature = "realtime")]
            live.realtime_desktop.as_ref(),
        )
        .map(Some);
    }
    EnvironmentCall::decode(action.expect("ordinary Environment action"), arguments)
        .and_then(|call| call.review(environment))
        .map(Some)
        .map_err(|error| error.safe())
}

pub(super) async fn ready_environment(
    live: &LiveRun,
    environment: &mut ReviewedOperation,
) -> Result<(), SafeFailure> {
    tokio::select! {
        biased;
        error = interrupted(&live.cancellation, live.configuration.limits().deadline) => Err(error),
        result = environment.ready(&live.cancellation) => result.map_err(|error| error.safe()),
    }?;
    environment.capture_sessions().map_err(|error| error.safe())
}

pub(super) fn validate_local(
    live: &LiveRun,
    target: &Target,
    arguments: Value,
) -> Result<ValidatedInvocation, SafeFailure> {
    let tool = &target.candidate.tool;
    #[cfg(feature = "realtime")]
    if tool.is_live_overlay() {
        return super::realtime::validate_overlay(live, target, arguments);
    }
    let validate = tool
        .validator()
        .ok_or_else(crate::tools::registration::validation_failure)?;
    validate(
        arguments,
        tool.dependencies.map(|_| live.dependencies.clone()),
    )
}

pub(super) async fn plan_objects(
    live: &LiveRun,
    target: &Target,
    operation: &OperationId,
    effective: &Value,
    references: &[String],
) -> Result<ObjectPlan, SafeFailure> {
    let candidate = &target.candidate;
    let d = &candidate.tool.declaration;
    let export = candidate
        .allows_objects
        .then(|| live.object_exports.get(&candidate.owner))
        .flatten();
    let enabled = export.map_or(d.supports_object_refs, |export| {
        export
            .rules
            .allows(&d.source, &d.name, &target.identity, d.supports_object_refs)
    });
    let plan = ObjectPlan::build(
        export,
        enabled,
        &target.identity,
        operation,
        d.max_dispatch_bytes,
        effective,
        references,
    );
    tokio::select! {
        biased;
        error = interrupted(&live.cancellation, live.configuration.limits().deadline) => Err(error),
        plan = plan => plan,
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "bind the exact validated operation and its authorization evidence"
)]
#[expect(
    clippy::too_many_lines,
    reason = "bind effect evidence, authorization, dispatch and its cleanup as one owner scope"
)]
pub(super) fn bind_invocation(
    live: &LiveRun,
    target: &Target,
    outer: &ToolCallPart,
    scope: EffectTarget,
    occurrence: TargetOccurrence,
    requested: &Value,
    validated: ValidatedInvocation,
    risk: Option<Risk>,
    operation: OperationId,
    plan: ObjectPlan,
    approval: Option<super::deferred::AcceptedApproval>,
    environment: Option<ReviewedOperation>,
    inline: bool,
) -> PreparedCall {
    let candidate = &target.candidate;
    let d = &candidate.tool.declaration;
    let call = &outer.key;
    let operands = match &environment {
        Some(environment) => environment.effect_operands(),
        None => validated.effective,
    };
    let effect = EffectFrontier {
        owner: EffectOwner::Tool {
            occurrence,
            execution: None,
        },
        target: environment.as_ref().map_or(scope, |environment| {
            environment.target(target.identity.clone())
        }),
        method: environment
            .as_ref()
            .and_then(ReviewedOperation::accessibility_action)
            .map_or_else(|| d.name.clone(), |action| action.name().to_owned()),
        operands: Arc::new(operands),
        proposal: Arc::new(json!({ "outer": outer, "requested": requested })),
        decision: Arc::new(
            json!({ "owner": candidate.owner.as_str(), "grant": d.grant, "permission": target.permission, "risk": risk, "objects": plan.evidence(),
                "decision_ref": approval.as_ref().map(super::deferred::AcceptedApproval::decision_ref) }),
        ),
        operation,
    };
    let object_check = plan.dispatch_check().map(Arc::new);
    let authorize_objects = object_check
        .clone()
        .map(|check| Box::new(move || check()) as DispatchCheck);
    let call = call.clone();
    let environment_authority = live.authority.clone();
    let environment_caller = live.identity.clone();
    let authorize = Arc::new(grant_guard(live, target, approval));
    #[cfg(feature = "mcp")]
    let mcp = candidate.tool.mcp().cloned();
    #[cfg(feature = "mcp")]
    let mcp_supervised = mcp.is_some();
    #[cfg(feature = "mcp")]
    let mcp_journal = live
        .execution
        .runtime
        .as_ref()
        .and_then(|runtime| runtime.mcp_supervision());
    let transferable = d.transferable;
    #[cfg(feature = "mcp")]
    let transferable = transferable && (!mcp_supervised || mcp_journal.is_some());
    let release_at = d
        .release_after
        .filter(|_| !d.required && !inline)
        .and_then(|wait| tokio::time::Instant::now().into_std().checked_add(wait));
    let reserve_runtime = transferable
        && release_at.is_some()
        && d.ordering != crate::tools::OrderingPolicy::Control
        && live.execution.runtime.is_some();
    let environment = match environment {
        Some(environment) => match environment.invocation(reserve_runtime) {
            Ok(invocation) => Some((environment, invocation)),
            Err(error) => return PreparedCall::Reply(failed_error(&call, error.safe())),
        },
        None => None,
    };
    let cleanup = environment
        .as_ref()
        .map(|(_, invocation)| invocation.clone());
    let computer_mutation = environment
        .as_ref()
        .is_some_and(|(operation, _)| operation.is_computer_mutation());
    #[cfg(feature = "realtime")]
    let input_queue = environment
        .as_ref()
        .and_then(|(operation, _)| operation.computer_input_queue());
    #[cfg(not(feature = "realtime"))]
    let input_queue = None;
    let current_authorization = authorize.clone();
    let environment_check = environment
        .as_ref()
        .filter(|_| !computer_mutation)
        .map(|(environment, invocation)| environment.dispatch_check(invocation.clone()));
    #[cfg(feature = "browser")]
    let browser_wait = validated
        .browser
        .as_ref()
        .map(|browser| browser.wait.clone());
    #[cfg(feature = "browser")]
    let max_result_bytes = d.max_result_bytes;
    #[cfg(feature = "browser")]
    let browser_arguments = validated.browser.as_ref().map(|_| effect.operands.clone());
    #[cfg(feature = "mcp")]
    let (mcp_commit, mcp_release) = if mcp_supervised && reserve_runtime {
        let (sender, receiver) = tokio::sync::watch::channel(false);
        (Some(sender), Some(receiver))
    } else {
        (None, None)
    };
    let materialize = Box::new(move || {
        Box::pin(async move {
            let encoded = plan.materialize().await?;
            if let Some((environment, invocation)) = environment {
                let dispatch: Dispatch = Box::new(
                    move |DispatchContext {
                              effect,
                              cancellation,
                              desktop,
                              ..
                          }| {
                        // Pin (or recheck a reserved shell) synchronously at the send boundary.
                        let completion = invocation.dispatch(
                            environment,
                            effect.owner.execution().is_some(),
                            cancellation,
                            effect.operation.clone(),
                            desktop,
                            move || {
                                current_authorization()
                                    && environment_authority(
                                        &environment_caller,
                                        effect.as_run_use(),
                                    )
                            },
                        );
                        Box::pin(async move {
                            result(call, completion.await, &encoded, computer_mutation)
                        })
                    },
                );
                return Ok(dispatch);
            }
            #[cfg(feature = "browser")]
            if let Some((browser, arguments)) = validated.browser.zip(browser_arguments) {
                return Ok(Box::new(
                    move |DispatchContext {
                              effect,
                              cancellation,
                              browser: begin,
                              ..
                          }| {
                        let authorize = Arc::new(move || {
                            current_authorization()
                                && environment_authority(&environment_caller, effect.as_run_use())
                        });
                        Box::pin(async move {
                            result(
                                call,
                                ToolResult::Browser(
                                    browser
                                        .invoke(
                                            &arguments,
                                            cancellation,
                                            authorize,
                                            begin.expect("browser effect activation"),
                                        )
                                        .await,
                                    max_result_bytes,
                                ),
                                &encoded,
                                false,
                            )
                        })
                            as owlagent_core::BoxFuture<'static, EffectEvidence>
                    },
                ) as Dispatch);
            }
            #[cfg(feature = "mcp")]
            if let Some(mcp) = mcp {
                let dispatch: Dispatch =
                    Box::new(move |DispatchContext { effect, lease, .. }| {
                        let association = crate::mcp::TaskAssociation {
                            admission: crate::tools::AdmissionKey {
                                scope: environment_caller.history.clone(),
                                owner: effect.owner.admission_owner(),
                            },
                            execution: lease.execution().cloned(),
                            operation: effect.operation.clone(),
                        };
                        let journal = association
                            .execution
                            .is_some()
                            .then_some(mcp_journal)
                            .flatten();
                        let mut arguments = (*effect.operands).clone();
                        if let Err(error) = encoded.replace(&mut arguments, |value, visit| {
                            mcp.visit_objects(value, visit);
                        }) {
                            return Box::pin(async move {
                                EffectEvidence {
                                    disposition: EffectDisposition::NotDispatched,
                                    reply: Some(Arc::new(failed_error(&call, error))),
                                }
                            });
                        }
                        Box::pin(async move {
                            let check = || {
                                current_authorization()
                                    && object_check.as_ref().is_none_or(|check| check())
                                    && environment_authority(
                                        &environment_caller,
                                        effect.as_run_use(),
                                    )
                            };
                            let scope = crate::mcp::CallScope {
                                association,
                                lease,
                                journal,
                                release: mcp_commit,
                            };
                            mcp.invoke(scope, call, arguments, &check, &|value| {
                                encoded.permits_disclosure(value)
                            })
                            .await
                        })
                    });
                return Ok(dispatch);
            }
            let bind = validated
                .bind
                .ok_or_else(crate::tools::registration::validation_failure)?;
            let execute = bind(&encoded)?;
            Ok(Box::new(
                move |DispatchContext {
                          effect,
                          cancellation,
                          deadline,
                          ..
                      }| {
                    let EffectOwner::Tool { occurrence, .. } = &effect.owner else {
                        unreachable!("local tool dispatch has a tool owner");
                    };
                    let context = crate::tools::ToolCallContext {
                        operation_id: effect.operation.clone(),
                        occurrence: occurrence.clone(),
                        cancellation,
                        deadline,
                    };
                    Box::pin(async move { result(call, execute(context).await, &encoded, false) })
                        as owlagent_core::BoxFuture<'static, EffectEvidence>
                },
            ) as Dispatch)
        }) as owlagent_core::BoxFuture<'static, Result<Dispatch, SafeFailure>>
    });
    let supervision = if computer_mutation {
        EffectSupervision::ComputerMutation(input_queue)
    } else {
        EffectSupervision::Ordinary
    };
    #[cfg(feature = "mcp")]
    let supervision = if mcp_supervised {
        EffectSupervision::Mcp
    } else {
        supervision
    };
    PreparedCall::Invoke(Box::new(PreparedInvocation {
        supervision,
        effect,
        #[cfg(feature = "browser")]
        browser_wait,
        ordering: d.ordering,
        transferable: transferable && !inline,
        wait_mode: crate::run::execution::WaitMode::Owner,
        release_at,
        enclosing: None,
        authorize: Box::new(move || {
            authorize() && environment_check.as_ref().is_none_or(|check| check())
        }),
        authorize_objects,
        materialize,
        observe_during_cleanup: cleanup.is_some(),
        #[cfg(feature = "mcp")]
        mcp_release,
        cleanup: Box::new(|| {
            Box::pin(async move {
                match cleanup {
                    Some(invocation) => invocation.cleanup().await,
                    None => true,
                }
            })
        }),
    }))
}

pub(super) enum ReviewDecision {
    Allow(Option<Risk>),
    Stop(ReviewAction),
}

impl ReviewDecision {
    fn apply(
        self,
        can_ask: bool,
        risk: &mut Option<Risk>,
        approval: &mut Option<ApprovalReason>,
    ) -> Result<(), ReviewAction> {
        match self {
            Self::Allow(value) => *risk = value,
            Self::Stop(ReviewAction::Ask) if can_ask => *approval = Some(ApprovalReason::Review),
            Self::Stop(action) => return Err(action),
        }
        Ok(())
    }
}

pub(super) fn grant_guard(
    live: &LiveRun,
    target: &Target,
    approval: Option<AcceptedApproval>,
) -> impl Fn() -> bool + use<> {
    let current = live.response_guard();
    let authority = live.authority.clone();
    let identity = live.identity.clone();
    let owner = target.candidate.owner.clone();
    let grant = target.candidate.tool.declaration.grant.clone();
    move || {
        current()
            && approval.as_ref().is_none_or(AcceptedApproval::current)
            && grant.as_deref().is_none_or(|grant| {
                authority(
                    &identity,
                    RunUse::Grant {
                        owner: &owner,
                        grant,
                    },
                )
            })
    }
}

fn review_denied(call: &CallKey, action: ReviewAction) -> PreparedCall {
    denied(
        call,
        match action {
            ReviewAction::Deny => "tool_review_denied",
            ReviewAction::Ask => "approval_unsupported",
        },
    )
}

pub(super) fn denied(call: &CallKey, reason: &str) -> PreparedCall {
    PreparedCall::Reply(returned(
        call.clone(),
        CallDisposition::Denied {
            reason: reason.into(),
        },
    ))
}

pub(super) fn failed(call: &CallKey, code: &str) -> CallReply {
    failed_error(
        call,
        failure(
            ErrorKind::ToolOrExecution,
            code,
            "The tool cannot execute under the current Run contract.",
        ),
    )
}

pub(super) fn failed_error(call: &CallKey, mut error: SafeFailure) -> CallReply {
    error.effect = Some(EffectDisposition::NotDispatched);
    returned(call.clone(), CallDisposition::Failed(error))
}

fn result_annotations(result: &ToolResult) -> BTreeMap<String, Value> {
    match result {
        ToolResult::Succeeded(Ok(content)) if matches!(content.as_slice(), [Content::Structured { role, .. }] if role == "owlagent.skill") => {
            BTreeMap::from([("owlagent.cold_start".into(), Value::from("preserve"))])
        }
        #[cfg(feature = "browser")]
        ToolResult::Browser(output, _) => super::media::browser_geometry(output),
        _ => BTreeMap::new(),
    }
}

fn result(
    call: CallKey,
    result: ToolResult,
    encoded: &EncodedObjects,
    desktop_owner: bool,
) -> EffectEvidence {
    let succeeded = EffectDisposition::Terminal {
        outcome: TerminalEffectOutcome::Succeeded,
    };
    let mut annotations = result_annotations(&result);
    let (effect, mut disposition, content) = match result {
        #[cfg(feature = "browser")]
        ToolResult::Browser(output, max_result_bytes) => {
            use crate::browser::Dispatch;
            let reason = output.value["reason"].as_str().map(str::to_owned);
            let effect = match (output.dispatch, reason.is_some()) {
                (Dispatch::NotDispatched, true) => EffectDisposition::NotDispatched,
                (Dispatch::Unknown, _) => EffectDisposition::UnknownEffect,
                (Dispatch::Dispatched, true) => EffectDisposition::Terminal {
                    outcome: TerminalEffectOutcome::Failed,
                },
                (Dispatch::NotDispatched | Dispatch::Dispatched, false) => succeeded,
            };
            let disposition = if effect == succeeded {
                CallDisposition::Returned
            } else {
                CallDisposition::Failed(failure(
                    ErrorKind::ToolOrExecution,
                    reason.as_deref().unwrap_or("browser_local_observation"),
                    "See the browser operation evidence.",
                ))
            };
            if let Some(content) =
                crate::capability::browser::project_output(output, max_result_bytes)
                && encoded.permits_disclosure(&content)
            {
                (effect, disposition, content)
            } else {
                (
                    effect,
                    CallDisposition::Failed(disclosure_failed()),
                    Vec::new(),
                )
            }
        }
        ToolResult::Memory(result) => memory_result(result, encoded, &mut annotations, succeeded),
        ToolResult::Succeeded(Ok(content)) if encoded.permits_disclosure(&content) => {
            (succeeded, CallDisposition::Returned, content)
        }
        ToolResult::Succeeded(Ok(_)) => (
            succeeded,
            CallDisposition::Failed(disclosure_failed()),
            Vec::new(),
        ),
        ToolResult::Succeeded(Err(error)) => {
            (succeeded, CallDisposition::Failed(error), Vec::new())
        }
        ToolResult::Partial(error, content) => (
            match error.effect {
                Some(effect @ EffectDisposition::Terminal { .. }) => effect,
                _ => EffectDisposition::Terminal {
                    outcome: TerminalEffectOutcome::Failed,
                },
            },
            CallDisposition::Failed(error),
            if encoded.permits_disclosure(&content) {
                content
            } else {
                Vec::new()
            },
        ),
        ToolResult::Failed(error) => match error.effect {
            Some(EffectDisposition::Dispatched | EffectDisposition::UnknownEffect)
                if !desktop_owner || error.code != crate::environment::INPUT_FROZEN =>
            {
                return EffectEvidence::operation(EffectDisposition::UnknownEffect);
            }
            _ => (
                error.effect.unwrap_or(EffectDisposition::Terminal {
                    outcome: TerminalEffectOutcome::Failed,
                }),
                CallDisposition::Failed(error),
                Vec::new(),
            ),
        },
    };
    if let CallDisposition::Failed(error) = &mut disposition {
        if !encoded.permits_disclosure(error) {
            *error = disclosure_failed();
        }
        error.effect = Some(effect);
    }
    EffectEvidence {
        disposition: effect,
        reply: Some(Arc::new(CallReply::Return(ToolReturnPart {
            call,
            disposition,
            content,
            annotations,
        }))),
    }
}

fn memory_result(
    result: crate::capability::memory::MemoryResult,
    encoded: &EncodedObjects,
    annotations: &mut BTreeMap<String, Value>,
    succeeded: EffectDisposition,
) -> (EffectDisposition, CallDisposition, Vec<Content>) {
    let allowed = encoded.permits_disclosure(&result.content);
    if let Some(evidence) = result
        .evidence
        .filter(|evidence| evidence.own_write || allowed)
    {
        annotations.insert(
            crate::capability::memory::EVIDENCE.into(),
            serde_json::to_value(evidence).expect("serializable memory evidence"),
        );
    }
    let effect = result
        .error
        .as_ref()
        .and_then(|error| error.effect)
        .unwrap_or(succeeded);
    let (mut error, mut content) = if allowed {
        (result.error, result.content)
    } else {
        (Some(disclosure_failed()), Vec::new())
    };
    if let Some(error) = &mut error {
        if !encoded.permits_disclosure(error) {
            *error = disclosure_failed();
        }
        // Some provider protocols carry only the tool-result payload, not its disposition.
        if let [
            Content::Structured {
                value: Value::Object(fields),
                ..
            },
        ] = content.as_mut_slice()
        {
            fields.insert("code".into(), Value::String(error.code.clone()));
            fields.insert("failed".into(), Value::Bool(true));
        } else {
            content = crate::capability::memory::content(
                serde_json::json!({"code": error.code, "failed": true}),
            );
        }
    }
    (
        effect,
        error.map_or(CallDisposition::Returned, CallDisposition::Failed),
        content,
    )
}

fn disclosure_failed() -> SafeFailure {
    failure(
        ErrorKind::ToolOrExecution,
        "tool_result_projection_failed",
        "The execution result could not be disclosed.",
    )
}

pub(super) fn json_arguments(arguments: Option<&CallArguments>) -> Option<Value> {
    match arguments {
        None => Some(Value::Object(serde_json::Map::new())),
        Some(CallArguments::Json(value @ Value::Object(_))) => Some(value.clone()),
        _ => None,
    }
}
