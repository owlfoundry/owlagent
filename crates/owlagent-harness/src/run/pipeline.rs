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
    driver::RunDriver,
    execution::{Dispatch, DispatchCheck, PreparedInvocation, returned},
    generation::{GenerationEnd, GenerationPurpose, usage_limit},
    output,
};
use crate::{
    checkpoint::EffectFrontier,
    failure,
    tools::{
        Assessment, EffectEvidence, EffectOwner, EffectTarget, PermissionMode, ReviewAction,
        ReviewRequest, Risk,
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
}

impl RunDriver {
    pub(super) async fn prepare_call(
        &mut self,
        live: &LiveRun,
        target: &Target,
        outer: &ToolCallPart,
        requested: Option<Value>,
        forwarded: bool,
    ) -> Result<PreparedCall, SafeFailure> {
        let candidate = &target.candidate;
        let d = &candidate.tool.declaration;
        let call = &outer.key;
        let scope = EffectTarget {
            surface: target.identity.clone(),
            provider: None,
            device: None,
            generation: None,
            session: None,
        };
        let passive = || {
            d.grant
                .as_deref()
                .is_none_or(|grant| live.check_grant(&candidate.owner, grant))
                && (live.authority)(
                    &live.identity,
                    RunUse::Effect {
                        target: &scope,
                        method: &d.name,
                        execution: None,
                    },
                )
        };
        if target.permission == PermissionMode::Deny || !passive() {
            return Ok(denied(call, "tool_permission_denied"));
        }
        if target.permission == PermissionMode::Ask {
            return Ok(denied(call, "approval_unsupported"));
        }
        let Some(requested @ Value::Object(_)) = requested else {
            return Ok(PreparedCall::Correct);
        };
        let Some(validate) = &candidate.tool.validate else {
            return Ok(PreparedCall::Reply(failed(
                call,
                "deferred_tool_unsupported",
            )));
        };
        let mut occurrence = TargetOccurrence {
            call: call.clone(),
            path: vec![OccurrenceId::new(format!("call-{}", call.ordinal))],
        };
        if forwarded {
            occurrence.path.push(OccurrenceId::new("forwarded-target"));
        }
        let mut risk = None;
        if target.permission == PermissionMode::Review {
            match self
                .review_arguments(live, target, &occurrence, &requested, None)
                .await?
            {
                ReviewDecision::Allow(value) => risk = value,
                ReviewDecision::Stop(action) => return Ok(review_denied(call, action)),
            }
        }
        // The only call to the local schema/typed decoder. `bind` carries that instance of A.
        let Ok(validated) = validate(
            requested.clone(),
            candidate
                .tool
                .dependencies
                .map(|_| live.dependencies.clone()),
        ) else {
            return Ok(PreparedCall::Correct);
        };
        if !covered(&requested, &validated.effective) {
            if !passive() {
                return Ok(denied(call, "tool_permission_denied"));
            }
            if target.permission == PermissionMode::Review {
                match self
                    .review_arguments(live, target, &occurrence, &validated.effective, risk)
                    .await?
                {
                    ReviewDecision::Allow(value) => risk = value,
                    ReviewDecision::Stop(action) => return Ok(review_denied(call, action)),
                }
            }
        }
        bind_invocation(
            live, target, outer, scope, occurrence, requested, validated, risk,
        )
        .await
    }

    async fn review_arguments(
        &mut self,
        live: &LiveRun,
        target: &Target,
        occurrence: &TargetOccurrence,
        requested: &Value,
        previous_risk: Option<Risk>,
    ) -> Result<ReviewDecision, SafeFailure> {
        let request = ReviewRequest {
            target: target.identity.clone(),
            occurrence: occurrence.clone(),
            arguments: (target.candidate.tool.redact)(requested),
            schema: target.candidate.tool.declaration.schema.clone(),
            task: live
                .reviewer
                .as_ref()
                .and_then(|reviewer| reviewer.task.clone()),
            previous_risk,
        };
        let risk = self.assess(live, &request).await?;
        Ok(self
            .definition
            .0
            .review_policy
            .decision(&target.identity, risk)
            .map_or(ReviewDecision::Allow(risk), ReviewDecision::Stop))
    }

    #[expect(
        clippy::too_many_lines,
        reason = "keep review admission, accounting and terminal error precedence in one phase"
    )]
    async fn assess(
        &mut self,
        live: &LiveRun,
        request: &ReviewRequest,
    ) -> Result<Option<Risk>, SafeFailure> {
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
        let requirement = prepared.output().clone();
        let now = tokio::time::Instant::now().into_std();
        let review_deadline = now + reviewer.timeout.min(Duration::from_secs(30));
        let deadline = live
            .configuration
            .limits()
            .deadline
            .map_or(review_deadline, |deadline| deadline.min(review_deadline));
        let reason = NewGenerationReason::Review;
        let binding = self.generation_binding(live);
        let context = measure(&prepared);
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
        ))
        .await;
        self.report_usage(
            &live.reporters,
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
            .exhausted(self.recovery.lock().totals())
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
        let candidate = output::candidate(&requirement, &candidate.parts)
            .ok()
            .flatten();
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

#[expect(
    clippy::too_many_arguments,
    reason = "freeze the validated operands and their original authorization lineage"
)]
async fn bind_invocation(
    live: &LiveRun,
    target: &Target,
    outer: &ToolCallPart,
    scope: EffectTarget,
    occurrence: TargetOccurrence,
    requested: Value,
    validated: ValidatedInvocation,
    risk: Option<Risk>,
) -> Result<PreparedCall, SafeFailure> {
    let candidate = &target.candidate;
    let d = &candidate.tool.declaration;
    let call = &outer.key;
    let export = candidate
        .allows_objects
        .then(|| live.object_exports.get(&candidate.owner))
        .flatten();
    let enabled = export.map_or(d.supports_object_refs, |export| {
        export
            .rules
            .allows(&d.source, &d.name, &target.identity, d.supports_object_refs)
    });
    let operation = OperationId::new(uuid::Uuid::new_v4().to_string());
    let plan = ObjectPlan::build(
        export,
        enabled,
        &target.identity,
        &operation,
        d.max_dispatch_bytes,
        &validated.effective,
        &validated.references,
    );
    let plan = tokio::select! {
        biased;
        error = interrupted(&live.cancellation, live.configuration.limits().deadline) => return Err(error),
        plan = plan => match plan {
            Ok(plan) => plan,
            Err(error) => return Ok(PreparedCall::Reply(failed_error(call, error))),
        },
    };
    let effect = EffectFrontier {
        owner: EffectOwner::Tool {
            occurrence,
            execution: None,
        },
        target: scope,
        method: d.name.clone(),
        operands: Arc::new(validated.effective),
        proposal: Arc::new(json!({ "outer": outer, "requested": requested })),
        decision: Arc::new(
            json!({ "owner": candidate.owner.as_str(), "grant": d.grant, "permission": match target.permission { PermissionMode::Review => "review", _ => "allow" }, "risk": risk, "objects": plan.evidence() }),
        ),
        operation,
    };
    let authorize_objects = plan
        .dispatch_check()
        .map(|check| Box::new(check) as DispatchCheck);
    let call = call.clone();
    let materialize = Box::new(move || {
        Box::pin(async move {
            let encoded = plan.materialize().await?;
            let execute = (validated.bind)(&encoded)?;
            Ok(Box::new(move |_, cancellation| {
                Box::pin(async move { result(call, execute(cancellation).await, &encoded) })
                    as owlagent_model::ModelFuture<'static, EffectEvidence>
            }) as Dispatch)
        }) as owlagent_model::ModelFuture<'static, Result<Dispatch, SafeFailure>>
    });
    let grant = d.grant.clone();
    let owner = candidate.owner.clone();
    let authority = live.authority.clone();
    let identity = live.identity.clone();
    let authorize = Box::new(move || {
        grant.as_deref().is_none_or(|grant| {
            authority(
                &identity,
                RunUse::Grant {
                    owner: &owner,
                    grant,
                },
            )
        })
    });
    let release_at = d
        .release_after
        .filter(|_| !d.required)
        .and_then(|wait| tokio::time::Instant::now().into_std().checked_add(wait));
    Ok(PreparedCall::Invoke(Box::new(PreparedInvocation {
        effect,
        ordering: d.ordering,
        transferable: d.transferable,
        release_at,
        enclosing: None,
        authorize,
        authorize_objects,
        materialize,
        cleanup: Box::new(|| Box::pin(async {})),
    })))
}

enum ReviewDecision {
    Allow(Option<Risk>),
    Stop(ReviewAction),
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

fn denied(call: &CallKey, reason: &str) -> PreparedCall {
    PreparedCall::Reply(returned(
        call.clone(),
        CallDisposition::Denied {
            reason: reason.into(),
        },
    ))
}

fn failed(call: &CallKey, code: &str) -> CallReply {
    failed_error(
        call,
        failure(
            ErrorKind::ToolOrExecution,
            code,
            "The tool cannot execute under the current Run contract.",
        ),
    )
}

fn failed_error(call: &CallKey, mut error: SafeFailure) -> CallReply {
    error.effect = Some(EffectDisposition::NotDispatched);
    returned(call.clone(), CallDisposition::Failed(error))
}

fn result(call: CallKey, result: ToolResult, encoded: &EncodedObjects) -> EffectEvidence {
    let succeeded = EffectDisposition::Terminal {
        outcome: TerminalEffectOutcome::Succeeded,
    };
    let (effect, mut disposition, content) = match result {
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
        ToolResult::Failed(error) => match error.effect {
            Some(EffectDisposition::Dispatched | EffectDisposition::UnknownEffect) => {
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
            annotations: BTreeMap::new(),
        }))),
    }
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
