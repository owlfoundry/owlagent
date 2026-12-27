use std::{sync::Arc, time::Duration};

use owlagent_core::{
    CallDisposition, CallReply, Content, CutId, EffectDisposition, ExecutionId, SafeFailure,
    TerminalEffectOutcome, ToolReturnPart,
};
use owlagent_model::{CancellationToken, GenerationAdmission};
use owlagent_storage::state::StateBlobStore;
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::sync::mpsc;

use crate::{
    capability::{Capability, CapabilityId},
    environment::Environment,
    run::{RunConfiguration, bindings::LiveRun},
    steering::{AdmissionOwner, HandoffMode},
    tools::{EffectEvidence, EffectGate, ToolDeclaration, Toolset},
    usage::Reporters,
};

use super::{
    AdmissionKey, AdmissionOperation, AdmissionOutcome, AppliedContext, ChildEdge, ChildEvent,
    Children, Delegate, ExecutionStatus, Info, Operator, ParentCall, PlanLimits, Predecessor,
    Query, Resume, Steering, SubagentPlan, SubagentWaitMode, WaitRequest,
    inline::{InlineRun, child_error, unknown_child_effect},
};

pub(crate) const ID: &str = "owlagent.subagents";
const MAX_REPLY: usize = 32 * 1024;

pub(crate) struct DelegationCapability(CapabilityId);

impl Default for DelegationCapability {
    fn default() -> Self {
        Self(CapabilityId::new(ID))
    }
}

impl Capability for DelegationCapability {
    fn id(&self) -> &CapabilityId {
        &self.0
    }

    fn bind(
        self: std::sync::Arc<Self>,
        _: crate::run::BindContext<'_>,
    ) -> Result<crate::capability::Binding, owlagent_core::SafeFailure> {
        Ok(crate::capability::Binding::default().with_hooks(self))
    }
}
impl crate::capability::BoundCapability for DelegationCapability {
    fn wraps(&self, _: crate::capability::HookPhase) -> bool {
        false
    }
    fn toolsets(self: std::sync::Arc<Self>) -> Vec<std::sync::Arc<dyn crate::tools::BoundToolset>> {
        vec![self]
    }
}
impl crate::tools::BoundToolset for DelegationCapability {
    fn id(&self) -> &'static str {
        "DelegationCapability"
    }
    fn prepare<'a>(
        &'a self,
        context: crate::capability::RunView<'a>,
    ) -> crate::capability::HookFuture<'a, crate::tools::Toolset> {
        let (inline, host) = context.subagent_support();
        let mut set = Toolset::default();
        let text = json!({"type":"string","minLength":1,"maxLength":16384});
        let selector = json!({"type":"string","minLength":1,"maxLength":256});
        let name = json!({"type":"string","minLength":1,"maxLength":64});
        if inline {
            set = tool(
                set,
                "delegate",
                "Run a declared inline child and return its bounded result.",
                &json!({"name":name,"task":text}),
                &["name", "task"],
            );
            set = tool(
                set,
                "resume_subagent",
                "Advance an inline child from the exact returned reference.",
                &json!({"name":name,"task":text,"reference":selector}),
                &["name", "task", "reference"],
            );
        }
        if host {
            set = tool(
                set,
                "delegate_async",
                "Ask the Host to admit an independent child. Acceptance is not completion.",
                &json!({"name":name,"task":text}),
                &["name", "task"],
            );
            set = tool(
                set,
                "resume_subagent_async",
                "Ask the Host to admit a linked execution from its exact retained cut.",
                &json!({"name":name,"task":text,"execution":selector,"cut":selector}),
                &["name", "task", "execution", "cut"],
            );
            set = tool(
                set,
                "subagent_info",
                "Read one authorized child execution or a bounded page of child executions.",
                &json!({"execution":selector,"cursor":selector,"limit":{"type":"integer","minimum":1,"maximum":50},"status":{"enum":["accepted","running","waiting","completed","failed","cancelled","lost"]}}),
                &[],
            );
            set = tool(
                set,
                "subagent_wait",
                "Observe up to sixteen children until any or all settle, or until the wait budget expires.",
                &json!({"executions":{"type":"array","items":selector,"minItems":1,"maxItems":16,"uniqueItems":true},"mode":{"enum":["any","all"]},"timeout_ms":{"type":"integer","minimum":1,"maximum":60000}}),
                &["executions", "timeout_ms"],
            );
            set = tool(
                set,
                "subagent_steer",
                "Offer new input to an independent child.",
                &json!({"execution":selector,"text":text,"mode":{"enum":["queued","best_effort_preempt","strict_preempt"]}}),
                &["execution", "text"],
            );
            set = tool(
                set,
                "subagent_cancel",
                "Request cancellation of an independent child. ACK is not terminal.",
                &json!({"execution":selector}),
                &["execution"],
            );
        }
        Box::pin(async move { Ok(set) })
    }
}

fn tool(
    set: Toolset,
    name: &str,
    description: &str,
    properties: &Value,
    required: &[&str],
) -> Toolset {
    let mut declaration = ToolDeclaration::new(
        name,
        json!({"type":"object","properties":properties,"required":required,"additionalProperties":false}),
    );
    declaration.version = "1".into();
    declaration.description = Some(description.into());
    declaration.max_result_bytes = MAX_REPLY;
    let name = name.to_owned();
    set.raw_standalone(
        declaration,
        move |value: Value| {
            Command::parse(&name, value.clone())
                .map(|_| value)
                .ok_or_else(crate::tools::registration::validation_failure)
        },
        None,
        |_: Value, _| Box::pin(async { Err::<Value, _>(child_error("child_dispatch_unbound")) }),
        |_| Ok(Vec::new()),
    )
}

#[derive(Deserialize)]
#[serde(tag = "command", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum Command {
    Delegate {
        name: String,
        task: String,
    },
    ResumeSubagent {
        name: String,
        task: String,
        reference: String,
    },
    DelegateAsync {
        name: String,
        task: String,
    },
    ResumeSubagentAsync {
        name: String,
        task: String,
        execution: ExecutionId,
        cut: CutId,
    },
    SubagentInfo {
        execution: Option<ExecutionId>,
        cursor: Option<String>,
        limit: Option<usize>,
        status: Option<ExecutionStatus>,
    },
    SubagentWait {
        executions: Vec<ExecutionId>,
        #[serde(default)]
        mode: SubagentWaitMode,
        timeout_ms: u64,
    },
    SubagentSteer {
        execution: ExecutionId,
        text: String,
        #[serde(default)]
        mode: HandoffMode,
    },
    SubagentCancel {
        execution: ExecutionId,
    },
}

impl Command {
    pub(crate) fn parse(name: &str, mut value: Value) -> Option<Self> {
        crate::json_size::compact_bytes(&value, 20 * 1024)?;
        if value
            .as_object_mut()?
            .insert("command".into(), json!(name))
            .is_some()
        {
            return None;
        }
        let command: Self = serde_json::from_value(value).ok()?;
        let valid_id =
            |id: &str| !id.is_empty() && id.len() <= 256 && !id.chars().any(char::is_control);
        let valid = match &command {
            Self::ResumeSubagent { reference, .. } => valid_id(reference),
            Self::ResumeSubagentAsync { execution, cut, .. } => {
                valid_id(execution.as_str()) && valid_id(cut.as_str())
            }
            Self::SubagentCancel { execution } => valid_id(execution.as_str()),
            Self::SubagentInfo {
                execution,
                cursor,
                limit,
                status,
            } => match execution {
                Some(execution) => {
                    valid_id(execution.as_str())
                        && cursor.is_none()
                        && limit.is_none()
                        && status.is_none()
                }
                None => {
                    cursor.as_deref().is_none_or(valid_id)
                        && limit.is_none_or(|limit| (1..=50).contains(&limit))
                }
            },
            Self::SubagentWait {
                executions,
                timeout_ms,
                ..
            } => {
                (1..=16).contains(&executions.len())
                    && (1..=60_000).contains(timeout_ms)
                    && executions.iter().all(|id| valid_id(id.as_str()))
                    && executions
                        .iter()
                        .collect::<std::collections::BTreeSet<_>>()
                        .len()
                        == executions.len()
            }
            Self::SubagentSteer {
                execution, text, ..
            } => {
                valid_id(execution.as_str())
                    && !text.is_empty()
                    && text.len() <= super::MAX_TASK_BYTES
            }
            _ => true,
        };
        valid.then_some(command)
    }

    pub(crate) fn edge(&self) -> Option<(&str, &str)> {
        match self {
            Self::Delegate { name, task }
            | Self::ResumeSubagent { name, task, .. }
            | Self::DelegateAsync { name, task }
            | Self::ResumeSubagentAsync { name, task, .. } => Some((name, task)),
            _ => None,
        }
    }

    pub(crate) fn observing(&self) -> bool {
        matches!(self, Self::SubagentWait { .. })
    }
    pub(crate) fn inline(&self) -> bool {
        matches!(self, Self::Delegate { .. } | Self::ResumeSubagent { .. })
    }
}

pub(crate) struct InlineParent {
    pub(crate) configuration: RunConfiguration,
    pub(crate) reporters: Reporters,
    pub(crate) generation: Option<Arc<dyn GenerationAdmission>>,
    pub(crate) effect_gate: Option<Arc<dyn EffectGate>>,
    pub(crate) checkpoint_store: Option<Arc<dyn StateBlobStore>>,
    pub(crate) environment: Option<Environment>,
    #[cfg(feature = "browser")]
    pub(crate) browsers: Option<Arc<crate::browser::BrowserCatalog>>,
}

pub(crate) struct DelegationRun {
    pub(crate) command: Command,
    #[cfg(feature = "otel")]
    pub(crate) otel_link: Option<opentelemetry::trace::SpanContext>,
    pub(crate) caller: ParentCall,
    pub(crate) edge: Option<(ChildEdge, AppliedContext)>,
    pub(crate) inline: Option<InlineRun>,
    pub(crate) operator: Option<Operator>,
    pub(crate) steering: Arc<AdmissionOwner>,
    pub(crate) limits: crate::run::RunLimits,
}

impl DelegationRun {
    pub(crate) fn inline_run(
        live: &LiveRun,
        children: Children,
        checkpoint: crate::checkpoint::CheckpointHandle,
        events: mpsc::Sender<ChildEvent>,
        #[cfg(feature = "otel")] tool: Option<&crate::otel::Operation>,
    ) -> Option<InlineRun> {
        Some(InlineRun {
            host: live.inline_host.clone()?,
            children,
            checkpoint,
            events,
            #[cfg(feature = "otel")]
            otel: tool.filter(|tool| tool.context().is_some()).map(|tool| {
                super::inline::InlineTrace {
                    parent: tool.span_context(),
                    ceiling: tool.ceiling(),
                    session_id: tool.session_id.clone(),
                    user_id: tool.user_id.clone(),
                }
            }),
            live: InlineParent {
                configuration: live.configuration.clone(),
                reporters: live.reporters.clone(),
                generation: live.generation_admission.clone(),
                effect_gate: live.execution.gate.clone(),
                checkpoint_store: live.checkpoint.store.clone(),
                environment: live
                    .environment
                    .as_ref()
                    .map(crate::environment::EnvironmentOwner::view)
                    .or_else(|| live.borrowed_environment.clone()),
                #[cfg(feature = "browser")]
                browsers: live.browsers.clone(),
            },
        })
    }

    pub(crate) async fn run(self, cancel: CancellationToken) -> EffectEvidence {
        let call = self.caller.call.clone();
        let result = if self.command.inline() {
            let reference = match self.command {
                Command::ResumeSubagent { reference, .. } => Some(reference),
                _ => None,
            };
            match (self.inline, self.edge) {
                (Some(inline), Some((edge, context))) => {
                    inline
                        .run(self.caller, edge, context, reference, cancel)
                        .await
                }
                _ => Err(child_error("child_inline_unbound")),
            }
        } else {
            self.run_operator().await
        };

        let (disposition, content, effect) = match result {
            Ok(value) if crate::json_size::compact_bytes(&value, MAX_REPLY).is_some() => (
                CallDisposition::Returned,
                vec![Content::Structured {
                    role: "owlagent.subagent".into(),
                    value,
                }],
                EffectDisposition::Terminal {
                    outcome: TerminalEffectOutcome::Succeeded,
                },
            ),
            Ok(_) => (
                CallDisposition::Failed(child_error("child_reply_too_large")),
                Vec::new(),
                EffectDisposition::Terminal {
                    outcome: TerminalEffectOutcome::Succeeded,
                },
            ),
            Err(error) => {
                let effect = if error.effect == Some(EffectDisposition::UnknownEffect) {
                    EffectDisposition::UnknownEffect
                } else {
                    EffectDisposition::Terminal {
                        outcome: TerminalEffectOutcome::Failed,
                    }
                };
                (CallDisposition::Failed(error), Vec::new(), effect)
            }
        };
        EffectEvidence {
            disposition: effect,
            reply: Some(Arc::new(CallReply::Return(ToolReturnPart {
                call,
                disposition,
                content,
                annotations: owlagent_core::Annotations::default(),
            }))),
        }
    }

    async fn run_operator(self) -> Result<Value, SafeFailure> {
        let operator = self
            .operator
            .ok_or_else(|| child_error("child_operator_unbound"))?;
        let caller = self.caller;
        match self.command {
            Command::DelegateAsync { .. } => {
                let key = caller.key(AdmissionOperation::Delegate);
                let (definition, plan) = operator_plan(self.edge, self.limits, caller.clone())?;
                admission(
                    &operator,
                    caller,
                    key,
                    operator
                        .delegate(Delegate {
                            plan,
                            definition,
                            #[cfg(feature = "otel")]
                            otel_link: self.otel_link,
                        })
                        .await,
                )
                .await
            }
            Command::ResumeSubagentAsync { execution, cut, .. } => {
                let key = caller.key(AdmissionOperation::Resume);
                let (definition, plan) = operator_plan(self.edge, self.limits, caller.clone())?;
                admission(
                    &operator,
                    caller,
                    key,
                    operator
                        .resume(Resume {
                            definition,
                            plan,
                            predecessor: Predecessor { execution, cut },
                            #[cfg(feature = "otel")]
                            otel_link: self.otel_link,
                        })
                        .await,
                )
                .await
            }
            Command::SubagentInfo {
                execution,
                cursor,
                limit,
                status,
            } => query_info(&operator, caller, execution, cursor, limit, status).await,
            Command::SubagentWait {
                executions,
                mode,
                timeout_ms,
            } => {
                wait_executions(
                    &operator,
                    caller,
                    &self.steering,
                    executions,
                    mode,
                    timeout_ms,
                )
                .await
            }
            Command::SubagentSteer {
                execution,
                text,
                mode,
            } => encode(
                &operator
                    .steer(
                        caller,
                        Steering {
                            execution,
                            text,
                            mode,
                        },
                    )
                    .await?,
            ),
            Command::SubagentCancel { execution } => {
                encode(&operator.cancel(caller, execution).await?)
            }
            _ => Err(child_error("child_operator_unbound")),
        }
    }
}

fn operator_plan(
    edge: Option<(ChildEdge, AppliedContext)>,
    mut limits: crate::run::RunLimits,
    parent: ParentCall,
) -> Result<(crate::AgentDefinition, SubagentPlan), SafeFailure> {
    let (edge, context) = edge.ok_or_else(|| child_error("child_edge_unavailable"))?;
    limits.intersect(edge.definition.limits());
    limits.intersect(&edge.limits);
    Ok((
        edge.definition.clone(),
        SubagentPlan {
            name: edge.name.clone(),
            definition: edge.definition_identity(),
            context,
            authority: edge.authority,
            limits: PlanLimits::from_limits(limits),
            parent,
        },
    ))
}

async fn wait_executions(
    operator: &Operator,
    caller: ParentCall,
    steering: &AdmissionOwner,
    executions: Vec<ExecutionId>,
    mode: SubagentWaitMode,
    timeout_ms: u64,
) -> Result<Value, SafeFailure> {
    let budget = Duration::from_millis(timeout_ms);
    let until = tokio::time::Instant::now() + budget;
    let request = WaitRequest {
        executions: executions.clone(),
        mode,
        budget,
    };
    match steering
        .observe(until, operator.wait(caller, request))
        .await
    {
        Ok(info) => {
            let items = info?;
            let ids = items
                .iter()
                .map(|item| &item.receipt.execution)
                .collect::<std::collections::BTreeSet<_>>();
            if ids.len() != items.len() || ids.iter().any(|id| !executions.contains(id)) {
                return Err(child_error("child_projection_failed"));
            }
            encode(&items)
        }
        Err(_) => Ok(json!({"status":"observation_released"})),
    }
}

async fn query_info(
    operator: &Operator,
    caller: ParentCall,
    execution: Option<ExecutionId>,
    cursor: Option<String>,
    limit: Option<usize>,
    status: Option<ExecutionStatus>,
) -> Result<Value, SafeFailure> {
    if let Some(execution) = execution {
        let Info::Execution(info) = operator
            .info(caller, Query::Execution(execution.clone()))
            .await?
        else {
            return Err(child_error("child_projection_failed"));
        };
        if info.receipt.execution != execution {
            return Err(child_error("child_projection_failed"));
        }
        encode(&info)
    } else {
        let limit = limit.unwrap_or(20);
        let Info::Page(page) = operator
            .info(
                caller,
                Query::Page {
                    cursor,
                    limit,
                    status: status.clone(),
                },
            )
            .await?
        else {
            return Err(child_error("child_projection_failed"));
        };
        if page.items.len() > limit
            || page.next_cursor.as_ref().is_some_and(|cursor| {
                cursor.is_empty() || cursor.len() > 256 || cursor.chars().any(char::is_control)
            })
            || status.is_some_and(|status| page.items.iter().any(|item| item.status != status))
        {
            return Err(child_error("child_projection_failed"));
        }
        encode(&page)
    }
}

async fn admission(
    operator: &Operator,
    caller: ParentCall,
    key: AdmissionKey,
    outcome: AdmissionOutcome,
) -> Result<Value, SafeFailure> {
    let original = if outcome == AdmissionOutcome::Unknown {
        match operator.info(caller, Query::Admission(key)).await {
            Ok(super::Info::Admission(original)) => original,
            _ => AdmissionOutcome::Unknown,
        }
    } else {
        outcome
    };
    if original == AdmissionOutcome::Unknown {
        return Err(unknown_child_effect("child_admission_unknown"));
    }
    encode(&original)
}

fn encode(value: &impl serde::Serialize) -> Result<Value, SafeFailure> {
    serde_json::to_value(value).map_err(|_| child_error("child_projection_failed"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn paged_info_and_fan_in_have_disjoint_bounded_selectors() {
        for invalid in [
            json!({"limit":0}),
            json!({"limit":51}),
            json!({"execution":"id","cursor":"next"}),
            json!({"cursor":""}),
        ] {
            assert!(Command::parse("subagent_info", invalid).is_none());
        }
        for invalid in [
            json!({"executions":[],"mode":"all"}),
            json!({"executions":["same","same"],"mode":"any"}),
            json!({"executions":(0..17).map(|i| i.to_string()).collect::<Vec<_>>(),"mode":"all"}),
        ] {
            assert!(Command::parse("subagent_wait", invalid).is_none());
        }
        assert!(
            Command::parse(
                "subagent_info",
                json!({"cursor":"next","limit":50,"status":"running"})
            )
            .is_some()
        );
        assert!(
            Command::parse(
                "subagent_wait",
                json!({"executions":["one","two"],"mode":"any","timeout_ms":100})
            )
            .is_some()
        );
    }
}
