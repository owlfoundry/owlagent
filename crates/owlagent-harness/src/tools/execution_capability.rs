use std::{
    sync::Arc,
    time::{Duration, Instant},
};

use owlagent_core::{CallReply, Content, ContextGroup, ErrorKind, ExecutionId, SafeFailure};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use super::{
    BoundToolset, ExecutionControl, LocalToolExecutionRuntime, OrderingPolicy, RetainedResult,
    ToolDeclaration, ToolExecutionRuntime, Toolset,
};
use crate::{
    capability::{
        Binding, BoundCapability, Capability, CapabilityId, CapabilityRequirements, HookFuture,
        HookPhase, ResourceRequirement, RunView, TypedCapabilityInput,
    },
    failure,
    run::{BindContext, ContextBlock, ContextContribution, ContextRetention, RunBindings},
};

/// Exposes controls over the same local runtime that owns the Run's admitted work.
pub struct ToolExecutionCapability(CapabilityId);

impl Default for ToolExecutionCapability {
    fn default() -> Self {
        Self(CapabilityId::new("owlagent.tool_execution"))
    }
}

impl ToolExecutionCapability {
    /// Bind one existing runtime as both the Run's owner and the capability's control surface.
    /// The Host continues to bind the Run's effect gate and Thread ordering.
    #[must_use]
    pub fn attach<'a>(
        &self,
        bindings: RunBindings<'a>,
        runtime: LocalToolExecutionRuntime,
    ) -> RunBindings<'a> {
        bindings
            .with_tool_execution_runtime(Arc::new(runtime.clone()))
            .with_capability_input(self, runtime)
    }
}

impl TypedCapabilityInput for ToolExecutionCapability {
    type Input = LocalToolExecutionRuntime;
}

impl Capability for ToolExecutionCapability {
    fn id(&self) -> &CapabilityId {
        &self.0
    }
    fn requirements(&self) -> CapabilityRequirements {
        CapabilityRequirements {
            host_input: ResourceRequirement::Required,
            ..CapabilityRequirements::default()
        }
    }
    fn bind(self: Arc<Self>, context: BindContext<'_>) -> Result<Binding, SafeFailure> {
        let runtime = context
            .input::<LocalToolExecutionRuntime>()
            .ok_or_else(invalid)?
            .clone();
        Ok(Binding::shared(runtime).with_hooks(self))
    }
}

impl BoundCapability for ToolExecutionCapability {
    fn wraps(&self, _: HookPhase) -> bool {
        false
    }
    fn toolsets(self: Arc<Self>) -> Vec<Arc<dyn BoundToolset>> {
        vec![self]
    }
    fn context<'a>(&'a self, view: RunView<'a>) -> HookFuture<'a, ContextContribution> {
        Box::pin(async move {
            let runtime = view
                .service::<LocalToolExecutionRuntime>()
                .ok_or_else(invalid)?;
            let items = runtime.pending(view.identity(), 32).await?;
            Ok(ContextContribution {
                instructions: Vec::new(),
                data: if items.is_empty() {
                    Vec::new()
                } else {
                    vec![ContextBlock::new(
                        "pending_tool_executions",
                        ContextGroup::RuntimeState,
                        format!("Pending tool executions: {}", json!(items)),
                        ContextRetention::Optional { priority: 0 },
                    )]
                },
            })
        })
    }
}

#[derive(Clone, Copy)]
enum Control {
    Info,
    Wait,
    Result,
    Cancel,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Args {
    execution: ExecutionId,
    timeout_ms: Option<u64>,
}

impl BoundToolset for ToolExecutionCapability {
    fn id(&self) -> &'static str {
        "ToolExecutionCapability"
    }
    fn prepare<'a>(&'a self, view: RunView<'a>) -> HookFuture<'a, Toolset> {
        Box::pin(async move {
            let runtime = view
                .service::<LocalToolExecutionRuntime>()
                .ok_or_else(invalid)?;
            let caller = view.identity();
            let deadline = view.deadline();
            let mut tools = Toolset::default();
            for (operation, name, description) in [
                (
                    Control::Info,
                    "tool_execution_info",
                    "Query an authorized background tool execution.",
                ),
                (
                    Control::Wait,
                    "tool_execution_wait",
                    "Wait briefly for a background tool execution without cancelling it.",
                ),
                (
                    Control::Result,
                    "tool_execution_result",
                    "Read the retained result of a background tool execution.",
                ),
                (
                    Control::Cancel,
                    "tool_execution_cancel",
                    "Request cancellation; the returned status may still be nonterminal.",
                ),
            ] {
                let wait = matches!(operation, Control::Wait);
                let mut properties =
                    json!({"execution":{"type":"string","minLength":1,"maxLength":256}});
                if wait {
                    properties["timeout_ms"] =
                        json!({"type":"integer","minimum":1,"maximum":30000});
                }
                let mut declaration = ToolDeclaration::new(
                    name,
                    json!({"type":"object","properties":properties,"required":["execution"],"additionalProperties":false}),
                );
                declaration.version = "1".into();
                declaration.description = Some(description.into());
                declaration.ordering = OrderingPolicy::Control;
                declaration.retry_limit = 0;
                declaration.max_result_bytes = 64 * 1024;
                let (runtime, caller) = (runtime.clone(), caller.clone());
                tools = tools.raw_standalone(declaration, move |value| {
                    let args: Args = serde_json::from_value(value).map_err(|_| super::registration::validation_failure())?;
                    let id = args.execution.as_str();
                    if id.is_empty() || id.len() > 256 || id.chars().any(char::is_control)
                        || args.timeout_ms.is_some_and(|ms| !wait || !(1..=30_000).contains(&ms)) {
                        return Err(super::registration::validation_failure());
                    }
                    Ok(args)
                }, None, move |args, cancel| {
                    let runtime = runtime.clone();
                    let control = ExecutionControl { caller: caller.clone(), execution: args.execution };
                    Box::pin(async move {
                        let invoke = async {
                            Ok(match operation {
                                Control::Info => json!({"status":runtime.inspect(&control).await?}),
                                Control::Cancel => json!({"status":runtime.cancel(&control).await?}),
                                Control::Result => result(runtime.result(&control).await?),
                                Control::Wait => {
                                    let until = Instant::now() + Duration::from_millis(args.timeout_ms.unwrap_or(1000));
                                    let budget = deadline.map_or(until, |deadline| deadline.min(until));
                                    json!({"status":runtime.wait(&control, budget).await?})
                                }
                            })
                        };
                        tokio::select! {
                            value = invoke => value,
                            () = cancel.cancelled() => Err(failure(ErrorKind::ToolOrExecution, "execution_observation_cancelled", "The execution observation was cancelled.")),
                        }
                    })
                }, |value| Ok(vec![Content::Structured { role: "tool_result".into(), value }]));
            }
            Ok(tools)
        })
    }
}

fn result(result: RetainedResult) -> Value {
    match result {
        RetainedResult::Ready(reply) => {
            let (disposition, content) = match reply.as_ref() {
                CallReply::Return(reply) => (json!(reply.disposition), &reply.content),
                CallReply::Retry { content, .. } => (json!("retry"), content),
            };
            // Attachments require a separate authorized retrieval; do not embed stored payloads.
            let content: Vec<_> = content
                .iter()
                .map(|item| match item {
                    Content::Text(_) | Content::Structured { .. } | Content::Speech { .. } => json!(item),
                    Content::Object { reference, media_type, display_name } => json!({
                        "object_ref": reference, "media_type": media_type, "display_name": display_name
                    }),
                    _ => json!({"omitted":"Attachment omitted; retrieve it separately with authorization."}),
                })
                .collect();
            json!({"status":"ready","disposition":disposition,"content":content})
        }
        RetainedResult::Pending(status) => json!({"status":status}),
        RetainedResult::Lost => json!({"status":"lost"}),
        RetainedResult::Expired => json!({"status":"expired"}),
        RetainedResult::Unknown => json!({"status":"unknown"}),
    }
}

fn invalid() -> SafeFailure {
    failure(
        ErrorKind::InputOrBinding,
        "tool_execution_runtime_missing",
        "Bind a local tool execution runtime before using execution controls.",
    )
}
