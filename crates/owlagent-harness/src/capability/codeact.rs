//! Host-supplied restricted computation. No interpreter is linked by the harness.

use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use owlagent_core::BoxFuture;
use owlagent_core::{BytesValue, ErrorKind, SafeFailure};
use owlagent_model::CancellationToken;
use serde_json::{Value, json};

use super::{
    Binding, Capability, CapabilityId, CapabilityRequirements, Namespace, ResourceRequirement,
    StateCodec,
};
use crate::{
    failure,
    run::{AgentContext, BindContext, RunDisposition},
    tools::{ToolDeclaration, Toolset},
};

pub(crate) const ID: &str = "owlagent.codeact";

/// Trusted opt-in on the actual registered target, unaffected by provider presentation.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum CodeActToolPolicy {
    #[default]
    Excluded,
    Inline,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CodeActRunner {
    Inline,
    Program,
}

impl CodeActRunner {
    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Inline => "run_code",
            Self::Program => "run_program",
        }
    }
}

/// Ceilings measured at the UTF-8 JSON boundary; heap and recursion are additionally enforced
/// inside the sandbox. Hosts can lower any ceiling.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CodeActLimits {
    pub source_bytes: usize,
    pub output_bytes: usize,
    pub state_bytes: usize,
    pub state_entries: usize,
    pub tool_calls: usize,
    pub concurrency: usize,
    pub wall_time: Duration,
    pub memory_bytes: usize,
    pub recursion_depth: usize,
    pub argument_bytes: usize,
    pub result_bytes: usize,
    pub traffic_bytes: usize,
}

impl Default for CodeActLimits {
    fn default() -> Self {
        Self {
            source_bytes: 256 * 1024,
            output_bytes: 10 * 1024 * 1024,
            state_bytes: 10 * 1024 * 1024,
            state_entries: 256,
            tool_calls: 128,
            concurrency: 16,
            wall_time: Duration::from_secs(300),
            memory_bytes: 100 * 1024 * 1024,
            recursion_depth: 1000,
            argument_bytes: 1024 * 1024,
            result_bytes: 1024 * 1024,
            traffic_bytes: 10 * 1024 * 1024,
        }
    }
}

impl CodeActLimits {
    fn valid(self) -> bool {
        !self.wall_time.is_zero()
            && Instant::now().checked_add(self.wall_time).is_some()
            && [
                self.source_bytes,
                self.output_bytes,
                self.state_bytes,
                self.state_entries,
                self.tool_calls,
                self.concurrency,
                self.memory_bytes,
                self.recursion_depth,
                self.argument_bytes,
                self.result_bytes,
                self.traffic_bytes,
            ]
            .into_iter()
            .all(|value| value > 0 && isize::try_from(value).is_ok())
    }
}

/// Fixed failure classes cross the runtime boundary instead of interpreter exception strings.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CodeActFault {
    Unsupported,
    Script,
    OutputLimit,
    MemoryLimit,
    RecursionLimit,
}

impl CodeActFault {
    pub(crate) fn safe(self) -> SafeFailure {
        fault(match self {
            Self::Unsupported => "codeact_runtime_limits_unsupported",
            Self::Script => "codeact_script_failed",
            Self::OutputLimit => "codeact_output_limit",
            Self::MemoryLimit => "codeact_memory_limit",
            Self::RecursionLimit => "codeact_recursion_limit",
        })
    }
}

/// The trusted runtime must prevent ambient I/O and enforce all sandbox limits, including
/// interruption when evaluation is running outside the async executor. `open` performs no
/// script evaluation and must not leave work behind on refusal.
pub trait CodeActRuntime: Send + Sync {
    fn supports(&self, limits: CodeActLimits) -> bool;
    /// # Errors
    /// Refuses when the sandbox cannot honor its binding or allocate a fresh session.
    fn open(&self, limits: CodeActLimits) -> Result<Arc<dyn CodeActSession>, CodeActFault>;
}

/// An isolated interpreter instance. `close` is an awaitable, idempotent teardown: it
/// interrupts outstanding evaluation and joins runtime-owned work even if `evaluate` is pending.
pub trait CodeActSession: Send + Sync {
    fn evaluate(&self, request: CodeActRequest) -> BoxFuture<'static, Result<Value, CodeActFault>>;
    fn close(&self) -> BoxFuture<'static, ()>;
}

/// Only admitted data and opaque per-invocation callbacks enter the runtime. Captured output
/// goes through `callbacks.print`; the returned value and prints share one byte allowance.
pub struct CodeActRequest {
    pub source: String,
    pub inputs: Value,
    pub limits: CodeActLimits,
    pub deadline: Instant,
    pub cancellation: CancellationToken,
    pub callbacks: CodeActCallbacks,
}

pub use crate::run::codeact::CodeActCallbacks;

/// Host-only inline decision. A missing handler or negative answer denies the callback;
/// these requests cannot be consumed by a later Run.
pub type CodeActApproval = dyn Fn(CodeActApprovalRequest) -> BoxFuture<'static, bool> + Send + Sync;

pub struct CodeActApprovalRequest {
    pub run: crate::run::RunIdentity,
    pub target: crate::tools::EffectTarget,
    pub occurrence: owlagent_core::TargetOccurrence,
    pub arguments: Value,
    pub reason: crate::tools::ApprovalReason,
}

/// Choose which runners the model sees. A release policy is only used when their execution
/// owner can keep serving the invocation after the original driver releases its wait.
pub struct CodeActCapability {
    id: CapabilityId,
    runners: Vec<CodeActRunner>,
    limits: CodeActLimits,
    release_after: Option<Duration>,
}

impl CodeActCapability {
    pub fn new(runners: impl IntoIterator<Item = CodeActRunner>) -> Self {
        let mut selected = Vec::new();
        for runner in runners {
            if !selected.contains(&runner) {
                selected.push(runner);
            }
        }
        Self {
            id: CapabilityId::new(ID),
            runners: selected,
            limits: CodeActLimits::default(),
            release_after: None,
        }
    }

    #[must_use]
    pub fn with_limits(mut self, limits: CodeActLimits) -> Self {
        self.limits = limits;
        self
    }

    #[must_use]
    pub fn with_release_after(mut self, wait: Duration) -> Self {
        self.release_after = Some(wait);
        self
    }
}

#[derive(Clone)]
pub(crate) struct Registration {
    pub runner: CodeActRunner,
    pub bound: Arc<Bound>,
}

impl crate::capability::TypedCapabilityInput for CodeActCapability {
    type Input = Arc<dyn CodeActRuntime>;
}

impl Capability for CodeActCapability {
    fn id(&self) -> &CapabilityId {
        &self.id
    }

    fn requirements(&self) -> CapabilityRequirements {
        CapabilityRequirements {
            host_input: ResourceRequirement::Required,
            environment: if self.runners.contains(&CodeActRunner::Program) {
                ResourceRequirement::Required
            } else {
                ResourceRequirement::Unused
            },
            ..Default::default()
        }
    }

    fn state_codec(&self) -> Option<Arc<dyn StateCodec>> {
        Some(Arc::new(Codec(self.limits)))
    }

    fn bind(self: std::sync::Arc<Self>, context: BindContext<'_>) -> Result<Binding, SafeFailure> {
        let runtime = context
            .input::<Arc<dyn CodeActRuntime>>()
            .filter(|runtime| {
                self.limits.valid() && !self.runners.is_empty() && runtime.supports(self.limits)
            })
            .ok_or_else(|| CodeActFault::Unsupported.safe())?
            .clone();
        Ok(Binding::shared(Arc::new(Bound {
            runtime,
            limits: self.limits,
            inline: Mutex::new(Inline::Idle(None)),
            state: Mutex::new(Writer {
                open: true,
                values: context.state().map(decode).transpose()?.unwrap_or_default(),
            }),
        }))
        .with_hooks(self))
    }
}
impl crate::capability::BoundCapability for CodeActCapability {
    fn checkpoint(
        &self,
        view: crate::capability::RunView<'_>,
    ) -> Result<Option<crate::capability::Namespace>, SafeFailure> {
        Ok(view
            .peer::<Arc<Bound>>(view.owner())
            .map(|bound| bound.snapshot()))
    }

    fn on_run_enter<'a>(
        &'a self,
        mut context: AgentContext<'a>,
    ) -> BoxFuture<'a, Result<(), SafeFailure>> {
        let writer: Arc<dyn crate::capability::WriterFence> = context
            .scratch::<Arc<Bound>>()
            .expect("bound CodeAct writer")
            .clone();
        let outcome = context.claim_writer(&writer);
        Box::pin(std::future::ready(outcome))
    }

    fn wraps(&self, _: crate::capability::HookPhase) -> bool {
        false
    }
    fn toolsets(self: std::sync::Arc<Self>) -> Vec<std::sync::Arc<dyn crate::tools::BoundToolset>> {
        vec![self]
    }

    fn on_run_exit<'a>(
        &'a self,
        mut context: AgentContext<'a>,
        _: &'a RunDisposition,
    ) -> BoxFuture<'a, Result<(), SafeFailure>> {
        let bound = context
            .scratch::<Arc<Bound>>()
            .expect("bound CodeAct")
            .clone();
        Box::pin(async move {
            let session = bound.fence();
            let persisted = context.write_state(bound.snapshot());
            if let Some(session) = session {
                // The task owns teardown even if the lifecycle's wait expires.
                tokio::spawn(async move { session.close().await })
                    .await
                    .map_err(|_| fault("codeact_cleanup_unresolved"))?;
            }
            persisted
        })
    }
}
impl crate::tools::BoundToolset for CodeActCapability {
    fn id(&self) -> &'static str {
        "CodeActCapability"
    }
    fn prepare<'a>(
        &'a self,
        context: crate::capability::RunView<'a>,
    ) -> crate::capability::HookFuture<'a, crate::tools::Toolset> {
        let bound = context
            .service::<Arc<Bound>>()
            .expect("bound CodeAct")
            .clone();
        let mut tools = Toolset::default();
        for &runner in &self.runners {
            let schema = match runner {
                CodeActRunner::Inline => {
                    json!({"type":"object","properties":{"code":{"type":"string"},"restart":{"type":"boolean"},"allow_final_output":{"type":"boolean"}},"required":["code"],"additionalProperties":false})
                }
                CodeActRunner::Program => {
                    json!({"type":"object","properties":{"path":{"type":"string"},"alias":{"type":["string","null"]},"inputs":{},"allow_final_output":{"type":"boolean"}},"required":["path"],"additionalProperties":false})
                }
            };
            let mut declaration = ToolDeclaration::new(runner.name(), schema);
            if runner == CodeActRunner::Program {
                declaration.version = "2".into();
            }
            declaration.description = Some(match runner {
                CodeActRunner::Inline => "Evaluate restricted source in this Run's inline session.",
                CodeActRunner::Program => "Read authorized UTF-8 program source and evaluate it in a fresh restricted session.",
            }.into());
            declaration.transferable = self.release_after.is_some();
            declaration.release_after = self.release_after;
            tools = tools.tool(crate::tools::Tool::adapted(
                declaration,
                crate::tools::adapter::Transport::CodeAct(Registration {
                    runner,
                    bound: bound.clone(),
                }),
            ));
        }
        Box::pin(std::future::ready(Ok(tools)))
    }
}

pub(crate) enum Inline {
    Idle(Option<Arc<dyn CodeActSession>>),
    Running(Option<Arc<dyn CodeActSession>>),
    Closed,
}

pub(crate) struct Bound {
    pub runtime: Arc<dyn CodeActRuntime>,
    pub limits: CodeActLimits,
    pub inline: Mutex<Inline>,
    pub state: Mutex<Writer>,
}

pub(crate) struct Writer {
    pub open: bool,
    pub values: BTreeMap<String, Value>,
}

impl crate::capability::WriterFence for Bound {
    fn fence_writer(&self) {
        self.state.lock().expect("CodeAct state").open = false;
    }
}
impl Bound {
    pub fn fence(&self) -> Option<Arc<dyn CodeActSession>> {
        crate::capability::WriterFence::fence_writer(self);
        match std::mem::replace(
            &mut *self.inline.lock().expect("CodeAct session"),
            Inline::Closed,
        ) {
            Inline::Idle(session) | Inline::Running(session) => session,
            Inline::Closed => None,
        }
    }

    pub fn snapshot(&self) -> Namespace {
        Namespace {
            id: CapabilityId::new(ID),
            version: 1,
            payload: BytesValue::Inline(
                serde_json::to_vec(&self.state.lock().expect("CodeAct state").values)
                    .expect("JSON state serializes")
                    .into(),
            ),
            refs: Vec::new(),
        }
    }
}

struct Codec(CodeActLimits);

impl StateCodec for Codec {
    fn version(&self) -> u32 {
        1
    }

    fn validate(&self, namespace: &Namespace) -> Result<(), SafeFailure> {
        let BytesValue::Inline(bytes) = &namespace.payload else {
            return Err(fault("codeact_state_invalid"));
        };
        if !namespace.refs.is_empty()
            || bytes.len() > self.0.state_bytes
            || decode(namespace)?.len() > self.0.state_entries
        {
            return Err(fault("codeact_state_invalid"));
        }
        Ok(())
    }
}

fn decode(namespace: &Namespace) -> Result<BTreeMap<String, Value>, SafeFailure> {
    let BytesValue::Inline(bytes) = &namespace.payload else {
        return Err(fault("codeact_state_invalid"));
    };
    serde_json::from_slice(bytes).map_err(|_| fault("codeact_state_invalid"))
}

pub(crate) fn fault(code: &'static str) -> SafeFailure {
    failure(
        ErrorKind::CapabilityOrLifecycle,
        code,
        "The restricted CodeAct operation could not complete.",
    )
}
