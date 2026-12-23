use std::sync::{Arc, Mutex};

use owlagent_core::{ErrorKind, HistoryScope, LineageId, RunId, SafeFailure, ThreadId};
use owlagent_harness::{
    HarnessBuilder,
    capability::{Capability, CapabilityBinding, CapabilityId, CapabilityRequirements, StateCodec},
    composition::ModelCostPolicy,
    run::{
        AgentContext, BindContext, EgressPolicy, ModelBinding, RunBindings, RunDisposition,
        RunIdentity,
    },
};
use owlagent_model::{CancellationToken, ModelFuture, testing::TestModel};

#[derive(Clone, Default)]
pub struct Events(Arc<Mutex<Vec<String>>>);

impl Events {
    pub fn push(&self, event: impl Into<String>) {
        self.0.lock().unwrap().push(event.into());
    }
    pub fn get(&self) -> Vec<String> {
        self.0.lock().unwrap().clone()
    }
}

type BindHook =
    dyn for<'a> Fn(BindContext<'a>) -> Result<CapabilityBinding, SafeFailure> + Send + Sync;
type EnterHook =
    dyn for<'a> Fn(AgentContext<'a>) -> ModelFuture<'a, Result<(), SafeFailure>> + Send + Sync;
type ExitHook = dyn for<'a> Fn(AgentContext<'a>, &'a RunDisposition) -> ModelFuture<'a, Result<(), SafeFailure>>
    + Send
    + Sync;

pub struct TestCapability {
    pub id: CapabilityId,
    pub dependencies: Vec<CapabilityId>,
    pub requirements: CapabilityRequirements,
    pub codec: Option<Arc<dyn StateCodec>>,
    pub bind: Option<Box<BindHook>>,
    pub enter: Option<Box<EnterHook>>,
    pub exit: Option<Box<ExitHook>>,
    events: Events,
}

impl TestCapability {
    pub fn new(id: &str, events: &Events) -> Self {
        Self {
            id: CapabilityId::new(id),
            dependencies: Vec::new(),
            requirements: CapabilityRequirements::default(),
            codec: None,
            bind: None,
            enter: None,
            exit: None,
            events: events.clone(),
        }
    }
}

impl Capability for TestCapability {
    fn id(&self) -> &CapabilityId {
        &self.id
    }
    fn dependencies(&self) -> &[CapabilityId] {
        &self.dependencies
    }
    fn requirements(&self) -> CapabilityRequirements {
        self.requirements.clone()
    }
    fn state_codec(&self) -> Option<Arc<dyn StateCodec>> {
        self.codec.clone()
    }

    fn bind(&self, cx: BindContext<'_>) -> Result<CapabilityBinding, SafeFailure> {
        self.events.push(format!("bind:{}", cx.owner().as_str()));
        self.bind
            .as_ref()
            .map_or_else(|| Ok(CapabilityBinding::default()), |hook| hook(cx))
    }

    fn on_run_enter<'a>(
        &'a self,
        cx: AgentContext<'a>,
    ) -> ModelFuture<'a, Result<(), SafeFailure>> {
        self.events.push(format!("enter:{}", cx.owner().as_str()));
        self.enter.as_ref().map_or_else(
            || Box::pin(async { Ok(()) }) as ModelFuture<'a, _>,
            |hook| hook(cx),
        )
    }

    fn on_run_exit<'a>(
        &'a self,
        cx: AgentContext<'a>,
        disposition: &'a RunDisposition,
    ) -> ModelFuture<'a, Result<(), SafeFailure>> {
        self.events.push(format!("exit:{}", cx.owner().as_str()));
        self.exit.as_ref().map_or_else(
            || Box::pin(async { Ok(()) }) as ModelFuture<'a, _>,
            |hook| hook(cx, disposition),
        )
    }
}

pub fn text_builder() -> HarnessBuilder {
    HarnessBuilder::<(), String>::new("text-agent")
        .instructions("Return an answer.")
        .default_dependencies(|| ())
        .text_output()
        .cost_policy(ModelCostPolicy::Disabled)
}

pub fn identity(run_id: &str) -> RunIdentity {
    RunIdentity {
        history: HistoryScope {
            thread_id: ThreadId::new("thread"),
            lineage_id: LineageId::new("lineage"),
        },
        run_id: RunId::new(run_id),
        principal: "principal".into(),
    }
}

pub fn bindings(run_id: &str) -> RunBindings<'static> {
    RunBindings::new(
        identity(run_id),
        ModelBinding::new(Arc::new(TestModel::new()), EgressPolicy::LocalOnly),
        Arc::new(|_, _| true),
        CancellationToken::new(),
    )
}

pub fn failure(code: &str) -> SafeFailure {
    SafeFailure {
        kind: ErrorKind::CapabilityOrLifecycle,
        code: code.into(),
        message: "Fixture failure.".into(),
        correlation: None,
        retry_hint: None,
        effect: None,
    }
}
