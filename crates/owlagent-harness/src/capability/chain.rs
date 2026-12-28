//! Run-local extension scopes. Only the driver polls the protected terminal operation.
use super::{BoundCapability, CapabilityId, Namespace, Services};
use crate::{
    composition::{OutputCandidate, OutputIssue},
    failure,
    run::{
        CleanupIssue, RunIdentity, StepFacts,
        bindings::{OwnerResources, interrupted},
    },
};
use futures_util::FutureExt;
use owlagent_core::{BoxFuture, CallKey, CanonicalHistory, ErrorKind, SafeFailure};
use owlagent_model::CancellationToken;
use serde_json::Value;
use std::{
    any::Any,
    panic::AssertUnwindSafe,
    sync::{Arc, Mutex},
    time::Instant,
};
use tokio::sync::oneshot;

/// An exclusive portable-state writer remains owned by its binding.
pub trait WriterFence: Send + Sync {
    fn fence_writer(&self);
}
#[derive(Clone, Debug)]
pub enum CapabilityMessage {
    Event(String),
    Proposal(DriverAction),
}
pub type CapabilitySink = dyn Fn(&CapabilityId, CapabilityMessage) + Send + Sync;

pub type HookFuture<'a, T = Completion, E = SafeFailure> = BoxFuture<'a, Result<T, E>>;
pub type OutputCall<'a> = Call<'a, OutputDraft, Completion, OutputIssue>;
pub type OutputHookFuture<'a> = HookFuture<'a, Completion, OutputIssue>;
/// The continuation is linear. Constructing the future alone does not dispatch work.
/// ```compile_fail
/// use owlagent_harness::capability::{Next,RunDraft};
/// async fn twice(n: Next<'_,RunDraft>, draft:RunDraft) {
///     let _ = n.run(draft.clone()).await;
///     let _ = n.run(draft).await;
/// }
/// ```
pub struct Next<'a, I, O = Completion, E = SafeFailure>(
    Box<dyn FnOnce(I) -> HookFuture<'a, O, E> + Send + 'a>,
);
impl<'a, I, O, E> Next<'a, I, O, E> {
    pub fn run(self, input: I) -> HookFuture<'a, O, E> {
        (self.0)(input)
    }
}
pub struct Call<'a, I, O = Completion, E = SafeFailure> {
    pub view: RunView<'a>,
    pub input: I,
    pub next: Next<'a, I, O, E>,
}
impl<'a, I, O, E> Call<'a, I, O, E> {
    pub fn proceed(self) -> HookFuture<'a, O, E> {
        self.next.run(self.input)
    }
}
/// An observation, not a provider response, grant or execution receipt.
pub struct Completion {
    phase: HookPhase,
    succeeded: bool,
}
impl Completion {
    /// `Some(true)` means the driver accepted the invocation, not that the tool succeeded.
    /// Observe `RunFact::ExecutionSettled` for the occurrence's actual disposition.
    #[must_use]
    pub fn admitted(&self) -> Option<bool> {
        (self.phase == HookPhase::Execute).then_some(self.succeeded)
    }
    /// Success of this wrapper phase. Execute wraps admission only; see `Self::admitted`.
    #[must_use]
    pub fn succeeded(&self) -> bool {
        self.succeeded
    }
}
#[derive(Clone)]
pub struct RunDraft {
    pub(crate) _sealed: (),
}
#[derive(Clone)]
pub struct StepDraft {
    pub facts: StepFacts,
}
#[derive(Clone, Default)]
pub struct RequestView {
    pub instructions: Vec<crate::run::InstructionBlock>,
    pub messages: MessageProjection,
}
/// Edits use canonical indices. Prefix omission runs after edits and only affects the wire request.
#[derive(Clone, Default, PartialEq)]
pub struct MessageProjection {
    pub edits: Vec<TextEdit>,
    pub omit_prefix: usize,
}
#[derive(Clone)]
pub struct AttemptProjection {
    pub(crate) profile: owlagent_model::ModelProfile,
    pub(crate) output: owlagent_model::OutputRequirement,
    pub(crate) tool_choice: Option<owlagent_model::ToolChoice>,
    pub instructions: Vec<crate::run::InstructionBlock>,
    pub messages: MessageProjection,
    pub settings: crate::run::ModelSettingsPatch,
}
impl AttemptProjection {
    #[must_use]
    pub fn output(&self) -> &owlagent_model::OutputRequirement {
        &self.output
    }
    /// Effective choice including Host overrides and earlier projection layers.
    #[must_use]
    pub fn tool_choice(&self) -> Option<&owlagent_model::ToolChoice> {
        self.settings
            .tool_choice
            .as_ref()
            .or(self.tool_choice.as_ref())
    }
    #[must_use]
    pub fn profile(&self) -> &owlagent_model::ModelProfile {
        &self.profile
    }
}
pub struct ArgumentsDraft {
    pub call: CallKey,
    pub target: String,
    pub arguments: Option<Value>,
    checkpoint: Option<String>,
}
impl ArgumentsDraft {
    /// Ask for a new decision without consuming the tool's malformed-argument budget.
    /// The first checkpoint wins and no later wrapper can turn it into a dispatch.
    pub fn checkpoint(&mut self, message: impl Into<String>) {
        self.checkpoint.get_or_insert_with(|| message.into());
    }
}
pub struct ApprovedCall {
    pub(crate) occurrence: owlagent_core::TargetOccurrence,
    pub(crate) target: String,
}
impl ApprovedCall {
    #[must_use]
    pub fn key(&self) -> &CallKey {
        &self.occurrence.call
    }
    #[must_use]
    pub fn occurrence(&self) -> &owlagent_core::TargetOccurrence {
        &self.occurrence
    }
    #[must_use]
    pub fn target(&self) -> &str {
        &self.target
    }
}
/// Unvalidated output. Prompted JSON and malformed native JSON arrive as raw
/// `Text`; repair the text (or replace it with `Json`) before proceeding.
pub struct OutputDraft {
    pub candidate: Option<OutputCandidate>,
    /// Clear this after repairing a malformed native document.
    pub invalid_structured_output: bool,
    pub(crate) ambiguous: bool,
}
#[derive(Clone, Debug)]
pub enum DriverAction {
    Nudge(String),
    RequestCompaction,
}
#[derive(Clone, Debug)]
pub enum RunFact {
    StepStarted(StepFacts),
    StepFinished(StepFacts),
    AttemptStarted(crate::run::AttemptFacts),
    AttemptFinished(crate::run::AttemptFacts),
    ModelRequest(crate::run::ModelRequestFacts),
    ModelResponse(crate::run::ModelResponseFacts),
    ToolCall {
        call: CallKey,
        name: String,
        arguments_digest: String,
    },
    /// One driver settlement per admitted invocation, including each nested callback.
    ExecutionSettled {
        occurrence: owlagent_core::TargetOccurrence,
        target: String,
        effect: owlagent_core::EffectDisposition,
        disposition: Option<owlagent_core::CallDisposition>,
    },
    /// Canonical model-facing reply, shared by the entire outer call.
    ToolResult {
        call: CallKey,
        disposition: Option<owlagent_core::CallDisposition>,
        content_digest: String,
    },
    HistoryReplaced,
    SurfacePrepared(SurfaceView),
}
#[derive(Clone, Debug, Default)]
pub struct SurfaceView {
    pub tools: Vec<String>,
    /// Authorized local definitions after filtering, grouping and supersession.
    pub targets: Arc<[SurfaceTarget]>,
}
#[derive(Clone, Debug)]
pub struct SurfaceTarget {
    pub identity: String,
    pub owner: CapabilityId,
    pub local: String,
    pub declaration: crate::tools::ToolDeclaration,
}
/// A text edit can only address an existing user text part; it cannot introduce a call or reply.
#[derive(Clone, Default)]
pub struct HistoryPatch {
    pub edits: Vec<TextEdit>,
    pub fold: Option<PrefixFold>,
}
#[derive(Clone)]
pub struct PrefixFold {
    pub message_count: usize,
    pub summary: String,
}
#[derive(Clone, PartialEq)]
pub struct TextEdit {
    pub message: usize,
    pub part: usize,
    pub content: usize,
    pub expected: String,
    pub replacement: String,
}
#[derive(Default)]
pub(crate) struct Outbox {
    pub(crate) messages: Vec<CapabilityMessage>,
    pub(crate) state: Option<Namespace>,
}
pub(crate) struct Layer {
    pub(crate) id: CapabilityId,
    pub(crate) hooks: Arc<dyn BoundCapability>,
    pub(crate) sources: Vec<Arc<dyn crate::tools::BoundToolset>>,
    pub(crate) dependencies: Option<Arc<dyn Any + Send + Sync>>,
    pub(crate) services: Arc<Services>,
    pub(crate) requires: Vec<CapabilityId>,
    pub(crate) resources: OwnerResources,
    pub(crate) codec: Option<super::FrozenCodec>,
    pub(crate) outbox: Mutex<Outbox>,
}
impl Layer {
    pub(crate) async fn observe(
        &self,
        view: RunView<'_>,
        fact: &RunFact,
    ) -> Result<(), SafeFailure> {
        AssertUnwindSafe(async { self.hooks.observe(view, fact).await })
            .catch_unwind()
            .await
            .map_err(|_| broken())?
    }
}
#[derive(Clone, Debug, Default)]
pub struct StepSummary {
    pub step: u32,
    pub input_source: Option<owlagent_core::InputSource>,
    pub last_input_tokens: Option<u64>,
    pub context_window: Option<u64>,
}
pub(crate) struct StepSnapshot {
    pub(crate) profile: owlagent_model::ModelProfile,
    pub(crate) history: CanonicalHistory,
    pub(crate) summary: StepSummary,
}
pub(crate) struct Chain {
    pub(crate) native_allowed: std::collections::BTreeSet<String>,
    pub(crate) skills: crate::run::SkillDirectory,
    pub(crate) step: Mutex<Arc<StepSnapshot>>,
    pub(crate) driver_actions: bool,
    pub(crate) subagents: (bool, bool),
    #[cfg(feature = "mcp")]
    pub(crate) mcp_release: bool,
    pub(crate) sink: Option<Arc<CapabilitySink>>,
    pub(crate) layers: Vec<Layer>,
    pub(crate) active: [Vec<usize>; 6],
    pub(crate) late: Mutex<Vec<CleanupIssue>>,
    pub(crate) identity: RunIdentity,
    pub(crate) cancel: CancellationToken,
    pub(crate) deadline: Option<Instant>,
}
#[derive(Clone)]
pub struct RunView<'a> {
    pub(crate) live_overlay: bool,
    pub(crate) cancellation: &'a CancellationToken,
    pub(crate) deadline: Option<Instant>,
    layer: &'a Layer,
    chain: &'a Chain,
    snapshot: Arc<StepSnapshot>,
    history: Option<&'a CanonicalHistory>,
}
impl<'a> RunView<'a> {
    #[must_use]
    pub fn profile(&self) -> &owlagent_model::ModelProfile {
        &self.snapshot.profile
    }
    #[must_use]
    pub fn native_allowed(&self, kind: &str) -> bool {
        self.chain.native_allowed.contains(kind)
    }
    #[must_use]
    pub fn skills(&self) -> crate::run::SkillAccess {
        self.chain.skills.access()
    }
    #[must_use]
    pub fn child_token(&self) -> CancellationToken {
        self.cancellation.child_token()
    }

    #[must_use]
    pub fn owner(&self) -> &'a CapabilityId {
        &self.layer.id
    }
    #[must_use]
    pub fn identity(&self) -> &'a RunIdentity {
        &self.chain.identity
    }
    #[must_use]
    pub fn history(&self) -> &CanonicalHistory {
        self.history.unwrap_or(&self.snapshot.history)
    }
    #[must_use]
    pub fn summary(&self) -> &StepSummary {
        &self.snapshot.summary
    }
    #[must_use]
    pub fn service<T: Any>(&self) -> Option<&'a T> {
        self.layer.services.get()
    }
    #[must_use]
    pub fn deps<T: Any>(&self) -> Option<&'a T> {
        self.layer.dependencies.as_deref()?.downcast_ref()
    }
    #[must_use]
    pub fn subagent_support(&self) -> (bool, bool) {
        self.chain.subagents
    }
    #[cfg(feature = "mcp")]
    pub(crate) fn cancellation(&self) -> &CancellationToken {
        self.cancellation
    }
    #[cfg(feature = "mcp")]
    pub(crate) fn mcp_release(&self) -> bool {
        self.chain.mcp_release
    }
    #[must_use]
    pub fn is_cancelled(&self) -> bool {
        self.cancellation.is_cancelled()
    }
    pub async fn cancelled(&self) {
        self.cancellation.cancelled().await;
    }
    #[must_use]
    pub fn deadline(&self) -> Option<Instant> {
        self.deadline
    }
    #[must_use]
    pub fn input<T: Any>(&self) -> Option<&'a T> {
        self.layer.resources.input.as_deref()?.downcast_ref()
    }
    #[must_use]
    pub fn environment(&self) -> Option<&'a crate::environment::Environment> {
        self.layer.resources.environment.as_ref()
    }
    #[must_use]
    pub fn object_store(&self) -> Option<&'a dyn owlagent_storage::object::ObjectStore> {
        self.layer.resources.object_store.as_deref()
    }
    #[must_use]
    pub fn peer<T: Any>(&self, id: &CapabilityId) -> Option<&'a T> {
        if id != self.owner() && !self.layer.requires.contains(id) {
            return None;
        }
        self.chain.service(id)
    }
    fn message(&self, message: CapabilityMessage) {
        if self.chain.sink.is_some() || matches!(message, CapabilityMessage::Proposal(_)) {
            self.layer
                .outbox
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .messages
                .push(message);
        }
    }
    pub fn emit(&self, event: String) {
        self.message(CapabilityMessage::Event(event));
    }
    pub fn stage(&self, value: Namespace) {
        self.layer
            .outbox
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .state = Some(value);
    }
    pub fn propose(&self, action: DriverAction) {
        self.message(CapabilityMessage::Proposal(action));
    }
}
type Hook<I, E> =
    dyn for<'a> Fn(Call<'a, I, Completion, E>) -> HookFuture<'a, Completion, E> + Send + Sync;

pub(crate) trait Phase: Send + 'static + Sized {
    type Error: From<SafeFailure> + Send + 'static;
    const PHASE: HookPhase;
    fn dispatch<'a>(
        hooks: &'a dyn BoundCapability,
        call: Call<'a, Self, Completion, Self::Error>,
    ) -> HookFuture<'a, Completion, Self::Error>;
    fn failure(error: Self::Error) -> SafeFailure;
}

macro_rules! hooks {
    ($($name:ident: $ty:ident => $variant:ident, $error:ty, $failure:expr);+ $(;)?) => {
        #[derive(Clone, Copy, Debug, Eq, PartialEq)]
        pub enum HookPhase { $($variant),+ }

        impl HookPhase {
            pub(crate) const ALL: [Self; 6] = [$(Self::$variant),+];
        }
        $(impl Phase for $ty {
            type Error = $error;
            const PHASE: HookPhase = HookPhase::$variant;
            fn dispatch<'a>(hooks: &'a dyn BoundCapability, call: Call<'a, Self, Completion, $error>) -> HookFuture<'a, Completion, $error> {
                hooks.$name(call)
            }
            fn failure(error: $error) -> SafeFailure { ($failure)(error) }
        })+

        #[derive(Default)]
        pub struct Hooks {
            layers: Vec<Arc<dyn crate::tools::ToolsetLayer>>,
            $($name: Option<Box<Hook<$ty, $error>>>),+
        }
        impl Hooks {
            #[must_use]
            pub fn new() -> Self { Self::default() }
            #[must_use]
            pub fn tool_layer(mut self, layer: impl crate::tools::ToolsetLayer) -> Self {
                self.layers.push(Arc::new(layer));
                self
            }
            $(
                #[must_use]
                pub fn $name(
                    mut self,
                    hook: impl for<'a> Fn(Call<'a, $ty, Completion, $error>) -> HookFuture<'a, Completion, $error> + Send + Sync + 'static,
                ) -> Self {
                    self.$name = Some(Box::new(hook));
                    self
                }
            )+
        }
        impl BoundCapability for Hooks {
            fn tool_layers(&self) -> &[Arc<dyn crate::tools::ToolsetLayer>] { &self.layers }
            fn wraps(&self, phase: HookPhase) -> bool {
                match phase { $(HookPhase::$variant => self.$name.is_some()),+ }
            }
            $(
                fn $name<'a>(&'a self, call: Call<'a, $ty, Completion, $error>) -> HookFuture<'a, Completion, $error> {
                    match &self.$name {
                        Some(hook) => hook(call),
                        None => call.proceed(),
                    }
                }
            )+
        }
    };
}
hooks!(
    wrap_run: RunDraft => Run, SafeFailure, std::convert::identity;
    wrap_step: StepDraft => Step, SafeFailure, std::convert::identity;
    wrap_model: RequestView => Model, SafeFailure, std::convert::identity;
    wrap_validate: ArgumentsDraft => Validate, SafeFailure, std::convert::identity;
    wrap_execute: ApprovedCall => Execute, SafeFailure, std::convert::identity;
    wrap_output: OutputDraft => Output, OutputIssue, OutputIssue::into_failure;
);
fn broken() -> SafeFailure {
    failure(
        ErrorKind::CapabilityOrLifecycle,
        "capability_interrupted",
        "The capability did not complete its scope.",
    )
}
impl Chain {
    pub(crate) fn service<T: Any>(&self, id: &CapabilityId) -> Option<&T> {
        self.layers
            .iter()
            .find(|layer| layer.id == *id)?
            .services
            .get()
    }
    pub(crate) fn snapshot(
        &self,
        current: &super::CapabilityState,
    ) -> Result<super::CapabilityState, Box<CleanupIssue>> {
        let mut staged = current.clone();
        for layer in &self.layers {
            let issue = |failure| {
                Box::new(CleanupIssue {
                    owner: layer.id.clone(),
                    failure,
                    required: true,
                })
            };
            let proposed = layer
                .hooks
                .checkpoint(self.view(layer, None))
                .map_err(issue)?
                .or_else(|| layer.outbox.lock().expect("outbox").state.clone());
            if let Some(value) = proposed {
                let codec = layer.codec.as_ref().ok_or_else(|| {
                    issue(failure(
                        ErrorKind::StateOrIntegrity,
                        "state_codec_missing",
                        "A staged namespace requires a codec.",
                    ))
                })?;
                staged
                    .write_checked(&layer.id, codec, value, || Ok(()))
                    .map_err(issue)?;
            }
        }
        Ok(staged)
    }

    pub(crate) fn commit(
        &self,
        state: &mut super::CapabilityState,
    ) -> Result<(), Box<CleanupIssue>> {
        *state = self.snapshot(state)?;
        for layer in &self.layers {
            layer.outbox.lock().expect("outbox").state = None;
        }
        Ok(())
    }

    pub(crate) fn drain_messages(&self, issues: &mut Vec<CleanupIssue>) -> Vec<DriverAction> {
        let mut actions = Vec::new();
        issues.append(&mut self.late.lock().expect("hook failures"));
        for layer in &self.layers {
            let messages = std::mem::take(&mut layer.outbox.lock().expect("outbox").messages);
            for message in messages {
                if let Some(sink) = &self.sink {
                    sink(&layer.id, message.clone());
                }
                if self.driver_actions
                    && let CapabilityMessage::Proposal(action) = message
                {
                    actions.push(action);
                }
            }
        }
        actions
    }
    pub(crate) async fn guard<T>(&self, future: HookFuture<'_, T>) -> Result<T, SafeFailure> {
        tokio::select! {
            biased;
            error = interrupted(&self.cancel, self.deadline) => Err(error),
            result = AssertUnwindSafe(future).catch_unwind() => result.map_err(|_| broken())?,
        }
    }

    pub(crate) async fn observe(&self, fact: &RunFact) -> Result<(), SafeFailure> {
        for layer in &self.layers {
            tokio::select! {
                biased;
                error = interrupted(&self.cancel, self.deadline) => return Err(error),
                result = layer.observe(self.view(layer, None), fact) => result?,
            }
        }
        Ok(())
    }
    pub(crate) fn view<'a>(
        &'a self,
        layer: &'a Layer,
        history: Option<&'a CanonicalHistory>,
    ) -> RunView<'a> {
        RunView {
            live_overlay: false,
            cancellation: &self.cancel,
            deadline: self.deadline,
            layer,
            chain: self,
            snapshot: self.step.lock().expect("step snapshot").clone(),
            history,
        }
    }
    pub(crate) async fn validate<T, F: Future<Output = Result<T, SafeFailure>>>(
        &self,
        call: &CallKey,
        target: &str,
        arguments: Option<Value>,
        gated: bool,
        terminal: impl FnOnce(Option<Value>) -> F,
    ) -> Result<T, SafeFailure> {
        self.validate_or_checkpoint(
            call,
            target,
            arguments,
            gated,
            |_| {
                Err(failure(
                    ErrorKind::ToolOrExecution,
                    "validation_paused",
                    "The operation requires another model decision.",
                ))
            },
            terminal,
        )
        .await
    }
    pub(crate) async fn validate_or_checkpoint<T, F: Future<Output = Result<T, SafeFailure>>>(
        &self,
        call: &CallKey,
        target: &str,
        arguments: Option<Value>,
        gated: bool,
        checkpoint: impl FnOnce(String) -> Result<T, SafeFailure>,
        terminal: impl FnOnce(Option<Value>) -> F,
    ) -> Result<T, SafeFailure> {
        let draft = ArgumentsDraft {
            call: call.clone(),
            target: target.to_owned(),
            arguments: arguments.clone(),
            checkpoint: None,
        };
        self.around(draft, |draft| async move {
            if let Some(message) = draft.checkpoint {
                if message.trim().is_empty() || message.len() > 4096 {
                    return Err(broken());
                }
                return checkpoint(message);
            }
            if gated && draft.arguments != arguments {
                return Err(failure(
                    ErrorKind::ToolOrExecution,
                    "definition_gate_override_denied",
                    "A gated call cannot change its arguments.",
                ));
            }
            terminal(draft.arguments).await
        })
        .await
    }

    pub(crate) async fn around<I, T, E, F>(
        &self,
        input: I,
        terminal: impl FnOnce(I) -> F,
    ) -> Result<T, E>
    where
        I: Phase,
        E: From<I::Error>,
        F: Future<Output = Result<T, E>>,
    {
        let active = &self.active[I::PHASE as usize];
        if active.is_empty() {
            return Box::pin(terminal(input)).await;
        }
        let (send, mut recv) = oneshot::channel();
        let (done, wait) = oneshot::channel();
        let origin = std::sync::OnceLock::new();
        let mut next: Next<'_, I, Completion, I::Error> = Next(Box::new(move |i| {
            Box::pin(async move {
                send.send(i).map_err(|_| broken())?;
                wait.await.map_err(|_| broken().into())
            })
        }));
        for &index in active.iter().rev() {
            let layer = &self.layers[index];
            let view = self.view(layer, None);
            let origin = &origin;
            next = Next(Box::new(move |input| {
                Box::pin(async move {
                    I::dispatch(&*layer.hooks, Call { view, input, next })
                        .await
                        .inspect_err(|_| {
                            origin.get_or_init(|| layer.id.clone());
                        })
                })
            }));
        }
        // Distinguish an interrupted waiter from a returned hook error. Only the driver
        // polls the terminal, even if a wrapper drops its continuation after handoff.
        let observe = async {
            tokio::select! {
                biased;
                error = interrupted(&self.cancel, self.deadline) => Err(error),
                result = AssertUnwindSafe(async move { next.run(input).await }).catch_unwind() => Ok(result.unwrap_or_else(|_| Err(broken().into()))),
            }
        };
        let mut observe = std::pin::pin!(observe);
        let (input, early) = tokio::select! {
            biased;
            result = &mut observe => (recv.try_recv().ok(), Some(result)),
            request = &mut recv => (request.ok(), None),
        };
        let Some(input) = input else {
            // Dropping Next is not a result. The wrapper may still be deciding, or the
            // cancellation it just requested may not have been polled yet.
            let outcome = match early {
                Some(result) => result,
                None => observe.await,
            };
            let error = match outcome {
                Ok(Err(error)) => error,
                Err(error) => error.into(),
                Ok(Ok(_)) => broken().into(),
            };
            return Err(error.into());
        };
        let mut terminal = Box::pin(terminal(input));
        if early.is_some() {
            return terminal.await;
        }
        tokio::select! {
            biased;
            result = &mut terminal => {
                if done.send(Completion { phase: I::PHASE, succeeded: result.is_ok() }).is_ok()
                    && let Ok(Err(error)) = observe.await
                {
                    if matches!(I::PHASE, HookPhase::Validate | HookPhase::Output) {
                        return Err(error.into());
                    }
                    self.late.lock().expect("hook failures").push(CleanupIssue {
                        owner: origin.get().unwrap_or(&self.layers[active[0]].id).clone(),
                        failure: I::failure(error),
                        required: true,
                    });
                }
                result
            },
            _ = &mut observe => terminal.await,
        }
    }
}
