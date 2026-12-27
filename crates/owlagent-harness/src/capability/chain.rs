//! Run-local extension scopes. Only the driver polls the protected terminal operation.
use super::{BoundCapability, CapabilityId, Namespace, Services};
use crate::{
    failure,
    run::{
        RunIdentity, StepFacts,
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

pub type HookFuture<'a, T = Completion> = BoxFuture<'a, Result<T, SafeFailure>>;
/// The continuation is linear. Constructing the future alone does not dispatch work.
/// ```compile_fail
/// use owlagent_harness::capability::{Next,RunDraft};
/// async fn twice(n: Next<'_,RunDraft>, draft:RunDraft) {
///     let _ = n.run(draft.clone()).await;
///     let _ = n.run(draft).await;
/// }
/// ```
pub struct Next<'a, I, O = Completion>(Box<dyn FnOnce(I) -> HookFuture<'a, O> + Send + 'a>);
impl<'a, I, O> Next<'a, I, O> {
    pub fn run(self, input: I) -> HookFuture<'a, O> {
        (self.0)(input)
    }
}
pub struct Call<'a, I, O = Completion> {
    pub view: RunView<'a>,
    pub input: I,
    pub next: Next<'a, I, O>,
}
impl<'a, I, O> Call<'a, I, O> {
    pub fn proceed(self) -> HookFuture<'a, O> {
        self.next.run(self.input)
    }
}
/// An observation, not a provider response, grant or execution receipt.
pub struct Completion {
    succeeded: bool,
}
impl Completion {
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
    pub instructions: Arc<Vec<String>>,
}
impl RequestView {
    pub fn push(&mut self, instruction: impl Into<String>) {
        Arc::make_mut(&mut self.instructions).push(instruction.into());
    }
}
#[derive(Clone)]
pub struct AttemptProjection {
    pub route: owlagent_model::ModelRoute,
    pub instructions: Vec<String>,
}
pub struct ArgumentsDraft {
    pub call: CallKey,
    pub target: String,
    pub arguments: Option<Value>,
}
pub struct ApprovedCall {
    pub(crate) call: CallKey,
    pub(crate) target: String,
}
impl ApprovedCall {
    #[must_use]
    pub fn key(&self) -> &CallKey {
        &self.call
    }
    #[must_use]
    pub fn target(&self) -> &str {
        &self.target
    }
}
pub struct OutputDraft {
    pub invalid_structured_output: bool,
}
#[derive(Clone, Debug)]
pub enum DriverAction {
    Nudge(String),
    RequestHandoff,
    RequestCompaction,
}
#[derive(Clone, Debug)]
pub enum RunFact {
    StepStarted(StepFacts),
    StepFinished(StepFacts),
    HistoryReplaced,
    SurfacePrepared(SurfaceView),
}
#[derive(Clone, Debug, Default)]
pub struct SurfaceView {
    pub tools: Vec<String>,
}
/// A text edit can only address an existing user text part; it cannot introduce a call or reply.
#[derive(Clone, Default)]
pub struct HistoryPatch {
    pub edits: Vec<TextEdit>,
}
#[derive(Clone)]
pub struct TextEdit {
    pub message: usize,
    pub part: usize,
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
    pub(crate) services: Arc<Services>,
    pub(crate) requires: Vec<CapabilityId>,
    pub(crate) resources: OwnerResources,
    pub(crate) codec: Option<super::FrozenCodec>,
    pub(crate) outbox: Mutex<Outbox>,
}
pub(crate) struct Chain {
    pub(crate) sink: Option<Arc<CapabilitySink>>,
    pub(crate) layers: Vec<Layer>,
    pub(crate) identity: RunIdentity,
    pub(crate) cancel: CancellationToken,
    pub(crate) deadline: Option<Instant>,
}
#[derive(Clone, Copy)]
pub struct RunView<'a> {
    layer: &'a Layer,
    chain: &'a Chain,
    history: Option<&'a CanonicalHistory>,
}
impl<'a> RunView<'a> {
    #[must_use]
    pub fn owner(self) -> &'a CapabilityId {
        &self.layer.id
    }
    #[must_use]
    pub fn identity(self) -> &'a RunIdentity {
        &self.chain.identity
    }
    #[must_use]
    pub fn history(self) -> Option<&'a CanonicalHistory> {
        self.history
    }
    #[must_use]
    pub fn is_cancelled(self) -> bool {
        self.chain.cancel.is_cancelled()
    }
    pub async fn cancelled(self) {
        self.chain.cancel.cancelled().await;
    }
    #[must_use]
    pub fn deadline(self) -> Option<Instant> {
        self.chain.deadline
    }
    #[must_use]
    pub fn input<T: Any>(self) -> Option<&'a T> {
        self.layer.resources.input.as_deref()?.downcast_ref()
    }
    #[must_use]
    pub fn environment(self) -> Option<&'a crate::environment::Environment> {
        self.layer.resources.environment.as_ref()
    }
    #[must_use]
    pub fn object_store(self) -> Option<&'a dyn owlagent_storage::object::ObjectStore> {
        self.layer.resources.object_store.as_deref()
    }
    #[must_use]
    pub fn peer<T: Any>(self, id: &CapabilityId) -> Option<&'a T> {
        if id != self.owner() && !self.layer.requires.contains(id) {
            return None;
        }
        self.chain.service(id)
    }
    fn message(self, message: CapabilityMessage) {
        if self.chain.sink.is_some() {
            self.layer
                .outbox
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .messages
                .push(message);
        }
    }
    pub fn emit(self, event: String) {
        self.message(CapabilityMessage::Event(event));
    }
    pub fn stage(self, value: Namespace) {
        self.layer
            .outbox
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .state = Some(value);
    }
    pub fn propose(self, action: DriverAction) {
        self.message(CapabilityMessage::Proposal(action));
    }
}
type Hook<I> = dyn for<'a> Fn(Call<'a, I>) -> HookFuture<'a> + Send + Sync;
macro_rules! hooks {
    ($($name:ident: $ty:ty),+ $(,)?) => {
        #[derive(Default)]
        pub struct Hooks {
            $($name: Option<Box<Hook<$ty>>>),+
        }

        impl Hooks {
            #[must_use]
            pub fn new() -> Self {
                Self::default()
            }

            $(
                #[must_use]
                pub fn $name(
                    mut self,
                    hook: impl for<'a> Fn(Call<'a, $ty>) -> HookFuture<'a> + Send + Sync + 'static,
                ) -> Self {
                    self.$name = Some(Box::new(hook));
                    self
                }
            )+
        }

        impl BoundCapability for Hooks {
            $(
                fn $name<'a>(&'a self, call: Call<'a, $ty>) -> HookFuture<'a> {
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
    wrap_run: RunDraft,
    wrap_step: StepDraft,
    wrap_model: RequestView,
    wrap_validate: ArgumentsDraft,
    wrap_execute: ApprovedCall,
    wrap_output: OutputDraft,
);
type Dispatch<I> = for<'a> fn(&'a dyn BoundCapability, Call<'a, I>) -> HookFuture<'a>;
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
    ) -> Result<super::CapabilityState, SafeFailure> {
        let mut staged = current.clone();
        for layer in &self.layers {
            let proposed = layer
                .hooks
                .checkpoint(self.view(layer, None))?
                .or_else(|| layer.outbox.lock().expect("outbox").state.clone());
            if let Some(value) = proposed {
                let codec = layer.codec.as_ref().ok_or_else(|| {
                    failure(
                        ErrorKind::StateOrIntegrity,
                        "state_codec_missing",
                        "A staged namespace requires a codec.",
                    )
                })?;
                staged.write_checked(&layer.id, codec, value, || Ok(()))?;
            }
        }
        Ok(staged)
    }
    pub(crate) fn drain(&self) {
        for layer in &self.layers {
            let outbox = std::mem::take(&mut *layer.outbox.lock().expect("outbox"));
            if let Some(sink) = &self.sink {
                for message in outbox.messages {
                    sink(&layer.id, message);
                }
            }
        }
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
            self.guard(layer.hooks.observe(self.view(layer, None), fact))
                .await?;
        }
        Ok(())
    }
    pub(crate) fn view<'a>(
        &'a self,
        layer: &'a Layer,
        history: Option<&'a CanonicalHistory>,
    ) -> RunView<'a> {
        RunView {
            layer,
            chain: self,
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
        let draft = ArgumentsDraft {
            call: call.clone(),
            target: target.to_owned(),
            arguments: arguments.clone(),
        };
        self.around(
            draft,
            |h, c| h.wrap_validate(c),
            |draft| async move {
                if gated && draft.arguments != arguments {
                    return Err(failure(
                        ErrorKind::ToolOrExecution,
                        "definition_gate_override_denied",
                        "A gated call cannot change its arguments.",
                    ));
                }
                terminal(draft.arguments).await
            },
        )
        .await
    }

    pub(crate) async fn around<
        I: Send + 'static,
        T,
        E: From<SafeFailure>,
        F: Future<Output = Result<T, E>>,
    >(
        &self,
        input: I,
        dispatch: Dispatch<I>,
        terminal: impl FnOnce(I) -> F,
    ) -> Result<T, E> {
        if self.layers.is_empty() {
            return Box::pin(terminal(input)).await;
        }
        let (send, recv) = oneshot::channel();
        let (done, wait) = oneshot::channel();
        let mut next = Next(Box::new(move |i| {
            Box::pin(async move {
                send.send(i).map_err(|_| broken())?;
                wait.await.map_err(|_| broken())
            })
        }));
        for layer in self.layers.iter().rev() {
            let view = self.view(layer, None);
            next = Next(Box::new(move |input| {
                dispatch(&*layer.hooks, Call { view, input, next })
            }));
        }
        // A timeout/drop in a wrapper can only release the response receiver. The terminal
        // runs on this future, with the driver's own cancellation and settlement protocol.
        let observe = async {
            tokio::select! {
                biased;
                error = interrupted(&self.cancel, self.deadline) => Err(error),
                result = AssertUnwindSafe(async move { next.run(input).await }).catch_unwind() => result.map_err(|_| broken())?,
            }
        };
        let mut observe = std::pin::pin!(observe);
        let mut recv = recv;
        // Complete synchronous scopes in one poll. Yielding between admission and its
        // receipt lets a sibling's cancellation overtake an already answered call.
        let (input, early) = tokio::select! {
            biased;
            result = &mut observe => (recv.try_recv().ok(), Some(result)),
            request = &mut recv => (request.ok(), None),
        };
        let Some(input) = input else {
            return Err(early.and_then(Result::err).unwrap_or_else(broken).into());
        };
        let mut terminal = Box::pin(terminal(input));
        if early.is_some() {
            return terminal.await;
        }
        tokio::select! {
            biased;
            result = &mut terminal => {
                let _ = done.send(Completion { succeeded: result.is_ok() });
                // Post-dispatch hooks are observers. Neither a late error nor a timeout
                // can revoke a completed admission or turn a receipt into a skipped call.
                let _ = observe.await;
                result
            },
            _ = &mut observe => terminal.await,
        }
    }
}
