use std::{
    any::Any,
    collections::VecDeque,
    future::poll_fn,
    pin::Pin,
    task::{Context, Poll},
};

use futures_core::Stream;
use owlagent_core::UsageId;
use owlagent_model::CancellationToken;
use tokio::sync::{mpsc, oneshot};

use super::{
    BindPlan, BoundRun, RunBindings, RunEvent, RunInput, RunOverrides, RunResult, RunResultEvent,
    driver::RunDriver,
    event::{EventHeader, RunObservation},
};
use crate::{
    capability::CapabilityState,
    checkpoint::{CheckpointHandle, RestoreRequest},
    composition::{AcceptedOutput, AgentDefinition},
    steering::{AdmissionOwner, SteeringHandle},
    usage::UsageRecoveryHandle,
};

const QUEUE_CAPACITY: usize = 16;

#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
#[error("the Harness stream closed without delivering a terminal result")]
pub struct StreamTruncated;

type Observation = (EventHeader, RunObservation);
pub(super) struct Finished {
    pub(super) tail: VecDeque<Observation>,
    pub(super) event: RunResultEvent<AcceptedOutput>,
}

/// A single consumer over one lazy, independently owned Run.
pub struct RunStream<O> {
    launch: Option<Box<RunDriver>>,
    events: mpsc::Receiver<Observation>,
    terminal: oneshot::Receiver<Finished>,
    finished: Option<Finished>,
    cancellation: CancellationToken,
    recovery: UsageRecoveryHandle,
    checkpoint: CheckpointHandle,
    steering: SteeringHandle,
    project: fn(AcceptedOutput) -> O,
    done: bool,
}

pub(crate) enum RunStart {
    Fresh(RunInput),
    #[cfg(feature = "realtime")]
    Realtime(RunInput, super::realtime::LiveStart),
    #[cfg(feature = "realtime")]
    RealtimeRestore(RestoreRequest, super::realtime::LiveStart),
    Restore(RestoreRequest),
    ManualCompaction(super::ManualCompaction),
}

pub(super) enum Launch {
    Fresh(Box<BoundRun>, RunInput),
    Restore(Box<BindPlan>, RestoreRequest),
}

impl Launch {
    pub(super) fn deadline(&self) -> Option<std::time::Instant> {
        let live = match self {
            Self::Fresh(bound, _) => &bound.live,
            Self::Restore(plan, _) => &plan.live,
        };
        live.configuration.limits().deadline
    }
}

pub(crate) fn start<O>(
    definition: &AgentDefinition,
    start: RunStart,
    bindings: RunBindings<'_>,
    overrides: RunOverrides,
    project: fn(AcceptedOutput) -> O,
) -> RunStream<O> {
    start_inner(
        definition,
        start,
        bindings,
        overrides,
        project,
        InvocationDependencies::Erased,
    )
}

pub(crate) fn start_typed<O: std::any::Any + Send + Sync>(
    definition: &AgentDefinition,
    start: RunStart,
    bindings: RunBindings<'_>,
    overrides: RunOverrides,
    dependencies: Option<crate::composition::DependencyValue>,
) -> RunStream<O> {
    start_inner(
        definition,
        start,
        bindings,
        overrides,
        typed::<O>,
        InvocationDependencies::Typed(dependencies),
    )
}

enum InvocationDependencies {
    Erased,
    Typed(Option<crate::composition::DependencyValue>),
}

#[expect(
    clippy::too_many_lines,
    reason = "all start modes share stream ownership and admission setup"
)]
fn start_inner<O>(
    definition: &AgentDefinition,
    start: RunStart,
    mut bindings: RunBindings<'_>,
    overrides: RunOverrides,
    project: fn(AcceptedOutput) -> O,
    dependencies: InvocationDependencies,
) -> RunStream<O> {
    let identity = bindings.identity.clone();
    #[cfg(feature = "otel")]
    let otel = definition
        .0
        .otel
        .as_ref()
        .filter(|signals| signals.tracing())
        .map(|_| std::mem::take(&mut bindings.otel));
    #[cfg(any(test, feature = "testing"))]
    let prepared_fixture = bindings.prepared_fixture.take();
    let cancellation = bindings.cancellation.child_token();
    bindings.cancellation = cancellation.clone();
    let recovery = UsageRecoveryHandle::new(UsageId::new(uuid::Uuid::new_v4().to_string()));
    let checkpoint = CheckpointHandle::default();
    let runtime = bindings.execution.runtime.is_some();
    let store = bindings.checkpoint.store.clone();
    #[cfg(feature = "realtime")]
    let mut realtime = None;
    let dependency_conflict = match dependencies {
        InvocationDependencies::Erased => false,
        InvocationDependencies::Typed(dependencies) => {
            let duplicate = bindings.dependencies.is_some();
            bindings.dependencies = dependencies;
            duplicate
        }
    };
    let mut manual_compaction = None;
    let mode = match &start {
        #[cfg(feature = "realtime")]
        RunStart::Realtime(_, live) | RunStart::RealtimeRestore(_, live) => {
            live.check_binding(bindings.model.adapter())
        }
        RunStart::ManualCompaction(_) if bindings.compaction_operator.is_some() => Ok(()),
        RunStart::Fresh(_) | RunStart::Restore(_) | RunStart::ManualCompaction(_) => {
            bindings.model.adapter().unary().map(|_| ())
        }
    };
    let launch = if let Err(error) = mode {
        Err(error)
    } else if dependency_conflict {
        Err(super::configuration::binding_failure(
            "typed_run_dependencies_in_bindings",
            "Use RunBuilder::deps to supply dependencies to a typed Run.",
        ))
    } else {
        match start {
            #[cfg(feature = "realtime")]
            RunStart::Realtime(input, mut live) => {
                live.initial_input = Some(input.key.clone());
                realtime = Some(live);
                definition
                    .bind(bindings, overrides, &CapabilityState::default())
                    .map(|bound| Launch::Fresh(Box::new(bound), input))
            }
            RunStart::Fresh(input) => definition
                .bind(bindings, overrides, &CapabilityState::default())
                .map(|bound| Launch::Fresh(Box::new(bound), input)),
            #[cfg(feature = "realtime")]
            RunStart::RealtimeRestore(request, mut live) => {
                live.initial_input = request.input.as_ref().map(|input| input.key.clone());
                realtime = Some(live);
                BindPlan::resolve(definition.clone(), bindings, overrides)
                    .map(|plan| Launch::Restore(Box::new(plan), request))
            }
            RunStart::Restore(request) => {
                BindPlan::resolve(definition.clone(), bindings, overrides)
                    .map(|plan| Launch::Restore(Box::new(plan), request))
            }
            RunStart::ManualCompaction(action) => {
                let request = RestoreRequest::new(action.cut.clone());
                manual_compaction = Some(action);
                BindPlan::resolve(definition.clone(), bindings, overrides)
                    .map(|plan| Launch::Restore(Box::new(plan), request))
            }
        }
    };
    let steering = AdmissionOwner::new(
        runtime,
        cancellation.clone(),
        launch.as_ref().ok().and_then(Launch::deadline),
        store,
    );
    let handle = steering.0.clone();
    if launch.is_err() {
        steering.close();
    }
    let (tx, events) = mpsc::channel(QUEUE_CAPACITY);
    let (finish, terminal) = oneshot::channel();
    let mut launch = RunDriver::new(
        definition.clone(),
        identity,
        launch,
        #[cfg(feature = "otel")]
        otel,
        #[cfg(any(test, feature = "testing"))]
        prepared_fixture,
        cancellation.clone(),
        recovery.clone(),
        checkpoint.clone(),
        steering,
        tx,
        finish,
    );
    launch.manual_compaction = manual_compaction;
    #[cfg(feature = "realtime")]
    {
        launch.live_start = realtime;
    }
    RunStream {
        launch: Some(Box::new(launch)),
        events,
        terminal,
        finished: None,
        cancellation,
        recovery,
        checkpoint,
        steering: handle,
        project,
        done: false,
    }
}

impl<O> RunStream<O> {
    #[must_use]
    pub fn usage_recovery(&self) -> UsageRecoveryHandle {
        self.recovery.clone()
    }

    #[must_use]
    pub fn checkpoint(&self) -> CheckpointHandle {
        self.checkpoint.clone()
    }

    #[must_use]
    pub fn steering(&self) -> SteeringHandle {
        self.steering.clone()
    }

    /// # Errors
    /// Returns `StreamTruncated` if the driver did not publish a settled local terminal.
    pub async fn collect(mut self) -> Result<RunResult<O>, StreamTruncated> {
        poll_fn(|cx| self.poll_result(cx)).await
    }

    pub(super) fn poll_result(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<RunResult<O>, StreamTruncated>> {
        loop {
            match std::task::ready!(Pin::new(&mut *self).poll_next(cx)) {
                Some(RunEvent::Result(event)) => return Poll::Ready(Ok(event.result)),
                Some(RunEvent::Observation { .. }) => {}
                None => return Poll::Ready(Err(StreamTruncated)),
            }
        }
    }
}

impl<O> Stream for RunStream<O> {
    type Item = RunEvent<O>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        if this.done {
            return Poll::Ready(None);
        }
        if let Some(driver) = this.launch.take() {
            tokio::spawn(driver.drive());
        }
        if this.finished.is_none() {
            match this.events.poll_recv(cx) {
                Poll::Ready(Some((header, observation))) => {
                    return Poll::Ready(Some(RunEvent::Observation {
                        header,
                        observation,
                    }));
                }
                Poll::Pending => return Poll::Pending,
                Poll::Ready(None) => {}
            }
            if let Ok(finished) = std::task::ready!(Pin::new(&mut this.terminal).poll(cx)) {
                this.finished = Some(finished);
            } else {
                this.done = true;
                return Poll::Ready(None);
            }
        }
        let finished = this.finished.as_mut().expect("received terminal packet");
        if let Some((header, observation)) = finished.tail.pop_front() {
            return Poll::Ready(Some(RunEvent::Observation {
                header,
                observation,
            }));
        }
        this.done = true;
        let RunResultEvent { header, result } = this.finished.take().expect("one terminal").event;
        let RunResult {
            mut outcome,
            output,
            public_view,
            public_history,
            usage,
            usage_snapshot,
            pending_usage,
            execution_obligations,
            steering,
            unresolved_primary,
            checkpoint,
            deferred,
            settled_text_prefix,
            ..
        } = result;
        let post_run = outcome.delivered();
        Poll::Ready(Some(RunEvent::Result(Box::new(RunResultEvent {
            header,
            result: RunResult {
                outcome,
                output: output.map(this.project),
                public_view,
                public_history,
                usage,
                usage_snapshot,
                pending_usage,
                execution_obligations,
                steering,
                unresolved_primary,
                checkpoint,
                post_run,
                deferred,
                settled_text_prefix,
            },
        }))))
    }
}

impl<O> Drop for RunStream<O> {
    fn drop(&mut self) {
        self.cancellation.cancel();
    }
}

pub(crate) fn typed<O: Any>(output: AcceptedOutput) -> O {
    output
        .into_typed()
        .unwrap_or_else(|_| unreachable!("typed output was registered as O"))
}

pub(super) async fn next_model(
    model: &mut owlagent_model::ModelStream,
) -> Option<owlagent_model::ModelStreamEvent> {
    poll_fn(|cx| Pin::new(&mut *model).poll_next(cx)).await
}
