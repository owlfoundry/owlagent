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
    BindPlan, BoundRun, HarnessRunEvent, HarnessRunResult, HarnessRunResultEvent, RunBindings,
    RunInput, RunOverrides,
    driver::RunDriver,
    event::{EventHeader, HarnessObservation},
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

type Observation = (EventHeader, HarnessObservation);
pub(super) struct Finished {
    pub(super) tail: VecDeque<Observation>,
    pub(super) event: HarnessRunResultEvent<AcceptedOutput>,
}

/// A single consumer over one lazy, independently owned Run.
pub struct HarnessRunStream<O> {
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
    Restore(RestoreRequest),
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
) -> HarnessRunStream<O> {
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
) -> HarnessRunStream<O> {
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

fn start_inner<O>(
    definition: &AgentDefinition,
    start: RunStart,
    mut bindings: RunBindings<'_>,
    overrides: RunOverrides,
    project: fn(AcceptedOutput) -> O,
    dependencies: InvocationDependencies,
) -> HarnessRunStream<O> {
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
    let launch = if dependency_conflict {
        Err(super::configuration::binding_failure(
            "typed_run_dependencies_in_bindings",
            "Use RunBuilder::deps to supply dependencies to a typed Run.",
        ))
    } else {
        match start {
            #[cfg(feature = "realtime")]
            RunStart::Realtime(input, live) => {
                realtime = Some(live);
                definition
                    .bind(bindings, overrides, &CapabilityState::default())
                    .map(|bound| Launch::Fresh(Box::new(bound), input))
            }
            RunStart::Fresh(input) => definition
                .bind(bindings, overrides, &CapabilityState::default())
                .map(|bound| Launch::Fresh(Box::new(bound), input)),
            RunStart::Restore(request) => {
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
    let launch = RunDriver::new(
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
    #[cfg(feature = "realtime")]
    let launch = {
        let mut launch = launch;
        launch.live_start = realtime;
        launch
    };
    HarnessRunStream {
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

impl<O> HarnessRunStream<O> {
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
    pub async fn collect(mut self) -> Result<HarnessRunResult<O>, StreamTruncated> {
        poll_fn(|cx| self.poll_result(cx)).await
    }

    pub(super) fn poll_result(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<HarnessRunResult<O>, StreamTruncated>> {
        loop {
            match std::task::ready!(Pin::new(&mut *self).poll_next(cx)) {
                Some(HarnessRunEvent::Result(event)) => return Poll::Ready(Ok(event.result)),
                Some(HarnessRunEvent::Observation { .. }) => {}
                None => return Poll::Ready(Err(StreamTruncated)),
            }
        }
    }
}

impl<O> Stream for HarnessRunStream<O> {
    type Item = HarnessRunEvent<O>;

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
                    return Poll::Ready(Some(HarnessRunEvent::Observation {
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
            return Poll::Ready(Some(HarnessRunEvent::Observation {
                header,
                observation,
            }));
        }
        this.done = true;
        let HarnessRunResultEvent { header, result } =
            this.finished.take().expect("one terminal").event;
        let HarnessRunResult {
            mut outcome,
            output,
            public_view,
            history,
            usage,
            usage_snapshot,
            pending,
            execution_obligations,
            steering,
            unresolved_primary,
            checkpoint,
            deferred,
            ..
        } = result;
        let post_run = outcome.delivered();
        Poll::Ready(Some(HarnessRunEvent::Result(Box::new(
            HarnessRunResultEvent {
                header,
                result: HarnessRunResult {
                    outcome,
                    output: output.map(this.project),
                    public_view,
                    history,
                    usage,
                    usage_snapshot,
                    pending,
                    execution_obligations,
                    steering,
                    unresolved_primary,
                    checkpoint,
                    post_run,
                    deferred,
                },
            },
        ))))
    }
}

impl<O> Drop for HarnessRunStream<O> {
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
