use std::{
    any::Any,
    collections::VecDeque,
    future::poll_fn,
    pin::Pin,
    task::{Context, Poll},
};

use futures_core::Stream;
use futures_util::StreamExt;
use owlagent_core::UsageId;
use owlagent_model::CancellationToken;
use tokio::sync::{mpsc, oneshot};

use super::{
    HarnessRunEvent, HarnessRunResult, HarnessRunResultEvent, RunBindings, RunInput, RunOverrides,
    driver::RunDriver,
    event::{EventHeader, HarnessObservation},
    lifecycle::RunDisposition,
};
use crate::{
    capability::CapabilityState,
    composition::{AcceptedOutput, AgentDefinition},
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
    launch: Option<RunDriver>,
    events: mpsc::Receiver<Observation>,
    terminal: oneshot::Receiver<Finished>,
    finished: Option<Finished>,
    cancellation: CancellationToken,
    recovery: UsageRecoveryHandle,
    project: fn(AcceptedOutput) -> O,
    done: bool,
}

pub(crate) fn start<O>(
    definition: &AgentDefinition,
    input: RunInput,
    mut bindings: RunBindings<'_>,
    overrides: RunOverrides,
    project: fn(AcceptedOutput) -> O,
) -> HarnessRunStream<O> {
    let identity = bindings.identity.clone();
    let cancellation = bindings.cancellation.child_token();
    bindings.cancellation = cancellation.clone();
    let recovery = UsageRecoveryHandle::new(UsageId::new(uuid::Uuid::new_v4().to_string()));
    let bound = definition
        .bind(bindings, overrides, &CapabilityState::default())
        .map_err(|error| {
            if cancellation.is_cancelled() {
                RunDisposition::Cancelled
            } else {
                RunDisposition::Failed(error)
            }
        });
    let (tx, events) = mpsc::channel(QUEUE_CAPACITY);
    let (finish, terminal) = oneshot::channel();
    let launch = Some(RunDriver::new(
        definition.clone(),
        identity,
        input,
        bound,
        cancellation.clone(),
        recovery.clone(),
        tx,
        finish,
    ));
    HarnessRunStream {
        launch,
        events,
        terminal,
        finished: None,
        cancellation,
        recovery,
        project,
        done: false,
    }
}

impl<O> HarnessRunStream<O> {
    #[must_use]
    pub fn usage_recovery(&self) -> UsageRecoveryHandle {
        self.recovery.clone()
    }

    /// # Errors
    /// Returns `StreamTruncated` if the driver did not publish a settled local terminal.
    pub async fn collect(mut self) -> Result<HarnessRunResult<O>, StreamTruncated> {
        while let Some(event) = self.next().await {
            if let HarnessRunEvent::Result(event) = event {
                return Ok(event.result);
            }
        }
        Err(StreamTruncated)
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
                    post_run,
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
