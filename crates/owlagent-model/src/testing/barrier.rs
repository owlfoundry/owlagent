use tokio::sync::oneshot;

use crate::CancellationToken;

/// Deterministic control of a paused source. Dropping either side wakes its peer.
#[derive(Debug)]
pub struct StepBarrier {
    arrived: oneshot::Receiver<()>,
    release: Option<oneshot::Sender<()>>,
}

/// The stream-side half of a `StepBarrier`.
#[derive(Debug)]
pub struct StepWaiter {
    arrived: oneshot::Sender<()>,
    release: oneshot::Receiver<()>,
}

impl StepBarrier {
    #[must_use]
    pub fn pair() -> (Self, StepWaiter) {
        let (arrived_tx, arrived) = oneshot::channel();
        let (release, release_rx) = oneshot::channel();
        (
            Self {
                arrived,
                release: Some(release),
            },
            StepWaiter {
                arrived: arrived_tx,
                release: release_rx,
            },
        )
    }

    /// Resolves only after a pull reaches the pause, or when the source is fenced and dropped.
    ///
    /// # Errors
    /// The source was dropped before reaching this pause.
    pub async fn arrived(&mut self) -> Result<(), oneshot::error::RecvError> {
        (&mut self.arrived).await
    }

    /// Unblocks an arrived (or future) pause. Returns false if the peer is gone or already released.
    pub fn release(&mut self) -> bool {
        self.release
            .take()
            .is_some_and(|sender| sender.send(()).is_ok())
    }
}

impl StepWaiter {
    pub(crate) async fn wait(self, cancel: &CancellationToken) -> bool {
        let _ = self.arrived.send(());
        tokio::select! {
            biased;
            () = cancel.cancelled() => false,
            result = self.release => result.is_ok(),
        }
    }
}
