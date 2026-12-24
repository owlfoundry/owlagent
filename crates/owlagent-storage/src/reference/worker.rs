use std::thread;

use tokio::sync::{mpsc, oneshot, watch};

use crate::StoreError;

const QUEUE_CAPACITY: usize = 16;

type Job<T> = Box<dyn FnOnce(&mut T) + Send>;

enum Command<T> {
    Run(Job<T>),
    Close,
}

/// All mutable store state, including the directory lease, lives on the owner thread.
pub(super) struct Worker<T> {
    sender: mpsc::Sender<Command<T>>,
    finished: watch::Receiver<()>,
}

impl<T: 'static> Worker<T> {
    pub(super) async fn open(
        initialize: impl FnOnce() -> Result<T, StoreError> + Send + 'static,
    ) -> Result<Self, StoreError> {
        let (sender, receiver) = mpsc::channel(QUEUE_CAPACITY);
        let (ready, initialized) = oneshot::channel();
        let (done, finished) = watch::channel(());
        thread::Builder::new()
            .name("owlagent-storage".into())
            .spawn(move || {
                // Signal completion after both the state and the command channel drop,
                // including during panic unwinding.
                let _done = done;
                let mut receiver = receiver;
                match initialize() {
                    Ok(mut state) => {
                        if ready.send(Ok(())).is_ok() {
                            while let Some(Command::Run(job)) = receiver.blocking_recv() {
                                job(&mut state);
                            }
                        }
                        receiver.close();
                        drop(state);
                    }
                    Err(error) => {
                        let _ = ready.send(Err(error));
                    }
                }
            })
            .map_err(|_| StoreError::Io)?;
        initialized.await.map_err(|_| StoreError::Io)??;
        Ok(Self { sender, finished })
    }

    pub(super) async fn call<R: Send + 'static>(
        &self,
        run: impl FnOnce(&mut T) -> Result<R, StoreError> + Send + 'static,
    ) -> Result<R, StoreError> {
        let (reply, result) = oneshot::channel();
        self.sender
            .send(Command::Run(Box::new(move |state| {
                let _ = reply.send(run(state));
            })))
            .await
            .map_err(|_| StoreError::Unavailable)?;
        result.await.map_err(|_| StoreError::OutcomeUnknown)?
    }

    pub(super) async fn close(&self) {
        let _ = self.sender.send(Command::Close).await;
        // The sender is dropped only after the owner's state and lease are gone.
        let _ = self.finished.clone().changed().await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn lost_reply_is_unknown_after_admission() {
        let worker = Worker::open(|| Ok(())).await.unwrap();
        let result = worker
            .call::<()>(|()| panic!("owner exits before replying"))
            .await;
        assert_eq!(result, Err(StoreError::OutcomeUnknown));
        worker.close().await;
        assert_eq!(worker.call(|()| Ok(())).await, Err(StoreError::Unavailable));
    }
}
