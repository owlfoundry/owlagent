//! One lazy OS process per SDK sandbox session. The daemon never executes Python.
mod callbacks;
mod pipe;
use callbacks::Callbacks;
use owlagent::{
    BoxFuture,
    harness::capability::codeact::{
        CodeActFault as Fault, CodeActLimits as Limits, CodeActRequest, CodeActRuntime,
        CodeActSession,
    },
};
use owlagent_protocol::worker::{self, Body, Method, Mode};
use pipe::Worker;
use serde_json::Value;
use std::{
    ffi::OsString,
    path::PathBuf,
    sync::{Arc, Mutex, Weak},
};
use tokio::sync::Mutex as AsyncMutex;
use tokio_util::sync::CancellationToken;

type Result<T> = std::result::Result<T, Fault>;
#[derive(Clone)]
pub struct WorkerCommand {
    pub program: PathBuf,
    pub args: Vec<OsString>,
}

pub struct SubprocessCodeActRuntime {
    command: WorkerCommand,
    sessions: Mutex<Vec<Weak<SubprocessCodeActSession>>>,
    shutdown: CancellationToken,
}

impl SubprocessCodeActRuntime {
    #[must_use]
    pub fn new(command: WorkerCommand) -> Self {
        Self {
            command,
            sessions: Mutex::default(),
            shutdown: CancellationToken::new(),
        }
    }

    /// Stop admissions and wait for every live child, including idle REPLs.
    pub async fn shutdown(&self) {
        self.shutdown.cancel();
        let sessions = std::mem::take(
            &mut *self
                .sessions
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        );
        for session in sessions.into_iter().filter_map(|session| session.upgrade()) {
            session.close().await;
        }
    }
}

impl CodeActRuntime for SubprocessCodeActRuntime {
    fn supports(&self, limits: Limits) -> bool {
        !limits.wall_time.is_zero()
            && limits.memory_bytes > 0
            && limits.recursion_depth > 0
            && limits.concurrency > 0
            && limits.concurrency <= tokio::sync::Semaphore::MAX_PERMITS
            && frame_limit(limits).is_some()
    }

    fn open(&self, limits: Limits) -> Result<Arc<dyn CodeActSession>> {
        let mut sessions = self.sessions.lock().map_err(|_| Fault::Script)?;
        if !self.supports(limits) || self.shutdown.is_cancelled() {
            return Err(Fault::Unsupported);
        }
        let session = Arc::new(SubprocessCodeActSession {
            limits,
            command: self.command.clone(),
            closed: self.shutdown.child_token(),
            process: Arc::default(),
        });
        sessions.retain(|s| s.strong_count() > 0);
        sessions.push(Arc::downgrade(&session));
        Ok(session)
    }
}

fn frame_limit(l: Limits) -> Option<usize> {
    l.source_bytes
        .max(l.argument_bytes)
        .max(l.result_bytes)
        .max(l.output_bytes)
        .checked_add(16 * 1024)
}

pub struct SubprocessCodeActSession {
    command: WorkerCommand,
    limits: Limits,
    closed: CancellationToken,
    process: Arc<AsyncMutex<Option<Worker>>>,
}

impl CodeActSession for SubprocessCodeActSession {
    fn evaluate(&self, request: CodeActRequest) -> BoxFuture<'static, Result<Value>> {
        let (command, limits, closed, process) = (
            self.command.clone(),
            self.limits,
            self.closed.clone(),
            self.process.clone(),
        );
        Box::pin(async move {
            if limits != request.limits || request.source.len() > limits.source_bytes {
                return Err(Fault::Unsupported);
            }
            let mut slot = process.try_lock_owned().map_err(|_| Fault::Script)?;
            if closed.is_cancelled() {
                return Err(Fault::Script);
            }
            // The harness may drop the evaluation future on interruption. Keep ownership of
            // the slot until wait() finishes, so close() is a real join barrier.
            let dropped = CancellationToken::new();
            let _guard = dropped.clone().drop_guard();
            tokio::spawn(async move {
                let mut callbacks = Callbacks::new(request.callbacks.clone(), limits);
                let mode = if request.inputs.is_null() {
                    Mode::Repl
                } else {
                    Mode::Program
                };
                let cancel = request.cancellation.clone();
                let deadline = tokio::time::Instant::from_std(request.deadline)
                    .min(tokio::time::Instant::now() + limits.wall_time);
                let answer = tokio::select! {
                    biased;
                    () = closed.cancelled() => Err(Fault::Script),
                    () = cancel.cancelled() => Err(Fault::Script),
                    () = dropped.cancelled() => Err(Fault::Script),
                    () = tokio::time::sleep_until(deadline) => Err(Fault::Script),
                    result = run(&mut slot, &command, mode, request, &mut callbacks) => result,
                };
                callbacks.seal();
                if answer.is_err() || mode == Mode::Program || cancel.is_cancelled() {
                    closed.cancel();
                    if let Some(mut worker) = slot.take() {
                        worker.kill_join().await;
                    }
                }
                callbacks.close().await;
                answer
            })
            .await
            .map_err(|_| Fault::Script)?
        })
    }

    fn close(&self) -> BoxFuture<'static, ()> {
        self.closed.cancel();
        let process = self.process.clone();
        Box::pin(async move {
            let mut slot = process.lock().await;
            if let Some(mut worker) = slot.take() {
                worker.kill_join().await;
            }
        })
    }
}

async fn run(
    slot: &mut Option<Worker>,
    command: &WorkerCommand,
    mode: Mode,
    request: CodeActRequest,
    callbacks: &mut Callbacks,
) -> Result<Value> {
    let l = request.limits;
    let catalog = callbacks.catalog()?;
    if slot.is_none() {
        let frame_bytes = frame_limit(l).ok_or(Fault::Unsupported)?;
        let worker =
            slot.insert(Worker::spawn(command, frame_bytes).map_err(|_| Fault::Unsupported)?);
        let limits = worker::Limits {
            memory_bytes: l.memory_bytes,
            recursion_depth: l.recursion_depth,
            wall_time: l.wall_time,
            frame_bytes,
        };
        worker
            .send(1, Body::Request(Method::Init { mode, limits }))
            .await?;
        let reply = worker.read().await?;
        if reply.id != 1 || !matches!(reply.body, Body::Reply { .. }) {
            return Err(Fault::Script);
        }
    }
    let worker = slot.as_mut().ok_or(Fault::Script)?;
    worker
        .send(
            2,
            Body::Request(Method::Evaluate {
                source: request.source,
                inputs: request.inputs,
                catalog,
            }),
        )
        .await?;
    loop {
        let rpc = worker.read().await?;
        match rpc.body {
            Body::Request(method) => {
                let Some(result) = callbacks.dispatch(method, &mut worker.keys).await? else {
                    return Ok(Value::Null);
                };
                worker.send(rpc.id, Body::Reply { result }).await?;
            }
            Body::Reply { result } if rpc.id == 2 => {
                callbacks.finish()?;
                return Ok(result);
            }
            Body::Failure { error } if rpc.id == 2 => {
                return Err(match error.message {
                    worker::Failure::MemoryLimit => Fault::MemoryLimit,
                    worker::Failure::RecursionLimit => Fault::RecursionLimit,
                    worker::Failure::OutputLimit => Fault::OutputLimit,
                    worker::Failure::Script => Fault::Script,
                });
            }
            _ => return Err(Fault::Script),
        }
    }
}
