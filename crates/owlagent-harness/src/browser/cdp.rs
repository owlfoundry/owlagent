use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
};

use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::{
    sync::{Semaphore, oneshot},
    time::{Instant, timeout_at},
};
use tokio_util::sync::CancellationToken;

use super::{BrowserError, CDP_BYTES, CdpSendPermit, CdpTransport};

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Envelope {
    id: Option<u64>,
    session_id: Option<Arc<str>>,
    method: Option<String>,
    #[serde(default)]
    params: Value,
    result: Option<Value>,
    error: Option<ProtocolError>,
}

#[derive(Deserialize)]
struct ProtocolError {
    code: i64,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Outgoing<'a> {
    id: u64,
    method: &'a str,
    params: &'a Value,
    #[serde(skip_serializing_if = "Option::is_none")]
    session_id: Option<&'a str>,
}

pub(super) type ResultValue = Result<Value, BrowserError>;
pub(super) type LateReply = Box<dyn FnOnce(&ResultValue) + Send>;
pub(super) type Events = Arc<dyn Fn(Option<&str>, &str, Value) + Send + Sync>;
pub(super) type Admission =
    Box<dyn for<'a> FnOnce(&mut super::transport::Commit<'a>) -> Result<(), BrowserError> + Send>;

// A client has exactly one immutable generation. Commands never migrate to a
// replacement client. Flat target sessions are part of the correlation key.
#[derive(Clone, Hash, PartialEq, Eq)]
struct Key(Option<Arc<str>>, u64);

struct Pending {
    reply: oneshot::Sender<ResultValue>,
    late: Option<LateReply>,
}

pub(super) struct CdpClient {
    transport: Arc<dyn CdpTransport>,
    retired: CancellationToken,
    pending: Arc<Mutex<HashMap<Key, Pending>>>,
    next: AtomicU64,
    slots: Semaphore,
    writer: tokio::sync::Mutex<()>,
}

impl CdpClient {
    pub fn new(
        transport: Arc<dyn CdpTransport>,
        events: Events,
        on_retire: impl FnOnce() + Send + 'static,
    ) -> Arc<Self> {
        let client = Arc::new(Self {
            transport: transport.clone(),
            retired: CancellationToken::new(),
            pending: Arc::default(),
            next: AtomicU64::new(1),
            slots: Semaphore::new(64),
            writer: tokio::sync::Mutex::new(()),
        });
        let weak = Arc::downgrade(&client);
        let retired = client.retired.clone();
        tokio::spawn(async move {
            loop {
                let incoming = tokio::select! {
                    biased;
                    () = retired.cancelled() => break,
                    val = transport.recv() => val,
                };
                let Ok(Some(text)) = incoming else { break };
                if text.len() > CDP_BYTES {
                    break;
                }
                let Ok(message) = serde_json::from_str::<Envelope>(&text) else {
                    break;
                };
                if let Some(client) = weak.upgrade() {
                    if let Some(id) = message.id {
                        if message.method.is_some() {
                            break;
                        }
                        client.reply(
                            &Key(message.session_id, id),
                            match (message.result, message.error) {
                                (Some(result), None) => Ok(result),
                                (None, Some(error)) if matches!(error.code, -32601 | -32602) => {
                                    Err(BrowserError::refused("browser_cdp_command_rejected"))
                                }
                                (None, Some(_)) => {
                                    Err(BrowserError::dispatched("browser_cdp_command_failed"))
                                }
                                _ => break,
                            },
                        );
                    } else if let Some(method) = message.method {
                        events(message.session_id.as_deref(), &method, message.params);
                    } else {
                        break;
                    }
                } else {
                    break;
                }
            }
            on_retire();
            retired.cancel();
            if let Some(client) = weak.upgrade() {
                let pending =
                    std::mem::take(&mut *client.pending.lock().expect("pending CDP lock"));
                drop(pending);
            }
            let _ = tokio::time::timeout(super::COMMAND_TIMEOUT, transport.close()).await;
        });
        client
    }

    fn reply(&self, key: &Key, result: ResultValue) {
        let pending = self.pending.lock().expect("pending CDP lock").remove(key);
        if let Some(Pending { reply, late }) = pending {
            if let Some(late) = late {
                late(&result);
            }
            let _ = reply.send(result);
        }
    }

    pub fn retire(&self) {
        self.retired.cancel();
    }

    #[expect(
        clippy::too_many_lines,
        reason = "one deadline and send disposition govern command ownership"
    )]
    pub async fn command(&self, command: Command<'_>) -> ResultValue {
        let Command {
            session,
            method,
            params,
            deadline,
            cancel,
            dialog,
            admission,
            late,
        } = command;
        let rejected = || BrowserError::refused("browser_disconnected");
        let timeout = || BrowserError::refused("browser_deadline");
        let cancelled = || BrowserError::refused("browser_cancelled");
        let _slot = tokio::select! {
            biased;
            () = self.retired.cancelled() => return Err(rejected()),
            () = cancel.cancelled() => return Err(cancelled()),
            slot = timeout_at(deadline, self.slots.acquire()) => slot.map_err(|_| timeout())?.map_err(|_| rejected())?,
        };
        let id = self
            .next
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |id| id.checked_add(1))
            .map_err(|_| rejected())?;
        let key = Key(session.cloned(), id);
        let body = serde_json::to_string(&Outgoing {
            id,
            method,
            params: &params,
            session_id: session.map(AsRef::as_ref),
        })
        .map_err(|_| BrowserError::refused("browser_cdp_invalid_command"))?;
        if body.len() > CDP_BYTES {
            return Err(BrowserError::refused("browser_cdp_message_limit"));
        }
        let (reply_tx, mut reply_rx) = oneshot::channel();
        {
            let mut pending = self.pending.lock().expect("pending CDP lock");
            if pending.len() >= 256 {
                self.retire();
                return Err(rejected());
            }
            pending.insert(
                key.clone(),
                Pending {
                    reply: reply_tx,
                    late,
                },
            );
        }
        let sent = Arc::new(AtomicBool::new(false));
        let pending_guard = PendingGuard {
            owner: self,
            key: key.clone(),
            sent: sent.clone(),
        };
        let permit = CdpSendPermit(Box::new({
            let sent = sent.clone();
            let cancel = cancel.clone();
            let retired = self.retired.clone();
            let dialog = dialog.cloned();
            let pending = self.pending.clone();
            move |commit| {
                let check = || {
                    if retired.is_cancelled() {
                        Err(rejected())
                    } else if cancel.is_cancelled() {
                        Err(cancelled())
                    } else if Instant::now() >= deadline {
                        Err(timeout())
                    } else if dialog.as_ref().is_some_and(CancellationToken::is_cancelled) {
                        Err(BrowserError::refused("browser_dialog_pending"))
                    } else {
                        Ok(())
                    }
                };
                // Reply and interruption both serialize with the complete admission,
                // including the in-flight accounting around the carrier write.
                let pending = pending.lock().expect("pending CDP lock");
                check()?;
                if !pending.contains_key(&key) {
                    return Err(cancelled());
                }
                admission(&mut || {
                    check()?;
                    sent.store(true, Ordering::Release);
                    let result = commit();
                    if matches!(result, Err(error) if error.dispatch == super::Dispatch::NotDispatched)
                    {
                        // The carrier proved that its final send boundary was never crossed.
                        sent.store(false, Ordering::Release);
                    }
                    result
                })
            }
        }));
        let write = async {
            let _writer = self.writer.lock().await;
            self.transport.send(body, permit).await
        };
        tokio::select! {
            biased;
            () = self.retired.cancelled() => return Err(pending_guard.interrupt("browser_disconnected")),
            () = cancel.cancelled() => return Err(pending_guard.interrupt_write("browser_cancelled")),
            result = timeout_at(deadline, write) => match result {
                Ok(Ok(())) => {},
                Ok(Err(error)) => {
                    if error.reason == "browser_disconnected" {
                        self.retire();
                        return Err(pending_guard.interrupt("browser_disconnected"));
                    }
                    return Err(error);
                }
                Err(_) => return Err(pending_guard.interrupt_write("browser_deadline")),
            }
        }
        let dialog_cancelled = async {
            match dialog {
                Some(token) => token.cancelled().await,
                None => std::future::pending().await,
            }
        };
        tokio::select! {
            biased;
            result = &mut reply_rx => result.unwrap_or_else(|_| Err(pending_guard.interrupt("browser_disconnected"))),
            () = dialog_cancelled => Err(pending_guard.interrupt("browser_dialog_pending")),
            () = self.retired.cancelled() => Err(pending_guard.interrupt("browser_disconnected")),
            () = cancel.cancelled() => Err(pending_guard.interrupt("browser_cancelled")),
            () = tokio::time::sleep_until(deadline) => Err(pending_guard.interrupt("browser_deadline")),
        }
    }
}

impl Drop for CdpClient {
    fn drop(&mut self) {
        self.retired.cancel();
    }
}

struct PendingGuard<'a> {
    owner: &'a CdpClient,
    key: Key,
    sent: Arc<AtomicBool>,
}

impl PendingGuard<'_> {
    fn interrupt(&self, reason: &'static str) -> BrowserError {
        let mut pending = self.owner.pending.lock().expect("pending CDP lock");
        if self.sent.load(Ordering::Acquire) {
            BrowserError::unknown(reason)
        } else {
            let unsent = pending.remove(&self.key);
            drop(pending);
            drop(unsent);
            BrowserError::refused(reason)
        }
    }

    fn interrupt_write(&self, reason: &'static str) -> BrowserError {
        let error = self.interrupt(reason);
        if error.dispatch == super::Dispatch::Unknown {
            self.owner.retire();
        }
        error
    }
}

impl Drop for PendingGuard<'_> {
    fn drop(&mut self) {
        self.interrupt("browser_cancelled");
    }
}

pub(super) struct Command<'a> {
    pub session: Option<&'a Arc<str>>,
    pub method: &'a str,
    pub params: Value,
    pub deadline: Instant,
    pub cancel: &'a CancellationToken,
    pub dialog: Option<&'a CancellationToken>,
    pub admission: Admission,
    pub late: Option<LateReply>,
}
