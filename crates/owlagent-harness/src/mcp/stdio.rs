use std::{collections::BTreeMap, path::PathBuf};

use super::{
    McpLimits,
    wire::{Fault, Frames, Request},
};

/// The Host supplies an absolute executable and the entire process environment. The stdio
/// server is trusted to keep its descendants in the owned process group.
pub struct StdioBinding {
    pub executable: PathBuf,
    pub arguments: Vec<String>,
    pub environment: BTreeMap<String, String>,
    pub working_directory: Option<PathBuf>,
}

#[cfg(unix)]
mod native {
    use std::{
        collections::HashMap,
        process::Stdio as Pipe,
        sync::{Arc, Mutex},
        time::Duration,
    };

    use futures_util::stream;
    use serde_json::{Value, json};
    use tokio::{
        io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
        process::Command,
        sync::{broadcast, mpsc, oneshot, watch},
    };

    use super::{Fault, Frames, McpLimits, Request, StdioBinding};

    type Pending = Arc<Mutex<HashMap<u64, mpsc::Sender<Value>>>>;

    pub(in crate::mcp) struct Stdio {
        send: mpsc::Sender<Vec<u8>>,
        pending: Pending,
        notifications: broadcast::Sender<Value>,
        close: Arc<Mutex<Option<oneshot::Sender<()>>>>,
        closed: watch::Receiver<Option<bool>>,
    }

    impl Stdio {
        #[expect(
            clippy::too_many_lines,
            reason = "own native stdin, drains and process-group reaping together"
        )]
        pub fn start(binding: StdioBinding, limits: &McpLimits) -> Result<Self, Fault> {
            if !binding.executable.is_absolute()
                || binding
                    .working_directory
                    .as_ref()
                    .is_some_and(|dir| !dir.is_absolute())
            {
                return Err(Fault::Refused);
            }
            let mut command = Command::new(binding.executable);
            command
                .args(binding.arguments)
                .env_clear()
                .envs(binding.environment)
                .stdin(Pipe::piped())
                .stdout(Pipe::piped())
                .stderr(Pipe::piped())
                .process_group(0);
            if let Some(dir) = binding.working_directory {
                command.current_dir(dir);
            }
            let mut child = command.spawn().map_err(|_| Fault::Refused)?;
            let pid = child.id().expect("spawned child");
            let mut stdin = child.stdin.take().expect("piped stdin");
            let mut stdout = BufReader::new(child.stdout.take().expect("piped stdout"));
            let mut stderr = child.stderr.take().expect("piped stderr");
            let (send, mut outgoing) = mpsc::channel::<Vec<u8>>(32);
            let (notifications, _) = broadcast::channel::<Value>(32);
            let pending = Pending::default();
            let (close, mut closing) = oneshot::channel();
            let (settled, closed) = watch::channel(None);
            let max_frame = limits.max_frame_bytes;
            let readers = pending.clone();
            let events = notifications.clone();
            let mut input = tokio::spawn(async move {
                while let Some(mut bytes) = outgoing.recv().await {
                    bytes.push(b'\n');
                    stdin.write_all(&bytes).await?;
                    stdin.flush().await?;
                }
                stdin.shutdown().await
            });
            let mut output = tokio::spawn(async move {
                let mut line = Vec::new();
                loop {
                    let chunk = stdout.fill_buf().await.ok()?;
                    if chunk.is_empty() {
                        return None::<()>;
                    }
                    let end = chunk.iter().position(|b| *b == b'\n');
                    let count = end.unwrap_or(chunk.len());
                    if count > max_frame - line.len() {
                        return None;
                    }
                    line.extend_from_slice(&chunk[..count]);
                    stdout.consume(count + usize::from(end.is_some()));
                    if end.is_none() {
                        continue;
                    }
                    let frame = serde_json::from_slice::<Value>(&line).ok()?;
                    line.clear();
                    if let Some(id) = frame["id"].as_u64() {
                        if let Some(sender) = readers.lock().expect("MCP routes").get(&id) {
                            let _ = sender.try_send(frame);
                        }
                    } else if frame["method"].is_string() {
                        let _ = events.send(frame);
                    }
                }
            });
            let errors = tokio::spawn(async move {
                let _ = tokio::io::copy(&mut stderr, &mut tokio::io::sink()).await;
            });
            let routes = pending.clone();
            tokio::spawn(async move {
                let (join_input, join_output) = tokio::select! {
                    _ = &mut closing => (true, true),
                    _ = &mut input => (false, true),
                    _ = &mut output => (true, false),
                };
                routes.lock().expect("MCP routes").clear();
                if join_input {
                    input.abort();
                    let _ = input.await;
                }
                let target = format!("-{pid}");
                // Keep the leader unreaped until after the group signal to fence PID reuse.
                let _ = signal("-TERM", &target).await;
                tokio::time::sleep(Duration::from_millis(100)).await;
                let killed = signal("-KILL", &target).await;
                let gone = killed || !signal("-0", &target).await;
                if !gone {
                    let _ = child.start_kill();
                }
                let reaped = tokio::time::timeout(Duration::from_secs(2), child.wait())
                    .await
                    .is_ok_and(|result| result.is_ok());
                if join_output {
                    output.abort();
                    let _ = output.await;
                }
                errors.abort();
                let _ = errors.await;
                settled.send_replace(Some(gone && reaped));
            });
            Ok(Self {
                send,
                pending,
                notifications,
                close: Arc::new(Mutex::new(Some(close))),
                closed,
            })
        }

        pub fn open(&self, request: &Request, limits: &McpLimits) -> Result<Frames, Fault> {
            let bytes = super::super::wire::bytes(&request.value, limits.max_frame_bytes)?;
            let (sender, receiver) = mpsc::channel(1);
            let route = Route {
                id: request.id,
                pending: self.pending.clone(),
            };
            self.pending
                .lock()
                .expect("MCP routes")
                .insert(request.id, sender);
            let events = (request.value["method"] == "subscriptions/listen")
                .then(|| self.notifications.subscribe());
            self.send.try_send(bytes).map_err(|_| Fault::Refused)?;
            Ok(Box::pin(stream::unfold(
                (receiver, events, route),
                |(mut receiver, mut events, route)| async move {
                    let frame = if let Some(events) = &mut events {
                        tokio::select! {
                            reply = receiver.recv() => reply?,
                            event = events.recv() => event.ok()?,
                        }
                    } else {
                        receiver.recv().await?
                    };
                    Some((Ok(frame), (receiver, events, route)))
                },
            )))
        }

        pub fn cancel(&self, id: u64) {
            let message = json!({"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":id}});
            if let Ok(bytes) = serde_json::to_vec(&message) {
                let _ = self.send.try_send(bytes);
            }
        }

        pub async fn close(&self) -> bool {
            if let Some(close) = self.close.lock().expect("MCP stdio close").take() {
                let _ = close.send(());
            }
            let mut closed = self.closed.clone();
            closed
                .wait_for(Option::is_some)
                .await
                .is_ok_and(|result| *result == Some(true))
        }
    }

    async fn signal(kind: &str, target: &str) -> bool {
        Command::new("/bin/kill")
            .args([kind, "--", target])
            .stdin(Pipe::null())
            .stdout(Pipe::null())
            .stderr(Pipe::null())
            .status()
            .await
            .is_ok_and(|status| status.success())
    }

    struct Route {
        id: u64,
        pending: Pending,
    }
    impl Drop for Route {
        fn drop(&mut self) {
            self.pending.lock().expect("MCP routes").remove(&self.id);
        }
    }
}

#[cfg(unix)]
pub(super) use native::Stdio;

#[cfg(not(unix))]
pub(super) struct Stdio;
#[cfg(not(unix))]
impl Stdio {
    pub fn start(_: StdioBinding, _: &McpLimits) -> Result<Self, Fault> {
        Err(Fault::Refused)
    }
    pub fn open(&self, _: &Request, _: &McpLimits) -> Result<Frames, Fault> {
        Err(Fault::Refused)
    }
    pub fn cancel(&self, _: u64) {}
    pub async fn close(&self) -> bool {
        true
    }
}
