//! Owner PTY sessions retain an output tail independently of viewers.
use super::AuthorizedHostRoots;
use crate::http::{ApiError, ApiResult, Shared, require};
use anyhow::{Context, Result};
use axum::{
    Json, Router,
    extract::{
        Path, Query, State,
        ws::{Message, WebSocket, WebSocketUpgrade},
    },
    http::StatusCode as Code,
    response::Response,
    routing::get,
};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use owlagent_protocol::host::{PtyAttach, PtyCommand, PtyEvent, PtyOpen, PtySession, PtyStarted};
use portable_pty::{CommandBuilder, MasterPty, PtySize, native_pty_system};
use std::{
    collections::{HashMap, VecDeque},
    io::{self, Read, Write},
    path::Path as FsPath,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::sync::{mpsc, watch};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

const MAX_SESSIONS: usize = 32;
const EXITED_TTL: Duration = Duration::from_mins(15);
const OUTPUT_CAPACITY: usize = 1024 * 1024;
const INPUT_CAPACITY: usize = 16 * 1024;
const SYNC_START: &[u8] = b"\x1b[?2026h";
const SYNC_END: &[u8] = b"\x1b[?2026l";

pub(super) fn routes() -> Router<Shared> {
    Router::new()
        .route("/host/pty", get(list).post(open))
        .route("/host/pty/{id}", axum::routing::delete(close))
        .route("/host/pty/{id}/ws", get(attach))
}

#[derive(Default)]
pub(super) struct Registry(Mutex<HashMap<Uuid, Arc<Session>>>);

impl Registry {
    pub(super) fn counts(&self) -> (usize, usize) {
        let sessions = self.0.lock().unwrap();
        let exited = sessions
            .values()
            .filter(|session| session.inner.lock().unwrap().exited_at.is_some())
            .count();
        (sessions.len() - exited, exited)
    }

    pub(super) fn reap(&self, now: Instant) {
        self.0
            .lock()
            .unwrap()
            .retain(|_, session| !session.reapable(now, EXITED_TTL));
    }

    fn get(&self, id: Uuid) -> ApiResult<Arc<Session>> {
        self.0
            .lock()
            .unwrap()
            .get(&id)
            .cloned()
            .ok_or(ApiError(Code::NOT_FOUND, None))
    }

    pub(super) async fn close_all(&self) {
        let sessions = std::mem::take(&mut *self.0.lock().unwrap());
        futures_util::future::join_all(
            sessions
                .into_values()
                .map(|session| async move { session.close().await }),
        )
        .await;
    }
}

struct Session {
    cwd: String,
    inner: Mutex<Terminal>,
    master: Mutex<Option<Box<dyn MasterPty + Send>>>,
    // On Unix the PTY child becomes its own session and process-group leader.
    #[cfg(unix)]
    pid: Option<nix::unistd::Pid>,
    killer: Mutex<Box<dyn portable_pty::ChildKiller + Send + Sync>>,
    changed: watch::Sender<u64>,
    input: mpsc::Sender<WriteInput>,
    stopping: CancellationToken,
}

struct WriteInput {
    viewer: Uuid,
    epoch: u64,
    text: String,
}

#[derive(Default)]
struct Terminal {
    tail: VecDeque<Vec<u8>>,
    start: u64,
    end: u64,
    controller: Option<Uuid>,
    epoch: u64,
    exit: Option<u32>,
    exited_at: Option<Instant>,
}

impl Terminal {
    fn report(&self, viewer: Uuid) -> PtyEvent {
        PtyEvent::State {
            output_start: self.start,
            output_end: self.end,
            control_epoch: self.epoch,
            controlling: self.controller == Some(viewer),
            exit_code: self.exit,
        }
    }

    fn has_control(&self, viewer: Uuid, epoch: u64) -> bool {
        self.exit.is_none() && self.controller == Some(viewer) && self.epoch == epoch
    }

    fn push(&mut self, data: Vec<u8>) {
        if data.is_empty() {
            return;
        }
        self.end += data.len() as u64;
        self.tail.push_back(data);
        while self.end - self.start > OUTPUT_CAPACITY as u64 {
            self.start += self.tail.pop_front().unwrap().len() as u64;
        }
    }

    fn frames(&self, after: u64) -> (bool, Vec<PtyEvent>) {
        let mut position = self.start;
        let in_range = (self.start..=self.end).contains(&after);
        let mut events = Vec::new();
        let mut gap = !in_range;
        for data in &self.tail {
            let end = position + data.len() as u64;
            if !in_range || end > after {
                gap |= in_range && position < after;
                events.push(PtyEvent::Output {
                    start: position,
                    end,
                    data: STANDARD.encode(data),
                });
            }
            position = end;
        }
        (gap, events)
    }
}

impl Session {
    fn reapable(&self, now: Instant, ttl: Duration) -> bool {
        self.changed.receiver_count() == 0
            && self
                .inner
                .lock()
                .unwrap()
                .exited_at
                .is_some_and(|exited| now.saturating_duration_since(exited) >= ttl)
    }

    fn publish(&self) {
        self.changed.send_modify(|version| *version += 1);
    }

    fn signal(&self) {
        #[cfg(unix)]
        if let Some(pid) = self.pid {
            use nix::sys::signal::{Signal, killpg};
            let _ = killpg(pid, Signal::SIGHUP);
            let _ = killpg(pid, Signal::SIGTERM);
            return;
        }
        let _ = self.killer.lock().unwrap().kill();
    }

    #[cfg_attr(not(unix), allow(clippy::unused_async))] // Only Unix waits for the process group.
    async fn close(&self) {
        if self.inner.lock().unwrap().exit.is_some() {
            return;
        }
        self.stopping.cancel();
        self.signal();
        #[cfg(unix)]
        if let Some(pid) = self.pid {
            let mut done = self.changed.subscribe();
            let _ = tokio::time::timeout(Duration::from_secs(1), async {
                loop {
                    if self.inner.lock().unwrap().exit.is_some() || done.changed().await.is_err() {
                        break;
                    }
                }
            })
            .await;
            if self.inner.lock().unwrap().exit.is_none() {
                let _ = nix::sys::signal::killpg(pid, nix::sys::signal::Signal::SIGKILL);
            }
        }
        self.master.lock().unwrap().take();
    }

    fn new(path: &FsPath, size: PtySize) -> Result<Arc<Self>> {
        let pair = native_pty_system().openpty(size)?;
        let mut reader = pair.master.try_clone_reader()?;
        let mut writer = pair.master.take_writer()?;
        let mut command = CommandBuilder::new_default_prog();
        command.cwd(path);
        command.env("TERM", "xterm-256color");
        for (name, _) in std::env::vars_os() {
            let text = name.to_string_lossy();
            if text.starts_with("OWLAGENT_") || text.starts_with("A13N_ENVD_") {
                command.env_remove(name);
            }
        }
        let mut child = pair.slave.spawn_command(command)?;
        drop(pair.slave);
        #[cfg(unix)]
        let pid = child
            .process_id()
            .and_then(|value| i32::try_from(value).ok())
            .map(nix::unistd::Pid::from_raw);
        let (input, mut accepted) = mpsc::channel::<WriteInput>(32);
        let session = Arc::new(Self {
            cwd: path.to_string_lossy().into_owned(),
            inner: Mutex::default(),
            master: Mutex::new(Some(pair.master)),
            #[cfg(unix)]
            pid,
            killer: Mutex::new(child.clone_killer()),
            changed: watch::channel(0).0,
            input,
            stopping: CancellationToken::new(),
        });
        let stopped = session.stopping.clone();
        let weak = Arc::downgrade(&session);
        let runtime = tokio::runtime::Handle::current();
        if let Err(error) = std::thread::Builder::new().name("owlagent-pty-write".into()).stack_size(128 * 1024).spawn(move || {
            while let Some(input) = runtime.block_on(async { tokio::select! { () = stopped.cancelled() => None, value = accepted.recv() => value } }) {
                if !weak.upgrade().is_some_and(|s| s.inner.lock().unwrap().has_control(input.viewer, input.epoch)) { continue; }
                if writer.write_all(input.text.as_bytes()).and_then(|()| writer.flush()).is_err() { break; }
            }
        }) {
            let _ = child.kill();
            let _ = child.wait();
            return Err(error.into());
        }
        let live = session.clone();
        if let Err(error) = std::thread::Builder::new()
            .name("owlagent-pty-read".into())
            .stack_size(128 * 1024)
            .spawn(move || {
                let mut bytes = [0u8; 8192];
                let mut pending = Vec::new();
                loop {
                    match reader.read(&mut bytes) {
                        Ok(0) => break,
                        Ok(count) => {
                            pending.extend_from_slice(&bytes[..count]);
                            let cut = frame_cut(&pending);
                            if cut > 0 {
                                let complete = pending.drain(..cut).collect();
                                live.inner.lock().unwrap().push(complete);
                                live.publish();
                            }
                        }
                        Err(error) if error.kind() == io::ErrorKind::Interrupted => (),
                        Err(_) => break,
                    }
                }
                let code = child.wait().map_or(255, |status| status.exit_code());
                {
                    let mut state = live.inner.lock().unwrap();
                    state.push(pending);
                    state.exit = Some(code);
                    state.exited_at = Some(Instant::now());
                    state.controller = None;
                }
                live.stopping.cancel();
                live.master.lock().unwrap().take();
                live.publish();
            })
        {
            session.stopping.cancel();
            session.signal();
            return Err(error.into());
        }
        Ok(session)
    }
}

// Keep split UTF-8 tails and CSI sequences together. Bound the pending buffer
// even for a program that opens a synchronized frame and never closes it.
fn frame_cut(bytes: &[u8]) -> usize {
    let valid = match std::str::from_utf8(bytes) {
        Err(e) if e.error_len().is_none() => e.valid_up_to(),
        _ => bytes.len(),
    };
    if valid >= 128 * 1024 {
        return valid;
    }
    let bytes = &bytes[..valid];
    let sync_start = bytes
        .windows(SYNC_START.len())
        .rposition(|part| part == SYNC_START);
    let sync_end = bytes
        .windows(SYNC_END.len())
        .rposition(|part| part == SYNC_END);
    let valid = match (sync_start, sync_end) {
        (Some(start), None) => start,
        (Some(start), Some(end)) if start > end => start,
        _ => valid,
    };
    if let Some(esc) = bytes[..valid].iter().rposition(|b| *b == 0x1b) {
        let rest = &bytes[esc + 1..valid];
        if rest.is_empty()
            || (rest.starts_with(b"[") && !rest[1..].iter().any(|b| (0x40..=0x7e).contains(b)))
        {
            return esc;
        }
    }
    valid
}

fn dimension(rows: u16, cols: u16) -> Result<PtySize> {
    require(
        (1..=1000).contains(&rows) && (1..=1000).contains(&cols),
        Code::BAD_REQUEST,
    )?;
    Ok(PtySize {
        rows,
        cols,
        pixel_width: 0,
        pixel_height: 0,
    })
}

async fn open(
    State(app): State<Shared>,
    Json(input): Json<PtyOpen>,
) -> ApiResult<Json<PtyStarted>> {
    let size = dimension(input.rows, input.cols)?;
    let roots = AuthorizedHostRoots::load(&app).await?;
    Ok(Json(
        tokio::task::spawn_blocking(move || -> Result<_> {
            let dir = roots.resolve(FsPath::new(&input.cwd))?;
            require(dir.is_dir(), Code::BAD_REQUEST)?;
            let mut registry = app.host.pty.0.lock().unwrap();
            if registry.len() >= MAX_SESSIONS {
                registry.retain(|_, session| !session.reapable(Instant::now(), Duration::ZERO));
            }
            require(
                registry.len() < MAX_SESSIONS && !app.stop.is_cancelled(),
                Code::SERVICE_UNAVAILABLE,
            )?;
            let id = Uuid::new_v4();
            registry.insert(id, Session::new(&dir, size)?);
            Ok(PtyStarted { id: id.to_string() })
        })
        .await
        .context("open PTY")??,
    ))
}

async fn list(State(app): State<Shared>) -> Json<Vec<PtySession>> {
    let registry = app.host.pty.0.lock().unwrap();
    let mut sessions = registry
        .iter()
        .map(|(id, session)| PtySession {
            id: id.to_string(),
            cwd: session.cwd.clone(),
            exit_code: session.inner.lock().unwrap().exit,
        })
        .collect::<Vec<_>>();
    sessions.sort_unstable_by(|a, b| a.id.cmp(&b.id));
    Json(sessions)
}

async fn close(State(app): State<Shared>, Path(id): Path<Uuid>) -> ApiResult<Code> {
    let session = app.host.pty.get(id)?;
    // A dropped request must leave the session available to retry or shut down.
    session.close().await;
    app.host.pty.0.lock().unwrap().remove(&id);
    Ok(Code::NO_CONTENT)
}

async fn attach(
    State(app): State<Shared>,
    Path(id): Path<Uuid>,
    Query(query): Query<PtyAttach>,
    ws: WebSocketUpgrade,
) -> ApiResult<Response> {
    let (session, updates) = {
        let registry = app.host.pty.0.lock().unwrap();
        let session = registry
            .get(&id)
            .cloned()
            .ok_or(ApiError(Code::NOT_FOUND, None))?;
        let updates = session.changed.subscribe();
        (session, updates)
    };
    Ok(ws
        .max_message_size(INPUT_CAPACITY * 6 + 1024)
        .on_upgrade(move |socket| async move {
            let _task = app.tasks.token();
            let _ = view(
                &app,
                session,
                updates,
                socket,
                query.after_offset.unwrap_or(0),
            )
            .await;
        }))
}

async fn view(
    app: &Shared,
    session: Arc<Session>,
    mut updates: watch::Receiver<u64>,
    mut socket: WebSocket,
    mut cursor: u64,
) -> Result<()> {
    let viewer = Uuid::new_v4();
    let _control = ReleaseControl(&session, viewer);
    loop {
        let (state, gap, frames, end, exited) = {
            let terminal = session.inner.lock().unwrap();
            let (gap, frames) = terminal.frames(cursor);
            (
                terminal.report(viewer),
                gap,
                frames,
                terminal.end,
                terminal.exit.is_some(),
            )
        };
        cursor = end;
        if !exited {
            send(&mut socket, &state).await?;
        }
        if gap {
            send(&mut socket, &PtyEvent::Gap).await?;
        }
        for frame in frames {
            send(&mut socket, &frame).await?;
        }
        if exited {
            send(&mut socket, &state).await?;
            break;
        }
        tokio::select! {
            () = app.stop.cancelled() => break,
            change = updates.changed() => if change.is_err() { break; },
            input = socket.recv() => match input {
                Some(Ok(Message::Text(message))) => {
                    let reason = match serde_json::from_str::<PtyCommand>(&message) {
                        Ok(command) => apply(&session, viewer, command).err(),
                        Err(_) => Some("invalid_command"),
                    };
                    if let Some(code) = reason { send(&mut socket, &PtyEvent::Error { code: code.into() }).await?; }
                }
                Some(Ok(Message::Ping(_) | Message::Pong(_))) => (),
                _ => break,
            }
        }
    }
    Ok(())
}

struct ReleaseControl<'a>(&'a Session, Uuid);
impl Drop for ReleaseControl<'_> {
    fn drop(&mut self) {
        let mut state = self.0.inner.lock().unwrap();
        if state.controller == Some(self.1) {
            state.controller = None;
            state.epoch += 1;
            self.0.publish();
        }
    }
}

fn apply(session: &Session, viewer: Uuid, command: PtyCommand) -> Result<(), &'static str> {
    let mut state = session.inner.lock().unwrap();
    if session.stopping.is_cancelled() || state.exit.is_some() {
        return Err("terminal_closed");
    }
    match command {
        PtyCommand::Control => {
            state.controller = Some(viewer);
            state.epoch += 1;
            session.publish();
        }
        PtyCommand::Input {
            control_epoch,
            text,
        } => {
            if !state.has_control(viewer, control_epoch) {
                return Err("control_conflict");
            }
            if text.len() > INPUT_CAPACITY {
                return Err("input_too_large");
            }
            session
                .input
                .try_send(WriteInput {
                    viewer,
                    epoch: control_epoch,
                    text,
                })
                .map_err(|_| "input_backpressure")?;
        }
        PtyCommand::Resize {
            control_epoch,
            rows,
            cols,
        } => {
            if !state.has_control(viewer, control_epoch) {
                return Err("control_conflict");
            }
            let size = dimension(rows, cols).map_err(|_| "invalid_dimensions")?;
            session
                .master
                .lock()
                .unwrap()
                .as_ref()
                .ok_or("terminal_closed")?
                .resize(size)
                .map_err(|_| "resize_failed")?;
        }
    }
    Ok(())
}

async fn send(socket: &mut WebSocket, event: &PtyEvent) -> Result<()> {
    tokio::time::timeout(
        Duration::from_secs(5),
        socket.send(Message::Text(serde_json::to_string(event)?.into())),
    )
    .await??;
    Ok(())
}

#[cfg(all(test, unix))]
#[tokio::test]
async fn exited_terminal_reaps_only_after_the_viewer_disconnects_and_idle_ttl_passes() {
    let dir = tempfile::tempdir().unwrap();
    let session = Session::new(
        dir.path(),
        PtySize {
            rows: 24,
            cols: 80,
            pixel_width: 0,
            pixel_height: 0,
        },
    )
    .unwrap();
    let pid = session.pid.unwrap();
    assert_eq!(nix::unistd::getpgid(Some(pid)).unwrap(), pid);
    let mut viewer = session.changed.subscribe();
    session.close().await;
    let exited = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Some(exited) = session.inner.lock().unwrap().exited_at {
                break exited;
            }
            viewer.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
    assert_eq!(
        nix::unistd::getpgid(Some(pid)),
        Err(nix::errno::Errno::ESRCH)
    );
    let id = Uuid::new_v4();
    let registry = Registry(Mutex::new(HashMap::from([(id, session.clone())])));
    registry.reap(exited + EXITED_TTL);
    assert_eq!(registry.counts(), (0, 1));
    drop(viewer);
    registry.reap(exited + EXITED_TTL.checked_sub(Duration::from_secs(1)).unwrap());
    assert_eq!(registry.counts(), (0, 1));
    registry.reap(exited + EXITED_TTL);
    assert_eq!(registry.counts(), (0, 0));
}
