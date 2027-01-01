//! Terminal effects and socket ownership stay outside the reducer and renderer.
mod composer;
mod draft;
mod local;
mod picker;
mod render;
mod state;
#[cfg(test)]
mod tests;
mod transcript;

use super::turn;
use anyhow::{Context, Result, ensure};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use crossterm::{
    cursor::Show,
    event::{self, Event, EventStream, KeyEventKind, MouseButton, MouseEventKind},
    execute, terminal,
};
use futures_util::StreamExt;
use owlagent_client::{Client, RealtimeSession};
use owlagent_protocol::{
    AcpOptionValue, AcpOptionsUpdate, Approval, ConfigPatch, CreateThread, Frame, McpTrust,
    McpTrustRequest, SideEvent, StartRun, SteeringOutcome, SteeringReceipt,
};
use picker::{Entry, Kind};
use ratatui::{Terminal, backend::CrosstermBackend, layout::Position};
use state::{Action, AppState, Effect, Index};
use std::{
    collections::HashMap,
    io::{self, Write},
    panic,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::{
    task::JoinSet,
    time::{Instant, sleep_until},
};

type Backend = CrosstermBackend<io::Stdout>;
struct Screen {
    active: Arc<AtomicBool>,
    keyboard: bool,
    mouse: bool,
}
fn restore(active: &AtomicBool, keyboard: bool) {
    if !active.swap(false, Ordering::SeqCst) {
        return;
    }
    if keyboard {
        let _ = execute!(io::stdout(), event::PopKeyboardEnhancementFlags);
    }
    let _ = execute!(
        io::stdout(),
        event::DisableBracketedPaste,
        event::DisableMouseCapture,
        terminal::LeaveAlternateScreen,
        Show
    );
    let _ = terminal::disable_raw_mode();
}
impl Screen {
    fn enter() -> Result<Self> {
        Self::with_keyboard(terminal::supports_keyboard_enhancement().unwrap_or(false))
    }
    fn with_keyboard(keyboard: bool) -> Result<Self> {
        let active = Arc::new(AtomicBool::new(false));
        let screen = Self {
            active: active.clone(),
            keyboard,
            mouse: true,
        };
        let hook = panic::take_hook();
        panic::set_hook(Box::new(move |info| {
            restore(&active, keyboard);
            hook(info);
        }));
        screen.activate()?;
        Ok(screen)
    }
    fn activate(&self) -> Result<()> {
        self.active.store(true, Ordering::SeqCst);
        terminal::enable_raw_mode()?;
        execute!(
            io::stdout(),
            terminal::EnterAlternateScreen,
            event::EnableBracketedPaste
        )?;
        Self::set_mouse(self.mouse)?;
        if self.keyboard {
            execute!(
                io::stdout(),
                event::PushKeyboardEnhancementFlags(
                    event::KeyboardEnhancementFlags::DISAMBIGUATE_ESCAPE_CODES
                )
            )?;
        }
        Ok(())
    }
    fn set_mouse(on: bool) -> Result<()> {
        if on {
            execute!(io::stdout(), event::EnableMouseCapture)?;
        } else {
            execute!(io::stdout(), event::DisableMouseCapture)?;
        }
        Ok(())
    }
    fn suspend<T>(&self, task: impl FnOnce() -> Result<T>) -> Result<T> {
        restore(&self.active, self.keyboard);
        let result = task();
        self.activate()?;
        result
    }
}
impl Drop for Screen {
    fn drop(&mut self) {
        restore(&self.active, self.keyboard);
    }
}

pub async fn launch(
    client: Client,
    thread: Option<String>,
    project: Option<String>,
    remote: bool,
) -> Result<()> {
    let mut ws = client.realtime().await?;
    ensure!(
        matches!(ws.recv().await?, Frame::SummaryOpen { .. }),
        "summary unavailable"
    );
    let index = index(&client, None).await?;
    ensure!(
        project.as_ref().is_none_or(|id| index
            .selectors
            .projects
            .iter()
            .any(|p| &p.project_id == id)),
        "unknown project"
    );
    let mut app = AppState::default();
    app.index = index;
    app.project = project;
    app.remote = remote;
    if let Some(id) = thread {
        let t = client.thread(&id).await?;
        ensure!(
            app.project.is_none() || app.project == t.project_id,
            "thread belongs to another project"
        );
        app.switch(Some(t), &mut Vec::new());
        ws.focus(Some(&id))?;
    }
    let result = {
        let mut screen = Screen::enter()?;
        let mut terminal = Terminal::new(CrosstermBackend::new(io::stdout()))?;
        run(&mut app, &client, &mut ws, &mut terminal, &mut screen).await
    };
    ws.shutdown().await;
    result
}

async fn index(client: &Client, selected: Option<String>) -> Result<Index> {
    let (threads, runs, selectors, summary) = tokio::try_join!(
        client.threads(),
        client.active_runs(),
        client.selectors(),
        client.summary()
    )?;
    let verified_current = if let Some(id) =
        selected.filter(|id| !threads.iter().any(|thread| &thread.thread_id == id))
    {
        let thread = match client.thread(&id).await {
            Ok(thread) => Some(Box::new(thread)),
            Err(error)
                if error
                    .downcast_ref::<reqwest::Error>()
                    .and_then(reqwest::Error::status)
                    == Some(reqwest::StatusCode::NOT_FOUND) =>
            {
                None
            }
            Err(error) => return Err(error),
        };
        Some((id, thread))
    } else {
        None
    };
    Ok(Index {
        verified_current,
        threads,
        runs: runs.into_iter().map(|r| (r.thread_id.clone(), r)).collect(),
        selectors,
        unread_inbox: summary.counts.inbox_unread,
    })
}
fn input(event: Event, app: &AppState) -> Option<Action> {
    match event {
        Event::Key(k) if k.kind != KeyEventKind::Release => Some(Action::Key(k)),
        Event::Paste(s) => Some(Action::Paste(s)),
        Event::Mouse(m) => match m.kind {
            MouseEventKind::ScrollUp | MouseEventKind::ScrollDown => {
                let delta = if m.kind == MouseEventKind::ScrollUp {
                    -3
                } else {
                    3
                };
                Some(
                    if app.picker.is_none() && m.column < app.viewport.sidebar_width {
                        Action::SidebarScroll(delta)
                    } else {
                        Action::Scroll(delta)
                    },
                )
            }
            MouseEventKind::Down(MouseButton::Left) => app
                .viewport
                .hits
                .iter()
                .rev()
                .find(|(r, _)| r.contains(Position::new(m.column, m.row)))
                .map(|(_, hit)| Action::Click(hit.clone())),
            _ => None,
        },
        _ => None,
    }
}
fn copy(text: &str) -> Result<()> {
    let b64 = STANDARD.encode(text);
    let mut out = io::stdout().lock();
    if std::env::var_os("TMUX").is_some() {
        write!(out, "\x1bPtmux;\x1b\x1b]52;c;{b64}\x07\x1b\\")?;
    } else {
        write!(out, "\x1b]52;c;{b64}\x07")?;
    }
    out.flush()?;
    Ok(())
}

async fn run(
    app: &mut AppState,
    client: &Client,
    ws: &mut RealtimeSession,
    terminal: &mut Terminal<Backend>,
    screen: &mut Screen,
) -> Result<()> {
    let mut draft = draft::DraftSession::new(app.draft_scope());
    let mut staged = HashMap::new();
    let result = event_loop(app, client, ws, terminal, screen, &mut draft, &mut staged).await;
    if !draft.dirty() && staged.is_empty() {
        return result;
    }
    let error = result
        .err()
        .unwrap_or_else(|| anyhow::anyhow!("Terminal input closed"));
    match save_recovery(app.view.composer.text(), &staged) {
        Ok(path) => Err(error.context(format!("Private draft recovery: {}", path.display()))),
        Err(recovery) => {
            Err(error.context(format!("Could not save private draft recovery: {recovery}")))
        }
    }
}

#[expect(
    clippy::too_many_lines,
    reason = "terminal, focus, and draft all share the same event loop"
)]
async fn event_loop(
    app: &mut AppState,
    client: &Client,
    ws: &mut RealtimeSession,
    terminal: &mut Terminal<Backend>,
    screen: &mut Screen,
    draft: &mut draft::DraftSession,
    staged: &mut HashMap<String, Vec<u8>>,
) -> Result<()> {
    let mut draft_connect = None;
    let mut retry_at = Instant::now();
    let mut moving_to: Option<String> = None;
    let mut input_stream = EventStream::new();
    let mut reconnecting = ws.reconnecting();
    let mut jobs = JoinSet::<Result<Action>>::new();
    let (side_send, mut side_receive) = tokio::sync::mpsc::channel(32);
    let mut side_job: Option<(u64, String, tokio::task::AbortHandle)> = None;
    let mut refresh = None;
    let mut dirty = false;
    let mut expires = Instant::now();
    let mut spinner = Instant::now();
    loop {
        let scope = app.draft_scope();
        if draft.scope != scope {
            draft_connect = None;
            if moving_to.take().is_some_and(|id| app.id() == Some(&id)) {
                draft.scope = scope;
                draft.disconnect();
                draft.blocked = false;
                draft.restore_projection(&mut app.view.composer);
                if let (Some(id), Some(room)) = (app.id(), draft.room_key()) {
                    for (key, bytes) in staged.iter() {
                        jobs.spawn(upload(
                            client.clone(),
                            room.clone(),
                            id.to_owned(),
                            key.clone(),
                            bytes.clone(),
                        ));
                    }
                }
            } else {
                *draft = draft::DraftSession::new(scope);
                app.view.composer.project(String::new(), 0, vec![]);
            }
            retry_at = Instant::now();
        }
        app.draft_ready = draft.ready();
        app.draft_dirty = draft.dirty() || !staged.is_empty() || moving_to.is_some();
        app.draft_mode = Some(draft.mode());
        app.prediction = draft.prediction();
        if app.editable()
            && draft.socket.is_none()
            && !draft.blocked
            && draft_connect.is_none()
            && moving_to.is_none()
        {
            let (client, scope) = (client.clone(), draft.scope.clone());
            draft_connect = Some(Box::pin(async move {
                sleep_until(retry_at).await;
                client.draft_socket(&scope).await
            }));
        }
        terminal.draw(|f| app.viewport = render::render(f, app))?;
        let action = tokio::select! {
            event=input_stream.next()=>{
                let Some(event)=event else {return Ok(());};
                let event=event?;
                if matches!(event,Event::Resize(..)){continue;}
                let Some(action)=input(event,app)else{continue;};action
            }
            frame=ws.recv()=>Action::Frame(frame?),
            connected = async { draft_connect.as_mut().unwrap().await }, if draft_connect.is_some() => {
                draft_connect = None;
                if let Ok(socket) = connected { draft.socket = Some(socket); }
                retry_at = Instant::now() + Duration::from_millis(500);
                continue;
            }
            received = async { draft.socket.as_mut().unwrap().recv().await }, if draft.socket.is_some() => {
                let notice = match received {
                    Ok(message) => draft.receive(message, &mut app.view.composer).await,
                    Err(error) => Err(error),
                };
                match notice {
                    Ok(draft::Notice::None) => continue,
                    Ok(draft::Notice::Promoted(id)) => {
                        moving_to = Some(id.clone());
                        // The coordinating request owns its submit result; other
                        // editors follow the room without replaying anyone's Send.
                        if app.view.pending.is_some() { continue; }
                        jobs.spawn(follow_promotion(client.clone(), app.generation, id));
                        continue;
                    }
                    Ok(draft::Notice::Replaced) => Action::Toast("Draft room replaced. Use /rejoin to keep a private recovery copy".into()),
                    Ok(draft::Notice::Rejected(code)) => Action::Toast(format!("Draft rejected ({code}). Use /rejoin to save a private recovery copy")),
                    Err(_) => {
                        draft.disconnect();
                        retry_at = Instant::now() + Duration::from_millis(500);
                        continue;
                    }
                }
            }
            Some((request,event))=side_receive.recv()=>Action::Side(request,event),
            Ok(())=reconnecting.changed()=>{
                app.reconnecting = *reconnecting.borrow_and_update();
                continue;
            }
            Some(result)=jobs.join_next(),if !jobs.is_empty()=>match result {
                Err(error) if error.is_cancelled()=>continue,
                result=>result?.unwrap_or_else(|e|Action::Toast(e.to_string())),
            },
            result=async{refresh.as_mut().unwrap().await},if refresh.is_some()=>{
                refresh=None;
                if std::mem::take(&mut dirty){refresh=Some(Box::pin(index(client, app.id().map(str::to_owned))));continue;}
                match result {Ok(i)=>Action::Index(i),Err(e)=>Action::Toast(e.to_string())}
            }
            ()=sleep_until(spinner),if app.view.running()=>{spinner=Instant::now()+Duration::from_millis(100);Action::Tick}
            ()=sleep_until(expires),if app.toast.is_some()=>Action::Expire,
        };
        let prior = app.toast.clone();
        match &action {
            Action::Promoted(generation, thread, _, _) => {
                if *generation != app.generation
                    || (app.view.pending.is_none()
                        && moving_to.as_deref() != Some(&thread.thread_id))
                {
                    continue;
                }
                moving_to = Some(thread.thread_id.clone());
            }
            Action::PromotionLookupFailed(generation, id, message) => {
                if *generation == app.generation && moving_to.as_ref() == Some(id) {
                    moving_to = None;
                    draft.blocked = true;
                    app.toast = Some(format!(
                        "The draft moved to {id}: {message}. Open that Thread or use /rejoin to save a recovery copy"
                    ));
                }
                continue;
            }
            _ => (),
        }
        let generation = app.generation;
        let promotion_pending = app.id().is_none() && app.view.pending.is_some();
        if promotion_pending && matches!(action, Action::Key(_) | Action::Paste(_)) {
            continue;
        }
        if let Action::Attachment(room, _) | Action::AttachmentUploaded(room, _, _) = &action
            && draft.room_key().as_ref() != Some(room)
        {
            continue;
        }
        let recover_promotion = matches!(&action, Action::NewFailed(g, _) if *g == app.generation);
        let edited_locally = matches!(
            action,
            Action::Key(_) | Action::Paste(_) | Action::Click(state::Hit::Pick(_))
        );
        let effects = app.reduce(action)?;
        if recover_promotion && let Some(id) = moving_to.clone() {
            jobs.spawn(follow_promotion(client.clone(), app.generation, id));
        }
        if edited_locally
            && app.generation == generation
            && app.editable()
            && !promotion_pending
            && let Err(error) = draft.edit(&mut app.view.composer).await
        {
            draft.disconnect();
            app.toast = Some(error.to_string());
        }
        for effect in effects {
            match effect {
                Effect::Quit => {
                    let flushed = tokio::time::timeout(Duration::from_secs(1), async {
                        while draft.dirty() && draft.socket.is_some() && !draft.blocked {
                            let message = draft.socket.as_mut().unwrap().recv().await?;
                            if !matches!(
                                draft.receive(message, &mut app.view.composer).await?,
                                draft::Notice::None
                            ) {
                                break;
                            }
                        }
                        anyhow::Ok(!draft.dirty())
                    })
                    .await;
                    if matches!(flushed, Ok(Ok(true)))
                        && app.view.pending.is_none()
                        && staged.is_empty()
                    {
                        return Ok(());
                    }
                    app.toast = Some("Draft or attachments are not yet saved; reconnect or use /rejoin to recover".into());
                }
                Effect::Undo => {
                    if let Err(error) = draft.undo(&mut app.view.composer).await {
                        draft.disconnect();
                        app.toast = Some(error.to_string());
                    }
                }
                Effect::Rejoin => {
                    if app.view.pending.is_some() {
                        app.toast = Some("Wait for submission to settle".into());
                        continue;
                    }
                    let result = save_recovery(app.view.composer.text(), staged);
                    match result {
                        Ok(path) => {
                            *draft = draft::DraftSession::new(app.draft_scope());
                            draft_connect = None;
                            moving_to = None;
                            app.view.composer.project(String::new(), 0, vec![]);
                            staged.clear();
                            app.toast = Some(format!("Private recovery: {}", path.display()));
                        }
                        Err(error) => app.toast = Some(error.to_string()),
                    }
                }
                Effect::Mouse(on) => {
                    Screen::set_mouse(on)?;
                    screen.mouse = on;
                }
                Effect::Editor | Effect::Shell(_) => {
                    drop(input_stream);
                    let editor = matches!(&effect, Effect::Editor);
                    let result = screen.suspend(|| match effect {
                        Effect::Editor => local::editor(app.view.composer.text()),
                        Effect::Shell(command) => local::shell(&command),
                        _ => unreachable!(),
                    });
                    input_stream = EventStream::new();
                    terminal.clear()?;
                    match result {
                        Ok(text) if editor && app.editable() => {
                            if let Err(error) =
                                draft.editor_edit(&mut app.view.composer, &text).await
                            {
                                draft.disconnect();
                                app.toast = Some(error.to_string());
                            }
                        }
                        Ok(message) => app.toast = Some(message),
                        Err(error) => app.toast = Some(error.to_string()),
                    }
                }
                Effect::Attach(path) => {
                    let Some(room) = draft.room_key() else {
                        app.toast = Some("Open a writable draft first".into());
                        continue;
                    };
                    jobs.spawn(async move {
                        Ok(Action::Attachment(
                            room,
                            tokio::task::spawn_blocking(move || {
                                local::read_attachment(std::path::Path::new(&path))
                            })
                            .await??,
                        ))
                    });
                }
                Effect::Clipboard => {
                    let Some(room) = draft.room_key() else {
                        app.toast = Some("Open a writable draft first".into());
                        continue;
                    };
                    jobs.spawn(async move {
                        Ok(Action::Attachment(
                            room,
                            tokio::task::spawn_blocking(local::clipboard_image).await??,
                        ))
                    });
                }
                Effect::StageAttachment(bytes) => {
                    let Some(room) = draft
                        .room_key()
                        .filter(|_| app.editable() && app.view.pending.is_none() && !draft.blocked)
                    else {
                        app.toast = Some("Attach after opening a writable draft".into());
                        continue;
                    };
                    if staged.len() >= 8 {
                        app.toast = Some("At most eight staged attachments".into());
                        continue;
                    }
                    let key = format!("inline-{}", uuid::Uuid::new_v4());
                    if let Err(error) = draft
                        .insert_attachment(&mut app.view.composer, &key, "pending")
                        .await
                    {
                        app.toast = Some(error.to_string());
                        continue;
                    }
                    if let Some(id) = app.id() {
                        jobs.spawn(upload(
                            client.clone(),
                            room,
                            id.to_owned(),
                            key.clone(),
                            bytes.clone(),
                        ));
                    }
                    staged.insert(key, bytes);
                }
                Effect::ResolveAttachment(key, result) => {
                    let (id, error) = match result {
                        Ok(id) => (id, None),
                        Err(error) => ("failed".into(), Some(error)),
                    };
                    if let Err(error) = draft.attachment_uploaded(&key, &id).await {
                        draft.disconnect();
                        app.toast = Some(error.to_string());
                    } else if let Some(error) = error {
                        app.toast = Some(error);
                    } else {
                        staged.remove(&key);
                    }
                }
                Effect::Send(id, run) => match draft.capture(run.is_some()) {
                    Ok((capture, parts, mode)) => {
                        jobs.spawn(send_capture(
                            client.clone(),
                            id,
                            run,
                            StartRun {
                                parts,
                                mode,
                                draft: Some(capture),
                                ..StartRun::default()
                            },
                        ));
                    }
                    Err(error) => {
                        app.view.pending = None;
                        app.toast = Some(error.to_string());
                    }
                },
                Effect::Promote => {
                    let generation = app.generation;
                    let (scope, id) = (
                        draft.scope.clone(),
                        draft.id.clone().context("draft has not joined")?,
                    );
                    let input = if staged.is_empty() {
                        match draft.capture(false) {
                            Ok((capture, parts, mode)) => Some(StartRun {
                                parts,
                                mode,
                                draft: Some(capture),
                                ..StartRun::default()
                            }),
                            Err(error) => {
                                app.view.pending = None;
                                app.toast = Some(error.to_string());
                                continue;
                            }
                        }
                    } else {
                        None
                    };
                    jobs.spawn(promote(
                        client.clone(),
                        generation,
                        app.project.clone(),
                        scope,
                        id,
                        input,
                    ));
                }
                Effect::Focus(id) => ws.focus(id.as_deref())?,
                Effect::Refresh => {
                    if refresh.is_some() {
                        dirty = true;
                    } else {
                        refresh = Some(Box::pin(index(client, app.id().map(str::to_owned))));
                    }
                }
                Effect::Copy(text, notice) => {
                    copy(&text)?;
                    app.toast = Some(notice.into());
                }
                Effect::CancelSide(id, identity) => {
                    if let Some((request, request_id, job)) = side_job.take() {
                        let result = if let Some((side_id, turn_id)) = identity {
                            client
                                .cancel_side_turn(
                                    &id,
                                    owlagent_protocol::SideCancel {
                                        side_id: Some(side_id),
                                        turn_id,
                                    },
                                )
                                .await
                        } else {
                            client.cancel_side_request(&id, request_id).await
                        };
                        job.abort();
                        let event = match result {
                            Ok(()) => SideEvent::Cancelled,
                            Err(error) => SideEvent::Failed {
                                message: error.to_string(),
                            },
                        };
                        let _ = app.reduce(Action::Side(request, event));
                    }
                }
                Effect::DraftMode(mode) => {
                    if let Err(error) = draft.stage_mode(mode).await {
                        app.toast = Some(error.to_string());
                    }
                }
                Effect::Side(id, request, question, side_id) => {
                    let client = client.clone();
                    let send = side_send.clone();
                    let request_id = uuid::Uuid::new_v4().to_string();
                    let prompt = owlagent_protocol::SidePrompt {
                        question,
                        side_id,
                        request_id: Some(request_id.clone()),
                        acp_ancestry: None,
                    };
                    let job = jobs.spawn(async move {
                        if let Err(error) = side_turn(&client, &id, prompt, request, &send).await {
                            return Ok(Action::Side(
                                request,
                                SideEvent::Failed {
                                    message: error.to_string(),
                                },
                            ));
                        }
                        Ok(Action::Tick)
                    });
                    side_job = Some((request, request_id, job));
                }
                Effect::Webui if app.remote => app.toast = Some("Local daemon only".into()),
                _ => {
                    jobs.spawn(perform(client.clone(), effect, app.generation));
                }
            }
        }
        if app.toast != prior {
            expires = Instant::now() + Duration::from_secs(2);
        }
    }
}
fn save_recovery(text: &str, staged: &HashMap<String, Vec<u8>>) -> Result<std::path::PathBuf> {
    let directory = tempfile::Builder::new()
        .prefix("owlagent-draft-recovery-")
        .tempdir()?;
    std::fs::write(directory.path().join("draft.txt"), text)?;
    for (key, bytes) in staged {
        std::fs::write(directory.path().join(key), bytes)?;
    }
    Ok(directory.keep())
}

async fn upload(
    client: Client,
    room: draft::RoomKey,
    id: String,
    key: String,
    bytes: Vec<u8>,
) -> Result<Action> {
    let result = client
        .upload_attachment(&id, bytes)
        .await
        .map(|value| value.attachment_id)
        .map_err(|error| error.to_string());
    Ok(Action::AttachmentUploaded(room, key, result))
}

async fn send_capture(
    client: Client,
    id: String,
    run: Option<owlagent_protocol::Run>,
    mut input: StartRun,
) -> Result<Action> {
    let result = if let Some(run) = run {
        let mut steer = turn::steer(String::new());
        steer.parts = std::mem::take(&mut input.parts);
        steer.draft = input.draft;
        let receipt = match client.steer(&run, &steer).await {
            Ok(receipt) => Ok(receipt),
            Err(error) => client
                .steering_receipt(&run, &steer.submission_id)
                .await
                .or(Err(error)),
        };
        receipt
            .and_then(|receipt| accept_steering(&receipt))
            .map(|()| None)
    } else {
        client.admit(&id, &input).await.map(Some)
    };
    Ok(match result {
        Ok(run) => Action::Sent(id, run),
        Err(error) => Action::Rejected(id, error.to_string()),
    })
}

async fn retry_prompt(client: &Client, id: String) -> Result<Action> {
    let thread = client.thread(&id).await?;
    let run = match thread.pending_prompt {
        Some(prompt) if prompt.can_retry => {
            client
                .retry_pending_prompt(&id, &prompt.execution_id)
                .await?
        }
        None if let Some(old) = thread.retryable_run_id => client.retry_run(&id, &old).await?,
        _ => return Ok(Action::Toast("No pre-dispatch prompt to retry".into())),
    };
    Ok(Action::Sent(id, Some(run)))
}

async fn follow_promotion(client: Client, generation: u64, id: String) -> Result<Action> {
    Ok(match client.thread(&id).await {
        Ok(thread) => Action::Promoted(generation, thread, None, None),
        Err(error) => Action::PromotionLookupFailed(generation, id, error.to_string()),
    })
}

async fn promote(
    client: Client,
    generation: u64,
    project_id: Option<String>,
    scope_key: String,
    draft_id: String,
    input: Option<StartRun>,
) -> Result<Action> {
    let thread_id = format!("thread_{}", uuid::Uuid::new_v4().simple());
    let request = CreateThread {
        config_patch: None,
        thread_id: Some(thread_id.clone()),
        consume_draft_scope: Some(owlagent_protocol::DraftTransfer {
            scope_key,
            draft_id,
        }),
        workspace: None,
        project_id,
        title: None,
    };
    match client.create(&request).await {
        Ok(thread) => {
            let (run, notice) = if let Some(input) = input {
                match client.admit(&thread_id, &input).await {
                    Ok(run) => (Some(Box::new(run)), None),
                    Err(error) => (None, Some(error.to_string())),
                }
            } else {
                (
                    None,
                    Some("Uploading staged attachments. Send after they are ready".into()),
                )
            };
            Ok(Action::Promoted(generation, thread, run, notice))
        }
        Err(error) => match client.thread(&thread_id).await {
            Ok(thread) => Ok(Action::Promoted(
                generation,
                thread,
                None,
                Some("Promotion recovered; no Run was retried".into()),
            )),
            Err(_) => Ok(Action::NewFailed(generation, error.to_string())),
        },
    }
}

#[expect(
    clippy::too_many_lines,
    reason = "exhaustively map TUI effects to one result or error"
)]
async fn perform(client: Client, effect: Effect, generation: u64) -> Result<Action> {
    Ok(match effect {
        Effect::Context(id, rev) => {
            Action::Context(generation, rev, client.context_percent(&id).await?)
        }
        Effect::Load(id, before) => match client.display(&id, before).await {
            Ok(window) => Action::Loaded(generation, window, before.is_some()),
            Err(e)
                if e.downcast_ref::<reqwest::Error>()
                    .and_then(reqwest::Error::status)
                    == Some(reqwest::StatusCode::CONFLICT) =>
            {
                Action::DisplayReset(generation)
            }
            Err(e) => Action::LoadFailed(generation, e.to_string()),
        },
        Effect::Files(root) => Action::Entries(
            generation,
            Kind::Files,
            tokio::task::spawn_blocking(move || picker::files(root.as_ref())).await?,
        ),
        Effect::Models(providers, mut entries) => {
            let mut results = futures_util::stream::iter(providers)
                .map(|provider| {
                    let client = &client;
                    async move { (client.discover_models(&provider).await, provider) }
                })
                .buffered(4);
            while let Some((result, provider)) = results.next().await {
                if let Ok(result) = result {
                    entries.extend(result.models.into_iter().map(|model| Entry {
                        id: format!("{provider}/{}", model.id),
                        label: model.display_name.unwrap_or(model.id),
                        detail: provider.clone(),
                    }));
                }
            }
            Action::Entries(generation, Kind::Models, entries)
        }
        Effect::AcpModels(thread) => {
            let options = client.acp_options(&thread).await?;
            let model = options
                .config_options
                .iter()
                .find(|option| option["category"] == "model" || option["id"] == "model");
            let mut entries = Vec::new();
            if let Some(options) = model.and_then(|m| m["options"].as_array()) {
                for option in options {
                    if let Some(children) = option["options"].as_array() {
                        entries.extend(children.iter().filter_map(acp_choice));
                    } else if let Some(entry) = acp_choice(option) {
                        entries.push(entry);
                    }
                }
            }
            if entries.is_empty() {
                Action::Toast("ACP peer does not advertise model choices".into())
            } else {
                Action::Entries(generation, Kind::AcpModels, entries)
            }
        }
        Effect::McpList(project) => {
            let servers = client.mcp_servers(project.as_deref()).await?;
            Action::McpRows(generation, project, servers)
        }
        Effect::McpSelect(project, server) => {
            let notice = match server.trust {
                McpTrust::Untrusted | McpTrust::UntrustedChanged => {
                    let project = project
                        .as_deref()
                        .ok_or_else(|| anyhow::anyhow!("No project selected"))?;
                    client
                        .trust_mcp(
                            project,
                            &server.id,
                            &McpTrustRequest {
                                expected_sha256: server.config_sha256,
                            },
                        )
                        .await?;
                    format!("Trusted {}", server.id)
                }
                McpTrust::Global | McpTrust::Trusted => {
                    let probe = client.probe_mcp(&server.id, project.as_deref()).await?;
                    if probe.ok {
                        format!("{} · {} tools", server.id, probe.tools.len())
                    } else {
                        format!("{} is unavailable", server.id)
                    }
                }
                McpTrust::Shadowed => format!("{} is shadowed by a global server", server.id),
            };
            Action::Toast(notice)
        }
        Effect::Accounts => {
            let accounts = client.accounts().await?;
            let mut entries: Vec<_> = accounts
                .accounts
                .into_iter()
                .map(|a| Entry {
                    id: a.account_id.clone(),
                    label: a.label,
                    detail: format!("{:?} · {:?}", a.provider, a.health),
                })
                .collect();
            entries.extend(accounts.keys.into_iter().map(|k| Entry {
                id: k.clone(),
                label: k,
                detail: "API key".into(),
            }));
            if entries.is_empty() {
                entries.push(Entry::plain("owlagent auth login <provider>"));
            }
            Action::Entries(generation, Kind::Accounts, entries)
        }
        Effect::NewConfigured(project_id, kind, id) => {
            let t = client
                .create(&CreateThread {
                    config_patch: None,
                    thread_id: None,
                    consume_draft_scope: None,
                    workspace: None,
                    project_id,
                    title: None,
                })
                .await?;
            Action::Created(generation, configure(&client, &t, kind, id).await?)
        }
        Effect::Fork(t) => Action::Created(generation, client.fork(&t).await?),
        Effect::Clear(t) => Action::Updated(client.clear_context(&t).await?, true),
        Effect::Compact(t, instruction) => {
            client.compact_thread(&t, instruction).await?;
            Action::Toast("Compaction started".into())
        }
        Effect::ModelControls(thread, axis, value) => {
            let view = client.model_controls(&thread.thread_id, None).await?;
            let control = view.controls.get(axis).context("missing model control")?;
            ensure!(
                value == "default" || control.available && control.choices.contains(&value),
                "Control unavailable or invalid value: {}",
                control.choices.join(", ")
            );
            let patch = ConfigPatch {
                expected_config_version: thread.config_version.try_into()?,
                model_controls: Some(serde_json::from_value(serde_json::json!({(axis): value}))?),
                ..Default::default()
            };
            Action::Updated(client.patch_config(&thread.thread_id, &patch).await?, false)
        }
        Effect::ReadState(t, unread) => {
            Action::Updated(client.set_thread_unread(&t, unread).await?, false)
        }
        Effect::Configure(t, kind, id) => {
            Action::Updated(configure(&client, &t, kind, id).await?, false)
        }
        Effect::Cancel(run) => {
            client.cancel(&run).await?;
            Action::Toast("Cancelling".into())
        }
        Effect::Respond(thread, id, response) => {
            client
                .respond_to_interaction(&thread, &id, &response)
                .await?;
            Action::Toast("MCP response submitted".into())
        }
        Effect::Decide(run, decision) => {
            let approval = Approval {
                expected_cut_id: run.latest_cut_id.clone(),
                expected_approval_revision: run.approval_revision,
                decision: Some(decision),
                entries: None,
                extend_seconds: None,
            };
            client.approve(&run, &approval).await?;
            Action::Toast("Resolved".into())
        }
        Effect::Retry(id) => retry_prompt(&client, id).await?,
        Effect::EditGoal(id, edit) => {
            let result = client.edit_goal(&id, &edit).await?;
            if let Some(code) = result.code {
                let latest = result.goal.map_or_else(String::new, |goal| {
                    format!("\n\nRevision {}: {}", goal.revision, goal.objective)
                });
                Action::GoalEditConflict(
                    generation,
                    format!("{code}{latest}\n\nYour draft:\n{}", edit.objective),
                )
            } else {
                Action::Toast(
                    if result.notified {
                        "Goal saved and Coordinator notified"
                    } else {
                        "Goal saved"
                    }
                    .into(),
                )
            }
        }
        Effect::CancelGoal(thread) => {
            let continuation = if let Some(cut) = thread.selected_cut_id {
                cut
            } else {
                let display = client.display(&thread.thread_id, None).await?;
                let latest = client.thread(&thread.thread_id).await?;
                anyhow::ensure!(
                    latest.writer_epoch == thread.writer_epoch && latest.selected_cut_id.is_none(),
                    "Goal continuation changed"
                );
                display
                    .runs
                    .into_iter()
                    .next()
                    .context("No waiting Goal continuation")?
                    .run_id
            };
            client.cancel_goal(&thread.thread_id, continuation).await?;
            Action::Toast("Goal ended without verification".into())
        }
        Effect::Webui => open_webui(&client).await?,
        Effect::Inspect(kind, thread_id) => {
            inspect(&client, generation, kind, thread_id.as_deref()).await?
        }
        Effect::Quit
        | Effect::Undo
        | Effect::Promote
        | Effect::Rejoin
        | Effect::Editor
        | Effect::Send(..)
        | Effect::Shell(_)
        | Effect::Mouse(_)
        | Effect::Attach(_)
        | Effect::Clipboard
        | Effect::StageAttachment(_)
        | Effect::ResolveAttachment(..)
        | Effect::Copy(..)
        | Effect::Refresh
        | Effect::Focus(_)
        | Effect::Side(..)
        | Effect::CancelSide(..)
        | Effect::DraftMode(_) => {
            unreachable!()
        }
    })
}

async fn inspect(client: &Client, generation: u64, kind: &str, id: Option<&str>) -> Result<Action> {
    let thread = || id.context("Open a Thread first");
    let (title, value) = match kind {
        "goal" => (
            "Goal · /goal edit <objective> · /goal quiet <objective> · /goal cancel",
            serde_json::json!(client.thread(thread()?).await?.goal),
        ),
        "notes" => ("Thread work notes", client.work(thread()?).await?),
        "executions" => (
            "Pending executions for this Thread (up to 50)",
            serde_json::json!(client.pending_executions(thread()?).await?),
        ),
        "status" => {
            let selected = if let Some(id) = id {
                Some(client.thread(id).await?)
            } else {
                None
            };
            (
                "Daemon and Thread status",
                serde_json::json!({"daemon":client.current_status().await?, "thread":selected}),
            )
        }
        "context" => (
            "Selected context",
            serde_json::json!(client.thread_context(thread()?).await?),
        ),
        "controls" => (
            "Model controls",
            serde_json::json!(client.model_controls(thread()?, None).await?),
        ),
        "usage" => (
            "Usage — last 30 UTC days",
            serde_json::json!(client.usage_ledger(30, None).await?),
        ),
        "ps" => {
            let active = client.active_runs().await?;
            let pending = if let Some(id) = id {
                client.pending_executions(id).await?
            } else {
                vec![]
            };
            (
                "Active Runs / pending executions for this Thread",
                serde_json::json!({"active_runs":active,"pending_executions":pending}),
            )
        }
        _ => unreachable!(),
    };
    Ok(Action::Inspected(
        generation,
        title.into(),
        serde_json::to_string_pretty(&value)?,
    ))
}

async fn side_turn(
    client: &Client,
    id: &str,
    prompt: owlagent_protocol::SidePrompt,
    request: u64,
    send: &tokio::sync::mpsc::Sender<(u64, SideEvent)>,
) -> Result<()> {
    let stream = client.side_stream(id, prompt).await?;
    tokio::pin!(stream);
    while let Some(event) = stream.next().await {
        let event = event?;
        let finished = !matches!(event, SideEvent::Text { .. } | SideEvent::Admission(_));
        send.send((request, event)).await?;
        if finished {
            return Ok(());
        }
    }
    anyhow::bail!("Side stream closed before it finished")
}

async fn open_webui(client: &Client) -> Result<Action> {
    #[cfg(target_os = "macos")]
    let mut open = tokio::process::Command::new("open");
    #[cfg(windows)]
    let mut open = {
        let mut cmd = tokio::process::Command::new("rundll32.exe");
        cmd.arg("url.dll,FileProtocolHandler");
        cmd
    };
    #[cfg(not(any(target_os = "macos", windows)))]
    let mut open = tokio::process::Command::new("xdg-open");
    let null = std::process::Stdio::null;
    ensure!(
        open.arg(client.webui_url()?)
            .stdin(null())
            .stdout(null())
            .stderr(null())
            .status()
            .await?
            .success(),
        "Use owlagent webui"
    );
    Ok(Action::Toast("Opened".into()))
}

fn acp_choice(value: &serde_json::Value) -> Option<Entry> {
    let id = value["value"].as_str()?;
    Some(Entry {
        id: id.to_owned(),
        label: value["name"].as_str().unwrap_or(id).to_owned(),
        detail: value["description"].as_str().unwrap_or_default().to_owned(),
    })
}

async fn configure(
    client: &Client,
    t: &owlagent_protocol::Thread,
    kind: Kind,
    id: String,
) -> Result<owlagent_protocol::Thread> {
    if kind == Kind::AcpModels {
        client
            .update_acp_options(
                &t.thread_id,
                &AcpOptionsUpdate {
                    expected_config_version: t.config_version.try_into()?,
                    options: [("model".into(), AcpOptionValue::Select(id))].into(),
                },
            )
            .await?;
        return client.thread(&t.thread_id).await;
    }
    client
        .patch_config(
            &t.thread_id,
            &ConfigPatch {
                expected_config_version: t.config_version.try_into()?,
                agent_id: (kind == Kind::Agents).then(|| id.clone()),
                default_model_id: (kind == Kind::Models).then(|| id.clone()),
                environment_profile_id: (kind == Kind::Environments).then_some(id),
                ..Default::default()
            },
        )
        .await
}

fn accept_steering(receipt: &SteeringReceipt) -> Result<()> {
    match receipt.outcome() {
        SteeringOutcome::Accepted => Ok(()),
        SteeringOutcome::Rejected => {
            anyhow::bail!("Peer rejected steering; send the text in a new prompt")
        }
        SteeringOutcome::Uncertain => {
            anyhow::bail!("Steering delivery is unconfirmed; do not retry automatically")
        }
    }
}
