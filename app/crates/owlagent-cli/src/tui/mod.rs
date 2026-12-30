//! Terminal effects and socket ownership stay outside the reducer and renderer.
mod composer;
mod picker;
mod render;
mod state;
#[cfg(test)]
mod tests;
mod transcript;

use super::turn;
use anyhow::{Result, ensure};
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
    McpTrustRequest, SideEvent, SteeringOutcome, SteeringReceipt,
};
use picker::{Entry, Kind};
use ratatui::{Terminal, backend::CrosstermBackend, layout::Position};
use state::{Action, AppState, Effect, Index};
use std::{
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
        let keyboard = terminal::supports_keyboard_enhancement().unwrap_or(false);
        let active = Arc::new(AtomicBool::new(true));
        let screen = Self {
            active: active.clone(),
            keyboard,
        };
        let hook = panic::take_hook();
        panic::set_hook(Box::new(move |info| {
            restore(&active, keyboard);
            hook(info);
        }));
        terminal::enable_raw_mode()?;
        execute!(
            io::stdout(),
            terminal::EnterAlternateScreen,
            event::EnableMouseCapture,
            event::EnableBracketedPaste
        )?;
        if keyboard {
            execute!(
                io::stdout(),
                event::PushKeyboardEnhancementFlags(
                    event::KeyboardEnhancementFlags::DISAMBIGUATE_ESCAPE_CODES
                )
            )?;
        }
        Ok(screen)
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
        matches!(ws.recv_terminal().await?, Frame::SummaryOpen { .. }),
        "summary unavailable"
    );
    let index = index(&client).await?;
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
        let _screen = Screen::enter()?;
        let mut terminal = Terminal::new(CrosstermBackend::new(io::stdout()))?;
        run(&mut app, &client, &mut ws, &mut terminal).await
    };
    ws.shutdown().await;
    result
}

async fn index(client: &Client) -> Result<Index> {
    let (threads, runs, selectors, inbox) = tokio::try_join!(
        client.threads(),
        client.active_runs(),
        client.selectors(),
        client.inbox(Some(0))
    )?;
    Ok(Index {
        threads,
        runs: runs.into_iter().map(|r| (r.thread_id.clone(), r)).collect(),
        selectors,
        unread_inbox: inbox.unread_count,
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
) -> Result<()> {
    let mut input_stream = EventStream::new();
    let mut reconnecting = ws.reconnecting();
    let mut jobs = JoinSet::<Result<Action>>::new();
    let (side_send, mut side_receive) = tokio::sync::mpsc::channel(32);
    let mut side_job: Option<(String, tokio::task::AbortHandle)> = None;
    let mut refresh = None;
    let mut dirty = false;
    let mut expires = Instant::now();
    let mut spinner = Instant::now();
    loop {
        terminal.draw(|f| app.viewport = render::render(f, app))?;
        let action = tokio::select! {
            event=input_stream.next()=>{
                let Some(event)=event else {return Ok(());};
                let event=event?;
                if matches!(event,Event::Resize(..)){continue;}
                let Some(action)=input(event,app)else{continue;};action
            }
            frame=ws.recv_terminal()=>Action::Frame(frame?),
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
                if std::mem::take(&mut dirty){refresh=Some(Box::pin(index(client)));continue;}
                match result {Ok(i)=>Action::Index(i),Err(e)=>Action::Toast(e.to_string())}
            }
            ()=sleep_until(spinner),if app.view.running()=>{spinner=Instant::now()+Duration::from_millis(100);Action::Tick}
            ()=sleep_until(expires),if app.toast.is_some()=>Action::Expire,
        };
        let prior = app.toast.clone();
        let effects = app.reduce(action)?;
        for effect in effects {
            match effect {
                Effect::Quit => return Ok(()),
                Effect::Focus(id) => ws.focus(id.as_deref())?,
                Effect::Refresh => {
                    if refresh.is_some() {
                        dirty = true;
                    } else {
                        refresh = Some(Box::pin(index(client)));
                    }
                }
                Effect::Copy(text, notice) => {
                    copy(&text)?;
                    app.toast = Some(notice.into());
                }
                Effect::CancelSide(id) => {
                    if let Some((request_id, job)) = side_job.take() {
                        job.abort();
                        // The daemon fences this cancellation to the POST that
                        // owns the pane, even across other attached clients.
                        if let Err(error) = client.cancel_side_request(&id, request_id).await {
                            app.toast = Some(error.to_string());
                        }
                    }
                }
                Effect::Side(id, request, question) => {
                    let client = client.clone();
                    let send = side_send.clone();
                    let request_id = uuid::Uuid::new_v4().to_string();
                    let prompt = owlagent_protocol::SidePrompt {
                        question,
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
                    side_job = Some((request_id, job));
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
        Effect::New(project_id) => match client
            .create(&CreateThread {
                consume_draft_scope: None,
                workspace: None,
                project_id,
                title: None,
            })
            .await
        {
            Ok(t) => Action::Created(generation, t),
            Err(e) => Action::NewFailed(generation, e.to_string()),
        },
        Effect::NewConfigured(project_id, kind, id) => {
            let t = client
                .create(&CreateThread {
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
        Effect::Configure(t, kind, id) => {
            Action::Updated(configure(&client, &t, kind, id).await?, false)
        }
        Effect::Send(id, run, text) => {
            let result = if let Some(run) = run {
                client
                    .steer(&run, &turn::steer(text.clone()))
                    .await
                    .and_then(|receipt| accept_steering(&receipt))
                    .map(|()| None)
            } else {
                client
                    .admit(&id, &turn::prompt(text.clone()))
                    .await
                    .map(Some)
            };
            match result {
                Ok(run) => Action::Sent(id, run),
                Err(e) => Action::Rejected(id, text, e.to_string()),
            }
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
                decision,
            };
            client.approve(&run, &approval).await?;
            Action::Toast("Resolved".into())
        }
        Effect::Retry(id, old) => {
            let run = client.retry_run(&id, &old).await?;
            Action::Sent(id, Some(run))
        }
        Effect::Webui => open_webui(&client).await?,
        Effect::Quit
        | Effect::Copy(..)
        | Effect::Refresh
        | Effect::Focus(_)
        | Effect::Side(..)
        | Effect::CancelSide(_) => {
            unreachable!()
        }
    })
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
        let finished = !matches!(event, SideEvent::Text { .. });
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
                browser_bindings: None,
                mcp_servers: None,
                clear_default_model: false,
                clear_mcp_servers: false,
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
