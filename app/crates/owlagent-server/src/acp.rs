//! Owns the local ACP peer, its durable association, and the active prompt.
pub use crate::acp_approval::AcpApprovalBroker;

use crate::{
    acp_bridge::{self as bridge, Dispatcher, HttpBridge, Surface},
    checkpoint,
    config::{AcpPreset, AgentConfig, Config},
    display::DisplaySink,
    http::{ApiResult, Shared, fail, require},
    now, threads,
};
use anyhow::{Context, Result, ensure};
use axum::{
    Json, Router,
    extract::{Path as RoutePath, State},
    http::StatusCode as Code,
    routing::{get, post},
};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use owlagent::{
    Content, RunInput,
    core::{BytesValue, MediaSource},
    harness::subagents::acp::{
        AcpError, Association, AssociationKey, Client, ClientCapabilities, ConfigValue, Limits,
        Observation, Profile, Prompt, PromptControls, SessionSetup, StdioBinding, StopReason,
    },
    stream_protocol::{
        acp::AcpRunStream,
        wire::{BaseEvent, Event},
    },
};
use owlagent_protocol::{
    AcpOptionValue, AcpOptions, AcpOptionsUpdate, AcpPresetStatus, AcpProbe, AgentRuntime, Thread,
};
use rusqlite::{OptionalExtension, params};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    hash::{Hash, Hasher},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{sync::mpsc, time::Instant};
use tokio_util::sync::CancellationToken;

const IDLE_TTL: Duration = Duration::from_mins(15);
const MAX_IDLE: usize = 16;
type Options = BTreeMap<String, AcpOptionValue>;

pub struct Plan {
    key: AssociationKey,
    generation: String,
    cwd: PathBuf,
    executable: PathBuf,
    arguments: Vec<String>,
    environment: BTreeMap<String, String>,
    authenticate: Option<String>,
    options: Options,
    surface: Surface,
    project_id: Option<String>,
}

impl Plan {
    pub async fn prepare(app: &Shared, snapshot: &Config, thread: &Thread) -> Result<Self> {
        let conf = &thread.config;
        let agent = snapshot
            .resolved
            .root
            .agents
            .get(&conf.agent_id)
            .filter(|agent| agent.runtime() == AgentRuntime::Acp)
            .ok_or_else(|| fail(Code::UNPROCESSABLE_ENTITY))?;
        // A local peer may use its own native tools. Do not silently move a remote
        // Device workload onto the Host.
        require(
            matches!(conf.environment_profile_id.as_str(), "default" | "local"),
            Code::UNPROCESSABLE_ENTITY,
        )?;
        let cwd = if thread.project_id.is_some() {
            thread
                .project_id
                .as_ref()
                .and_then(|id| snapshot.projects.iter().find(|p| &p.project_id == id))
                .and_then(|project| project.roots.first())
                .map(PathBuf::from)
        } else {
            None
        };
        let cwd = if let Some(cwd) = cwd {
            cwd
        } else {
            let path = app.root.join("threads").join(&thread.thread_id).join("tmp");
            tokio::fs::create_dir_all(&path).await?;
            path
        };
        let mut plan = Self::launch(
            app,
            snapshot,
            agent,
            &thread.thread_id,
            &conf.agent_id,
            cwd,
            &conf.environment_profile_id,
            conf.mcp_servers.as_deref(),
            &conf.acp_options,
        )?;
        plan.project_id.clone_from(&thread.project_id);
        Ok(plan)
    }

    #[allow(clippy::too_many_arguments)]
    fn launch(
        app: &Shared,
        snapshot: &Config,
        agent: &AgentConfig,
        thread: &str,
        agent_id: &str,
        cwd: PathBuf,
        profile: &str,
        mcp: Option<&[String]>,
        overrides: &Options,
    ) -> Result<Self> {
        let command = command(agent).ok_or_else(|| fail(Code::UNPROCESSABLE_ENTITY))?;
        let executable = executable(command.0).ok_or_else(|| fail(Code::UNPROCESSABLE_ENTITY))?;
        let arguments = command.1;
        let mut environment = clean_environment();
        for (name, value) in &agent.env {
            require(valid_env_name(name), Code::UNPROCESSABLE_ENTITY)?;
            environment.insert(name.clone(), value.clone());
        }
        for (name, reference) in &agent.env_refs {
            require(valid_env_name(name), Code::UNPROCESSABLE_ENTITY)?;
            environment.insert(name.clone(), app.credentials.secret(reference)?);
        }
        let configuration = checkpoint::hash(&serde_json::to_vec(&json!({
            "cwd":cwd, "executable":executable, "args":arguments,
            "env":agent.env, "env_refs":agent.env_refs, "authenticate":agent.authenticate,
            "environment_profile":profile, "mcp_servers":mcp,
        }))?);
        let mut options = agent.default_options.clone();
        options.extend(overrides.clone());
        Ok(Self {
            key: AssociationKey {
                thread: owlagent::ThreadId::new(thread),
                peer: agent_id.to_owned(),
                configuration,
            },
            generation: snapshot
                .status
                .generation
                .clone()
                .context("missing configuration generation")?,
            cwd,
            executable,
            arguments,
            environment,
            authenticate: agent.authenticate.clone(),
            options,
            surface: Surface {
                file_memory: snapshot.resolved.root.capabilities.file_memory,
                questions: snapshot.resolved.root.capabilities.user_interaction,
                web: snapshot.resolved.root.capabilities.web.enabled,
                network: agent.private_network_access.unwrap_or_default(),
            },
            project_id: None,
        })
    }

    async fn connect(
        &self,
        app: &Shared,
        existing: Option<Association>,
        window: Option<&AcpWindow>,
    ) -> Result<Peer> {
        if let Some(peer) = app.acp.take(existing.as_ref(), &self.generation).await {
            return Ok(peer);
        }
        let offer_tools = !self.surface.specs().is_empty();
        // The SDK does not expose the initialize capabilities before session/new.
        // Offer HTTP and toolsOverAcp, then re-open without HTTP only on a
        // definite Unsupported (never after an unknown startup outcome or login).
        let offer_http = offer_tools && self.authenticate.is_none();
        for use_http in [offer_http, false]
            .into_iter()
            .take(if offer_http { 2 } else { 1 })
        {
            if let Some(window) = window {
                window.remaining()?;
            }
            let mut peer = Peer::spawn(StdioBinding {
                executable: self.executable.clone(),
                arguments: self.arguments.clone(),
                environment: self.environment.clone(),
                working_directory: self.cwd.clone(),
            })?;
            let attempt = async {
                if use_http {
                    peer.bridge = Some(HttpBridge::listen(app, self.surface).await?);
                }
                let session = peer
                    .client
                    .open(SessionSetup {
                        key: self.key.clone(),
                        existing: existing.clone(),
                        cwd: self.cwd.clone(),
                        mcp_servers: peer.bridge.iter().map(HttpBridge::entry).collect(),
                        capabilities: ClientCapabilities::default(),
                        authenticate: self.authenticate.clone(),
                        profile: Profile {
                            steering: true,
                            ordered_prompt_boundary: true,
                            tools_over_acp: offer_tools,
                            ..Profile::default()
                        },
                    })
                    .await?;
                Ok(session.clone())
            };
            let opened = if let Some(window) = window {
                window.wait(attempt).await
            } else {
                attempt.await
            };
            match opened {
                Ok(association) => {
                    peer.association = Some(association);
                    return Ok(peer);
                }
                Err(err) => {
                    app.acp.retire(peer).await;
                    if !use_http || err.downcast_ref::<AcpError>() != Some(&AcpError::Unsupported) {
                        return Err(err);
                    }
                }
            }
        }
        unreachable!("at least one non-HTTP attempt returns")
    }

    async fn existing(&self, app: &Shared) -> Result<Option<Association>> {
        let key = self.key.clone();
        app.db.read(move |db| {
            let row: Option<(String, String, String)> = db.query_row(
                "SELECT agent_id, config_digest, peer_session_id FROM acp_sessions WHERE thread_id=?",
                [key.thread.as_str()], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            ).optional()?;
            row.map(|(peer, digest, session_id)| {
                require(peer == key.peer && digest == key.configuration, Code::CONFLICT)?;
                Ok(Association { key, session_id })
            }).transpose()
        }).await
    }

    async fn configure(
        &self,
        app: &Shared,
        run: &str,
        epoch: u64,
        peer: &mut Peer,
    ) -> Result<String> {
        let association = peer
            .association
            .as_ref()
            .context("missing ACP association")?;
        // Commit the opaque association before the first prompt. Never replace a
        // previously admitted association with a newly created conversation.
        let key = association.key.clone();
        let session = association.session_id.clone();
        let stored = session.clone();
        let owner = run.to_owned();
        app.db.write(move |tx| {
            let n = tx.execute(
                "INSERT INTO acp_sessions(thread_id,agent_id,config_digest,peer_session_id,updated_at)
                 SELECT ?,?,?,?,? FROM runs JOIN threads USING(thread_id) WHERE run_id=?
                 AND thread_id=? AND runs.writer_epoch=? AND threads.writer_epoch=? AND ended_at IS NULL
                 ON CONFLICT(thread_id) DO UPDATE SET updated_at=excluded.updated_at
                 WHERE acp_sessions.agent_id=excluded.agent_id AND acp_sessions.config_digest=excluded.config_digest
                 AND acp_sessions.peer_session_id=excluded.peer_session_id",
                params![key.thread.as_str(),key.peer,key.configuration,stored,now()?,owner,key.thread.as_str(),epoch,epoch],
            )?;
            require(n == 1, Code::CONFLICT)
        }).await?;
        self.apply_options(peer).await?;
        let encoded = serde_json::to_string(peer.client.config_options())?;
        let tid = self.key.thread.as_str().to_owned();
        app.db
            .write(move |tx| {
                tx.execute(
                    "UPDATE acp_sessions SET options_json=? WHERE thread_id=?",
                    params![encoded, tid],
                )?;
                Ok(())
            })
            .await?;
        Ok(session)
    }

    async fn apply_options(&self, peer: &mut Peer) -> Result<()> {
        let mut ordered = self.options.iter().collect::<Vec<_>>();
        ordered.sort_by_key(|(name, _)| name.as_str() != "model");
        for (name, value) in ordered {
            if peer.options.get(name) == Some(value) {
                continue;
            }
            let value = match value {
                AcpOptionValue::Select(s) => ConfigValue::Select(s.clone()),
                AcpOptionValue::Boolean(b) => ConfigValue::Boolean(*b),
            };
            let option = peer
                .client
                .config_options()
                .iter()
                .find(|option| option["id"] == name.as_str() || option["category"] == name.as_str())
                .and_then(|option| option["id"].as_str())
                .unwrap_or(name)
                .to_owned();
            peer.client.set_config_option(&option, value).await?;
            ensure!(
                !peer.client.take_context_reset(),
                "ACP option requires clearing the thread context"
            );
        }
        peer.options.clone_from(&self.options);
        Ok(())
    }
}

fn preset_command(preset: AcpPreset) -> Option<(&'static str, &'static [&'static str])> {
    match preset {
        AcpPreset::Antigravity => Some(("agy", &["acp"][..])),
        AcpPreset::ClaudeCode => Some(("claude-agent-acp", &[][..])),
        AcpPreset::Codex => Some(("codex-acp", &[][..])),
        AcpPreset::GeminiCli => Some(("gemini", &["--acp"][..])),
        AcpPreset::GithubCopilot => Some(("copilot", &["--acp"][..])),
        AcpPreset::Opencode => Some(("opencode", &["acp"][..])),
        AcpPreset::Goose => Some(("goose", &["acp"][..])),
        AcpPreset::KimiCli => Some(("kimi", &["acp"][..])),
        AcpPreset::Custom => None,
    }
}

fn command(agent: &AgentConfig) -> Option<(&str, Vec<String>)> {
    let preset = preset_command(agent.preset.unwrap_or(AcpPreset::Custom));
    let command = agent
        .command
        .as_deref()
        .or_else(|| preset.map(|(command, _)| command))?;
    let args = agent.args.clone().unwrap_or_else(|| {
        preset.map_or_else(Vec::new, |(_, args)| {
            args.iter().map(ToString::to_string).collect()
        })
    });
    Some((command, args))
}

pub(crate) fn executable(command: &str) -> Option<PathBuf> {
    let path = Path::new(command);
    if path.is_absolute() {
        return executable_file(path);
    }
    if path.components().count() != 1 {
        return None;
    }
    let search = std::env::var_os("PATH")?;
    std::env::split_paths(&search)
        .filter(|dir| dir.is_absolute())
        .find_map(|dir| {
            let path = dir.join(command);
            #[cfg(windows)]
            if path.extension().is_none() {
                return executable_file(&path.with_extension("exe"));
            }
            executable_file(&path)
        })
}

fn executable_file(path: &Path) -> Option<PathBuf> {
    let metadata = path.metadata().ok()?;
    if !metadata.is_file() {
        return None;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if metadata.permissions().mode() & 0o111 == 0 {
            return None;
        }
    }
    // Preserve the launch name (some peers select their mode using argv[0]).
    Some(path.to_owned())
}

pub(crate) fn clean_environment() -> BTreeMap<String, String> {
    [
        "PATH",
        "HOME",
        "USERPROFILE",
        "SystemRoot",
        "TEMP",
        "TMP",
        "TMPDIR",
        "LANG",
        "LC_ALL",
        "TERM",
    ]
    .into_iter()
    .filter_map(|key| std::env::var(key).ok().map(|value| (key.into(), value)))
    .collect()
}

pub(crate) fn valid_env_name(name: &str) -> bool {
    !name.is_empty()
        && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
        && !name.to_ascii_uppercase().starts_with("OWLAGENT_")
}

struct Peer {
    client: Client,
    association: Option<Association>,
    options: Options,
    bridge: Option<HttpBridge>,
    #[cfg(windows)]
    child: tokio::process::Child,
}

impl Peer {
    fn spawn(binding: StdioBinding) -> Result<Self> {
        #[cfg(unix)]
        let client = Client::stdio(binding, Limits::default())?;
        #[cfg(windows)]
        let (client, child) = {
            use std::process::Stdio;
            let mut child = tokio::process::Command::new(binding.executable)
                .args(binding.arguments)
                .env_clear()
                .envs(binding.environment)
                .current_dir(binding.working_directory)
                .kill_on_drop(true)
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::null())
                .spawn()?;
            let stream = tokio::io::join(
                child.stdout.take().context("ACP stdout")?,
                child.stdin.take().context("ACP stdin")?,
            );
            (Client::connected(stream, Limits::default()), child)
        };
        #[cfg(not(any(windows, unix)))]
        let client = Client::stdio(binding, Limits::default())?;
        Ok(Self {
            client,
            association: None,
            options: Options::new(),
            bridge: None,
            #[cfg(windows)]
            child,
        })
    }

    async fn close(&mut self) -> Result<()> {
        let result = self.client.close().await;
        #[cfg(windows)]
        if self.child.try_wait()?.is_none() {
            tokio::time::timeout(Limits::default().cleanup, self.child.kill()).await??;
        }
        result?;
        Ok(())
    }
}

struct Idle {
    generation: String,
    since: Instant,
    peer: Peer,
}

#[derive(Default)]
pub struct AcpSessionPool {
    access: [tokio::sync::Mutex<()>; 32],
    idle: Mutex<Vec<Idle>>,
    retiring: Mutex<Vec<Peer>>,
}

impl AcpSessionPool {
    pub async fn lock(&self, thread: &str) -> tokio::sync::MutexGuard<'_, ()> {
        let mut hash = std::collections::hash_map::DefaultHasher::new();
        thread.hash(&mut hash);
        self.access[(hash.finish() % 32) as usize].lock().await
    }

    async fn take(&self, association: Option<&Association>, generation: &str) -> Option<Peer> {
        let entry = {
            let mut idle = self.idle.lock().unwrap();
            let index = idle.iter().position(|item| {
                item.peer.association.as_ref().map(|a| &a.key.thread)
                    == association.map(|a| &a.key.thread)
                    && association.is_some()
            })?;
            idle.remove(index)
        };
        if entry.generation == generation
            && entry.peer.association.as_ref() == association
            && entry.since.elapsed() < IDLE_TTL
        {
            Some(entry.peer)
        } else {
            self.retire(entry.peer).await;
            None
        }
    }

    async fn put(&self, peer: Peer, generation: String) {
        let evicted = {
            let mut idle = self.idle.lock().unwrap();
            let evicted = (idle.len() >= MAX_IDLE).then(|| idle.remove(0));
            idle.push(Idle {
                generation,
                since: Instant::now(),
                peer,
            });
            evicted
        };
        if let Some(evicted) = evicted {
            self.retire(evicted.peer).await;
        }
    }

    async fn retire(&self, mut peer: Peer) {
        if peer.close().await.is_err() {
            self.retiring.lock().unwrap().push(peer);
        }
    }

    pub async fn clear(&self, thread: &str) {
        let entry = {
            let mut idle = self.idle.lock().unwrap();
            idle.iter()
                .position(|item| {
                    item.peer
                        .association
                        .as_ref()
                        .is_some_and(|a| a.key.thread.as_str() == thread)
                })
                .map(|index| idle.remove(index))
        };
        if let Some(entry) = entry {
            self.retire(entry.peer).await;
        }
    }

    async fn sweep(&self, generation: Option<&str>) {
        let expired = {
            let mut idle = self.idle.lock().unwrap();
            idle.extract_if(.., |entry| {
                generation != Some(entry.generation.as_str()) || entry.since.elapsed() >= IDLE_TTL
            })
            .map(|entry| entry.peer)
            .collect::<Vec<_>>()
        };
        let retry = std::mem::take(&mut *self.retiring.lock().unwrap());
        for peer in expired.into_iter().chain(retry) {
            self.retire(peer).await;
        }
    }

    pub async fn maintain(app: Shared) {
        let mut config = app.config.clone();
        let mut tick = tokio::time::interval(Duration::from_secs(30));
        loop {
            tokio::select! {
                () = app.stop.cancelled() => break,
                changed = config.changed() => { if changed.is_err() { break; } },
                _ = tick.tick() => {},
            }
            let generation = config.borrow().status.generation.clone();
            app.acp.sweep(generation.as_deref()).await;
        }
    }

    pub async fn shutdown(&self) {
        self.sweep(None).await;
    }
}

pub fn content(input: RunInput) -> Result<Vec<Value>> {
    input.content.into_iter().map(|part| match part {
        Content::Text(text) => Ok(json!({"type":"text", "text":text})),
        Content::Image { media_type, source: MediaSource::Bytes(BytesValue::Inline(bytes)), .. } => {
            Ok(json!({"type":"image", "mimeType":media_type, "data":STANDARD.encode(bytes)}))
        }
        Content::Document { media_type, source: MediaSource::Bytes(BytesValue::Inline(bytes)), display_name } => {
            let blob = STANDARD.encode(&bytes);
            Ok(json!({"type":"resource", "resource":{"uri":format!("file:///attachment/{}", checkpoint::hash(&bytes)), "mimeType":media_type, "blob":blob, "_meta":{"name":display_name}}}))
        }
        _ => Err(fail(Code::UNPROCESSABLE_ENTITY)),
    }).collect()
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub(crate) enum SetupStop {
    #[error("ACP setup cancelled")]
    Cancelled,
    #[error("ACP setup reached the Run deadline")]
    Deadline,
}

struct AcpWindow {
    deadline: tokio::time::Instant,
    cancel: CancellationToken,
}

impl AcpWindow {
    fn remaining(&self) -> Result<Duration> {
        if self.cancel.is_cancelled() {
            return Err(SetupStop::Cancelled.into());
        }
        self.deadline
            .checked_duration_since(tokio::time::Instant::now())
            .filter(|remaining| !remaining.is_zero())
            .ok_or_else(|| SetupStop::Deadline.into())
    }

    async fn wait<T>(&self, future: impl std::future::Future<Output = Result<T>>) -> Result<T> {
        self.remaining()?;
        tokio::select! {
            biased;
            () = self.cancel.cancelled() => Err(SetupStop::Cancelled.into()),
            () = tokio::time::sleep_until(self.deadline) => Err(SetupStop::Deadline.into()),
            result = future => result,
        }
    }
}

pub struct Turn {
    pub plan: Plan,
    pub scope: owlagent::HistoryScope,
    pub run: owlagent::RunId,
    pub epoch: u64,
    pub content: Vec<Value>,
    pub initial: Option<String>,
    pub controls: PromptControls,
    pub broker: Arc<AcpApprovalBroker>,
    pub cancel: CancellationToken,
    pub child_limits: Option<owlagent::harness::subagents::PlanLimits>,
}

impl Turn {
    #[expect(
        clippy::too_many_lines,
        reason = "one ACP prompt keeps transport, approval and display lifetimes together"
    )]
    pub async fn drive(self, app: &Shared) -> Result<(StopReason, String)> {
        let thread = self.scope.thread_id.as_str().to_owned();
        let run = self.run.as_str().to_owned();
        let budget = self
            .child_limits
            .as_ref()
            .and_then(|limits| limits.wall_time)
            .unwrap_or(Duration::from_hours(1))
            .min(Duration::from_hours(1));
        let window = AcpWindow {
            deadline: tokio::time::Instant::now() + budget,
            cancel: self.cancel.clone(),
        };
        let mut sink = DisplaySink::new(app, &self.scope, &self.run);
        let (mut initial_stream, start) = AcpRunStream::start(
            thread.clone(),
            run.clone(),
            String::new(),
            String::new(),
            0,
            None,
        );
        let projecting = sink
            .write(app, vec![start], &[], Vec::new(), self.initial.as_deref())
            .await
            .is_ok();
        if !projecting {
            sink.reset(app);
        }
        let setup = async {
            let existing = window.wait(self.plan.existing(app)).await?;
            self.plan.connect(app, existing, Some(&window)).await
        }
        .await;
        let mut peer = match setup {
            Ok(peer) => peer,
            Err(error) => {
                if projecting {
                    setup_error(app, &mut sink, &mut initial_stream, &error).await;
                }
                return Err(error);
            }
        };
        let mut started_prompt = false;
        let result = match window
            .wait(self.plan.configure(app, &run, self.epoch, &mut peer))
            .await
        {
            Ok(session) => {
                async {
                    let mut surface = self.plan.surface;
                    if let Some(limits) = self.child_limits {
                        surface.network = surface.network.min(limits.private_network_access);
                    }
                    let (prompt_bridge, http_prompt) = window
                        .wait(async {
                            if surface.specs().is_empty() {
                                return Ok((None, None));
                            }
                            let memory = if surface.file_memory {
                                crate::native::file_memory(
                                    &app.root,
                                    self.plan.project_id.as_deref(),
                                    &crate::config::CapabilitiesConfig::default(),
                                    &AgentConfig::default(),
                                )
                                .await?
                            } else {
                                None
                            };
                            let dispatcher = Arc::new(Dispatcher {
                                db: app.db.clone(),
                                thread: thread.clone(),
                                writer: run.clone(),
                                epoch: self.epoch,
                                run_cancel: self.cancel.clone(),
                                memory,
                                broker: self.broker.clone(),
                                network: surface.network,
                                web: if surface.web {
                                    Some(crate::native_web::ServerWebProvider::bind(app, None)?)
                                } else {
                                    None
                                },
                            });
                            let http_prompt = peer
                                .bridge
                                .as_ref()
                                .map(|carrier| {
                                    carrier.activate(&session, surface, dispatcher.clone())
                                })
                                .transpose()?;
                            Ok((
                                Some(bridge::prompt_bridge(surface, dispatcher)?),
                                http_prompt,
                            ))
                        })
                        .await?;
                    let timeout = window.remaining()?;
                    started_prompt = true;
                    let (observations, receiver) = mpsc::channel(64);
                    let prompt = Prompt {
                        content: self.content,
                        timeout,
                        callbacks: Some(self.broker),
                        bridge: prompt_bridge,
                        observations,
                    };
                    let host_server = http_prompt.is_some().then(|| bridge::SERVER.to_owned());
                    let observe = observe(
                        app,
                        &mut sink,
                        receiver,
                        thread,
                        run,
                        session,
                        projecting,
                        host_server,
                    );
                    let (result, (stream, answer)) =
                        tokio::join!(peer.client.prompt(prompt, self.controls), observe);
                    drop(http_prompt);
                    if let Some(mut stream) = stream {
                        let frames = match result {
                            Ok(reason) => stream.finish(reason).unwrap_or_default(),
                            Err(_) => vec![Event::RunError {
                                header: BaseEvent::default(),
                                message: "ACP prompt outcome unknown".into(),
                                code: Some("acp_unknown".into()),
                                usage: None,
                            }],
                        };
                        if sink
                            .write(app, frames, &[], Vec::new(), None)
                            .await
                            .is_err()
                        {
                            sink.reset(app);
                        }
                    }
                    result
                        .map(|reason| (reason, answer))
                        .map_err(anyhow::Error::from)
                }
                .await
            }
            Err(err) => Err(err),
        };
        if projecting
            && !started_prompt
            && let Err(error) = &result
        {
            setup_error(app, &mut sink, &mut initial_stream, error).await;
        }
        if result
            .as_ref()
            .is_ok_and(|(reason, _)| *reason != StopReason::Cancelled)
            && !self.cancel.is_cancelled()
        {
            app.acp.put(peer, self.plan.generation).await;
        } else {
            app.acp.retire(peer).await;
        }
        result
    }
}

async fn setup_error(
    app: &Shared,
    sink: &mut DisplaySink,
    stream: &mut AcpRunStream,
    error: &anyhow::Error,
) {
    let frames = match error.downcast_ref::<SetupStop>() {
        Some(SetupStop::Cancelled) => stream.finish(StopReason::Cancelled).unwrap_or_default(),
        stopped => vec![Event::RunError {
            header: BaseEvent::default(),
            message: if stopped.is_some() {
                "ACP setup reached the Run deadline"
            } else {
                "ACP peer unavailable"
            }
            .into(),
            code: Some(
                if stopped.is_some() {
                    "acp_deadline"
                } else {
                    "acp_unavailable"
                }
                .into(),
            ),
            usage: None,
        }],
    };
    if sink
        .write(app, frames, &[], Vec::new(), None)
        .await
        .is_err()
    {
        sink.reset(app);
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "the projection driver owns a single scoped ACP observation stream"
)]
async fn observe(
    app: &Shared,
    sink: &mut DisplaySink,
    mut receive: mpsc::Receiver<Observation>,
    thread: String,
    run: String,
    session: String,
    mut projecting: bool,
    host_server: Option<String>,
) -> (Option<AcpRunStream>, String) {
    let mut stream = None;
    let mut answer = String::new();
    let mut remaining = 8_192usize;
    while let Some(item) = receive.recv().await {
        if item.update["sessionUpdate"] == "agent_message_chunk"
            && item.update["content"]["type"] == "text"
            && let Some(chunk) = item.update["content"]["text"].as_str()
        {
            for ch in chunk.chars().take(remaining) {
                answer.push(ch);
                remaining -= 1;
            }
        }
        // The SDK admits and labels the observation after verifying its prompt owner.
        // Keep draining even when display storage fails; it does not own the turn.
        if projecting {
            let stream = stream.get_or_insert_with(|| {
                AcpRunStream::start(
                    thread.clone(),
                    run.clone(),
                    session.clone(),
                    item.incarnation.clone(),
                    item.prompt_request,
                    host_server.clone(),
                )
                .0
            });
            let saved = match stream.observe(&item) {
                Ok(batch) => sink.write(app, batch, &[], Vec::new(), None).await.is_ok(),
                Err(_) => false,
            };
            if !saved {
                projecting = false;
                sink.reset(app);
            }
        }
    }
    let stream = projecting.then(|| {
        stream
            .unwrap_or_else(|| AcpRunStream::start(thread, run, session, String::new(), 0, None).0)
    });
    (stream, answer)
}

pub fn routes() -> Router<Shared> {
    Router::new()
        .route("/acp/presets", get(presets))
        .route("/agents/{id}/acp/probe", post(probe))
        .route(
            "/threads/{id}/acp/options",
            get(get_options).put(put_options),
        )
}

async fn presets() -> Json<Vec<AcpPresetStatus>> {
    Json(
        AcpPreset::ALL
            .into_iter()
            .map(|preset| {
                let detected_path = preset_command(preset)
                    .and_then(|(command, _)| executable(command))
                    .map(|path| path.to_string_lossy().into_owned());
                AcpPresetStatus {
                    preset,
                    installed: detected_path.is_some(),
                    detected_path,
                }
            })
            .collect(),
    )
}

async fn probe(
    State(app): State<Shared>,
    RoutePath(id): RoutePath<String>,
) -> ApiResult<Json<AcpProbe>> {
    let snapshot = app.config.borrow().clone();
    let agent = snapshot
        .resolved
        .root
        .agents
        .get(&id)
        .cloned()
        .ok_or_else(|| fail(Code::NOT_FOUND))?;
    require(
        agent.runtime() == AgentRuntime::Acp,
        Code::UNPROCESSABLE_ENTITY,
    )?;
    let state = app.clone();
    let result = app
        .tasks
        .spawn(async move {
            let cwd = tempfile::tempdir_in(&state.root)?;
            let key = threads::new_id("acp_probe");
            let plan = Plan::launch(
                &state,
                &snapshot,
                &agent,
                &key,
                &id,
                cwd.path().to_owned(),
                "local",
                None,
                &Options::new(),
            )?;
            let peer = plan.connect(&state, None, None).await?;
            let config_options = peer.client.config_options().to_vec();
            state.acp.retire(peer).await;
            Ok::<_, anyhow::Error>(config_options)
        })
        .await
        .context("ACP probe task")?;
    Ok(Json(AcpProbe {
        available: result.is_ok(),
        config_options: result.unwrap_or_default(),
    }))
}

async fn get_options(
    State(app): State<Shared>,
    RoutePath(id): RoutePath<String>,
) -> ApiResult<Json<AcpOptions>> {
    options(app, id, None).await
}

async fn put_options(
    State(app): State<Shared>,
    RoutePath(id): RoutePath<String>,
    Json(update): Json<AcpOptionsUpdate>,
) -> ApiResult<Json<AcpOptions>> {
    options(app, id, Some(update)).await
}

async fn options(
    app: Shared,
    id: String,
    update: Option<AcpOptionsUpdate>,
) -> ApiResult<Json<AcpOptions>> {
    // An abandoned HTTP response must not abandon mutation of a live peer.
    let state = app.clone();
    let options = app
        .tasks
        .spawn(async move {
            let app = state;
            let _guard = app.acp.lock(&id).await;
            let tid = id.clone();
            let mutating = update.is_some();
            let mut thread = app
                .db
                .read(move |db| {
                    let t = threads::find(db, &tid)?;
                    require(
                        t.config.agent_runtime == AgentRuntime::Acp,
                        Code::UNPROCESSABLE_ENTITY,
                    )?;
                    threads::idle(db, &tid)?;
                    if mutating {
                        threads::require_root(db, &tid)?;
                    }
                    Ok(t)
                })
                .await?;
            let mut version = u64::try_from(thread.config_version)?;
            if let Some(update) = &update {
                require(version == update.expected_config_version, Code::CONFLICT)?;
                thread.config.acp_options.extend(update.options.clone());
            }
            let snapshot = app.config.borrow().clone();
            let plan = Plan::prepare(&app, &snapshot, &thread).await?;
            let existing = plan.existing(&app).await?;
            let mut peer = plan
                .connect(&app, existing.clone(), None)
                .await
                .map_err(|_| fail(Code::BAD_GATEWAY))?;
            let result: Result<AcpOptions> = async {
                plan.apply_options(&mut peer)
                    .await
                    .map_err(|_| fail(Code::UNPROCESSABLE_ENTITY))?;
                let config_options = peer.client.config_options().to_vec();
                if update.is_some() {
                    let key = id.clone();
                    let config = thread.config.clone();
                    let encoded = serde_json::to_string(&config_options)?;
                    app.db
                        .write(move |tx| {
                            threads::idle(tx, &key)?;
                            threads::patch_config(tx, &key, version, &config)?;
                            tx.execute(
                                "UPDATE acp_sessions SET options_json=? WHERE thread_id=?",
                                params![encoded, key],
                            )?;
                            Ok(())
                        })
                        .await?;
                    version += 1;
                    app.hub.invalidate("thread", &id);
                }
                Ok(AcpOptions {
                    config_version: version,
                    overrides: thread.config.acp_options,
                    config_options,
                })
            }
            .await;
            if result.is_ok() && existing.is_some() {
                app.acp.put(peer, plan.generation).await;
            } else {
                app.acp.retire(peer).await;
            }
            result
        })
        .await
        .context("ACP options task")??;
    Ok(Json(options))
}
