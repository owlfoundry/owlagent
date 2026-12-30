//! Owns the local ACP peer, its durable association, and the active prompt.
#[cfg(test)]
mod tests;

pub use crate::acp_approval::AcpApprovalBroker;

use crate::{
    acp_bridge::{self as bridge, Dispatcher, HttpBridge, Surface},
    acp_environment::{FileHost, Workspace},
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
use futures_util::{StreamExt, stream::FuturesUnordered};
use owlagent::{
    Content, RunInput,
    core::{BytesValue, MediaSource},
    harness::environment::EnvironmentSession,
    harness::subagents::acp::{
        AcpError, Association, AssociationKey, Client, ClientCapabilities, ConfigValue,
        ForkOutcome, Observation, ObservedSession, Profile, Prompt, PromptControls, SessionFork,
        SessionSetup, StdioBinding, Steer as PeerSteer, SteeringEvidence, StopReason,
    },
    stream_protocol::{
        acp::AcpRunStream,
        wire::{BaseEvent, Event},
    },
};
use owlagent_protocol::{
    AcpAuthMethod, AcpOptionValue, AcpOptions, AcpOptionsUpdate, AcpPresetStatus, AcpProbe,
    AcpSessionSetup, AgentRuntime, Thread, ThreadConfig, ThreadKind, ThreadRole,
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
use tokio::{
    sync::{mpsc, oneshot},
    time::Instant,
};
use tokio_util::sync::CancellationToken;

use crate::{
    acp_scope::{PeerScope, peer_limits, steering_outcome, strip_windows_verbatim, workspace_path},
    acp_side_fork::Candidate,
};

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
    scope: PeerScope,
}

pub(crate) fn local_profile(profile: &str) -> bool {
    matches!(profile, "default" | "local")
}

struct Launch {
    key: AssociationKey,
    cwd: PathBuf,
    executable: PathBuf,
    arguments: Vec<String>,
    scope: PeerScope,
}

impl Launch {
    fn select(
        root: &Path,
        snapshot: &Config,
        thread: &Thread,
        conf: &ThreadConfig,
    ) -> Result<Self> {
        require(
            local_profile(&conf.environment_profile_id),
            Code::UNPROCESSABLE_ENTITY,
        )?;
        let agent = snapshot
            .resolved
            .root
            .agents
            .get(&conf.agent_id)
            .filter(|agent| agent.runtime() == AgentRuntime::Acp)
            .ok_or_else(|| fail(Code::UNPROCESSABLE_ENTITY))?;
        let roots = crate::acp_scope::saved_roots(thread, &snapshot.projects);
        let first = roots.first();
        let cwd = first.map_or_else(
            || root.join("acp_tmp").join(&thread.thread_id),
            PathBuf::from,
        );
        let mut launch = Self::new(
            agent,
            &thread.thread_id,
            &conf.agent_id,
            cwd,
            &conf.environment_profile_id,
        )?;
        launch.scope.workspace = !roots.is_empty();
        launch.scope.directories = roots.get(1..).unwrap_or_default().to_vec();
        Ok(launch)
    }

    fn new(
        agent: &AgentConfig,
        thread: &str,
        id: &str,
        cwd: PathBuf,
        profile: &str,
    ) -> Result<Self> {
        let (bin, arguments) = command(agent).ok_or_else(|| fail(Code::UNPROCESSABLE_ENTITY))?;
        let executable = executable(bin).ok_or_else(|| fail(Code::UNPROCESSABLE_ENTITY))?;
        let configuration = checkpoint::hash(&serde_json::to_vec(&json!({
            "cwd":cwd, "executable":executable, "args":arguments,
            "env":agent.env, "env_refs":agent.env_refs, "authenticate":agent.authenticate,
            "environment_profile":profile,
        }))?);
        Ok(Self {
            key: AssociationKey {
                thread: owlagent::ThreadId::new(thread),
                peer: id.into(),
                configuration,
            },
            cwd,
            executable,
            arguments,
            scope: PeerScope::default(),
        })
    }
}

pub(crate) fn preserve_association(
    tx: &rusqlite::Transaction<'_>,
    root: &Path,
    snapshot: &Config,
    thread: &Thread,
    next: &ThreadConfig,
) -> Result<()> {
    let stored: Option<(String, String)> = tx
        .query_row(
            "SELECT agent_id,config_digest FROM acp_sessions WHERE thread_id=?",
            [&thread.thread_id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    if let Some((peer, digest)) = stored {
        require(
            next.agent_runtime == AgentRuntime::Acp && next.agent_id == peer,
            Code::CONFLICT,
        )?;
        let next =
            Launch::select(root, snapshot, thread, next).map_err(|_| fail(Code::CONFLICT))?;
        require(next.key.configuration == digest, Code::CONFLICT)?;
    }
    Ok(())
}

impl Plan {
    pub async fn prepare(app: &Shared, snapshot: &Config, thread: &Thread) -> Result<Self> {
        Self::prepare_scoped(app, snapshot, thread, None, None, &[]).await
    }

    pub async fn prepare_scoped(
        app: &Shared,
        snapshot: &Config,
        thread: &Thread,
        roots: Option<&[String]>,
        system_prompt: Option<&str>,
        ancestry: &[String],
    ) -> Result<Self> {
        let conf = &thread.config;
        let mut launch = Launch::select(&app.root, snapshot, thread, conf)?;
        launch.scope.ancestry = ancestry.to_vec();
        if let Some(roots) = roots {
            launch.scope.workspace = true;
            launch.cwd = PathBuf::from(&roots[0]);
            launch.scope.directories = roots[1..].to_vec();
        }
        launch.scope.system = system_prompt.map(str::to_owned);
        launch.scope.file_callbacks = thread.kind == ThreadKind::Root && launch.scope.workspace;
        if launch.cwd.starts_with(app.root.join("acp_tmp")) {
            tokio::fs::create_dir_all(&launch.cwd).await?;
        }
        let agent = &snapshot.resolved.root.agents[&conf.agent_id];
        let mut plan = Self::bind(
            app,
            snapshot,
            agent,
            launch,
            &conf.acp_options,
            thread.project_id.clone(),
        )?;
        plan.surface.collaboration = Some(crate::collaboration::Surface {
            kind: thread.kind,
            role: thread.role,
            inbox: agent
                .capabilities
                .as_ref()
                .and_then(|p| p.inbox)
                .unwrap_or(snapshot.resolved.root.capabilities.inbox),
        });
        Ok(plan)
    }

    fn bind(
        app: &Shared,
        snapshot: &Config,
        agent: &AgentConfig,
        launch: Launch,
        overrides: &Options,
        project_id: Option<String>,
    ) -> Result<Self> {
        let Launch {
            key,
            cwd,
            executable,
            arguments,
            mut scope,
        } = launch;
        // Keep the association key for saved sessions; normalize the paths used by the peer.
        for dir in &mut scope.directories {
            let path = strip_windows_verbatim(dir);
            if path != dir.as_str() {
                *dir = path.into_owned();
            }
        }
        let mut environment = clean_environment();
        environment.insert(
            crate::acp_scope::CHAIN.into(),
            crate::acp_scope::peer_chain(&app.root, &scope.ancestry)?,
        );
        for (name, value) in &agent.env {
            require(valid_env_name(name), Code::UNPROCESSABLE_ENTITY)?;
            environment.insert(
                name.clone(),
                crate::mcp::expand(value)
                    .map_err(|error| fail(Code::UNPROCESSABLE_ENTITY).context(error))?,
            );
        }
        for (name, reference) in &agent.env_refs {
            require(valid_env_name(name), Code::UNPROCESSABLE_ENTITY)?;
            environment.insert(name.clone(), app.credentials.secret(reference)?);
        }
        let mut options = agent.default_options.clone();
        options.extend(overrides.clone());
        Ok(Self {
            key,
            generation: snapshot
                .status
                .generation
                .clone()
                .context("missing configuration generation")?,
            cwd: workspace_path(cwd),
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
                collaboration: None,
            },
            project_id,
            scope,
        })
    }

    pub(crate) fn file_workspace(&self) -> Result<Option<Workspace>> {
        if !self.scope.file_callbacks {
            return Ok(None);
        }
        let roots = std::iter::once(
            self.cwd
                .to_str()
                .context("invalid workspace directory")?
                .to_owned(),
        )
        .chain(self.scope.directories.clone())
        .collect();
        Workspace::bind(roots)
    }

    pub fn inbox_enabled(&self) -> bool {
        self.surface
            .collaboration
            .is_some_and(|surface| surface.inbox)
    }

    fn stdio(&self) -> StdioBinding {
        StdioBinding {
            executable: self.executable.clone(),
            arguments: self.arguments.clone(),
            environment: self.environment.clone(),
            working_directory: self.cwd.clone(),
        }
    }

    async fn connect(
        &self,
        app: &Shared,
        existing: Option<Association>,
        window: Option<&AcpWindow>,
    ) -> Result<Peer> {
        if let Some(peer) = app
            .acp
            .take(existing.as_ref(), &self.generation, &self.scope)
            .await
        {
            return Ok(peer);
        }
        self.connect_fresh(app, existing, window, None, None).await
    }

    async fn connect_fresh(
        &self,
        app: &Shared,
        existing: Option<Association>,
        window: Option<&AcpWindow>,
        fork: Option<SessionFork>,
        mut auth_methods: Option<&mut Vec<AcpAuthMethod>>,
    ) -> Result<Peer> {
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
            let mut peer = Peer::spawn(self.stdio(), &self.scope)?;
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
                        additional_directories: self
                            .scope
                            .directories
                            .iter()
                            .map(PathBuf::from)
                            .collect(),
                        system_prompt_append: self.scope.system.clone(),
                        fork: fork.clone(),
                        mcp_servers: peer.bridge.iter().map(HttpBridge::entry).collect(),
                        capabilities: ClientCapabilities {
                            read_text_file: self.scope.file_callbacks,
                            write_text_file: self.scope.file_callbacks,
                            terminal: false,
                        },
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
            if let Some(offers) = auth_methods.as_deref_mut() {
                let advertised = peer.client.auth_methods();
                if !advertised.is_empty() {
                    *offers = advertised
                        .iter()
                        .map(|method| AcpAuthMethod {
                            id: method.id.clone(),
                            kind: method.kind.clone(),
                            name: method.name.clone(),
                            description: method.description.clone(),
                        })
                        .collect();
                }
            }
            match opened {
                Ok(association) => {
                    peer.association = Some(association);
                    return Ok(peer);
                }
                Err(err) => {
                    app.acp.retire(peer).await;
                    // Unsupported comes from capability negotiation, never from
                    // an ambiguous refusal or timeout of session/fork.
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
            if let Err(error) = peer.client.set_config_option(&option, value).await {
                if matches!(
                    error,
                    AcpError::Refused(_) | AcpError::Setup | AcpError::Unsupported
                ) {
                    return Err(anyhow::Error::new(error).context(OptionConfiguration));
                }
                return Err(error.into());
            }
            ensure!(!peer.client.take_context_reset(), OptionConfiguration);
        }
        peer.options.clone_from(&self.options);
        Ok(())
    }
}

#[derive(Debug, thiserror::Error)]
#[error("ACP could not apply the saved Thread options")]
pub struct OptionConfiguration;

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
    scope: PeerScope,
    bridge: Option<HttpBridge>,
    environment: Option<EnvironmentSession>,
    #[cfg(windows)]
    child: Option<tokio::process::Child>,
}

impl Peer {
    fn spawn(binding: StdioBinding, scope: &PeerScope) -> Result<Self> {
        #[cfg(unix)]
        let client = Client::stdio(binding, peer_limits())?;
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
            (Client::connected(stream, peer_limits()), child)
        };
        #[cfg(not(any(windows, unix)))]
        let client = Client::stdio(binding, peer_limits())?;
        Ok(Self {
            client,
            association: None,
            options: Options::new(),
            scope: scope.clone(),
            bridge: None,
            environment: None,
            #[cfg(windows)]
            child: Some(child),
        })
    }

    async fn close_environment(&mut self) -> Result<()> {
        if let Some(session) = self.environment.take() {
            let errors = session.close(Instant::now() + peer_limits().cleanup).await;
            ensure!(
                errors.is_empty(),
                "ACP environment cleanup failed: {errors:?}"
            );
        }
        Ok(())
    }

    async fn close(&mut self) -> Result<()> {
        let result = self.client.close().await;
        #[cfg(windows)]
        if let Some(child) = &mut self.child
            && child.try_wait()?.is_none()
        {
            tokio::time::timeout(peer_limits().cleanup, child.kill()).await??;
        }
        result?;
        self.close_environment().await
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
    // Tombstone cleanup must not miss peers temporarily taken by eviction or sweep.
    reap: tokio::sync::Mutex<()>,
}

impl AcpSessionPool {
    pub async fn lock(&self, thread: &str) -> tokio::sync::MutexGuard<'_, ()> {
        let mut hash = std::collections::hash_map::DefaultHasher::new();
        thread.hash(&mut hash);
        self.access[(hash.finish() % 32) as usize].lock().await
    }

    async fn take(
        &self,
        association: Option<&Association>,
        generation: &str,
        scope: &PeerScope,
    ) -> Option<Peer> {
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
            && &entry.peer.scope == scope
            && entry.peer.association.as_ref() == association
            && entry.since.elapsed() < IDLE_TTL
        {
            Some(entry.peer)
        } else {
            self.retire(entry.peer).await;
            None
        }
    }

    fn take_for_setup(
        &self,
        plan: &Plan,
        association: Option<&Association>,
        options: &Options,
    ) -> Result<Option<Peer>> {
        if association.is_none() {
            return Ok(None);
        }
        let mut idle = self.idle.lock().unwrap();
        let Some(index) = idle.iter().position(|entry| {
            entry.generation == plan.generation
                && entry.peer.scope == plan.scope
                && entry.peer.association.as_ref() == association
                && entry.since.elapsed() < IDLE_TTL
        }) else {
            return Ok(None);
        };
        validate_peer_options(idle[index].peer.client.config_options(), options)?;
        Ok(Some(idle.remove(index).peer))
    }

    pub(crate) async fn invalidate(&self, thread: &str) {
        let entry = {
            let mut idle = self.idle.lock().unwrap();
            idle.iter()
                .position(|entry| {
                    entry
                        .peer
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

    async fn put(&self, peer: Peer, generation: String) {
        let _reap = self.reap.lock().await;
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

    pub(crate) async fn cleanup_thread(&self, thread: &str) -> bool {
        let _reap = self.reap.lock().await;
        self.clear(thread).await;
        let owns = |peer: &Peer| {
            peer.association
                .as_ref()
                .is_some_and(|a| a.key.thread.as_str() == thread)
        };
        let retries: Vec<_> = self
            .retiring
            .lock()
            .unwrap()
            .extract_if(.., |peer| owns(peer))
            .collect();
        for peer in retries {
            self.retire(peer).await;
        }
        !self.retiring.lock().unwrap().iter().any(owns)
    }

    async fn sweep(&self, generation: Option<&str>) {
        let _reap = self.reap.lock().await;
        let expired = {
            let mut idle = self.idle.lock().unwrap();
            idle.extract_if(.., |entry| {
                generation != Some(entry.generation.as_str()) || entry.since.elapsed() >= IDLE_TTL
            })
            .map(|entry| entry.peer)
            .collect::<Vec<_>>()
        };
        let retry = std::mem::take(&mut *self.retiring.lock().unwrap());
        futures_util::future::join_all(
            expired
                .into_iter()
                .chain(retry)
                .map(|peer| self.retire(peer)),
        )
        .await;
    }

    pub async fn maintain(app: Shared) {
        let mut config = app.config.clone();
        let mut tick = tokio::time::interval(Duration::from_secs(30));
        loop {
            tokio::select! {
                biased;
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

#[derive(Clone)]
pub struct Steer(mpsc::Sender<SteeringOffer>);

struct SteeringOffer {
    content: Vec<Value>,
    text: Option<String>,
    submission: String,
    revision: Option<u64>,
    reply: oneshot::Sender<Result<Value>>,
}

pub struct SteeringOffers {
    peer: PeerSteer,
    receive: mpsc::Receiver<SteeringOffer>,
}

impl Steer {
    pub fn channel(peer: PeerSteer) -> (Self, SteeringOffers) {
        let (send, receive) = mpsc::channel(1);
        (Self(send), SteeringOffers { peer, receive })
    }

    pub async fn send(
        &self,
        content: Vec<Value>,
        text: Option<String>,
        submission: String,
        revision: Option<u64>,
    ) -> Result<Value> {
        let (reply, answer) = oneshot::channel();
        self.0
            .try_send(SteeringOffer {
                content,
                text,
                submission,
                revision,
                reply,
            })
            .map_err(|_| fail(Code::CONFLICT))?;
        answer.await.map_err(|_| fail(Code::CONFLICT))?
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
    pub steering: SteeringOffers,
    pub broker: Arc<AcpApprovalBroker>,
    pub cancel: CancellationToken,
    pub child_limits: Option<owlagent::harness::subagents::PlanLimits>,
    pub(crate) workspace: Option<Workspace>,
    pub allow_silent: bool,
    pub inbox_reminder: bool,
}

impl Turn {
    #[expect(
        clippy::too_many_lines,
        reason = "one ACP prompt keeps transport, approval and display lifetimes together"
    )]
    pub async fn drive(
        self,
        app: &Shared,
    ) -> Result<(StopReason, String, Option<crate::goal::Marker>)> {
        let _cancel_on_exit = self.cancel.clone().drop_guard();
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
                    let prompt_bridge = window
                        .wait(async {
                            if surface.specs().is_empty() {
                                return Ok(None);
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
                                app: app.clone(),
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
                            Ok(Some(bridge::prompt_bridge(
                                surface,
                                dispatcher,
                                peer.bridge.as_ref(),
                            )?))
                        })
                        .await?;
                    let timeout = window.remaining()?;
                    let dispatch_run = run.clone();
                    app.db
                        .write(move |db| {
                            crate::http::require(
                            db.execute(
                                "UPDATE runs SET dispatched=1 WHERE run_id=? AND ended_at IS NULL",
                                [&dispatch_run],
                            )? == 1,
                            Code::CONFLICT,
                        )
                        })
                        .await?;
                    started_prompt = true;
                    let (observations, receiver) = mpsc::channel(64);
                    let (flush, flushes) = crate::display::FlushHandle::channel();
                    self.broker.attach_display(flush);
                    let (callbacks, file_host) = if let Some(workspace) = self.workspace {
                        let (environment, callbacks, host) = workspace.open(FileHost::new(
                            app,
                            self.broker.clone(),
                            thread.clone(),
                            run.clone(),
                            self.epoch,
                            self.cancel.clone(),
                        ));
                        peer.environment = Some(environment);
                        (callbacks, Some(host))
                    } else {
                        (
                            self.broker
                                as Arc<dyn owlagent::harness::subagents::acp::PromptCallbacks>,
                            None,
                        )
                    };
                    let host_server = (prompt_bridge.is_some() && peer.bridge.is_some())
                        .then(|| bridge::SERVER.to_owned());
                    let prompt = Prompt {
                        content: self.content,
                        timeout,
                        callbacks: Some(callbacks),
                        bridge: prompt_bridge,
                        observations,
                    };
                    let observe = observe(
                        app,
                        &mut sink,
                        receiver,
                        flushes,
                        self.steering,
                        thread,
                        run,
                        session,
                        projecting,
                        host_server,
                        self.allow_silent,
                        self.inbox_reminder,
                    );
                    let (result, (stream, answer, marker)) =
                        tokio::join!(peer.client.prompt(prompt, self.controls), observe);
                    // The SDK finishes callbacks before returning a successful prompt.
                    // Failed prompts keep the session on the retiring peer until SDK cleanup.
                    let result = match result {
                        Ok(reason) => peer.close_environment().await.and_then(|()| {
                            if let Some(host) = file_host {
                                host.verify()?;
                            }
                            Ok(reason)
                        }),
                        Err(error) => Err(error.into()),
                    };
                    if let Some((mut stream, mut messages)) = stream {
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
                            .write(app, messages.project(frames), &[], Vec::new(), None)
                            .await
                            .is_err()
                        {
                            sink.reset(app);
                        }
                    }
                    result.map(|reason| (reason, answer, marker))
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
            .is_ok_and(|(reason, _, _)| *reason != StopReason::Cancelled)
            && !self.cancel.is_cancelled()
        {
            app.acp.put(peer, self.plan.generation).await;
        } else {
            self.cancel.cancel();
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

// The SDK groups successive chunks under the same assistant ID. A steering acknowledgement is
// an application display boundary; split only that root message, without changing peer ownership.
#[derive(Default)]
struct AssistantMessages(Option<AssistantMessage>);

struct AssistantMessage {
    original: String,
    displayed: String,
    header: BaseEvent,
    part: u64,
    open: bool,
}

impl AssistantMessages {
    fn interrupt(&mut self) -> Vec<Event> {
        let Some(text) = self.0.as_mut().filter(|text| text.open) else {
            return vec![];
        };
        text.open = false;
        vec![Event::TextMessageEnd {
            header: text.header.clone(),
            subagent_run_id: None,
            message_id: text.displayed.clone(),
        }]
    }

    fn project(&mut self, frames: Vec<Event>) -> Vec<Event> {
        let mut display = Vec::with_capacity(frames.len());
        for mut frame in frames {
            match &mut frame {
                Event::TextMessageStart {
                    header,
                    subagent_run_id: None,
                    message_id,
                    ..
                } => {
                    self.0 = Some(AssistantMessage {
                        original: message_id.clone(),
                        displayed: message_id.clone(),
                        header: header.clone(),
                        part: 0,
                        open: true,
                    });
                }
                Event::TextMessageContent {
                    subagent_run_id: None,
                    message_id,
                    ..
                } if let Some(text) =
                    self.0.as_mut().filter(|text| text.original == *message_id) =>
                {
                    if !text.open {
                        text.part += 1;
                        text.displayed = format!("{}:steer:{}", text.original, text.part);
                        text.open = true;
                        display.push(Event::TextMessageStart {
                            header: text.header.clone(),
                            subagent_run_id: None,
                            message_id: text.displayed.clone(),
                            role: None,
                            name: None,
                        });
                    }
                    message_id.clone_from(&text.displayed);
                }
                Event::TextMessageEnd {
                    subagent_run_id: None,
                    message_id,
                    ..
                } if self
                    .0
                    .as_ref()
                    .is_some_and(|text| text.original == *message_id) =>
                {
                    let text = self.0.take().expect("tracked root text");
                    if !text.open {
                        continue;
                    }
                    *message_id = text.displayed;
                }
                _ => (),
            }
            display.push(frame);
        }
        display
    }
}

fn is_root(item: &Observation, session: &str) -> bool {
    item.session_id == session && item.session == ObservedSession::Root
}

fn root_text<'a>(item: &'a Observation, session: &str) -> Option<&'a str> {
    if is_root(item, session)
        && item.update["sessionUpdate"] == "agent_message_chunk"
        && item.update["content"]["type"] == "text"
    {
        item.update["content"]["text"].as_str()
    } else {
        None
    }
}

#[expect(
    clippy::too_many_arguments,
    clippy::too_many_lines,
    reason = "the projection driver owns a single scoped ACP observation stream"
)]
async fn observe(
    app: &Shared,
    sink: &mut DisplaySink,
    mut receive: mpsc::Receiver<Observation>,
    mut flushes: mpsc::Receiver<oneshot::Sender<()>>,
    mut steering: SteeringOffers,
    thread: String,
    run: String,
    session: String,
    mut projecting: bool,
    host_server: Option<String>,
    allow_silent: bool,
    mut inbox_reminder: bool,
) -> (
    Option<(AcpRunStream, AssistantMessages)>,
    String,
    Option<crate::goal::Marker>,
) {
    let mut stream = None;
    let mut messages = AssistantMessages::default();
    let mut answer = String::new();
    let mut remaining = 8_192usize;
    let mut tail = crate::goal::Tail::default();
    let mut pending =
        FuturesUnordered::<owlagent::BoxFuture<'_, (SteeringOffer, SteeringEvidence)>>::new();
    let mut observing = true;
    let mut offering = true;
    let mut flush_open = true;
    let mut flush = None::<(usize, oneshot::Sender<()>)>;
    let mut prefix = allow_silent.then(|| (String::new(), Vec::<Observation>::new()));
    let timer = tokio::time::sleep(Duration::from_mins(10));
    tokio::pin!(timer);
    let mut reminder = None;
    while observing || !pending.is_empty() {
        let ready = if let Some((remaining, _)) = &mut flush {
            // A visible permission ends the silent prefix. Drain only the observations
            // already queued at the barrier; later peer output cannot delay its ACK.
            if let Some((_, buffered)) = prefix.take() {
                buffered
            } else if *remaining != 0 {
                *remaining -= 1;
                vec![receive.try_recv().expect("frozen observation prefix")]
            } else {
                let (_, ack) = flush.take().expect("active flush barrier");
                if projecting && sink.flush(app).await.is_err() {
                    projecting = false;
                    sink.reset(app);
                }
                let _ = ack.send(());
                continue;
            }
        } else {
            let deadline = if projecting { sink.deadline() } else { None };
            let item = tokio::select! {
                biased;
                ack = flushes.recv(), if flush_open => {
                    if let Some(ack) = ack {
                        flush = Some((receive.len(), ack));
                    } else {
                        flush_open = false;
                    }
                    continue;
                }
                () = crate::display::due(deadline) => {
                    if sink.flush(app).await.is_err() {
                        projecting = false;
                        sink.reset(app);
                    }
                    continue;
                }
                Some((offer, evidence)) = pending.next(), if !pending.is_empty() => {
                    let result = async {
                        let SteeringEvidence::Acknowledged(ack) = evidence else { return Err(fail(Code::CONFLICT)); };
                        let delivered = steering_outcome(&ack).map_or(ack["accepted"] == true, |outcome| outcome == "injected");
                        let value = json!(owlagent_protocol::SteeringReceipt::Acp {
                            submission_id: offer.submission.clone(), acp_acknowledgement: ack,
                        });
                        if !delivered { return Ok(value); }
                        // The receipt and draft must commit before the accepted text becomes observable.
                        crate::runs::persist_acp_steering(app, thread.clone(), run.clone(), offer.submission, offer.revision, &value).await?;
                        if projecting && let Some(text) = offer.text.as_deref()
                            && sink.write(app, messages.interrupt(), &[], vec![], Some(text)).await.is_err()
                        {
                            projecting = false;
                            sink.reset(app);
                        }
                        Ok(value)
                    }.await;
                    let _ = offer.reply.send(result);
                    continue;
                }
                offer = steering.receive.recv(), if observing && offering => {
                    if let Some(mut offer) = offer {
                        let peer = &steering.peer;
                        pending.push(Box::pin(async move {
                            let evidence = peer.send(std::mem::take(&mut offer.content)).await;
                            (offer, evidence)
                        }));
                    } else {
                        offering = false;
                    }
                    continue;
                }
                () = &mut timer, if observing && inbox_reminder => {
                    inbox_reminder = false;
                    reminder = Some(Box::pin(steering.peer.send(vec![json!({"type":"text", "text":crate::collaboration::INBOX_REMINDER})])));
                    continue;
                }
                () = async { let _ = reminder.as_mut().expect("scheduled reminder").await; }, if reminder.is_some() => {
                    reminder = None;
                    continue;
                }
                item = receive.recv(), if observing => item,
            };
            if let Some(item) = item {
                if let Some((mut text, mut buffered)) = prefix.take() {
                    if let Some(chunk) = root_text(&item, &session) {
                        text.push_str(chunk);
                        buffered.push(item);
                        if text.len() <= 128
                            && ("[FINISH_SILENTLY]".starts_with(text.trim_start())
                                || text.trim() == "[FINISH_SILENTLY]")
                        {
                            prefix = Some((text, buffered));
                            continue;
                        }
                        buffered
                    } else if !buffered.is_empty()
                        && is_root(&item, &session)
                        && item.update["sessionUpdate"] == "tool_call"
                    {
                        buffered.push(item);
                        buffered
                    } else {
                        // Usage, mode and other sessions do not end a root text prefix.
                        prefix = Some((text, buffered));
                        vec![item]
                    }
                } else {
                    vec![item]
                }
            } else {
                observing = false;
                steering.receive.close();
                prefix.take().map_or_else(Vec::new, |(text, buffered)| {
                    if text.trim() == "[FINISH_SILENTLY]" {
                        vec![]
                    } else {
                        buffered
                    }
                })
            }
        };
        for item in ready {
            if let Some(chunk) = root_text(&item, &session) {
                tail.push(chunk);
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
                    Ok(batch) => sink
                        .write(app, messages.project(batch), &[], Vec::new(), None)
                        .await
                        .is_ok(),
                    Err(_) => false,
                };
                if !saved {
                    projecting = false;
                    sink.reset(app);
                }
            }
        }
    }
    if projecting && sink.flush(app).await.is_err() {
        projecting = false;
        sink.reset(app);
    }
    let stream = projecting.then(|| {
        stream
            .unwrap_or_else(|| AcpRunStream::start(thread, run, session, String::new(), 0, None).0)
    });
    (
        stream.map(|stream| (stream, messages)),
        answer,
        tail.marker(),
    )
}

/// This connection never enters the main peer pool and does not publish an association.
pub struct SidePeer(Peer);

impl SidePeer {
    pub async fn open(
        app: &Shared,
        snapshot: &Config,
        thread: &Thread,
        cancel: &CancellationToken,
        allow_fork: bool,
        ancestry: &[String],
    ) -> Result<(Self, bool)> {
        let plan = Plan::prepare_scoped(app, snapshot, thread, None, None, ancestry).await?;
        let window = AcpWindow {
            deadline: Instant::now() + Duration::from_secs(45),
            cancel: cancel.clone(),
        };
        let candidate = if allow_fork {
            Candidate::select(app, thread, &plan.key.configuration, &plan.generation).await?
        } else {
            None
        };
        if let Some(candidate) = candidate
            && candidate.valid().await?
        {
            let mut peer = Peer::spawn(plan.stdio(), &plan.scope)?;
            let result = Self::setup(&plan, &window, &mut peer, Some(candidate.setup(true))).await;
            let refused = peer.client.fork_outcome() == ForkOutcome::Refused;
            let error = match result {
                Ok(()) => match candidate.valid().await {
                    Ok(true) => {
                        let forked = peer.client.fork_outcome() == ForkOutcome::Forked;
                        return Ok((Self(peer), forked));
                    }
                    Ok(false) => fail(Code::CONFLICT),
                    Err(error) => error,
                },
                Err(error) => error,
            };
            app.acp.retire(peer).await;
            if !refused || !candidate.valid().await? {
                return Err(error);
            }
        }
        let mut peer = Peer::spawn(plan.stdio(), &plan.scope)?;
        if let Err(error) = Self::setup(&plan, &window, &mut peer, None).await {
            app.acp.retire(peer).await;
            return Err(error);
        }
        Ok((Self(peer), false))
    }

    async fn setup(
        plan: &Plan,
        window: &AcpWindow,
        peer: &mut Peer,
        fork: Option<SessionFork>,
    ) -> Result<()> {
        window
            .wait(async {
                peer.association = Some(
                    peer.client
                        .open(SessionSetup {
                            key: plan.key.clone(),
                            existing: None,
                            cwd: plan.cwd.clone(),
                            additional_directories: plan
                                .scope
                                .directories
                                .iter()
                                .map(PathBuf::from)
                                .collect(),
                            system_prompt_append: None,
                            fork,
                            mcp_servers: Vec::new(),
                            capabilities: ClientCapabilities::default(),
                            authenticate: plan.authenticate.clone(),
                            profile: Profile::default(),
                        })
                        .await?
                        .clone(),
                );
                plan.apply_options(peer).await
            })
            .await
    }

    pub async fn prompt(
        &mut self,
        text: String,
        cancel: &CancellationToken,
        send: &mpsc::Sender<owlagent_protocol::SideEvent>,
    ) -> Result<String> {
        let (controls, _) = PromptControls::new(cancel.clone());
        let (observations, mut receive) = mpsc::channel::<Observation>(32);
        let prompt = Prompt {
            content: vec![json!({"type":"text", "text":text})],
            timeout: Duration::from_mins(5),
            callbacks: None,
            bridge: None,
            observations,
        };
        let session = &self
            .0
            .association
            .as_ref()
            .context("missing side ACP association")?
            .session_id;
        let consume = async {
            let mut answer = String::new();
            while let Some(item) = receive.recv().await {
                if let Some(delta) = root_text(&item, session) {
                    let extra = 8192usize.saturating_sub(answer.len());
                    answer.push_str(&delta[..delta.floor_char_boundary(extra.min(delta.len()))]);
                    send.send(owlagent_protocol::SideEvent::Text {
                        delta: delta.to_owned(),
                    })
                    .await?;
                }
            }
            Ok::<_, anyhow::Error>(answer)
        };
        let (reason, answer) = tokio::join!(self.0.client.prompt(prompt, controls), consume);
        ensure!(
            reason? == StopReason::EndTurn,
            "side ACP turn did not complete"
        );
        answer
    }

    pub async fn close(self, app: &Shared) {
        app.acp.retire(self.0).await;
    }
}

pub fn routes() -> Router<Shared> {
    Router::new()
        .route("/acp/presets", get(presets))
        .route("/agents/{id}/acp/probe", post(probe))
        .route("/threads/{id}/acp/session", post(setup_session))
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
            let launch = Launch::new(&agent, &key, &id, cwd.path().to_owned(), "local")?;
            let plan = Plan::bind(&state, &snapshot, &agent, launch, &Options::new(), None)?;
            let window = AcpWindow {
                deadline: Instant::now() + Duration::from_secs(10),
                cancel: state.stop.clone(),
            };
            let mut result = AcpProbe::default();
            if let Ok(peer) = plan
                .connect_fresh(
                    &state,
                    None,
                    Some(&window),
                    None,
                    Some(&mut result.auth_methods),
                )
                .await
            {
                result.available = true;
                result.config_options = peer.client.config_options().to_vec();
                state.acp.retire(peer).await;
            }
            Ok::<_, anyhow::Error>(result)
        })
        .await
        .context("ACP probe task")?;
    Ok(Json(result.unwrap_or_default()))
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

pub(crate) async fn fork_workspace(
    app: &Shared,
    source: Thread,
    request: owlagent_protocol::ForkThread,
    workspace: owlagent_protocol::SessionWorkspace,
) -> Result<Thread> {
    // The fork route holds the source's Thread admission gate.
    let _guard = app.acp.lock(&source.thread_id).await;
    let snapshot = app.config.borrow().clone();
    require(
        source.kind == ThreadKind::Root && source.role == ThreadRole::Ordinary && !source.archived,
        Code::NOT_FOUND,
    )?;
    crate::acp_scope::environment(true, &source.config.environment_profile_id)?;
    require(
        workspace
            .agent_id
            .as_ref()
            .is_none_or(|agent| agent == &source.config.agent_id)
            && workspace
                .environment_profile_id
                .as_deref()
                .is_none_or(|env| env == "local")
            && workspace.model_id.is_none(),
        Code::UNPROCESSABLE_ENTITY,
    )?;
    let roots = crate::acp_scope::workspace(workspace.roots)?;
    validate_saved_cwd(&source, &snapshot, &roots)?;
    let prior = Plan::prepare(app, &snapshot, &source).await?;
    let candidate = Candidate::select(app, &source, &prior.key.configuration, &prior.generation)
        .await?
        .ok_or_else(|| fail(Code::CONFLICT))?;
    let mut target = source.clone();
    target.thread_id = threads::new_id("thread");
    target.config.workspace_roots = roots.clone();
    let append = request.system_prompt_append.as_deref();
    require(
        append.is_none_or(|text| !text.trim().is_empty() && text.len() <= 64 * 1024),
        Code::UNPROCESSABLE_ENTITY,
    )?;
    let mut plan = Plan::prepare_scoped(
        app,
        &snapshot,
        &target,
        Some(&roots),
        append,
        request.acp_ancestry.as_deref().unwrap_or_default(),
    )
    .await?;
    require(candidate.valid().await?, Code::CONFLICT)?;
    let mut peer = plan
        .connect_fresh(app, None, None, Some(candidate.setup(false)), None)
        .await
        .map_err(|_| fail(Code::BAD_GATEWAY))?;
    let result = async {
        require(peer.client.fork_outcome() == ForkOutcome::Forked, Code::BAD_GATEWAY)?;
        validate_peer_options(peer.client.config_options(), &request.acp_options)?;
        plan.options.extend(request.acp_options.clone());
        target.config.acp_options.extend(request.acp_options.clone());
        let overrides = serde_json::to_string(&target.config.acp_options)?;
        plan.apply_options(&mut peer).await.map_err(|_| fail(Code::UNPROCESSABLE_ENTITY))?;
        let association = peer.association.clone().context("missing forked ACP association")?;
        let options = serde_json::to_string(peer.client.config_options())?;
        app.db.write(move |tx| {
            let current = threads::fenced(tx, &source.thread_id, &request.head)?;
            require(!current.archived && current.kind == ThreadKind::Root && current.role == ThreadRole::Ordinary && candidate.valid_tx(tx)?, Code::CONFLICT)?;
            let dest = association.key.thread.as_str();
            threads::copy_workspace(tx, &source.thread_id, dest, &roots)?;
            tx.execute("UPDATE threads SET history_revision=1 WHERE thread_id=?", [dest])?;
            tx.execute("UPDATE thread_configs SET acp_options_json=? WHERE thread_id=?", params![overrides, dest])?;
            tx.execute(
                "INSERT INTO acp_sessions(thread_id,agent_id,config_digest,peer_session_id,options_json,updated_at)
                 VALUES(?,?,?,?,?,?)",
                params![dest, association.key.peer, association.key.configuration, association.session_id, options, now()?],
            )?;
            threads::find(tx, dest)
        }).await
    }.await;
    if let Ok(thread) = &result {
        app.acp.put(peer, plan.generation).await;
        app.hub.invalidate("thread", &thread.thread_id);
    } else {
        app.acp.retire(peer).await;
    }
    result
}

async fn setup_session(
    State(app): State<Shared>,
    RoutePath(id): RoutePath<String>,
    Json(setup): Json<AcpSessionSetup>,
) -> ApiResult<Json<AcpOptions>> {
    let state = app.clone();
    let options = app
        .tasks
        .spawn(async move { open_scoped(&state, id, setup).await })
        .await
        .context("ACP setup task")??;
    Ok(Json(options))
}

fn validate_saved_cwd(thread: &Thread, snapshot: &Config, roots: &[String]) -> Result<()> {
    let saved = crate::acp_scope::saved_roots(thread, &snapshot.projects)
        .first()
        .ok_or_else(|| fail(Code::NOT_FOUND))?;
    let cwd = crate::acp_scope::workspace(vec![saved.clone()])?;
    require(roots[0] == cwd[0], Code::UNPROCESSABLE_ENTITY)
}

async fn open_scoped(app: &Shared, id: String, setup: AcpSessionSetup) -> Result<AcpOptions> {
    let _admission = app.thread_bus.lock(&id).await;
    let _guard = app.acp.lock(&id).await;
    let tid = id.clone();
    let roots = crate::acp_scope::workspace(setup.workspace_roots)?;
    let version = setup.expected_config_version;
    let snapshot = app.config.borrow().clone();
    let root_config = snapshot.resolved.clone();
    let has_patch = setup.config_patch.is_some();
    let (configured, rebind) = app
        .db
        .read(move |db| {
            threads::idle(db, &tid)?;
            let mut thread = threads::find(db, &tid)?;
            require(
                thread.kind == ThreadKind::Root
                    && thread.role == ThreadRole::Ordinary
                    && !thread.archived,
                Code::NOT_FOUND,
            )?;
            let mut rebind = false;
            if let Some(patch) = &setup.config_patch {
                let next = threads::preview_config(&root_config.root, &thread, patch)?;
                rebind = threads::workspace_rebind(db, &thread, &next)?;
                thread.config = next;
            }
            require(
                thread.config.agent_runtime == AgentRuntime::Acp,
                Code::UNPROCESSABLE_ENTITY,
            )?;
            require(
                u64::try_from(thread.config_version)? == version,
                Code::CONFLICT,
            )?;
            crate::acp_scope::environment(true, &thread.config.environment_profile_id)?;
            Ok((thread, rebind))
        })
        .await?;
    require(
        setup
            .system_prompt_append
            .as_ref()
            .is_none_or(|text| !text.trim().is_empty() && text.len() <= 64 * 1024),
        Code::UNPROCESSABLE_ENTITY,
    )?;
    validate_saved_cwd(&configured, &snapshot, &roots)?;
    let mut plan = Plan::prepare_scoped(
        app,
        &snapshot,
        &configured,
        Some(&roots),
        setup.system_prompt_append.as_deref(),
        setup.acp_ancestry.as_deref().unwrap_or_default(),
    )
    .await?;
    let existing = if rebind {
        None
    } else {
        plan.existing(app).await?
    };
    let mut peer = match app
        .acp
        .take_for_setup(&plan, existing.as_ref(), &setup.options)?
    {
        Some(peer) => peer,
        None => plan
            .connect_fresh(app, existing, None, None, None)
            .await
            .map_err(|_| fail(Code::BAD_GATEWAY))?,
    };
    let result = scoped_options(
        app,
        version,
        configured.config,
        setup.options,
        has_patch,
        &mut plan,
        &mut peer,
    )
    .await;
    if result.is_ok() {
        app.acp.invalidate(&id).await;
        app.acp.put(peer, plan.generation).await;
        app.hub.invalidate("thread", &id);
    } else {
        app.acp.retire(peer).await;
    }
    result
}

async fn scoped_options(
    app: &Shared,
    version: u64,
    mut config: ThreadConfig,
    options: Options,
    has_patch: bool,
    plan: &mut Plan,
    peer: &mut Peer,
) -> Result<AcpOptions> {
    validate_peer_options(peer.client.config_options(), &options)?;
    plan.options.extend(options.clone());
    let changed = has_patch
        || options
            .iter()
            .any(|(id, value)| config.acp_options.get(id) != Some(value));
    config.acp_options.extend(options);
    plan.apply_options(peer)
        .await
        .map_err(|_| fail(Code::UNPROCESSABLE_ENTITY))?;
    let config_options = peer.client.config_options().to_vec();
    let encoded = serde_json::to_string(&config_options)?;
    let association = peer
        .association
        .clone()
        .context("missing ACP association")?;
    let overrides = config.acp_options.clone();
    app.db.write(move |tx| {
        let id = association.key.thread.as_str();
        threads::idle(tx, id)?;
        let thread = threads::find(tx, id)?;
        require(u64::try_from(thread.config_version)? == version && !thread.archived, Code::CONFLICT)?;
        if changed {
            if threads::workspace_rebind(tx, &thread, &config)? {
                tx.execute("DELETE FROM acp_sessions WHERE thread_id=?", [id])?;
            }
            threads::patch_config(tx, id, version, &config)?;
        }
        let count = tx.execute(
            "INSERT INTO acp_sessions(thread_id,agent_id,config_digest,peer_session_id,options_json,updated_at)
             VALUES (?,?,?,?,?,?) ON CONFLICT(thread_id) DO UPDATE SET options_json=excluded.options_json, updated_at=excluded.updated_at
             WHERE acp_sessions.agent_id=excluded.agent_id AND acp_sessions.config_digest=excluded.config_digest
             AND acp_sessions.peer_session_id=excluded.peer_session_id",
            params![id, association.key.peer, association.key.configuration, association.session_id, encoded, now()?],
        )?;
        require(count == 1, Code::CONFLICT)
    }).await?;
    Ok(AcpOptions {
        config_version: version + u64::from(changed),
        overrides,
        config_options,
    })
}

fn validate_peer_options(specs: &[Value], options: &Options) -> Result<()> {
    for (id, value) in options {
        let valid = specs
            .iter()
            .find(|spec| spec["id"] == **id)
            .is_some_and(|spec| match value {
                AcpOptionValue::Select(value) => {
                    spec["type"] == "select"
                        && spec["options"].as_array().is_some_and(|items| {
                            items.iter().any(|item| {
                                item["value"] == **value
                                    || item["options"].as_array().is_some_and(|group| {
                                        group.iter().any(|item| item["value"] == **value)
                                    })
                            })
                        })
                }
                AcpOptionValue::Boolean(_) => spec["type"] == "boolean",
            });
        require(valid, Code::UNPROCESSABLE_ENTITY)?;
    }
    Ok(())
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
            let _admission = app.thread_bus.lock(&id).await;
            let _guard = app.acp.lock(&id).await;
            let tid = id.clone();
            let mut thread = app
                .db
                .read(move |db| {
                    threads::require_root(db, &tid)?;
                    let t = threads::find(db, &tid)?;
                    require(
                        t.config.agent_runtime == AgentRuntime::Acp,
                        Code::UNPROCESSABLE_ENTITY,
                    )?;
                    threads::idle(db, &tid)?;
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
