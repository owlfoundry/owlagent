//! Resolve peer launch bindings and commit the durable Thread association.
use super::{Options, driver::AcpWindow, pool::Peer};
use crate::{
    acp_bridge::{HttpBridge, Surface},
    acp_environment::Workspace,
    acp_scope::{PeerScope, strip_windows_verbatim, workspace_path},
    checkpoint,
    config::{AcpPreset, AgentConfig, Config},
    http::{Shared, fail, require},
    now,
};
use anyhow::{Context, Result, ensure};
use axum::http::StatusCode as Code;
use owlagent::harness::subagents::acp::{
    AcpError, Association, AssociationKey, ClientCapabilities, ConfigValue, Profile, SessionFork,
    SessionSetup, StdioBinding,
};
use owlagent_protocol::{
    AcpAuthMethod, AcpOptionValue, AgentRuntime, Thread, ThreadConfig, ThreadKind,
};
use rusqlite::{OptionalExtension, params};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
};

pub struct Plan {
    pub(super) key: AssociationKey,
    pub(super) generation: String,
    pub(super) cwd: PathBuf,
    executable: PathBuf,
    arguments: Vec<String>,
    environment: BTreeMap<String, String>,
    pub(super) authenticate: Option<String>,
    pub(super) options: Options,
    sticky_controls: crate::model_controls::Resolved,
    effective_controls: crate::model_controls::Resolved,
    pub(super) surface: Surface,
    pub(super) browser_keys: Vec<String>,
    pub(super) project_id: Option<String>,
    pub(super) scope: PeerScope,
}

pub(crate) fn local_profile(profile: &str) -> bool {
    matches!(profile, "default" | "local")
}

pub(super) struct Launch {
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

    pub(super) fn new(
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

pub(crate) async fn prepare_association(
    root: PathBuf,
    snapshot: Config,
    mut thread: Thread,
    next: ThreadConfig,
) -> Result<Option<AssociationKey>> {
    if next.agent_runtime != AgentRuntime::Acp {
        return Ok(None);
    }
    thread.config = next;
    Ok(tokio::task::spawn_blocking(move || {
        Launch::select(&root, &snapshot, &thread, &thread.config)
            .ok()
            .map(|launch| launch.key)
    })
    .await?)
}

pub(crate) fn preserve_association(
    tx: &rusqlite::Transaction<'_>,
    thread_id: &str,
    key: Option<&AssociationKey>,
) -> Result<()> {
    let stored: Option<(String, String)> = tx
        .query_row(
            "SELECT agent_id,config_digest FROM acp_sessions WHERE thread_id=?",
            [thread_id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    if let Some((peer, digest)) = stored {
        require(
            key.is_some_and(|key| key.peer == peer && key.configuration == digest),
            Code::CONFLICT,
        )?;
    }
    Ok(())
}

impl Plan {
    pub(crate) fn set_owner_tools(&mut self, allowed: bool) {
        if !allowed {
            self.browser_keys.clear();
            self.surface.browser_handback = false;
            self.surface.collaboration = None;
            self.surface.codeact = false;
            self.surface.execution = None;
        } else if let Some(surface) = &mut self.surface.collaboration {
            surface.bot_reports = surface.role != owlagent_protocol::ThreadRole::Worker;
        }
    }
    pub(crate) fn set_execution(
        &mut self,
        execution: Option<crate::config::ToolExecutionSettings>,
    ) {
        self.surface.execution = execution;
        self.surface.codeact &= execution.is_some();
    }

    pub(crate) fn tool_guidance(&self) -> Vec<String> {
        use owlagent::harness::tools::{
            PermissionMode, ToolDeclaration, collect_host_toolset_instructions_from_declarations,
        };
        let tools = self
            .surface
            .specs()
            .into_iter()
            .map(|spec| {
                let mut declaration = ToolDeclaration::new(spec.name, spec.input_schema);
                declaration.presentation.instructions = Some(spec.description);
                declaration
            })
            .collect::<Vec<_>>();
        let mut guidance = collect_host_toolset_instructions_from_declarations(
            tools.iter().map(|tool| (tool, PermissionMode::Allow)),
            false,
        );
        if let Some(wait) = self
            .surface
            .execution
            .and_then(crate::config::ToolExecutionSettings::auto_wait)
        {
            guidance.push(format!("Eligible owlagent-host calls that are still running after {} seconds return a tool_execution_receipt. Do not repeat the call; use tool_execution_result or tool_execution_wait with the execution ID.", wait.as_secs()));
        }
        guidance
    }

    pub(crate) fn set_schedule_tools(&mut self, allowed: bool) {
        self.surface.schedule_tools = allowed;
    }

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
        if thread.kind == ThreadKind::Root {
            plan.browser_keys = crate::browser::thread_keys(app, &snapshot.resolved.root, thread);
            plan.surface.browser_handback = !plan.browser_keys.is_empty();
        }
        plan.surface.collaboration = Some(crate::collaboration::Surface {
            kind: thread.kind,
            role: thread.role,
            bot_reports: false,
            inbox: agent
                .capabilities
                .as_ref()
                .and_then(|p| p.inbox)
                .unwrap_or(snapshot.resolved.root.capabilities.inbox),
        });
        Ok(plan)
    }

    pub(super) fn bind(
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
            sticky_controls: BTreeMap::new(),
            effective_controls: BTreeMap::new(),
            browser_keys: Vec::new(),
            surface: Surface {
                schedule_tools: false,
                browser_handback: false,
                file_memory: snapshot.resolved.root.memory.enabled
                    && snapshot.resolved.root.capabilities.file_memory
                    && agent
                        .capabilities
                        .as_ref()
                        .and_then(|patch| patch.file_memory)
                        .unwrap_or(true),
                questions: snapshot.resolved.root.capabilities.user_interaction,
                web: snapshot.resolved.root.capabilities.web.enabled,
                codeact: snapshot.resolved.root.tools.enable_codeact
                    && agent
                        .capabilities
                        .as_ref()
                        .and_then(|p| p.codeact)
                        .unwrap_or(snapshot.resolved.root.capabilities.codeact),
                execution: None,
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

    pub(super) fn stdio(&self) -> StdioBinding {
        StdioBinding {
            executable: self.executable.clone(),
            arguments: self.arguments.clone(),
            environment: self.environment.clone(),
            working_directory: self.cwd.clone(),
        }
    }

    pub(super) async fn connect(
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

    pub(super) async fn connect_fresh(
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

    pub(super) async fn existing(&self, app: &Shared) -> Result<Option<Association>> {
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

    pub(super) async fn configure(
        &self,
        app: &Shared,
        run: &str,
        epoch: u64,
        peer: &mut Peer,
    ) -> Result<(String, Options)> {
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
        let advertised = serde_json::to_string(peer.client.config_options())?;
        let baseline = app.db.write(move |tx| {
            let n = tx.execute(
                "INSERT INTO acp_sessions(thread_id,agent_id,config_digest,peer_session_id,updated_at,options_json)
                 SELECT ?,?,?,?,?,? FROM runs JOIN threads USING(thread_id) WHERE run_id=?
                 AND thread_id=? AND runs.writer_epoch=? AND threads.writer_epoch=? AND ended_at IS NULL
                 ON CONFLICT(thread_id) DO UPDATE SET updated_at=excluded.updated_at, options_json=excluded.options_json
                 WHERE acp_sessions.agent_id=excluded.agent_id AND acp_sessions.config_digest=excluded.config_digest
                 AND acp_sessions.peer_session_id=excluded.peer_session_id",
                params![key.thread.as_str(),key.peer,key.configuration,stored,now()?,advertised,owner,key.thread.as_str(),epoch,epoch],
            )?;
            require(n == 1, Code::CONFLICT)?;
            Ok(tx.query_row("SELECT control_baseline_json FROM acp_sessions WHERE thread_id=?", [key.thread.as_str()], |row| row.get::<_, String>(0))?)
        }).await?;
        self.apply_options(peer).await?;
        let mut baseline: Options = serde_json::from_str(&baseline)?;
        let specs = peer.client.config_options();
        let controls = crate::model_controls::peer_options(specs, &self.sticky_controls)
            .context(OptionConfiguration)?;
        let effective = crate::model_controls::peer_options(specs, &self.effective_controls)
            .context(OptionConfiguration)?;
        baseline.retain(|name, _| {
            peer.client
                .config_options()
                .iter()
                .any(|spec| spec["id"] == name.as_str())
        });
        for name in controls.keys().chain(effective.keys()) {
            if !baseline.contains_key(name) {
                baseline.insert(name.clone(), Self::current_option(peer, name)?);
            }
        }
        let encoded = serde_json::to_string(&baseline)?;
        let tid = self.key.thread.as_str().to_owned();
        app.db
            .write(move |tx| {
                tx.execute(
                    "UPDATE acp_sessions SET control_baseline_json=? WHERE thread_id=?",
                    params![encoded, tid],
                )?;
                Ok(())
            })
            .await?;
        // Restore peer values (or explicit ACP options) for axes whose sticky
        // layer was removed, including after transport retirement or restart.
        for (name, value) in &mut baseline {
            if let Some(explicit) = self.options.get(name) {
                value.clone_from(explicit);
            }
        }
        let mut sticky = baseline.clone();
        sticky.extend(controls);
        Self::set_options(peer, &sticky).await?;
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
        baseline.extend(effective);
        baseline.retain(|name, value| sticky.get(name) != Some(value));
        Ok((session, baseline))
    }

    pub(crate) fn model_controls(
        &mut self,
        sticky: crate::model_controls::Resolved,
        effective: crate::model_controls::Resolved,
    ) {
        self.sticky_controls = sticky;
        self.effective_controls = effective;
    }

    pub(super) async fn apply_options(&self, peer: &mut Peer) -> Result<()> {
        Self::set_options(peer, &self.options).await
    }

    pub(super) async fn apply_run_options(peer: &mut Peer, options: &Options) -> Result<Options> {
        validate_peer_options(peer.client.config_options(), options)
            .context(OptionConfiguration)?;
        let mut previous = Options::new();
        for name in options.keys() {
            let value = Self::current_option(peer, name)?;
            previous.insert(name.clone(), value);
        }
        Self::set_options(peer, options).await?;
        Ok(previous)
    }

    fn current_option(peer: &Peer, name: &str) -> Result<AcpOptionValue> {
        peer.client
            .config_options()
            .iter()
            .find(|spec| spec["id"] == name)
            .and_then(|spec| serde_json::from_value(spec["currentValue"].clone()).ok())
            .or_else(|| peer.options.get(name).cloned())
            .context(OptionConfiguration)
    }

    pub(super) async fn set_options(peer: &mut Peer, options: &Options) -> Result<()> {
        let mut ordered = options.iter().collect::<Vec<_>>();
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
        peer.options.extend(options.clone());
        Ok(())
    }
}

#[derive(Debug, thiserror::Error)]
#[error("ACP could not apply the saved Thread options")]
pub struct OptionConfiguration;

pub(super) fn preset_command(preset: AcpPreset) -> Option<(&'static str, &'static [&'static str])> {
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

pub(super) fn validate_peer_options(specs: &[Value], options: &Options) -> Result<()> {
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
