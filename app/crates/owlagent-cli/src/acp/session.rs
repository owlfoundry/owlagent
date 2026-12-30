use super::{Error, Rpc, Service, observe, turn};
use owlagent_client::Client;
use owlagent_protocol::{
    AcpOptionValue, AcpSessionSetup, AgentRuntime, ConfigPatch, CreateThread, MetadataPatch,
    ModelAuthStatus, Selectors, SessionWorkspace, Thread, ThreadRole,
};
use owlagent_server::acp_scope::{saved_roots, strip_windows_verbatim};
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::BTreeMap;

#[derive(Clone)]
pub(super) struct Session {
    pub roots: Vec<String>,
    pub append: Option<String>,
    pub goal: bool,
    pub pending: u64,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Setup {
    cwd: String,
    #[serde(default)]
    additional_directories: Option<Vec<String>>,
    #[serde(default)]
    mcp_servers: Vec<Value>,
    system_prompt: Option<PromptAppend>,
    #[serde(default)]
    config_options: Vec<Choice>,
}

#[derive(Deserialize)]
struct PromptAppend {
    mode: String,
    content: Vec<Value>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Choice {
    config_id: String,
    value: AcpOptionValue,
}

type Choices = BTreeMap<String, AcpOptionValue>;

fn decode<T: serde::de::DeserializeOwned>(params: &Value) -> Rpc<T> {
    serde_json::from_value(params.clone()).map_err(|_| Error::invalid("Invalid session parameters"))
}

fn string<'a>(params: &'a Value, key: &str) -> Rpc<&'a str> {
    params[key]
        .as_str()
        .filter(|s| !s.trim().is_empty())
        .ok_or_else(|| Error::invalid("Missing or invalid string parameter"))
}

pub(super) fn id(params: &Value) -> Rpc<&str> {
    string(params, "sessionId")
}

fn choices(values: Vec<Choice>) -> Rpc<Choices> {
    let mut options = BTreeMap::new();
    for value in values {
        if value.config_id.trim().is_empty()
            || options.insert(value.config_id, value.value).is_some()
        {
            return Err(Error::invalid("Invalid or duplicate configuration option"));
        }
    }
    Ok(options)
}

fn take_select(options: &mut Choices, key: &str) -> Rpc<Option<String>> {
    match options.remove(key) {
        Some(AcpOptionValue::Select(value)) if !value.trim().is_empty() => Ok(Some(value)),
        Some(_) => Err(Error::invalid(
            "This configuration option requires a selection",
        )),
        None => Ok(None),
    }
}

async fn workspace(client: &Client, cwd: String, additional: Vec<String>) -> Rpc<Vec<String>> {
    if additional.len() > 64 {
        return Err(Error::invalid("Too many additional workspace directories"));
    }
    let roots: Vec<_> = std::iter::once(cwd).chain(additional).collect();
    Ok(client.workspace(&roots).await?)
}

fn append(prompt: Option<PromptAppend>) -> Rpc<Option<String>> {
    let Some(prompt) = prompt else {
        return Ok(None);
    };
    let invalid = || Error::invalid("systemPrompt requires append mode and nonempty text");
    if prompt.mode != "append" {
        return Err(invalid());
    }
    let chunks: Option<Vec<_>> = prompt
        .content
        .iter()
        .map(|v| (v["type"] == "text").then(|| v["text"].as_str()).flatten())
        .collect();
    let append = chunks.ok_or_else(invalid)?.join("\n");
    if append.trim().is_empty() || append.len() > 64 * 1024 {
        return Err(invalid());
    }
    Ok(Some(append))
}

fn ordinary(thread: &Thread) -> Rpc<()> {
    if thread.kind != owlagent_protocol::ThreadKind::Root || thread.role != ThreadRole::Ordinary {
        return Err(Error::missing());
    }
    Ok(())
}

fn usable(runtime: AgentRuntime, profile: &str) -> Rpc<()> {
    if profile != "local" && (runtime == AgentRuntime::Acp || profile != "default") {
        return Err(Error::invalid(
            "ACP requires a local workspace; external agents require local Full Control",
        ));
    }
    Ok(())
}

async fn selectors(client: &Client, project: Option<&str>) -> Rpc<Selectors> {
    Ok(if let Some(project) = project {
        client.project_selectors(project).await?
    } else {
        client.global_selectors().await?
    })
}

fn select(id: &str, name: &str, category: &str, current: &str, choices: Vec<Value>) -> Value {
    let mut option =
        json!({"id":id,"name":name,"category":category,"type":"select","currentValue":current});
    option["options"] = Value::Array(choices);
    option
}

fn model(thread: &Thread, selectors: &Selectors) -> Option<String> {
    thread.config.default_model_id.clone().or_else(|| {
        selectors
            .agents
            .iter()
            .find(|a| a.id == thread.config.agent_id)
            .and_then(|a| a.default_model.clone())
    })
}

fn peer_id(id: &str) -> String {
    if matches!(id, "agent" | "environment") || id.starts_with("peer:") {
        format!("peer:{id}")
    } else {
        id.to_owned()
    }
}

async fn config_options(
    client: &Client,
    thread: &Thread,
    peer: Option<Vec<Value>>,
) -> Rpc<Vec<Value>> {
    let selectors = selectors(client, thread.project_id.as_deref()).await?;
    let envs = if thread.config.agent_runtime == AgentRuntime::Acp {
        &[("local", "Full Control")][..]
    } else {
        &[("default", "Workspace"), ("local", "Full Control")][..]
    };
    let mut options = vec![
        select(
            "agent",
            "Agent",
            "agent",
            &thread.config.agent_id,
            selectors
                .agents
                .iter()
                .map(|a| json!({"value":a.id,"name":a.name}))
                .collect(),
        ),
        select(
            "environment",
            "Environment",
            "environment",
            &thread.config.environment_profile_id,
            envs.iter()
                .map(|(id, name)| json!({"value":id,"name":name}))
                .collect(),
        ),
    ];
    if thread.config.agent_runtime == AgentRuntime::Native {
        if let Some(model) = model(thread, &selectors) {
            let mut presets: Vec<_> = selectors
                .model_presets
                .iter()
                .map(|m| json!({"value":m.id,"name":m.name}))
                .collect();
            if !presets.iter().any(|m| m["value"] == model) {
                presets.push(json!({"value":model,"name":model}));
            }
            options.push(select("model", "Model", "model", &model, presets));
        }
    } else {
        let values = match peer {
            Some(options) => options,
            None => client.acp_options(&thread.thread_id).await?.config_options,
        };
        options.extend(values.into_iter().filter_map(|mut option| {
            let key = peer_id(option["id"].as_str()?);
            option["id"] = key.into();
            Some(option)
        }));
    }
    Ok(options)
}

fn modes(goal: bool) -> Value {
    json!({"currentModeId":if goal { "goal" } else { "normal" }, "availableModes":[
        {"id":"normal","name":"Normal"},{"id":"goal","name":"Goal"}
    ]})
}

fn info(thread: &Thread, roots: &[String]) -> Value {
    let cwd = roots.first().map(|root| strip_windows_verbatim(root));
    let extra: Vec<_> = roots
        .iter()
        .skip(1)
        .map(|root| strip_windows_verbatim(root))
        .collect();
    json!({"sessionId":thread.thread_id, "cwd":cwd, "additionalDirectories":extra,
        "title":thread.title, "updatedAt":thread.touched_at, "archived":thread.archived})
}

fn commands() -> Value {
    json!({"sessionUpdate":"available_commands_update","availableCommands":[
        {"name":"status","description":"Show this session's daemon status"},
        {"name":"clear","description":"Clear the active thread context"},
        {"name":"goal","description":"Run the next prompt in Goal mode"},
        {"name":"btw","description":"Ask an ephemeral side question","input":{"hint":"question"}}
    ]})
}

impl Service {
    pub(super) async fn dispatch(&mut self, method: &str, params: &Value) -> Rpc {
        if method == "initialize" {
            return self.initialize(params).await;
        }
        if !self.initialized {
            return Err(Error(-32600, "Initialize the ACP connection first"));
        }
        match method {
            "auth/status" => self.auth_status().await,
            "session/new" => self.setup(params, SetupKind::New).await,
            "session/load" => self.setup(params, SetupKind::Load).await,
            "session/resume" => self.setup(params, SetupKind::Resume).await,
            "session/fork" => self.setup(params, SetupKind::Fork).await,
            "session/list" => self.list(params).await,
            "session/status" => {
                let id = id(params)?;
                let thread = self.eligible(id).await?;
                let open = !thread.archived && self.sessions.contains_key(id);
                Ok(json!({"sessionId":id,"status":if open { "open" } else { "saved" }}))
            }
            "session/set_config_option" => self.configure(params).await,
            "session/set_mode" => self.mode(params).await,
            "session/set_title" => self.metadata(params, None).await,
            "session/archive" => self.metadata(params, Some(true)).await,
            "session/unarchive" => self.metadata(params, Some(false)).await,
            "session/delete" => self.delete(id(params)?).await,
            "session/close" => {
                self.close(id(params)?).await;
                Ok(json!({}))
            }
            "_session/steering" => turn::steer(self, params).await,
            _ => Err(Error(-32601, "Method not found")),
        }
    }

    async fn auth_status(&self) -> Rpc {
        let path = std::env::current_dir().ok();
        let project = if let Some(path) = path.as_ref().and_then(|p| p.to_str()) {
            self.client.resolve_cwd(path).await?
        } else {
            None
        };
        let selectors = selectors(
            &self.client,
            project.as_ref().map(|p| p.project_id.as_str()),
        )
        .await?;
        let id = self.agent.as_ref().or(selectors.default_agent_id.as_ref());
        let agent = selectors.agents.iter().find(|a| Some(&a.id) == id);
        let status = if let Some(agent) = agent.filter(|a| a.runtime == AgentRuntime::Native) {
            let scoped = (Some(&agent.id) == selectors.default_agent_id.as_ref())
                .then_some(selectors.default_model_id.as_ref())
                .flatten();
            match scoped.or(agent.default_model.as_ref()) {
                Some(spec) => self.client.model_auth_status(spec).await?,
                None => ModelAuthStatus::Unauthenticated,
            }
        } else {
            ModelAuthStatus::Unknown
        };
        Ok(json!({"state":status,"agentId":id}))
    }

    async fn eligible(&self, id: &str) -> Rpc<Thread> {
        let thread = self.client.thread(id).await?;
        if !eligible(&thread, &self.client.projects().await?) {
            return Err(Error::missing());
        }
        Ok(thread)
    }

    pub(super) fn idle(&self, id: &str) -> Rpc<()> {
        if self.turns.get(id).is_some_and(|turn| !turn.finished()) {
            return Err(Error::busy());
        }
        Ok(())
    }

    async fn ensure_daemon_idle(&self, id: &str) -> Rpc<()> {
        self.idle(id)?;
        if self
            .client
            .active_runs()
            .await?
            .iter()
            .any(|run| run.thread_id == id)
        {
            return Err(Error::busy());
        }
        Ok(())
    }

    async fn setup(&mut self, params: &Value, kind: SetupKind) -> Rpc {
        let request: Setup = decode(params)?;
        if !request.mcp_servers.is_empty() {
            return Err(Error::invalid("Use daemon-configured MCP servers"));
        }
        let append = append(request.system_prompt)?;
        let mut opts = choices(request.config_options)?;
        let (roots, thread, peer) = if kind == SetupKind::New {
            let roots = workspace(
                &self.client,
                request.cwd,
                request.additional_directories.unwrap_or_default(),
            )
            .await?;
            let (thread, peer) = self
                .create_session(&roots, append.as_deref(), &mut opts)
                .await?;
            (roots, thread, peer)
        } else {
            let id = id(params)?;
            let source = self.eligible(id).await?;
            if source.archived {
                return Err(Error::missing());
            }
            self.ensure_daemon_idle(id).await?;
            usable(
                source.config.agent_runtime,
                &source.config.environment_profile_id,
            )?;
            let projects = self.client.projects().await?;
            let retained = saved_roots(&source, &projects);
            let extras = request
                .additional_directories
                .unwrap_or_else(|| retained.get(1..).unwrap_or_default().to_vec());
            let roots = workspace(&self.client, request.cwd, extras).await?;
            let saved = retained.first().ok_or_else(Error::missing)?;
            if workspace(&self.client, saved.clone(), vec![]).await?[0] != roots[0] {
                return Err(Error::invalid("cwd does not match the saved session"));
            }
            let (thread, peer) = if kind == SetupKind::Fork {
                self.fork(&source, &roots, append.as_deref(), opts).await?
            } else {
                self.reopen(source, &roots, append.as_deref(), opts).await?
            };
            (roots, thread, peer)
        };
        let options = config_options(&self.client, &thread, peer).await?;
        let id = &thread.thread_id;
        if kind == SetupKind::Load {
            observe::replay(&self.client, &self.wire, id).await?;
        }
        let pending = thread.pending_mailbox_count;
        self.after_reply.push((id.clone(), json!({"sessionUpdate":"session_info_update", "title":thread.title, "updatedAt":thread.touched_at})));
        self.after_reply.push((id.clone(), commands()));
        if self.caps.notices && pending > 0 {
            self.after_reply.push((id.clone(), json!({"sessionUpdate":"notice","level":"info","message":"Background results will be included in your next prompt."})));
        }
        self.sessions.insert(
            id.clone(),
            Session {
                roots,
                append,
                goal: false,
                pending,
            },
        );
        Ok(json!({"sessionId":id,"modes":modes(false),"configOptions":options}))
    }

    async fn fork(
        &self,
        source: &Thread,
        roots: &[String],
        append: Option<&str>,
        mut opts: Choices,
    ) -> Rpc<(Thread, Option<Vec<Value>>)> {
        let agent = take_select(&mut opts, "agent")?;
        let env = take_select(&mut opts, "environment")?;
        let native = source.config.agent_runtime == AgentRuntime::Native;
        let model = if native {
            take_select(&mut opts, "model")?
        } else {
            None
        };
        if (native && !opts.is_empty())
            || (!native
                && agent
                    .as_ref()
                    .is_some_and(|agent| agent != &source.config.agent_id))
        {
            return Err(Error::invalid("Incompatible fork configuration"));
        }
        if let Some(id) = &agent {
            let selectors = selectors(&self.client, source.project_id.as_deref()).await?;
            if !selectors
                .agents
                .iter()
                .any(|agent| agent.id == *id && agent.runtime == source.config.agent_runtime)
            {
                return Err(Error::invalid(
                    "The selected Agent cannot restore this checkpoint",
                ));
            }
        }
        let thread = self
            .client
            .fork_session(
                source,
                SessionWorkspace {
                    roots: roots.to_vec(),
                    agent_id: agent,
                    environment_profile_id: env,
                    model_id: model,
                },
                append.map(str::to_owned),
                Some(self.ancestry.clone()),
                peer_options(opts),
            )
            .await?;
        let peer = if native {
            None
        } else {
            Some(
                self.peer_setup(&thread, roots, append, Choices::new())
                    .await?,
            )
        };
        Ok((thread, peer))
    }

    async fn reopen(
        &self,
        mut thread: Thread,
        roots: &[String],
        append: Option<&str>,
        mut opts: Choices,
    ) -> Rpc<(Thread, Option<Vec<Value>>)> {
        let agent = take_select(&mut opts, "agent")?;
        if agent
            .as_ref()
            .is_some_and(|agent| agent != &thread.config.agent_id)
        {
            return Err(Error::invalid(
                "Use fork or set_config_option to change the Agent",
            ));
        }
        let env = take_select(&mut opts, "environment")?;
        if let Some(env) = &env {
            usable(thread.config.agent_runtime, env)?;
        }
        if thread.config.agent_runtime == AgentRuntime::Acp {
            let peer = self.peer_setup(&thread, roots, append, opts).await?;
            return Ok((thread, Some(peer)));
        }
        let model = take_select(&mut opts, "model")?;
        if !opts.is_empty() {
            return Err(Error::invalid("Unknown Native configuration option"));
        }
        if env.is_some() || model.is_some() {
            thread = self
                .client
                .patch_session_config(
                    &thread.thread_id,
                    &ConfigPatch {
                        expected_config_version: version(&thread)?,
                        agent_id: None,
                        default_model_id: model,
                        environment_profile_id: env,
                        browser_bindings: None,
                        mcp_servers: None,
                        clear_default_model: false,
                        clear_mcp_servers: false,
                        model_controls: None,
                    },
                )
                .await?;
        }
        Ok((thread, None))
    }

    async fn create_session(
        &self,
        roots: &[String],
        append: Option<&str>,
        opts: &mut Choices,
    ) -> Rpc<(Thread, Option<Vec<Value>>)> {
        let project = self.client.resolve_cwd(&roots[0]).await?;
        let project_id = project.map(|p| p.project_id);
        let choices = selectors(&self.client, project_id.as_deref()).await?;
        let agent = take_select(opts, "agent")?
            .or_else(|| self.agent.clone())
            .or_else(|| choices.default_agent_id.clone());
        let selected = choices
            .agents
            .iter()
            .find(|a| Some(&a.id) == agent.as_ref())
            .ok_or_else(|| Error::invalid("Unknown Agent"))?;
        let env = take_select(opts, "environment")?
            .or(choices.default_environment_profile_id)
            .unwrap_or_else(|| "default".to_owned());
        usable(selected.runtime, &env)?;
        let model = if selected.runtime == AgentRuntime::Native {
            let model = take_select(opts, "model")?;
            if !opts.is_empty() {
                return Err(Error::invalid("Unknown Native configuration option"));
            }
            model
        } else {
            None
        };
        let thread = self
            .client
            .create(&CreateThread {
                thread_id: None,
                consume_draft_scope: None,
                title: None,
                project_id,
                workspace: Some(SessionWorkspace {
                    roots: roots.to_vec(),
                    agent_id: agent,
                    environment_profile_id: Some(env),
                    model_id: model,
                }),
            })
            .await?;
        let peer = if selected.runtime == AgentRuntime::Acp {
            let result = self
                .peer_setup(&thread, roots, append, std::mem::take(opts))
                .await;
            if result.is_err() {
                let _ = self.client.delete(&thread).await;
            }
            Some(result?)
        } else {
            None
        };
        Ok((thread, peer))
    }

    async fn peer_setup(
        &self,
        thread: &Thread,
        roots: &[String],
        append: Option<&str>,
        opts: Choices,
    ) -> Rpc<Vec<Value>> {
        let options = peer_options(opts);
        Ok(self
            .client
            .setup_acp_session(
                &thread.thread_id,
                &AcpSessionSetup {
                    expected_config_version: version(thread)?,
                    config_patch: None,
                    workspace_roots: roots.to_vec(),
                    system_prompt_append: append.map(str::to_owned),
                    acp_ancestry: Some(self.ancestry.clone()),
                    options,
                },
            )
            .await?
            .config_options)
    }

    async fn list(&self, params: &Value) -> Rpc {
        const PAGE: usize = 50;
        let archived = params["archived"].as_str().unwrap_or("exclude");
        if !matches!(archived, "exclude" | "include" | "only") {
            return Err(Error::invalid("Invalid archived filter"));
        }
        let cwd = if let Some(cwd) = params["cwd"].as_str() {
            Some(
                workspace(&self.client, cwd.to_owned(), vec![])
                    .await?
                    .remove(0),
            )
        } else {
            None
        };
        let mut cursor = params["cursor"].as_str().map(str::to_owned);
        let projects = self.client.projects().await?;
        let active = self.client.active_runs().await?;
        let mut sessions = vec![];
        loop {
            let rows = self
                .client
                .thread_page(
                    cursor.as_deref(),
                    archived == "only",
                    archived == "include",
                    PAGE,
                )
                .await?;
            if rows.is_empty() {
                cursor = None;
                break;
            }
            let count = rows.len();
            for thread in rows {
                let roots = self
                    .sessions
                    .get(&thread.thread_id)
                    .map_or_else(|| saved_roots(&thread, &projects), |s| s.roots.as_slice());
                cursor = Some(thread.thread_id.clone());
                if eligible(&thread, &projects)
                    && cwd.as_ref().is_none_or(|cwd| {
                        roots
                            .first()
                            .is_some_and(|root| strip_windows_verbatim(root) == cwd.as_str())
                    })
                    && !active.iter().any(|r| r.thread_id == thread.thread_id)
                {
                    sessions.push(info(&thread, roots));
                }
                if sessions.len() == PAGE {
                    return Ok(json!({"sessions":sessions,"nextCursor":cursor}));
                }
            }
            if count < PAGE {
                cursor = None;
                break;
            }
        }
        Ok(json!({"sessions":sessions,"nextCursor":cursor}))
    }

    async fn configure(&self, params: &Value) -> Rpc {
        let id = id(params)?;
        let open = self.sessions.get(id).ok_or_else(Error::missing)?;
        self.ensure_daemon_idle(id).await?;
        let mut thread = self.eligible(id).await?;
        let option: Choice = decode(params)?;
        let mut peer = None;
        let mut runtime = thread.config.agent_runtime;
        if matches!(option.config_id.as_str(), "agent" | "environment")
            || thread.config.agent_runtime == AgentRuntime::Native
        {
            let AcpOptionValue::Select(value) = option.value else {
                return Err(Error::invalid("Expected a selection"));
            };
            let mut patch = ConfigPatch {
                expected_config_version: version(&thread)?,
                agent_id: None,
                default_model_id: None,
                environment_profile_id: None,
                browser_bindings: None,
                mcp_servers: None,
                clear_default_model: false,
                clear_mcp_servers: false,
                model_controls: None,
            };
            match option.config_id.as_str() {
                "agent" => {
                    let selectors = selectors(&self.client, thread.project_id.as_deref()).await?;
                    runtime = selectors
                        .agents
                        .iter()
                        .find(|a| a.id == value)
                        .ok_or_else(|| Error::invalid("Unknown Agent"))?
                        .runtime;
                    usable(runtime, &thread.config.environment_profile_id)?;
                    patch.agent_id = Some(value);
                }
                "environment" => {
                    usable(thread.config.agent_runtime, &value)?;
                    patch.environment_profile_id = Some(value);
                }
                "model" => patch.default_model_id = Some(value),
                _ => return Err(Error::invalid("Unknown configuration option")),
            }
            if runtime == AgentRuntime::Acp {
                let reply = self
                    .client
                    .setup_acp_session(
                        id,
                        &AcpSessionSetup {
                            expected_config_version: patch.expected_config_version,
                            config_patch: Some(patch),
                            workspace_roots: open.roots.clone(),
                            system_prompt_append: open.append.clone(),
                            acp_ancestry: Some(self.ancestry.clone()),
                            options: Choices::new(),
                        },
                    )
                    .await?;
                thread = self.eligible(id).await?;
                peer = Some(reply.config_options);
            } else {
                thread = self.client.patch_session_config(id, &patch).await?;
            }
        } else {
            peer = Some(
                self.peer_setup(
                    &thread,
                    &open.roots,
                    open.append.as_deref(),
                    BTreeMap::from([(option.config_id, option.value)]),
                )
                .await?,
            );
        }
        let options = config_options(&self.client, &thread, peer).await?;
        self.wire
            .update(
                id,
                json!({"sessionUpdate":"config_option_update", "configOptions":options}),
            )
            .await?;
        Ok(json!({"configOptions":options}))
    }

    async fn mode(&mut self, params: &Value) -> Rpc {
        let id = id(params)?;
        self.idle(id)?;
        let open = self.sessions.get_mut(id).ok_or_else(Error::missing)?;
        let mode = string(params, "modeId")?;
        if !matches!(mode, "normal" | "goal") {
            return Err(Error::invalid("Unknown mode"));
        }
        open.goal = mode == "goal";
        self.wire
            .update(
                id,
                json!({"sessionUpdate":"current_mode_update", "currentModeId":mode}),
            )
            .await?;
        Ok(json!({}))
    }

    async fn metadata(&mut self, params: &Value, archive: Option<bool>) -> Rpc {
        let id = id(params)?;
        let thread = self.eligible(id).await?;
        if archive == Some(true) {
            self.close(id).await;
        }
        if archive == Some(thread.archived) {
            return Ok(json!({}));
        }
        let title = if archive.is_none() {
            let title = string(params, "title")?.trim();
            if title.chars().count() > 512 {
                return Err(Error::invalid("Title is longer than 512 characters"));
            }
            Some(title.to_owned())
        } else {
            None
        };
        let thread = self
            .client
            .patch_metadata(
                id,
                &MetadataPatch {
                    expected_metadata_version: u64::try_from(thread.metadata_version)
                        .map_err(|_| Error::output_lost())?,
                    title,
                    archived: archive,
                    starred: None,
                    pinned: None,
                },
            )
            .await?;
        if self.sessions.contains_key(id) {
            self.wire.update(id, json!({"sessionUpdate":"session_info_update", "title":thread.title,"updatedAt":thread.touched_at})).await?;
        }
        Ok(json!({"title":thread.title}))
    }

    async fn delete(&mut self, id: &str) -> Rpc {
        self.idle(id)?;
        match self.eligible(id).await {
            Ok(thread) => self.client.delete(&thread).await?,
            Err(Error(-32002, _)) => (),
            Err(error) => return Err(error),
        }
        self.sessions.remove(id);
        Ok(json!({}))
    }

    async fn close(&mut self, id: &str) {
        if let Some(turn) = self.turns.remove(id) {
            turn.cancel(false);
            turn.join().await;
        }
        self.sessions.remove(id);
    }
}

#[derive(Copy, Clone, PartialEq, Eq)]
enum SetupKind {
    New,
    Load,
    Resume,
    Fork,
}

fn version(thread: &Thread) -> Rpc<u64> {
    u64::try_from(thread.config_version).map_err(|_| Error::output_lost())
}

fn eligible(thread: &Thread, projects: &[owlagent_protocol::Project]) -> bool {
    ordinary(thread).is_ok()
        && usable(
            thread.config.agent_runtime,
            &thread.config.environment_profile_id,
        )
        .is_ok()
        && !saved_roots(thread, projects).is_empty()
}

fn unpeer_id(id: &str) -> &str {
    id.strip_prefix("peer:")
        .filter(|raw| matches!(*raw, "agent" | "environment") || raw.starts_with("peer:"))
        .unwrap_or(id)
}

fn peer_options(opts: Choices) -> Choices {
    opts.into_iter()
        .map(|(id, value)| (unpeer_id(&id).to_owned(), value))
        .collect()
}

#[test]
fn peer_option_encoding_round_trips_reserved_and_literal_prefixes() {
    for id in [
        "agent",
        "environment",
        "model",
        "peer:theme",
        "peer:peer:agent",
    ] {
        assert_eq!(unpeer_id(&peer_id(id)), id);
    }
    assert_eq!(unpeer_id("peer:theme"), "peer:theme");
}
