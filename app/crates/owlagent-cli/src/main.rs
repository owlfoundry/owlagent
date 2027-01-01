use anyhow::{Context, Result, bail};
use clap::{CommandFactory, Parser, Subcommand};
use std::io::IsTerminal;

mod acp;
mod auth;
mod automation;
mod tui;
mod turn;
mod upgrades;
use owlagent_client::{Client, Local};
use owlagent_protocol::{CoordinationPatch, CoordinationRole, CreateThread};
use owlagent_server::{Options, codeact::WorkerCommand};
use std::{
    env,
    ffi::OsStr,
    net::{IpAddr, SocketAddr},
    path::PathBuf,
    process::ExitCode,
};

#[global_allocator]
static ALLOC: monty_alloc::LimitedAllocator = monty_alloc::LimitedAllocator;

#[derive(Parser)]
#[command(name = "owlagent", version)]
struct Cli {
    #[arg(long, global = true, env = "OWLAGENT_CONFIG")]
    config: Option<PathBuf>,
    #[arg(long, global = true, env = "OWLAGENT_DATA_ROOT")]
    data_root: Option<PathBuf>,
    #[arg(long, global = true, env = "OWLAGENT_STATE_DIR")]
    state_dir: Option<PathBuf>,
    #[arg(long, global = true)]
    api_key_file: Option<PathBuf>,
    #[arg(long, global = true)]
    remote: Option<String>,
    #[arg(long, global = true)]
    thread: Option<String>,
    #[arg(long, global = true)]
    project: Option<String>,
    #[command(subcommand)]
    command: Option<Command>,
}

#[derive(Subcommand)]
enum Command {
    /// Serve Agent Client Protocol over stdio using the shared daemon.
    Acp {
        #[arg(long)]
        agent: Option<String>,
        #[arg(long)]
        unattended: bool,
    },
    /// Stream one turn, leaving the shared daemon running.
    #[command(visible_alias = "exec")]
    Run {
        prompt: String,
        #[arg(long)]
        json: bool,
        /// Model preset or provider/model route for this turn.
        #[arg(long, value_name = "SPEC")]
        model: Option<String>,
        /// Start a Goal that continues on the daemon after this Run.
        #[arg(long)]
        goal: bool,
        #[arg(long, requires = "goal")]
        max_iterations: Option<u32>,
    },
    #[command(subcommand)]
    Auth(auth::Auth),
    #[command(subcommand)]
    Agents(Agents),
    #[command(subcommand)]
    Import(Import),
    #[command(subcommand)]
    Plugin(Plugin),
    #[command(subcommand)]
    Config(Config),
    #[command(subcommand)]
    Mcp(Mcp),
    #[command(subcommand)]
    Envd(Envd),
    #[command(subcommand)]
    Projects(Projects),
    /// Print the local browser sign-in URL, including its private fragment.
    Webui,
    Server {
        #[arg(long, default_value = "127.0.0.1")]
        host: IpAddr,
        #[arg(long)]
        port: Option<u16>,
        #[arg(long, hide = true)]
        daemon_child: bool,
        #[arg(long, hide = true, value_enum, conflicts_with = "daemon_child")]
        supervised: Option<upgrades::Manager>,
        #[arg(long, hide = true, requires = "trial")]
        probation_oneshot: bool,
        #[arg(long, hide = true)]
        trial: Option<uuid::Uuid>,
        #[arg(long)]
        dangerously_skip_permissions: bool,
        /// Disable the host computer sharing surfaces.
        #[arg(long)]
        no_share_computer: bool,
    },
    #[command(subcommand)]
    Daemon(Daemon),
    #[command(subcommand)]
    Service(upgrades::Service),
    Update(upgrades::Update),
    #[command(name = "__apply-update", hide = true)]
    ApplyUpdate {
        txn_id: uuid::Uuid,
        #[cfg(unix)]
        #[arg(long)]
        detached: bool,
    },
    #[command(subcommand)]
    Threads(Threads),
    #[command(subcommand)]
    Inbox(Inbox),
    /// Manage recurring and one-time assistant Runs.
    #[command(subcommand)]
    Schedules(automation::Schedule),
    /// Use the instance-local personal assistant.
    #[command(subcommand)]
    Bot(automation::Bot),
    /// Transcribe a PCM16 WAV file without starting a Run.
    Dictation {
        wav: PathBuf,
        #[arg(long)]
        locale: Option<String>,
    },
    /// Submit a JSON-RPC request to the owner management MCP endpoint.
    AutomationRpc {
        json: PathBuf,
        #[arg(long, default_value = "2026-07-28")]
        protocol: String,
    },
}

#[derive(Subcommand)]
enum Agents {
    List,
    Probe { id: String },
}

#[derive(clap::ValueEnum, Clone, Copy)]
enum ImportProduct {
    ClaudeCode,
    Cursor,
    Codex,
    Markdown,
}

#[derive(clap::ValueEnum, Clone, Copy)]
enum ImportScope {
    User,
    Project,
}

#[derive(Subcommand)]
enum Import {
    /// Preview an import, or apply a previously reviewed preview digest.
    Subagents {
        #[arg(long, value_enum)]
        product: ImportProduct,
        #[arg(long, value_enum)]
        scope: ImportScope,
        #[arg(long)]
        inherit_runtime: bool,
        #[arg(long, value_name = "AGENT")]
        enroll_in: Option<String>,
        #[arg(long, value_name = "PREVIEW_DIGEST")]
        apply: Option<String>,
    },
}

#[derive(Subcommand)]
enum Plugin {
    Install {
        repository: String,
        #[arg(long = "ref")]
        git_ref: Option<String>,
        #[arg(long)]
        plugin_id: Option<String>,
    },
    List,
    Remove {
        id: String,
    },
}

#[derive(Subcommand)]
enum Config {
    Validate,
}

#[derive(Subcommand)]
enum Mcp {
    List,
    Login {
        id: String,
        #[arg(long)]
        paste: bool,
    },
    Logout {
        id: String,
    },
    Probe {
        id: String,
    },
    Trust {
        project_id: String,
        server_id: String,
        /// Digest of the preview shown by `mcp list` for this Project.
        #[arg(long)]
        sha256: String,
    },
}

#[derive(Subcommand)]
enum Daemon {
    Status,
    Stop,
    Restart,
}

#[derive(Subcommand)]
enum Projects {
    List,
}
#[derive(Subcommand)]
enum Envd {
    /// Install the compatible pinned a13n-envd build.
    Update,
    Status,
    Start,
    Stop,
    Check,
}
#[derive(Subcommand)]
enum Inbox {
    List {
        #[arg(long)]
        limit: Option<u16>,
        #[arg(long)]
        before: Option<String>,
    },
    Read {
        item: String,
    },
    ReadAll,
}

#[derive(clap::ValueEnum, Clone)]
enum Role {
    Ordinary,
    Coordinator,
}

#[derive(Subcommand)]
enum Threads {
    Drain {
        id: String,
    },
    Retry {
        id: String,
        run_id: String,
    },
    Coordinate {
        id: String,
        #[arg(long)]
        role: Option<Role>,
        #[arg(long)]
        auto_followup: Option<bool>,
    },
    Delete {
        id: String,
    },
    Fork {
        id: String,
    },
    List,
    Create {
        #[arg(long)]
        title: Option<String>,
        #[arg(long)]
        project_id: Option<String>,
    },
}

fn main() -> ExitCode {
    if env::args_os().nth(1).as_deref() == Some(OsStr::new("__codeact-worker")) {
        return owlagent_codeact_worker::run_stdio();
    }
    match execute() {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{error:#}");
            ExitCode::FAILURE
        }
    }
}

fn execute() -> Result<()> {
    let args = Cli::parse();
    if args.command.is_none()
        && !(std::io::stdin().is_terminal() && std::io::stdout().is_terminal())
    {
        Cli::command().print_help()?;
        return Ok(());
    }
    #[cfg(unix)]
    if matches!(
        args.command,
        Some(
            Command::Server {
                daemon_child: true,
                ..
            } | Command::ApplyUpdate { detached: true, .. }
        )
    ) {
        nix::unistd::setsid()?;
    }
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()?
        .block_on(run(args))
}

#[expect(
    clippy::too_many_lines,
    reason = "route local lifecycle commands before attaching to a daemon"
)]
async fn run(args: Cli) -> Result<()> {
    let config = match args.config {
        Some(p) => std::path::absolute(p)?,
        None => PathBuf::from(
            env::var_os(if cfg!(windows) { "USERPROFILE" } else { "HOME" })
                .context("set --config or a home directory")?,
        )
        .join(".owlagent/owlagent.yaml"),
    };
    let root = std::path::absolute(
        args.data_root
            .unwrap_or_else(|| config.with_file_name("data")),
    )?;
    if matches!(args.command, Some(Command::Config(Config::Validate))) {
        owlagent_server::validate_configuration_at(&config, &root)?;
        println!("Configuration is valid");
        return Ok(());
    }
    let key = if let Some(file) = &args.api_key_file {
        Some(std::fs::read_to_string(file)?.trim().to_owned())
    } else {
        env::var("OWLAGENT_API_KEY").ok()
    };
    let state = match args.state_dir {
        Some(path) => std::path::absolute(path)?,
        None => PathBuf::from(
            env::var_os(if cfg!(windows) { "USERPROFILE" } else { "HOME" })
                .context("set --state-dir or a home directory")?,
        )
        .join(".owlagent/state"),
    };
    let executable = env::current_exe()?;
    let install = owlagent_server::upgrade::Install {
        root,
        config,
        state,
        exe: executable,
        key_file: args
            .api_key_file
            .as_deref()
            .map(std::path::absolute)
            .transpose()?,
        remote: args.remote.is_some(),
    }
    .normalize()?;
    match args.command {
        Some(Command::Service(action)) => return upgrades::service(&install, action).await,
        Some(Command::Update(action)) => {
            let remote = args.remote.as_deref();
            return upgrades::update(&install, action, remote, key.as_deref()).await;
        }
        Some(Command::ApplyUpdate { txn_id, .. }) => {
            let mut main = install;
            main.exe = main.exe.with_file_name(if cfg!(windows) {
                "owlagent.exe"
            } else {
                "owlagent"
            });
            return owlagent_server::upgrade::apply(&main, txn_id).await;
        }
        _ => (),
    }
    if let Some(Command::Server {
        host,
        port,
        daemon_child,
        supervised,
        probation_oneshot,
        trial,
        dangerously_skip_permissions,
        no_share_computer,
    }) = args.command
    {
        if args.remote.is_some() {
            bail!("server cannot be remote")
        }
        let child = daemon_child
            || supervised.is_some_and(|m| !matches!(m, upgrades::Manager::SystemdSystem));
        let bind = SocketAddr::new(host, port.unwrap_or(if child { 0 } else { 7420 }));
        let worker = WorkerCommand {
            program: install.exe.clone(),
            args: vec!["__codeact-worker".into()],
        };
        return owlagent_server::serve_managed(
            Options {
                root: install.root.clone(),
                config: install.config.clone(),
                child,
                key,
                skip_permissions: dangerously_skip_permissions,
                share_computer: !no_share_computer,
                bind,
                worker,
                ready: None,
            },
            owlagent_server::ManagedStartup {
                install,
                supervisor: supervised
                    .map(Into::into)
                    .or(daemon_child.then_some(owlagent_protocol::Supervisor::Detached)),
                trial,
                probation_oneshot,
            },
        )
        .await;
    }
    if matches!(args.command, Some(Command::Acp { .. })) {
        anyhow::ensure!(
            args.thread.is_none() && args.project.is_none(),
            "acp does not accept --thread or --project"
        );
        if args.remote.is_none() {
            let target = owlagent_server::acp_scope::root_id(&install.root)?;
            owlagent_server::acp_scope::check_recursion(Some(&target))?;
        }
    }
    let local = Local {
        config: install.config,
        root: install.root,
        executable: install.exe,
        key_file: install.key_file,
    };
    let state = install.state;
    let remote = args.remote.is_some();
    let client = if let Some(url) = args.remote {
        if matches!(
            args.command,
            Some(Command::Daemon(Daemon::Stop | Daemon::Restart) | Command::Webui)
        ) {
            bail!("this command requires a local daemon")
        }
        Client::remote(&url, key.context("remote access requires an API key")?).await?
    } else {
        local
            .attach_with_state(
                !matches!(args.command, Some(Command::Daemon(Daemon::Stop))),
                Some(&state),
            )
            .await?
    };
    if client.status.binary_version != env!("CARGO_PKG_VERSION") {
        eprintln!(
            "Daemon v{} / CLI v{}",
            client.status.binary_version,
            env!("CARGO_PKG_VERSION")
        );
    }
    Box::pin(dispatch(
        args.command,
        local,
        client,
        args.thread,
        args.project,
        remote,
        &state,
    ))
    .await
}

fn print_json(value: &impl serde::Serialize) -> Result<()> {
    println!("{}", serde_json::to_string(value)?);
    Ok(())
}

#[expect(
    clippy::too_many_lines,
    reason = "route the complete CLI command tree through one dispatcher"
)]
async fn dispatch(
    command: Option<Command>,
    local: Local,
    client: Client,
    thread: Option<String>,
    mut project: Option<String>,
    remote: bool,
    state: &std::path::Path,
) -> Result<()> {
    if !remote
        && project.is_none()
        && thread.is_none()
        && matches!(command, None | Some(Command::Run { .. }))
    {
        project = client
            .resolve_cwd(&env::current_dir()?.to_string_lossy())
            .await?
            .map(|p| p.project_id);
    }
    let Some(command) = command else {
        return tui::launch(client, thread, project, remote).await;
    };
    match command {
        Command::Acp { agent, unattended } => {
            owlagent_server::acp_scope::check_recursion(
                client.status.acp_instance_root.as_deref(),
            )?;
            acp::serve(client, agent, unattended).await?;
        }
        Command::Run {
            prompt,
            json,
            model,
            goal,
            max_iterations,
        } => {
            let mut input = turn::prompt(prompt);
            input.mode = goal.then_some(owlagent_protocol::RunMode::Goal);
            input.run_model_id = model;
            input.max_iterations = max_iterations;
            turn::run(&client, thread, project, input, json).await?;
        }
        Command::Schedules(command) => automation::schedule(&client, command).await?,
        Command::Bot(command) => automation::bot(&client, command).await?,
        Command::Dictation { wav, locale } => {
            automation::dictation(&client, &wav, thread, project, locale).await?;
        }
        Command::AutomationRpc { json, protocol } => {
            automation::rpc(&client, &json, &protocol).await?;
        }
        Command::Inbox(Inbox::List { limit, before }) => {
            print_json(&client.inbox_before(limit, before.as_deref()).await?)?;
        }
        Command::Inbox(Inbox::Read { item }) => client.read_inbox_item(&item).await?,
        Command::Inbox(Inbox::ReadAll) => client.read_all_inbox().await?,
        Command::Threads(Threads::Drain { id }) => print_json(&client.drain_mailbox(&id).await?)?,
        Command::Threads(Threads::Retry { id, run_id }) => {
            print_json(&client.retry_run(&id, &run_id).await?)?;
        }
        Command::Threads(Threads::Coordinate {
            id,
            role,
            auto_followup,
        }) => {
            let role = role.map(|role| match role {
                Role::Ordinary => CoordinationRole::Ordinary,
                Role::Coordinator => CoordinationRole::Coordinator,
            });
            print_json(
                &client
                    .coordination(
                        &id,
                        &CoordinationPatch {
                            expected_metadata_version: client
                                .thread(&id)
                                .await?
                                .metadata_version
                                .try_into()?,
                            role,
                            auto_followup,
                        },
                    )
                    .await?,
            )?;
        }

        Command::Auth(auth) => auth::execute(&client, auth, remote).await?,
        Command::Agents(Agents::List) => print_json(&client.selectors().await?.agents)?,
        Command::Agents(Agents::Probe { id }) => print_json(&client.probe_agent(&id).await?)?,
        Command::Import(Import::Subagents {
            product,
            scope,
            inherit_runtime,
            enroll_in,
            apply,
        }) => {
            use owlagent_protocol as api;
            let (scope, project_id) = match scope {
                ImportScope::User => (api::ImportScope::User, None),
                ImportScope::Project => (
                    api::ImportScope::Project,
                    Some(project.context("Select a configured Project with --project")?),
                ),
            };
            let source = api::ImportSubagents {
                product: match product {
                    ImportProduct::ClaudeCode => api::ImportProduct::ClaudeCode,
                    ImportProduct::Cursor => api::ImportProduct::Cursor,
                    ImportProduct::Codex => api::ImportProduct::Codex,
                    ImportProduct::Markdown => api::ImportProduct::Markdown,
                },
                scope,
                project_id,
                inherit_runtime,
                enroll_in,
            };
            let result = match apply {
                Some(preview_digest) => {
                    client
                        .apply_subagent_import(&api::ApplySubagentImport {
                            source,
                            preview_digest,
                        })
                        .await?
                }
                None => client.preview_subagent_import(&source).await?,
            };
            print_json(&result)?;
        }
        Command::Plugin(Plugin::List) => print_json(&client.content_plugins().await?)?,
        Command::Plugin(Plugin::Install {
            repository,
            git_ref,
            plugin_id,
        }) => print_json(
            &client
                .install_content_plugin(&owlagent_protocol::InstallContentPlugin {
                    repository,
                    git_ref,
                    plugin_id,
                })
                .await?,
        )?,
        Command::Plugin(Plugin::Remove { id }) => client.remove_content_plugin(&id).await?,
        Command::Mcp(Mcp::List) => print_json(&client.mcp_servers(project.as_deref()).await?)?,
        Command::Mcp(Mcp::Login { id, paste }) => {
            let paste = paste || remote;
            let start = client
                .mcp_login(
                    &id,
                    &owlagent_protocol::McpOAuthLogin {
                        flow: if paste { "paste" } else { "loopback" }.into(),
                    },
                )
                .await?;
            auth::complete_login(&client, start, paste).await?;
        }
        Command::Mcp(Mcp::Logout { id }) => client.mcp_logout(&id).await?,
        Command::Mcp(Mcp::Probe { id }) => {
            print_json(&client.probe_mcp(&id, project.as_deref()).await?)?;
        }
        Command::Mcp(Mcp::Trust {
            project_id,
            server_id,
            sha256,
        }) => {
            client
                .trust_mcp(
                    &project_id,
                    &server_id,
                    &owlagent_protocol::McpTrustRequest {
                        expected_sha256: sha256,
                    },
                )
                .await?;
        }
        Command::Envd(op) => match op {
            Envd::Update => print_json(&client.envd_reinstall().await?)?,
            Envd::Status => print_json(&client.envd_status().await?)?,
            Envd::Start => print_json(&client.envd_start().await?)?,
            Envd::Stop => client.envd_stop().await?,
            Envd::Check => print_json(&client.envd_check().await?)?,
        },
        Command::Webui => println!("{}", client.webui_url()?),
        Command::Projects(Projects::List) => print_json(&client.projects().await?)?,
        Command::Threads(Threads::Delete { id }) => {
            client.delete(&client.thread(&id).await?).await?;
        }
        Command::Threads(Threads::Fork { id }) => {
            print_json(&client.fork(&client.thread(&id).await?).await?)?;
        }
        Command::Daemon(Daemon::Status) => println!("{}", serde_json::to_string(&client.status)?),
        Command::Daemon(Daemon::Stop) => local.stop(&client).await?,
        Command::Daemon(Daemon::Restart) => {
            if client.status.bind_mode == owlagent_protocol::BindMode::Server {
                bail!("foreground server restart is operator-owned")
            }
            local.prepare_restart(&client).await?;
            println!(
                "{}",
                serde_json::to_string(&local.attach_with_state(true, Some(state)).await?.status)?
            );
        }
        Command::Threads(Threads::List) => {
            println!("{}", serde_json::to_string(&client.threads().await?)?);
        }
        Command::Threads(Threads::Create { title, project_id }) => println!(
            "{}",
            serde_json::to_string(
                &client
                    .create(&CreateThread {
                        config_patch: None,
                        thread_id: None,
                        consume_draft_scope: None,
                        workspace: None,
                        title,
                        project_id: project_id.or(project)
                    })
                    .await?
            )?
        ),
        Command::Server { .. }
        | Command::Config(_)
        | Command::Update(_)
        | Command::Service(_)
        | Command::ApplyUpdate { .. } => unreachable!(),
    }
    Ok(())
}
