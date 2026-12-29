use anyhow::{Context, Result, bail};
use clap::{Parser, Subcommand};
use owlagent_client::{Client, Local};
use owlagent_protocol::CreateThread;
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
    #[arg(long, global = true)]
    api_key_file: Option<PathBuf>,
    #[arg(long, global = true)]
    remote: Option<String>,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    Server {
        #[arg(long, default_value = "127.0.0.1")]
        host: IpAddr,
        #[arg(long)]
        port: Option<u16>,
        #[arg(long, hide = true)]
        daemon_child: bool,
        #[arg(long)]
        dangerously_skip_permissions: bool,
    },
    #[command(subcommand)]
    Daemon(Daemon),
    #[command(subcommand)]
    Threads(Threads),
}

#[derive(Subcommand)]
enum Daemon {
    Status,
    Stop,
    Restart,
}

#[derive(Subcommand)]
enum Threads {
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
    #[cfg(unix)]
    if matches!(
        args.command,
        Command::Server {
            daemon_child: true,
            ..
        }
    ) {
        nix::unistd::setsid()?;
    }
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()?
        .block_on(run(args))
}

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
    let key = if let Some(file) = &args.api_key_file {
        Some(std::fs::read_to_string(file)?.trim().to_owned())
    } else {
        env::var("OWLAGENT_API_KEY").ok()
    };
    let executable = env::current_exe()?;
    if let Command::Server {
        host,
        port,
        daemon_child,
        dangerously_skip_permissions,
    } = args.command
    {
        if args.remote.is_some() {
            bail!("server cannot be remote")
        }
        let bind = SocketAddr::new(host, port.unwrap_or(if daemon_child { 0 } else { 7420 }));
        let worker = WorkerCommand {
            program: executable,
            args: vec!["__codeact-worker".into()],
        };
        return owlagent_server::serve(Options {
            root,
            config,
            child: daemon_child,
            key,
            skip_permissions: dangerously_skip_permissions,
            bind,
            worker,
            ready: None,
        })
        .await;
    }
    let local = Local {
        config,
        root,
        executable,
        key_file: args.api_key_file,
    };
    let client = if let Some(url) = args.remote {
        if matches!(
            args.command,
            Command::Daemon(Daemon::Stop | Daemon::Restart)
        ) {
            bail!("remote lifecycle is operator-owned")
        }
        Client::remote(&url, key.context("remote access requires an API key")?).await?
    } else {
        local
            .attach(!matches!(args.command, Command::Daemon(Daemon::Stop)))
            .await?
    };
    if client.status.binary_version != env!("CARGO_PKG_VERSION") {
        eprintln!(
            "Daemon v{} / CLI v{}",
            client.status.binary_version,
            env!("CARGO_PKG_VERSION")
        );
    }
    match args.command {
        Command::Daemon(Daemon::Status) => println!("{}", serde_json::to_string(&client.status)?),
        Command::Daemon(Daemon::Stop) => local.stop(&client).await?,
        Command::Daemon(Daemon::Restart) => {
            if client.status.bind_mode == owlagent_protocol::BindMode::Server {
                bail!("foreground server restart is operator-owned")
            }
            local.stop(&client).await?;
            println!(
                "{}",
                serde_json::to_string(&local.attach(true).await?.status)?
            );
        }
        Command::Threads(Threads::List) => {
            println!("{}", serde_json::to_string(&client.threads().await?)?);
        }
        Command::Threads(Threads::Create { title, project_id }) => println!(
            "{}",
            serde_json::to_string(&client.create(&CreateThread { title, project_id }).await?)?
        ),
        Command::Server { .. } => unreachable!(),
    }
    Ok(())
}
