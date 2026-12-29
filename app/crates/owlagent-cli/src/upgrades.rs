use anyhow::{Context as _, Result, bail, ensure};
use clap::{Args, Subcommand, ValueEnum};
use owlagent_protocol::{Supervisor, UpdatePhase, UpdateSelection, UpdateSource};
use owlagent_server::{
    service::{self, Action},
    upgrade::{self, Install},
};

#[derive(Clone, Copy, ValueEnum)]
pub enum Manager {
    Detached,
    SystemdUser,
    Launchd,
    WindowsTask,
    SystemdSystem,
}

impl From<Manager> for Supervisor {
    fn from(value: Manager) -> Self {
        match value {
            Manager::Detached => Self::Detached,
            Manager::SystemdUser => Self::SystemdUser,
            Manager::Launchd => Self::Launchd,
            Manager::WindowsTask => Self::WindowsTask,
            Manager::SystemdSystem => Self::SystemdSystem,
        }
    }
}

#[derive(Subcommand)]
pub enum Service {
    /// Register a user-owned supervisor without starting it.
    Install {
        #[arg(long, value_enum, default_value_t = default_supervisor())]
        manager: Manager,
    },
    Uninstall,
    Start,
    Stop,
    Restart,
    Status,
}

impl std::fmt::Display for Manager {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(service::manager_name((*self).into()))
    }
}

const fn default_supervisor() -> Manager {
    if cfg!(target_os = "linux") {
        Manager::SystemdUser
    } else if cfg!(target_os = "macos") {
        Manager::Launchd
    } else if cfg!(windows) {
        Manager::WindowsTask
    } else {
        Manager::Detached
    }
}

pub async fn service(install: &Install, action: Service) -> Result<()> {
    let (action, manager) = match action {
        Service::Install { manager } => (Action::Install, Some(manager.into())),
        Service::Uninstall => (Action::Uninstall, None),
        Service::Start => (Action::Start, None),
        Service::Stop => (Action::Stop, None),
        Service::Restart => (Action::Restart, None),
        Service::Status => (Action::Status, None),
    };
    service::control(install, action, manager).await
}

#[derive(Clone, Copy, ValueEnum)]
enum Source {
    Mirror,
    Github,
}

#[derive(Args)]
pub struct Update {
    #[arg(long, conflicts_with = "recover")]
    check: bool,
    #[arg(long, value_enum, conflicts_with = "recover")]
    source: Option<Source>,
    #[arg(long, conflicts_with = "recover")]
    version: Option<String>,
    #[arg(long)]
    recover: bool,
}

pub async fn update(
    install: &Install,
    args: Update,
    remote: Option<&str>,
    key: Option<&str>,
) -> Result<()> {
    let selection = UpdateSelection {
        source: match args.source {
            None => UpdateSource::Auto,
            Some(Source::Mirror) => UpdateSource::Mirror,
            Some(Source::Github) => UpdateSource::Github,
        },
        version: args.version,
    };
    if args.check {
        let check = if let Some(url) = remote {
            let client = owlagent_client::Client::remote(
                url,
                key.context("remote access requires an API key")?.to_owned(),
            )
            .await?;
            let mut check = client.check_update(&selection).await?;
            check.check_only = true;
            check
        } else {
            upgrade::check(install, &selection).await?
        };
        return super::print_json(&check);
    }
    if args.recover {
        if install
            .exe
            .file_name()
            .is_some_and(|name| name.to_string_lossy().starts_with(".owlagent.recover."))
        {
            let mut main = install.clone();
            main.exe = main.exe.with_file_name(if cfg!(windows) {
                "owlagent.exe"
            } else {
                "owlagent"
            });
            return upgrade::recover(&main, Some(&install.exe)).await;
        }
        return upgrade::recover(install, None).await;
    }
    let accepted = upgrade::start(install, &selection, None).await?;
    let status = upgrade::wait(install, accepted.txn_id.parse()?).await?;
    super::print_json(&status)?;
    ensure!(
        status.error.is_none(),
        "upgrade did not complete: {}",
        status.error.as_deref().unwrap_or_default()
    );
    if status.phase == UpdatePhase::RollbackCommitted {
        bail!("candidate was rolled back");
    }
    Ok(())
}
