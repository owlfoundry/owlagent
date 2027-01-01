//! Single-owner application daemon.
mod acp;
mod acp_approval;
mod acp_bridge;
mod acp_environment;
mod acp_memory;
pub mod acp_scope;
mod acp_side_fork;
mod automation_mcp;
mod automation_wait;
mod auxiliary;
mod bot;
mod browser;
mod cas;
mod checkpoint;
pub mod codeact;
mod computer;
mod config;
mod content_plugins;
mod presence;
mod push;
mod web_extensions;
mod webui;
pub use config::{
    validate_file as validate_configuration, validate_file_at as validate_configuration_at,
};
mod collaboration;
mod credentials;
mod db;
mod diagnostics;
mod dictation;
mod display;
mod drafts;
mod envd;
mod executions;
mod executions_hosted;
mod files;
mod goal;
mod host;
mod http;
mod inbox;
mod mcp;
mod memory;
mod memory_organizer;
pub mod migrations;
mod model_controls;
mod native;
mod native_documents;
mod native_objects;
mod native_review;
mod native_usage;
mod native_web;
mod realtime;
mod retention;
mod runs;
mod schedules;
pub mod service;
mod sharing;
mod side;
mod skills;
mod sources;
mod subagent_import;
mod subagents;
#[cfg(test)]
mod tests;
mod thread_bus;
mod threads;
pub mod upgrade;
mod usage_ledger;

use anyhow::{Result, ensure};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use codeact::{SubprocessCodeActRuntime, WorkerCommand};
use owlagent::storage::{reference::LocalDirStateBlobStore, state::StateStoreConfig};
use owlagent_protocol::{BindMode, RuntimeFile, Status, Supervisor, VERSION};
use std::{
    fs,
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    path::PathBuf,
    sync::Arc,
};
use time::{OffsetDateTime, format_description::well_known::Rfc3339};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

pub struct Options {
    pub root: PathBuf,
    pub config: PathBuf,
    pub bind: SocketAddr,
    pub child: bool,
    pub key: Option<String>,
    pub skip_permissions: bool,
    pub share_computer: bool,
    pub worker: WorkerCommand,
    pub ready: Option<tokio::sync::oneshot::Sender<SocketAddr>>,
}

fn now() -> Result<String> {
    Ok(OffsetDateTime::now_utc().format(&Rfc3339)?)
}

fn secret() -> Result<String> {
    let mut bytes = [0; 32];
    getrandom::fill(&mut bytes).map_err(|_| anyhow::anyhow!("randomness unavailable"))?;
    Ok(URL_SAFE_NO_PAD.encode(bytes))
}

fn discover(mut addr: SocketAddr) -> String {
    if addr.ip().is_unspecified() {
        addr.set_ip(if addr.is_ipv4() {
            IpAddr::V4(Ipv4Addr::LOCALHOST)
        } else {
            IpAddr::V6(Ipv6Addr::LOCALHOST)
        });
    }
    format!("http://{addr}")
}

async fn signal() {
    #[cfg(unix)]
    if let Ok(mut term) = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
    {
        tokio::select! { _ = term.recv() => (), _ = tokio::signal::ctrl_c() => () }
        return;
    }
    let _ = tokio::signal::ctrl_c().await;
}

fn resolve_key(
    bind: SocketAddr,
    key: Option<String>,
    skip_permissions: bool,
) -> Result<(Option<String>, bool)> {
    let generated = key.is_none() && !skip_permissions;
    ensure!(
        !generated || bind.ip().is_loopback(),
        "non-loopback binding requires an explicit API key"
    );
    let key = if generated {
        Some(format!("oa_1_{}", secret()?))
    } else {
        key
    };
    ensure!(
        key.as_ref()
            .is_none_or(|s| !s.is_empty() && s.bytes().all(|b| b.is_ascii_graphic())),
        "invalid API key"
    );
    Ok((key, generated))
}

/// Serve until shutdown. A losing auto-spawn child exits successfully.
/// # Errors
/// Rejects unsafe startup settings, unavailable storage or a failed transport.
pub async fn serve(options: Options) -> Result<()> {
    Box::pin(serve_with(options, credentials::CredentialRegistry::open)).await
}

async fn serve_with(
    options: Options,
    open: impl FnOnce(&std::path::Path) -> Result<credentials::CredentialRegistry>,
) -> Result<()> {
    serve_inner(
        options,
        None,
        open,
        #[cfg(test)]
        None,
    )
    .await
}

pub struct ManagedStartup {
    pub install: upgrade::Install,
    pub supervisor: Option<Supervisor>,
    pub trial: Option<Uuid>,
    pub probation_oneshot: bool,
    #[cfg(test)]
    distribution: Option<upgrade::TestDistribution>,
}

/// Run the daemon with user-mode installation and update admission.
/// # Errors
/// Returns an error if the supervisor or active transaction denies startup, or serving fails.
pub async fn serve_managed(options: Options, startup: ManagedStartup) -> Result<()> {
    Box::pin(serve_inner(
        options,
        Some(startup),
        credentials::CredentialRegistry::open,
        #[cfg(test)]
        None,
    ))
    .await
}

async fn serve_inner(
    mut options: Options,
    startup: Option<ManagedStartup>,
    open: impl FnOnce(&std::path::Path) -> Result<credentials::CredentialRegistry>,
    #[cfg(test)] inspect: Option<tokio::sync::oneshot::Sender<http::Shared>>,
) -> Result<()> {
    let root = options.root.clone();
    let fixed_port = options.bind.port() != 0;
    let mut boot = if let Some(startup) = &startup {
        Some(
            upgrade::trial::Boot::enter(
                &startup.install,
                startup.supervisor,
                startup.trial,
                startup.probation_oneshot,
            )
            .await?,
        )
    } else {
        None
    };
    let fixed_port = boot
        .as_ref()
        .map_or(fixed_port, |boot| boot.fixed_port(fixed_port));
    files::private_dir(&root)?;
    let Some(_lock) = files::DaemonLock::acquire(&root)? else {
        ensure!(options.child, "daemon already running");
        return Ok(());
    };
    let path = root.join("runtime.json");
    match fs::remove_file(&path) {
        Ok(()) => (),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => (),
        Err(error) => return Err(error.into()),
    }
    let _protected = files::protect(&root)?;
    let listener = if let Some(boot) = &mut boot {
        boot.admit();
        let oneshot = startup.as_ref().is_some_and(|mode| mode.probation_oneshot);
        let listener = boot.listener(&mut options, oneshot).await?;
        if oneshot {
            return Ok(());
        }
        listener
    } else {
        None
    };
    let handoff = boot
        .as_ref()
        .map(upgrade::trial::Boot::take_handoff)
        .transpose()?
        .flatten();
    let (db, writer) = db::Db::open(&root.join("state.db"))?;
    let result = async move {
        let blobs = LocalDirStateBlobStore::open(
            options.root.join("blobs"),
            StateStoreConfig {
                scope: "daemon".into(),
                authorize: Arc::new(|scope, _| scope == "daemon"),
            },
        )
        .await?;
        let blobs = Arc::new(blobs);
        let metadata = files::protect(&options.root);
        let outcome = match &metadata {
            Ok(_) => {
                listen(
                    options,
                    db,
                    blobs.clone(),
                    open,
                    StartupContext {
                        managed: startup,
                        listener,
                        fixed_port,
                        handoff,
                        #[cfg(test)]
                        inspect,
                    },
                )
                .await
            }
            Err(e) => Err(anyhow::anyhow!("guarding private metadata: {e}")),
        };
        blobs.close().await;
        outcome
    }
    .await;
    let checkpoint = writer.join().await;
    let remove = fs::remove_file(path);
    result?;
    checkpoint?;
    if let Err(error) = remove
        && error.kind() != std::io::ErrorKind::NotFound
    {
        return Err(error.into());
    }
    Ok(())
}

fn discovery(
    addr: SocketAddr,
    child: bool,
    key: Option<&str>,
    supervisor: Option<Supervisor>,
    fixed_port: bool,
) -> Result<(Status, RuntimeFile)> {
    let status = Status {
        instance_id: format!("inst_{}", Uuid::new_v4().simple()),
        acp_instance_root: None,
        protocol_version: VERSION,
        binary_version: env!("CARGO_PKG_VERSION").into(),
        bind_mode: if child {
            BindMode::Local
        } else {
            BindMode::Server
        },
        active_runs: 0,
        share_computer: false,
        auth_required: false,
        sharing_enabled: false,
        inbound_mcp_enabled: false,
        config_generation: None,
    };
    let runtime = RuntimeFile {
        schema_version: 1,
        url: discover(addr),
        pid: std::process::id(),
        started_at: now()?,
        instance_id: status.instance_id.clone(),
        protocol_version: VERSION,
        binary_version: status.binary_version.clone(),
        bind_mode: status.bind_mode,
        api_key: key.unwrap_or_default().to_owned(),
        launch_mode: service::launch_mode(supervisor),
        supervisor,
        fixed_port,
        install_id: None,
    };
    Ok((status, runtime))
}

struct StartupContext {
    managed: Option<ManagedStartup>,
    listener: Option<TcpListener>,
    fixed_port: bool,
    handoff: Option<http::SessionHandoff>,
    #[cfg(test)]
    inspect: Option<tokio::sync::oneshot::Sender<http::Shared>>,
}

#[expect(
    clippy::too_many_lines,
    reason = "construct the daemon and drain its resources in startup order"
)]
async fn listen(
    options: Options,
    db: db::Db,
    blobs: Arc<LocalDirStateBlobStore>,
    open: impl FnOnce(&std::path::Path) -> Result<credentials::CredentialRegistry>,
    startup: StartupContext,
) -> Result<()> {
    let StartupContext {
        managed: startup,
        listener,
        fixed_port,
        handoff,
        #[cfg(test)]
        inspect,
    } = startup;
    let Options {
        root,
        config,
        bind,
        child,
        key,
        skip_permissions,
        share_computer,
        worker,
        ready,
    } = options;
    let use_generated = key.is_none() && !skip_permissions;
    let inherited = handoff
        .as_ref()
        .filter(|_| use_generated)
        .and_then(|handoff| handoff.generated_key.clone());
    let (key, generated) = resolve_key(bind, key.or(inherited), skip_permissions)?;
    let listener = match listener {
        Some(listener) => listener,
        None => TcpListener::bind(bind).await?,
    };
    let addr = listener.local_addr()?;
    let stop = CancellationToken::new();
    let _stop_guard = stop.clone().drop_guard();
    let sources = std::sync::Mutex::new(config.clone());
    for kind in cas::KINDS {
        files::private_dir(&db.cas.directory(kind))?;
    }
    let (config, watcher) = config::start(db.clone(), config, &root, stop.clone()).await?;
    let supervisor = startup.as_ref().and_then(|mode| mode.supervisor);
    let (status, mut runtime) = discovery(
        addr,
        child && bind.ip().is_loopback() && !skip_permissions,
        key.as_deref(),
        supervisor,
        fixed_port,
    )?;
    runtime.install_id = startup
        .as_ref()
        .map(|mode| mode.install.identity())
        .transpose()?;
    let deployment =
        startup.map(|mode| upgrade::routes::Deployment::new(mode, runtime.clone(), use_generated));
    let path = root.join("runtime.json");
    let workers = Arc::new(SubprocessCodeActRuntime::new(worker));
    let hub = Arc::new(realtime::LiveThreadHub::new(status.instance_id.clone()));
    let executions = executions::open(
        db.clone(),
        blobs.clone(),
        status.instance_id.clone(),
        hub.clone(),
    )
    .await?;
    let credentials = open(&root)?;
    files::private_dir(&root.join("cache"))?;
    let overlay = credentials.price_overlay(&config.borrow().resolved.root)?;
    let mut accounts = credentials.accounts_changed.subscribe();
    let prices = owlagent::PriceCache::builder()
        .disk(root.join("cache/prices-v3.json"))
        .overlay(overlay)
        .open()
        .await?;
    let auth = http::Auth::new(key.as_deref(), addr).loopback_bypass(skip_permissions);
    auth.load_sessions(&root, generated)?;
    if let Some(handoff) = handoff {
        auth.restore(handoff);
    }
    let (push, push_rx) = push::Sender::new();
    let app = Arc::new(http::App {
        started: std::time::Instant::now(),
        root,
        sources,
        share_computer,
        host: host::HostSharing::new()?,
        hub,
        display_cache: Arc::default(),
        credentials,
        prices,
        blobs,
        blob_users: Arc::default(),
        objects: native_objects::ObjectCatalogs::default(),
        workers: workers.clone(),
        executions: executions.clone(),
        envd: envd::LocalEnvdManager::default(),
        browsers: browser::BrowserRegistry::default(),
        computer: computer::ComputerSessionLock::default(),
        runs: runs::RunSupervisor::default(),
        scheduler: crate::schedules::Scheduler::default(),
        bot: tokio::sync::Notify::new(),
        push,
        thread_bus: thread_bus::ThreadBus::default(),
        side: side::SideSessionManager::default(),
        acp: acp::AcpSessionPool::default(),
        mcp: mcp::McpManager::default(),
        interactions: mcp::interactions::McpInteractionBroker::default(),
        tasks: tokio_util::task::TaskTracker::new(),
        auxiliary: crate::auxiliary::Jobs::default(),
        organizer: crate::memory_organizer::Organizer::default(),
        db,
        config,
        status,
        stop: stop.clone(),
        auth,
        deployment,
    });
    credentials::hydrate_quotas(&app).await?;
    #[cfg(test)]
    if let Some(inspect) = inspect {
        let _ = inspect.send(app.clone());
    }
    let state = app.clone();
    let mut changes = app.config.clone();
    let closing = stop.clone();
    let notifier = tokio::spawn(async move {
        loop {
            let auto_refresh = {
                let current = changes.borrow_and_update();
                let root = &current.resolved.root;
                if let Ok(overlay) = state.credentials.price_overlay(root) {
                    let _ = state.prices.set_overlay(overlay);
                }
                root.pricing.auto_refresh
            };
            tokio::select! {
                () = closing.cancelled() => break,
                () = state.prices.run_until(closing.clone()), if auto_refresh && !cfg!(test) => break,
                res = accounts.changed() => { if res.is_err() { break; } },
                res = changes.changed() => {
                    if res.is_err() { break; }
                    state.envd.prune_direct();
                    state.browsers.sweep(&state);
                    state.hub.invalidate("config", "current");
                }
            }
        }
    });
    let result = async {
        app.db.write(|tx| {
            tx.execute("UPDATE auxiliary_jobs SET status='cancelled',ended_at=? WHERE status='running'", [now()?])?;
            Ok(())
        }).await?;
        if !app.share_computer {
            app.db.write(|tx| {
                tx.execute("UPDATE threads SET git_branch_snapshot_json=NULL WHERE git_branch_snapshot_json IS NOT NULL", [])?;
                Ok(())
            }).await?;
        }
        runs::recover(&app).await?;
        schedules::recover(&app).await?;
        let planned_restart = match std::fs::remove_file(app.root.join("planned-restart")) {
            Ok(()) => true,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => false,
            Err(err) => return Err(err.into()),
        };
        thread_bus::ThreadBus::recover(&app, planned_restart).await?;
        files::publish(&path, &serde_json::to_vec(&runtime)?)?;
        app.tasks.spawn(acp::AcpSessionPool::maintain(app.clone()));
        app.tasks.spawn(retention::run(app.clone()));
        app.tasks.spawn(retention::maintain_live(app.clone()));
        app.tasks.spawn(schedules::drive(app.clone()));
        app.tasks.spawn(bot::drive(app.clone()));
        app.tasks.spawn(envd::monitor::drive(app.clone()));
        app.tasks.spawn(host::snapshots::drive(app.clone()));
        let pushing=app.clone();
        app.tasks.spawn(async move { if let Err(e)=push::drive(pushing,push_rx).await { eprintln!("owlagent: push driver: {e}"); } });
        if let Some(tx) = ready {
            let _ = tx.send(addr);
        }
        if !child {
            if generated {
                println!("{}/#api_key={}", runtime.url, runtime.api_key);
            } else {
                println!("{}", runtime.url);
            }
        }
        let mut serve = Box::pin(http::serve(app.clone(), listener));
        tokio::select! {
            res = &mut serve => res?,
            () = signal() => {
                stop.cancel();
                serve.await?;
            }
        }
        app.auth.save_sessions(&app.root,generated)?;
        Ok::<_, anyhow::Error>(())
    }
    .await;
    stop.cancel();
    notifier.await?;
    executions
        .retire(std::time::Instant::now() + std::time::Duration::from_secs(5))
        .await;
    workers.shutdown().await;
    watcher.await?;
    result
}

#[test]
fn wildcard_discovery_is_always_loopback() {
    assert_eq!(discover("0.0.0.0:0".parse().unwrap()), "http://127.0.0.1:0");
    assert_eq!(discover("[::]:0".parse().unwrap()), "http://[::1]:0");
}
