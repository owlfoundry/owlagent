//! User-owned daemon supervision shared by the CLI and updater.
use crate::upgrade::{Changed, Install, read_optional, write_json};
use anyhow::{Context, Result, bail, ensure};
use owlagent_protocol::{LaunchMode, RuntimeFile, Shutdown, Supervisor};
use serde::{Deserialize, Serialize};
use std::{
    ffi::OsString,
    path::{Path, PathBuf},
    process::Stdio,
    time::Duration,
};
use tokio::process::Command;

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct Registration {
    pub manager: Supervisor,
    install: Install,
}

impl Install {
    pub(crate) fn registration(&self) -> Result<Option<Registration>> {
        let saved = read_optional::<Registration>(&self.root.join("service.json"))?;
        if let Some(saved) = &saved {
            ensure!(
                saved.install.root == self.root
                    && saved.install.exe == self.exe
                    && saved.install.state == self.state,
                "service is registered to a different installation or account state directory"
            );
        }
        Ok(saved)
    }

    pub(crate) fn service_id(&self) -> String {
        format!("owlagent-{}", &crate::upgrade::path_id(&self.root)[..16])
    }

    pub(crate) fn server_command(
        &self,
        manager: Supervisor,
        bind: Option<std::net::SocketAddr>,
    ) -> Command {
        let mut command = Command::new(&self.exe);
        command.arg("server").args(self.arguments());
        if manager == Supervisor::Detached {
            command.arg("--daemon-child");
        } else {
            command.args(["--supervised", manager_name(manager)]);
        }
        if let Some(bind) = bind {
            command.args([
                "--host",
                &bind.ip().to_string(),
                "--port",
                &bind.port().to_string(),
            ]);
        }
        command
    }
}

#[must_use]
pub fn manager_name(manager: Supervisor) -> &'static str {
    match manager {
        Supervisor::Detached => "detached",
        Supervisor::SystemdUser => "systemd-user",
        Supervisor::Launchd => "launchd",
        Supervisor::WindowsTask => "windows-task",
        Supervisor::SystemdSystem => "systemd-system",
    }
}

pub(crate) fn launch_mode(manager: Option<Supervisor>) -> LaunchMode {
    match manager {
        None => LaunchMode::Foreground,
        Some(Supervisor::Detached) => LaunchMode::Detached,
        Some(_) => LaunchMode::Supervised,
    }
}

pub(crate) fn external(install: &Install, runtime: Option<&RuntimeFile>) -> bool {
    let components: Vec<_> = install
        .exe
        .components()
        .filter_map(|part| part.as_os_str().to_str())
        .collect();
    external_evidence(
        runtime.map(|r| (r.launch_mode, r.supervisor)),
        install.remote,
        Path::new("/.dockerenv").exists() || Path::new("/run/.containerenv").exists(),
        install.exe.starts_with("/usr/bin")
            || install.exe.starts_with("/nix/store")
            || components.iter().any(|p| {
                p.eq_ignore_ascii_case("Cellar")
                    || p.eq_ignore_ascii_case("Program Files")
                    || p.eq_ignore_ascii_case("Program Files (x86)")
                    || p.eq_ignore_ascii_case("WinGet")
            }),
    ) || runtime.is_some_and(|runtime| {
        runtime.bind_mode != owlagent_protocol::BindMode::Local || runtime.api_key.is_empty()
    }) || system_unit(&install.exe)
}

fn external_evidence(
    observed: Option<(LaunchMode, Option<Supervisor>)>,
    remote: bool,
    container: bool,
    packaged: bool,
) -> bool {
    remote
        || container
        || packaged
        || observed.is_some_and(|(mode, manager)| {
            mode == LaunchMode::Foreground || manager == Some(Supervisor::SystemdSystem)
        })
}

#[cfg(target_os = "linux")]
fn system_unit(exe: &Path) -> bool {
    let needle = exe.to_string_lossy();
    [
        "/etc/systemd/system",
        "/run/systemd/system",
        "/usr/lib/systemd/system",
    ]
    .iter()
    .any(|base| {
        std::fs::read_dir(base)
            .into_iter()
            .flatten()
            .flatten()
            .any(|entry| {
                entry.path().extension().is_some_and(|ext| ext == "service")
                    && std::fs::read_to_string(entry.path()).is_ok_and(|unit| {
                        unit.lines().any(|line| {
                            line.trim_start().starts_with("ExecStart=")
                                && line.contains(needle.as_ref())
                        })
                    })
            })
    })
}

#[cfg(not(target_os = "linux"))]
fn system_unit(_: &Path) -> bool {
    false
}

pub(crate) fn owned_binary(install: &Install) -> Result<()> {
    let exe = std::fs::metadata(&install.exe)?;
    let parent = std::fs::metadata(install.exe.parent().context("executable has no parent")?)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let uid = nix::unistd::geteuid().as_raw();
        ensure!(
            exe.uid() == uid && parent.uid() == uid && parent.mode() & 0o200 != 0,
            "updater requires a user-owned executable and writable install directory"
        );
    }
    ensure!(
        exe.is_file() && !parent.permissions().readonly(),
        "installation is not user-writable"
    );
    Ok(())
}

#[derive(Clone, Copy)]
pub enum Action {
    Install,
    Uninstall,
    Start,
    Stop,
    Restart,
    Status,
}

/// Operate a user service without taking over external supervisors.
/// # Errors
/// Returns an error if ownership, registration, or an OS operation fails.
pub async fn control(install: &Install, action: Action, manager: Option<Supervisor>) -> Result<()> {
    if matches!(action, Action::Status) {
        let runtime = install.live_runtime().await?;
        let external = external(install, runtime.as_ref());
        let registration = install.registration()?;
        let selected = manager
            .or_else(|| registration.as_ref().map(|r| r.manager))
            .unwrap_or(Supervisor::Detached);
        println!(
            "{}",
            serde_json::json!({"manager": manager_name(selected), "registered": registration.is_some(),
            "running": runtime.is_some(), "external": external})
        );
        return Ok(());
    }
    owned_binary(install)?;
    let lock = install.update_lock()?;
    ensure!(
        install.active()?.is_none(),
        "upgrade in progress; run owlagent update --recover if interrupted"
    );
    let root_lock = install.root_lock()?;
    let registration = install.registration()?;
    let runtime = install.owned_runtime()?;
    ensure!(
        !self::external(install, runtime.as_ref()),
        "external deployment is check-only"
    );
    let selected = manager
        .or_else(|| registration.as_ref().map(|r| r.manager))
        .unwrap_or(Supervisor::Detached);
    let owner = registration.as_ref().map_or(install, |r| &r.install);
    match action {
        Action::Install => {
            ensure!(
                registration.is_none() && runtime.is_none(),
                "stop and uninstall the current service first"
            );
            let _daemon = crate::files::DaemonLock::acquire(&install.root)?
                .context("daemon is starting; stop it before registering a service")?;
            install.clear_discovery()?;
            register(install, selected).await?;
            write_json(
                &install.root.join("service.json"),
                &Registration {
                    manager: selected,
                    install: install.clone(),
                },
            )?;
        }
        Action::Uninstall => {
            stop_current(owner, selected, runtime.as_ref(), false).await?;
            unregister(owner, selected).await?;
            if registration.is_some() {
                std::fs::remove_file(install.root.join("service.json"))?;
            }
        }
        Action::Stop => stop_current(owner, selected, runtime.as_ref(), false).await?,
        Action::Start | Action::Restart => {
            if matches!(action, Action::Restart) {
                stop_current(owner, selected, runtime.as_ref(), true).await?;
            } else if let Some(runtime) = runtime.as_ref()
                && live(runtime).await
            {
                return Ok(());
            }
            let daemon = crate::files::DaemonLock::acquire(&owner.root)?
                .context("daemon is still starting or stopping")?;
            owner.clear_discovery()?;
            drop(daemon);
            drop(root_lock);
            drop(lock);
            let mut child = start(owner, selected, None).await?;
            let previous = runtime.as_ref().map(|runtime| runtime.instance_id.as_str());
            let ready = wait_live(owner, previous, Duration::from_secs(20));
            if let Some(child) = &mut child {
                tokio::select! {
                    result = ready => result?,
                    status = child.wait() => bail!("service exited before readiness: {}", status?),
                }
            } else {
                ready.await?;
            }
        }
        Action::Status => unreachable!(),
    }
    Ok(())
}

pub(crate) async fn wait_live(
    install: &Install,
    previous: Option<&str>,
    timeout: Duration,
) -> Result<()> {
    let mut changed = Changed::new(&install.root)?;
    let runtime = changed
        .until(timeout, || {
            Ok(install
                .runtime()?
                .filter(|latest| Some(latest.instance_id.as_str()) != previous))
        })
        .await?;
    ensure!(
        live(&runtime).await,
        "daemon did not authenticate as the discovered instance"
    );
    Ok(())
}

pub(crate) async fn live(runtime: &RuntimeFile) -> bool {
    let result = async {
        let request = local_http()?.get(endpoint(runtime, "/api/v1/status")?);
        let request = if runtime.api_key.is_empty() {
            request
        } else {
            request.bearer_auth(&runtime.api_key)
        };
        let status = request
            .send()
            .await?
            .error_for_status()?
            .json::<owlagent_protocol::Status>()
            .await?;
        Ok::<_, anyhow::Error>(status.instance_id == runtime.instance_id)
    }
    .await;
    result.unwrap_or(false)
}

fn endpoint(runtime: &RuntimeFile, path: &str) -> Result<reqwest::Url> {
    let url: reqwest::Url = runtime.url.parse()?;
    ensure!(
        url.scheme() == "http"
            && url.host().is_some_and(|host| match host {
                url::Host::Ipv4(ip) => ip.is_loopback(),
                url::Host::Ipv6(ip) => ip.is_loopback(),
                url::Host::Domain(_) => false,
            }),
        "daemon is not on a loopback HTTP address"
    );
    Ok(url.join(path)?)
}

pub(crate) fn local_http() -> Result<reqwest::Client> {
    Ok(reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(5))
        .build()?)
}

pub(crate) async fn request_shutdown(
    runtime: &RuntimeFile,
    planned: bool,
    upgrade: Option<uuid::Uuid>,
) -> Result<()> {
    let request = local_http()?
        .post(endpoint(runtime, "/api/v1/daemon/shutdown")?)
        .bearer_auth(&runtime.api_key)
        .json(&Shutdown {
            expected_instance_id: runtime.instance_id.clone(),
            planned_restart: planned,
        });
    let request = if let Some(txn) = upgrade {
        request.header("X-OwlAgent-Update-Txn", txn.to_string())
    } else {
        request
    };
    let response = request.send().await?;
    ensure!(
        response.status().is_success(),
        "daemon refused graceful shutdown ({})",
        response.status()
    );
    Ok(())
}

async fn stop_current(
    install: &Install,
    manager: Supervisor,
    runtime: Option<&RuntimeFile>,
    planned: bool,
) -> Result<()> {
    if let Some(runtime) = runtime
        && live(runtime).await
    {
        ensure!(
            runtime.supervisor == Some(manager),
            "runtime is owned by a different supervisor"
        );
        ensure!(
            runtime.install_id.as_ref() == Some(&install.identity()?)
                && owns_live_instance(install, manager, runtime.pid).await?,
            "runtime is not owned by this registration"
        );
        request_shutdown(runtime, planned, None).await?;
        let _stopped = crate::upgrade::wait_daemon_lock(&install.root).await?;
    } else {
        ensure!(
            !crate::files::DaemonLock::held(&install.root)?,
            "daemon is starting or could not be authenticated"
        );
    }
    stop_manager(install, manager).await
}

pub(crate) async fn stop_manager(install: &Install, manager: Supervisor) -> Result<()> {
    match manager {
        Supervisor::Detached => Ok(()),
        Supervisor::SystemdUser => systemctl(install, &["stop"]).await,
        Supervisor::Launchd => {
            let label = launch_label(install)?;
            let mut command = Command::new("launchctl");
            command.args(["bootout", &label]);
            tokio::time::timeout(Duration::from_secs(20), async {
                let bootout = run(command).await;
                while launch_loaded(&label).await? {
                    if let Err(error) = &bootout {
                        bail!("{error}");
                    }
                }
                Ok(())
            })
            .await
            .context("launchd did not unload the service")?
        }
        Supervisor::WindowsTask => {
            let id = install.service_id();
            run(task(&["/Change", "/TN", &id, "/Disable"])).await?;
            let _ = run(task(&["/End", "/TN", &id])).await;
            Ok(())
        }
        Supervisor::SystemdSystem => bail!("system-level service is externally managed"),
    }
}

pub(crate) async fn start(
    install: &Install,
    manager: Supervisor,
    bind: Option<std::net::SocketAddr>,
) -> Result<Option<DetachedChild>> {
    match manager {
        Supervisor::Detached => Ok(Some(detach(install.server_command(manager, bind))?)),
        Supervisor::SystemdUser => {
            // An inactive unit may have no recorded failure state.
            let _ = systemctl(install, &["reset-failed"]).await;
            systemctl(install, &["start", "--no-block"]).await?;
            Ok(None)
        }
        Supervisor::Launchd => {
            let label = launch_label(install)?;
            let mut command = Command::new("launchctl");
            if launch_loaded(&label).await? {
                command.args(["kickstart", &label]);
            } else {
                command
                    .args(["bootstrap", &launch_domain()?])
                    .arg(service_file(install, manager)?);
            }
            run(command).await?;
            Ok(None)
        }
        Supervisor::WindowsTask => {
            let id = install.service_id();
            run(task(&["/Change", "/TN", &id, "/Enable"])).await?;
            run(task(&["/Run", "/TN", &id])).await?;
            Ok(None)
        }
        Supervisor::SystemdSystem => bail!("system-level service is externally managed"),
    }
}

pub(crate) struct DetachedChild(
    tokio::sync::oneshot::Receiver<std::io::Result<std::process::ExitStatus>>,
);

impl DetachedChild {
    pub async fn wait(&mut self) -> Result<std::process::ExitStatus> {
        Ok((&mut self.0).await??)
    }
}

pub(crate) fn detach(mut command: Command) -> Result<DetachedChild> {
    let (finished, exit) = tokio::sync::oneshot::channel();
    #[cfg(not(windows))]
    {
        command
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        let mut child = command.spawn()?;
        tokio::spawn(async move {
            let _ = finished.send(child.wait().await);
        });
    }
    #[cfg(windows)]
    {
        use windows_spawn::{
            Command as WinCommand, CreationFlags, SpawnOptions, Stdio as WinStdio,
        };
        let spec = command.as_std_mut();
        let mut child = WinCommand::new(spec.get_program());
        child
            .args(spec.get_args())
            .stdin(WinStdio::null())
            .stdout(WinStdio::null())
            .stderr(WinStdio::null());
        if let Some(dir) = spec.get_current_dir() {
            child.current_dir(dir);
        }
        for (key, value) in spec.get_envs() {
            if let Some(value) = value {
                child.env(key, value);
            } else {
                child.env_remove(key);
            }
        }
        let flags = CreationFlags::NO_WINDOW | CreationFlags::NEW_PROCESS_GROUP;
        let mut child = match child.spawn_with(
            SpawnOptions::new().creation_flags(flags | CreationFlags::BREAKAWAY_FROM_JOB),
        ) {
            Err(err) if err.raw_os_error() == Some(5) => {
                child.spawn_with(SpawnOptions::new().creation_flags(flags))?
            }
            result => result?,
        };
        std::thread::Builder::new()
            .name("upgrade-process-exit".into())
            .spawn(move || {
                let _ = finished.send(child.wait());
            })?;
    }
    Ok(DetachedChild(exit))
}

pub(crate) fn home() -> Result<PathBuf> {
    std::env::var_os(if cfg!(windows) { "USERPROFILE" } else { "HOME" })
        .map(PathBuf::from)
        .context("no account home directory")
}

fn service_file(install: &Install, manager: Supervisor) -> Result<PathBuf> {
    let id = install.service_id();
    match manager {
        Supervisor::SystemdUser => Ok(std::env::var_os("XDG_CONFIG_HOME")
            .map(PathBuf::from)
            .unwrap_or(home()?.join(".config"))
            .join(format!("systemd/user/{id}.service"))),
        Supervisor::Launchd => {
            Ok(home()?.join(format!("Library/LaunchAgents/org.owlfoundry.{id}.plist")))
        }
        _ => bail!("supervisor has no unit file"),
    }
}

fn xml(value: &str) -> String {
    value
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&apos;")
}

fn systemd_word(word: &str) -> String {
    format!(
        "\"{}\"",
        word.replace('\\', "\\\\")
            .replace('"', "\\\"")
            .replace('%', "%%")
            .replace('$', "$$")
            .replace('\n', "\\n")
            .replace('\r', "\\r")
    )
}

#[cfg(any(windows, test))]
fn windows_word(word: &str) -> String {
    let mut quoted = String::from("\"");
    let mut slashes = 0;
    for c in word.chars() {
        if c == '\\' {
            slashes += 1;
            continue;
        }
        if c == '"' {
            slashes = slashes * 2 + 1;
        }
        quoted.extend(std::iter::repeat_n('\\', slashes));
        slashes = 0;
        quoted.push(c);
    }
    quoted.extend(std::iter::repeat_n('\\', slashes * 2));
    quoted.push('"');
    quoted
}

async fn register(install: &Install, manager: Supervisor) -> Result<()> {
    let args = install.server_command(manager, None);
    let args = args
        .as_std()
        .get_args()
        .map(OsString::from)
        .collect::<Vec<_>>();
    match manager {
        Supervisor::Detached => Ok(()),
        Supervisor::SystemdUser if cfg!(target_os = "linux") => {
            let path = service_file(install, manager)?;
            let args = std::iter::once(install.exe.as_os_str())
                .chain(args.iter().map(OsString::as_os_str))
                .map(|arg| systemd_word(&arg.to_string_lossy()))
                .collect::<Vec<_>>()
                .join(" ");
            create_unit(
                &path,
                &format!(
                    "[Unit]\nDescription=OwlAgent user daemon\n[Service]\nType=exec\nExecStart={args}\nRestart=on-failure\nRestartSec=2s\n[Install]\nWantedBy=default.target\n"
                ),
            )?;
            if let Err(err) = systemctl(install, &["daemon-reload"]).await {
                let _ = std::fs::remove_file(&path);
                return Err(err);
            }
            systemctl(install, &["enable"]).await
        }
        Supervisor::Launchd if cfg!(target_os = "macos") => {
            let path = service_file(install, manager)?;
            let label = format!("org.owlfoundry.{}", install.service_id());
            create_unit(&path, &plist(&label, &install.exe, &args, true))
        }
        #[cfg(windows)]
        Supervisor::WindowsTask => {
            register_task(&install.service_id(), &install.exe, &args, true).await
        }
        _ => bail!("supervisor is not available for this operating system"),
    }
}

fn create_unit(path: &Path, body: &str) -> Result<()> {
    use std::io::Write as _;
    std::fs::create_dir_all(path.parent().context("invalid unit path")?)?;
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)?;
    file.write_all(body.as_bytes())?;
    file.sync_all()?;
    Ok(())
}

fn plist(label: &str, exe: &Path, args: &[OsString], keep_alive: bool) -> String {
    use std::fmt::Write as _;
    let mut xml_args = String::new();
    for arg in std::iter::once(exe.as_os_str()).chain(args.iter().map(OsString::as_os_str)) {
        let _ = write!(xml_args, "<string>{}</string>", xml(&arg.to_string_lossy()));
    }
    let keep = if keep_alive {
        "<key>KeepAlive</key><dict><key>SuccessfulExit</key><false/></dict>"
    } else {
        ""
    };
    format!(
        r#"<?xml version="1.0" encoding="UTF-8"?><plist version="1.0"><dict><key>Label</key><string>{label}</string><key>ProgramArguments</key><array>{xml_args}</array><key>RunAtLoad</key><true/>{keep}</dict></plist>"#
    )
}

#[cfg(windows)]
async fn user_sid() -> Result<String> {
    let mut whoami = Command::new("whoami.exe");
    whoami.args(["/user", "/fo", "csv", "/nh"]);
    let user = run(whoami).await?;
    let sid = user
        .trim()
        .rsplit(',')
        .next()
        .context("cannot resolve user SID")?
        .trim_matches('"');
    ensure!(
        sid.starts_with("S-1-")
            && sid
                .bytes()
                .all(|b| b.is_ascii_digit() || matches!(b, b'S' | b'-')),
        "invalid user SID"
    );
    Ok(sid.to_owned())
}

pub(crate) async fn private_transaction(path: &Path) -> Result<()> {
    let mut builder = std::fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt as _;
        builder.mode(0o700);
    }
    #[cfg(windows)]
    builder.recursive(false);
    builder.create(path)?;
    #[cfg(windows)]
    {
        let sid = user_sid().await?;
        let mut cmd = Command::new("icacls.exe");
        cmd.arg(path).args([
            "/grant:r",
            &format!("*{sid}:(OI)(CI)F"),
            "/inheritancelevel:r",
            "/Q",
        ]);
        run(cmd).await?;
    }
    // Retain the same async call sites for both platforms.
    #[cfg(not(windows))]
    std::future::ready(()).await;
    Ok(())
}

#[cfg(any(windows, test))]
fn task_xml(sid: &str, exe: &Path, args: &[OsString], resident: bool) -> String {
    let exe = exe.to_string_lossy();
    let drive_path = exe.strip_prefix(r"\\?\").filter(
        |path| matches!(path.as_bytes(), [drive, b':', b'\\', ..] if drive.is_ascii_alphabetic()),
    );
    let exe = xml(drive_path.unwrap_or(&exe));
    let args = xml(&args
        .iter()
        .map(|arg| windows_word(&arg.to_string_lossy()))
        .collect::<Vec<_>>()
        .join(" "));
    let trigger = if resident {
        format!(
            "<Triggers><LogonTrigger><Enabled>true</Enabled><UserId>{sid}</UserId></LogonTrigger></Triggers>"
        )
    } else {
        String::new()
    };
    let restart = if resident {
        "<RestartOnFailure><Interval>PT1M</Interval><Count>3</Count></RestartOnFailure>"
    } else {
        ""
    };
    format!(
        r#"<?xml version="1.0" encoding="UTF-8"?><Task version="1.4" xmlns="http://schemas.microsoft.com/windows/2004/02/mit/task">{trigger}<Principals><Principal id="Owner"><UserId>{sid}</UserId><LogonType>InteractiveToken</LogonType><RunLevel>LeastPrivilege</RunLevel></Principal></Principals><Settings><MultipleInstancesPolicy>IgnoreNew</MultipleInstancesPolicy><DisallowStartIfOnBatteries>false</DisallowStartIfOnBatteries><StopIfGoingOnBatteries>false</StopIfGoingOnBatteries><ExecutionTimeLimit>PT0S</ExecutionTimeLimit>{restart}</Settings><Actions Context="Owner"><Exec><Command>{exe}</Command><Arguments>{args}</Arguments></Exec></Actions></Task>"#
    )
}

#[cfg(windows)]
async fn register_task(id: &str, exe: &Path, args: &[OsString], resident: bool) -> Result<()> {
    use std::io::Write as _;
    let sid = user_sid().await?;
    let mut file = tempfile::NamedTempFile::new()?;
    file.write_all(task_xml(&sid, exe, args, resident).as_bytes())?;
    let mut command = task(&["/Create", "/TN", id, "/XML"]);
    command.arg(file.path());
    run(command).await.map(drop)
}

async fn unregister(install: &Install, manager: Supervisor) -> Result<()> {
    match manager {
        Supervisor::Detached => Ok(()),
        Supervisor::SystemdUser | Supervisor::Launchd => {
            if manager == Supervisor::SystemdUser {
                systemctl(install, &["disable"]).await?;
            }
            std::fs::remove_file(service_file(install, manager)?)?;
            if manager == Supervisor::SystemdUser {
                systemctl(install, &["daemon-reload"]).await?;
            }
            Ok(())
        }
        Supervisor::WindowsTask => run(task(&["/Delete", "/TN", &install.service_id(), "/F"]))
            .await
            .map(drop),
        Supervisor::SystemdSystem => bail!("system-level service is externally managed"),
    }
}

fn task(args: &[&str]) -> Command {
    let mut command = Command::new("schtasks.exe");
    command.args(args);
    command
}

async fn systemctl(install: &Install, args: &[&str]) -> Result<()> {
    let mut command = Command::new("systemctl");
    command.arg("--user").args(args);
    if args != ["daemon-reload"] {
        command.arg(format!("{}.service", install.service_id()));
    }
    run(command).await.map(drop)
}

#[cfg_attr(
    unix,
    expect(
        clippy::unnecessary_wraps,
        reason = "fails on platforms without launchd"
    )
)]
fn launch_domain() -> Result<String> {
    #[cfg(unix)]
    {
        Ok(format!("gui/{}", nix::unistd::geteuid()))
    }
    #[cfg(not(unix))]
    bail!("launchd is unavailable")
}

fn launch_label(install: &Install) -> Result<String> {
    Ok(format!(
        "{}/org.owlfoundry.{}",
        launch_domain()?,
        install.service_id()
    ))
}

async fn launch_loaded(label: &str) -> Result<bool> {
    let mut command = Command::new("launchctl");
    command
        .args(["print", label])
        .stdin(Stdio::null())
        .kill_on_drop(true);
    Ok(
        tokio::time::timeout(Duration::from_secs(10), command.output())
            .await??
            .status
            .success(),
    )
}

pub(crate) async fn spawn_helper(
    install: &Install,
    manager: Supervisor,
    exe: &Path,
    txn: uuid::Uuid,
    args: &[OsString],
) -> Result<Option<DetachedChild>> {
    let label = format!("org.owlfoundry.owlagent.updater.{txn}");
    match manager {
        Supervisor::SystemdUser => {
            let mut command = Command::new("systemd-run");
            command
                .args(["--user", "--collect", "--unit", &label, "--"])
                .arg(exe)
                .args(args);
            run(command).await?;
            Ok(None)
        }
        Supervisor::Launchd => {
            let path = install.root.join("updates").join(format!("{label}.plist"));
            create_unit(&path, &plist(&label, exe, args, false))?;
            let mut command = Command::new("launchctl");
            command.args(["bootstrap", &launch_domain()?]).arg(path);
            run(command).await?;
            Ok(None)
        }
        #[cfg(windows)]
        Supervisor::WindowsTask => {
            register_task(&label, exe, args, false).await?;
            run(task(&["/Run", "/TN", &label])).await?;
            Ok(None)
        }
        _ => {
            let _ = install;
            let mut command = Command::new(exe);
            command.args(args);
            Ok(Some(detach(command)?))
        }
    }
}

pub(crate) async fn cleanup_helper(install: &Install, manager: Supervisor, txn: uuid::Uuid) {
    let label = format!("org.owlfoundry.owlagent.updater.{txn}");
    match manager {
        Supervisor::Launchd => {
            let _ =
                std::fs::remove_file(install.root.join("updates").join(format!("{label}.plist")));
            if let Ok(domain) = launch_domain() {
                let mut command = Command::new("launchctl");
                command.args(["bootout", &format!("{domain}/{label}")]);
                let _ = detach(command);
            }
        }
        Supervisor::WindowsTask => {
            let _ = run(task(&["/Delete", "/TN", &label, "/F"])).await;
        }
        _ => (),
    }
}

async fn run(mut command: Command) -> Result<String> {
    let output = tokio::time::timeout(
        Duration::from_secs(20),
        command.stdin(Stdio::null()).kill_on_drop(true).output(),
    )
    .await??;
    ensure!(
        output.status.success(),
        "supervisor command failed: {}",
        String::from_utf8_lossy(&output.stderr).trim()
    );
    Ok(String::from_utf8_lossy(&output.stdout).into_owned())
}

#[test]
fn external_installations_are_check_only() {
    assert!(!external_evidence(None, false, false, false));
    assert!(external_evidence(
        Some((LaunchMode::Foreground, None)),
        false,
        false,
        false
    ));
    assert!(external_evidence(
        Some((LaunchMode::Supervised, Some(Supervisor::SystemdSystem))),
        false,
        false,
        false
    ));
    assert!(external_evidence(None, true, false, false));
    assert!(external_evidence(None, false, true, false));
    assert!(external_evidence(None, false, false, true));
}

pub(crate) async fn owns_live_instance(
    install: &Install,
    manager: Supervisor,
    pid: u32,
) -> Result<bool> {
    match manager {
        Supervisor::Detached => Ok(true),
        Supervisor::SystemdUser => {
            let mut command = Command::new("systemctl");
            command.args([
                "--user",
                "show",
                "--property=MainPID",
                "--value",
                &format!("{}.service", install.service_id()),
            ]);
            Ok(run(command).await?.trim().parse::<u32>() == Ok(pid))
        }
        Supervisor::Launchd => {
            let mut command = Command::new("launchctl");
            command.args(["print", &launch_label(install)?]);
            Ok(run(command).await?.lines().any(|line| {
                line.trim()
                    .strip_prefix("pid = ")
                    .is_some_and(|value| value.parse::<u32>() == Ok(pid))
            }))
        }
        Supervisor::WindowsTask => {
            let query = format!(
                r"$p=Get-CimInstance Win32_Process -Filter 'ProcessId={pid}'; if ($null -ne $p) {{ foreach($i in $t.GetInstances(0)) {{ if($i.EnginePID -eq $p.ParentProcessId -or $i.EnginePID -eq {pid}) {{ $true; return }} }} }}; $false"
            );
            Ok(task_query(install, &query).await?.trim() == "True")
        }
        Supervisor::SystemdSystem => Ok(false),
    }
}

pub(crate) async fn task_enabled(install: &Install) -> Result<bool> {
    match task_query(install, "$t.Enabled").await?.trim() {
        "True" => Ok(true),
        "False" => Ok(false),
        other => bail!("unexpected task enabled state: {other}"),
    }
}

pub(crate) async fn set_task_enabled(install: &Install, enabled: bool) -> Result<()> {
    run(task(&[
        "/Change",
        "/TN",
        &install.service_id(),
        if enabled { "/Enable" } else { "/Disable" },
    ]))
    .await
    .map(drop)
}

pub(crate) async fn stable_stopped(install: &Install, manager: Supervisor) -> Result<bool> {
    match manager {
        Supervisor::Detached => Ok(true),
        Supervisor::SystemdUser => {
            let mut cmd = Command::new("systemctl");
            cmd.args([
                "--user",
                "show",
                "--property=ActiveState,MainPID,Job",
                &format!("{}.service", install.service_id()),
            ]);
            let output = run(cmd).await?;
            Ok(output
                .lines()
                .any(|line| matches!(line, "ActiveState=inactive" | "ActiveState=failed"))
                && output.lines().any(|line| line == "MainPID=0")
                && !output
                    .lines()
                    .any(|line| line.starts_with("Job=") && line != "Job=" && line != "Job=0"))
        }
        Supervisor::Launchd => Ok(!launch_loaded(&launch_label(install)?).await?),
        Supervisor::WindowsTask => {
            let output = task_query(install, "$t.State").await?;
            Ok(matches!(output.trim(), "1" | "3")) // Disabled or Ready, not Queued or Running.
        }
        Supervisor::SystemdSystem => Ok(false),
    }
}

fn task_script(id: &str, query: &str) -> String {
    format!(
        r"$ErrorActionPreference='Stop'; $s=New-Object -ComObject Schedule.Service; $s.Connect(); $t=$s.GetFolder('\').GetTask('{id}'); {query}"
    )
}

async fn task_query(install: &Install, query: &str) -> Result<String> {
    let mut cmd = Command::new("powershell.exe");
    let script = task_script(&install.service_id(), query);
    cmd.args(["-NoProfile", "-NonInteractive", "-Command", &script]);
    run(cmd).await
}

#[test]
fn windows_uses_root_task_folder_and_a_drive_path_in_xml() {
    let script = task_script("owlagent-test", "$t.State");
    assert!(script.contains(r"$s.GetFolder('\').GetTask('owlagent-test')"));
    assert!(script.starts_with("$ErrorActionPreference='Stop';"));
    let task = task_xml(
        "S-1-5-18",
        Path::new(r"\\?\C:\Owl & Co\owlagent.exe"),
        &[],
        true,
    );
    assert!(task.contains(r"<Command>C:\Owl &amp; Co\owlagent.exe</Command>"));
    let task = task_xml(
        "S-1-5-18",
        Path::new(r"\\?\UNC\host\share\owlagent.exe"),
        &[],
        false,
    );
    assert!(task.contains(r"<Command>\\?\UNC\host\share\owlagent.exe</Command>"));
}
