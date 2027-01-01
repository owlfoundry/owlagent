//! Signed application updates. The external helper owns the transaction journal.
pub(crate) mod envd;
mod release;
#[cfg(test)]
pub(crate) use release::Distribution as TestDistribution;
pub(crate) mod routes;
mod storage;
pub(crate) mod trial;

use crate::{files, service};
use anyhow::{Context, Result, bail, ensure};
use owlagent_protocol::{
    ActiveUpdate, RuntimeFile, Supervisor, UpdateAccepted, UpdateCheck, UpdatePhase as Phase,
    UpdateSelection, UpdateStatus,
};
use semver::Version;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use sha2::{Digest, Sha256};
use std::{
    ffi::OsString,
    fs::{self, File, OpenOptions},
    io::{self, Read},
    net::SocketAddr,
    path::{Path, PathBuf},
    time::Duration,
};
use uuid::Uuid;

const TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Clone, Serialize, Deserialize)]
pub struct Install {
    pub root: PathBuf,
    pub config: PathBuf,
    pub state: PathBuf,
    pub exe: PathBuf,
    pub key_file: Option<PathBuf>,
    pub remote: bool,
}

impl Install {
    /// Resolve existing ancestors, including Windows volume prefixes, before recording ownership.
    /// # Errors
    /// Returns an error if a path fails to resolve for a reason other than absence.
    pub fn normalize(mut self) -> Result<Self> {
        self.root = normalize_path(&self.root)?;
        self.config = normalize_path(&self.config)?;
        self.state = normalize_path(&self.state)?;
        self.exe = normalize_path(&self.exe)?;
        self.key_file = self.key_file.as_deref().map(normalize_path).transpose()?;
        Ok(self)
    }

    pub(crate) fn arguments(&self) -> Vec<OsString> {
        let mut args = [
            ("--data-root", &self.root),
            ("--config", &self.config),
            ("--state-dir", &self.state),
        ]
        .into_iter()
        .flat_map(|(arg, path)| [arg.into(), path.as_os_str().into()])
        .collect::<Vec<_>>();
        if let Some(path) = &self.key_file {
            args.extend(["--api-key-file".into(), path.as_os_str().into()]);
        }
        args
    }

    fn updates(&self) -> PathBuf {
        self.root.join("updates")
    }
    fn authority() -> Result<PathBuf> {
        let path = service::home()?.join(owlagent_protocol::UPDATE_AUTHORITY_DIR);
        files::private_dir(&path)?;
        Ok(path)
    }

    fn active_path() -> Result<PathBuf> {
        Ok(Self::authority()?.join("active.json"))
    }
    fn txn(&self, id: Uuid) -> PathBuf {
        self.updates().join(id.to_string())
    }
    fn journal(&self, id: Uuid) -> PathBuf {
        self.txn(id).join("journal.json")
    }

    pub(crate) fn runtime(&self) -> Result<Option<RuntimeFile>> {
        read_optional(&self.root.join("runtime.json"))
    }

    // Only call under startup admission locks: checking the OS lease takes it
    // briefly if idle, which must not race an admitted daemon's startup.
    pub(crate) fn owned_runtime(&self) -> Result<Option<RuntimeFile>> {
        if files::DaemonLock::held(&self.root)? {
            return self.runtime();
        }
        Ok(None)
    }

    pub(crate) async fn live_runtime(&self) -> Result<Option<RuntimeFile>> {
        if let Some(runtime) = self.runtime()?
            && service::live(&runtime).await
        {
            return Ok(Some(runtime));
        }
        Ok(None)
    }

    pub(crate) fn clear_discovery(&self) -> Result<()> {
        // The caller holds the daemon lease; no new owner can publish concurrently.
        remove_if_exists(&self.root.join("runtime.json"))
    }

    pub(crate) fn active(&self) -> Result<Option<Uuid>> {
        let active: Option<ActiveUpdate> = read_optional(&Self::active_path()?)?;
        if let Some(active) = active {
            if active.exe == self.exe && active.root == self.root {
                return Ok(Some(active.txn.parse()?));
            }
            ensure!(
                active.exe != self.exe && active.root != self.root,
                "update {} is owned by {} at {}; recover from that installation and data root",
                active.txn,
                active.exe.display(),
                active.root.display()
            );
        }
        Ok(None)
    }

    pub(crate) fn identity(&self) -> Result<String> {
        let parent = self
            .exe
            .parent()
            .context("executable has no parent")?
            .canonicalize()?;
        let state = self.state.canonicalize()?;
        let exe_name = self
            .exe
            .file_name()
            .context("executable has no file name")?;
        let bytes = serde_json::to_vec(&(parent, exe_name, state))?;
        Ok(hex::encode(Sha256::digest(bytes)))
    }

    fn install_state(&self) -> Result<PathBuf> {
        let parent = self
            .exe
            .parent()
            .context("executable has no parent")?
            .canonicalize()?;
        let default_name = if cfg!(windows) {
            "owlagent.exe"
        } else {
            "owlagent"
        };
        let path = Self::authority()?
            .join("installs")
            .join(path_id(&parent.join(default_name)));
        files::private_dir(&path)?;
        Ok(path)
    }

    pub(crate) fn update_lock(&self) -> Result<File> {
        self.update_lock_with(false)
    }
    fn update_lock_with(&self, shared: bool) -> Result<File> {
        lock_now(&self.install_state()?.join("update.lock"), shared)
    }
    pub(crate) fn root_lock(&self) -> Result<File> {
        self.root_lock_with(false)
    }
    pub(crate) fn maintenance_lock(&self) -> Result<File> {
        self.root_lock_with(true)
    }
    fn root_lock_with(&self, shared: bool) -> Result<File> {
        files::private_dir(&self.updates())?;
        lock_now(&self.updates().join("upgrade.lock"), shared)
    }
    fn image_lock(&self, shared: bool) -> Result<File> {
        lock_now(&self.install_state()?.join("image.lock"), shared)
    }
    fn watermark(&self) -> Result<PathBuf> {
        Ok(self.install_state()?.join("high-water.json"))
    }

    fn artifact(&self, kind: &str, txn: Uuid) -> PathBuf {
        let suffix = if cfg!(windows) { ".exe" } else { "" };
        self.exe
            .with_file_name(format!(".owlagent.{kind}.{txn}{suffix}"))
    }

    fn journal_status(&self, txn: Uuid) -> Result<Option<UpdateStatus>> {
        Ok(read_optional::<Journal>(&self.journal(txn))?.map(|journal| journal.status()))
    }

    fn installed_version() -> Result<Version> {
        // Compare against the executable invoking the update, without spawning it.
        Ok(env!("CARGO_PKG_VERSION").parse()?)
    }
}

pub(crate) fn normalize_path(path: &Path) -> Result<PathBuf> {
    match fs::canonicalize(path) {
        Ok(path) => Ok(path),
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            let path = std::path::absolute(path)?;
            let name = path.file_name().context("path has no final component")?;
            let parent = path.parent().context("path has no parent")?;
            Ok(normalize_path(parent)?.join(name))
        }
        Err(error) => Err(error.into()),
    }
}

#[derive(Clone, Serialize, Deserialize)]
struct Journal {
    txn: Uuid,
    install: Install,
    selection: UpdateSelection,
    phase: Phase,
    manager: Supervisor,
    target: Option<String>,
    old_image: Option<String>,
    candidate_image: Option<String>,
    backup: Option<String>,
    old_instance: Option<String>,
    bind: Option<SocketAddr>,
    #[serde(default)]
    fixed_port: bool,
    #[serde(default)]
    task_enabled: Option<bool>,
    trial_open: bool,
    error: Option<String>,
    #[serde(default)]
    recovery_required: bool,
}

impl Journal {
    fn status(&self) -> UpdateStatus {
        UpdateStatus {
            txn_id: self.txn.to_string(),
            phase: self.phase,
            version: self.target.clone(),
            error: self.error.clone(),
            recovery_required: self.recovery_required,
        }
    }
    fn save(&self) -> Result<()> {
        write_json(&self.install.journal(self.txn), self)
    }
    fn advance(&mut self, phase: Phase) -> Result<()> {
        ensure!(
            matches!(
                (self.phase, phase),
                (Phase::Prepared, Phase::Stopping | Phase::Aborted)
                    | (Phase::Stopping, Phase::Swapping | Phase::RollingBack)
                    | (Phase::Swapping, Phase::Trial | Phase::RollingBack)
                    | (Phase::Trial, Phase::Committed | Phase::RollingBack)
                    | (Phase::RollingBack, Phase::RollbackCommitted)
            ),
            "invalid upgrade transition {:?} -> {phase:?}",
            self.phase
        );
        let next = Self {
            phase,
            ..self.clone()
        };
        let res = next.save();
        if res.is_ok() {
            self.phase = phase;
        }
        res
    }
}

#[derive(PartialEq, Eq, Debug)]
enum Recovery {
    Abort,
    Restore,
    Finish,
}

const fn recovery(phase: Phase) -> Recovery {
    match phase {
        Phase::Prepared => Recovery::Abort,
        Phase::Stopping | Phase::Swapping | Phase::Trial | Phase::RollingBack => Recovery::Restore,
        Phase::Committed | Phase::RollbackCommitted | Phase::Aborted => Recovery::Finish,
    }
}

pub(crate) fn path_id(path: &Path) -> String {
    hex::encode(Sha256::digest(path.as_os_str().as_encoded_bytes()))
}

pub(crate) fn read_optional<T: DeserializeOwned>(path: &Path) -> Result<Option<T>> {
    match fs::read(path) {
        Ok(bytes) => Ok(Some(
            serde_json::from_slice(&bytes)
                .with_context(|| format!("reading {}", path.display()))?,
        )),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e.into()),
    }
}

pub(crate) fn write_json(path: &Path, value: &impl Serialize) -> Result<()> {
    files::publish(path, &serde_json::to_vec(value)?)?;
    Ok(())
}

fn copy_new(source: &Path, destination: &Path) -> Result<()> {
    let mut from = File::open(source)?;
    let mode = from.metadata()?.permissions();
    let mut to = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(destination)?;
    io::copy(&mut from, &mut to)?;
    to.set_permissions(mode)?;
    to.sync_all()?;
    Ok(())
}

#[cfg_attr(
    not(unix),
    expect(clippy::unnecessary_wraps, reason = "Unix syncs the parent directory")
)]
fn sync_dir(dir: &Path) -> Result<()> {
    #[cfg(unix)]
    File::open(dir)?.sync_all()?;
    #[cfg(not(unix))]
    let _ = dir;
    Ok(())
}

fn remove_if_exists(path: &Path) -> Result<()> {
    match fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e.into()),
    }
}

fn digest_file(path: &Path) -> Result<String> {
    let mut digest = Sha256::new();
    let mut file = File::open(path)?;
    let mut buffer = [0; 16 * 1024];
    loop {
        let n = file.read(&mut buffer)?;
        if n == 0 {
            break;
        }
        digest.update(&buffer[..n]);
    }
    Ok(hex::encode(digest.finalize()))
}

fn lock_file(path: &Path) -> io::Result<File> {
    OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(path)
}

fn lock_now(path: &Path, shared: bool) -> Result<File> {
    let file = lock_file(path)?;
    let result = if shared {
        file.try_lock_shared()
    } else {
        file.try_lock()
    };
    result.with_context(|| format!("lock unavailable: {}", path.display()))?;
    Ok(file)
}

pub(crate) async fn wait_daemon_lock(root: &Path) -> Result<File> {
    wait_exclusive(&root.join("daemon.lock"))
        .await
        .context("daemon did not close storage")
}

async fn wait_exclusive(path: &Path) -> Result<File> {
    let file = lock_file(path)?;
    let (send, ready) = tokio::sync::oneshot::channel();
    std::thread::Builder::new()
        .name("upgrade-daemon-lock".into())
        .spawn(move || {
            let _ = send.send(file.lock().map(|()| file));
        })?;
    // A timed-out waiter holds no authority: its eventual file handle is immediately dropped.
    Ok(tokio::time::timeout(TIMEOUT, ready)
        .await
        .context("timed out acquiring exclusive file lock")???)
}

pub(crate) struct Changed {
    _watcher: notify::RecommendedWatcher,
    channel: tokio::sync::mpsc::Receiver<()>,
}

impl Changed {
    pub fn new(path: &Path) -> Result<Self> {
        use notify::Watcher as _;
        let (sender, channel) = tokio::sync::mpsc::channel(1);
        let mut watcher =
            notify::recommended_watcher(move |event: notify::Result<notify::Event>| {
                if !event.is_ok_and(|event| event.kind.is_access()) {
                    let _ = sender.try_send(());
                }
            })?;
        watcher.watch(path, notify::RecursiveMode::NonRecursive)?;
        Ok(Self {
            _watcher: watcher,
            channel,
        })
    }

    pub async fn until<T>(
        &mut self,
        deadline: Duration,
        mut inspect: impl FnMut() -> Result<Option<T>>,
    ) -> Result<T> {
        tokio::time::timeout(deadline, async {
            loop {
                if let Some(value) = inspect()? {
                    return Ok(value);
                }
                self.channel
                    .recv()
                    .await
                    .context("file notification channel closed")?;
            }
        })
        .await
        .context("timed out waiting for upgrade state")?
    }
}

pub(crate) async fn wait_file<T: DeserializeOwned>(path: &Path, timeout: Duration) -> Result<T> {
    let mut events = Changed::new(path.parent().context("missing file parent")?)?;
    events.until(timeout, || read_optional(path)).await
}

/// Discover and authenticate an application release without changing the binary or daemon.
/// # Errors
/// Returns an error if release discovery, authentication, or the version guard fails.
pub async fn check(install: &Install, selection: &UpdateSelection) -> Result<UpdateCheck> {
    let runtime = install.live_runtime().await?;
    check_with(
        install,
        runtime.as_ref(),
        selection,
        &release::Distribution::production()?,
    )
    .await
}

async fn check_with(
    install: &Install,
    runtime: Option<&RuntimeFile>,
    selection: &UpdateSelection,
    distribution: &release::Distribution,
) -> Result<UpdateCheck> {
    let external = service::external(install, runtime) || service::owned_binary(install).is_err();
    let installed = Install::installed_version()?;
    let release = distribution
        .resolve(selection, &installed, &install.watermark()?, None)
        .await?;
    Ok(UpdateCheck {
        installed_version: installed.to_string(),
        version: release.version.to_string(),
        source: release.source,
        available: release.version > installed,
        check_only: external,
    })
}

fn supervisor(install: &Install, runtime: Option<&RuntimeFile>) -> Result<Supervisor> {
    let registered = install.registration()?.map(|r| r.manager);
    if let Some(runtime) = runtime {
        ensure!(
            runtime.install_id.as_ref() == Some(&install.identity()?),
            "running daemon belongs to another installation or state directory"
        );
        let actual = runtime
            .supervisor
            .context("daemon has no user supervisor")?;
        ensure!(
            runtime.launch_mode == service::launch_mode(Some(actual)),
            "inconsistent runtime supervisor identity"
        );
        ensure!(
            registered == Some(actual) || (registered.is_none() && actual == Supervisor::Detached),
            "runtime supervisor does not match registration"
        );
        return Ok(actual);
    }
    Ok(registered.unwrap_or(Supervisor::Detached))
}

fn eligible(install: &Install, runtime: Option<&RuntimeFile>) -> Result<Supervisor> {
    ensure!(
        !service::external(install, runtime),
        "external deployment is check-only; use its package manager or supervisor to install updates"
    );
    service::owned_binary(install)?;
    supervisor(install, runtime)
}

/// Launch an isolated updater and wait for its durable admission record.
/// # Errors
/// Returns an error if the installation is not eligible, or liveness/admission cannot be established.
pub async fn start(
    install: &Install,
    selection: &UpdateSelection,
    expected: Option<&str>,
) -> Result<UpdateAccepted> {
    let root_lock = install.root_lock()?;
    let runtime = install.owned_runtime()?;
    let manager = eligible(install, runtime.as_ref())?;
    if let Some(expected) = expected {
        ensure!(
            runtime.is_some_and(|live| live.instance_id == expected),
            "daemon instance has changed"
        );
    }
    ensure!(
        install.active()?.is_none(),
        "upgrade already active; use owlagent update --recover if interrupted"
    );
    let txn = Uuid::new_v4();
    let dir = install.txn(txn);
    service::private_transaction(&dir).await?;
    let mut request = Journal {
        txn,
        install: install.clone(),
        selection: selection.clone(),
        phase: Phase::Prepared,
        manager,
        target: None,
        old_image: None,
        candidate_image: None,
        backup: None,
        old_instance: expected.map(str::to_owned),
        bind: None,
        fixed_port: false,
        task_enabled: None,
        trial_open: false,
        error: None,
        recovery_required: false,
    };
    let helper = install.artifact("recover", txn);
    copy_new(&install.exe, &helper)?;
    request.old_image = Some(digest_file(&helper)?);
    write_json(&dir.join("request.json"), &request)?;
    sync_dir(helper.parent().context("missing helper directory")?)?;
    let mut args = vec!["__apply-update".into(), txn.to_string().into()];
    if cfg!(unix) && manager == Supervisor::Detached {
        args.push("--detached".into());
    }
    args.extend(install.arguments());
    let mut events = Changed::new(&dir)?;
    service::spawn_helper(install, manager, &helper, txn, &args).await?;
    drop(root_lock);
    let _: bool = events
        .until(TIMEOUT, || read_optional(&dir.join("admitted")))
        .await?;
    Ok(UpdateAccepted {
        txn_id: txn.to_string(),
    })
}

/// Wait for the durable decision, without polling or owning the helper process.
/// # Errors
/// Returns an error for an unreadable transaction or expired timeout.
pub async fn wait(install: &Install, txn: Uuid) -> Result<UpdateStatus> {
    let mut changed = Changed::new(&install.txn(txn))?;
    changed
        .until(Duration::from_secs(240), || {
            let complete = install.txn(txn).join("finished").try_exists()?;
            Ok(install
                .journal_status(txn)?
                .filter(|status| complete || status.recovery_required))
        })
        .await
}

/// Entry point used by the detached copy of the installed executable.
/// # Errors
/// Returns an error if the operation is not admitted or cannot reach a durable decision.
pub async fn apply(install: &Install, txn: Uuid) -> Result<()> {
    let request = read_optional::<Journal>(&install.txn(txn).join("request.json"))?
        .context("missing upgrade request")?;
    ensure!(
        request.txn == txn
            && request.install.exe == install.exe
            && request.install.root == install.root
            && request.install.state == install.state,
        "helper request identity mismatch"
    );
    let distribution = release::Distribution::production();
    apply_with(request, distribution).await
}

async fn apply_with(
    mut journal: Journal,
    distribution: Result<release::Distribution>,
) -> Result<()> {
    let install = journal.install.clone();
    let _account = wait_exclusive(&Install::authority()?.join("transaction.lock")).await?;
    let _update = install.update_lock()?;
    // The CLI/API publisher can still be returning from the supervisor's spawn command.
    let root_lock = lock_file(&install.updates().join("upgrade.lock"))?;
    let _root = tokio::task::spawn_blocking(move || {
        root_lock.lock()?;
        Ok::<_, io::Error>(root_lock)
    })
    .await??;
    ensure!(
        read_optional::<ActiveUpdate>(&Install::active_path()?)?.is_none(),
        "another account upgrade is already active"
    );
    journal.save()?;
    write_json(
        &Install::active_path()?,
        &ActiveUpdate {
            txn: journal.txn.to_string(),
            root: install.root.clone(),
            exe: install.exe.clone(),
        },
    )?;
    write_json(&install.txn(journal.txn).join("admitted"), &true)?;
    #[cfg(windows)]
    sweep_recovery_helpers(&install, Some(journal.txn));
    let result = match distribution {
        Ok(distribution) => transaction(&mut journal, &distribution).await,
        Err(err) => Err(err),
    };
    if let Err(error) = result {
        // Atomic publication can report a directory-sync error after the rename.
        // Re-read the actual monotonic commit line before choosing rollback.
        let persisted: Journal =
            read_optional(&install.journal(journal.txn))?.context("journal disappeared")?;
        if recovery(persisted.phase) == Recovery::Finish {
            record_failure(&install, journal.txn, &error)?;
            return Err(error);
        }
        journal.phase = persisted.phase;
        journal.error = Some(format!("{error:#}"));
        journal.save()?;
        if let Err(error) = converge(&mut journal).await {
            record_failure(&install, journal.txn, &error)?;
            return Err(error);
        }
    } else if let Err(error) = finish(&journal).await {
        record_failure(&install, journal.txn, &error)?;
        return Err(error);
    }
    service::cleanup_helper(&install, journal.manager, journal.txn).await;
    Ok(())
}

#[expect(
    clippy::too_many_lines,
    reason = "keep the journal and side effects in transaction order"
)]
async fn transaction(journal: &mut Journal, distribution: &release::Distribution) -> Result<()> {
    let install = journal.install.clone();
    let txn = install.txn(journal.txn);
    let new = install.artifact("new", journal.txn);
    let installed = Install::installed_version()?;
    let release = distribution
        .resolve(
            &journal.selection,
            &installed,
            &install.watermark()?,
            Some(&new),
        )
        .await?;
    journal.target = Some(release.version.to_string());
    if release.version == installed {
        return journal.advance(Phase::Aborted);
    }
    let image = digest_file(&install.exe)?;
    ensure!(
        journal
            .old_image
            .as_ref()
            .is_none_or(|before| *before == image),
        "installed image changed after helper launch"
    );
    journal.old_image = Some(image);
    journal.candidate_image = Some(digest_file(&new)?);
    let runtime = install.runtime()?;
    let idle_lock = files::DaemonLock::acquire(&install.root)?;
    let running = if idle_lock.is_none() {
        let runtime = runtime.context("daemon startup or shutdown is in progress")?;
        ensure!(
            service::live(&runtime).await,
            "cannot authenticate the running daemon"
        );
        ensure!(
            runtime.binary_version == installed.to_string(),
            "installed version differs from the running daemon"
        );
        ensure!(
            journal
                .old_instance
                .as_ref()
                .is_none_or(|id| *id == runtime.instance_id),
            "daemon instance has changed"
        );
        ensure!(
            eligible(&install, Some(&runtime))? == journal.manager,
            "supervisor changed during preparation"
        );
        ensure!(
            service::owns_live_instance(&install, journal.manager, runtime.pid).await?,
            "registered supervisor does not own the live daemon"
        );
        journal.bind = Some(trial::bind_address(&runtime)?);
        journal.fixed_port = runtime.fixed_port;
        journal.old_instance = Some(runtime.instance_id.clone());
        Some(runtime)
    } else {
        ensure!(
            journal.old_instance.is_none(),
            "confirmed daemon has stopped"
        );
        ensure!(
            service::stable_stopped(&install, journal.manager).await?,
            "supervisor is starting or restarting this service"
        );
        ensure!(
            eligible(&install, None)? == journal.manager,
            "supervisor changed during preparation"
        );
        None
    };
    drop(idle_lock);
    if journal.manager == Supervisor::WindowsTask {
        journal.task_enabled = Some(service::task_enabled(&install).await?);
    }
    // Publish stop intent before asking the old daemon to leave at its idle admission boundary.
    journal.advance(Phase::Stopping)?;
    if let Some(runtime) = &running {
        service::request_shutdown(runtime, true, Some(journal.txn)).await?;
    }
    let db_lock = wait_daemon_lock(&install.root).await?;
    drop(db_lock);
    if running.is_some() || journal.manager == Supervisor::WindowsTask {
        service::stop_manager(&install, journal.manager).await?;
    }
    {
        let _image = install
            .image_lock(false)
            .context("another data root is using this installation")?;
        let _daemon = wait_daemon_lock(&install.root).await?;
        install.clear_discovery()?;
        journal.backup = storage::snapshot(&install.root, &txn)?;
        let old = install.artifact("old", journal.txn);
        if !cfg!(windows) {
            copy_new(&install.exe, &old)?;
        }
        sync_dir(
            install
                .exe
                .parent()
                .context("missing installation directory")?,
        )?;
        let _floor = release::replacement_guard(&install.watermark()?, &release.version).await?;
        journal.advance(Phase::Swapping)?;
        ensure!(
            Some(digest_file(&new)?) == journal.candidate_image
                && Some(digest_file(&install.exe)?) == journal.old_image,
            "upgrade images changed after verification"
        );
        if cfg!(windows) {
            fs::rename(&install.exe, &old)?;
        }
        fs::rename(&new, &install.exe)?;
        sync_dir(
            install
                .exe
                .parent()
                .context("missing installation directory")?,
        )?;
    }
    journal.trial_open = true;
    journal.advance(Phase::Trial)?;
    if running.is_some() {
        let mut child = start_resident(journal, true).await?;
        let ready = trial::wait_ready(journal);
        if let Some(child) = child.as_mut() {
            tokio::select! {
                result = ready => result?,
                status = child.wait() => bail!("trial exited before readiness: {}", status?),
            }
        } else {
            ready.await?;
        }
    } else {
        let mut command = install.server_command(Supervisor::Detached, None);
        command
            .arg("--probation-oneshot")
            .arg("--trial")
            .arg(journal.txn.to_string());
        let status = tokio::time::timeout(TIMEOUT, command.kill_on_drop(true).status()).await??;
        ensure!(
            status.success() && txn.join("oneshot-passed").try_exists()?,
            "cold probation failed: {status}"
        );
    }
    if let Err(error) = journal.advance(Phase::Committed) {
        // The atomic replacement may have succeeded before directory sync reported an error.
        // Leave the on-disk decision untouched and require explicit recovery.
        return Err(error.context("persisting commit line"));
    }
    Ok(())
}

async fn start_resident(
    journal: &Journal,
    probation: bool,
) -> Result<Option<service::DetachedChild>> {
    if !probation {
        decided_image(journal)?;
    }
    if journal.manager != Supervisor::Detached {
        return service::start(&journal.install, journal.manager, None).await;
    }
    let mut command = journal
        .install
        .server_command(journal.manager, journal.bind);
    if probation {
        command.arg("--trial").arg(journal.txn.to_string());
    }
    Ok(Some(service::detach(command)?))
}

async fn converge(journal: &mut Journal) -> Result<()> {
    let install = &journal.install.clone();
    match recovery(journal.phase) {
        Recovery::Abort => journal.advance(Phase::Aborted)?,
        Recovery::Finish => (),
        Recovery::Restore => {
            if journal.phase != Phase::RollingBack {
                journal.advance(Phase::RollingBack)?;
            }
            if !journal.trial_open
                && !install.root.join("planned-restart").try_exists()?
                && let Some(runtime) = install.runtime()?
                && Some(&runtime.instance_id) == journal.old_instance.as_ref()
                && service::live(&runtime).await
            {
                // Shutdown was refused; the old instance and its writes remain authoritative.
                journal.advance(Phase::RollbackCommitted)?;
                return finish(journal).await;
            }
            if journal.trial_open && journal.old_instance.is_some() {
                service::stop_manager(install, journal.manager).await?;
            }
            {
                let old_digest = journal
                    .old_image
                    .as_deref()
                    .context("missing installed image digest")?;
                let current = install
                    .exe
                    .try_exists()?
                    .then(|| digest_file(&install.exe))
                    .transpose()?;
                // A sibling daemon only blocks changes to the binary, not resuming an unchanged image.
                if current.as_deref() != Some(old_digest) {
                    let _image =
                        wait_exclusive(&install.install_state()?.join("image.lock")).await?;
                    let _daemon = wait_daemon_lock(&install.root).await?;
                    ensure!(
                        current.is_none() || current == journal.candidate_image,
                        "refusing to overwrite an unknown executable"
                    );
                    let old = install.artifact("old", journal.txn);
                    ensure!(
                        digest_file(&old)? == old_digest,
                        "rollback executable digest mismatch"
                    );
                    if cfg!(windows) && current.is_some() {
                        fs::rename(&install.exe, install.artifact("failed", journal.txn))?;
                    }
                    fs::rename(&old, &install.exe)?;
                    sync_dir(
                        install
                            .exe
                            .parent()
                            .context("missing installation directory")?,
                    )?;
                }
                if journal.trial_open {
                    let _image =
                        wait_exclusive(&install.install_state()?.join("image.lock")).await?;
                    let _daemon = wait_daemon_lock(&install.root).await?;
                    storage::restore(
                        &install.root,
                        &install.txn(journal.txn),
                        journal.backup.as_deref(),
                    )?;
                }
                let _daemon = wait_daemon_lock(&install.root).await?;
                install.clear_discovery()?;
                journal.advance(Phase::RollbackCommitted)?;
            }
            if journal.old_instance.is_some() {
                start_resident(journal, false).await?;
            }
        }
    }
    finish(journal).await
}

fn record_failure(install: &Install, txn: Uuid, error: &anyhow::Error) -> Result<()> {
    let mut disk: Journal =
        read_optional(&install.journal(txn))?.context("missing recovery journal")?;
    let detail = format!("{error:#}");
    disk.error = Some(disk.error.map_or_else(
        || detail.clone(),
        |previous| format!("{previous}; recovery: {detail}"),
    ));
    disk.recovery_required = true;
    disk.save()
}

fn decided_image(journal: &Journal) -> Result<()> {
    let expected = match journal.phase {
        Phase::Committed => &journal.candidate_image,
        Phase::RollbackCommitted => &journal.old_image,
        _ => bail!("upgrade image has not been decided"),
    };
    ensure!(
        Some(digest_file(&journal.install.exe)?) == *expected,
        "decided executable no longer matches its verified digest"
    );
    sync_dir(
        journal
            .install
            .exe
            .parent()
            .context("missing installation directory")?,
    )?;
    Ok(())
}

async fn finish(journal: &Journal) -> Result<()> {
    let install = &journal.install;
    if journal.phase != Phase::Aborted {
        decided_image(journal)?;
        if journal.old_instance.is_some() {
            let previous = if journal.phase == Phase::Committed {
                journal.old_instance.as_deref()
            } else {
                None
            };
            service::wait_live(install, previous, TIMEOUT).await?;
        }
    }
    if let Some(enabled) = journal.task_enabled {
        service::set_task_enabled(install, enabled).await?;
    }
    let txn = install.txn(journal.txn);
    for name in [
        "trial_ready.json",
        "sessions.json",
        "trial-claimed",
        "oneshot-passed",
        "backup.db",
        "backup.tmp",
        "request.json",
        "restore.tmp",
    ] {
        remove_if_exists(&txn.join(name))?;
    }
    let failed = txn.join("failed_db");
    if failed.try_exists()? {
        fs::remove_dir_all(failed)?;
    }
    for kind in ["old", "new", "failed", "recover"] {
        if let Err(error) = remove_if_exists(&install.artifact(kind, journal.txn)) {
            // Windows cannot always unlink the still-running helper image. The next update/recover sweeps it.
            if kind != "recover" || !cfg!(windows) {
                return Err(error);
            }
        }
    }
    write_json(&txn.join("finished"), &true)?;
    clear_active(install, journal.txn)
}

#[cfg(any(windows, test))]
fn sweep_recovery_helpers(install: &Install, active: Option<Uuid>) {
    let Some(entries) = install.exe.parent().and_then(|dir| fs::read_dir(dir).ok()) else {
        return;
    };
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(txn) = name
            .to_str()
            .and_then(|name| name.strip_prefix(".owlagent.recover."))
            .and_then(|name| name.strip_suffix(".exe"))
            .and_then(|id| id.parse::<Uuid>().ok())
        else {
            continue;
        };
        if Some(txn) == active {
            continue;
        }
        // A supervisor can queue a helper before it publishes admission. Keep recent
        // unclassified images for longer than the full launch/admission timeout budget.
        let finished = install.txn(txn).join("finished").is_file();
        let old_enough = entry
            .metadata()
            .and_then(|meta| meta.modified())
            .is_ok_and(|time| {
                time.elapsed()
                    .is_ok_and(|age| age > Duration::from_secs(120))
            });
        if finished || old_enough {
            let _ = fs::remove_file(entry.path());
        }
    }
}

fn clear_active(install: &Install, txn: Uuid) -> Result<()> {
    if install.active()? == Some(txn) {
        remove_if_exists(&Install::active_path()?)?;
    }
    sync_dir(&Install::authority()?)
}

/// Use the recorded decision to finish, or restore a transaction interrupted before commit.
/// # Errors
/// Returns an error when evidence or OS ownership does not permit a safe recovery.
pub async fn recover(install: &Install, helper: Option<&Path>) -> Result<()> {
    let _account = lock_now(&Install::authority()?.join("transaction.lock"), false)?;
    let _update = install.update_lock()?;
    let _root = install.root_lock()?;
    let active = install.active()?;
    let runtime = if active.is_some() {
        // A decided or trial daemon may still be converging through the active journal.
        install.live_runtime().await?
    } else {
        install.owned_runtime()?
    };
    ensure!(
        !service::external(install, runtime.as_ref()),
        "external deployment is check-only"
    );
    #[cfg(windows)]
    {
        let account_active: Option<ActiveUpdate> = read_optional(&Install::active_path()?)?;
        let protected = account_active
            .map(|active| active.txn.parse())
            .transpose()?;
        sweep_recovery_helpers(install, protected);
    }
    let Some(txn) = active else {
        return Ok(());
    };
    let mut journal = read_optional::<Journal>(&install.journal(txn))?
        .context("active upgrade has no journal")?;
    ensure!(
        journal.txn == txn
            && journal.install.exe == install.exe
            && journal.install.root == install.root
            && journal.install.state == install.state,
        "recovery journal belongs to another installation"
    );
    if let Some(helper) = helper {
        ensure!(
            helper == install.artifact("recover", txn)
                && Some(digest_file(helper)?) == journal.old_image,
            "recovery helper does not match the journal"
        );
    } else {
        service::owned_binary(install)?;
    }
    if install.txn(txn).join("finished").try_exists()? {
        return clear_active(install, txn);
    }
    journal.recovery_required = false;
    journal.save()?;
    if matches!(journal.phase, Phase::Committed | Phase::RollbackCommitted)
        && journal.old_instance.is_some()
    {
        let live = match install.runtime()? {
            Some(runtime) => service::live(&runtime).await,
            None => false,
        };
        decided_image(&journal)?;
        if !live && let Some(daemon) = files::DaemonLock::acquire(&install.root)? {
            install.clear_discovery()?;
            drop(daemon);
            start_resident(&journal, false).await?;
        }
    }
    if let Err(error) = converge(&mut journal).await {
        record_failure(install, txn, &error)?;
        return Err(error);
    }
    service::cleanup_helper(install, journal.manager, txn).await;
    Ok(())
}

#[test]
fn interrupted_transactions_only_restore_before_the_commit_line() {
    for (phase, expected) in [
        (Phase::Prepared, Recovery::Abort),
        (Phase::Stopping, Recovery::Restore),
        (Phase::Swapping, Recovery::Restore),
        (Phase::Trial, Recovery::Restore),
        (Phase::RollingBack, Recovery::Restore),
        (Phase::Committed, Recovery::Finish),
        (Phase::RollbackCommitted, Recovery::Finish),
        (Phase::Aborted, Recovery::Finish),
    ] {
        assert_eq!(recovery(phase), expected, "{phase:?}");
    }
}

/// Local release fixtures for application subprocess tests. This adapter has no CLI or HTTP exposure.
#[cfg(feature = "upgrade-test-fixtures")]
#[doc(hidden)]
pub mod fixtures {
    use super::{
        Context, Install, Journal, Phase, Result, UpdateSelection, UpdateStatus, Uuid, apply_with,
        eligible, files, release,
    };

    pub const TARGET: &str = env!("OWLAGENT_TARGET");

    /// Record a committed hot decision, with the daemon stopped before publication.
    /// # Errors
    /// Returns an error if the fixture files cannot be written.
    pub fn interrupted_commit(
        install: &Install,
        home: &std::path::Path,
        previous: &owlagent_protocol::RuntimeFile,
    ) -> Result<Uuid> {
        let txn = Uuid::new_v4();
        files::private_dir(&install.txn(txn))?;
        Journal {
            txn,
            install: install.clone(),
            selection: UpdateSelection::default(),
            phase: Phase::Committed,
            manager: owlagent_protocol::Supervisor::Detached,
            target: Some("0.0.1".into()),
            old_image: None,
            candidate_image: Some(super::digest_file(&install.exe)?),
            backup: None,
            old_instance: Some(previous.instance_id.clone()),
            bind: Some(super::trial::bind_address(previous)?),
            fixed_port: previous.fixed_port,
            task_enabled: None,
            trial_open: true,
            error: None,
            recovery_required: true,
        }
        .save()?;
        let authority = home.join(owlagent_protocol::UPDATE_AUTHORITY_DIR);
        files::private_dir(&authority)?;
        super::write_json(
            &authority.join("active.json"),
            &owlagent_protocol::ActiveUpdate {
                txn: txn.to_string(),
                root: install.root.clone(),
                exe: install.exe.clone(),
            },
        )?;
        Ok(txn)
    }

    /// Exercise the actual helper transaction with a test-owned distribution origin and trust root.
    /// # Errors
    /// Returns the underlying release, filesystem, or daemon failure.
    pub async fn apply(
        install: Install,
        mirror: &str,
        github: &str,
        public_key: [u8; 32],
        tag: Option<String>,
    ) -> Result<UpdateStatus> {
        let txn = Uuid::new_v4();
        let manager = eligible(&install, install.live_runtime().await?.as_ref())?;
        files::private_dir(&install.updates())?;
        super::service::private_transaction(&install.txn(txn)).await?;
        let request = Journal {
            txn,
            install: install.clone(),
            selection: UpdateSelection {
                source: owlagent_protocol::UpdateSource::Auto,
                version: tag,
            },
            phase: Phase::Prepared,
            manager,
            target: None,
            old_image: None,
            candidate_image: None,
            backup: None,
            old_instance: None,
            bind: None,
            fixed_port: false,
            task_enabled: None,
            trial_open: false,
            error: None,
            recovery_required: false,
        };
        let distribution = release::Distribution::new(
            mirror,
            github,
            &format!("{github}api"),
            [("test".to_owned(), public_key)].into(),
        );
        apply_with(request, distribution).await?;
        install
            .journal_status(txn)?
            .context("missing transaction outcome")
    }
}

pub(crate) fn save_handoff(
    install: &Install,
    txn: Uuid,
    instance: &str,
    cut: &crate::http::SessionHandoff,
) -> Result<()> {
    ensure!(
        install.active()? == Some(txn),
        "planned stop has no active upgrade"
    );
    let journal: Journal = read_optional(&install.journal(txn))?.context("missing stop intent")?;
    ensure!(
        journal.phase == Phase::Stopping && journal.old_instance.as_deref() == Some(instance),
        "planned stop does not match the upgrade journal"
    );
    write_json(&install.txn(txn).join("sessions.json"), cut)
}

#[cfg(test)]
#[tokio::test]
async fn rollback_resumes_with_main_missing_between_windows_renames() {
    let temporary = tempfile::tempdir().unwrap();
    let base = temporary.path();
    let install = Install {
        root: base.join("data"),
        config: base.join("config.yaml"),
        state: base.join("state"),
        exe: base.join(if cfg!(windows) {
            "owlagent.exe"
        } else {
            "owlagent"
        }),
        key_file: None,
        remote: false,
    }
    .normalize()
    .unwrap();
    let txn = Uuid::new_v4();
    files::private_dir(&install.txn(txn)).unwrap();
    let old = install.artifact("old", txn);
    fs::write(&old, b"original release").unwrap();
    let digest = digest_file(&old).unwrap();
    let mut journal = Journal {
        txn,
        install: install.clone(),
        selection: UpdateSelection::default(),
        phase: Phase::Swapping,
        manager: Supervisor::Detached,
        target: Some("1.0.0".into()),
        old_image: Some(digest.clone()),
        candidate_image: Some("candidate".into()),
        backup: None,
        old_instance: None,
        bind: None,
        fixed_port: false,
        task_enabled: None,
        trial_open: false,
        error: None,
        recovery_required: false,
    };
    journal.save().unwrap();
    converge(&mut journal).await.unwrap();
    assert_eq!(journal.phase, Phase::RollbackCommitted);
    assert_eq!(digest_file(&install.exe).unwrap(), digest);
    assert!(!old.exists());
    converge(&mut journal).await.unwrap();
    assert_eq!(journal.phase, Phase::RollbackCommitted);
    assert!(journal.advance(Phase::RollingBack).is_err());
}

#[test]
fn sweep_retains_active_and_unadmitted_recovery_helpers() {
    let dir = tempfile::tempdir().unwrap();
    let install = Install {
        root: dir.path().join("data"),
        config: dir.path().join("config"),
        state: dir.path().join("state"),
        exe: dir.path().join("owlagent.exe"),
        key_file: None,
        remote: false,
    };
    let prepare = |finished| {
        let txn = Uuid::new_v4();
        let path = dir.path().join(format!(".owlagent.recover.{txn}.exe"));
        fs::write(&path, b"helper").unwrap();
        if finished {
            fs::create_dir_all(install.txn(txn)).unwrap();
            fs::write(install.txn(txn).join("finished"), b"true").unwrap();
        }
        (txn, path)
    };
    let (active, active_path) = prepare(true);
    let (_, completed) = prepare(true);
    let (_, queued) = prepare(false);
    let (_, abandoned) = prepare(false);
    OpenOptions::new()
        .write(true)
        .open(&abandoned)
        .unwrap()
        .set_modified(std::time::SystemTime::now() - Duration::from_secs(121))
        .unwrap();
    sweep_recovery_helpers(&install, Some(active));
    assert!(active_path.exists() && queued.exists());
    assert!(!completed.exists() && !abandoned.exists());
}
