//! Authenticated discovery and single-flight local daemon bootstrap.
use anyhow::{Context, Result, bail, ensure};
use owlagent_protocol::{BindMode, CreateThread, RuntimeFile, Shutdown, Status, Thread, VERSION};
use reqwest::{Client as Http, Method, RequestBuilder, Url, redirect::Policy};
use std::{
    fs::{self, File, OpenOptions},
    io,
    path::{Path, PathBuf},
    time::Duration,
};
use tokio::time::{Instant, sleep};

pub struct Local {
    pub config: PathBuf,
    pub root: PathBuf,
    pub executable: PathBuf,
    pub key_file: Option<PathBuf>,
}

mod api;
mod realtime;
pub use realtime::RealtimeSession;

#[derive(Clone)]
pub struct Client {
    http: Http,
    target: tokio::sync::watch::Sender<Endpoint>,
    runtime: Option<PathBuf>,
    /// Status sampled at attachment, also the identity fence for shutdown.
    pub status: Status,
}
#[derive(Clone)]
struct Endpoint {
    url: String,
    key: String,
}

fn http() -> Result<Http> {
    Ok(Http::builder()
        .no_proxy()
        .redirect(Policy::none())
        .http1_only()
        .timeout(Duration::from_secs(30))
        .build()?)
}

fn request(http: &Http, url: &str, key: &str, method: Method, path: &str) -> RequestBuilder {
    let req = http.request(method, format!("{url}/api/v1/{path}"));
    authorize(req, url, key)
}

fn authorize(req: RequestBuilder, url: &str, key: &str) -> RequestBuilder {
    if key.is_empty() {
        req.header("Origin", url).header("X-OwlAgent-Csrf", "1")
    } else {
        req.bearer_auth(key)
    }
}

// A binary version difference is advisory. Only a protocol mismatch requires action.
fn needs_restart(status: &Status, remote: bool) -> Result<bool> {
    if status.protocol_version == VERSION {
        return Ok(false);
    }
    ensure!(
        !remote && status.bind_mode == BindMode::Local,
        "protocol_version_mismatch: operator restart required"
    );
    ensure!(
        status.active_runs == 0,
        "protocol_version_mismatch: {} active runs; use owlagent daemon restart when idle",
        status.active_runs
    );
    Ok(true)
}

impl Client {
    /// # Errors
    /// Fails on invalid URLs, authorization failure or incompatible protocol versions.
    pub async fn remote(url: &str, key: String) -> Result<Self> {
        let parsed = Url::parse(url)?;
        ensure!(
            matches!(parsed.scheme(), "http" | "https")
                && parsed.origin().ascii_serialization() == url.trim_end_matches('/'),
            "expected a remote HTTP(S) origin"
        );
        let client = Self::connect(parsed.origin().ascii_serialization(), key).await?;
        needs_restart(&client.status, true)?;
        Ok(client)
    }

    async fn connect(url: String, key: String) -> Result<Self> {
        let http = http()?;
        let status = request(&http, &url, &key, Method::GET, "status")
            .timeout(Duration::from_secs(2))
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        Ok(Self {
            http,
            target: tokio::sync::watch::Sender::new(Endpoint { url, key }),
            runtime: None,
            status,
        })
    }

    fn request(&self, method: Method, path: &str) -> RequestBuilder {
        let target = self.target.borrow();
        request(&self.http, &target.url, &target.key, method, path)
    }

    /// # Errors
    /// Returns the request failure; a lost acknowledgement is not retried.
    pub async fn stop(&self) -> Result<()> {
        self.request_shutdown(false).await
    }

    async fn request_shutdown(&self, planned_restart: bool) -> Result<()> {
        self.request(Method::POST, "daemon/shutdown")
            .json(&Shutdown {
                expected_instance_id: self.status.instance_id.clone(),
                planned_restart,
            })
            .send()
            .await?
            .error_for_status()?;
        Ok(())
    }

    /// # Errors
    /// Returns the transport or response error.
    pub async fn threads(&self) -> Result<Vec<Thread>> {
        let mut threads = Vec::<Thread>::new();
        loop {
            let before = threads.last().map(|t| t.thread_id.as_str());
            let page: Vec<Thread> = self
                .request(Method::GET, "threads")
                .query(&[("before", before)])
                .query(&[("limit", 200)])
                .send()
                .await?
                .error_for_status()?
                .json()
                .await?;
            let last = page.len() < 200;
            threads.extend(page);
            if last {
                return Ok(threads);
            }
        }
    }

    /// # Errors
    /// Returns the request failure without repeating an uncertain creation.
    pub async fn create(&self, input: &CreateThread) -> Result<Thread> {
        Ok(self
            .request(Method::POST, "threads")
            .json(input)
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?)
    }
}

fn discovery(path: &Path) -> Result<Option<RuntimeFile>> {
    let metadata = match path.symlink_metadata() {
        Ok(m) => m,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    ensure!(metadata.is_file(), "invalid discovery file");
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        ensure!(
            metadata.uid() == nix::unistd::Uid::effective().as_raw()
                && metadata.mode() & 0o777 == 0o600,
            "unsafe discovery permissions"
        );
    }
    let file: RuntimeFile = serde_json::from_slice(&fs::read(path)?)?;
    ensure!(file.schema_version == 1, "unknown discovery schema");
    Ok(Some(file))
}

struct Flight(File);
impl Drop for Flight {
    fn drop(&mut self) {
        let _ = self.0.unlock();
    }
}

async fn lock(file: &Path, until: Instant) -> Result<Flight> {
    let handle = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(file)?;
    loop {
        match handle.try_lock() {
            Ok(()) => return Ok(Flight(handle)),
            Err(fs::TryLockError::WouldBlock) => {
                ensure!(Instant::now() < until, "daemon lock timeout");
                sleep(Duration::from_millis(20)).await;
            }
            Err(fs::TryLockError::Error(e)) => return Err(e.into()),
        }
    }
}

impl Client {
    async fn probe(path: &Path) -> Result<Option<Self>> {
        let Some(file) = discovery(path)? else {
            return Ok(None);
        };
        let mut client = match Self::connect(file.url, file.api_key).await {
            Ok(c) => c,
            Err(e)
                if e.downcast_ref::<reqwest::Error>()
                    .is_some_and(reqwest::Error::is_connect) =>
            {
                return Ok(None);
            }
            Err(e) => return Err(e),
        };
        if file.instance_id != client.status.instance_id {
            return Ok(None);
        }
        ensure!(
            client.status.bind_mode == file.bind_mode
                && client.status.protocol_version == file.protocol_version
                && client.status.binary_version == file.binary_version,
            "inconsistent discovery response"
        );
        client.runtime = Some(path.to_owned());
        Ok(Some(client))
    }
}
impl Local {
    async fn probe(&self) -> Result<Option<Client>> {
        Client::probe(&self.root.join("runtime.json")).await
    }

    fn spawn(&self) -> Result<()> {
        #[cfg(not(windows))]
        use std::process::{Command, Stdio};
        #[cfg(windows)]
        use windows_spawn::{Command, CreationFlags, SpawnOptions, Stdio};

        let mut command = Command::new(&self.executable);
        command
            .args(["server", "--daemon-child", "--config"])
            .arg(&self.config)
            .arg("--data-root")
            .arg(&self.root)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        if let Some(file) = &self.key_file {
            command.arg("--api-key-file").arg(file);
        }
        #[cfg(windows)]
        {
            // Limit inheritance to the three NUL handles. Redirecting stdio alone
            // lets the daemon keep the CLI's original pipe writers open past exit.
            let flags = CreationFlags::NO_WINDOW | CreationFlags::NEW_PROCESS_GROUP;
            command.spawn_with(SpawnOptions::new().creation_flags(flags))?;
        }
        #[cfg(not(windows))]
        {
            let mut child = command.spawn()?;
            std::thread::spawn(move || {
                let _ = child.wait();
            });
        }
        Ok(())
    }

    /// # Errors
    /// Fails closed on discovery, identity or protocol errors, or an unresponsive launch.
    pub async fn attach(&self, spawn: bool) -> Result<Client> {
        let until = Instant::now() + Duration::from_secs(5);
        if let Some(c) = self.probe().await?
            && !needs_restart(&c.status, false)?
        {
            return Ok(c);
        }
        if !spawn {
            bail!("no compatible local daemon")
        }
        let mut dir = fs::DirBuilder::new();
        dir.recursive(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            dir.mode(0o700);
        }
        dir.create(&self.root)?;
        let _flight = lock(&self.root.join("spawn.lock"), until).await?;
        if let Some(c) = self.probe().await? {
            if !needs_restart(&c.status, false)? {
                return Ok(c);
            }
            self.shutdown(&c, true).await?;
        }
        self.spawn()?;
        let mut pause = 10;
        while Instant::now() < until {
            sleep(Duration::from_millis(pause)).await;
            pause = (pause * 2).min(100);
            if let Some(c) = self.probe().await? {
                ensure!(
                    c.status.protocol_version == VERSION,
                    "protocol_version_mismatch"
                );
                return Ok(c);
            }
        }
        bail!("daemon did not become ready in 5s")
    }

    /// # Errors
    /// Refuses a stale instance or a daemon that has not released its ownership lock.
    pub async fn stop(&self, client: &Client) -> Result<()> {
        self.shutdown(client, false).await
    }

    /// Shut down the idle daemon and mark the next boot as a planned restart.
    ///
    /// # Errors
    /// Returns an error when the instance rejects shutdown or retains its lock.
    pub async fn prepare_restart(&self, client: &Client) -> Result<()> {
        self.shutdown(client, true).await
    }

    async fn shutdown(&self, client: &Client, restart: bool) -> Result<()> {
        client.request_shutdown(restart).await?;
        let _stopped = lock(
            &self.root.join("daemon.lock"),
            Instant::now() + Duration::from_secs(5),
        )
        .await
        .context("waiting for daemon shutdown")?;
        Ok(())
    }
}

#[test]
fn only_idle_local_daemons_may_restart_on_protocol_skew() {
    let mut status = Status {
        protocol_version: VERSION,
        binary_version: "other".into(),
        bind_mode: BindMode::Local,
        active_runs: 0,
        config_generation: None,
        instance_id: "one".into(),
    };
    assert!(!needs_restart(&status, true).unwrap());
    status.protocol_version += 1;
    assert!(needs_restart(&status, false).unwrap());
    assert!(needs_restart(&status, true).is_err());
    status.active_runs = 1;
    assert!(needs_restart(&status, false).is_err());
    status.active_runs = 0;
    status.bind_mode = BindMode::Server;
    assert!(needs_restart(&status, false).is_err());
}
