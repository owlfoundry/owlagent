use super::{
    Changed, Install, Journal, Phase, TIMEOUT, read_optional, storage, wait_file, write_json,
};
use crate::{Options, service};
use anyhow::{Context, Result, bail, ensure};
use axum::{
    Router,
    extract::State,
    http::{HeaderMap, StatusCode, header},
    routing::post,
};
use owlagent_protocol::{RuntimeFile, Supervisor};
use serde::{Deserialize, Serialize};
use std::{
    fs::{File, OpenOptions},
    net::SocketAddr,
    sync::{Arc, Mutex},
};
use subtle::ConstantTimeEq as _;
use tokio::{net::TcpListener, process::Command};
use uuid::Uuid;

#[derive(Serialize, Deserialize)]
struct Ready {
    addr: SocketAddr,
    trial_token: String,
}

pub(crate) fn bind_address(runtime: &RuntimeFile) -> Result<SocketAddr> {
    let url: reqwest::Url = runtime.url.parse()?;
    let addr = SocketAddr::new(
        match url.host() {
            Some(url::Host::Ipv4(ip)) => ip.into(),
            Some(url::Host::Ipv6(ip)) => ip.into(),
            _ => bail!("expected numeric loopback bind address"),
        },
        url.port().context("daemon discovery has no port")?,
    );
    ensure!(
        url.scheme() == "http" && addr.ip().is_loopback(),
        "only local HTTP daemons can be upgraded"
    );
    Ok(addr)
}

pub(super) async fn wait_ready(journal: &Journal) -> Result<()> {
    let ready: Ready = wait_file(
        &journal.install.txn(journal.txn).join("trial_ready.json"),
        TIMEOUT,
    )
    .await?;
    ensure!(
        ready.addr.ip().is_loopback() && ready.addr.port() != 0,
        "invalid trial listener address"
    );
    if journal.fixed_port {
        ensure!(
            journal.bind == Some(ready.addr),
            "trial did not retain the fixed port"
        );
    }
    let response = service::local_http()?
        .post(format!("http://{}/_update_ready", ready.addr))
        .bearer_auth(&ready.trial_token)
        .send()
        .await?;
    ensure!(
        response.status() == StatusCode::NO_CONTENT,
        "candidate failed the readiness probe"
    );
    Ok(())
}

pub(crate) struct Boot {
    _image: File,
    update_lock: Option<File>,
    root_lock: Option<File>,
    journal: Option<Journal>,
}

impl Boot {
    // Hold shared admission locks until daemon.lock has been acquired. A trial instead
    // enters through the helper's active journal while the helper holds exclusive locks.
    pub async fn enter(
        install: &Install,
        manager: Option<Supervisor>,
        trial: Option<Uuid>,
        oneshot: bool,
    ) -> Result<Self> {
        if let Some(id) = install.active()? {
            let journal = read_optional::<Journal>(&install.journal(id))?
                .context("active update has no journal")?;
            ensure!(
                journal.install.root == install.root
                    && journal.install.exe == install.exe
                    && journal.install.state == install.state,
                "active update belongs to another installation"
            );
            ensure!(
                install.update_lock().is_err(),
                "interrupted update; run owlagent update --recover"
            );
            let expected = if oneshot {
                Supervisor::Detached
            } else {
                journal.manager
            };
            ensure!(
                manager == Some(expected),
                "upgrade startup requires the owning supervisor"
            );
            match journal.phase {
                Phase::Trial => {
                    ensure!(
                        oneshot == journal.old_instance.is_none(),
                        "incorrect probation mode"
                    );
                    if expected == Supervisor::Detached {
                        ensure!(trial == Some(id), "upgrade in progress");
                    } else {
                        ensure!(
                            service::owns_live_instance(install, expected, std::process::id())
                                .await?,
                            "not started by the registered supervisor"
                        );
                    }
                }
                Phase::Committed | Phase::RollbackCommitted => {
                    ensure!(
                        !oneshot && trial.is_none() && journal.old_instance.is_some(),
                        "update must leave this daemon stopped"
                    );
                    if expected != Supervisor::Detached {
                        ensure!(
                            service::owns_live_instance(install, expected, std::process::id())
                                .await?,
                            "not started by the registered supervisor"
                        );
                    }
                }
                _ => bail!("upgrade in progress"),
            }
            let image = install.image_lock(true)?;
            return Ok(Self {
                _image: image,
                update_lock: None,
                root_lock: None,
                journal: Some(journal),
            });
        }
        ensure!(
            trial.is_none() && !oneshot,
            "no active trial for this daemon"
        );
        crate::files::private_dir(&install.state)?;
        let lock = install.update_lock_with(true)?;
        let root = install.root_lock_with(true)?;
        ensure!(install.active()?.is_none(), "upgrade in progress");
        if let Some(registration) = install.registration()? {
            ensure!(
                manager == Some(registration.manager),
                "use owlagent service start for this registered daemon"
            );
            if registration.manager != Supervisor::Detached {
                ensure!(
                    service::owns_live_instance(install, registration.manager, std::process::id())
                        .await?,
                    "not started by the registered supervisor"
                );
            }
        } else {
            ensure!(
                matches!(
                    manager,
                    None | Some(Supervisor::Detached | Supervisor::SystemdSystem)
                ),
                "supervisor has no matching service registration"
            );
        }
        Ok(Self {
            _image: install.image_lock(true)?,
            update_lock: Some(lock),
            root_lock: Some(root),
            journal: None,
        })
    }

    pub fn fixed_port(&self, original: bool) -> bool {
        self.journal
            .as_ref()
            .map_or(original, |journal| journal.fixed_port)
    }

    pub fn admit(&mut self) {
        self.root_lock = None;
        self.update_lock = None;
    }

    pub fn take_handoff(&self) -> Result<Option<crate::http::SessionHandoff>> {
        let Some(journal) = &self.journal else {
            return Ok(None);
        };
        let path = journal.install.txn(journal.txn).join("sessions.json");
        let handoff: Option<crate::http::SessionHandoff> = read_optional(&path)?;
        if handoff.is_some() {
            super::remove_if_exists(&path)?;
        }
        Ok(handoff.filter(|handoff| handoff.age().is_some()))
    }

    pub async fn listener(
        &self,
        options: &mut Options,
        oneshot: bool,
    ) -> Result<Option<TcpListener>> {
        let Some(journal) = &self.journal else {
            return Ok(None);
        };
        let txn = journal.install.txn(journal.txn);
        let persisted: Journal = read_optional(&journal.install.journal(journal.txn))?
            .context("trial not authorized")?;
        ensure!(
            journal.install.active()? == Some(journal.txn) && persisted.phase == journal.phase,
            "upgrade admission was revoked before opening storage"
        );
        if let Some(bind) = journal.bind {
            options.bind = bind;
        }
        if journal.phase != Phase::Trial {
            super::decided_image(&persisted)?;
            return Ok(Some(bind_listener(options.bind, journal.fixed_port).await?));
        }
        ensure!(
            persisted.candidate_image == journal.candidate_image,
            "trial image changed before database admission"
        );
        ensure!(
            Some(super::digest_file(&journal.install.exe)?) == journal.candidate_image,
            "trial image digest mismatch"
        );
        OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(txn.join("trial-claimed"))?;
        let root = options.root.clone();
        tokio::task::spawn_blocking(move || storage::probation_db(&root)).await??;
        let mut command = Command::new(&options.worker.program);
        command
            .args(&options.worker.args)
            .arg("--self-test")
            .kill_on_drop(true);
        let outcome = tokio::time::timeout(TIMEOUT, command.status()).await??;
        ensure!(
            outcome.success(),
            "candidate CodeAct self-test failed: {outcome}"
        );
        if oneshot {
            write_json(&txn.join("oneshot-passed"), &true)?;
            return Ok(None);
        }
        let listener = bind_listener(options.bind, journal.fixed_port).await?;
        let mut changed = Changed::new(&txn)?;
        let token = crate::secret()?;
        write_json(
            &txn.join("trial_ready.json"),
            &Ready {
                addr: listener.local_addr()?,
                trial_token: token.clone(),
            },
        )?;
        let router = Router::new()
            .route("/_update_ready", post(probe))
            .fallback(|| async { StatusCode::SERVICE_UNAVAILABLE })
            .with_state(Arc::new(Mutex::new(Some(token))));
        // Borrow the real listener so the process can open the business router on the
        // same socket after the durable decision, without a second bind or port race.
        let accept = async {
            let mut connections = tokio::task::JoinSet::new();
            loop {
                tokio::select! {
                    Some(_) = connections.join_next() => (),
                    res = listener.accept() => {
                        let (socket, _) = res?;
                        let router = router.clone();
                        connections.spawn(async move {
                            let io = hyper_util::rt::TokioIo::new(socket);
                            let service = hyper_util::service::TowerToHyperService::new(router);
                            let _ = hyper::server::conn::http1::Builder::new().serve_connection(io, service).await;
                        });
                    }
                }
            }
            #[allow(unreachable_code)]
            Ok::<(), anyhow::Error>(())
        };
        tokio::select! {
            result = changed.until(TIMEOUT, || {
                let state: Journal = read_optional(&journal.install.journal(journal.txn))?.context("trial journal vanished")?;
                match state.phase {
                    Phase::Trial => Ok(None), Phase::Committed => { super::sync_dir(&txn)?; Ok(Some(())) }, _ => bail!("trial was revoked"),
                }
            }) => result?,
            result = accept => result?,
        }
        Ok(Some(listener))
    }
}

type ProbeState = Arc<Mutex<Option<String>>>;

async fn probe(State(token): State<ProbeState>, headers: HeaderMap) -> StatusCode {
    let mut expected = token.lock().expect("probe token mutex");
    let provided = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "));
    if provided
        .zip(expected.as_ref())
        .is_some_and(|(given, expected)| bool::from(given.as_bytes().ct_eq(expected.as_bytes())))
    {
        expected.take();
        StatusCode::NO_CONTENT
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    }
}

async fn bind_listener(addr: SocketAddr, fixed_port: bool) -> std::io::Result<TcpListener> {
    match TcpListener::bind(addr).await {
        Err(error) if !fixed_port && error.kind() == std::io::ErrorKind::AddrInUse => {
            TcpListener::bind(SocketAddr::new(addr.ip(), 0)).await
        }
        result => result,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{fs, path::Path};

    fn installation(dir: &Path) -> Install {
        let exe = dir.join(if cfg!(windows) {
            "owlagent.exe"
        } else {
            "owlagent"
        });
        fs::write(&exe, b"test installation").unwrap();
        Install {
            root: dir.join("data"),
            config: dir.join("owlagent.yaml"),
            state: dir.join("state"),
            exe,
            key_file: None,
            remote: false,
        }
        .normalize()
        .unwrap()
    }

    #[tokio::test]
    async fn normal_boots_at_different_roots_can_hold_admission_locks_together() {
        let dir = tempfile::tempdir().unwrap();
        let install = installation(dir.path());
        let other = Install {
            root: install.root.with_file_name("other-data"),
            ..install.clone()
        };
        // Keep the first Boot unadmitted while entering the second; no timing race.
        let mut first = Boot::enter(&install, None, None, false).await.unwrap();
        let mut second = Boot::enter(&other, None, None, false).await.unwrap();
        assert!(install.root_lock().is_err());
        assert!(other.root_lock().is_err());
        first.admit();
        assert!(install.update_lock().is_err());
        second.admit();
        assert!(install.update_lock().is_ok());
    }

    #[tokio::test]
    async fn exclusive_update_lock_blocks_normal_boot_before_active_record_exists() {
        let dir = tempfile::tempdir().unwrap();
        let install = installation(dir.path());
        let writer = install.update_lock().unwrap();
        let error = Boot::enter(&install, None, None, false)
            .await
            .err()
            .expect("exclusive update lock must block boot");
        let message = error.to_string();
        assert!(message.starts_with("lock unavailable:"), "{message}");
        assert!(message.ends_with("update.lock"), "{message}");
        drop(writer);
        assert!(Boot::enter(&install, None, None, false).await.is_ok());
    }
}
