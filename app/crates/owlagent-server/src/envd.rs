//! Envd owns Session execution. The application owns the child, carrier and
//! durable acquisition CAS (including uncertain opening and reserved epochs).
use crate::{
    checkpoint::hash,
    db::Db,
    http::{ApiResult, Shared, fail, require},
    now,
};
use anyhow::{Context, Result};
use axum::{
    Json, Router,
    extract::{Request, State},
    http::{StatusCode as Code, header},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use owlagent::{
    BoxFuture, EnvironmentBinding, EnvironmentMount, EnvironmentSource, FilesystemScope,
    LocalEnvironmentSource, MountCatalog,
    envd_client::{
        inventory::Capabilities,
        session::{
            Acquisition, AcquisitionStore, Cleanup, Device, DeviceIdentity, Recovery, SessionPolicy,
        },
        transport::{self, stdio, ws},
    },
    harness::{
        environment::{
            Action, EnvironmentDescriptor, EnvironmentError, PathStyle, TargetEvidence,
            direct_local::NativeShell,
            envd::{EnvdAccess, EnvdConfig, EnvdEnvironmentSource, EnvdReferences},
        },
        run::EgressPolicy,
    },
};
use owlagent_protocol::Thread;
use rusqlite::{OptionalExtension, params};
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    process::Stdio,
    sync::{Arc, Mutex},
    time::Duration,
};
use subtle::ConstantTimeEq;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    process::{Child, Command},
    sync::Mutex as AsyncMutex,
};

pub fn routes() -> Router<Shared> {
    Router::new()
        .route("/envd", get(status))
        .route("/envd/check", post(status))
        .route("/envd/start", post(start))
        .route("/envd/stop", post(stop))
        .route("/devices/ws", get(reverse))
}
struct Local {
    device: Device,
    child: Child,
}
#[derive(Default)]
pub struct LocalEnvdManager {
    local: AsyncMutex<Option<Local>>,
    remote: Mutex<HashMap<String, (String, Device)>>,
    direct: Mutex<HashMap<String, Arc<LocalEnvironmentSource>>>,
}
impl LocalEnvdManager {
    pub async fn shutdown(&self) {
        if let Some(mut l) = self.local.lock().await.take() {
            drop(l.device);
            if tokio::time::timeout(Duration::from_secs(2), l.child.wait())
                .await
                .is_err()
            {
                let _ = l.child.kill().await;
            }
        }
    }
    fn direct_mounts(&self, profile: &str, roots: &[String]) -> Result<Option<MountCatalog>> {
        let mounts = self.direct_mount_entries(profile, roots)?;
        if mounts.is_empty() {
            return Ok(None);
        }
        Ok(Some(MountCatalog::new(mounts, Some("workspace"))?))
    }
    pub(crate) fn direct_mount_entries(
        &self,
        profile: &str,
        roots: &[String],
    ) -> Result<Vec<EnvironmentMount>> {
        let mut mounts = vec![];
        let mut direct = self.direct.lock().unwrap();
        for (index, root) in roots.iter().enumerate() {
            let root = crate::acp_scope::strip_windows_verbatim(root);
            let root = root.as_ref();
            let key = format!("{profile}:{root}");
            let source = if let Some(cached) = direct.get(&key) {
                cached.clone()
            } else {
                #[cfg(windows)]
                let shell = NativeShell {
                    executable: std::env::var_os("ComSpec").context("ComSpec")?.into(),
                    argv: vec!["/C".into()],
                };
                #[cfg(not(windows))]
                let shell = NativeShell {
                    executable: "/bin/sh".into(),
                    argv: vec!["-c".into()],
                };
                let source = LocalEnvironmentSource::new(root, root, Some(shell))?;
                let source = if profile == "local" {
                    source.with_filesystem_scope(FilesystemScope::Host)
                } else {
                    source
                };
                let source = Arc::new(source);
                direct.insert(key, source.clone());
                source
            };
            let alias = if index == 0 {
                "workspace".into()
            } else {
                format!("workspace_{index}")
            };
            mounts.push(mount(source, alias));
        }
        Ok(mounts)
    }
    pub async fn mounts(
        &self,
        db: Db,
        config: &crate::config::Config,
        t: &Thread,
        workspace_roots: Option<&[String]>,
    ) -> Result<Option<MountCatalog>> {
        let profile = t.config.environment_profile_id.as_str();
        let root = &config.resolved.root;
        if matches!(profile, "local" | "default") {
            if let Some(roots) = workspace_roots.or_else(|| {
                (!t.config.workspace_roots.is_empty())
                    .then_some(t.config.workspace_roots.as_slice())
            }) {
                return self.direct_mounts(profile, roots);
            }
            let Some(id) = &t.project_id else {
                return Ok(None);
            };
            let project = root.projects.get(id).ok_or_else(|| fail(Code::CONFLICT))?;
            let mut mounts = self.direct_mount_entries(profile, &project.roots)?;
            let aliases = project.mount_aliases();
            for (index, remote) in project.remote_roots.iter().enumerate() {
                let alias = aliases[project.roots.len() + index].clone();
                mounts.push(self.project_remote_entry(db.clone(), t, root, remote, alias)?);
            }
            return Ok(Some(MountCatalog::new(
                mounts,
                project
                    .default_environment
                    .as_deref()
                    .or_else(|| aliases.first().map(String::as_str)),
            )?));
        }
        let (device, settings) = if profile == "envd" {
            (
                self.local.lock().await.as_ref().map(|l| l.device.clone()),
                root.envd.as_ref().map(|config| &config.mount),
            )
        } else {
            let settings = root
                .devices
                .get(profile)
                .ok_or_else(|| fail(Code::CONFLICT))?;
            let remote = self.remote.lock().unwrap();
            let device = remote.get(profile).map(|(_, device)| device.clone());
            if let Some(device) = &device {
                let actual = device.identity();
                require(
                    settings.device_id.as_deref().unwrap_or(profile) == actual.id
                        && settings.generation == actual.generation,
                    Code::CONFLICT,
                )?;
            }
            (device, Some(&settings.mount))
        };
        let device = device.ok_or_else(|| fail(Code::SERVICE_UNAVAILABLE))?;
        let settings = settings.ok_or_else(|| fail(Code::CONFLICT))?;
        Ok(Some(MountCatalog::new(
            [Self::remote_entry(
                db,
                t,
                device,
                settings,
                "workspace".into(),
            )?],
            Some("workspace"),
        )?))
    }
    fn project_device<'a>(
        &self,
        root: &'a crate::config::RootConfig,
        remote: &crate::config::ProjectRemoteRoot,
    ) -> Result<(Device, &'a crate::config::DeviceMountConfig)> {
        let (profile, settings) = root
            .devices
            .get_key_value(&remote.device_id)
            .or_else(|| {
                root.devices
                    .iter()
                    .find(|(_, d)| d.device_id.as_ref() == Some(&remote.device_id))
            })
            .ok_or_else(|| fail(Code::CONFLICT))?;
        let device = self
            .remote
            .lock()
            .unwrap()
            .get(profile)
            .map(|(_, d)| d.clone())
            .ok_or_else(|| fail(Code::SERVICE_UNAVAILABLE))?;
        require(
            device.identity().id == settings.device_id.as_ref().unwrap_or(profile).as_str()
                && device.identity().generation == settings.generation,
            Code::CONFLICT,
        )?;
        Ok((device, &settings.mount))
    }

    pub(crate) fn project_device_online(
        &self,
        root: &crate::config::RootConfig,
        remote: &crate::config::ProjectRemoteRoot,
    ) -> bool {
        self.project_device(root, remote).is_ok()
    }

    pub(crate) fn project_remote_entry(
        &self,
        db: Db,
        thread: &Thread,
        root: &crate::config::RootConfig,
        remote: &crate::config::ProjectRemoteRoot,
        alias: String,
    ) -> Result<EnvironmentMount> {
        let (device, config) = self.project_device(root, remote)?;
        let mut entry = Self::remote_entry(db, thread, device, config, alias)?;
        entry.working_directory = Some(remote.working_directory.clone());
        Ok(entry)
    }

    fn remote_entry(
        db: Db,
        t: &Thread,
        device: Device,
        settings: &crate::config::DeviceMountConfig,
        alias: String,
    ) -> Result<EnvironmentMount> {
        let profile = &t.config.environment_profile_id;
        let policy = SessionPolicy {
            configuration: settings.configuration.clone(),
            path_style: settings
                .path_style
                .map_or("", |style| style.as_str())
                .into(),
            required_methods: vec![],
            check: Arc::new(|_| true),
        };
        let root = &settings.root;
        let style = if policy.path_style == "windows" {
            PathStyle::Windows
        } else {
            PathStyle::Posix
        };
        let target = TargetEvidence {
            namespace: "envd".into(),
            target: device.identity().id.clone(),
            generation: device.identity().generation.to_string(),
        };
        let key = hash(&serde_json::to_vec(&(
            &t.thread_id,
            profile,
            &alias,
            settings,
            &target.target,
            &target.generation,
        ))?);
        let binding = Arc::new(Binding {
            db,
            key,
            thread: t.thread_id.clone(),
            identity: device.identity().clone(),
        });
        let descriptor = EnvironmentDescriptor {
            target,
            style,
            root: root.clone(),
            cwd: String::new(),
            actions: [
                Action::Read,
                Action::List,
                Action::Stat,
                Action::Write,
                Action::Patch,
                Action::Search,
                Action::Stream,
                Action::Shell,
                Action::Wait,
                Action::Kill,
                Action::Inspect,
                Action::Release,
            ]
            .into(),
            shell_egress: EgressPolicy::Unrestricted,
            hard_deadline: false,
        };
        let config = EnvdConfig {
            descriptor,
            policy,
            shell_profile: settings.shell_profile.clone(),
        };
        let source = EnvdEnvironmentSource::new(
            config,
            Arc::new(move |key, _| {
                let binding = binding.clone();
                let device = device.clone();
                Box::pin(async move {
                    binding
                        .access(device, key)
                        .await
                        .map_err(|_| EnvironmentError::State)
                })
            }),
        )?;
        Ok(mount(Arc::new(source), alias))
    }
}
fn mount(source: Arc<dyn EnvironmentSource>, alias: String) -> EnvironmentMount {
    let d = source.descriptor();
    let target = d.target.clone();
    let actions = d.actions.clone();
    EnvironmentMount {
        alias,
        source,
        working_directory: None,
        ceiling: d.actions,
        binding: EnvironmentBinding {
            target: d.target,
            configuration_revision: "app-v1".into(),
            authority_revision: "owner-v1".into(),
            authority: Arc::new(move |request| {
                request.target == &target && actions.contains(&request.action)
            }),
        },
    }
}
struct Binding {
    db: Db,
    key: String,
    thread: String,
    identity: DeviceIdentity,
}
impl Binding {
    async fn access(self: Arc<Self>, device: Device, key: Option<String>) -> Result<EnvdAccess> {
        require(key.as_ref().is_none_or(|k| k == &self.key), Code::CONFLICT)?;
        let binding = self.key.clone();
        let state = self
            .db
            .read(move |c| {
                let raw: Option<String> = c
                    .query_row(
                        "SELECT environment_state_json
                         FROM envd_sessions
                         WHERE binding_key=?",
                        [binding],
                        |r| r.get(0),
                    )
                    .optional()?;
                Ok(raw
                    .map(|s| serde_json::from_str(&s))
                    .transpose()?
                    .unwrap_or(Acquisition::Vacant))
            })
            .await?;
        let k = self.key.clone();
        Ok(EnvdAccess {
            device,
            recovery: Recovery {
                state,
                close: Cleanup::Detach,
                store: self,
            },
            previous_owner: None,
            references: Arc::new(move |e| {
                Ok(EnvdReferences {
                    effect_session: hash(
                        format!("{k}:{}", e.descriptor()["session_id"]).as_bytes(),
                    ),
                    recovery_key: Some(k.clone()),
                })
            }),
        })
    }
}
impl AcquisitionStore for Binding {
    fn compare_exchange(&self, previous: Acquisition, next: Acquisition) -> BoxFuture<'_, bool> {
        Box::pin(async move {
            let key = self.key.clone();
            let thread = self.thread.clone();
            let device = self.identity.clone();
            self.db
                .write(move |tx| {
                    let raw: Option<String> = tx
                        .query_row(
                            "SELECT environment_state_json
                             FROM envd_sessions
                             WHERE binding_key=?",
                            [&key],
                            |r| r.get(0),
                        )
                        .optional()?;
                    if raw
                        .map(|s| serde_json::from_str(&s))
                        .transpose()?
                        .unwrap_or(Acquisition::Vacant)
                        != previous
                    {
                        return Ok(false);
                    }
                    let (sid, epoch, status) = match &next {
                        Acquisition::Bound(e) => (
                            e.descriptor()["session_id"].as_str().context("session")?,
                            e.owner_epoch().get(),
                            "active",
                        ),
                        Acquisition::Opening { .. } => ("", 0, "detached"),
                        _ => ("", 0, "retired"),
                    };
                    tx.execute(
                        "INSERT OR REPLACE INTO envd_sessions(binding_key,thread_id,device_id,device_generation,
                         eip_session_id,eip_owner_epoch,environment_state_json,status,updated_at) VALUES(?,?,?,?,?,?,?,?,?)",
                        params![
                            key,
                            thread,
                            device.id,
                            device.generation.to_string(),
                            sid,
                            epoch,
                            serde_json::to_string(&next)?,
                            status,
                            now()?
                        ],
                    )?;
                    Ok(true)
                })
                .await
                .unwrap_or(false)
        })
    }
}
async fn status(State(app): State<Shared>) -> ApiResult<Json<Value>> {
    let mut local = app.envd.local.lock().await;
    if let Some(l) = local.as_mut()
        && l.child.try_wait().context("envd")?.is_some()
    {
        *local = None;
    }
    let mut remote = app
        .envd
        .remote
        .lock()
        .unwrap()
        .keys()
        .cloned()
        .collect::<Vec<_>>();
    remote.sort();
    Ok(Json(
        json!({"running":local.is_some(),"device_id":local.as_ref().map(|l|&l.device.identity().id),"remote":remote}),
    ))
}
async fn start(State(app): State<Shared>) -> ApiResult<Json<Value>> {
    let mut slot = app.envd.local.lock().await;
    require(slot.is_none(), Code::CONFLICT)?;
    let configuration = app.config.borrow().resolved.clone();
    let envd = configuration
        .root
        .envd
        .as_ref()
        .ok_or_else(|| fail(Code::BAD_REQUEST))?;
    let mut cmd = Command::new(&envd.binary);
    cmd.env_clear();
    #[cfg(windows)]
    if let Some(root) = std::env::var_os("SystemRoot") {
        cmd.env("SystemRoot", root);
    }
    if let Some(args) = &envd.args {
        cmd.args(args);
    } else {
        cmd.arg("stdio");
    }
    let mut child = cmd
        .kill_on_drop(true)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .context("envd")?;
    let client = stdio::bind(
        child.stdout.take().context("stdout")?,
        child.stdin.take().context("stdin")?,
        transport::Config::default(),
    )
    .context("envd transport")?;
    let initialized = tokio::select! {()=app.stop.cancelled()=>None,d=Device::register(client,Capabilities::all())=>d.ok()};
    let Some(device) = initialized else {
        let _ = child.kill().await;
        return Err(fail(Code::BAD_GATEWAY).into());
    };
    *slot = Some(Local { device, child });
    drop(slot);
    status(State(app)).await
}
async fn stop(State(app): State<Shared>) -> Code {
    app.envd.shutdown().await;
    Code::NO_CONTENT
}

fn device_identity(app: &Shared, request: &Request) -> ApiResult<(String, DeviceIdentity)> {
    require(
        request.uri().query().is_none() && !request.headers().contains_key(header::COOKIE),
        Code::BAD_REQUEST,
    )?;
    let value = request
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|h| h.to_str().ok())
        .and_then(|s| s.strip_prefix("Bearer "))
        .ok_or_else(|| fail(Code::UNAUTHORIZED))?;
    let configuration = app.config.borrow();
    let mut selected = None;
    for (name, device) in &configuration.resolved.root.devices {
        if let Ok(key) = app.credentials.key(&device.credential_ref)
            && bool::from(
                hash(key.as_bytes())
                    .as_bytes()
                    .ct_eq(hash(value.as_bytes()).as_bytes()),
            )
        {
            require(selected.is_none(), Code::CONFLICT)?;
            selected = Some((
                name.clone(),
                DeviceIdentity {
                    id: device.device_id.clone().unwrap_or_else(|| name.clone()),
                    generation: device.generation,
                },
            ));
        }
    }
    Ok(selected.ok_or_else(|| fail(Code::UNAUTHORIZED))?)
}

// Hyper owns the HTTP parser and any read-ahead. Feed its exact upgrade headers
// to the SDK handshake, then splice the upgraded byte stream, not a second WS codec.
async fn reverse(State(app): State<Shared>, request: Request) -> ApiResult<Response> {
    let (name, expected) = device_identity(&app, &request)?;
    let mut bytes = b"GET /api/v1/devices/ws HTTP/1.1\r\n".to_vec();
    for (k, v) in request.headers() {
        bytes.extend_from_slice(k.as_str().as_bytes());
        bytes.extend_from_slice(b": ");
        bytes.extend_from_slice(v.as_bytes());
        bytes.extend_from_slice(b"\r\n");
    }
    bytes.extend_from_slice(b"\r\n");
    require(bytes.len() < 16384, Code::BAD_REQUEST)?;
    let (mut bridge, sdk) = tokio::io::duplex(65536);
    bridge.write_all(&bytes).await.context("upgrade")?;
    let auth = request.headers()[header::AUTHORIZATION].clone();
    let client = ws::accept(
        sdk,
        transport::Config::default(),
        Duration::from_secs(5),
        |h| h == auth,
    )
    .await
    .map_err(|_| fail(Code::BAD_REQUEST))?;
    let mut reply = vec![];
    while !reply.ends_with(b"\r\n\r\n") {
        reply.push(bridge.read_u8().await.context("upgrade")?);
    }
    let accept = std::str::from_utf8(&reply)
        .context("header")?
        .lines()
        .filter_map(|l| l.split_once(':'))
        .find(|(k, _)| k.eq_ignore_ascii_case("sec-websocket-accept"))
        .context("accept")?
        .1
        .trim()
        .to_owned();
    let upgrade = hyper::upgrade::on(request);
    let state = app.clone();
    app.tasks.spawn(async move {
        let Ok(upgraded) = upgrade.await else { return };
        let mut io = hyper_util::rt::TokioIo::new(upgraded);
        let pump = tokio::io::copy_bidirectional(&mut bridge, &mut io);
        tokio::pin!(pump);
        let device = tokio::select! {
            result = Device::initialize(client, expected, Capabilities::all()) => result,
            _ = &mut pump => return,
            () = state.stop.cancelled() => return,
        };
        if let Ok(device) = device {
            let token = crate::threads::new_id("carrier");
            state
                .envd
                .remote
                .lock()
                .unwrap()
                .insert(name.clone(), (token.clone(), device));
            state.hub.invalidate("device", &name);
            tokio::select! {
                _ = &mut pump => (),
                () = state.stop.cancelled() => (),
            }
            let mut remote = state.envd.remote.lock().unwrap();
            if remote.get(&name).is_some_and(|(id, _)| id == &token) {
                remote.remove(&name);
                state.hub.invalidate("device", &name);
            }
        }
    });
    Ok((
        Code::SWITCHING_PROTOCOLS,
        [
            (header::UPGRADE, "websocket"),
            (header::CONNECTION, "Upgrade"),
            (header::SEC_WEBSOCKET_ACCEPT, &accept),
            (header::SEC_WEBSOCKET_PROTOCOL, "eip.v1"),
        ],
    )
        .into_response())
}

#[test]
fn default_workspace_exposes_the_native_shell_action() -> Result<()> {
    let manager = LocalEnvdManager::default();
    let dir = tempfile::tempdir()?;
    let path = dir.path().canonicalize()?;
    assert!(
        manager
            .direct_mounts("default", &[path.to_str().context("test path")?.into()])?
            .is_some()
    );
    let sources = manager.direct.lock().unwrap();
    assert!(
        sources
            .values()
            .all(|source| source.descriptor().actions.contains(&Action::Shell))
    );
    Ok(())
}
