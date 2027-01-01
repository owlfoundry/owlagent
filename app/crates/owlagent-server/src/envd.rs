//! Envd owns Session execution. The application owns the child, carrier and
//! durable acquisition CAS (including uncertain opening and reserved epochs).
pub(crate) mod devices;
mod http_access;
pub(crate) mod monitor;
mod sandbox;
mod shared;

use crate::{
    checkpoint::hash,
    config::{DeviceConfig, DeviceTransport},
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
    sync::{Arc, Mutex, Weak},
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    process::{Child, Command},
    sync::Mutex as AsyncMutex,
};
use tokio_util::sync::CancellationToken;

pub fn routes() -> Router<Shared> {
    devices::routes()
        .merge(monitor::routes())
        .route("/envd", get(status))
        .route("/envd/check", post(status))
        .route("/envd/sandbox/check", post(sandbox::check))
        .route("/envd/start", post(start))
        .route("/envd/stop", post(stop))
        .route("/envd/reinstall", post(reinstall))
        .route("/devices/ws", get(reverse))
}
struct Local {
    device: Device,
    child: Child,
}
#[derive(Default)]
pub struct LocalEnvdManager {
    local: AsyncMutex<Option<Local>>,
    installation: AsyncMutex<()>,
    remote: http_access::Registry,
    enrollment: devices::Enrollment,
    monitor: monitor::Monitor,
    #[cfg(test)]
    http_fixture: Mutex<Option<(String, String)>>,
    direct: Mutex<HashMap<(String, String), Weak<LocalEnvironmentSource>>>,
}
struct Carrier {
    id: uuid::Uuid,
    device: Device,
    config: DeviceConfig,
    stop: CancellationToken,
}

impl LocalEnvdManager {
    pub(crate) async fn counts(&self) -> (usize, usize) {
        let local = self.local.lock().await.is_some();
        let remote = self.remote.lock().unwrap().len();
        let mounts = self
            .direct
            .lock()
            .unwrap()
            .values()
            .filter(|source| source.strong_count() != 0)
            .count();
        (usize::from(local) + remote, mounts)
    }

    pub(crate) fn prune_direct(&self) {
        self.direct
            .lock()
            .unwrap()
            .retain(|_, source| source.strong_count() != 0);
    }

    pub(crate) fn browser_device(&self, app: &Shared, id: &str) -> Option<Device> {
        let cfg = app.config.borrow();
        let device = cfg.resolved.root.devices.get(id)?;
        (device.transport == DeviceTransport::ReverseWs)
            .then(|| self.online(id, device))
            .flatten()
    }

    fn online(&self, id: &str, config: &DeviceConfig) -> Option<Device> {
        self.online_carrier(id, config).map(|(_, device)| device)
    }

    fn online_carrier(&self, id: &str, config: &DeviceConfig) -> Option<(uuid::Uuid, Device)> {
        self.remote
            .lock()
            .unwrap()
            .get(id)
            .filter(|carrier| carrier.config == *config && !config.revoked())
            .map(|carrier| (carrier.id, carrier.device.clone()))
    }

    async fn device_access(
        &self,
        app: &Shared,
        id: &str,
        config: &DeviceConfig,
    ) -> Result<http_access::Access> {
        let (carrier, device) = self.device_carrier(app, id, config).await?;
        let http = matches!(config.transport, DeviceTransport::Http { .. })
            .then(|| http_access::Current::new(&self.remote, id, carrier));
        Ok(http_access::Access { device, http })
    }

    async fn mount_device(
        &self,
        app: &Shared,
        id: &str,
        config: &DeviceConfig,
    ) -> Result<http_access::Access> {
        let access = self.device_access(app, id, config).await?;
        if access.http.is_some() {
            // Bind the mount to the current incarnation before building its generation fence.
            access
                .describe()
                .await
                .map_err(|_| fail(Code::BAD_GATEWAY))?;
        }
        Ok(access)
    }

    async fn device_carrier(
        &self,
        app: &Shared,
        id: &str,
        config: &DeviceConfig,
    ) -> Result<(uuid::Uuid, Device)> {
        require(!config.revoked(), Code::FORBIDDEN)?;
        {
            let current = app.config.borrow();
            require(
                current.resolved.root.devices.get(id) == Some(config),
                Code::CONFLICT,
            )?;
            if let Some(carrier) = self.online_carrier(id, config) {
                return Ok(carrier);
            }
        }
        let DeviceTransport::Http { url } = &config.transport else {
            return Err(fail(Code::SERVICE_UNAVAILABLE));
        };
        let key = app
            .credentials
            .key(config.key_ref().context("device credential reference")?)
            .map_err(|_| fail(Code::SERVICE_UNAVAILABLE))?;
        let client = self
            .http_client(url, &key)
            .map_err(|_| fail(Code::BAD_GATEWAY))?;
        let device = register(client, id, config).await?;
        let current = app.config.borrow();
        require(
            current.resolved.root.devices.get(id) == Some(config),
            Code::CONFLICT,
        )?;
        Ok(self.install_http(id, config, device))
    }

    #[cfg(test)]
    pub(crate) fn use_http_fixture(&self, url: String, loopback: String) {
        *self.http_fixture.lock().unwrap() = Some((url, loopback));
    }

    #[allow(clippy::unused_self)] // The scoped fixture redirect is only compiled in tests.
    fn http_client(
        &self,
        url: &str,
        key: &str,
    ) -> Result<transport::Client, transport::TransportError> {
        #[cfg(test)]
        if let Some((expected, endpoint)) = self.http_fixture.lock().unwrap().as_ref()
            && expected == url
        {
            return transport::http::connect_with_access(
                endpoint,
                key,
                false,
                transport::Config::default(),
                owlagent::core::PrivateNetworkAccess::AllowLocal,
            );
        }
        transport::http::connect(url, key, false, transport::Config::default())
    }

    fn install_http(
        &self,
        id: &str,
        config: &DeviceConfig,
        device: Device,
    ) -> (uuid::Uuid, Device) {
        let mut online = self.remote.lock().unwrap();
        if let Some(carrier) = online.get(id).filter(|c| c.config == *config) {
            return (carrier.id, carrier.device.clone());
        }
        let carrier_id = uuid::Uuid::new_v4();
        online.insert(
            id.into(),
            Carrier {
                id: carrier_id,
                device: device.clone(),
                config: config.clone(),
                stop: CancellationToken::new(),
            },
        );
        (carrier_id, device)
    }

    async fn ensure_local(&self, app: &Shared) -> Result<Device> {
        self.local_device(app, false).await
    }

    async fn local_device(&self, app: &Shared, explicit_start: bool) -> Result<Device> {
        let mut slot = self.local.lock().await;
        if let Some(local) = slot.as_mut()
            && local.child.try_wait()?.is_none()
        {
            require(!explicit_start, Code::CONFLICT)?;
            return Ok(local.device.clone());
        }
        *slot = None;
        let local = launch_local(app).await?;
        let device = local.device.clone();
        *slot = Some(local);
        Ok(device)
    }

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
        direct.retain(|_, source| source.strong_count() != 0);
        for (index, root) in roots.iter().enumerate() {
            let root = crate::acp_scope::strip_windows_verbatim(root);
            let root = root.as_ref();
            let key = (profile.to_owned(), root.to_owned());
            let source = if let Some(cached) = direct.get(&key).and_then(Weak::upgrade) {
                cached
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
                direct.insert(key, Arc::downgrade(&source));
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
        app: &Shared,
        config: &crate::config::Config,
        t: &Thread,
        workspace_roots: Option<&[String]>,
    ) -> Result<Option<MountCatalog>> {
        let profile = t.config.environment_profile_id.as_str();
        let root = &config.resolved.root;
        if profile == "sandbox" {
            return Ok(Some(sandbox::mounts(app, root, t, workspace_roots).await?));
        }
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
            let default = t
                .config
                .default_mount_alias
                .as_deref()
                .or(project.default_environment.as_deref());
            if !project.remote_roots.is_empty() && aliases.len() > 1 && default.is_none() {
                return Err(crate::http::ApiError(
                    Code::UNPROCESSABLE_ENTITY,
                    Some("default_mount_required"),
                )
                .into());
            }
            let mut shared = HashMap::<String, Arc<dyn EnvironmentSource>>::new();
            for (index, remote) in project.remote_roots.iter().enumerate() {
                let alias = aliases[project.roots.len() + index].clone();
                let mut mount = self
                    .project_remote_entry(app, t, root, remote, alias)
                    .await?;
                let key = mount.binding.target.target.clone();
                mount.source = shared
                    .entry(key)
                    .or_insert_with(|| Arc::new(shared::Source::new(mount.source.clone())))
                    .clone();
                mounts.push(mount);
            }
            return Ok(Some(MountCatalog::new(
                mounts,
                default.or_else(|| aliases.first().map(String::as_str)),
            )?));
        }
        let (device, settings, desktop) = if profile == "envd" {
            (
                self.local
                    .lock()
                    .await
                    .as_ref()
                    .map(|l| http_access::Access {
                        device: l.device.clone(),
                        http: None,
                    }),
                root.envd.as_ref().map(|config| &config.mount),
                app.share_computer && root.envd.as_ref().is_some_and(|e| e.computer_use),
            )
        } else {
            let settings = root
                .devices
                .get(profile)
                .ok_or_else(|| fail(Code::CONFLICT))?;
            let device = self.mount_device(app, profile, settings).await?;
            (Some(device), Some(&settings.mount), settings.full_control)
        };
        let device = device.ok_or_else(|| fail(Code::SERVICE_UNAVAILABLE))?;
        let settings = settings.ok_or_else(|| fail(Code::CONFLICT))?;
        Ok(Some(MountCatalog::new(
            [Self::remote_entry(
                app.db.clone(),
                &t.thread_id,
                device,
                settings,
                "workspace".into(),
                desktop,
            )?],
            Some("workspace"),
        )?))
    }
    fn project_device<'a>(
        root: &'a crate::config::RootConfig,
        remote: &crate::config::ProjectRemoteRoot,
    ) -> Result<(&'a str, &'a DeviceConfig)> {
        let (profile, settings) = root
            .devices
            .get_key_value(&remote.device_id)
            .or_else(|| {
                root.devices
                    .iter()
                    .find(|(_, d)| d.device_id.as_ref() == Some(&remote.device_id))
            })
            .ok_or_else(|| fail(Code::CONFLICT))?;
        Ok((profile, settings))
    }

    pub(crate) fn project_device_online(
        &self,
        root: &crate::config::RootConfig,
        remote: &crate::config::ProjectRemoteRoot,
    ) -> bool {
        Self::project_device(root, remote)
            .is_ok_and(|(id, config)| self.online(id, config).is_some())
    }

    pub(crate) async fn project_remote_entry(
        &self,
        app: &Shared,
        thread: &Thread,
        root: &crate::config::RootConfig,
        remote: &crate::config::ProjectRemoteRoot,
        alias: String,
    ) -> Result<EnvironmentMount> {
        let (id, config) = Self::project_device(root, remote)?;
        let device = self.mount_device(app, id, config).await?;
        let mut entry = Self::remote_entry(
            app.db.clone(),
            &thread.thread_id,
            device,
            &config.mount,
            alias,
            config.full_control,
        )?;
        entry.working_directory = Some(remote.working_directory.clone());
        if let Some(ceiling) = &remote.ceiling {
            entry.ceiling.retain(|action| ceiling.contains(action));
        }
        Ok(entry)
    }

    pub(crate) fn host_desktop_allowed(app: &Shared) -> bool {
        app.share_computer
            && app
                .config
                .borrow()
                .resolved
                .root
                .envd
                .as_ref()
                .is_some_and(|config| config.computer_use)
    }

    async fn desktop_device(
        &self,
        app: &Shared,
        target: &str,
    ) -> Result<(http_access::Access, crate::config::DeviceMountConfig)> {
        let snapshot = app.config.borrow().resolved.clone();
        Ok(if target == "host-desktop" {
            require(Self::host_desktop_allowed(app), Code::FORBIDDEN)?;
            let config = snapshot
                .root
                .envd
                .as_ref()
                .ok_or_else(|| fail(Code::FORBIDDEN))?;
            (
                http_access::Access {
                    device: self.local_device(app, false).await?,
                    http: None,
                },
                config.mount.clone(),
            )
        } else {
            let config = snapshot
                .root
                .devices
                .get(target)
                .ok_or_else(|| fail(Code::NOT_FOUND))?;
            require(config.full_control && !config.revoked(), Code::FORBIDDEN)?;
            (
                self.mount_device(app, target, config).await?,
                config.mount.clone(),
            )
        })
    }

    pub(crate) async fn desktop_targets(&self, app: &Shared, target: &str) -> Result<Value> {
        let (access, settings) = self.desktop_device(app, target).await?;
        let check = sandbox::check_policy(&settings.configuration);
        let session = access
            .device
            .acquire(
                &SessionPolicy {
                    configuration: settings.configuration,
                    path_style: settings
                        .path_style
                        .map_or("", |style| style.as_str())
                        .into(),
                    required_methods: vec!["computer.describe".into()],
                    check,
                },
                Recovery {
                    state: Acquisition::Vacant,
                    close: Cleanup::Close,
                    store: Arc::new(sandbox::ProbeState::default()),
                },
                owlagent::envd_client::session::Acquire::Ordinary,
                None,
            )
            .await
            .inspect_err(|error| access.failed(error))?;
        let targets = session
            .call("computer.describe", json!({}))
            .await
            .map_err(owlagent::envd_client::session::SessionError::from)
            .inspect_err(|error| access.failed(error));
        session
            .close()
            .await
            .inspect_err(|error| access.failed(error))?;
        Ok(targets?)
    }

    pub(crate) async fn desktop_mount(
        &self,
        app: &Shared,
        thread: &str,
        target: &str,
        alias: String,
    ) -> Result<EnvironmentMount> {
        let (device, settings) = self.desktop_device(app, target).await?;
        let mut entry = Self::remote_entry(app.db.clone(), thread, device, &settings, alias, true)?;
        entry.ceiling.retain(|action| {
            Action::COMPUTER.contains(action) || Action::ACCESSIBILITY.contains(action)
        });
        Ok(entry)
    }

    fn remote_entry(
        db: Db,
        thread: &str,
        access: http_access::Access,
        settings: &crate::config::DeviceMountConfig,
        alias: String,
        desktop: bool,
    ) -> Result<EnvironmentMount> {
        let http_access::Access { device, http } = access;
        let policy = SessionPolicy {
            configuration: settings.configuration.clone(),
            path_style: settings
                .path_style
                .map_or("", |style| style.as_str())
                .into(),
            required_methods: vec![],
            check: sandbox::check_policy(&settings.configuration),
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
        let digest = hash(&serde_json::to_vec(&(
            &policy.configuration,
            &policy.path_style,
        ))?);
        let key = hash(&serde_json::to_vec(&(thread, &target.target, &digest))?);
        let binding = Arc::new(Binding {
            db,
            key,
            digest,
            thread: thread.to_owned(),
            identity: device.identity().clone(),
        });
        let mut descriptor = EnvironmentDescriptor {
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
        if desktop {
            descriptor.actions.extend(
                [Action::COMPUTER, Action::ACCESSIBILITY]
                    .into_iter()
                    .flatten(),
            );
        }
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
        let source: Arc<dyn EnvironmentSource> = if let Some(http) = http {
            Arc::new(http_access::Source(source, http))
        } else {
            Arc::new(source)
        };
        Ok(mount(source, alias))
    }
}

fn evict_failed_http(registry: &Mutex<HashMap<String, Carrier>>, id: &str, attempted: uuid::Uuid) {
    let mut remote = registry.lock().unwrap();
    if remote.get(id).is_some_and(|carrier| {
        carrier.id == attempted && matches!(carrier.config.transport, DeviceTransport::Http { .. })
    }) {
        remote.remove(id);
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
    digest: String,
    thread: String,
    identity: DeviceIdentity,
}

struct Selected {
    binding: Arc<Binding>,
    version: u64,
}

impl Binding {
    async fn access(self: Arc<Self>, device: Device, key: Option<String>) -> Result<EnvdAccess> {
        let generation = self.identity.generation.to_string();
        let recovery_key = hash(format!("{}:{generation}", self.key).as_bytes());
        require(
            key.as_ref().is_none_or(|k| k == &recovery_key),
            Code::CONFLICT,
        )?;
        let exact = key.is_some();
        let binding = self.clone();
        let (version, state) = self.db.write(move |tx| {
            let stored = tx.query_row("SELECT device_generation,selection_version,environment_state_json FROM envd_sessions WHERE binding_key=?", [&binding.key], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, u64>(1)?, row.get::<_, Option<String>>(2)?))
            }).optional()?;
            if let Some((prior, version, raw)) = stored {
                if prior == generation {
                    return Ok((version, raw.map(|s| serde_json::from_str(&s)).transpose()?.unwrap_or(Acquisition::Vacant)));
                }
                require(!exact, Code::CONFLICT)?;
                tx.execute("UPDATE envd_sessions SET device_generation=?,selection_version=selection_version+1,eip_session_id='',eip_owner_epoch=0,environment_state_json=NULL,status='detached',updated_at=? WHERE binding_key=?", params![generation, now()?, binding.key])?;
                return Ok((version.checked_add(1).context("Envd selection version exhausted")?, Acquisition::Vacant));
            }
            require(!exact, Code::CONFLICT)?;
            tx.execute("INSERT INTO envd_sessions(binding_key,thread_id,device_id,device_generation,config_digest,eip_session_id,eip_owner_epoch,status,updated_at) VALUES(?,?,?,?,?,'',0,'detached',?)", params![binding.key,binding.thread,binding.identity.id,generation,binding.digest,now()?])?;
            Ok((1, Acquisition::Vacant))
        }).await?;
        Ok(EnvdAccess {
            device,
            recovery: Recovery {
                state,
                close: Cleanup::Detach,
                store: Arc::new(Selected {
                    binding: self,
                    version,
                }),
            },
            previous_owner: None,
            references: Arc::new(move |e| {
                Ok(EnvdReferences {
                    effect_session: hash(
                        format!("{recovery_key}:{}", e.descriptor()["session_id"]).as_bytes(),
                    ),
                    recovery_key: Some(recovery_key.clone()),
                })
            }),
        })
    }
}
impl AcquisitionStore for Selected {
    fn compare_exchange(&self, previous: Acquisition, next: Acquisition) -> BoxFuture<'_, bool> {
        Box::pin(async move {
            let key = self.binding.key.clone();
            let version = self.version;
            self.binding.db.write(move |tx| {
                let state = tx.query_row(
                    "SELECT environment_state_json FROM envd_sessions WHERE binding_key=? AND selection_version=?",
                    params![key, version], |r| r.get::<_, Option<String>>(0),
                ).optional()?;
                let Some(raw) = state else { return Ok(false); };
                if raw.map(|s| serde_json::from_str(&s)).transpose()?.unwrap_or(Acquisition::Vacant) != previous {
                    return Ok(false);
                }
                let (sid, epoch, status) = match &next {
                    Acquisition::Bound(e) => (e.descriptor()["session_id"].as_str().context("session")?, e.owner_epoch().get(), "active"),
                    Acquisition::Opening { .. } => ("", 0, "detached"),
                    _ => ("", 0, "retired"),
                };
                tx.execute("UPDATE envd_sessions SET eip_session_id=?,eip_owner_epoch=?,environment_state_json=?,status=?,updated_at=? WHERE binding_key=? AND selection_version=?",
                    params![sid,epoch,serde_json::to_string(&next)?,status,now()?,key,version])?;
                Ok(true)
            }).await.unwrap_or(false)
        })
    }
}
async fn status(State(app): State<Shared>) -> ApiResult<Json<owlagent_protocol::EnvdStatus>> {
    use crate::upgrade::envd::{REQUIRED_ENVD_VERSION, path};
    use owlagent_protocol::{EnvdBinarySource, EnvdStatus};
    let device_id = {
        let mut local = app.envd.local.lock().await;
        if let Some(l) = local.as_mut()
            && l.child.try_wait().context("envd")?.is_some()
        {
            *local = None;
        }
        local.as_ref().map(|l| l.device.identity().id.clone())
    };
    let configured = app
        .config
        .borrow()
        .resolved
        .root
        .envd
        .as_ref()
        .and_then(|e| e.binary.clone());
    let explicit = configured.is_some();
    let managed = path(&app.root);
    let installed = tokio::task::spawn_blocking(move || {
        configured.as_deref().map_or_else(
            || managed.symlink_metadata().is_ok_and(|m| m.is_file()),
            |binary| {
                std::path::Path::new(binary).is_file() || crate::acp::executable(binary).is_some()
            },
        )
    })
    .await
    .map_err(anyhow::Error::from)?;
    let mut remote = app
        .envd
        .remote
        .lock()
        .unwrap()
        .keys()
        .cloned()
        .collect::<Vec<_>>();
    remote.sort();
    Ok(Json(EnvdStatus {
        running: device_id.is_some(),
        device_id,
        remote,
        installed,
        installed_version: (installed && !explicit).then(|| REQUIRED_ENVD_VERSION.to_owned()),
        required_version: REQUIRED_ENVD_VERSION.to_owned(),
        binary_source: if explicit {
            EnvdBinarySource::Configured
        } else {
            EnvdBinarySource::Managed
        },
    }))
}
async fn start(State(app): State<Shared>) -> ApiResult<Json<owlagent_protocol::EnvdStatus>> {
    app.envd.local_device(&app, true).await?;
    status(State(app)).await
}

async fn launch_local(app: &Shared) -> Result<Local> {
    let configuration = app.config.borrow().resolved.clone();
    let envd = configuration.root.envd.as_ref();
    let managed = crate::upgrade::envd::path(&app.root);
    let configured = envd.and_then(|e| e.binary.as_deref());
    let binary = configured.map_or(managed.as_path(), std::path::Path::new);
    if configured.is_none() {
        require(binary.is_file(), Code::SERVICE_UNAVAILABLE)?;
    }
    let runtime_dir = app.root.join("runtimes/envd/local");
    crate::files::private_dir(&runtime_dir).context("envd runtime directory")?;
    let mut cmd = Command::new(binary);
    let computer = app.share_computer && envd.is_some_and(|e| e.computer_use);
    let selected = sandbox::launch_configuration(&runtime_dir, computer)?;
    cmd.env_clear()
        .env("A13N_ENVD_TRANSPORT", "stdio")
        .env("A13N_ENVD_RUNTIME_DIR", runtime_dir)
        .env("A13N_ENVD_CONFIG_JSON", serde_json::to_string(&selected)?);
    #[cfg(windows)]
    if let Some(root) = std::env::var_os("SystemRoot") {
        cmd.env("SystemRoot", root);
    }
    if computer {
        for key in ["DISPLAY", "XAUTHORITY", "XDG_RUNTIME_DIR", "HOME"] {
            if let Some(value) = std::env::var_os(key) {
                cmd.env(key, value);
            }
        }
    }
    if let Some(args) = envd.and_then(|e| e.args.as_ref()) {
        cmd.args(args);
    } else {
        cmd.arg("daemon");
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
    let initialized = tokio::select! {
        ()=app.stop.cancelled()=>None,
        d=tokio::time::timeout(Duration::from_secs(5), Device::register(client,Capabilities::all()))=>d.ok().and_then(Result::ok),
    };
    let Some(device) = initialized else {
        let _ = child.kill().await;
        return Err(fail(Code::BAD_GATEWAY));
    };
    Ok(Local { device, child })
}
async fn reinstall(
    State(app): State<Shared>,
) -> ApiResult<Json<owlagent_protocol::EnvdInstallation>> {
    use crate::upgrade::envd::{Distribution, REQUIRED_ENVD_VERSION, TARGET};
    let explicit = || {
        app.config
            .borrow()
            .resolved
            .root
            .envd
            .as_ref()
            .is_some_and(|e| e.binary.is_some())
    };
    let managed = || require(!explicit(), Code::CONFLICT);
    managed()?;
    let _flight = app
        .envd
        .installation
        .try_lock()
        .map_err(|_| fail(Code::CONFLICT))?;
    let candidate = Distribution::production()?
        .prepare(&app.root)
        .await
        .map_err(|error| {
            eprintln!("owlagent: envd installation failed: {error:#}");
            fail(Code::BAD_GATEWAY)
        })?;
    let local = app.envd.local.lock().await;
    require(local.is_none(), Code::CONFLICT)?;
    managed()?;
    candidate.publish()?;
    Ok(Json(owlagent_protocol::EnvdInstallation {
        version: REQUIRED_ENVD_VERSION.into(),
        target: TARGET.into(),
    }))
}

async fn stop(State(app): State<Shared>) -> Code {
    app.envd.shutdown().await;
    Code::NO_CONTENT
}

fn device_identity(app: &Shared, request: &Request) -> ApiResult<(String, DeviceConfig, String)> {
    require(request.uri().query().is_none(), Code::BAD_REQUEST)?;
    let digest = hash(devices::bearer(request.headers())?.as_bytes());
    let configuration = app.config.borrow();
    let mut candidates = configuration
        .resolved
        .root
        .devices
        .iter()
        .filter(|(_, device)| devices::auth_matches(app, device, &digest));
    let (name, device) = candidates.next().ok_or_else(|| fail(Code::UNAUTHORIZED))?;
    require(candidates.next().is_none(), Code::CONFLICT)?;
    Ok((name.clone(), device.clone(), digest))
}

async fn register(client: transport::Client, id: &str, config: &DeviceConfig) -> Result<Device> {
    let expected = config.device_id.as_deref().unwrap_or(id);
    let host = Capabilities::all();
    let device = if let Some(generation) = config.generation {
        Device::initialize(
            client,
            DeviceIdentity {
                id: expected.to_owned(),
                generation,
            },
            host,
        )
        .await
    } else {
        Device::register(client, host).await
    }
    .map_err(|_| fail(Code::BAD_GATEWAY))?;
    require(
        config.matches_identity(id, device.identity()),
        Code::CONFLICT,
    )?;
    Ok(device)
}

// Hyper owns the HTTP parser and any read-ahead. Feed its exact upgrade headers
// to the SDK handshake, then splice the upgraded byte stream, not a second WS codec.
async fn reverse(State(app): State<Shared>, request: Request) -> ApiResult<Response> {
    let (name, config, digest) = device_identity(&app, &request)?;
    let tunnel = request
        .headers()
        .get(header::SEC_WEBSOCKET_PROTOCOL)
        .is_some_and(|value| value == "a13n.cdp.v1");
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
    if tunnel {
        let device = app
            .envd
            .online(&name, &config)
            .ok_or_else(|| fail(Code::SERVICE_UNAVAILABLE))?;
        let browser = device.browser().map_err(|_| fail(Code::FORBIDDEN))?;
        let checking = app.tasks.spawn(async move { browser.accept(sdk).await });
        let accept = upgrade_accept(&mut bridge).await?;
        checking
            .await
            .context("browser tunnel acceptance")?
            .map_err(|_| fail(Code::UNAUTHORIZED))?;
        let upgrade = hyper::upgrade::on(request);
        let stop = app.stop.clone();
        app.tasks.spawn(async move {
            if let Ok(upgraded) = upgrade.await {
                let mut io = hyper_util::rt::TokioIo::new(upgraded);
                tokio::select! { _ = tokio::io::copy_bidirectional(&mut bridge,&mut io) => (), () = stop.cancelled() => () }
            }
        });
        return Ok(switching(&accept, "a13n.cdp.v1"));
    }
    let auth = request.headers()[header::AUTHORIZATION].clone();
    let client = ws::accept(
        sdk,
        transport::Config::default(),
        Duration::from_secs(5),
        |h| h == auth,
    )
    .await
    .map_err(|_| fail(Code::BAD_REQUEST))?;
    let accept = upgrade_accept(&mut bridge).await?;
    let upgrade = hyper::upgrade::on(request);
    let state = app.clone();
    app.tasks.spawn(async move {
        let Ok(upgraded) = upgrade.await else { return };
        let mut io = hyper_util::rt::TokioIo::new(upgraded);
        let pump = tokio::io::copy_bidirectional(&mut bridge, &mut io);
        tokio::pin!(pump);
        let initialized = tokio::select! {
            result = tokio::time::timeout(Duration::from_secs(5), register(client, &name, &config)) => result,
            _ = &mut pump => return,
            () = state.stop.cancelled() => return,
        };
        let Ok(Ok(device)) = initialized else { return };
        let config = tokio::select! {
            result = devices::resolve_pairing_mount(&state, &name, config, &device) => match result {
                Ok(config) => config,
                Err(_) => return,
            },
            _ = &mut pump => return,
            () = state.stop.cancelled() => return,
        };
        let stop = state.stop.child_token();
        let carrier_id = uuid::Uuid::new_v4();
        let mut configs = state.config.clone();
        let is_current = |cfg: &crate::config::Config| {
            cfg.resolved.root.devices.get(&name).is_some_and(|selected| {
                *selected == config && devices::auth_matches(&state, selected, &digest)
            })
        };
        {
            // Keep the configuration fence through publication. All code holding
            // both guards takes the configuration read guard first.
            let current = configs.borrow_and_update();
            if !is_current(&current) { return; }
            let mut remote = state.envd.remote.lock().unwrap();
            if let Some(old) = remote.insert(name.clone(), Carrier { id: carrier_id, device, config: config.clone(), stop: stop.clone() }) {
                old.stop.cancel();
            }
        }
        state.hub.invalidate("device", &name);
        tokio::select! {
            _ = &mut pump => (),
            () = stop.cancelled() => (),
            _ = configs.wait_for(|cfg| !is_current(cfg)) => (),
        }
        let mut remote = state.envd.remote.lock().unwrap();
        if remote.get(&name).is_some_and(|carrier| carrier.id == carrier_id) {
            remote.remove(&name);
            state.hub.invalidate("device", &name);
        }
    });
    Ok(switching(&accept, "eip.v1"))
}

async fn upgrade_accept(bridge: &mut tokio::io::DuplexStream) -> ApiResult<String> {
    let reply = tokio::time::timeout(Duration::from_secs(5), async {
        let mut reply = vec![];
        while !reply.ends_with(b"\r\n\r\n") && reply.len() < 4096 {
            reply.push(bridge.read_u8().await?);
        }
        Ok::<_, std::io::Error>(reply)
    })
    .await
    .map_err(|_| fail(Code::GATEWAY_TIMEOUT))?
    .context("upgrade reply")?;
    let headers = std::str::from_utf8(&reply).context("upgrade header")?;
    require(headers.starts_with("HTTP/1.1 101 "), Code::UNAUTHORIZED)?;
    headers
        .lines()
        .filter_map(|line| line.split_once(':'))
        .find(|(key, _)| key.eq_ignore_ascii_case("sec-websocket-accept"))
        .map(|(_, value)| value.trim().to_owned())
        .ok_or_else(|| fail(Code::BAD_REQUEST).into())
}

fn switching(accept: &str, protocol: &str) -> Response {
    (
        Code::SWITCHING_PROTOCOLS,
        [
            (header::UPGRADE, "websocket"),
            (header::CONNECTION, "Upgrade"),
            (header::SEC_WEBSOCKET_ACCEPT, accept),
            (header::SEC_WEBSOCKET_PROTOCOL, protocol),
        ],
    )
        .into_response()
}

#[test]
fn default_workspace_exposes_the_native_shell_action() -> Result<()> {
    let manager = LocalEnvdManager::default();
    let dir = tempfile::tempdir()?;
    let path = dir.path().canonicalize()?;
    let roots = [path.to_str().context("test path")?.into()];
    let mounts = manager.direct_mount_entries("default", &roots)?;
    assert!(
        mounts[0]
            .source
            .descriptor()
            .actions
            .contains(&Action::Shell)
    );
    assert!(Arc::ptr_eq(
        &mounts[0].source,
        &manager.direct_mount_entries("default", &roots)?[0].source
    ));
    for n in 0..256 {
        let _ = manager.direct_mount_entries(&n.to_string(), &roots)?;
    }
    assert!(manager.direct.lock().unwrap().len() <= 2);
    drop(mounts);
    manager.prune_direct();
    assert!(manager.direct.lock().unwrap().is_empty());
    Ok(())
}
