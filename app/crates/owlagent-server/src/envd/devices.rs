//! Device enrollment is independent of owner sessions and never persists a bearer.
use super::{
    ApiResult, AsyncMutex, Code, Context, Duration, HashMap, Json, Mutex, Request, Router, Shared,
    State, Value, fail, get, hash, header, json, post, require,
};
use crate::config::{self, DeviceAuth, DeviceConfig, DeviceMountConfig, DeviceTransport};
use axum::{
    extract::{DefaultBodyLimit, Path, Query},
    http::HeaderMap,
};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;
use tokio::time::{Instant, timeout, timeout_at};

const PAIR_TTL: Duration = Duration::from_secs(600);
const PROBE_LIMIT: Duration = Duration::from_secs(5);

#[derive(Default)]
pub(super) struct Enrollment {
    pending: Mutex<HashMap<String, Pending>>,
    mutation: AsyncMutex<()>,
}

struct Pending {
    name: String,
    digest: String,
    code: String,
    created: Instant,
}

pub(super) fn routes() -> Router<Shared> {
    Router::new()
        .route(
            "/envd/pair",
            get(pending).post(pair).layer(DefaultBodyLimit::max(4096)),
        )
        .route("/envd/pair/{id}/approve", post(approve))
        .route("/devices", get(list))
        .route("/devices/{id}/ls", get(directory))
        .route("/devices/{id}/revoke", post(revoke))
}

pub(crate) fn compatibility() -> Router<Shared> {
    Router::new().route(
        "/api/envd/pair",
        post(pair_compat).layer(DefaultBodyLimit::max(4096)),
    )
}

// The pinned upstream CLI uses `status`; the versioned OwlAgent API uses `state`.
async fn pair_compat(state: State<Shared>, request: Request) -> ApiResult<Json<Value>> {
    let Json(mut result) = pair(state, request).await?;
    if let Some(fields) = result.as_object_mut()
        && let Some(state) = fields.remove("state")
    {
        fields.insert("status".into(), state);
    }
    Ok(Json(result))
}

pub(super) fn bearer(headers: &HeaderMap) -> ApiResult<&str> {
    require(
        !headers.contains_key(header::COOKIE) && !headers.contains_key(header::ORIGIN),
        Code::BAD_REQUEST,
    )?;
    let mut values = headers.get_all(header::AUTHORIZATION).iter();
    let key = values
        .next()
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .ok_or_else(|| fail(Code::UNAUTHORIZED))?;
    require(
        values.next().is_none() && !key.is_empty(),
        Code::BAD_REQUEST,
    )?;
    Ok(key)
}

pub(super) fn auth_matches(app: &Shared, config: &DeviceConfig, digest: &str) -> bool {
    if config.revoked() || config.transport != DeviceTransport::ReverseWs {
        return false;
    }
    if let Some(DeviceAuth::Paired {
        credential_sha256, ..
    }) = &config.auth
    {
        return digest_matches(credential_sha256, digest);
    }
    config
        .key_ref()
        .and_then(|id| app.credentials.key(id).ok())
        .is_some_and(|key| digest_matches(&hash(key.as_bytes()), digest))
}

fn digest_matches(left: &str, right: &str) -> bool {
    bool::from(left.as_bytes().ct_eq(right.as_bytes()))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Pair {
    device_id: String,
    name: String,
}

fn verification_code(digest: &[u8; 32], device_id: &str) -> String {
    let mut hash = Sha256::new();
    hash.update(digest);
    hash.update(device_id.as_bytes());
    let result = hash.finalize();
    let number = u32::from_be_bytes([result[0], result[1], result[2], result[3]]);
    format!("{:06}", number % 1_000_000)
}

async fn pair(State(app): State<Shared>, request: Request) -> ApiResult<Json<Value>> {
    require(request.uri().query().is_none(), Code::BAD_REQUEST)?;
    let key = bearer(request.headers())?;
    require(config::valid_sha256(key), Code::UNAUTHORIZED)?;
    let digest: [u8; 32] = Sha256::digest(key.as_bytes()).into();
    let stored = digest
        .iter()
        .fold(String::with_capacity(64), |mut hex, byte| {
            use std::fmt::Write as _;
            let _ = write!(hex, "{byte:02x}");
            hex
        });
    let Json(input) =
        <Json<Pair> as axum::extract::FromRequest<Shared>>::from_request(request, &app)
            .await
            .map_err(|rejected| fail(rejected.status()))?;
    require(
        config::valid_id(&input.device_id)
            && !matches!(
                input.device_id.as_str(),
                "default" | "local" | "envd" | "sandbox" | "host" | "desktop"
            )
            && !input.name.trim().is_empty()
            && input.name.len() <= 256
            && !input.name.chars().any(char::is_control),
        Code::BAD_REQUEST,
    )?;
    let cfg = app.config.borrow();
    for (id, device) in &cfg.resolved.root.devices {
        if let Some(DeviceAuth::Paired {
            credential_sha256,
            revoked,
        }) = &device.auth
            && digest_matches(&stored, credential_sha256)
        {
            require(
                !revoked && device.device_id.as_ref() == Some(&input.device_id),
                Code::FORBIDDEN,
            )?;
            return Ok(Json(
                json!({"state":"approved","resource_id":id,"websocket_url":"/api/v1/devices/ws"}),
            ));
        }
        require(!auth_matches(&app, device, &stored), Code::CONFLICT)?;
        require(
            id != &input.device_id && device.device_id.as_ref() != Some(&input.device_id),
            Code::CONFLICT,
        )?;
    }
    let mut queue = app.envd.enrollment.pending.lock().unwrap();
    queue.retain(|_, item| item.created.elapsed() < PAIR_TTL);
    if let Some(item) = queue.get(&input.device_id) {
        require(digest_matches(&item.digest, &stored), Code::CONFLICT)?;
        return Ok(challenge(&item.code));
    }
    require(
        queue.len() < 32
            && !queue
                .values()
                .any(|item| digest_matches(&item.digest, &stored)),
        Code::TOO_MANY_REQUESTS,
    )?;
    let code = verification_code(&digest, &input.device_id);
    let id = input.device_id;
    queue.insert(
        id.clone(),
        Pending {
            name: input.name,
            digest: stored,
            code: code.clone(),
            created: Instant::now(),
        },
    );
    drop(queue);
    app.hub.invalidate("device", &id);
    Ok(challenge(&code))
}

fn challenge(code: &str) -> Json<Value> {
    Json(json!({"state":"pending","challenge":{"verification_code":code},"poll_after_seconds":2}))
}

async fn pending(State(app): State<Shared>) -> Json<Value> {
    let mut queue = app.envd.enrollment.pending.lock().unwrap();
    queue.retain(|_, item| item.created.elapsed() < PAIR_TTL);
    let mut items = queue
        .iter()
        .map(|(id, item)| json!({"device_id":id,"name":item.name}))
        .collect::<Vec<_>>();
    items.sort_unstable_by(|a, b| a["device_id"].as_str().cmp(&b["device_id"].as_str()));
    Json(json!({"pending":items}))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Approval {
    verification_code: String,
}

async fn approve(
    State(app): State<Shared>,
    Path(id): Path<String>,
    Json(input): Json<Approval>,
) -> ApiResult<Json<Value>> {
    let _mutation = app.envd.enrollment.mutation.lock().await;
    let config = {
        let queue = app.envd.enrollment.pending.lock().unwrap();
        let item = queue
            .get(&id)
            .filter(|item| item.created.elapsed() < PAIR_TTL)
            .ok_or_else(|| fail(Code::NOT_FOUND))?;
        require(
            digest_matches(&item.code, &input.verification_code),
            Code::FORBIDDEN,
        )?;
        DeviceConfig {
            name: Some(item.name.clone()),
            transport: DeviceTransport::ReverseWs,
            device_id: Some(id.clone()),
            generation: None,
            credential_ref: None,
            auth: Some(DeviceAuth::Paired {
                credential_sha256: item.digest.clone(),
                revoked: false,
            }),
            full_control: false,
            mount: DeviceMountConfig::default(),
        }
    };
    change(&app, &id, None, config).await?;
    app.envd.enrollment.pending.lock().unwrap().remove(&id);
    app.hub.invalidate("device", &id);
    Ok(Json(json!({"device_id":id})))
}

async fn revoke(State(app): State<Shared>, Path(id): Path<String>) -> ApiResult<Code> {
    let _mutation = app.envd.enrollment.mutation.lock().await;
    let old = app
        .config
        .borrow()
        .resolved
        .root
        .devices
        .get(&id)
        .cloned()
        .ok_or_else(|| fail(Code::NOT_FOUND))?;
    if !old.revoked() {
        let mut new = old.clone();
        match new.auth.as_mut() {
            Some(
                DeviceAuth::Paired { revoked, .. } | DeviceAuth::CredentialRef { revoked, .. },
            ) => *revoked = true,
            None => {
                new.auth =
                    new.credential_ref
                        .take()
                        .map(|credential_ref| DeviceAuth::CredentialRef {
                            credential_ref,
                            revoked: true,
                        });
            }
        }
        change(&app, &id, Some(old), new).await?;
    }
    if let Some(carrier) = app.envd.remote.lock().unwrap().remove(&id) {
        carrier.stop.cancel();
    }
    app.hub.invalidate("device", &id);
    Ok(Code::NO_CONTENT)
}

pub(super) async fn resolve_pairing_mount(
    app: &Shared,
    id: &str,
    config: DeviceConfig,
    device: &super::Device,
) -> super::Result<DeviceConfig> {
    if config.mount.path_style.is_some() || !matches!(config.auth, Some(DeviceAuth::Paired { .. }))
    {
        return Ok(config);
    }
    let descriptor = device.describe().await?;
    let style = match descriptor["path_style"].as_str() {
        Some("windows") => config::RemotePathStyle::Windows,
        Some("posix") => config::RemotePathStyle::Posix,
        _ => return Ok(config),
    };
    let _mutation = app.envd.enrollment.mutation.lock().await;
    let mut resolved = config.clone();
    resolved.mount.path_style = Some(style);
    if app.config.borrow().resolved.root.devices.get(id) != Some(&resolved) {
        change(app, id, Some(config), resolved.clone()).await?;
    }
    Ok(resolved)
}

async fn change(
    app: &Shared,
    id: &str,
    old: Option<DeviceConfig>,
    new: DeviceConfig,
) -> ApiResult<()> {
    let state = app.clone();
    let key = id.to_owned();
    let next = new.clone();
    let mut accepted = app.config.clone();
    tokio::task::spawn_blocking(move || -> anyhow::Result<()> {
        let path = state
            .sources
            .lock()
            .map_err(|_| fail(Code::INTERNAL_SERVER_ERROR))?;
        let mut resolved = config::read(&path).map_err(|_| fail(Code::CONFLICT))?;
        require(
            resolved.root.devices.get(&key) == old.as_ref(),
            Code::CONFLICT,
        )?;
        resolved.root.devices.insert(key.clone(), next.clone());
        config::finish(resolved).map_err(|_| fail(Code::UNPROCESSABLE_ENTITY))?;
        publish(&path, &key, &next)
    })
    .await
    .context("device configuration writer")??;
    timeout(
        PROBE_LIMIT,
        accepted.wait_for(|cfg| cfg.resolved.root.devices.get(id) == Some(&new)),
    )
    .await
    .map_err(|_| fail(Code::SERVICE_UNAVAILABLE))?
    .context("device configuration watcher")?;
    Ok(())
}

fn publish(path: &std::path::Path, id: &str, device: &DeviceConfig) -> anyhow::Result<()> {
    if path.try_exists()? {
        let mut doc: yaml_serde::Value = yaml_serde::from_str(&std::fs::read_to_string(path)?)?;
        if let Some(devices) = doc
            .get_mut("devices")
            .and_then(yaml_serde::Value::as_mapping_mut)
        {
            let key = yaml_serde::Value::String(id.into());
            if devices.contains_key(&key) {
                devices.insert(key, yaml_serde::to_value(device)?);
                let text = yaml_serde::to_string(&doc)?;
                config::text_source("owlagent.yaml", path, &text)?;
                return Ok(crate::files::publish(path, text.as_bytes())?);
            }
        }
    }
    let standard = crate::sources::path(path, &format!("devices/{id}.yaml"))?;
    let abbreviated = crate::sources::path(path, &format!("devices/{id}.yml"))?;
    let path = if abbreviated.try_exists()? {
        abbreviated
    } else {
        standard
    };
    crate::files::private_dir(path.parent().context("device config directory")?)?;
    Ok(crate::files::publish(
        &path,
        yaml_serde::to_string(device)?.as_bytes(),
    )?)
}

async fn list(State(app): State<Shared>) -> Json<Value> {
    let cfg = app.config.borrow();
    let online = app.envd.remote.lock().unwrap();
    Json(
        json!({"devices":cfg.resolved.root.devices.iter().map(|(id, device)| {
        let carrier = online.get(id).filter(|c| c.config == *device && !device.revoked());
        json!({"id":id,"device_id":device.device_id.as_ref().unwrap_or(id),"name":device.name,
            "online":carrier.is_some(),"revoked":device.revoked(),"transport":device.transport,
            "generation":carrier.map(|c| c.device.identity().generation).or(device.generation)})
    }).collect::<Vec<_>>() }),
    )
}

#[derive(Deserialize)]
struct Directory {
    path: Option<String>,
    #[serde(default)]
    offset: u64,
    #[serde(default = "page_limit")]
    limit: u64,
}
const fn page_limit() -> u64 {
    200
}

async fn directory(
    State(app): State<Shared>,
    Path(id): Path<String>,
    Query(query): Query<Directory>,
) -> ApiResult<Json<Value>> {
    require((1..=500).contains(&query.limit), Code::BAD_REQUEST)?;
    let config = app
        .config
        .borrow()
        .resolved
        .root
        .devices
        .get(&id)
        .cloned()
        .ok_or_else(|| fail(Code::NOT_FOUND))?;
    require(!config.revoked(), Code::FORBIDDEN)?;
    let deadline = Instant::now() + PROBE_LIMIT;
    let access = timeout_at(deadline, app.envd.device_access(&app, &id, &config))
        .await
        .map_err(|_| fail(Code::GATEWAY_TIMEOUT))??;
    let result = timeout_at(deadline, async {
        let description = access
            .describe()
            .await
            .map_err(|_| fail(Code::BAD_GATEWAY))?;
        require(description["directory_discovery"] == true, Code::FORBIDDEN)?;
        let path = query
            .path
            .as_deref()
            .or_else(|| description["default_working_directory"].as_str())
            .ok_or_else(|| fail(Code::BAD_REQUEST))?;
        let mut mount = config.mount.clone();
        if mount.path_style.is_none() && description["path_style"] == "windows" {
            mount.path_style = Some(config::RemotePathStyle::Windows);
        }
        require(config::device_directory(&mount, path), Code::FORBIDDEN)?;
        access
            .device
            .list_directory(path, query.offset, query.limit)
            .await
            .inspect_err(|error| access.failed(error))
            .map_err(|_| fail(Code::BAD_GATEWAY))
    })
    .await
    .map_err(|_| {
        access.evict();
        fail(Code::GATEWAY_TIMEOUT)
    })??;
    Ok(Json(result))
}
