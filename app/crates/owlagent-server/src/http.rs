use super::{config::Config, db::Db, secret};
use axum::{
    Json, Router,
    extract::{OriginalUri, Request, State},
    http::{HeaderMap, HeaderValue, Method, StatusCode as Code, header, uri::Authority},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use owlagent_protocol::{self as api, Session, Shutdown, Status};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::VecDeque,
    net::{IpAddr, SocketAddr},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use subtle::ConstantTimeEq;
use tokio::{net::TcpListener, sync::watch};
use tokio_util::sync::CancellationToken;
use url::{Url, form_urlencoded};

pub type Shared = Arc<App>;
pub type ApiResult<T> = Result<T, ApiError>;
#[derive(Debug)]
pub struct ApiError(pub Code, pub Option<&'static str>);
impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        if let Some(code) = self.1 {
            return (self.0, Json(serde_json::json!({"code": code}))).into_response();
        }
        self.0.into_response()
    }
}
impl From<anyhow::Error> for ApiError {
    fn from(e: anyhow::Error) -> Self {
        if let Some(error) = e.downcast_ref::<Self>() {
            return Self(error.0, error.1);
        }
        Self(
            e.downcast::<Code>().unwrap_or(Code::INTERNAL_SERVER_ERROR),
            None,
        )
    }
}
impl std::fmt::Display for ApiError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if let Some(code) = self.1 {
            f.write_str(code)
        } else {
            self.0.fmt(f)
        }
    }
}
impl std::error::Error for ApiError {}
pub fn fail(code: Code) -> anyhow::Error {
    anyhow::Error::msg(code)
}
pub fn require(ok: bool, code: Code) -> anyhow::Result<()> {
    if ok { Ok(()) } else { Err(fail(code)) }
}

pub struct App {
    pub db: Db,
    pub root: std::path::PathBuf,
    pub sources: std::sync::Mutex<std::path::PathBuf>,
    pub hub: Arc<crate::realtime::LiveThreadHub>,
    pub(crate) display_cache: Arc<crate::display::PageCache>,
    pub runs: crate::runs::RunSupervisor,
    pub thread_bus: crate::thread_bus::ThreadBus,
    pub side: crate::side::SideSessionManager,
    pub acp: crate::acp::AcpSessionPool,
    pub mcp: crate::mcp::McpManager,
    pub interactions: crate::mcp::interactions::McpInteractionBroker,
    pub credentials: crate::credentials::CredentialRegistry,
    pub prices: owlagent::PriceCache,
    pub browsers: crate::browser::BrowserRegistry,
    pub envd: crate::envd::LocalEnvdManager,
    pub blobs: Arc<owlagent::storage::reference::LocalDirStateBlobStore>,
    pub(crate) blob_users: Arc<tokio::sync::RwLock<()>>,
    pub objects: crate::native_objects::ObjectCatalogs,
    pub workers: Arc<crate::codeact::SubprocessCodeActRuntime>,
    pub executions: Arc<crate::mcp::supervision::Runtime>,
    pub tasks: tokio_util::task::TaskTracker,
    pub(crate) auxiliary: crate::auxiliary::Jobs,
    pub(crate) organizer: crate::memory_organizer::Organizer,
    pub config: watch::Receiver<Config>,
    pub status: Status,
    pub stop: CancellationToken,
    pub auth: Auth,
    pub deployment: Option<crate::upgrade::routes::Deployment>,
}

pub struct Auth {
    key: Option<[u8; 32]>,
    bound: SocketAddr,
    sessions: Mutex<SessionState>,
    pub(crate) guests: crate::sharing::GuestSessions,
}

#[derive(Default)]
struct SessionState {
    frozen: bool,
    entries: VecDeque<([u8; 32], Instant)>,
}

const SESSION_TTL: Duration = Duration::from_hours(168);

#[derive(Serialize, Deserialize)]
pub(crate) struct SessionHandoff {
    at: i64,
    key_hash: Option<[u8; 32]>,
    pub generated_key: Option<String>,
    cookies: Vec<([u8; 32], Duration)>,
}

impl SessionHandoff {
    pub fn age(&self) -> Option<Duration> {
        let elapsed = time::OffsetDateTime::now_utc()
            .unix_timestamp()
            .checked_sub(self.at)?;
        let seconds = u64::try_from(elapsed).ok()?;
        (seconds <= 120).then(|| Duration::from_secs(seconds))
    }
}

impl Auth {
    pub fn new(key: Option<&str>, bound: SocketAddr) -> Self {
        Self {
            key: key.map(|s| Sha256::digest(s).into()),
            bound,
            sessions: Mutex::default(),
            guests: crate::sharing::GuestSessions::default(),
        }
    }

    pub(crate) fn sharing_enabled(&self) -> bool {
        self.key.is_some()
    }

    pub(crate) fn owner_socket(&self, headers: &HeaderMap) -> bool {
        header(headers, header::AUTHORIZATION).map_or_else(
            || self.key.is_none() || self.valid_session(headers),
            |v| v.strip_prefix("Bearer ").is_some_and(|v| self.matches(v)),
        )
    }

    pub fn matches(&self, key: &str) -> bool {
        self.key
            .is_some_and(|hash| bool::from(hash.ct_eq(&Sha256::digest(key))))
    }

    pub(crate) fn owner_webui(&self, headers: &HeaderMap) -> bool {
        !headers.contains_key(header::AUTHORIZATION)
            && (self.valid_session(headers)
                || (self.key.is_none()
                    && headers
                        .get("x-owlagent-csrf")
                        .is_some_and(|value| value == "1")
                    && headers.contains_key(header::ORIGIN)))
    }

    fn valid_session(&self, headers: &HeaderMap) -> bool {
        let Some(cookie) = cookie(headers) else {
            return false;
        };
        let now = Instant::now();
        let Ok(mut sessions) = self.sessions.lock() else {
            return false;
        };
        let cookie: [u8; 32] = Sha256::digest(cookie).into();
        let frozen = sessions.frozen;
        sessions
            .entries
            .retain(|(_, time)| now.duration_since(*time) < SESSION_TTL);
        let Some((_, last)) = sessions.entries.iter_mut().find(|(id, _)| *id == cookie) else {
            return false;
        };
        if !frozen {
            *last = now;
        }
        true
    }

    pub(crate) fn restore(&self, handoff: SessionHandoff) {
        if handoff.key_hash != self.key {
            return;
        }
        let Some(elapsed) = handoff.age() else {
            return;
        };
        let now = Instant::now();
        let mut sessions = self.sessions.lock().expect("session mutex");
        sessions.entries = handoff
            .cookies
            .into_iter()
            .take(64)
            .filter_map(|(id, age)| {
                let age = age.checked_add(elapsed)?;
                (age < SESSION_TTL).then_some(())?;
                Some((id, now.checked_sub(age)?))
            })
            .collect();
    }

    fn freeze_for_shutdown(
        &self,
        generated_key: Option<String>,
        save: impl FnOnce(&SessionHandoff) -> anyhow::Result<()>,
    ) -> anyhow::Result<()> {
        let mut sessions = self.sessions.lock().expect("session mutex");
        let now = Instant::now();
        let handoff = SessionHandoff {
            at: time::OffsetDateTime::now_utc().unix_timestamp(),
            key_hash: self.key,
            generated_key,
            cookies: sessions
                .entries
                .iter()
                .filter_map(|(id, last)| {
                    let age = now.duration_since(*last);
                    (age < SESSION_TTL).then_some((*id, age))
                })
                .collect(),
        };
        save(&handoff)?;
        sessions.frozen = true;
        Ok(())
    }

    fn valid_host(&self, host: &str, origins: &[Url]) -> bool {
        if origins.iter().any(|origin| {
            origin[url::Position::BeforeHost..url::Position::AfterPort].eq_ignore_ascii_case(host)
        }) {
            return true;
        }
        let Ok(authority) = host.parse::<Authority>() else {
            return false;
        };
        if host.contains('@') || authority.port_u16().unwrap_or(80) != self.bound.port() {
            return false;
        }
        let name = authority.host();
        let ip = name.trim_matches(['[', ']']).parse::<IpAddr>().ok();
        ip == Some(self.bound.ip())
            || ((self.bound.ip().is_unspecified() || self.bound.ip().is_loopback())
                && (name.eq_ignore_ascii_case("localhost")
                    || ip.is_some_and(|addr| addr.is_loopback())))
    }
}

fn header(h: &HeaderMap, key: header::HeaderName) -> Option<&str> {
    h.get(key)?.to_str().ok()
}

fn cookie(h: &HeaderMap) -> Option<&str> {
    header(h, header::COOKIE)?
        .split(';')
        .find_map(|value| value.trim().strip_prefix("owlagent_session="))
}

fn common(app: &App, req: &Request) -> Result<(), Code> {
    if form_urlencoded::parse(req.uri().query().unwrap_or_default().as_bytes())
        .any(|(key, _)| matches!(key.as_ref(), "api_key" | "token" | "share_key" | "key"))
    {
        return Err(Code::BAD_REQUEST);
    }
    let host = header(req.headers(), header::HOST).ok_or(Code::FORBIDDEN)?;
    if !app.auth.valid_host(host, &app.config.borrow().origins) {
        return Err(Code::FORBIDDEN);
    }
    Ok(())
}

pub(crate) fn browser_origin(app: &App, req: &Request) -> Result<(), Code> {
    let h = req.headers();
    let mutate = !matches!(*req.method(), Method::GET | Method::HEAD | Method::OPTIONS);
    if mutate || h.contains_key(header::UPGRADE) {
        let host = header(h, header::HOST).ok_or(Code::FORBIDDEN)?;
        let origin = header(h, header::ORIGIN).ok_or(Code::FORBIDDEN)?;
        if !(origin == format!("http://{host}")
            || app
                .config
                .borrow()
                .origins
                .iter()
                .any(|url| url.origin().ascii_serialization() == origin))
            || (mutate && h.get("x-owlagent-csrf").is_none_or(|v| v != "1"))
        {
            return Err(Code::FORBIDDEN);
        }
    }
    Ok(())
}

fn guest_forbidden_resource(path: &str) -> bool {
    [
        "/api/v1/usage",
        "/api/v1/auth/quotas",
        "/api/v1/auth/accounts/copilot",
        "/api/v1/subagents/import",
        "/api/v1/content-plugins",
    ]
    .iter()
    .any(|base| {
        path.strip_prefix(base)
            .is_some_and(|rest| rest.is_empty() || rest.starts_with('/'))
    })
}

async fn owner_guard(State(app): State<Shared>, req: Request, next: Next) -> Response {
    let path = req
        .extensions()
        .get::<OriginalUri>()
        .map_or_else(|| req.uri().path(), |uri| uri.0.path());
    if path == "/api/v1/devices/ws" {
        return next.run(req).await;
    }
    let exchange = path == "/api/v1/auth/session";
    if !exchange && !app.auth.owner_socket(req.headers()) {
        return if path.starts_with("/api/v1/memory/")
            || (guest_forbidden_resource(path)
                && app.auth.sharing_enabled()
                && app.auth.guests.authenticates(req.headers()))
        {
            Code::FORBIDDEN
        } else {
            Code::UNAUTHORIZED
        }
        .into_response();
    }
    if (exchange || !req.headers().contains_key(header::AUTHORIZATION))
        && let Err(code) = browser_origin(&app, &req)
    {
        return code.into_response();
    }
    next.run(req).await
}

async fn guard(State(app): State<Shared>, req: Request, next: Next) -> Response {
    let mut response = match common(&app, &req) {
        Ok(()) => next.run(req).await,
        Err(code) => code.into_response(),
    };
    let h = response.headers_mut();
    h.entry(header::CACHE_CONTROL)
        .or_insert(HeaderValue::from_static("no-store"));
    h.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    h.insert(header::X_FRAME_OPTIONS, HeaderValue::from_static("DENY"));
    h.insert(header::CONTENT_SECURITY_POLICY,HeaderValue::from_static("default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data: blob:; media-src 'self' blob:; connect-src 'self' ws: wss:; object-src 'none'; base-uri 'self'; frame-ancestors 'none'"));
    response
}

async fn session(
    State(app): State<Shared>,
    h: HeaderMap,
    Json(input): Json<Session>,
) -> Result<Response, Code> {
    if !app.auth.matches(&input.api_key) {
        return Err(Code::UNAUTHORIZED);
    }
    let id = secret().map_err(|_| Code::INTERNAL_SERVER_ERROR)?;
    let mut sessions = app
        .auth
        .sessions
        .lock()
        .map_err(|_| Code::INTERNAL_SERVER_ERROR)?;
    if sessions.frozen {
        return Err(Code::SERVICE_UNAVAILABLE);
    }
    if sessions.entries.len() >= 64 {
        sessions.entries.pop_front();
    }
    sessions
        .entries
        .push_back((Sha256::digest(&id).into(), Instant::now()));
    let secure = if header(&h, header::ORIGIN).is_some_and(|s| s.starts_with("https://")) {
        "; Secure"
    } else {
        ""
    };
    Ok((
        Code::NO_CONTENT,
        [(
            header::SET_COOKIE,
            format!("owlagent_session={id}; HttpOnly; SameSite=Lax; Path=/api{secure}"),
        )],
    )
        .into_response())
}

async fn logout(State(app): State<Shared>, h: HeaderMap) -> Result<Response, Code> {
    let mut sessions = app
        .auth
        .sessions
        .lock()
        .map_err(|_| Code::INTERNAL_SERVER_ERROR)?;
    if sessions.frozen {
        return Err(Code::SERVICE_UNAVAILABLE);
    }
    let cookie = cookie(&h).map(|id| -> [u8; 32] { Sha256::digest(id).into() });
    sessions.entries.retain(|(id, _)| Some(*id) != cookie);
    Ok((
        Code::NO_CONTENT,
        [(
            header::SET_COOKIE,
            "owlagent_session=; Max-Age=0; HttpOnly; SameSite=Lax; Path=/api",
        )],
    )
        .into_response())
}

async fn shutdown(
    State(app): State<Shared>,
    headers: HeaderMap,
    Json(input): Json<Shutdown>,
) -> ApiResult<Code> {
    require(
        input.expected_instance_id == app.status.instance_id,
        Code::CONFLICT,
    )?;
    require(
        app.runs.shutdown_if_idle(&app.stop, || {
            if input.planned_restart {
                let mark = || -> anyhow::Result<()> {
                    crate::files::publish(
                        &app.root.join("planned-restart"),
                        app.status.instance_id.as_bytes(),
                    )?;
                    Ok(())
                };
                if let Some(id) = headers.get("x-owlagent-update-txn") {
                    let id = id.to_str()?.parse()?;
                    let deployment = app
                        .deployment
                        .as_ref()
                        .ok_or_else(|| fail(Code::CONFLICT))?;
                    let generated_key = deployment
                        .generated_key
                        .then(|| deployment.runtime.api_key.clone());
                    app.auth.freeze_for_shutdown(generated_key, |cut| {
                        crate::upgrade::save_handoff(
                            &deployment.install,
                            id,
                            &app.status.instance_id,
                            cut,
                        )?;
                        mark()
                    })?;
                } else {
                    mark()?;
                }
            }
            Ok(())
        })?,
        Code::CONFLICT,
    )?;
    Ok(Code::ACCEPTED)
}

async fn status(State(app): State<Shared>) -> Json<Status> {
    let mut status = app.status.clone();
    status.acp_instance_root = crate::acp_scope::root_id(&app.root).ok();
    status.active_runs = app.runs.count();
    status
        .config_generation
        .clone_from(&app.config.borrow().status.generation);
    Json(status)
}

pub async fn serve(app: Shared, listener: TcpListener) -> std::io::Result<()> {
    let stop = app.stop.clone();
    let owner = Router::new()
        .route("/api/v1/status", get(status))
        .route("/api/v1/openapi.json", get(async || Json(api::openapi())))
        .route(
            "/api/v1/config/status",
            get(async |State(s): State<Shared>| Json(s.config.borrow().status.clone())),
        )
        .route(
            "/api/v1/projects",
            get(async |State(s): State<Shared>| Json(s.config.borrow().projects.clone())),
        )
        .route("/api/v1/auth/session", post(session))
        .route("/api/v1/auth/logout", post(logout))
        .route("/api/v1/daemon/shutdown", post(shutdown))
        .nest(
            "/api/v1",
            crate::threads::routes()
                .merge(crate::upgrade::routes::routes())
                .merge(crate::executions::routes())
                .merge(crate::sources::routes())
                .merge(crate::subagent_import::routes())
                .merge(crate::content_plugins::routes())
                .merge(crate::runs::routes())
                .merge(crate::thread_bus::routes())
                .merge(crate::inbox::routes())
                .merge(crate::skills::routes())
                .merge(crate::side::routes())
                .merge(crate::acp::routes())
                .merge(crate::mcp::routes())
                .merge(crate::memory::routes())
                .merge(crate::realtime::routes())
                .merge(crate::display::routes())
                .merge(crate::drafts::routes())
                .merge(crate::sharing::owner_routes())
                .merge(crate::presence::owner_routes())
                .merge(crate::credentials::routes())
                .merge(crate::browser::routes())
                .merge(crate::envd::routes()),
        )
        .route_layer(middleware::from_fn_with_state(app.clone(), owner_guard));
    let routes: Router = Router::new()
        .merge(owner)
        .nest(
            "/api/v1/guest/{share_id}",
            crate::sharing::guest_routes(app.clone()),
        )
        .layer(middleware::from_fn_with_state(app.clone(), guard))
        .with_state(app.clone());

    // Own connections through drain. Detached tasks could retain the writer sender
    // indefinitely while a client stalls halfway through a request body.
    let mut connections = tokio::task::JoinSet::new();
    loop {
        tokio::select! {
            biased;
            () = stop.cancelled() => break,
            Some(_) = connections.join_next() => (),
            incoming = listener.accept() => {
                let (socket, _) = incoming?;
                let io = hyper_util::rt::TokioIo::new(socket);
                let service = hyper_util::service::TowerToHyperService::new(routes.clone());
                let stop = stop.clone();
                connections.spawn(async move {
                    let conn = hyper::server::conn::http1::Builder::new().serve_connection(io, service).with_upgrades();
                    tokio::pin!(conn);
                    tokio::select! {
                        _ = &mut conn => (),
                        () = stop.cancelled() => {
                            conn.as_mut().graceful_shutdown();
                            let _ = conn.await;
                        }
                    }
                });
            }
        }
    }
    drop(listener);
    app.tasks.close();
    app.runs.cancel_all();
    if tokio::time::timeout(Duration::from_secs(15), async {
        while connections.join_next().await.is_some() {}
        app.tasks.wait().await;
        app.auxiliary.tasks.close();
        app.auxiliary.tasks.wait().await;
    })
    .await
    .is_err()
    {
        connections.shutdown().await;
    }
    app.side.shutdown(&app).await;
    app.acp.shutdown().await;
    app.envd.shutdown().await;
    Ok(())
}
