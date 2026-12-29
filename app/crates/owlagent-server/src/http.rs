use super::{config::Config, db::Db, secret};
use axum::{
    Json, Router,
    extract::{Request, State},
    http::{HeaderMap, HeaderValue, Method, StatusCode as Code, header, uri::Authority},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use owlagent_protocol::{self as api, Session, Shutdown, Status};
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
pub struct ApiError(pub Code);
impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        self.0.into_response()
    }
}
impl From<anyhow::Error> for ApiError {
    fn from(e: anyhow::Error) -> Self {
        Self(e.downcast::<Code>().unwrap_or(Code::INTERNAL_SERVER_ERROR))
    }
}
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
    pub objects: crate::native_objects::ObjectCatalogs,
    pub workers: Arc<crate::codeact::SubprocessCodeActRuntime>,
    pub executions: Arc<crate::mcp::supervision::Runtime>,
    pub tasks: tokio_util::task::TaskTracker,
    pub config: watch::Receiver<Config>,
    pub status: Status,
    pub stop: CancellationToken,
    pub auth: Auth,
}

pub struct Auth {
    key: Option<[u8; 32]>,
    bound: SocketAddr,
    sessions: Mutex<VecDeque<(String, Instant)>>,
}

impl Auth {
    pub fn new(key: Option<&str>, bound: SocketAddr) -> Self {
        Self {
            key: key.map(|s| Sha256::digest(s).into()),
            bound,
            sessions: Mutex::default(),
        }
    }

    pub fn matches(&self, key: &str) -> bool {
        self.key
            .is_some_and(|hash| bool::from(hash.ct_eq(&Sha256::digest(key))))
    }

    fn valid_session(&self, headers: &HeaderMap) -> bool {
        let Some(cookie) = cookie(headers) else {
            return false;
        };
        let now = Instant::now();
        let Ok(mut sessions) = self.sessions.lock() else {
            return false;
        };
        sessions.retain(|(_, time)| now.duration_since(*time) < Duration::from_hours(168));
        let Some((_, last)) = sessions.iter_mut().find(|(id, _)| id == cookie) else {
            return false;
        };
        *last = now;
        true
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

fn authorize(app: &App, req: &Request) -> Result<(), Code> {
    if form_urlencoded::parse(req.uri().query().unwrap_or_default().as_bytes())
        .any(|(key, _)| matches!(key.as_ref(), "api_key" | "token"))
    {
        return Err(Code::BAD_REQUEST);
    }
    let h = req.headers();
    let host = header(h, header::HOST).ok_or(Code::FORBIDDEN)?;
    let config = app.config.borrow();
    if !app.auth.valid_host(host, &config.origins) {
        return Err(Code::FORBIDDEN);
    }
    // Reverse carriers use their configured Device credential, never the daemon cookie.
    if req.uri().path() == "/api/v1/devices/ws" {
        return Ok(());
    }
    let session = req.uri().path() == "/api/v1/auth/session";
    if !session {
        if let Some(auth) = header(h, header::AUTHORIZATION) {
            return if auth
                .strip_prefix("Bearer ")
                .is_some_and(|value| app.auth.matches(value))
            {
                Ok(())
            } else {
                Err(Code::UNAUTHORIZED)
            };
        }
        if app.auth.key.is_some() && !app.auth.valid_session(h) {
            return Err(Code::UNAUTHORIZED);
        }
    }
    let upgrade = h.contains_key(header::UPGRADE);
    let mutate = !matches!(*req.method(), Method::GET | Method::HEAD | Method::OPTIONS);
    if mutate || upgrade {
        let origin = header(h, header::ORIGIN).ok_or(Code::FORBIDDEN)?;
        if !(origin == format!("http://{host}")
            || config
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

async fn guard(State(app): State<Shared>, req: Request, next: Next) -> Response {
    let mut response = match authorize(&app, &req) {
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
    if sessions.len() >= 64 {
        sessions.pop_front();
    }
    sessions.push_back((id.clone(), Instant::now()));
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
    app.auth
        .sessions
        .lock()
        .map_err(|_| Code::INTERNAL_SERVER_ERROR)?
        .retain(|(id, _)| Some(id.as_str()) != cookie(&h));
    Ok((
        Code::NO_CONTENT,
        [(
            header::SET_COOKIE,
            "owlagent_session=; Max-Age=0; HttpOnly; SameSite=Lax; Path=/api",
        )],
    )
        .into_response())
}

async fn shutdown(State(app): State<Shared>, Json(input): Json<Shutdown>) -> ApiResult<Code> {
    require(
        input.expected_instance_id == app.status.instance_id,
        Code::CONFLICT,
    )?;
    require(
        app.runs.shutdown_if_idle(&app.stop, || {
            if input.planned_restart {
                crate::files::publish(
                    &app.root.join("planned-restart"),
                    app.status.instance_id.as_bytes(),
                )?;
            }
            Ok(())
        })?,
        Code::CONFLICT,
    )?;
    Ok(Code::ACCEPTED)
}

async fn status(State(app): State<Shared>) -> Json<Status> {
    let mut status = app.status.clone();
    status.active_runs = app.runs.count();
    status
        .config_generation
        .clone_from(&app.config.borrow().status.generation);
    Json(status)
}

pub async fn serve(app: Shared, listener: TcpListener) -> std::io::Result<()> {
    let stop = app.stop.clone();
    let routes: Router = Router::new()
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
                .merge(crate::executions::routes())
                .merge(crate::sources::routes())
                .merge(crate::runs::routes())
                .merge(crate::thread_bus::routes())
                .merge(crate::inbox::routes())
                .merge(crate::side::routes())
                .merge(crate::acp::routes())
                .merge(crate::mcp::routes())
                .merge(crate::realtime::routes())
                .merge(crate::display::routes())
                .merge(crate::drafts::routes())
                .merge(crate::credentials::routes())
                .merge(crate::browser::routes())
                .merge(crate::envd::routes()),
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
    app.runs.cancel_all();
    if tokio::time::timeout(Duration::from_secs(15), async {
        while connections.join_next().await.is_some() {}
        app.tasks.close();
        app.tasks.wait().await;
    })
    .await
    .is_err()
    {
        connections.shutdown().await;
    }
    app.acp.shutdown().await;
    app.envd.shutdown().await;
    Ok(())
}
