//! Separate listener for untrusted MCP App HTML; no Host auth or API routes are mounted here.
use std::{
    collections::{BTreeSet, HashMap},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use anyhow::{Context, Result};
use axum::{
    Router,
    extract::{Query, State},
    http::{HeaderMap, HeaderValue, StatusCode as Code, header},
    response::{Html, IntoResponse, Response},
    routing::get,
};
use base64::Engine as _;
use serde::Deserialize;
use serde_json::Value;
use url::Url;

use crate::{
    cas::CasLease,
    config::McpSandboxConfig,
    http::{Shared, fail, require},
};

#[derive(Default)]
pub(super) struct Sandbox {
    instance: tokio::sync::Mutex<Option<Instance>>,
    grants: Arc<Mutex<HashMap<String, Grant>>>,
}

struct Instance {
    addr: std::net::SocketAddr,
    requested_port: u16,
}

struct Grant {
    html: CasLease,
    parent: String,
    csp: String,
    issued: Instant,
}

impl Sandbox {
    pub(super) async fn origin(
        &self,
        app: &Shared,
        config: &McpSandboxConfig,
        parent: &Url,
    ) -> Result<Url> {
        let public = config
            .public_url
            .as_deref()
            .map(|url| {
                distinct_origin(url)
                    .filter(|url| url.scheme() == "https")
                    .ok_or_else(|| fail(Code::UNPROCESSABLE_ENTITY))
            })
            .transpose()?;
        let mut instance = self.instance.lock().await;
        if let Some(instance) = &*instance {
            require(
                instance.addr.ip() == config.bind && instance.requested_port == config.port,
                Code::CONFLICT,
            )?;
            return public.map_or_else(|| local_origin(instance.addr, parent), Ok);
        }
        require(config.bind.is_loopback(), Code::UNPROCESSABLE_ENTITY)?;
        let listener = tokio::net::TcpListener::bind((config.bind, config.port)).await?;
        let addr = listener.local_addr()?;
        let origin = public.map_or_else(|| local_origin(addr, parent), Ok)?;
        let router = Router::new()
            .route("/sandbox.html", get(html))
            .route("/sandbox.js", get(script))
            .with_state(self.grants.clone());
        let stop = app.stop.clone();
        app.tasks.spawn(async move {
            let _ = axum::serve(listener, router)
                .with_graceful_shutdown(stop.cancelled_owned())
                .await;
        });
        *instance = Some(Instance {
            addr,
            requested_port: config.port,
        });
        Ok(origin)
    }

    pub(super) fn launch(
        &self,
        origin: &Url,
        parent: &Url,
        html: CasLease,
        metadata: &Value,
    ) -> Result<Url> {
        require(
            origin.host_str() != parent.host_str() && origin.origin() != parent.origin(),
            Code::UNPROCESSABLE_ENTITY,
        )?;
        require(
            origin.scheme() == "https" || (loopback(parent) && loopback(origin)),
            Code::UNPROCESSABLE_ENTITY,
        )?;
        let csp = policy(metadata, parent, origin)?;
        let key = crate::threads::new_id("sandbox");
        let mut grants = self.grants.lock().unwrap();
        grants.retain(|_, g| g.issued.elapsed() < Duration::from_secs(120));
        require(grants.len() < 32, Code::TOO_MANY_REQUESTS)?;
        grants.insert(
            key.clone(),
            Grant {
                html,
                parent: parent.origin().ascii_serialization(),
                csp,
                issued: Instant::now(),
            },
        );
        let mut url = origin.join("sandbox.html")?;
        url.query_pairs_mut().append_pair("grant", &key);
        Ok(url)
    }
}

fn local_origin(addr: std::net::SocketAddr, parent: &Url) -> Result<Url> {
    let literal = Url::parse(&format!("http://{addr}"))?;
    if literal.host_str() != parent.host_str() {
        return Ok(literal);
    }
    require(
        matches!(addr.ip().to_string().as_str(), "127.0.0.1" | "::1"),
        Code::UNPROCESSABLE_ENTITY,
    )?;
    Ok(Url::parse(&format!("http://localhost:{}", addr.port()))?)
}

pub(super) fn distinct_origin(raw: &str) -> Option<Url> {
    let u = Url::parse(raw).ok()?;
    (matches!(u.scheme(), "https" | "http")
        && u.host_str().is_some()
        && u.username().is_empty()
        && u.password().is_none()
        && u.path() == "/"
        && u.query().is_none()
        && u.fragment().is_none())
    .then_some(u)
}

fn loopback(url: &Url) -> bool {
    match url.host() {
        Some(url::Host::Ipv4(ip)) => ip.is_loopback(),
        Some(url::Host::Ipv6(ip)) => ip.is_loopback(),
        Some(url::Host::Domain(name)) => name == "localhost",
        None => false,
    }
}

fn origins(value: &Value, parent: &Url, sandbox: &Url) -> Result<String> {
    if value.is_null() {
        return Ok(String::new());
    }
    let values = value.as_array().context("CSP origins must be an array")?;
    require(values.len() <= 16, Code::UNPROCESSABLE_ENTITY)?;
    let mut origins = BTreeSet::new();
    for raw in values {
        let url = raw
            .as_str()
            .and_then(distinct_origin)
            .ok_or_else(|| fail(Code::UNPROCESSABLE_ENTITY))?;
        require(
            url.scheme() == "https"
                && url.host_str() != parent.host_str()
                && url.host_str() != sandbox.host_str()
                && !url.as_str().contains('*'),
            Code::UNPROCESSABLE_ENTITY,
        )?;
        origins.insert(url.origin().ascii_serialization());
    }
    let mut list = String::new();
    for origin in origins {
        list.push(' ');
        list.push_str(&origin);
    }
    Ok(list)
}

pub(super) fn policy(meta: &Value, parent: &Url, sandbox: &Url) -> Result<String> {
    let csp = &meta["csp"];
    let connect = origins(&csp["connectDomains"], parent, sandbox)?;
    let resource = origins(&csp["resourceDomains"], parent, sandbox)?;
    let frames = origins(&csp["frameDomains"], parent, sandbox)?;
    let bases = origins(&csp["baseUriDomains"], parent, sandbox)?;
    let no_empty = |v: String| if v.is_empty() { " 'none'".into() } else { v };
    Ok(format!(
        "default-src 'none'; script-src 'self' 'unsafe-inline'{resource}; style-src 'unsafe-inline'{resource}; img-src data: blob:{resource}; media-src blob:{resource}; font-src data:{resource}; connect-src{}; frame-src{}; base-uri{}; form-action 'none'; object-src 'none'; frame-ancestors {}",
        no_empty(connect),
        no_empty(frames),
        no_empty(bases),
        parent.origin().ascii_serialization()
    ))
}

#[derive(Deserialize)]
struct Ticket {
    grant: String,
}

async fn html(
    State(grants): State<Arc<Mutex<HashMap<String, Grant>>>>,
    Query(ticket): Query<Ticket>,
    headers: HeaderMap,
) -> Response {
    // The application cookie is host-only; a misconfigured proxy must not turn this into a credential endpoint.
    if headers.contains_key(header::COOKIE) || headers.contains_key(header::AUTHORIZATION) {
        return Code::FORBIDDEN.into_response();
    }
    let grant = grants
        .lock()
        .unwrap()
        .remove(&ticket.grant)
        .filter(|g| g.issued.elapsed() < Duration::from_secs(120));
    let Some(grant) = grant else {
        return Code::NOT_FOUND.into_response();
    };
    let Ok(Ok(data)) = tokio::task::spawn_blocking(move || grant.html.read()).await else {
        return Code::NOT_FOUND.into_response();
    };
    let data = base64::engine::general_purpose::STANDARD.encode(data);
    let parent = base64::engine::general_purpose::STANDARD.encode(grant.parent);
    let Ok(csp) = HeaderValue::from_str(&grant.csp) else {
        return Code::UNPROCESSABLE_ENTITY.into_response();
    };
    (
        [(header::CONTENT_SECURITY_POLICY,csp), (header::CACHE_CONTROL,HeaderValue::from_static("no-store")), (header::REFERRER_POLICY,HeaderValue::from_static("no-referrer")), (header::X_CONTENT_TYPE_OPTIONS,HeaderValue::from_static("nosniff"))],
        Html(format!("<!doctype html><meta charset=utf-8><meta name=viewport content='width=device-width,initial-scale=1'><title>MCP App sandbox</title><style>html,body,iframe{{margin:0;border:0;width:100%;height:100%;display:block}}</style><script id=app data-origin='{parent}' data-html='{data}' src='/sandbox.js' defer></script>")),
    ).into_response()
}

async fn script() -> impl IntoResponse {
    (
        [
            (header::CONTENT_TYPE, "text/javascript; charset=utf-8"),
            (header::CACHE_CONTROL, "no-store"),
            (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
        ],
        include_str!("../../web/mcp-sandbox.js"),
    )
}

#[cfg(test)]
#[test]
fn rejects_wildcard_and_both_privileged_hosts() {
    let parent = distinct_origin("https://owl.example").unwrap();
    let sandbox = distinct_origin("https://app.example").unwrap();
    for candidate in [
        "*",
        "https://*.example",
        "https://owl.example:9443",
        "https://app.example",
        "https://user@assets.example",
    ] {
        assert!(
            policy(
                &serde_json::json!({"csp":{"connectDomains":[candidate]}}),
                &parent,
                &sandbox
            )
            .is_err()
        );
    }
    let policy = policy(
        &serde_json::json!({"csp":{"connectDomains":["https://api.example"]}}),
        &parent,
        &sandbox,
    )
    .unwrap();
    assert!(policy.contains("connect-src https://api.example"));
    assert!(policy.contains("frame-ancestors https://owl.example"));
}
