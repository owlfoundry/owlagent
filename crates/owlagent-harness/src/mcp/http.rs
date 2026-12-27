use std::{
    collections::{BTreeSet, HashSet},
    sync::Arc,
};

use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::Bytes;
use futures_util::{stream, stream::once};
use hyper_util::client::proxy::matcher::Matcher;
use owlagent_core::PrivateNetworkAccess;
use owlagent_model::adapters::{GuardedResolver, check_literal, is_address_denied};
use reqwest::{
    Client, Proxy, Response,
    header::{self, HeaderMap, HeaderName, HeaderValue},
};
use serde_json::Value;
use url::Url;

use super::{
    McpLimits, PROTOCOL_VERSION,
    wire::{Fault, Frames, Request, bytes},
};

/// The Host checks the current endpoint/TLS policy for every request, and explicitly authorizes
/// redirect origins. `proxies` contains only the selected proxy, if any; it may contain userinfo
/// and must not be logged. The last argument identifies a direct route, including `NO_PROXY`
/// bypass. A different origin requires its own authorization.
pub type HttpHopPolicy = dyn Fn(&Url, Option<&Url>, &[&Url], bool) -> bool + Send + Sync;

pub struct HttpBinding {
    pub endpoint: String,
    /// Endpoint/account-specific headers. Never forwarded to a redirect destination.
    pub headers: HeaderMap,
    pub allow_hop: Arc<HttpHopPolicy>,
    pub proxies: ProxyRouting,
}

/// Proxy configuration captured once by the Host. No automatic ambient fallback is permitted.
#[derive(Default)]
pub struct ProxyRouting {
    pub http: Option<Url>,
    pub https: Option<Url>,
    pub all: Option<Url>,
    pub no_proxy: Option<String>,
}

impl ProxyRouting {
    /// # Errors
    /// Refuses malformed configured proxies instead of silently routing directly.
    pub fn from_environment() -> Result<Self, owlagent_core::SafeFailure> {
        let read = |upper: Option<&str>, lower: &str| {
            std::env::var_os(lower)
                .or_else(|| upper.and_then(std::env::var_os))
                .map(|raw| raw.into_string().map_err(|_| super::denied()))
                .transpose()
        };
        let parse = |raw: Option<String>| {
            raw.filter(|s| !s.is_empty())
                .map(|s| Url::parse(&s))
                .transpose()
                .map_err(|_| super::denied())
        };
        Ok(Self {
            // Prevent CGI request metadata from configuring an outbound proxy.
            http: parse(read(
                std::env::var_os("REQUEST_METHOD")
                    .is_none()
                    .then_some("HTTP_PROXY"),
                "http_proxy",
            )?)?,
            https: parse(read(Some("HTTPS_PROXY"), "https_proxy")?)?,
            all: parse(read(Some("ALL_PROXY"), "all_proxy")?)?,
            no_proxy: read(Some("NO_PROXY"), "no_proxy")?,
        })
    }
}

pub(super) struct Http {
    session: std::sync::OnceLock<HeaderValue>,
    binding: HttpBinding,
    endpoint: Url,
    allowed_hosts: Option<BTreeSet<String>>,
    direct: Client,
    proxy_clients: [Option<Client>; 3],
    proxy_matcher: Matcher,
    access: PrivateNetworkAccess,
}

impl Http {
    pub fn new(
        binding: HttpBinding,
        allowed_hosts: Option<BTreeSet<String>>,
        access: PrivateNetworkAccess,
    ) -> Result<Self, Fault> {
        let endpoint = crate::egress::checked_url(&binding.endpoint, allowed_hosts.as_ref())
            .map_err(|_| Fault::Refused)?;
        if endpoint.fragment().is_some()
            || binding.headers.keys().any(|key| {
                let s = key.as_str();
                matches!(
                    s,
                    "host"
                        | "content-length"
                        | "connection"
                        | "transfer-encoding"
                        | "trailer"
                        | "upgrade"
                        | "proxy-authorization"
                        | "te"
                        | "accept"
                        | "content-type"
                ) || s.starts_with("mcp-")
            })
        {
            return Err(Fault::Refused);
        }
        let client = || {
            Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .retry(reqwest::retry::never())
                .no_proxy()
        };
        let direct = client()
            .dns_resolver(Arc::new(GuardedResolver(access)))
            .build()
            .map_err(|_| Fault::Refused)?;
        let policy = &binding.proxies;
        let mut proxy_matcher = Matcher::builder();
        if let Some(no_proxy) = &policy.no_proxy {
            proxy_matcher = proxy_matcher.no(no_proxy.as_str());
        }
        let mut proxy_clients = [None, None, None];
        for (index, configured) in [&policy.http, &policy.https, &policy.all]
            .into_iter()
            .enumerate()
        {
            if let Some(url) = configured {
                if !matches!(url.scheme(), "http" | "https") || url.host().is_none() {
                    return Err(Fault::Refused);
                }
                proxy_matcher = match index {
                    0 => proxy_matcher.http(url.as_str()),
                    1 => proxy_matcher.https(url.as_str()),
                    _ => proxy_matcher.all(url.as_str()),
                };
                let proxy = Proxy::all(url.clone()).map_err(|_| Fault::Refused)?;
                proxy_clients[index] =
                    Some(client().proxy(proxy).build().map_err(|_| Fault::Refused)?);
            }
        }
        Ok(Self {
            binding,
            endpoint,
            allowed_hosts,
            direct,
            proxy_clients,
            proxy_matcher: proxy_matcher.build(),
            session: std::sync::OnceLock::default(),
            access,
        })
    }

    fn record_session(&self, response: &Response) -> Result<(), Fault> {
        if let Some(session) = response.headers().get("mcp-session-id") {
            if session.is_empty()
                || session.len() > 1024
                || !session.as_bytes().iter().all(u8::is_ascii_graphic)
            {
                return Err(Fault::Invalid);
            }
            self.session
                .set(session.clone())
                .map_err(|_| Fault::Invalid)?;
        }
        Ok(())
    }

    pub async fn open(&self, request: Request, limits: &McpLimits) -> Result<Frames, Fault> {
        let payload = bytes(&request.value, limits.max_frame_bytes)?;
        let legacy = request.headers.contains_key("mcp-protocol-version");
        let mut wire_headers = request_headers(request.headers, &request.value)?;
        if legacy && let Some(session) = self.session.get() {
            wire_headers.insert("mcp-session-id", session.clone());
        }
        let mut url = self.endpoint.clone();
        let mut previous = None;
        let proxies = &self.binding.proxies;
        for hop in 0..=limits.max_redirects {
            // Once a redirect has been received, preserve possible prior dispatch.
            let refusal = if hop == 0 {
                Fault::Refused
            } else {
                Fault::Invalid
            };
            let destination = url.as_str().parse().map_err(|_| refusal)?;
            let (proxy, client) = if self.proxy_matcher.intercept(&destination).is_some() {
                let index = usize::from(url.scheme() == "https");
                let options = [&proxies.http, &proxies.https, &proxies.all];
                let index = if options[index].is_some() { index } else { 2 };
                (
                    options[index].as_ref(),
                    self.proxy_clients[index].as_ref().ok_or(refusal)?,
                )
            } else {
                (None, &self.direct)
            };
            let selected: Vec<_> = proxy.into_iter().collect();
            if !(self.binding.allow_hop)(&url, previous.as_ref(), &selected, proxy.is_none()) {
                return Err(refusal);
            }
            let denied = Fault::AddressDenied {
                dispatched: hop != 0,
            };
            let literal_access = if proxy.is_some() {
                PrivateNetworkAccess::AllowLocal
            } else {
                self.access
            };
            check_literal(&url, literal_access).map_err(|_| denied)?;
            let mut headers = wire_headers.clone();
            if hop == 0 {
                headers.extend(self.binding.headers.clone());
            }
            let response = client
                .post(url.clone())
                .headers(headers)
                .body(payload.clone())
                .send()
                .await
                .map_err(|error| {
                    if is_address_denied(&error) {
                        denied
                    } else {
                        Fault::Disconnected
                    }
                })?;
            if matches!(response.status().as_u16(), 401 | 403) {
                return Err(Fault::Invalid);
            }
            if response.status().is_redirection() {
                // A 3xx is not evidence that a mutation or task operation is safe to replay.
                if legacy || !request.allow_redirects || hop == limits.max_redirects {
                    return Err(Fault::Invalid);
                }
                let location = response
                    .headers()
                    .get(header::LOCATION)
                    .and_then(|raw| raw.to_str().ok())
                    .filter(|s| s.len() <= 4096)
                    .ok_or(Fault::Invalid)?;
                let next = crate::egress::redirect(&url, location, self.allowed_hosts.as_ref())
                    .map_err(|_| Fault::Invalid)?;
                if next.fragment().is_some() {
                    return Err(Fault::Invalid);
                }
                previous = Some(url);
                url = next;
                continue;
            }
            if legacy && request.value["method"] == "initialize" {
                self.record_session(&response)?;
            }
            if legacy && request.value["method"] == "notifications/initialized" {
                if response.status().as_u16() != 202 {
                    return Err(Fault::Invalid);
                }
                return Ok(Box::pin(futures_util::stream::empty()));
            }
            return frames(response, limits);
        }
        Err(Fault::Invalid)
    }
}

fn request_headers(mut wire_headers: HeaderMap, value: &Value) -> Result<HeaderMap, Fault> {
    let method = value["method"].as_str().ok_or(Fault::Refused)?;
    let params = &value["params"];
    let name = match method {
        "tools/call" => Some(&params["name"]),
        "resources/read" | "skills/get" => Some(&params["uri"]),
        "tasks/get" | "tasks/update" | "tasks/cancel" => Some(&params["taskId"]),
        _ => None,
    };
    if let Some(name) = name {
        wire_headers.insert("mcp-name", encoded(name.as_str().ok_or(Fault::Refused)?)?);
    }
    wire_headers.insert(
        "mcp-method",
        HeaderValue::from_str(method).map_err(|_| Fault::Refused)?,
    );
    wire_headers
        .entry("mcp-protocol-version")
        .or_insert(HeaderValue::from_static(PROTOCOL_VERSION));
    wire_headers.insert(
        header::ACCEPT,
        HeaderValue::from_static("application/json, text/event-stream"),
    );
    wire_headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    Ok(wire_headers)
}

fn frames(mut response: Response, limits: &McpLimits) -> Result<Frames, Fault> {
    let max_total = limits.max_response_bytes;
    let max_frame = limits.max_frame_bytes;
    let media = response
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split(';').next())
        .unwrap_or_default()
        .trim();
    if media.eq_ignore_ascii_case("application/json") {
        let expect_error = !response.status().is_success();
        Ok(Box::pin(once(async move {
            let mut body = Vec::new();
            while let Some(chunk) = response.chunk().await.map_err(|_| {
                if body.is_empty() {
                    Fault::Disconnected
                } else {
                    Fault::Invalid
                }
            })? {
                if chunk.len() > max_frame.min(max_total) - body.len() {
                    return Err(Fault::Invalid);
                }
                body.extend_from_slice(&chunk);
            }
            let parsed = serde_json::from_slice::<Value>(&body).map_err(|_| Fault::Invalid)?;
            if expect_error && parsed.get("error").is_none() {
                return Err(Fault::Invalid);
            }
            Ok(parsed)
        })))
    } else if media.eq_ignore_ascii_case("text/event-stream") && response.status().is_success() {
        let state = Sse {
            response,
            max_total,
            max_frame,
            received: 0,
            chunk: Bytes::new(),
            offset: 0,
            line: Vec::new(),
            data: Vec::new(),
            cr: false,
        };
        Ok(Box::pin(stream::unfold(Some(state), |state| async move {
            let mut state = state?;
            match state.next().await {
                Ok(Some(frame)) => Some((Ok(frame), Some(state))),
                Ok(None) => None,
                Err(error) => Some((Err(error), None)),
            }
        })))
    } else {
        Err(Fault::Invalid)
    }
}

struct Sse {
    response: Response,
    max_total: usize,
    max_frame: usize,
    received: usize,
    chunk: Bytes,
    offset: usize,
    line: Vec<u8>,
    data: Vec<u8>,
    cr: bool,
}

impl Sse {
    async fn next(&mut self) -> Result<Option<Value>, Fault> {
        loop {
            if self.offset == self.chunk.len() {
                let chunk = match self.response.chunk().await {
                    Ok(Some(chunk)) => chunk,
                    _ if !self.line.is_empty() || !self.data.is_empty() => {
                        return Err(Fault::Invalid);
                    }
                    Ok(None) => return Ok(None),
                    Err(_) => return Err(Fault::Disconnected),
                };
                if chunk.len() > self.max_total - self.received {
                    return Err(Fault::Invalid);
                }
                self.received += chunk.len();
                self.chunk = chunk;
                self.offset = 0;
                continue;
            }
            let byte = self.chunk[self.offset];
            self.offset += 1;
            if std::mem::replace(&mut self.cr, byte == b'\r') && byte == b'\n' {
                continue;
            }
            if matches!(byte, b'\r' | b'\n') {
                if self.line.is_empty() && !self.data.is_empty() {
                    let data = std::mem::take(&mut self.data);
                    return serde_json::from_slice(&data[..data.len() - 1])
                        .map(Some)
                        .map_err(|_| Fault::Invalid);
                }
                if let Some(data) = self.line.strip_prefix(b"data:") {
                    let data = data.strip_prefix(b" ").unwrap_or(data);
                    if data.len() >= self.max_frame - self.data.len() {
                        return Err(Fault::Invalid);
                    }
                    self.data.extend_from_slice(data);
                    self.data.push(b'\n');
                } else if self.line == b"data" {
                    if self.data.len() == self.max_frame {
                        return Err(Fault::Invalid);
                    }
                    self.data.push(b'\n');
                }
                self.line.clear();
            } else {
                if self.line.len() == self.max_frame {
                    return Err(Fault::Invalid);
                }
                self.line.push(byte);
            }
        }
    }
}

#[derive(Clone, Copy)]
enum Scalar {
    Integer,
    String,
    Boolean,
}

#[derive(Default)]
pub(super) struct Mirrored(Vec<(Vec<String>, HeaderName, Scalar)>);

impl Mirrored {
    pub fn compile(schema: &Value) -> Option<Self> {
        let mut paths = Self::default();
        paths.walk(schema, Some(&[]), &mut HashSet::new())?;
        Some(paths)
    }

    fn walk(
        &mut self,
        schema: &Value,
        path: Option<&[String]>,
        names: &mut HashSet<HeaderName>,
    ) -> Option<()> {
        if let Some(mark) = schema.get("x-mcp-header") {
            let path = path.filter(|p| !p.is_empty())?;
            let mark = mark
                .as_str()
                .filter(|name| !name.is_empty() && name.len() <= 128)?;
            let name = HeaderName::from_bytes(format!("mcp-param-{mark}").as_bytes()).ok()?;
            let scalar = match schema["type"].as_str()? {
                "integer" => Scalar::Integer,
                "string" => Scalar::String,
                "boolean" => Scalar::Boolean,
                _ => return None,
            };
            if !names.insert(name.clone()) {
                return None;
            }
            self.0.push((path.to_owned(), name, scalar));
        }
        match schema {
            Value::Object(object) => {
                for (key, value) in object {
                    if key == "properties" {
                        for (key, child) in value.as_object()? {
                            let next = path.map(|p| {
                                let mut v = p.to_owned();
                                v.push(key.clone());
                                v
                            });
                            self.walk(child, next.as_deref(), names)?;
                        }
                    } else if key != "x-mcp-header" {
                        self.walk(value, None, names)?;
                    }
                }
            }
            Value::Array(values) => {
                for value in values {
                    self.walk(value, None, names)?;
                }
            }
            _ => (),
        }
        Some(())
    }

    pub fn headers(&self, arguments: &Value) -> Result<HeaderMap, Fault> {
        let mut headers = HeaderMap::new();
        for (path, name, kind) in &self.0 {
            let Some(value) = path
                .iter()
                .try_fold(arguments, |value, key| value.get(key))
                .filter(|value| !value.is_null())
            else {
                continue;
            };
            let raw = match kind {
                Scalar::String => value.as_str().ok_or(Fault::Refused)?.to_owned(),
                Scalar::Boolean => value.as_bool().ok_or(Fault::Refused)?.to_string(),
                Scalar::Integer => {
                    // JSON Schema also treats a decimal representation such as 42.0 as integer.
                    let n = value
                        .as_f64()
                        .filter(|n| n.abs() < 9_007_199_254_740_992.0 && n.fract() == 0.0)
                        .ok_or(Fault::Refused)?;
                    if n == 0.0 {
                        "0".into()
                    } else {
                        format!("{n:.0}")
                    }
                }
            };
            let mut value = encoded(&raw)?;
            value.set_sensitive(true);
            headers.insert(name.clone(), value);
        }
        Ok(headers)
    }
}

fn encoded(value: &str) -> Result<HeaderValue, Fault> {
    let plain = !value.is_empty()
        && value.trim() == value
        && value
            .bytes()
            .all(|b| b == b'\t' || (b' '..=b'~').contains(&b))
        && !(value.starts_with("=?base64?") && value.ends_with("?="));
    if value.len() > 4096 {
        return Err(Fault::Refused);
    }
    if plain {
        HeaderValue::from_str(value)
    } else {
        HeaderValue::from_str(&format!("=?base64?{}?=", STANDARD.encode(value)))
    }
    .map_err(|_| Fault::Refused)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn parameter_headers_use_exact_reachable_scalar_paths() {
        let schema = json!({"properties":{"nested":{"properties":{
            "id":{"type":"integer","x-mcp-header":"ID"},
            "label":{"type":"string","x-mcp-header":"Label"}
        }}}});
        let mirror = Mirrored::compile(&schema).unwrap();
        let headers = mirror
            .headers(&json!({"nested":{"id":42.0,"label":" padded "}}))
            .ok()
            .unwrap();
        assert_eq!(headers["mcp-param-id"], "42");
        assert_eq!(headers["mcp-param-label"], "=?base64?IHBhZGRlZCA=?=");
        assert!(
            mirror
                .headers(&json!({"nested":{"id":9_007_199_254_740_992_u64}}))
                .is_err()
        );
        assert!(
            mirror
                .headers(&json!({"nested":{"id":null}}))
                .ok()
                .unwrap()
                .is_empty()
        );
        assert!(Mirrored::compile(&json!({"allOf":[schema]})).is_none());
    }
}
