//! The interactive grant channel is separate from model traffic and Host HTTP clients.
use crate::{
    Transport,
    adapters::{EndpointPolicy, endpoint::scoped_client},
    discovery::{DEADLINE, checked_url, read_json},
};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD as B64};
use reqwest::{Client, RequestBuilder, StatusCode, Url, header::HeaderMap};
use ring::{
    digest,
    rand::{SecureRandom, SystemRandom},
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    collections::BTreeMap,
    net::{IpAddr, SocketAddr},
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    time::{Instant, timeout, timeout_at},
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum LoginError {
    #[error("invalid OAuth configuration or destination")]
    Invalid,
    #[error("invalid OAuth callback")]
    Callback,
    #[error("authorization has expired or was consumed")]
    Expired,
    #[error("authorization denied")]
    Denied,
    #[error("device authorization unsupported")]
    Unsupported,
    #[error("OAuth request failed")]
    Transport,
    #[error("invalid authorization response")]
    Malformed,
    #[error("identity verification failed")]
    Identity,
    #[error("new authorization consent required")]
    ReconsentRequired,
    #[error("sign in again")]
    Reauthenticate,
}
pub(super) type Result<T> = std::result::Result<T, LoginError>;
pub(super) use LoginError::{Identity, Invalid, Malformed};

/// Production endpoints are fixed. A test instance routes every protocol channel to one literal loopback server.
#[derive(Clone)]
pub struct OAuthClient {
    local: Option<SocketAddr>,
    pub(super) http: Client,
}
impl OAuthClient {
    /// # Errors
    /// Fails if the isolated TLS client cannot be constructed.
    pub fn new() -> Result<Self> {
        Self::build(None)
    }
    /// Explicit development opt-in. Never pass production credentials to this instance.
    /// # Errors
    /// Rejects non-loopback addresses or a zero port.
    pub fn loopback(addr: SocketAddr) -> Result<Self> {
        if !addr.ip().is_loopback() || addr.port() == 0 {
            return Err(Invalid);
        }
        Self::build(Some(addr))
    }
    fn build(local: Option<SocketAddr>) -> Result<Self> {
        let http = scoped_client(&Self::policy_for(local), Transport::Http).map_err(|_| Invalid)?;
        Ok(Self { local, http })
    }
    fn policy_for(local: Option<SocketAddr>) -> EndpointPolicy {
        let mut policy = EndpointPolicy::default();
        if local.is_some() {
            policy.allow_loopback_cleartext = true;
            policy.private_network_access = owlagent_core::PrivateNetworkAccess::AllowLocal;
        }
        policy
    }
    pub(super) fn policy(&self) -> EndpointPolicy {
        Self::policy_for(self.local)
    }
    pub(super) fn url(&self, raw: &str) -> Result<Url> {
        let url = checked_url(raw, &self.policy()).map_err(|_| Invalid)?;
        if let Some(addr) = self.local {
            let local = format!("http://{addr}");
            if url.scheme() == "http" && url.origin().ascii_serialization() != local {
                return Err(Invalid);
            }
            return Url::parse(&format!("{local}{}", url.path())).map_err(|_| Invalid);
        }
        Ok(url)
    }
    pub(super) async fn get(&self, raw: &str) -> Result<Value> {
        send(self.http.get(self.url(raw)?)).await?.success()
    }
    pub(super) fn form(&self, raw: &str, fields: &[(&str, &str)]) -> Result<RequestBuilder> {
        Ok(self.http.post(self.url(raw)?).form(fields))
    }
    pub(super) fn json(&self, raw: &str, body: &Value) -> Result<RequestBuilder> {
        Ok(self
            .http
            .post(self.url(raw)?)
            .header("content-type", "application/json")
            .body(body.to_string()))
    }
}

pub(super) struct Reply {
    pub status: StatusCode,
    pub headers: HeaderMap,
    pub body: Value,
}
impl Reply {
    pub fn success(self) -> Result<Value> {
        match self.body["error"].as_str() {
            Some("access_denied" | "authorization_declined") => Err(LoginError::Denied),
            Some("expired_token" | "device_code_expired") => Err(LoginError::Expired),
            Some(
                "invalid_grant"
                | "invalid_dpop_proof"
                | "bad_refresh_token"
                | "expired_refresh_token",
            ) => Err(LoginError::Reauthenticate),
            None if self.status == StatusCode::OK
                && self.body.is_object()
                && self.body.get("error").is_none() =>
            {
                Ok(self.body)
            }
            _ => Err(Malformed),
        }
    }
}
pub(super) async fn send(request: RequestBuilder) -> Result<Reply> {
    timeout(DEADLINE, async {
        let response = request
            .header(
                "user-agent",
                concat!("owlagent/", env!("CARGO_PKG_VERSION")),
            )
            .header("accept", "application/json")
            .send()
            .await
            .map_err(|_| LoginError::Transport)?;
        let status = response.status();
        if !matches!(status.as_u16(), 200 | 400 | 401 | 403 | 404) {
            return Err(LoginError::Transport);
        }
        let headers = response.headers().clone();
        let body = if matches!(status.as_u16(), 403 | 404) {
            Value::Null
        } else {
            read_json(response).await.map_err(|_| Malformed)?
        };
        Ok(Reply {
            status,
            headers,
            body,
        })
    })
    .await
    .map_err(|_| LoginError::Transport)?
}

pub(super) fn required<'a>(doc: &'a Value, key: &str) -> Result<&'a str> {
    doc[key]
        .as_str()
        .filter(|s| !s.trim().is_empty())
        .ok_or(Malformed)
}
pub(super) fn positive(value: &Value) -> Result<u64> {
    value.as_u64().filter(|n| *n > 0).ok_or(Malformed)
}
pub(super) fn expiry(value: &Value) -> Result<SystemTime> {
    SystemTime::now()
        .checked_add(Duration::from_secs(positive(value)?))
        .ok_or(Malformed)
}
pub(super) fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}
pub(super) fn random() -> Result<String> {
    let mut bytes = [0; 32];
    SystemRandom::new().fill(&mut bytes).map_err(|_| Invalid)?;
    Ok(B64.encode(bytes))
}
pub(super) fn sha256(text: &str) -> String {
    B64.encode(digest::digest(&digest::SHA256, text.as_bytes()))
}

#[derive(Serialize, Deserialize)]
pub(super) struct Pkce {
    pub redirect: String,
    state: String,
    pub nonce: String,
    pub verifier: String,
    deadline: u64,
}
impl Pkce {
    pub fn new(redirect: String) -> Result<Self> {
        callback_address(&redirect)?;
        Ok(Self {
            redirect,
            state: random()?,
            nonce: random()?,
            verifier: random()?,
            deadline: now() + 600,
        })
    }
    pub fn authorize(&self, mut url: Url, id: &str, scope: &str) -> Url {
        url.query_pairs_mut().extend_pairs([
            ("response_type", "code"),
            ("client_id", id),
            ("redirect_uri", &self.redirect),
            ("scope", scope),
            ("state", &self.state),
            ("nonce", &self.nonce),
            ("code_challenge", &sha256(&self.verifier)),
            ("code_challenge_method", "S256"),
        ]);
        url
    }
    fn remaining(&self) -> Result<Duration> {
        let seconds = self.deadline.saturating_sub(now());
        if !(1..=600).contains(&seconds) {
            return Err(LoginError::Expired);
        }
        Ok(Duration::from_secs(seconds))
    }
    pub fn callback(&self, url: &str) -> Result<BTreeMap<String, String>> {
        self.remaining()?;
        let error = LoginError::Callback;
        if url.len() > 16_384
            || url.contains('#')
            || url.chars().any(char::is_whitespace)
            || url.split_once('?').map(|(base, _)| base) != Some(&self.redirect)
        {
            return Err(error);
        }
        let mut params = BTreeMap::new();
        for (key, value) in Url::parse(url).map_err(|_| error)?.query_pairs() {
            if params
                .insert(key.into_owned(), value.into_owned())
                .is_some()
            {
                return Err(error);
            }
        }
        if params.get("state") != Some(&self.state) {
            return Err(error);
        }
        if params.contains_key("error") {
            return Err(LoginError::Denied);
        }
        if params.get("code").is_none_or(|v| v.trim().is_empty()) {
            return Err(error);
        }
        Ok(params)
    }
    pub fn consume(&mut self) {
        self.deadline = 0;
    }
    pub fn form<'a>(&'a self, id: &'a str, code: &'a str) -> Vec<(&'static str, &'a str)> {
        vec![
            ("client_id", id),
            ("grant_type", "authorization_code"),
            ("code", code),
            ("code_verifier", &self.verifier),
            ("redirect_uri", &self.redirect),
        ]
    }
    pub async fn receive(&self) -> Result<String> {
        let (addr, authority) = callback_address(&self.redirect)?;
        timeout(self.remaining()?, async {
            let listener = TcpListener::bind(addr).await.map_err(|_| Invalid)?;
            let (mut socket, _) = listener.accept().await.map_err(|_| LoginError::Callback)?;
            drop(listener);
            let mut bytes = vec![0; 16_384];
            let mut len = 0;
            while !bytes[..len].windows(4).any(|w| w == b"\r\n\r\n") {
                let n = socket.read(&mut bytes[len..]).await.map_err(|_| LoginError::Callback)?;
                if n == 0 {
                    return Err(LoginError::Callback);
                }
                len += n;
            }
            let mut lines = std::str::from_utf8(&bytes[..len]).map_err(|_| LoginError::Callback)?.lines();
            let target = lines.next()
                .and_then(|s| s.strip_prefix("GET "))
                .and_then(|s| s.strip_suffix(" HTTP/1.1"))
                .ok_or(LoginError::Callback)?;
            let mut hosts = lines.take_while(|s| !s.is_empty())
                .filter_map(|s| s.split_once(':'))
                .filter(|(name, _)| name.eq_ignore_ascii_case("host"));
            if hosts.next().map(|(_, v)| v.trim()) != Some(authority.as_str()) || hosts.next().is_some() {
                return Err(LoginError::Callback);
            }
            let url = format!("http://{authority}{target}");
            self.callback(&url)?;
            let response: &[u8] = b"HTTP/1.1 200 OK\r\nCache-Control: no-store\r\nConnection: close\r\nContent-Length: 0\r\n\r\n";
            let _ = socket.write_all(response).await;
            Ok(url)
        }).await.map_err(|_| LoginError::Expired)?
    }
}
fn callback_address(redirect: &str) -> Result<(SocketAddr, String)> {
    let url = Url::parse(redirect).map_err(|_| Invalid)?;
    let port = url.port().filter(|port| *port != 0).ok_or(Invalid)?;
    let host = url.host_str().ok_or(Invalid)?;
    let ip = if host == "localhost" {
        IpAddr::from([127, 0, 0, 1])
    } else {
        host.trim_matches(['[', ']'])
            .parse::<IpAddr>()
            .map_err(|_| Invalid)?
    };
    let authority = format!("{host}:{port}");
    if !ip.is_loopback() || redirect != format!("http://{authority}{}", url.path()) {
        return Err(Invalid);
    }
    Ok((SocketAddr::new(ip, port), authority))
}

/// Public projection of a short-lived device challenge. The device grant stays in the flow.
pub struct DeviceChallenge {
    pub user_code: String,
    pub verification_uri: String,
    pub verification_uri_complete: Option<String>,
    pub interval: Duration,
    pub expires_at: Instant,
    pub(super) device_code: String,
}
impl DeviceChallenge {
    pub(super) fn parse(doc: &Value, codex: bool, client: &OAuthClient) -> Result<Self> {
        let seconds = if codex {
            900
        } else {
            positive(&doc["expires_in"])?.min(3600)
        };
        let interval = match doc.get("interval") {
            None => 5,
            Some(Value::String(s)) if codex => {
                s.parse::<u64>().ok().filter(|i| *i > 0).ok_or(Malformed)?
            }
            Some(value) => positive(value)?,
        };
        let user_code = required(doc, "user_code")?;
        if user_code.len() > 128
            || !user_code
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || c == b'-')
        {
            return Err(Malformed);
        }
        let verify = |raw: &str| {
            let url = Url::parse(raw).map_err(|_| Invalid)?;
            if !url.username().is_empty()
                || url.password().is_some()
                || url.fragment().is_some()
                || url.host().is_none()
                || raw.len() > 4096
                || !(url.scheme() == "https"
                    || client.local.is_some_and(|addr| {
                        url.origin().ascii_serialization() == format!("http://{addr}")
                    }))
            {
                return Err(Invalid);
            }
            Ok(raw.to_owned())
        };
        Ok(Self {
            user_code: user_code.to_owned(),
            verification_uri: if codex {
                "https://auth.openai.com/codex/device".into()
            } else {
                verify(required(doc, "verification_uri")?)?
            },
            verification_uri_complete: doc
                .get("verification_uri_complete")
                .map(|v| verify(v.as_str().ok_or(Malformed)?))
                .transpose()?,
            interval: Duration::from_secs(interval.min(seconds)),
            expires_at: Instant::now() + Duration::from_secs(seconds),
            device_code: required(
                doc,
                if codex {
                    "device_auth_id"
                } else {
                    "device_code"
                },
            )?
            .to_owned(),
        })
    }
    pub(super) async fn poll(
        &self,
        client: &OAuthClient,
        endpoint: &str,
        id: &str,
    ) -> Result<Value> {
        timeout_at(self.expires_at, async {
            let mut interval = self.interval;
            loop {
                tokio::time::sleep(interval).await;
                if Instant::now() >= self.expires_at {
                    return Err(LoginError::Expired);
                }
                let reply = send(client.form(
                    endpoint,
                    &[
                        ("client_id", id),
                        ("device_code", &self.device_code),
                        ("grant_type", "urn:ietf:params:oauth:grant-type:device_code"),
                    ],
                )?)
                .await?;
                match reply.body["error"].as_str() {
                    Some("authorization_pending") => (),
                    Some("slow_down") => interval += Duration::from_secs(5),
                    _ => return reply.success(),
                }
            }
        })
        .await
        .map_err(|_| LoginError::Expired)?
    }
}

/// Static provider URLs are release-owned constants, never supplied by a callback.
pub(super) fn fixed(raw: &'static str) -> Url {
    Url::parse(raw).expect("fixed OAuth endpoint")
}
