//! Interactive, resource-bound OAuth for configured remote MCP servers.
mod browser;
mod discovery;

use super::{Source, endpoint};
use crate::{
    credentials::{login, store},
    files,
    http::{ApiResult, Shared, fail, require},
};
use anyhow::{Context, Result, ensure};
use axum::{
    Json, Router,
    extract::{Path, State},
    http::{HeaderMap, StatusCode as Code, header},
    response::{Html, IntoResponse, Response},
    routing::get,
};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use discovery::{AuthorizationMetadata, discover};
use owlagent::{
    core::PrivateNetworkAccess,
    model::adapters::{GuardedResolver, check_literal},
};
use owlagent_protocol::{LoginChallenge, McpOAuthLogin, McpOAuthStatus};
use reqwest::{Client, RequestBuilder};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::json;
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, HashMap},
    fs,
    path::{Path as FsPath, PathBuf},
    sync::{Arc, Mutex, Weak},
    time::Duration,
};
use subtle::ConstantTimeEq;
use tokio::{
    net::TcpListener,
    sync::{Mutex as AsyncMutex, oneshot},
};
use url::Url;

const CALLBACK: &str = "/oauth/callback";
const MAX_DOCUMENT: usize = 128 * 1024;

#[derive(Default)]
pub(super) struct OAuthStore {
    slots: Mutex<HashMap<String, Weak<AsyncMutex<Slot>>>>,
    browser: browser::Attempts,
}

#[derive(Default)]
struct Slot {
    login_id: Option<String>,
}

#[cfg(test)]
pub(crate) fn callback_fixture(
    app: &Shared,
    origin: &str,
    state: &str,
    expires: tokio::time::Instant,
) -> (axum::http::HeaderValue, oneshot::Receiver<Result<String>>) {
    app.mcp
        .oauth
        .browser
        .insert(
            CallbackBinding {
                redirect: Url::parse(origin)
                    .unwrap()
                    .join(browser::WEB_CALLBACK)
                    .unwrap(),
                state: state.into(),
                issuer: "https://issuer.invalid/tenant".into(),
                require_issuer: true,
            },
            expires,
        )
        .unwrap()
}

impl OAuthStore {
    fn slot(&self, id: &str) -> Arc<AsyncMutex<Slot>> {
        let mut slots = self.slots.lock().unwrap();
        if let Some(slot) = slots.get(id).and_then(Weak::upgrade) {
            return slot;
        }
        slots.retain(|_, slot| slot.strong_count() != 0);
        let slot = Arc::new(AsyncMutex::new(Slot::default()));
        slots.insert(id.to_owned(), Arc::downgrade(&slot));
        slot
    }
}

#[derive(Serialize, Deserialize)]
struct Grant {
    digest: String,
    resource: String,
    token_endpoint: String,
    client_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    client_secret: Option<String>,
    access_token: String,
    refresh_token: Option<String>,
    expires_at: Option<i64>,
    refresh_pending: bool,
}

#[derive(Deserialize)]
#[expect(
    clippy::struct_field_names,
    reason = "preserve the OAuth wire field names"
)]
struct Token {
    access_token: String,
    token_type: String,
    refresh_token: Option<String>,
    expires_in: Option<u64>,
}

impl Grant {
    fn update(&mut self, token: Token) -> Result<()> {
        ensure!(
            token.token_type.eq_ignore_ascii_case("bearer") && !token.access_token.is_empty(),
            "Invalid MCP bearer grant"
        );
        self.expires_at = token
            .expires_in
            .map(|secs| -> Result<i64> {
                time::OffsetDateTime::now_utc()
                    .unix_timestamp()
                    .checked_add(i64::try_from(secs)?)
                    .context("Invalid MCP token expiry")
            })
            .transpose()?;
        self.access_token = token.access_token;
        if let Some(refresh_token) = token.refresh_token {
            self.refresh_token = Some(refresh_token);
        }
        self.refresh_pending = false;
        Ok(())
    }

    fn expires_soon(&self) -> bool {
        self.expires_at
            .is_some_and(|exp| exp <= time::OffsetDateTime::now_utc().unix_timestamp() + 30)
    }
}

fn credential_path(root: &FsPath, id: &str) -> PathBuf {
    root.join("auth/mcp_oauth").join(format!("{id}.json"))
}

fn current_source(app: &Shared, id: &str) -> Result<Source> {
    let c = app.config.borrow();
    let config = c
        .resolved
        .root
        .mcp
        .get(id)
        .ok_or_else(|| fail(Code::NOT_FOUND))?;
    require(config.oauth.is_some(), Code::UNPROCESSABLE_ENTITY)?;
    Source::global(config)
}

pub(super) fn status(root: &FsPath, id: &str, source: &Source) -> McpOAuthStatus {
    if source.config.oauth.is_none() {
        return McpOAuthStatus::NotConfigured;
    }
    match store::read::<Grant>(&credential_path(root, id)) {
        Ok(grant)
            if grant.digest == source.digest
                && !grant.refresh_pending
                && (!grant.expires_soon() || grant.refresh_token.is_some()) =>
        {
            McpOAuthStatus::Authorized
        }
        _ => McpOAuthStatus::LoginRequired,
    }
}

pub(super) async fn access_token(app: &Shared, id: &str, source: &Source) -> Result<String> {
    ensure!(
        source.project_root.is_none(),
        "Project MCP OAuth is not supported"
    );
    let slot = app.mcp.oauth.slot(id);
    let _guard = slot.lock().await;
    let path = credential_path(&app.root, id);
    let mut grant: Grant = store::read(&path).context("MCP OAuth login required")?;
    ensure!(
        grant.digest == source.digest
            && !grant.refresh_pending
            && grant.resource == endpoint(&source.config)?.as_str(),
        "MCP OAuth login required"
    );
    if grant.expires_soon() {
        let target = https_url(&grant.token_endpoint)?;
        refresh_grant(&path, &mut grant, client()?.post(target)).await?;
    }
    Ok(grant.access_token)
}

async fn refresh_grant(path: &FsPath, grant: &mut Grant, request: RequestBuilder) -> Result<()> {
    ensure!(!grant.refresh_pending, "MCP OAuth login required");
    let refresh = grant
        .refresh_token
        .as_deref()
        .context("MCP OAuth login required")?;
    // Once a refresh may leave this process, no one can replay the old grant.
    grant.refresh_pending = true;
    store::write(path, &grant)?;
    let token = document(grant.token_request(
        request,
        vec![
            ("grant_type", "refresh_token"),
            ("refresh_token", refresh),
            ("resource", grant.resource.as_str()),
        ],
    ))
    .await?;
    grant.update(token)?;
    store::write(path, &grant)
}

impl Grant {
    fn token_request<'a>(
        &'a self,
        request: RequestBuilder,
        mut form: Vec<(&'a str, &'a str)>,
    ) -> RequestBuilder {
        if let Some(secret) = &self.client_secret {
            let encode = |part: &str| {
                url::form_urlencoded::byte_serialize(part.as_bytes()).collect::<String>()
            };
            request
                .basic_auth(encode(&self.client_id), Some(encode(secret)))
                .form(&form)
        } else {
            form.push(("client_id", &self.client_id));
            request.form(&form)
        }
    }
}

#[derive(Deserialize)]
struct Registration {
    client_id: String,
    client_secret: Option<String>,
    token_endpoint_auth_method: Option<String>,
}

struct Pending {
    client: Client,
    authorization_url: Url,
    callback: CallbackBinding,
    verifier: String,
    grant: Grant,
}

#[derive(Clone)]
struct CallbackBinding {
    redirect: Url,
    issuer: String,
    require_issuer: bool,
    state: String,
}

fn client() -> Result<Client> {
    // Credential-bearing discovery and exchanges never follow redirects or use ambient proxies.
    Ok(Client::builder()
        .no_proxy()
        .https_only(true)
        .redirect(reqwest::redirect::Policy::none())
        .retry(reqwest::retry::never())
        .dns_resolver(Arc::new(GuardedResolver(PrivateNetworkAccess::Deny)))
        .timeout(Duration::from_secs(15))
        .build()?)
}

fn https_url(raw: &str) -> Result<Url> {
    let url = Url::parse(raw)?;
    ensure!(
        url.scheme() == "https"
            && url.has_host()
            && url.username().is_empty()
            && url.password().is_none()
            && url.fragment().is_none(),
        "Invalid MCP OAuth HTTPS endpoint"
    );
    check_literal(&url, PrivateNetworkAccess::Deny)?;
    Ok(url)
}

async fn document<T: DeserializeOwned>(request: RequestBuilder) -> Result<T> {
    let response = request.send().await?;
    ensure!(
        response.status().is_success(),
        "MCP OAuth endpoint returned {}",
        response.status()
    );
    decode_document(response).await
}

async fn decode_document<T: DeserializeOwned>(mut response: reqwest::Response) -> Result<T> {
    let mut bytes = Vec::new();
    while let Some(chunk) = response.chunk().await? {
        ensure!(
            bytes.len() + chunk.len() <= MAX_DOCUMENT,
            "MCP OAuth response too large"
        );
        bytes.extend_from_slice(&chunk);
    }
    Ok(serde_json::from_slice(&bytes)?)
}

fn random() -> Result<String> {
    let mut bytes = [0; 32];
    getrandom::fill(&mut bytes).map_err(|_| anyhow::anyhow!("MCP OAuth randomness unavailable"))?;
    Ok(URL_SAFE_NO_PAD.encode(bytes))
}

impl Pending {
    async fn begin(
        client: Client,
        source: Source,
        headers: HeaderMap,
        redirect: Url,
    ) -> Result<Self> {
        let resource = https_url(endpoint(&source.config)?.as_str())?;
        let discovered = discover(&client, &resource, headers).await?;
        let AuthorizationMetadata {
            issuer,
            authorization_endpoint,
            token_endpoint,
            registration_endpoint,
            authorization_response_iss_parameter_supported,
            ..
        } = &discovered.auth;
        let mut authorization_url = https_url(authorization_endpoint)?;
        let token_endpoint = https_url(token_endpoint)?;
        let method = discovered.auth.registration_method()?;
        let registration: Registration = document(client.post(https_url(registration_endpoint)?).json(&json!({
            "client_name":"OwlAgent", "application_type":if redirect.path() == browser::WEB_CALLBACK { "web" } else { "native" },
            "redirect_uris":[redirect.as_str()], "grant_types":discovered.grant_types(),
            "response_types":["code"], "token_endpoint_auth_method":method,
        }))).await?;
        ensure!(
            !registration.client_id.is_empty(),
            "Invalid MCP OAuth client ID"
        );
        let client_secret = match registration
            .token_endpoint_auth_method
            .as_deref()
            .unwrap_or(method)
        {
            "none" => None,
            "client_secret_basic" => Some(
                registration
                    .client_secret
                    .filter(|secret| !secret.is_empty())
                    .context("MCP OAuth client secret missing")?,
            ),
            _ => anyhow::bail!("Unsupported MCP OAuth registration"),
        };
        let scope = discovered.scope(source.config.oauth.and_then(|c| c.scope));
        let state = random()?;
        let verifier = random()?;
        let challenge = URL_SAFE_NO_PAD.encode(Sha256::digest(verifier.as_bytes()));
        {
            let mut query = authorization_url.query_pairs_mut();
            query.extend_pairs([
                ("response_type", "code"),
                ("client_id", &registration.client_id),
                ("redirect_uri", redirect.as_str()),
                ("resource", resource.as_str()),
                ("state", &state),
                ("code_challenge", &challenge),
                ("code_challenge_method", "S256"),
            ]);
            if !scope.is_empty() {
                query.append_pair("scope", &scope);
            }
        }
        Ok(Self {
            client,
            authorization_url,
            callback: CallbackBinding {
                redirect,
                issuer: issuer.clone(),
                require_issuer: *authorization_response_iss_parameter_supported,
                state,
            },
            verifier,
            grant: Grant {
                digest: source.digest,
                resource: resource.into(),
                token_endpoint: token_endpoint.into(),
                client_id: registration.client_id,
                client_secret,
                access_token: String::new(),
                refresh_token: None,
                expires_at: None,
                refresh_pending: false,
            },
        })
    }

    async fn exchange(mut self, code: &str) -> Result<Grant> {
        let token = document(self.grant.token_request(
            self.client.post(self.grant.token_endpoint.clone()),
            vec![
                ("grant_type", "authorization_code"),
                ("code", code),
                ("redirect_uri", self.callback.redirect.as_str()),
                ("code_verifier", &self.verifier),
                ("resource", self.grant.resource.as_str()),
            ],
        ))
        .await?;
        self.grant.update(token)?;
        Ok(self.grant)
    }
}

enum CallbackResponse {
    Code(String),
    Denied,
    Rejected,
}

impl CallbackResponse {
    fn into_code(self) -> Result<String> {
        match self {
            Self::Code(code) => Ok(code),
            Self::Denied => anyhow::bail!("MCP OAuth authorization rejected: access_denied"),
            Self::Rejected => anyhow::bail!("MCP OAuth authorization rejected"),
        }
    }
}

impl CallbackBinding {
    fn code(&self, raw: &str) -> Result<String> {
        self.response(raw)?.into_code()
    }

    fn response(&self, raw: &str) -> Result<CallbackResponse> {
        ensure!(raw.len() <= 8192, "Invalid MCP OAuth callback");
        let mut next = Url::parse(raw)?;
        let mut params = BTreeMap::new();
        for (key, value) in next.query_pairs() {
            ensure!(
                params
                    .insert(key.into_owned(), value.into_owned())
                    .is_none(),
                "Duplicate MCP OAuth callback parameter"
            );
        }
        next.set_query(None);
        let state = params.remove("state").context("Missing MCP OAuth state")?;
        ensure!(
            next == self.redirect && bool::from(state.as_bytes().ct_eq(self.state.as_bytes())),
            "Invalid MCP OAuth callback"
        );
        ensure!(
            params
                .get("iss")
                .map_or(!self.require_issuer, |issuer| issuer == &self.issuer),
            "MCP OAuth callback issuer mismatch"
        );
        if let Some(error) = params.remove("error") {
            ensure!(
                !error.is_empty() && !params.contains_key("code"),
                "Invalid MCP OAuth failure response"
            );
            return Ok(if error == "access_denied" {
                CallbackResponse::Denied
            } else {
                CallbackResponse::Rejected
            });
        }
        params
            .remove("code")
            .filter(|s| !s.is_empty())
            .map(CallbackResponse::Code)
            .context("Missing MCP OAuth code")
    }
}

async fn loopback(listener: TcpListener, pending: CallbackBinding) -> Result<String> {
    let (send, receive) = oneshot::channel();
    let send = Arc::new(Mutex::new(Some(send)));
    let router = Router::new().route(
        CALLBACK,
        get(move |uri: axum::http::Uri| {
            let send = send.clone();
            let pending = pending.clone();
            async move {
                let full = format!("{}?{}", pending.redirect, uri.query().unwrap_or_default());
                let mut send = send.lock().unwrap();
                match (pending.code(&full), send.as_ref()) {
                    (Ok(code), Some(_)) => {
                        let _ = send.take().unwrap().send(code);
                        (
                            Code::OK,
                            Html("Authorization response received. Return to OwlAgent."),
                        )
                    }
                    _ => (Code::BAD_REQUEST, Html("Invalid authorization response.")),
                }
            }
        }),
    );
    tokio::select! {
        result = receive => Ok(result?),
        result = std::future::IntoFuture::into_future(axum::serve(listener, router)) => {
            result?;
            anyhow::bail!("MCP OAuth callback listener stopped")
        }
    }
}

pub(crate) fn public_routes() -> Router<Shared> {
    Router::new().route(
        browser::WEB_CALLBACK,
        get(browser::callback).head(|| async { Code::METHOD_NOT_ALLOWED }),
    )
}

#[expect(
    clippy::too_many_lines,
    reason = "one login setup and task registration transaction"
)]
pub(super) async fn start(
    State(app): State<Shared>,
    Path(id): Path<String>,
    headers: HeaderMap,
    Json(input): Json<McpOAuthLogin>,
) -> ApiResult<Response> {
    let web = input.flow == "web";
    require(
        web || matches!(input.flow.as_str(), "loopback" | "paste"),
        Code::BAD_REQUEST,
    )?;
    let source = current_source(&app, &id)?;
    let transport_headers = source.transport_headers(&app)?;
    let (listen, redirect) = if web {
        (None, browser::redirect(&app, &headers).map_err(fail)?)
    } else {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .context("MCP OAuth listener")?;
        let redirect = Url::parse(&format!(
            "http://{}{CALLBACK}",
            listener.local_addr().context("MCP OAuth address")?
        ))
        .context("callback URL")?;
        ((input.flow == "loopback").then_some(listener), redirect)
    };
    let slot = app.mcp.oauth.slot(&id);
    let mut owner = slot.lock().await;
    let pending = tokio::time::timeout(
        Duration::from_secs(25),
        Pending::begin(client()?, source, transport_headers, redirect),
    )
    .await
    .map_err(|_| fail(Code::GATEWAY_TIMEOUT))?
    .map_err(|_| fail(Code::BAD_GATEWAY))?;
    let ttl = if web {
        browser::TTL
    } else {
        Duration::from_mins(15)
    };
    let ticket = login::begin_session_for(&app.credentials, !web, ttl)?;
    let consent_state = pending.callback.state.clone();
    let (cookie, web_response) = if web {
        let (cookie, receive) = app
            .mcp
            .oauth
            .browser
            .insert(pending.callback.clone(), ticket.expires)?;
        (Some(cookie), Some(receive))
    } else {
        (None, None)
    };
    owner.login_id = Some(ticket.id.clone());
    drop(owner);
    let authorization_url = pending.authorization_url.to_string();
    let login_id = ticket.id.clone();
    let state = app.clone();
    app.tasks.spawn(async move {
        let binding = pending.callback.clone();
        let callback = async {
            if let Some(response) = web_response {
                response.await?
            } else if let Some(listener) = listen {
                tokio::select! {
                    text = ticket.paste => binding.code(&text?),
                    code = loopback(listener, binding.clone()) => code,
                }
            } else {
                binding.code(&ticket.paste.await?)
            }
        };
        let settle = async {
            let code = callback.await?;
            let mut owner = slot.lock().await;
            ensure!(owner.login_id.as_ref() == Some(&ticket.id), "MCP OAuth login was superseded");
            ensure!(current_source(&state, &id)?.digest == pending.grant.digest, "MCP configuration changed");
            let grant = pending.exchange(&code).await?;
            ensure!(current_source(&state, &id)?.digest == grant.digest, "MCP configuration changed");
            let path = credential_path(&state.root, &id);
            files::private_dir(path.parent().context("MCP OAuth directory")?)?;
            store::write(&path, &grant)?;
            owner.login_id = None;
            Ok::<_, anyhow::Error>(())
        };
        let completed = tokio::select! {
            () = state.stop.cancelled() => false,
            result = tokio::time::timeout_at(ticket.expires, settle) => matches!(result, Ok(Ok(()))),
        };
        if web { state.mcp.oauth.browser.remove(&consent_state); }
        login::finish_session(&state.credentials, &ticket.id, if completed {
            json!({"status":"complete", "mcp_server_id":id})
        } else { json!({"status":"failed"}) });
        state.hub.invalidate("mcp", &id);
    });
    let mut response = Json(LoginChallenge {
        session_id: login_id,
        authorization_url: Some(authorization_url),
        expires_in: ttl.as_secs(),
        verification_uri: None,
        verification_uri_complete: None,
        user_code: None,
    })
    .into_response();
    if let Some(cookie) = cookie {
        response.headers_mut().insert(header::SET_COOKIE, cookie);
    }
    Ok(response)
}

pub(super) async fn logout(State(app): State<Shared>, Path(id): Path<String>) -> ApiResult<Code> {
    require(crate::config::valid_id(&id), Code::BAD_REQUEST)?;
    let slot = app.mcp.oauth.slot(&id);
    let mut owner = slot.lock().await;
    owner.login_id = None;
    match fs::remove_file(credential_path(&app.root, &id)) {
        Ok(()) => (),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => (),
        Err(error) => return Err(anyhow::Error::from(error).into()),
    }
    app.hub.invalidate("mcp", &id);
    Ok(Code::NO_CONTENT)
}

#[cfg(test)]
mod tests {
    use super::*;
    use discovery::{bearer_parameter, metadata_url};
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[test]
    fn metadata_endpoints_and_callback_are_bound_to_the_original_resource_and_issuer() {
        let issuer = Url::parse("https://auth.example/tenant").unwrap();
        assert_eq!(
            metadata_url(&issuer, "oauth-authorization-server").as_str(),
            "https://auth.example/.well-known/oauth-authorization-server/tenant"
        );
        assert_eq!(
            bearer_parameter(
                "Bearer resource_metadata=\"https://resource.example/.well-known/protected\", scope=\"search read\"",
                "scope"
            ),
            Some("search read")
        );
        let binding = CallbackBinding {
            redirect: Url::parse("http://127.0.0.1:12345/oauth/callback").unwrap(),
            issuer: issuer.to_string(),
            require_issuer: true,
            state: "original-state".into(),
        };
        let raw = format!(
            "{}?state=original-state&code=test-code&iss={issuer}",
            binding.redirect
        );
        assert_eq!(binding.code(&raw).unwrap(), "test-code");
        assert!(binding.code(&format!("{raw}&state=other")).is_err());
        assert!(binding.code(&raw.replace("12345", "12346")).is_err());
        assert!(
            binding
                .code(&raw.replace("original-state", "unknown-state"))
                .is_err()
        );
        assert!(
            binding
                .code(&raw.replace("auth.example", "elsewhere.example"))
                .is_err()
        );
        assert!(https_url("http://resource.example/mcp").is_err());
        assert!(https_url("https://127.0.0.1/mcp").is_err());
    }

    #[tokio::test]
    async fn uncertain_refresh_is_durable_and_never_replayed() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("peer.json");
        let calls = Arc::new(AtomicUsize::new(0));
        let app_path = path.clone();
        let app_calls = calls.clone();
        let app = Router::new().route(
            "/token",
            axum::routing::post(move |body: axum::body::Bytes| {
                let path = app_path.clone();
                let calls = app_calls.clone();
                async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    let grant: Grant = store::read(&path).unwrap();
                    assert!(grant.refresh_pending);
                    let form: BTreeMap<_, _> =
                        url::form_urlencoded::parse(&body).into_owned().collect();
                    assert_eq!(form["resource"], "https://resource.example/mcp");
                    assert_eq!(form["refresh_token"], "old-test-refresh");
                    Code::BAD_GATEWAY
                }
            }),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/token", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await });
        let mut grant = Grant {
            digest: "config".into(),
            resource: "https://resource.example/mcp".into(),
            token_endpoint: "https://auth.example/token".into(),
            client_id: "test-client".into(),
            client_secret: None,
            access_token: "old-test-access".into(),
            refresh_token: Some("old-test-refresh".into()),
            expires_at: Some(0),
            refresh_pending: false,
        };
        store::write(&path, &grant).unwrap();
        let client = Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(5))
            .build()
            .unwrap();
        assert!(
            refresh_grant(&path, &mut grant, client.post(&url))
                .await
                .is_err()
        );
        let mut recovered: Grant = store::read(&path).unwrap();
        assert!(recovered.refresh_pending);
        assert!(
            refresh_grant(&path, &mut recovered, client.post(&url))
                .await
                .is_err()
        );
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        server.abort();
        let _ = server.await;
    }
}
