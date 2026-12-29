//! Interactive, resource-bound OAuth for configured remote MCP servers.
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
    http::StatusCode as Code,
    response::Html,
    routing::get,
};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use owlagent::{
    core::PrivateNetworkAccess,
    model::adapters::{GuardedResolver, check_literal},
};
use owlagent_protocol::{LoginChallenge, McpOAuthLogin, McpOAuthStatus};
use reqwest::{Client, RequestBuilder, header::WWW_AUTHENTICATE};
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
}

#[derive(Default)]
struct Slot {
    login_id: Option<String>,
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
    let token = document(request.form(&[
        ("grant_type", "refresh_token"),
        ("refresh_token", refresh),
        ("client_id", &grant.client_id),
        ("resource", grant.resource.as_str()),
    ]))
    .await?;
    grant.update(token)?;
    store::write(path, &grant)
}

#[derive(Deserialize)]
struct ResourceMetadata {
    resource: String,
    authorization_servers: Vec<String>,
    #[serde(default)]
    scopes_supported: Vec<String>,
}

#[derive(Deserialize)]
struct AuthorizationMetadata {
    issuer: String,
    authorization_endpoint: String,
    token_endpoint: String,
    registration_endpoint: String,
    code_challenge_methods_supported: Vec<String>,
    #[serde(default)]
    authorization_response_iss_parameter_supported: bool,
}

#[derive(Deserialize)]
struct Registration {
    client_id: String,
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
    let mut response = request.send().await?;
    ensure!(
        response.status().is_success(),
        "MCP OAuth endpoint returned {}",
        response.status()
    );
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

fn bearer_parameter<'a>(header: &'a str, name: &str) -> Option<&'a str> {
    let (scheme, params) = header.split_once(' ')?;
    if !scheme.eq_ignore_ascii_case("bearer") {
        return None;
    }
    params.split(',').find_map(|part| {
        let (key, value) = part.trim().split_once('=')?;
        key.trim()
            .eq_ignore_ascii_case(name)
            .then(|| value.trim().trim_matches('"'))
    })
}

fn metadata_url(base: &Url, kind: &str) -> Url {
    let mut url = base.clone();
    let suffix = if base.path() == "/" { "" } else { base.path() };
    url.set_path(&format!("/.well-known/{kind}{suffix}"));
    url.set_query(None);
    url
}

impl Pending {
    #[expect(
        clippy::too_many_lines,
        reason = "keep OAuth discovery and registration on one validated binding"
    )]
    async fn begin(client: Client, source: Source, redirect: Url) -> Result<Self> {
        let resource = endpoint(&source.config)?;
        let resource = https_url(resource.as_str())?;
        let probe = client
            .post(resource.clone())
            .header("accept", "application/json, text/event-stream")
            .json(&json!({"jsonrpc":"2.0", "id":1, "method":"server/discover"}))
            .send()
            .await?;
        let challenge = (probe.status() == Code::UNAUTHORIZED)
            .then(|| {
                probe
                    .headers()
                    .get_all(WWW_AUTHENTICATE)
                    .iter()
                    .filter_map(|v| v.to_str().ok())
                    .find(|v| {
                        v.split_once(' ')
                            .is_some_and(|(scheme, _)| scheme.eq_ignore_ascii_case("bearer"))
                    })
            })
            .flatten();
        let resource_url = challenge
            .and_then(|v| bearer_parameter(v, "resource_metadata"))
            .map(https_url)
            .transpose()?
            .unwrap_or_else(|| metadata_url(&resource, "oauth-protected-resource"));
        let requested = challenge
            .and_then(|v| bearer_parameter(v, "scope"))
            .map(str::to_owned);
        drop(probe);
        let metadata: ResourceMetadata = document(client.get(resource_url)).await?;
        ensure!(
            https_url(&metadata.resource)? == resource,
            "MCP resource metadata does not bind this endpoint"
        );
        let issuer = metadata
            .authorization_servers
            .into_iter()
            .next()
            .context("MCP authorization server not advertised")?;
        let issuer_url = https_url(&issuer)?;
        ensure!(issuer_url.query().is_none(), "Invalid MCP OAuth issuer");
        let auth: AuthorizationMetadata =
            document(client.get(metadata_url(&issuer_url, "oauth-authorization-server"))).await?;
        ensure!(
            auth.issuer == issuer
                && auth
                    .code_challenge_methods_supported
                    .iter()
                    .any(|s| s == "S256"),
            "MCP OAuth metadata issuer or PKCE validation failed"
        );
        let mut authorization_url = https_url(&auth.authorization_endpoint)?;
        let token_endpoint = https_url(&auth.token_endpoint)?;
        let registration: Registration = document(client.post(https_url(&auth.registration_endpoint)?).json(&json!({
            "client_name":"OwlAgent", "application_type":"native", "redirect_uris":[redirect.as_str()],
            "grant_types":["authorization_code", "refresh_token"], "response_types":["code"], "token_endpoint_auth_method":"none",
        }))).await?;
        ensure!(
            !registration.client_id.is_empty()
                && registration
                    .token_endpoint_auth_method
                    .as_deref()
                    .is_none_or(|method| method == "none"),
            "Unsupported MCP OAuth registration"
        );
        let state = random()?;
        let verifier = random()?;
        let challenge = URL_SAFE_NO_PAD.encode(Sha256::digest(verifier.as_bytes()));
        let scope = requested
            .or_else(|| source.config.oauth.and_then(|c| c.scope))
            .unwrap_or_else(|| {
                metadata
                    .scopes_supported
                    .into_iter()
                    .filter(|s| s != "offline_access")
                    .collect::<Vec<_>>()
                    .join(" ")
            });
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
                issuer,
                require_issuer: auth.authorization_response_iss_parameter_supported,
                state,
            },
            verifier,
            grant: Grant {
                digest: source.digest,
                resource: resource.into(),
                token_endpoint: token_endpoint.into(),
                client_id: registration.client_id,
                access_token: String::new(),
                refresh_token: None,
                expires_at: None,
                refresh_pending: false,
            },
        })
    }

    async fn exchange(mut self, code: &str) -> Result<Grant> {
        let token = document(self.client.post(self.grant.token_endpoint.clone()).form(&[
            ("grant_type", "authorization_code"),
            ("code", code),
            ("client_id", &self.grant.client_id),
            ("redirect_uri", self.callback.redirect.as_str()),
            ("code_verifier", &self.verifier),
            ("resource", self.grant.resource.as_str()),
        ]))
        .await?;
        self.grant.update(token)?;
        Ok(self.grant)
    }
}

impl CallbackBinding {
    fn code(&self, raw: &str) -> Result<String> {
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
        ensure!(
            !params.contains_key("error"),
            "MCP OAuth authorization rejected"
        );
        params
            .remove("code")
            .filter(|s| !s.is_empty())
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

pub(super) async fn start(
    State(app): State<Shared>,
    Path(id): Path<String>,
    Json(input): Json<McpOAuthLogin>,
) -> ApiResult<Json<LoginChallenge>> {
    require(
        matches!(input.flow.as_str(), "loopback" | "paste"),
        Code::BAD_REQUEST,
    )?;
    let source = current_source(&app, &id)?;
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .context("MCP OAuth listener")?;
    let redirect = Url::parse(&format!(
        "http://{}{CALLBACK}",
        listener.local_addr().context("MCP OAuth address")?
    ))
    .context("callback URL")?;
    let listen = (input.flow == "loopback").then_some(listener);
    let slot = app.mcp.oauth.slot(&id);
    let mut owner = slot.lock().await;
    let pending = tokio::time::timeout(
        Duration::from_secs(25),
        Pending::begin(client()?, source, redirect),
    )
    .await
    .map_err(|_| fail(Code::GATEWAY_TIMEOUT))?
    .map_err(|_| fail(Code::BAD_GATEWAY))?;
    let ticket = login::begin_session(&app.credentials, true)?;
    owner.login_id = Some(ticket.id.clone());
    drop(owner);
    let authorization_url = pending.authorization_url.to_string();
    let login_id = ticket.id.clone();
    let state = app.clone();
    app.tasks.spawn(async move {
        let binding = pending.callback.clone();
        let callback = async {
            if let Some(listener) = listen {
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
        login::finish_session(&state.credentials, &ticket.id, if completed {
            json!({"status":"complete", "mcp_server_id":id})
        } else { json!({"status":"failed"}) });
        state.hub.invalidate("mcp", &id);
    });
    Ok(Json(LoginChallenge {
        session_id: login_id,
        authorization_url: Some(authorization_url),
        expires_in: 900,
        verification_uri: None,
        verification_uri_complete: None,
        user_code: None,
    }))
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
