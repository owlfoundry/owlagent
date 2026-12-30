//! Codex browser and device grants. The login ID token is separate Host publication material.
use super::{
    CredentialSet, DeviceChallenge, OAuthClient, OAuthError, SingleOwnerStore, Subscription,
    identity::payload,
    protocol::{Identity, LoginError, Pkce, Result, required, send},
    subscription::{self, Store},
};
use reqwest::{StatusCode, Url};
use serde_json::{Value, json};
use std::sync::Arc;

pub(super) const CLIENT: &str = "app_EMoamEEZ73f0CkXaXp7hrann";
pub(super) const TOKEN: &str = "https://auth.openai.com/oauth/token";
const REDIRECT: &str = "http://localhost:1455/auth/callback";
pub struct OpenAiCodexCredentials {
    pub access_token: String,
    pub refresh_token: String,
    pub account_id: String,
}
pub struct CodexLoginResult {
    pub credentials: OpenAiCodexCredentials,
    pub id_token: String,
}
pub struct OpenAiCodexOAuthFlow {
    client: OAuthClient,
    pkce: Pkce,
}
pub struct CodexDeviceAuthorizationFlow {
    client: OAuthClient,
    pub challenge: DeviceChallenge,
}
secret_debug!(
    OpenAiCodexCredentials,
    CodexLoginResult,
    OpenAiCodexOAuthFlow,
    CodexDeviceAuthorizationFlow
);

impl OpenAiCodexCredentials {
    /// # Errors
    /// Rejects missing account, source or token values.
    pub fn into_set(
        self,
        source: String,
        generation: u64,
    ) -> std::result::Result<CredentialSet, OAuthError> {
        let scope = subscription::scope(
            "codex",
            source,
            subscription::OPENAI.into(),
            self.account_id,
            CLIENT.into(),
        );
        let expiry = subscription::jwt_expiry(&self.access_token);
        CredentialSet::new(
            scope,
            generation,
            expiry,
            self.access_token,
            Some(self.refresh_token),
        )
    }
}
impl OpenAiCodexOAuthFlow {
    /// # Errors
    /// Fails if secure randomness is unavailable.
    pub fn new(client: OAuthClient) -> Result<Self> {
        Ok(Self {
            client,
            pkce: Pkce::new(REDIRECT.into())?,
        })
    }
    #[must_use]
    pub fn authorization_url(&self) -> Url {
        let mut url = self.pkce.authorize(
            super::protocol::fixed("https://auth.openai.com/oauth/authorize"),
            CLIENT,
            "openid profile email offline_access",
        );
        url.query_pairs_mut()
            .append_pair("id_token_add_organizations", "true")
            .append_pair("codex_cli_simplified_flow", "true");
        url
    }
    /// # Errors
    /// Fails on timeout or an invalid local callback.
    pub async fn receive_callback(&self) -> Result<String> {
        self.pkce.receive().await
    }
    /// # Errors
    /// Rejects invalid, expired or reused callbacks and malformed grants.
    pub async fn exchange_login_from_callback(&mut self, url: &str) -> Result<CodexLoginResult> {
        let params = self.pkce.callback(url)?;
        self.pkce.consume();
        let doc = send(
            self.client
                .form(TOKEN, &self.pkce.form(CLIENT, &params["code"]))?,
        )
        .await?
        .success()?;
        login(&doc, Some(&self.pkce.nonce))
    }
}
fn login(doc: &Value, nonce: Option<&str>) -> Result<CodexLoginResult> {
    let id_token = required(doc, "id_token")?;
    let claims = payload(id_token).unwrap_or_default();
    if let Some(nonce) = nonce
        && claims.get("nonce").is_some_and(|v| v != nonce)
    {
        return Err(Identity);
    }
    let account_id = account(doc, &claims).ok_or(Identity)?;
    Ok(CodexLoginResult {
        credentials: OpenAiCodexCredentials {
            access_token: required(doc, "access_token")?.into(),
            refresh_token: required(doc, "refresh_token")?.into(),
            account_id: account_id.into(),
        },
        id_token: id_token.into(),
    })
}
pub(super) fn account<'a>(doc: &'a Value, claims: &'a Value) -> Option<&'a str> {
    [
        &doc["account_id"],
        &claims["https://api.openai.com/auth"]["chatgpt_account_id"],
        &claims["chatgpt_account_id"],
        &claims["account_id"],
    ]
    .into_iter()
    .find_map(|v| v.as_str().filter(|s| !s.is_empty()))
}
impl CodexDeviceAuthorizationFlow {
    /// # Errors
    /// Fails if device authorization is unavailable or the challenge is invalid.
    pub async fn start(client: OAuthClient) -> Result<Self> {
        let reply = send(client.json(
            "https://auth.openai.com/api/accounts/deviceauth/usercode",
            &json!({"client_id":CLIENT}),
        )?)
        .await?;
        if reply.status == StatusCode::NOT_FOUND {
            return Err(LoginError::Unsupported);
        }
        let challenge = DeviceChallenge::parse(&reply.success()?, true, &client)?;
        Ok(Self { client, challenge })
    }
    /// # Errors
    /// Expires after at most fifteen minutes, including the final token exchange.
    pub async fn wait_for_login(self) -> Result<CodexLoginResult> {
        let grant = &self.challenge;
        tokio::time::timeout_at(grant.expires_at, async {
            loop {
                tokio::time::sleep(grant.interval).await;
                if tokio::time::Instant::now() >= grant.expires_at {
                    return Err(LoginError::Expired);
                }
                let reply = send(self.client.json(
                    "https://auth.openai.com/api/accounts/deviceauth/token",
                    &json!({"device_auth_id":grant.device_code,"user_code":grant.user_code}),
                )?)
                .await?;
                if matches!(reply.status.as_u16(), 403 | 404) {
                    continue;
                }
                let result = reply.success()?;
                let doc = send(self.client.form(
                    TOKEN,
                    &[
                        ("grant_type", "authorization_code"),
                        ("client_id", CLIENT),
                        ("code", required(&result, "authorization_code")?),
                        ("code_verifier", required(&result, "code_verifier")?),
                        (
                            "redirect_uri",
                            "https://auth.openai.com/deviceauth/callback",
                        ),
                    ],
                )?)
                .await?
                .success()?;
                return login(&doc, None);
            }
        })
        .await
        .map_err(|_| LoginError::Expired)?
    }
}
/// A provider-reported Codex quota window. `reset_at` is Unix time in seconds.
#[derive(Clone, Debug, PartialEq, serde::Deserialize, serde::Serialize)]
pub struct CodexQuotaWindow {
    pub used_percent: f64,
    pub limit_window_seconds: std::num::NonZeroU64,
    pub reset_at: u64,
}

#[derive(Clone, Debug, PartialEq, serde::Deserialize, serde::Serialize)]
pub struct CodexRateLimit {
    pub allowed: bool,
    pub limit_reached: bool,
    pub primary_window: Option<CodexQuotaWindow>,
    pub secondary_window: Option<CodexQuotaWindow>,
}

#[derive(Clone, Debug, PartialEq, serde::Deserialize, serde::Serialize)]
pub struct CodexAdditionalRateLimit {
    pub limit_name: String,
    pub metered_feature: Option<String>,
    pub normal_model_slug: Option<String>,
    pub rate_limit: Option<CodexRateLimit>,
}

#[derive(Clone, Debug, PartialEq, serde::Deserialize, serde::Serialize)]
pub struct CodexUsage {
    pub plan_type: String,
    pub rate_limit: Option<CodexRateLimit>,
    pub additional_rate_limits: Option<Vec<CodexAdditionalRateLimit>>,
}

/// Read quota windows for the bound Codex account from its fixed read-only endpoint.
///
/// # Errors
/// Rejects other account scopes, denied responses, and invalid or oversized evidence.
pub async fn query_usage(
    account: &Subscription,
) -> std::result::Result<CodexUsage, crate::ConnectionError> {
    account.quota(subscription::QuotaEndpoint::Codex).await
}

/// Bind an explicit, account-selected Host store. Construction performs no I/O.
/// # Errors
/// Rejects a foreign scope.
pub fn connect(
    client: OAuthClient,
    scope: super::CredentialScope,
    store: Arc<dyn SingleOwnerStore>,
) -> std::result::Result<Subscription, OAuthError> {
    Subscription::bind(client, scope, Store::Sdk(store), "codex", None)
}
