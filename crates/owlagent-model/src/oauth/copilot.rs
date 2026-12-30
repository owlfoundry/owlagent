//! GitHub.com device authorization and authenticated Copilot model catalog.
use super::{
    AtomicStore, CredentialSet, DeviceChallenge, OAuthClient, OAuthError, Subscription,
    protocol::{Invalid, LoginError, Result, expiry, required, send},
    subscription::{self, GrantDetails, Store},
};
use serde_json::Value;
use std::{sync::Arc, time::SystemTime};

pub(super) const ISSUER: &str = "https://github.com";
pub(super) const TOKEN: &str = "https://github.com/login/oauth/access_token";
pub struct CopilotCredentials {
    pub login: String,
    pub issuer: String,
    pub client_id: String,
    pub source: String,
    pub access_token: String,
    pub refresh_token: Option<String>,
    pub access_expires_at: Option<SystemTime>,
    pub refresh_expires_at: Option<SystemTime>,
}
pub struct GitHubCopilotDeviceFlow {
    client: OAuthClient,
    id: String,
    pub challenge: DeviceChallenge,
}
secret_debug!(CopilotCredentials, GitHubCopilotDeviceFlow);
impl CopilotCredentials {
    /// # Errors
    /// Rejects invalid GitHub account and grant metadata.
    pub fn into_set(self, generation: u64) -> std::result::Result<CredentialSet, OAuthError> {
        let scope = subscription::scope(
            "copilot",
            self.source,
            self.issuer,
            self.login,
            self.client_id,
        );
        let mut set = CredentialSet::new(
            scope,
            generation,
            self.access_expires_at
                .unwrap_or_else(subscription::indefinite),
            self.access_token,
            self.refresh_token,
        )?;
        set.details = GrantDetails::Copilot {
            refresh_expires_at: self.refresh_expires_at,
        };
        Ok(set)
    }
}
impl GitHubCopilotDeviceFlow {
    /// # Errors
    /// Requires a public OAuth client and a valid device challenge.
    pub async fn start(client: OAuthClient, id: &str) -> Result<Self> {
        if id.trim().is_empty() {
            return Err(Invalid);
        }
        let reply = send(client.form(
            "https://github.com/login/device/code",
            &[("client_id", id), ("scope", "read:user")],
        )?)
        .await?;
        if reply.status.as_u16() == 404 {
            return Err(LoginError::Unsupported);
        }
        Ok(Self {
            challenge: DeviceChallenge::parse(&reply.success()?, false, &client)?,
            client,
            id: id.into(),
        })
    }
    /// # Errors
    /// Rejects expired or denied grants and missing account identity.
    pub async fn wait_for_authorization(self) -> Result<CopilotCredentials> {
        let doc = self.challenge.poll(&self.client, TOKEN, &self.id).await?;
        let token = required(&doc, "access_token")?;
        let access_expires_at = doc.get("expires_in").map(expiry).transpose()?;
        let refresh_expires_at = doc
            .get("refresh_token_expires_in")
            .map(expiry)
            .transpose()?;
        let login = login(&self.client, token).await?;
        Ok(CopilotCredentials {
            login,
            issuer: ISSUER.into(),
            client_id: self.id,
            source: "process".into(),
            access_token: token.into(),
            refresh_token: doc
                .get("refresh_token")
                .map(|_| required(&doc, "refresh_token").map(str::to_owned))
                .transpose()?,
            access_expires_at,
            refresh_expires_at,
        })
    }
}
pub(super) async fn login(client: &OAuthClient, token: &str) -> Result<String> {
    let user: Value = send(
        client
            .http
            .get(client.url("https://api.github.com/user")?)
            .bearer_auth(token),
    )
    .await?
    .success()?;
    Ok(required(&user, "login")?.into())
}
pub(super) fn headers() -> reqwest::header::HeaderMap {
    let mut headers = reqwest::header::HeaderMap::new();
    for (key, value) in [
        ("editor-version", "vscode/1.95.0"),
        ("editor-plugin-version", "copilot-chat/0.26.7"),
        ("openai-intent", "conversation-panel"),
        ("x-github-api-version", "2025-04-01"),
        ("copilot-integration-id", "vscode-chat"),
    ] {
        headers.insert(key, reqwest::header::HeaderValue::from_static(value));
    }
    headers
}
/// # Errors
/// Rejects a foreign issuer or provider scope.
pub fn connect(
    client: OAuthClient,
    scope: super::CredentialScope,
    store: Arc<dyn AtomicStore>,
) -> std::result::Result<Subscription, OAuthError> {
    Subscription::bind(client, scope, Store::Atomic(store), "copilot", None)
}
/// Bind a read-only external Copilot grant, without owning its rotation.
///
/// # Errors
/// Rejects an incompatible account scope.
pub fn connect_access_only(
    client: OAuthClient,
    scope: super::CredentialScope,
    source: Arc<dyn super::AccessGrantSource>,
) -> std::result::Result<Subscription, OAuthError> {
    Subscription::bind_copilot_access_only(client, scope, source)
}

#[derive(Clone, Debug, PartialEq, serde::Deserialize, serde::Serialize)]
pub struct CopilotQuota {
    pub quota_id: Option<String>,
    pub entitlement: Option<f64>,
    pub remaining: Option<f64>,
    pub unlimited: Option<bool>,
    pub overage_count: Option<f64>,
    pub overage_permitted: Option<bool>,
    pub percent_remaining: Option<f64>,
}

#[derive(Clone, Debug, PartialEq, serde::Deserialize, serde::Serialize)]
pub struct CopilotUsage {
    pub copilot_plan: Option<String>,
    pub quota_reset_date: Option<String>,
    pub quota_snapshots: Option<std::collections::BTreeMap<String, CopilotQuota>>,
}

/// Read quota buckets from the fixed GitHub Copilot account endpoint.
///
/// # Errors
/// Rejects other account scopes, denied responses, and invalid or oversized evidence.
pub async fn query_usage(
    account: &Subscription,
) -> std::result::Result<CopilotUsage, crate::ConnectionError> {
    account.quota(subscription::QuotaEndpoint::Copilot).await
}

/// # Errors
/// Fails if the selected account cannot read the first catalog page.
pub async fn discover_copilot_models(
    source: &Subscription,
) -> std::result::Result<Vec<crate::DiscoveredModel>, crate::ConnectionError> {
    source.discover("copilot").await
}
