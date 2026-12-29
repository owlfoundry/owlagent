//! Sign in with `ChatGPT`: dynamic public registration is completed by the authorization callback.
use super::{
    CredentialSet, OAuthClient, OAuthError, SingleOwnerStore, Subscription,
    identity::{payload, subject},
    protocol::{Identity, Invalid, LoginError, Pkce, Result, required, send},
    subscription::{self, GrantDetails, OPENAI, Store},
};
use reqwest::Url;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use uuid::Uuid;

pub(super) const TOKEN: &str = "https://auth.openai.com/api/accounts/oauth/token";
pub(super) const RESOURCE: &str = "https://api.openai.com/v1";
pub(super) const PLAN: &str = "chatgpt.tokens.use.direct";
const DYNAMIC: &str = "dynamic_agent_client";
#[derive(Clone)]
pub struct OpenAiChatGptCredentials {
    pub client_id: String,
    pub access_token: String,
    pub refresh_token: String,
    pub id_token: Option<String>,
    pub scope: String,
}
/// Secret pending state. Hosts encrypt it and atomically claim the attempt before exchanging a valid callback.
#[derive(Serialize, Deserialize)]
pub struct PendingChatGptAuth {
    pkce: Pkce,
    installation: String,
    name: String,
    client_id: Option<String>,
    hint: Option<String>,
    consent: bool,
}
secret_debug!(OpenAiChatGptCredentials, PendingChatGptAuth);
impl OpenAiChatGptCredentials {
    #[must_use]
    pub fn plan_usage_granted(&self) -> bool {
        self.scope.split_whitespace().any(|s| s == PLAN)
    }
    /// # Errors
    /// Rejects an unconsented or unbound credential.
    pub fn into_set(
        self,
        source: String,
        account: String,
        generation: u64,
    ) -> std::result::Result<CredentialSet, OAuthError> {
        if !self.plan_usage_granted() {
            return Err(OAuthError::ReconsentRequired);
        }
        if let Some(id) = &self.id_token
            && payload(id).map_err(|_| OAuthError::Incompatible)?["sub"] != account
        {
            return Err(OAuthError::Incompatible);
        }
        let scope = subscription::scope("chatgpt", source, OPENAI.into(), account, self.client_id);
        let mut set = CredentialSet::new(
            scope,
            generation,
            subscription::jwt_expiry(&self.access_token),
            self.access_token,
            Some(self.refresh_token),
        )?;
        set.details = GrantDetails::ChatGpt {
            id_token: self.id_token,
            scope: self.scope,
        };
        Ok(set)
    }
}
impl PendingChatGptAuth {
    /// # Errors
    /// Requires a stable `UUIDv4` URN, a registration name and a non-zero IPv4 loopback port.
    pub fn new(
        installation: &str,
        name: &str,
        port: u16,
        previous: Option<&OpenAiChatGptCredentials>,
    ) -> Result<Self> {
        let uuid = Uuid::parse_str(installation).map_err(|_| Invalid)?;
        if uuid.get_version() != Some(uuid::Version::Random)
            || uuid.get_variant() != uuid::Variant::RFC4122
            || uuid.urn().to_string() != installation
            || name.trim().is_empty()
            || previous.is_some_and(|p| p.client_id.is_empty() || p.client_id == DYNAMIC)
        {
            return Err(Invalid);
        }
        Ok(Self {
            pkce: Pkce::new(format!("http://127.0.0.1:{port}/auth/callback"))?,
            installation: installation.into(),
            name: name.into(),
            client_id: previous.map(|p| p.client_id.clone()),
            hint: previous.and_then(|p| p.id_token.clone()),
            consent: previous.is_some_and(|p| !p.plan_usage_granted()),
        })
    }
    #[must_use]
    pub fn authorization_url(&self) -> Url {
        let mut url = self.pkce.authorize(
            super::protocol::fixed("https://auth.openai.com/api/accounts/authorize"),
            self.client_id.as_deref().unwrap_or(DYNAMIC),
            "openid profile email offline_access resource.invoke chatgpt.tokens.use.direct",
        );
        {
            let mut q = url.query_pairs_mut();
            q.append_pair("resource", RESOURCE)
                .append_pair("ext_agent_host_id", &self.installation);
            if self.client_id.is_none() {
                q.append_pair("agent_name_hint", &self.name);
            }
            if let Some(id) = &self.hint {
                q.append_pair("id_token_hint", id);
            }
            if self.consent {
                q.append_pair("prompt", "consent");
            }
        }
        url
    }
    /// # Errors
    /// Rejects a timed-out or malformed local callback.
    pub async fn receive_callback(&self) -> Result<String> {
        self.pkce.receive().await
    }
    /// # Errors
    /// Rejects an invalid callback, registration mismatch, expired attempt or invalid identity.
    pub async fn exchange_from_callback(
        &mut self,
        client: &OAuthClient,
        url: &str,
    ) -> Result<OpenAiChatGptCredentials> {
        let params = self.pkce.callback(url)?;
        let id = params
            .get("client_id")
            .or(self.client_id.as_ref())
            .filter(|v| !v.is_empty() && v.as_str() != DYNAMIC)
            .ok_or(LoginError::Callback)?;
        if self
            .client_id
            .as_ref()
            .is_some_and(|expected| expected != id)
        {
            return Err(LoginError::Callback);
        }
        self.pkce.consume();
        let mut fields = self.pkce.form(id, &params["code"]);
        fields.push(("resource", RESOURCE));
        let doc = send(client.form(TOKEN, &fields)?).await?.success()?;
        let token = required(&doc, "id_token")?;
        let account = subject(&payload(token)?, &[OPENAI], id, Some(&self.pkce.nonce))?;
        if let Some(hint) = &self.hint
            && payload(hint)?["sub"] != account
        {
            return Err(Identity);
        }
        Ok(OpenAiChatGptCredentials {
            client_id: id.clone(),
            access_token: required(&doc, "access_token")?.into(),
            refresh_token: required(&doc, "refresh_token")?.into(),
            id_token: Some(token.into()),
            scope: doc["scope"].as_str().unwrap_or_default().into(),
        })
    }
}
/// # Errors
/// Rejects a foreign registration or provider scope.
pub fn connect(
    client: OAuthClient,
    scope: super::CredentialScope,
    store: Arc<dyn SingleOwnerStore>,
) -> std::result::Result<Subscription, OAuthError> {
    Subscription::bind(client, scope, Store::Sdk(store), "chatgpt", None)
}
/// # Errors
/// Fails when the selected account cannot enumerate its visible plan models.
pub async fn discover_chatgpt_models(
    source: &Subscription,
) -> std::result::Result<Vec<crate::DiscoveredModel>, crate::ConnectionError> {
    source.discover("chatgpt").await
}
