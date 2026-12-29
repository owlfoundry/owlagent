//! Grok OIDC with issuer-pinned discovery, plus the distinct RFC 8628 device grant.
use super::{
    AtomicStore, CredentialSet, DeviceChallenge, OAuthClient, OAuthError, Subscription,
    identity::{payload, subject, verify},
    protocol::{Identity, Invalid, LoginError, Pkce, Result, expiry, required, send},
    subscription::{self, GrantDetails, Store},
};
use reqwest::Url;
use serde_json::Value;
use std::{sync::Arc, time::SystemTime};

pub struct GrokCredentials {
    pub account_id: String,
    pub issuer: String,
    pub client_id: String,
    pub create_time: SystemTime,
    pub expires_at: SystemTime,
    pub access_token: String,
    pub refresh_token: Option<String>,
}
struct Registration {
    client: OAuthClient,
    issuer: String,
    id: String,
    scope: String,
}
pub struct GrokOAuthFlow {
    reg: Registration,
    pkce: Pkce,
    authorize: Url,
    token: String,
    jwks: String,
    algorithms: Vec<&'static str>,
}
pub struct GrokDeviceAuthorizationFlow {
    reg: Registration,
    pub challenge: DeviceChallenge,
}
secret_debug!(GrokCredentials, GrokOAuthFlow, GrokDeviceAuthorizationFlow);
impl GrokCredentials {
    /// # Errors
    /// Rejects incomplete identities and malformed tokens.
    pub fn into_set(
        self,
        source: String,
        generation: u64,
    ) -> std::result::Result<CredentialSet, OAuthError> {
        let scope =
            subscription::scope("grok", source, self.issuer, self.account_id, self.client_id);
        let mut set = CredentialSet::new(
            scope,
            generation,
            self.expires_at,
            self.access_token,
            self.refresh_token,
        )?;
        set.details = GrantDetails::Grok {
            created_at: self.create_time,
        };
        Ok(set)
    }
}
impl Registration {
    fn new(client: OAuthClient, issuer: &str, id: &str, scopes: &[&str]) -> Result<Self> {
        let issuer = issuer.trim_end_matches('/');
        if id.trim().is_empty()
            || scopes.is_empty()
            || scopes
                .iter()
                .any(|v| v.is_empty() || v.contains(char::is_whitespace))
        {
            return Err(Invalid);
        }
        client.url(&format!("{issuer}/oauth2/token"))?;
        Ok(Self {
            client,
            issuer: issuer.into(),
            id: id.into(),
            scope: scopes.join(" "),
        })
    }
    fn credentials(self, doc: &Value, account_id: String) -> Result<GrokCredentials> {
        Ok(GrokCredentials {
            account_id,
            issuer: self.issuer,
            client_id: self.id,
            create_time: SystemTime::now(),
            expires_at: expiry(&doc["expires_in"])?,
            access_token: required(doc, "access_token")?.into(),
            refresh_token: doc
                .get("refresh_token")
                .map(|_| required(doc, "refresh_token").map(str::to_owned))
                .transpose()?,
        })
    }
}
pub(super) async fn discover(client: &OAuthClient, issuer: &str) -> Result<Value> {
    let doc = client
        .get(&format!("{issuer}/.well-known/openid-configuration"))
        .await?;
    if required(&doc, "issuer")?.trim_end_matches('/') != issuer {
        return Err(Identity);
    }
    endpoint(client, issuer, &doc, "token_endpoint")?;
    Ok(doc)
}
fn endpoint(client: &OAuthClient, issuer: &str, doc: &Value, name: &str) -> Result<String> {
    let value = required(doc, name)?;
    if Url::parse(value).map_err(|_| Invalid)?.origin()
        != Url::parse(issuer).map_err(|_| Invalid)?.origin()
    {
        return Err(Invalid);
    }
    client.url(value)?;
    Ok(value.into())
}
impl GrokOAuthFlow {
    /// # Errors
    /// Requires an issuer-matching document with secure endpoints, scopes and a loopback redirect.
    pub async fn new(
        client: OAuthClient,
        issuer: &str,
        id: &str,
        redirect: &str,
        scopes: &[&str],
    ) -> Result<Self> {
        let reg = Registration::new(client, issuer, id, scopes)?;
        let pkce = Pkce::new(redirect.into())?;
        let doc = discover(&reg.client, &reg.issuer).await?;
        let mut algorithms = vec!["RS256", "ES256", "ES384"];
        if let Some(allowed) = doc.get("id_token_signing_alg_values_supported") {
            let allowed = allowed.as_array().ok_or(Invalid)?;
            algorithms.retain(|alg| allowed.iter().any(|v| v == *alg));
            if algorithms.is_empty() || allowed.iter().any(|v| !v.is_string()) {
                return Err(Invalid);
            }
        }
        let field = |key| endpoint(&reg.client, &reg.issuer, &doc, key);
        Ok(Self {
            authorize: reg.client.url(&field("authorization_endpoint")?)?,
            token: field("token_endpoint")?,
            jwks: field("jwks_uri")?,
            algorithms,
            reg,
            pkce,
        })
    }
    #[must_use]
    pub fn authorization_url(&self) -> Url {
        self.pkce
            .authorize(self.authorize.clone(), &self.reg.id, &self.reg.scope)
    }
    /// # Errors
    /// Fails on timeout or an invalid local callback.
    pub async fn receive_callback(&self) -> Result<String> {
        self.pkce.receive().await
    }
    /// # Errors
    /// Verifies the callback and ID token before accepting an account.
    pub async fn exchange_from_callback(self, url: &str) -> Result<GrokCredentials> {
        let code = self.pkce.callback(url)?;
        let doc = send(
            self.reg
                .client
                .form(&self.token, &self.pkce.form(&self.reg.id, &code["code"]))?,
        )
        .await?
        .success()?;
        required(&doc, "refresh_token")?;
        let claims = verify(
            required(&doc, "id_token")?,
            &self.reg.client.get(&self.jwks).await?,
            &self.algorithms,
        )?;
        let account = subject(
            &claims,
            &[&self.reg.issuer],
            &self.reg.id,
            Some(&self.pkce.nonce),
        )?;
        self.reg.credentials(&doc, account)
    }
}
pub(super) fn principal(doc: &Value) -> Option<String> {
    let claims = |k| payload(required(doc, k).unwrap_or_default()).unwrap_or_default();
    let access = claims("access_token");
    let id = claims("id_token");
    [
        &access["principal_id"],
        &access["principalId"],
        &id["sub"],
        &access["sub"],
    ]
    .into_iter()
    .find_map(|v| v.as_str().filter(|id| !id.is_empty()).map(str::to_owned))
}
impl GrokDeviceAuthorizationFlow {
    /// # Errors
    /// Rejects invalid issuer, challenge or unsupported device login.
    pub async fn start(
        client: OAuthClient,
        issuer: &str,
        id: &str,
        scopes: &[&str],
    ) -> Result<Self> {
        let reg = Registration::new(client, issuer, id, scopes)?;
        let reply = send(reg.client.form(
            &format!("{}/oauth2/device/code", reg.issuer),
            &[("client_id", id), ("scope", &reg.scope)],
        )?)
        .await?;
        if reply.status.as_u16() == 404 {
            return Err(LoginError::Unsupported);
        }
        Ok(Self {
            challenge: DeviceChallenge::parse(&reply.success()?, false, &reg.client)?,
            reg,
        })
    }
    /// # Errors
    /// Fails on expiry, denial or an unidentified account.
    pub async fn wait_for_credentials(self) -> Result<GrokCredentials> {
        let doc = self
            .challenge
            .poll(
                &self.reg.client,
                &format!("{}/oauth2/token", self.reg.issuer),
                &self.reg.id,
            )
            .await?;
        self.reg.credentials(&doc, principal(&doc).ok_or(Identity)?)
    }
}
/// # Errors
/// Rejects an invalid issuer or foreign provider scope.
pub fn connect(
    client: OAuthClient,
    scope: super::CredentialScope,
    store: Arc<dyn AtomicStore>,
) -> std::result::Result<Subscription, OAuthError> {
    Subscription::bind(client, scope, Store::Atomic(store), "grok", None)
}
