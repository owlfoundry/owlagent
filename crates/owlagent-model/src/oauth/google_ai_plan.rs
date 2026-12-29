//! Google AI Plan public loopback flow for a Host-supplied, allowlisted OAuth registration.
use super::{
    AtomicStore, CredentialSet, OAuthClient, OAuthError, Subscription,
    identity::{subject, verify},
    protocol::{
        Identity, Invalid, LoginError, Pkce, Result, expiry, now, random, required, send, sha256,
    },
    subscription::{self, GrantDetails, Store},
};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD as B64};
use reqwest::Url;
use ring::{
    rand::SystemRandom,
    signature::{ECDSA_P256_SHA256_FIXED_SIGNING as ES256, EcdsaKeyPair, KeyPair},
};
use serde_json::{Value, json};
use std::{sync::Arc, time::SystemTime};
use time::{OffsetDateTime, format_description::well_known::Rfc2822};

pub const QUOTA_SCOPE: &str = "https://www.googleapis.com/auth/generative-language.peruserquota";
pub(super) const ISSUER: &str = "https://accounts.google.com";
const TOKEN: &str = "https://oauth2.googleapis.com/token";
const JWKS: &str = "https://www.googleapis.com/oauth2/v3/certs";
#[derive(Clone)]
pub struct Registration {
    pub client_id: String,
    pub client_secret: String,
}
impl Registration {
    pub(super) fn binding(&self) -> String {
        sha256(&format!("{}\0{}", self.client_id, self.client_secret))
    }
}
pub struct GoogleAiPlanCredentials {
    pub account_id: String,
    pub client_id: String,
    pub access_token: String,
    pub refresh_token: String,
    pub expires_at: SystemTime,
    pub refresh_expires_at: Option<SystemTime>,
    pub dpop_key: Vec<u8>,
    pub nonce: Option<String>,
    registration: String,
}
pub struct GoogleAiPlanOAuthFlow {
    client: OAuthClient,
    registration: Registration,
    pkce: Pkce,
    consent: bool,
}
secret_debug!(Registration, GoogleAiPlanCredentials, GoogleAiPlanOAuthFlow);
impl GoogleAiPlanCredentials {
    /// # Errors
    /// Rejects incomplete token or account data.
    pub fn into_set(
        self,
        source: String,
        generation: u64,
    ) -> std::result::Result<CredentialSet, OAuthError> {
        let scope = subscription::scope(
            "google-ai-plan",
            source,
            ISSUER.into(),
            self.account_id,
            self.client_id,
        );
        let mut set = CredentialSet::new(
            scope,
            generation,
            self.expires_at,
            self.access_token,
            Some(self.refresh_token),
        )?;
        set.details = GrantDetails::Google {
            key: self.dpop_key,
            registration: self.registration,
            nonce: self.nonce,
            refresh_expires_at: self.refresh_expires_at,
        };
        Ok(set)
    }
}
impl GoogleAiPlanOAuthFlow {
    /// # Errors
    /// Rejects missing operator credentials or an invalid loopback port.
    pub fn new(
        client: OAuthClient,
        registration: Registration,
        port: u16,
        consent: bool,
    ) -> Result<Self> {
        if registration.client_id.is_empty() || registration.client_secret.is_empty() {
            return Err(Invalid);
        }
        Ok(Self {
            client,
            registration,
            pkce: Pkce::new(format!("http://127.0.0.1:{port}/oauth2callback"))?,
            consent,
        })
    }
    #[must_use]
    pub fn authorization_url(&self) -> Url {
        let mut url = self.pkce.authorize(
            super::protocol::fixed("https://accounts.google.com/o/oauth2/v2/auth"),
            &self.registration.client_id,
            &format!("openid email profile {QUOTA_SCOPE}"),
        );
        if self.consent {
            url.query_pairs_mut().append_pair("prompt", "consent");
        }
        url
    }
    /// # Errors
    /// Fails on timeout or an invalid local callback.
    pub async fn receive_callback(&self) -> Result<String> {
        self.pkce.receive().await
    }
    /// # Errors
    /// Rejects invalid identity or an incomplete grant. On `ReconsentRequired`, start a fresh flow with consent enabled.
    pub async fn exchange_from_callback(&mut self, url: &str) -> Result<GoogleAiPlanCredentials> {
        let params = self.pkce.callback(url)?;
        self.pkce.consume();
        let code = &params["code"];
        let key =
            EcdsaKeyPair::generate_pkcs8(&ES256, &SystemRandom::new()).map_err(|_| Invalid)?;
        let (doc, nonce) = grant(
            &self.client,
            &self.registration,
            key.as_ref(),
            &self.pkce.form(&self.registration.client_id, code),
            Some(code),
            None,
        )
        .await?;
        if !consented(&doc) || required(&doc, "refresh_token").is_err() {
            return Err(LoginError::ReconsentRequired);
        }
        let account_id = verified_subject(
            &self.client,
            &doc,
            &self.registration,
            Some(&self.pkce.nonce),
        )
        .await?;
        Ok(GoogleAiPlanCredentials {
            account_id,
            client_id: self.registration.client_id.clone(),
            access_token: required(&doc, "access_token")?.into(),
            refresh_token: required(&doc, "refresh_token")?.into(),
            expires_at: access_expiry(&doc)?,
            refresh_expires_at: doc
                .get("refresh_token_expires_in")
                .map(expiry)
                .transpose()?,
            dpop_key: key.as_ref().to_vec(),
            nonce,
            registration: self.registration.binding(),
        })
    }
}
async fn verified_subject(
    client: &OAuthClient,
    doc: &Value,
    reg: &Registration,
    nonce: Option<&str>,
) -> Result<String> {
    let token = required(doc, "id_token")?;
    let claims = verify(token, &client.get(JWKS).await?, &["RS256"])?;
    let sub = subject(
        &claims,
        &[ISSUER, "accounts.google.com"],
        &reg.client_id,
        nonce,
    )?;
    if claims["iat"].as_u64().is_none_or(|v| v > now() + 60)
        || !sub.is_ascii()
        || sub.len() > 255
        || (claims["aud"].as_array().is_some_and(|v| v.len() > 1) && claims["azp"] != reg.client_id)
    {
        return Err(Identity);
    }
    Ok(sub)
}
fn access_expiry(doc: &Value) -> Result<SystemTime> {
    expiry(doc.get("expires_in").unwrap_or(&json!(3599)))
}
fn consented(doc: &Value) -> bool {
    doc["scope"]
        .as_str()
        .is_some_and(|s| s.split_whitespace().any(|v| v == QUOTA_SCOPE))
}
fn proof(
    key: &EcdsaKeyPair,
    htu: &str,
    jti: &str,
    iat: u64,
    nonce: Option<&str>,
) -> Result<String> {
    let public = key.public_key().as_ref();
    let header = json!({"typ":"dpop+jwt","alg":"ES256","jwk":{"kty":"EC","crv":"P-256","x":B64.encode(&public[1..33]),"y":B64.encode(&public[33..])}});
    let mut claims = json!({"htm":"POST","htu":htu,"iat":iat,"jti":jti});
    if let Some(value) = nonce {
        claims["nonce"] = value.into();
    }
    let input = format!(
        "{}.{}",
        B64.encode(header.to_string()),
        B64.encode(claims.to_string())
    );
    let signature = key
        .sign(&SystemRandom::new(), input.as_bytes())
        .map_err(|_| Invalid)?;
    Ok(format!("{input}.{}", B64.encode(signature.as_ref())))
}
async fn grant(
    client: &OAuthClient,
    reg: &Registration,
    key: &[u8],
    fields: &[(&str, &str)],
    code: Option<&str>,
    mut nonce: Option<String>,
) -> Result<(Value, Option<String>)> {
    let pair = EcdsaKeyPair::from_pkcs8(&ES256, key, &SystemRandom::new()).map_err(|_| Invalid)?;
    let mut fields = fields.to_vec();
    fields.push(("client_secret", &reg.client_secret));
    let mut clock = None;
    for attempt in 0..3 {
        let jti = code.map_or_else(random, |code| Ok(sha256(code)))?;
        let dpop = proof(
            &pair,
            client.url(TOKEN)?.as_str(),
            &jti,
            clock.unwrap_or_else(now),
            nonce.as_deref(),
        )?;
        let reply = send(client.form(TOKEN, &fields)?.header("dpop", dpop)).await?;
        let header = |name: &str| {
            reply
                .headers
                .get(name)
                .and_then(|v| v.to_str().ok())
                .filter(|v| !v.is_empty())
        };
        let next = header("dpop-nonce").map(str::to_owned);
        if attempt < 2 && matches!(reply.status.as_u16(), 400 | 401) {
            match reply.body["error"].as_str() {
                Some("use_dpop_nonce") if next.is_some() && next != nonce => {
                    nonce = next;
                    continue;
                }
                Some("invalid_dpop_proof") if clock.is_none() => {
                    clock = header("date")
                        .and_then(|s| OffsetDateTime::parse(s, &Rfc2822).ok())
                        .and_then(|t| u64::try_from(t.unix_timestamp()).ok());
                    if clock.is_some() {
                        continue;
                    }
                }
                _ => (),
            }
        }
        return Ok((reply.success()?, next.or(nonce)));
    }
    Err(LoginError::Reauthenticate)
}
pub(super) async fn refresh(
    client: &OAuthClient,
    reg: &Registration,
    set: &CredentialSet,
    refresh: &str,
) -> Result<(super::Replacement, GrantDetails)> {
    let GrantDetails::Google {
        key,
        nonce,
        registration,
        refresh_expires_at,
    } = &set.details
    else {
        return Err(Invalid);
    };
    let (doc, nonce) = grant(
        client,
        reg,
        key,
        &[
            ("grant_type", "refresh_token"),
            ("client_id", &reg.client_id),
            ("refresh_token", refresh),
        ],
        None,
        nonce.clone(),
    )
    .await?;
    if doc.get("scope").is_some() && !consented(&doc) {
        return Err(LoginError::ReconsentRequired);
    }
    if doc.get("id_token").is_some()
        && verified_subject(client, &doc, reg, None).await? != set.scope.account
    {
        return Err(Identity);
    }
    let details = GrantDetails::Google {
        key: key.clone(),
        nonce,
        registration: registration.clone(),
        refresh_expires_at: doc
            .get("refresh_token_expires_in")
            .map(expiry)
            .transpose()?
            .or(*refresh_expires_at),
    };
    Ok((
        subscription::replacement(&doc, access_expiry(&doc)?, set)?,
        details,
    ))
}
/// # Errors
/// Rejects a mismatched registration, issuer or scope.
pub fn connect(
    client: OAuthClient,
    scope: super::CredentialScope,
    store: Arc<dyn AtomicStore>,
    registration: Registration,
) -> std::result::Result<Subscription, OAuthError> {
    Subscription::bind(
        client,
        scope,
        Store::Atomic(store),
        "google-ai-plan",
        Some(registration),
    )
}
