use std::time::{Duration, SystemTime};

use reqwest::{Client, StatusCode, Url};
use serde::Deserialize;

use crate::{ModelFuture, Transport};

use super::{CredentialScope, CredentialSet, OAuthError, exact_url, valid_bearer};

/// Separately authorized token URL and credential identity. Never receives model headers.
pub struct TokenEndpoint {
    pub(super) scope: CredentialScope,
    url: Url,
}

impl TokenEndpoint {
    /// # Errors
    /// Rejects unsafe destinations or an incomplete credential scope.
    pub fn new(
        scope: CredentialScope,
        url: &str,
        allow_loopback_cleartext: bool,
    ) -> Result<Self, OAuthError> {
        if !scope.valid() {
            return Err(OAuthError::Incompatible);
        }
        Ok(Self {
            scope,
            url: exact_url(url, Transport::Http, allow_loopback_cleartext)?,
        })
    }

    #[must_use]
    pub const fn url(&self) -> &Url {
        &self.url
    }

    #[must_use]
    pub const fn scope(&self) -> &CredentialScope {
        &self.scope
    }
}

/// Sanitized evidence from exactly one attempted exchange. `RefreshNotDispatched`
/// requires positive proof that the request never left the client.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RefreshFailure {
    RefreshNotDispatched,
    Rejected,
    Uncertain,
}

/// Secret material returned by the issuer. `None` retains the existing refresh token.
pub struct Replacement {
    pub access_token: String,
    pub refresh_token: Option<String>,
    pub expires_at: SystemTime,
}

/// Host SDK or exchange integration. Issue at most one exchange against the exact
/// `endpoint`; do not follow redirects, retry implicitly, or log credentials.
/// Return a replacement only after validating any provider-specific identity fields.
pub trait RefreshExchange: Send + Sync + 'static {
    fn exchange<'a>(
        &'a self,
        endpoint: &'a TokenEndpoint,
        current: &'a CredentialSet,
    ) -> ModelFuture<'a, Result<Replacement, RefreshFailure>>;
}

/// Form-encoded OAuth refresh with an optional `client_secret` body parameter.
/// Uses an isolated direct client with redirects, retries, and ambient proxies disabled.
pub struct BearerTokenExchange {
    client: Client,
    client_secret: Option<String>,
    response_bytes: usize,
}

impl BearerTokenExchange {
    /// # Errors
    /// Rejects an empty secret, a zero response limit, or a client construction failure.
    pub fn new(client_secret: Option<String>, response_bytes: usize) -> Result<Self, OAuthError> {
        if client_secret.as_ref().is_some_and(String::is_empty) || response_bytes == 0 {
            return Err(OAuthError::Incompatible);
        }
        let client = Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .no_proxy()
            .http1_only()
            .build()
            .map_err(|_| OAuthError::NotDispatched)?;
        Ok(Self {
            client,
            client_secret,
            response_bytes,
        })
    }
}

impl RefreshExchange for BearerTokenExchange {
    fn exchange<'a>(
        &'a self,
        endpoint: &'a TokenEndpoint,
        current: &'a CredentialSet,
    ) -> ModelFuture<'a, Result<Replacement, RefreshFailure>> {
        Box::pin(async move {
            let Some(refresh_token) = current
                .refresh_token()
                .filter(|_| current.scope() == endpoint.scope())
            else {
                return Err(RefreshFailure::RefreshNotDispatched);
            };
            let mut form = vec![
                ("grant_type", "refresh_token"),
                ("refresh_token", refresh_token),
                ("client_id", endpoint.scope.application.as_str()),
            ];
            if let Some(secret) = &self.client_secret {
                form.push(("client_secret", secret));
            }
            let request = self
                .client
                .post(endpoint.url.clone())
                .form(&form)
                .build()
                .map_err(|_| RefreshFailure::RefreshNotDispatched)?;
            let mut response = self
                .client
                .execute(request)
                .await
                .map_err(|_| RefreshFailure::Uncertain)?;
            let status = response.status();
            if !matches!(
                status,
                StatusCode::OK | StatusCode::BAD_REQUEST | StatusCode::UNAUTHORIZED
            ) {
                return Err(RefreshFailure::Uncertain);
            }
            let mut bytes = Vec::new();
            while let Some(chunk) = response
                .chunk()
                .await
                .map_err(|_| RefreshFailure::Uncertain)?
            {
                if chunk.len() > self.response_bytes.saturating_sub(bytes.len()) {
                    return Err(RefreshFailure::Uncertain);
                }
                bytes.extend_from_slice(&chunk);
            }
            decode(status, &bytes)
        })
    }
}

#[derive(Deserialize)]
struct TokenReply {
    access_token: String,
    token_type: String,
    expires_in: u64,
    #[serde(default, deserialize_with = "optional_refresh")]
    refresh_token: Option<String>,
    error: Option<String>,
}

fn optional_refresh<'de, D: serde::Deserializer<'de>>(
    input: D,
) -> Result<Option<String>, D::Error> {
    String::deserialize(input).map(Some)
}

#[derive(Deserialize)]
struct TokenRejection {
    error: String,
}

fn decode(status: StatusCode, bytes: &[u8]) -> Result<Replacement, RefreshFailure> {
    if status != StatusCode::OK {
        let rejection: TokenRejection =
            serde_json::from_slice(bytes).map_err(|_| RefreshFailure::Uncertain)?;
        return Err(
            if matches!(
                rejection.error.as_str(),
                "invalid_grant"
                    | "invalid_client"
                    | "unauthorized_client"
                    | "unsupported_grant_type"
                    | "invalid_scope"
            ) {
                RefreshFailure::Rejected
            } else {
                RefreshFailure::Uncertain
            },
        );
    }
    let token: TokenReply = serde_json::from_slice(bytes).map_err(|_| RefreshFailure::Uncertain)?;
    if !token.token_type.eq_ignore_ascii_case("bearer")
        || token.error.is_some()
        || !valid_bearer(&token.access_token)
        || token.refresh_token.as_ref().is_some_and(String::is_empty)
    {
        return Err(RefreshFailure::Uncertain);
    }
    let expires_at = SystemTime::now()
        .checked_add(Duration::from_secs(token.expires_in))
        .ok_or(RefreshFailure::Uncertain)?;
    Ok(Replacement {
        access_token: token.access_token,
        refresh_token: token.refresh_token,
        expires_at,
    })
}
