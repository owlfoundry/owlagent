use std::{
    collections::BTreeSet,
    fmt,
    sync::Arc,
    time::{Duration, SystemTime},
};

use owlagent_core::PrivateNetworkAccess;
use reqwest::{Client, StatusCode, Url};
use serde::{Deserialize, Deserializer, de};
use serde_json::Value;

use crate::{
    ModelFuture, Transport,
    adapters::{GuardedResolver, check_literal, is_address_denied},
};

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
            url: exact_url(url, Transport::Http, allow_loopback_cleartext)
                .map_err(|_| OAuthError::TargetDenied)?,
        })
    }

    #[must_use]
    pub fn url(&self) -> &str {
        self.url.as_str()
    }

    pub(crate) const fn parsed_url(&self) -> &Url {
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
    AddressDenied,
    Rejected,
    /// A returned credential could not be attributed to the authorized identity.
    Incompatible,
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
/// Use a Host [`RefreshExchange`] for provider-specific response extensions that need
/// additional identity validation.
pub struct BearerTokenExchange {
    client: Client,
    client_secret: Option<String>,
    response_bytes: usize,
    access: PrivateNetworkAccess,
}

impl BearerTokenExchange {
    /// # Errors
    /// Rejects an empty secret, a zero response limit, or a client construction failure.
    pub fn new(client_secret: Option<String>, response_bytes: usize) -> Result<Self, OAuthError> {
        Self::new_with_access(client_secret, response_bytes, PrivateNetworkAccess::Deny)
    }

    /// Bind this exchange to an explicit direct address ceiling.
    ///
    /// # Errors
    /// Rejects an empty secret, a zero response limit, or a client construction failure.
    pub fn new_with_access(
        client_secret: Option<String>,
        response_bytes: usize,
        access: PrivateNetworkAccess,
    ) -> Result<Self, OAuthError> {
        if client_secret.as_ref().is_some_and(String::is_empty) || response_bytes == 0 {
            return Err(OAuthError::Incompatible);
        }
        let client = Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .no_proxy()
            .dns_resolver(Arc::new(GuardedResolver(access)))
            .build()
            .map_err(|_| OAuthError::NotDispatched)?;
        Ok(Self {
            client,
            client_secret,
            response_bytes,
            access,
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
            check_literal(endpoint.parsed_url(), self.access)
                .map_err(|_| RefreshFailure::AddressDenied)?;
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
                .post(endpoint.parsed_url().clone())
                .form(&form)
                .build()
                .map_err(|_| RefreshFailure::RefreshNotDispatched)?;
            let mut response = self.client.execute(request).await.map_err(|error| {
                if is_address_denied(&error) {
                    RefreshFailure::AddressDenied
                } else {
                    RefreshFailure::Uncertain
                }
            })?;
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
            decode(status, &bytes, endpoint.scope())
        })
    }
}

#[derive(Deserialize)]
struct TokenReply {
    access_token: String,
    token_type: String,
    #[serde(default, deserialize_with = "present_lifetime")]
    expires_in: Option<std::num::NonZeroU64>,
    refresh_token: Option<String>,
    error: Option<String>,
    #[serde(rename = "scope")]
    _scope: Option<String>,
    #[serde(default, deserialize_with = "present_claim")]
    issuer: Option<Value>,
    #[serde(default, deserialize_with = "present_claim")]
    iss: Option<Value>,
    #[serde(default, deserialize_with = "present_claim")]
    account: Option<Value>,
    #[serde(default, deserialize_with = "present_claim")]
    account_id: Option<Value>,
    #[serde(default, deserialize_with = "present_claim")]
    client_id: Option<Value>,
    #[serde(default, deserialize_with = "present_claim")]
    application: Option<Value>,
    #[serde(default, deserialize_with = "present_claim")]
    tenant: Option<Value>,
    #[serde(default, deserialize_with = "present_claim")]
    tenant_id: Option<Value>,
}

fn present_lifetime<'de, D: serde::Deserializer<'de>>(
    input: D,
) -> Result<Option<std::num::NonZeroU64>, D::Error> {
    std::num::NonZeroU64::deserialize(input).map(Some)
}

fn present_claim<'de, D: serde::Deserializer<'de>>(input: D) -> Result<Option<Value>, D::Error> {
    Value::deserialize(input).map(Some)
}

impl TokenReply {
    fn matches(&self, expected: &CredentialScope) -> bool {
        [
            (&self.issuer, Some(expected.issuer.as_str())),
            (&self.iss, Some(expected.issuer.as_str())),
            (&self.account, Some(expected.account.as_str())),
            (&self.account_id, Some(expected.account.as_str())),
            (&self.client_id, Some(expected.application.as_str())),
            (&self.application, Some(expected.application.as_str())),
            (&self.tenant, expected.tenant.as_deref()),
            (&self.tenant_id, expected.tenant.as_deref()),
        ]
        .into_iter()
        .all(|(claim, expected)| {
            claim.as_ref().is_none_or(|claim| {
                claim
                    .as_str()
                    .is_some_and(|declared| Some(declared) == expected)
            })
        })
    }
}

struct TokenRejection {
    error: String,
}

impl<'de> Deserialize<'de> for TokenRejection {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct RejectionVisitor;

        impl<'de> de::Visitor<'de> for RejectionVisitor {
            type Value = TokenRejection;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("a token error object with unique fields")
            }

            fn visit_map<M: de::MapAccess<'de>>(self, mut map: M) -> Result<Self::Value, M::Error> {
                let mut seen = BTreeSet::new();
                let mut error = None;
                while let Some(field) = map.next_key::<String>()? {
                    let is_error = field == "error";
                    if !seen.insert(field) {
                        return Err(de::Error::custom("duplicate token error field"));
                    }
                    if is_error {
                        error = Some(map.next_value()?);
                    } else {
                        map.next_value::<de::IgnoredAny>()?;
                    }
                }
                error
                    .map(|error| TokenRejection { error })
                    .ok_or_else(|| de::Error::missing_field("error"))
            }
        }

        deserializer.deserialize_map(RejectionVisitor)
    }
}

fn decode(
    status: StatusCode,
    bytes: &[u8],
    expected: &CredentialScope,
) -> Result<Replacement, RefreshFailure> {
    if bytes.iter().find(|byte| !byte.is_ascii_whitespace()) != Some(&b'{') {
        return Err(RefreshFailure::Uncertain);
    }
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
    if !token.matches(expected) {
        return Err(RefreshFailure::Incompatible);
    }
    if !token.token_type.eq_ignore_ascii_case("bearer")
        || token.error.is_some()
        || !valid_bearer(&token.access_token)
        || token.refresh_token.as_ref().is_some_and(String::is_empty)
    {
        return Err(RefreshFailure::Uncertain);
    }
    let expires_at = match token.expires_in {
        Some(lifetime) => SystemTime::now()
            .checked_add(Duration::from_secs(lifetime.get()))
            .ok_or(RefreshFailure::Uncertain)?,
        // The issuer supplies no expiry, so leave rotation to an explicit rejection.
        None => SystemTime::UNIX_EPOCH + Duration::from_secs(253_402_300_799),
    };
    Ok(Replacement {
        access_token: token.access_token,
        refresh_token: token.refresh_token,
        expires_at,
    })
}
