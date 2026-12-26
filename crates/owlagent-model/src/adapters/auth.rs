use std::{fmt, sync::Arc};

use owlagent_core::SafeFailure;
use reqwest::header::{AUTHORIZATION, HeaderMap, HeaderName, HeaderValue};

use crate::{CancellationToken, ModelFuture, projection::projection_failure};

use super::endpoint::AuthorizedTarget;

/// Retrieves request-local authorization for an already checked destination.
pub trait AuthSource: Send + Sync {
    /// Whether obtaining or refreshing credentials performs no network I/O.
    /// Undeclared credential egress cannot be inferred from the inference endpoint.
    fn is_network_free(&self) -> bool {
        false
    }

    fn headers<'a>(
        &'a self,
        target: &'a AuthorizedTarget,
        cancel: CancellationToken,
    ) -> ModelFuture<'a, Result<ScopedHeaders, SafeFailure>>;
}

/// Headers fenced to an exact authorized target and opaque, non-secret credential identity.
pub struct ScopedHeaders {
    pub(super) target: AuthorizedTarget,
    pub(super) headers: HeaderMap,
    pub(super) scope: String,
    pub(super) revision: String,
    #[cfg(feature = "oauth")]
    pub(crate) recovery: Option<crate::oauth::RecoveryTicket>,
}

impl fmt::Debug for ScopedHeaders {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ScopedHeaders").finish_non_exhaustive()
    }
}

impl ScopedHeaders {
    pub(super) fn account(&self) -> &str {
        #[cfg(feature = "oauth")]
        if let Some(ticket) = &self.recovery {
            return ticket.account();
        }
        &self.scope
    }

    /// # Errors
    /// Rejects an invalid header name or value without including either in the error.
    pub fn for_target<N, V>(
        target: &AuthorizedTarget,
        headers: impl IntoIterator<Item = (N, V)>,
        scope: String,
        revision: String,
    ) -> Result<Self, SafeFailure>
    where
        N: AsRef<str>,
        V: AsRef<str>,
    {
        let invalid = || projection_failure("invalid_provider_credentials");
        let mut map = HeaderMap::new();
        for (name, value) in headers {
            let name = HeaderName::from_bytes(name.as_ref().as_bytes()).map_err(|_| invalid())?;
            let mut value = HeaderValue::from_str(value.as_ref()).map_err(|_| invalid())?;
            value.set_sensitive(true);
            map.insert(name, value);
        }
        Ok(Self::from_header_map(target, map, scope, revision))
    }

    pub(crate) fn from_header_map(
        target: &AuthorizedTarget,
        mut headers: HeaderMap,
        scope: String,
        revision: String,
    ) -> Self {
        for value in headers.values_mut() {
            value.set_sensitive(true);
        }
        Self {
            target: target.clone(),
            headers,
            scope,
            revision,
            #[cfg(feature = "oauth")]
            recovery: None,
        }
    }
}

/// An explicit credential header with no ambient lookup or refresh.
pub struct StaticApiKey {
    name: HeaderName,
    value: HeaderValue,
    account: String,
}

impl fmt::Debug for StaticApiKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StaticApiKey").finish_non_exhaustive()
    }
}

impl StaticApiKey {
    /// # Errors
    /// Rejects an empty or malformed key without including it in the error.
    pub fn new(key: &str) -> Result<Self, SafeFailure> {
        if key.is_empty() || key.bytes().any(|value| !value.is_ascii_graphic()) {
            return Err(projection_failure("invalid_provider_credentials"));
        }
        Self::header(AUTHORIZATION.as_str(), &format!("Bearer {key}"))
    }

    /// Set the credential header and its full value, using the default `static` account.
    ///
    /// # Errors
    /// Rejects an invalid header name or value without including either in the error.
    pub fn header(name: &str, value: &str) -> Result<Self, SafeFailure> {
        let invalid = || projection_failure("invalid_provider_credentials");
        let name = HeaderName::from_bytes(name.as_bytes()).map_err(|_| invalid())?;
        if value.is_empty() || value.trim() != value {
            return Err(invalid());
        }
        let mut value = HeaderValue::from_str(value).map_err(|_| invalid())?;
        value.set_sensitive(true);
        Ok(Self {
            name,
            value,
            account: "static".into(),
        })
    }

    /// Associate the header with the route's non-secret account identifier.
    #[must_use]
    pub fn with_account(mut self, account: impl Into<String>) -> Self {
        self.account = account.into();
        self
    }
}

impl AuthSource for StaticApiKey {
    fn is_network_free(&self) -> bool {
        true
    }

    fn headers<'a>(
        &'a self,
        target: &'a AuthorizedTarget,
        _: CancellationToken,
    ) -> ModelFuture<'a, Result<ScopedHeaders, SafeFailure>> {
        Box::pin(async move {
            let mut headers = HeaderMap::new();
            headers.insert(self.name.clone(), self.value.clone());
            Ok(ScopedHeaders::from_header_map(
                target,
                headers,
                self.account.clone(),
                "bound".into(),
            ))
        })
    }
}

type Callback = dyn for<'a> Fn(
        &'a AuthorizedTarget,
        CancellationToken,
    ) -> ModelFuture<'a, Result<ScopedHeaders, SafeFailure>>
    + Send
    + Sync;

pub struct CallbackAuth(Arc<Callback>);

impl CallbackAuth {
    pub fn new(
        callback: impl for<'a> Fn(
            &'a AuthorizedTarget,
            CancellationToken,
        ) -> ModelFuture<'a, Result<ScopedHeaders, SafeFailure>>
        + Send
        + Sync
        + 'static,
    ) -> Self {
        Self(Arc::new(callback))
    }
}

impl AuthSource for CallbackAuth {
    fn headers<'a>(
        &'a self,
        target: &'a AuthorizedTarget,
        cancel: CancellationToken,
    ) -> ModelFuture<'a, Result<ScopedHeaders, SafeFailure>> {
        (self.0)(target, cancel)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Transport, testing::fixture_profile};

    #[tokio::test]
    async fn static_headers_are_sensitive_and_scoped_to_the_bound_target() {
        let target = AuthorizedTarget {
            url: "https://example.test/model".parse().unwrap(),
            origin: fixture_profile().route.origin,
            transport: Transport::Http,
        };
        for (key, name, value, account) in [
            (
                StaticApiKey::new("fixture-key").unwrap(),
                "authorization",
                "Bearer fixture-key",
                "static",
            ),
            (
                StaticApiKey::header("x-api-key", "fixture-key")
                    .unwrap()
                    .with_account("provider-account"),
                "x-api-key",
                "fixture-key",
                "provider-account",
            ),
        ] {
            let scoped = key
                .headers(&target, CancellationToken::new())
                .await
                .unwrap();
            assert_eq!(scoped.target, target);
            assert_eq!(scoped.scope, account);
            assert_eq!(scoped.revision, "bound");
            assert_eq!(scoped.headers.len(), 1);
            assert_eq!(scoped.headers[name], value);
            assert!(scoped.headers[name].is_sensitive());
            assert!(!format!("{key:?} {scoped:?}").contains("fixture-key"));
        }
    }

    #[test]
    fn malformed_credentials_are_reported_without_echoing_inputs() {
        for key in [
            StaticApiKey::new("fixture-key bad"),
            StaticApiKey::header("fixture-key bad", "fixture-key"),
            StaticApiKey::header("x-goog-api-key", "fixture-key\r\n"),
            StaticApiKey::header("x-api-key", ""),
            StaticApiKey::header("x-api-key", "   "),
            StaticApiKey::header("x-api-key", " fixture-key"),
            StaticApiKey::header("x-api-key", "fixture-key "),
        ] {
            let error = key.unwrap_err();
            assert_eq!(error.code, "invalid_provider_credentials");
            assert!(!format!("{error:?}").contains("fixture-key"));
        }
        let target = AuthorizedTarget {
            url: "https://example.test/model".parse().unwrap(),
            origin: fixture_profile().route.origin,
            transport: Transport::Http,
        };
        let scoped = ScopedHeaders::for_target(
            &target,
            [("x-api-key", "fixture-key")],
            "acct".into(),
            "rev".into(),
        )
        .unwrap();
        assert_eq!(scoped.headers["x-api-key"], "fixture-key");
        assert!(scoped.headers["x-api-key"].is_sensitive());
        for bad in [
            ScopedHeaders::for_target(
                &target,
                [("bad header", "fixture-key")],
                "acct".into(),
                "rev".into(),
            ),
            ScopedHeaders::for_target(
                &target,
                [("x-api-key", "fixture-key\r\n")],
                "acct".into(),
                "rev".into(),
            ),
        ] {
            let error = bad.unwrap_err();
            assert_eq!(error.code, "invalid_provider_credentials");
            assert!(!format!("{error:?}").contains("fixture-key"));
        }
    }
}
