use std::{fmt, sync::Arc};

use owlagent_core::SafeFailure;
use reqwest::header::{AUTHORIZATION, HeaderMap, HeaderValue};

use crate::{CancellationToken, ModelFuture, projection::projection_failure};

use super::endpoint::AuthorizedTarget;

/// Retrieves request-local authorization for an already checked destination.
pub trait AuthSource: Send + Sync {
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
    #[must_use]
    pub fn for_target(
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

/// A static `OpenAI` bearer key, with no ambient lookup or refresh.
pub struct StaticApiKey(HeaderValue);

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
        let mut value = HeaderValue::from_str(&format!("Bearer {key}"))
            .map_err(|_| projection_failure("invalid_provider_credentials"))?;
        value.set_sensitive(true);
        Ok(Self(value))
    }
}

impl AuthSource for StaticApiKey {
    fn headers<'a>(
        &'a self,
        target: &'a AuthorizedTarget,
        _: CancellationToken,
    ) -> ModelFuture<'a, Result<ScopedHeaders, SafeFailure>> {
        Box::pin(async move {
            let mut headers = HeaderMap::new();
            headers.insert(AUTHORIZATION, self.0.clone());
            Ok(ScopedHeaders::for_target(
                target,
                headers,
                "static".into(),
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
