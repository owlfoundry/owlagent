//! Host-bound OAuth access grants and refresh-token rotation.
//!
//! Share one [`RotationOwner`] across every model, API path, and transport using the
//! same refresh token. For independent processes use an [`AtomicStore`]: only a
//! durable reservation coordinates writers across process boundaries.

mod rotation;
mod token;

use std::{fmt, sync::Arc, time::SystemTime};

use owlagent_core::{ErrorKind, ProviderOrigin, RetryHint, SafeFailure};
use reqwest::{
    Url,
    header::{AUTHORIZATION, HeaderMap, HeaderValue},
};

use crate::{
    CancellationToken, ModelFuture, Transport,
    adapters::{AuthSource, AuthorizedTarget, ScopedHeaders},
};

pub use rotation::{
    AccessGrantSource, AtomicRecord, AtomicStore, Reservation, Resolution, RotationOwner, SdkStore,
    StoreError, Version,
};
pub use token::{BearerTokenExchange, RefreshExchange, RefreshFailure, Replacement, TokenEndpoint};

/// Stable identity of one stored grant. These identifiers are not credentials.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CredentialScope {
    pub persistence: String,
    pub provider_family: String,
    pub issuer: String,
    pub account: String,
    pub application: String,
    pub tenant: Option<String>,
}

impl CredentialScope {
    fn valid(&self) -> bool {
        [
            &self.persistence,
            &self.provider_family,
            &self.issuer,
            &self.account,
            &self.application,
        ]
        .into_iter()
        .all(|identity| !identity.is_empty())
            && self.tenant.as_ref().is_none_or(|tenant| !tenant.is_empty())
    }
}

/// The complete credential version. Keep it in Host credential storage, not history.
#[derive(Clone, Eq, PartialEq)]
pub struct CredentialSet {
    scope: CredentialScope,
    generation: u64,
    expires_at: SystemTime,
    access_token: String,
    refresh_token: Option<String>,
}

impl fmt::Debug for CredentialSet {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CredentialSet").finish_non_exhaustive()
    }
}

impl CredentialSet {
    /// # Errors
    /// Rejects missing credentials or invalid scope and bearer values.
    pub fn new(
        scope: CredentialScope,
        generation: u64,
        expires_at: SystemTime,
        access_token: String,
        refresh_token: Option<String>,
    ) -> Result<Self, OAuthError> {
        if !scope.valid()
            || !valid_bearer(&access_token)
            || refresh_token.as_ref().is_some_and(String::is_empty)
        {
            return Err(OAuthError::Incompatible);
        }
        Ok(Self {
            scope,
            generation,
            expires_at,
            access_token,
            refresh_token,
        })
    }

    #[must_use]
    pub const fn scope(&self) -> &CredentialScope {
        &self.scope
    }

    #[must_use]
    pub const fn generation(&self) -> u64 {
        self.generation
    }

    #[must_use]
    pub const fn expires_at(&self) -> SystemTime {
        self.expires_at
    }

    /// Secret. Use only for Host credential persistence or the bound resource request.
    #[must_use]
    pub fn access_token(&self) -> &str {
        &self.access_token
    }

    /// Secret. Use only for Host credential persistence or the bound token exchange.
    #[must_use]
    pub fn refresh_token(&self) -> Option<&str> {
        self.refresh_token.as_deref()
    }
}

fn valid_bearer(value: &str) -> bool {
    let core = value.trim_end_matches('=');
    !core.is_empty()
        && core
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"-._~+/".contains(&byte))
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum OAuthError {
    TargetDenied,
    Incompatible,
    Reauthenticate,
    Persistence,
    Reconcile,
    NotDispatched,
}

impl OAuthError {
    const ALL: [Self; 6] = [
        Self::TargetDenied,
        Self::Incompatible,
        Self::Reauthenticate,
        Self::Persistence,
        Self::Reconcile,
        Self::NotDispatched,
    ];

    const fn code(self) -> &'static str {
        match self {
            Self::TargetDenied => "oauth_target_denied",
            Self::Incompatible => "oauth_incompatible_credentials",
            Self::Reauthenticate => "oauth_reauthenticate",
            Self::Persistence => "oauth_persistence_failed",
            Self::Reconcile => "oauth_rotation_unconfirmed",
            Self::NotDispatched => "oauth_refresh_not_dispatched",
        }
    }

    pub(crate) fn normalize(failure: &SafeFailure) -> Option<SafeFailure> {
        Self::ALL
            .into_iter()
            .find(|kind| kind.code() == failure.code)
            .map(SafeFailure::from)
    }
}

impl fmt::Display for OAuthError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.code())
    }
}

impl std::error::Error for OAuthError {}

impl From<OAuthError> for SafeFailure {
    fn from(error: OAuthError) -> Self {
        let (message, hint) = match error {
            OAuthError::TargetDenied => (
                "OAuth credentials are not bound to this destination.",
                RetryHint::Never,
            ),
            OAuthError::Incompatible => (
                "The OAuth credential version or scope is incompatible.",
                RetryHint::Never,
            ),
            OAuthError::Reauthenticate => (
                "The OAuth grant requires explicit reauthentication.",
                RetryHint::Never,
            ),
            OAuthError::Persistence => (
                "OAuth credentials could not be persisted.",
                RetryHint::Reconcile,
            ),
            OAuthError::Reconcile => (
                "The OAuth rotation requires reconciliation.",
                RetryHint::Reconcile,
            ),
            OAuthError::NotDispatched => ("The OAuth exchange did not dispatch.", RetryHint::Retry),
        };
        Self {
            retry_hint: Some(hint),
            ..crate::failure(ErrorKind::InputOrBinding, error.code(), message)
        }
    }
}

/// One Host-authorized logical origin, exact API URL, and transport.
#[derive(Clone)]
pub struct OAuthTarget {
    origin: ProviderOrigin,
    url: Url,
    transport: Transport,
}

impl OAuthTarget {
    /// # Errors
    /// Rejects missing account identity, unsupported transport, and unsafe URLs.
    pub fn new(
        origin: ProviderOrigin,
        url: &str,
        transport: Transport,
        allow_loopback_cleartext: bool,
    ) -> Result<Self, OAuthError> {
        if origin.account.as_ref().is_none_or(String::is_empty)
            || !origin.is_compatible_with(&origin)
        {
            return Err(OAuthError::TargetDenied);
        }
        Ok(Self {
            origin,
            url: exact_url(url, transport, allow_loopback_cleartext)?,
            transport,
        })
    }

    /// Bind the live WebSocket grant to the same model query constructed by `CodexLiveModel`.
    ///
    /// # Errors
    /// Rejects an invalid route, missing account or a URL with a caller-supplied query.
    #[cfg(feature = "realtime")]
    pub fn for_live(
        route: &crate::ModelRoute,
        ws_url: &str,
        allow_loopback_cleartext: bool,
    ) -> Result<Self, OAuthError> {
        if !route.valid() {
            return Err(OAuthError::TargetDenied);
        }
        let mut target = Self::new(
            route.origin.clone(),
            ws_url,
            Transport::WebSocket,
            allow_loopback_cleartext,
        )?;
        crate::realtime::set_live_model(&mut target.url, &route.model_id);
        Ok(target)
    }

    fn matches(&self, target: &AuthorizedTarget) -> bool {
        self.transport == target.transport()
            && self.origin.is_compatible_with(target.origin())
            && &self.url == target.url()
    }
}

fn exact_url(
    raw: &str,
    transport: Transport,
    allow_loopback_cleartext: bool,
) -> Result<Url, OAuthError> {
    let denied = OAuthError::TargetDenied;
    let (_, rest) = raw.split_once("://").ok_or(denied)?;
    let (authority, path) = rest.split_once('/').ok_or(denied)?;
    if authority.contains('@')
        || raw.contains(['\\', '#', '?'])
        || path.contains('%')
        || raw.chars().any(|c| c.is_control() || c.is_whitespace())
        || path
            .split('/')
            .any(|part| part.is_empty() || matches!(part, "." | ".."))
    {
        return Err(denied);
    }
    let mut url = Url::parse(raw).map_err(|_| denied)?;
    let scheme = match (transport, url.scheme()) {
        (Transport::Http, "https") | (Transport::WebSocket, "wss") => "https",
        (Transport::Http, "http") | (Transport::WebSocket, "ws") => "http",
        _ => return Err(denied),
    };
    let host = url.host_str().ok_or(denied)?;
    let loopback = host == "localhost"
        || host
            .trim_matches(['[', ']'])
            .parse::<std::net::IpAddr>()
            .is_ok_and(|ip| ip.is_loopback());
    if url.path().strip_prefix('/') != Some(path)
        || (scheme == "http" && !(allow_loopback_cleartext && loopback))
    {
        return Err(denied);
    }
    url.set_scheme(scheme).map_err(|()| denied)?;
    Ok(url)
}

/// The opt-in OAuth implementation of [`AuthSource`].
pub struct OAuthAuthSource {
    targets: Vec<OAuthTarget>,
    owner: Arc<RotationOwner>,
}

impl OAuthAuthSource {
    /// # Errors
    /// Rejects empty grants and grants that do not match the owner's account and provider family.
    pub fn bind(owner: Arc<RotationOwner>, targets: Vec<OAuthTarget>) -> Result<Self, OAuthError> {
        if targets.is_empty()
            || targets.iter().any(|target| {
                target.origin.account.as_deref() != Some(&owner.scope().account)
                    || target.origin.api_family != owner.scope().provider_family
            })
        {
            return Err(OAuthError::TargetDenied);
        }
        Ok(Self { targets, owner })
    }
}

impl AuthSource for OAuthAuthSource {
    fn headers<'a>(
        &'a self,
        target: &'a AuthorizedTarget,
        cancel: CancellationToken,
    ) -> ModelFuture<'a, Result<ScopedHeaders, SafeFailure>> {
        Box::pin(async move {
            if !self.targets.iter().any(|grant| grant.matches(target)) {
                return Err(OAuthError::TargetDenied.into());
            }
            let grant = self.owner.grant(None, cancel).await?;
            scope_headers(target, self.owner.clone(), &grant)
        })
    }
}

fn scope_headers(
    target: &AuthorizedTarget,
    owner: Arc<RotationOwner>,
    grant: &CredentialSet,
) -> Result<ScopedHeaders, SafeFailure> {
    let mut headers = HeaderMap::new();
    headers.insert(
        AUTHORIZATION,
        HeaderValue::from_str(&format!("Bearer {}", grant.access_token()))
            .map_err(|_| OAuthError::Incompatible)?,
    );
    let mut scoped = ScopedHeaders::for_target(
        target,
        headers,
        owner.socket_scope(),
        grant.generation.to_string(),
    );
    scoped.recovery = Some(RecoveryTicket {
        owner,
        target: target.clone(),
        generation: grant.generation,
    });
    Ok(scoped)
}

/// Adapter-only evidence: this exact authorization was actually presented on the wire.
pub(crate) struct RecoveryTicket {
    owner: Arc<RotationOwner>,
    target: AuthorizedTarget,
    generation: u64,
}

impl RecoveryTicket {
    pub(crate) fn note_rejection(&self) {
        self.owner.note_access_rejection(self.generation);
    }

    pub(crate) async fn recover(
        self,
        target: &AuthorizedTarget,
        cancel: CancellationToken,
    ) -> Result<ScopedHeaders, SafeFailure> {
        if &self.target != target {
            return Err(OAuthError::TargetDenied.into());
        }
        let grant = self.owner.grant(Some(self.generation), cancel).await?;
        scope_headers(target, self.owner, &grant)
    }
}
