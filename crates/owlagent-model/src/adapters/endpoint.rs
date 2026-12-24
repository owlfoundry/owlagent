use std::{collections::BTreeMap, fmt, time::Duration};

use owlagent_core::{ProviderOrigin, SafeFailure};
use reqwest::{Proxy, Url};
use tokio::time::Instant;

use crate::{
    CancellationToken, Transport, interface::cancelled, projection::projection_failure,
    stream::protocol,
};

/// Optional Host ceilings; an empty explicit host list authorizes no destination.
#[derive(Clone, Default)]
pub struct EndpointPolicy {
    pub allowed_hosts: Option<Vec<String>>,
    pub allow_loopback_cleartext: bool,
    /// An explicit HTTP(S) proxy. The environment and system proxy settings are ignored.
    pub proxy: Option<String>,
    /// Host-bound non-secret parameters, e.g. Azure `api-version`. The URL itself cannot contain a query.
    pub fixed_query: BTreeMap<String, String>,
}

impl fmt::Debug for EndpointPolicy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EndpointPolicy").finish_non_exhaustive()
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TransportLimits {
    pub deadline: Duration,
    pub line_bytes: usize,
    pub event_bytes: usize,
    pub total_bytes: usize,
    pub error_bytes: usize,
}

impl Default for TransportLimits {
    fn default() -> Self {
        Self {
            deadline: Duration::from_secs(120),
            line_bytes: 1024 * 1024,
            event_bytes: 2 * 1024 * 1024,
            total_bytes: 64 * 1024 * 1024,
            error_bytes: 64 * 1024,
        }
    }
}

#[derive(Clone, Eq, PartialEq)]
pub struct AuthorizedTarget {
    pub(super) url: Url,
    pub(super) origin: ProviderOrigin,
    pub(super) transport: Transport,
}

impl fmt::Debug for AuthorizedTarget {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AuthorizedTarget").finish_non_exhaustive()
    }
}

impl AuthorizedTarget {
    #[must_use]
    pub fn url(&self) -> &str {
        self.url.as_str()
    }
    pub(crate) const fn parsed_url(&self) -> &Url {
        &self.url
    }
    #[must_use]
    pub fn origin(&self) -> &ProviderOrigin {
        &self.origin
    }
    #[must_use]
    pub const fn transport(&self) -> Transport {
        self.transport
    }
}

pub(super) struct BoundEndpoint {
    pub(super) target: AuthorizedTarget,
    pub(super) limits: TransportLimits,
    via_proxy: bool,
}

pub(crate) fn exact_url(
    raw: &str,
    transport: Transport,
    allow_loopback_cleartext: bool,
) -> Result<Url, SafeFailure> {
    let invalid = || projection_failure("invalid_provider_endpoint");
    let rest = raw.split_once("://").ok_or_else(invalid)?.1;
    let (authority, path) = rest.split_once('/').ok_or_else(invalid)?;
    if path.is_empty()
        || authority.contains('@')
        || raw.contains(['\\', '#', '?'])
        || raw.chars().any(|c| c.is_control() || c.is_whitespace())
        || path.contains('%')
        || path
            .split('/')
            .any(|part| part.is_empty() || matches!(part, "." | ".."))
    {
        return Err(invalid());
    }
    let mut url = Url::parse(raw).map_err(|_| invalid())?;
    if url.path().strip_prefix('/') != Some(path) {
        return Err(invalid());
    }
    let scheme = match (transport, url.scheme()) {
        (Transport::WebSocket, "ws") | (Transport::Http, "http") => "http",
        (Transport::WebSocket, "wss") | (Transport::Http, "https") => "https",
        _ => return Err(invalid()),
    };
    url.set_scheme(scheme).map_err(|()| invalid())?;
    let host = url.host_str().ok_or_else(invalid)?;
    let loopback = host == "localhost"
        || host
            .trim_start_matches('[')
            .trim_end_matches(']')
            .parse::<std::net::IpAddr>()
            .is_ok_and(|ip| ip.is_loopback());
    if scheme == "http" && !(allow_loopback_cleartext && loopback) {
        return Err(projection_failure("provider_endpoint_denied"));
    }
    Ok(url)
}

pub(crate) fn append_sse_query(url: &mut Url) -> Result<(), SafeFailure> {
    if url.query_pairs().any(|(key, _)| key == "alt") {
        return Err(projection_failure("invalid_provider_endpoint"));
    }
    url.query_pairs_mut().append_pair("alt", "sse");
    Ok(())
}

impl BoundEndpoint {
    pub(super) fn bind(
        raw: &str,
        origin: &ProviderOrigin,
        transport: Transport,
        policy: &EndpointPolicy,
        limits: TransportLimits,
    ) -> Result<Self, SafeFailure> {
        let invalid = || projection_failure("invalid_provider_endpoint");
        if limits.deadline.is_zero()
            || Instant::now().checked_add(limits.deadline).is_none()
            || [
                limits.line_bytes,
                limits.event_bytes,
                limits.total_bytes,
                limits.error_bytes,
            ]
            .contains(&0)
        {
            return Err(projection_failure("invalid_transport_limits"));
        }
        let mut url = exact_url(raw, transport, policy.allow_loopback_cleartext)?;
        if policy
            .allowed_hosts
            .as_ref()
            .is_some_and(|hosts| !hosts.iter().any(|candidate| host_ceiling(candidate, &url)))
        {
            return Err(projection_failure("provider_endpoint_denied"));
        }
        if policy.fixed_query.keys().any(String::is_empty) {
            return Err(invalid());
        }
        if !policy.fixed_query.is_empty() {
            url.query_pairs_mut().extend_pairs(&policy.fixed_query);
        }
        Ok(Self {
            target: AuthorizedTarget {
                url,
                origin: origin.clone(),
                transport,
            },
            limits,
            via_proxy: policy.proxy.is_some(),
        })
    }

    #[cfg(feature = "realtime")]
    pub(super) fn bind_live(
        raw: &str,
        route: &crate::ModelRoute,
        policy: &EndpointPolicy,
        limits: TransportLimits,
    ) -> Result<Self, SafeFailure> {
        let mut endpoint = Self::bind(raw, &route.origin, Transport::WebSocket, policy, limits)?;
        if policy.fixed_query.contains_key("model") {
            return Err(projection_failure("invalid_provider_endpoint"));
        }
        set_live_model(&mut endpoint.target.url, &route.model_id);
        Ok(endpoint)
    }

    pub(super) const fn via_proxy(&self) -> bool {
        self.via_proxy
    }
}

#[cfg(feature = "realtime")]
pub(crate) fn set_live_model(url: &mut Url, model_id: &str) {
    url.query_pairs_mut().append_pair("model", model_id);
}

pub(super) fn host_ceiling(candidate: &str, target: &Url) -> bool {
    if candidate.is_empty()
        || candidate.contains(['/', '\\', '@', '?', '#', '%'])
        || candidate
            .chars()
            .any(|c| c.is_control() || c.is_whitespace())
    {
        return false;
    }
    // Using the same scheme supplies the correct implicit default port and canonical host.
    Url::parse(&format!("{}://{candidate}", target.scheme())).is_ok_and(|url| {
        url.host_str() == target.host_str()
            && url.port_or_known_default() == target.port_or_known_default()
    })
}

pub(super) fn scoped_client(
    policy: &EndpointPolicy,
    transport: Transport,
) -> Result<reqwest::Client, SafeFailure> {
    let invalid = || projection_failure("unsupported_transport_policy");
    let mut builder = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .retry(reqwest::retry::never())
        .no_proxy();
    if transport == Transport::WebSocket {
        builder = builder.http1_only();
    }
    if let Some(proxy) = &policy.proxy {
        let url = Url::parse(proxy).map_err(|_| invalid())?;
        if !matches!(url.scheme(), "http" | "https")
            || url.query().is_some()
            || url.fragment().is_some()
            || url.path() != "/"
        {
            return Err(invalid());
        }
        builder = builder.proxy(Proxy::all(url).map_err(|_| invalid())?);
    }
    builder.build().map_err(|_| invalid())
}

#[derive(Clone)]
pub(super) struct IoScope {
    deadline: Instant,
    cancel: CancellationToken,
}

impl IoScope {
    pub(super) fn new(limits: TransportLimits, cancel: CancellationToken) -> Self {
        Self {
            deadline: Instant::now() + limits.deadline,
            cancel,
        }
    }

    #[cfg(feature = "realtime")]
    pub(super) const fn until(deadline: Instant, cancel: CancellationToken) -> Self {
        Self { deadline, cancel }
    }

    pub(super) async fn run<T>(
        &self,
        operation: impl Future<Output = T>,
    ) -> Result<T, SafeFailure> {
        tokio::select! {
            biased;
            () = self.cancel.cancelled() => Err(cancelled()),
            () = tokio::time::sleep_until(self.deadline) => Err(protocol("provider_deadline_exceeded")),
            result = operation => Ok(result),
        }
    }
}
