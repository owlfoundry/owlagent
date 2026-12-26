//! Host-owned Web access. The Harness checks each destination and follows only one-hop replies.

use std::{collections::BTreeSet, pin::Pin, time::Instant};

use bytes::Bytes;
use futures_core::Stream;
use futures_util::StreamExt;
use owlagent_core::BoxFuture;
use owlagent_core::{ErrorKind, PrivateNetworkAccess, SafeFailure};
use owlagent_model::CancellationToken;
use serde::Serialize;
use url::Url;

use crate::{egress, failure, json_size, run::RunLimits};

/// Provider data, associated with its authorized source and never an authority grant.
#[derive(Serialize)]
pub struct Untrusted<T> {
    pub source: String,
    pub untrusted: bool,
    pub data: T,
}

impl<T> Untrusted<T> {
    pub(crate) fn new(source: String, data: T) -> Self {
        Self {
            source,
            untrusted: true,
            data,
        }
    }
}

#[derive(Serialize)]
pub struct SearchHit {
    pub url: String,
    pub title: String,
    pub snippet: String,
}

pub enum WebHop {
    Redirect(String),
    Body(Pin<Box<dyn Stream<Item = Result<Bytes, SafeFailure>> + Send>>),
}

pub enum ScrapeRoute<'a> {
    /// The Host uses the supplied URL directly and enforces the destination policy at dial.
    HostChecked,
    /// A service performs one downstream hop. The Host must attest equivalent enforcement.
    Remote { service: &'a str },
}

pub struct WebRequest<'a> {
    pub allowed_hosts: Option<&'a BTreeSet<String>>,
    /// Enforce this ceiling against all addresses from the DNS answer used to dial each hop.
    pub private_network_access: PrivateNetworkAccess,
    pub deadline: Instant,
    pub max_bytes: usize,
    pub cancel: CancellationToken,
}

pub trait WebProvider: Send + Sync {
    /// The trusted source label attached to results. Do not include credentials.
    fn source(&self) -> &str;
    fn search_endpoint(&self) -> Option<&str> {
        None
    }
    fn scrape_route(&self) -> Option<ScrapeRoute<'_>> {
        None
    }
    /// True only for a transport enforcing endpoint, TLS and proxy policy at connection time.
    fn allows(&self, endpoint: &Url) -> bool;
    /// Attest equivalent policy for the downstream destination, including redirect handling.
    fn allows_downstream(&self, _destination: &Url, _policy: &WebRequest<'_>) -> bool {
        false
    }
    fn search<'a>(
        &'a self,
        _query: &'a str,
        _policy: &'a WebRequest<'_>,
    ) -> BoxFuture<'a, Result<Vec<SearchHit>, SafeFailure>> {
        Box::pin(async { Err(denied()) })
    }
    /// Produce one hop only. On a second hop the Host must not forward the first hop's headers.
    fn scrape_hop<'a>(
        &'a self,
        _destination: &'a Url,
        _policy: &'a WebRequest<'_>,
    ) -> BoxFuture<'a, Result<WebHop, SafeFailure>> {
        Box::pin(async { Err(denied()) })
    }
}

pub struct WebAccess<'a> {
    provider: &'a dyn WebProvider,
    limits: &'a RunLimits,
}

impl<'a> WebAccess<'a> {
    #[must_use]
    pub fn new(provider: &'a dyn WebProvider, limits: &'a RunLimits) -> Self {
        Self { provider, limits }
    }

    fn policy(&self, cancel: CancellationToken) -> WebRequest<'a> {
        let deadline = Instant::now() + std::time::Duration::from_secs(30);
        WebRequest {
            allowed_hosts: self.limits.allowed_hosts.as_ref(),
            private_network_access: self.limits.private_network_access.unwrap_or_default(),
            deadline: self
                .limits
                .deadline
                .map_or(deadline, |end| end.min(deadline)),
            max_bytes: 1024 * 1024,
            cancel,
        }
    }

    /// # Errors
    /// Unavailable or restricted search, provider failure, or bounded response exceeded.
    pub async fn search(
        &self,
        query: &str,
        cancel: CancellationToken,
    ) -> Result<Untrusted<Vec<SearchHit>>, SafeFailure> {
        if self.limits.allowed_hosts.is_some() || query.is_empty() || query.len() > 4096 {
            return Err(denied());
        }
        let endpoint = self.provider.search_endpoint().ok_or_else(denied)?;
        let url = egress::checked_url(endpoint, None).map_err(|_| denied())?;
        let policy = self.policy(cancel);
        if owlagent_model::adapters::check_literal(&url, policy.private_network_access).is_err()
            || !self.provider.allows(&url)
        {
            return Err(denied());
        }
        let results = bounded(&policy, self.provider.search(query, &policy)).await?;
        json_size::compact_bytes(&results, policy.max_bytes).ok_or_else(unavailable)?;
        Ok(Untrusted::new(self.provider.source().into(), results))
    }

    /// # Errors
    /// Denied destinations, unverified downstream enforcement, timeout or oversized response.
    pub async fn scrape(
        &self,
        raw: &str,
        cancel: CancellationToken,
    ) -> Result<Untrusted<Bytes>, SafeFailure> {
        let policy = self.policy(cancel);
        let bytes = bounded(&policy, self.follow(raw, &policy)).await?;
        Ok(bytes)
    }

    async fn follow(
        &self,
        raw: &str,
        policy: &WebRequest<'_>,
    ) -> Result<Untrusted<Bytes>, SafeFailure> {
        if raw.len() > 4096 {
            return Err(denied());
        }
        let mut url = egress::checked_url(raw, policy.allowed_hosts).map_err(|_| denied())?;
        let route = self.provider.scrape_route().ok_or_else(denied)?;
        for hop in 0..=5 {
            owlagent_model::adapters::check_literal(&url, policy.private_network_access)
                .map_err(|_| denied())?;
            match route {
                ScrapeRoute::HostChecked if self.provider.allows(&url) => (),
                ScrapeRoute::Remote { service } => {
                    let service =
                        egress::checked_url(service, policy.allowed_hosts).map_err(|_| denied())?;
                    if owlagent_model::adapters::check_literal(
                        &service,
                        policy.private_network_access,
                    )
                    .is_err()
                        || !self.provider.allows(&service)
                        || !self.provider.allows_downstream(&url, policy)
                    {
                        return Err(denied());
                    }
                }
                ScrapeRoute::HostChecked => return Err(denied()),
            }
            match self
                .provider
                .scrape_hop(&url, policy)
                .await
                .map_err(|_| unavailable())?
            {
                WebHop::Redirect(location) if hop < 5 && location.len() <= 4096 => {
                    url = egress::redirect(&url, &location, policy.allowed_hosts)
                        .map_err(|_| denied())?;
                }
                WebHop::Redirect(_) => return Err(denied()),
                WebHop::Body(mut stream) => {
                    let mut result = Vec::new();
                    while let Some(bytes) = stream.next().await {
                        let bytes = bytes.map_err(|_| unavailable())?;
                        if bytes.len() > policy.max_bytes - result.len() {
                            return Err(unavailable());
                        }
                        result.extend_from_slice(&bytes);
                    }
                    return Ok(Untrusted::new(url.into(), Bytes::from(result)));
                }
            }
        }
        Err(denied())
    }
}

async fn bounded<T>(
    policy: &WebRequest<'_>,
    future: impl Future<Output = Result<T, SafeFailure>>,
) -> Result<T, SafeFailure> {
    tokio::select! {
        biased;
        () = policy.cancel.cancelled() => Err(unavailable()),
        result = tokio::time::timeout_at(policy.deadline.into(), future) => result.map_err(|_| unavailable())?,
    }
}

fn denied() -> SafeFailure {
    failure(
        ErrorKind::InputOrBinding,
        "web_destination_denied",
        "Web access is unavailable under the active destination policy.",
    )
}
fn unavailable() -> SafeFailure {
    failure(
        ErrorKind::ToolOrExecution,
        "web_unavailable",
        "The authorized Web request did not return a bounded result.",
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Remote;

    impl WebProvider for Remote {
        fn source(&self) -> &'static str {
            "fixture"
        }
        fn search_endpoint(&self) -> Option<&str> {
            Some("https://service.example/search")
        }
        fn scrape_route(&self) -> Option<ScrapeRoute<'_>> {
            Some(ScrapeRoute::Remote {
                service: "https://service.example/scrape",
            })
        }
        fn allows(&self, _: &Url) -> bool {
            true
        }
        fn search<'a>(
            &'a self,
            _: &'a str,
            _: &'a WebRequest<'_>,
        ) -> BoxFuture<'a, Result<Vec<SearchHit>, SafeFailure>> {
            panic!("must not call native search under restricted egress")
        }
        fn scrape_hop<'a>(
            &'a self,
            _: &'a Url,
            _: &'a WebRequest<'_>,
        ) -> BoxFuture<'a, Result<WebHop, SafeFailure>> {
            panic!("must not call a remote scraper without downstream proof")
        }
    }

    #[tokio::test]
    async fn restricted_web_access_refuses_native_search_and_unverified_remote_scrape_before_io() {
        let limits = RunLimits {
            allowed_hosts: Some(BTreeSet::from([
                "service.example".into(),
                "target.example".into(),
            ])),
            ..Default::default()
        };
        let web = WebAccess::new(&Remote, &limits);
        assert!(
            matches!(web.search("query", CancellationToken::new()).await, Err(error) if error.code == "web_destination_denied")
        );
        assert!(
            matches!(web.scrape("https://target.example/page", CancellationToken::new()).await, Err(error) if error.code == "web_destination_denied")
        );
    }
}
