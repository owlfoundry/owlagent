use std::{error::Error, io, sync::Arc, time::Duration};

use owlagent_core::{AddressDenied, PrivateNetworkAccess};

use reqwest::{
    Client, StatusCode, Url,
    dns::{Addrs, Name, Resolve, Resolving},
    header::{self, HeaderMap, HeaderValue},
};

use crate::{DEFAULT_SOURCE_URL, PriceError};

struct MirrorResolver(PrivateNetworkAccess);

impl Resolve for MirrorResolver {
    fn resolve(&self, name: Name) -> Resolving {
        let access = self.0;
        Box::pin(async move {
            let answers: Vec<_> = tokio::net::lookup_host((name.as_str(), 0)).await?.collect();
            if answers.is_empty() {
                return Err(io::Error::new(io::ErrorKind::NotFound, "empty DNS result").into());
            }
            access.check_resolved(&answers)?;
            Ok(Box::new(answers.into_iter()) as Addrs)
        })
    }
}

pub(super) const MAX_BODY: usize = 4 * 1024 * 1024;

/// Host-selected pricing mirror and its dedicated, unauthenticated client.
#[derive(Debug)]
pub struct HttpPriceSource {
    url: Url,
    client: Client,
}

#[derive(Clone, Debug, thiserror::Error)]
pub enum RefreshError {
    #[error("pricing mirror must be an absolute HTTPS URL without userinfo, query or fragment")]
    InvalidUrl,
    #[error("could not initialize the pricing HTTP client")]
    Client,
    #[error(transparent)]
    AddressDenied(#[from] AddressDenied),
    #[error("pricing HTTP request or response body failed")]
    Transport,
    #[error("unexpected pricing HTTP status {0}")]
    Status(StatusCode),
    #[error("pricing mirror returned an unmatched HTTP validator")]
    UnmatchedValidator,
    #[error("pricing mirror returned a malformed ETag")]
    InvalidEtag,
    #[error("pricing mirror returned an unsupported content encoding")]
    ContentEncoding,
    #[error("pricing response exceeds 4 MiB")]
    TooLarge,
    #[error(transparent)]
    Price(#[from] PriceError),
    #[error("pricing cache disk operation failed")]
    Disk(#[source] Arc<io::Error>),
    #[error("pricing cache file is invalid or belongs to a different source")]
    InvalidDiskCache,
    #[error("pricing cache blocking task did not finish")]
    BlockingTask,
    #[error("pricing cache TTL and error backoff must be positive and representable")]
    InvalidTiming,
}

impl RefreshError {
    pub(super) fn disk(error: io::Error) -> Self {
        Self::Disk(Arc::new(error))
    }
}

#[derive(Clone, Debug)]
pub(super) struct Validator {
    url: Url,
    etag: HeaderValue,
}

pub(super) enum Fetch {
    Unchanged,
    Body {
        bytes: Vec<u8>,
        validator: Option<Validator>,
    },
}

impl HttpPriceSource {
    /// Construct a source for the published genai-prices v3 feed.
    ///
    /// # Errors
    /// Returns an error if the HTTP client cannot be initialized.
    pub fn upstream() -> Result<Self, RefreshError> {
        Self::new(DEFAULT_SOURCE_URL)
    }

    /// Construct an HTTPS mirror source. Queries are intentionally unsupported, including
    /// presigned URLs; the client does not use credentials, a proxy, redirects or retries.
    ///
    /// # Errors
    /// Rejects an invalid mirror URL or an unavailable HTTP client.
    pub fn new(url: &str) -> Result<Self, RefreshError> {
        Self::new_with_access(url, PrivateNetworkAccess::Deny)
    }

    /// Bind an HTTPS mirror and explicit direct network ceiling.
    ///
    /// # Errors
    /// Rejects an invalid or denied URL or an unavailable HTTP client.
    pub fn new_with_access(url: &str, access: PrivateNetworkAccess) -> Result<Self, RefreshError> {
        let authority = url
            .strip_prefix("https://")
            .ok_or(RefreshError::InvalidUrl)?
            .split(['/', '?', '#'])
            .next()
            .unwrap_or_default();
        if authority.is_empty() || authority.contains(['@', '\\']) {
            return Err(RefreshError::InvalidUrl);
        }
        let url = Url::parse(url).map_err(|_| RefreshError::InvalidUrl)?;
        if url.host().is_none()
            || !url.username().is_empty()
            || url.password().is_some()
            || url.query().is_some()
            || url.fragment().is_some()
        {
            return Err(RefreshError::InvalidUrl);
        }
        Self::build(url, true, access)
    }

    fn build(
        url: Url,
        https_only: bool,
        access: PrivateNetworkAccess,
    ) -> Result<Self, RefreshError> {
        if let Some(ip) = url
            .host_str()
            .and_then(|host| host.trim_matches(['[', ']']).parse().ok())
        {
            access.check(ip)?;
        }
        let client = Client::builder()
            .https_only(https_only)
            .user_agent(crate::ADAPTER_REVISION)
            .no_proxy()
            .dns_resolver(Arc::new(MirrorResolver(access)))
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .no_gzip()
            .no_brotli()
            .no_deflate()
            .no_zstd()
            .connect_timeout(Duration::from_secs(3))
            .timeout(Duration::from_secs(15))
            .build()
            .map_err(|_| RefreshError::Client)?;
        Ok(Self { url, client })
    }

    #[cfg(test)]
    pub(super) fn loopback(addr: std::net::SocketAddr) -> Self {
        assert!(addr.ip().is_loopback());
        Self::build(
            Url::parse(&format!("http://{addr}/prices")).unwrap(),
            false,
            PrivateNetworkAccess::AllowLocal,
        )
        .unwrap()
    }

    pub(super) fn identity(&self) -> &str {
        self.url.as_str()
    }

    pub(super) fn restore_validator(&self, etag: &[u8]) -> Result<Validator, RefreshError> {
        let etag = HeaderValue::from_bytes(etag).map_err(|_| RefreshError::InvalidEtag)?;
        validate_etag(&etag)?;
        Ok(Validator {
            url: self.url.clone(),
            etag,
        })
    }

    pub(super) async fn fetch(&self, previous: Option<&Validator>) -> Result<Fetch, RefreshError> {
        let mut request = self
            .client
            .get(self.url.clone())
            .header(header::ACCEPT_ENCODING, "identity");
        let previous = previous.filter(|validator| validator.url == self.url);
        if let Some(validator) = previous {
            request = request.header(header::IF_NONE_MATCH, &validator.etag);
        }
        let mut response = request.send().await.map_err(|error| {
            if std::iter::successors(error.source(), |source| (*source).source())
                .any(<dyn std::error::Error>::is::<AddressDenied>)
            {
                AddressDenied.into()
            } else {
                RefreshError::Transport
            }
        })?;
        match response.status() {
            StatusCode::NOT_MODIFIED => {
                let Some(previous) = previous else {
                    return Err(RefreshError::UnmatchedValidator);
                };
                if read_etag(response.headers())?
                    .is_some_and(|etag| opaque_tag(&etag) != opaque_tag(&previous.etag))
                {
                    return Err(RefreshError::UnmatchedValidator);
                }
                return Ok(Fetch::Unchanged);
            }
            StatusCode::OK => (),
            status => return Err(RefreshError::Status(status)),
        }
        if response
            .headers()
            .get_all(header::CONTENT_ENCODING)
            .iter()
            .any(|value| !value.as_bytes().eq_ignore_ascii_case(b"identity"))
        {
            return Err(RefreshError::ContentEncoding);
        }
        if response
            .content_length()
            .is_some_and(|len| len > MAX_BODY as u64)
        {
            return Err(RefreshError::TooLarge);
        }
        let validator = read_etag(response.headers())?.map(|etag| Validator {
            url: self.url.clone(),
            etag,
        });
        let mut bytes = Vec::new();
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(|_| RefreshError::Transport)?
        {
            if chunk.len() > MAX_BODY - bytes.len() {
                return Err(RefreshError::TooLarge);
            }
            bytes.extend_from_slice(&chunk);
        }
        Ok(Fetch::Body { bytes, validator })
    }
}

#[test]
fn private_mirror_needs_explicit_instance_access_and_metadata_stays_denied() {
    let url = "https://127.0.0.1/prices.json";
    assert!(matches!(
        HttpPriceSource::new(url),
        Err(RefreshError::AddressDenied(_))
    ));
    assert!(HttpPriceSource::new_with_access(url, PrivateNetworkAccess::AllowLocal).is_ok());
    assert!(matches!(
        HttpPriceSource::new_with_access(
            "https://169.254.169.254/data",
            PrivateNetworkAccess::AllowLocal
        ),
        Err(RefreshError::AddressDenied(_))
    ));
}

fn opaque_tag(etag: &HeaderValue) -> &[u8] {
    let bytes = etag.as_bytes();
    bytes.strip_prefix(b"W/").unwrap_or(bytes)
}

fn read_etag(headers: &HeaderMap) -> Result<Option<HeaderValue>, RefreshError> {
    let mut values = headers.get_all(header::ETAG).iter();
    let Some(etag) = values.next() else {
        return Ok(None);
    };
    if values.next().is_some() {
        return Err(RefreshError::InvalidEtag);
    }
    validate_etag(etag)?;
    Ok(Some(etag.clone()))
}

impl Validator {
    pub(super) fn bytes(&self) -> &[u8] {
        self.etag.as_bytes()
    }
}

fn validate_etag(etag: &HeaderValue) -> Result<(), RefreshError> {
    let opaque = opaque_tag(etag);
    if opaque.len() < 2
        || opaque[0] != b'"'
        || opaque[opaque.len() - 1] != b'"'
        || opaque[1..opaque.len() - 1]
            .iter()
            .any(|&byte| !matches!(byte, 0x21 | 0x23..=0x7e | 0x80..=0xff))
    {
        return Err(RefreshError::InvalidEtag);
    }
    Ok(())
}
