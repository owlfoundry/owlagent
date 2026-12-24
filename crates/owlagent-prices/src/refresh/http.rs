use std::time::Duration;

use reqwest::{
    Client, StatusCode, Url,
    header::{self, HeaderMap, HeaderValue},
};

use crate::{CompileError, DEFAULT_SOURCE_URL, DataFormat};

pub(super) const MAX_BODY: usize = 4 * 1024 * 1024;

/// Host-selected pricing mirror and its dedicated, unauthenticated client.
pub struct HttpPriceSource {
    url: Url,
    format: DataFormat,
    client: Client,
}

#[derive(Debug, thiserror::Error)]
pub enum RefreshError {
    #[error("pricing mirror must be an absolute HTTPS URL without userinfo, query or fragment")]
    InvalidUrl,
    #[error("could not initialize the pricing HTTP client")]
    Client,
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
    Compile(#[from] CompileError),
}

pub(super) struct Validator {
    url: Url,
    format: DataFormat,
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
    /// Construct a source for the published genai-prices v2 feed.
    ///
    /// # Errors
    /// Returns an error if the HTTP client cannot be initialized.
    pub fn upstream() -> Result<Self, RefreshError> {
        Self::new(DEFAULT_SOURCE_URL, DataFormat::V2)
    }

    /// Construct an HTTPS mirror source. Queries are intentionally unsupported, including
    /// presigned URLs; the client does not use credentials, a proxy, redirects or retries.
    ///
    /// # Errors
    /// Rejects an invalid mirror URL or an unavailable HTTP client.
    pub fn new(url: &str, format: DataFormat) -> Result<Self, RefreshError> {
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
        Self::build(url, format, true)
    }

    fn build(url: Url, format: DataFormat, https_only: bool) -> Result<Self, RefreshError> {
        let client = Client::builder()
            .https_only(https_only)
            .no_proxy()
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
        Ok(Self {
            url,
            format,
            client,
        })
    }

    #[cfg(test)]
    pub(super) fn loopback(addr: std::net::SocketAddr, format: DataFormat) -> Self {
        assert!(addr.ip().is_loopback());
        Self::build(
            Url::parse(&format!("http://{addr}/prices")).unwrap(),
            format,
            false,
        )
        .unwrap()
    }

    #[must_use]
    pub fn format(&self) -> DataFormat {
        self.format
    }

    pub(super) async fn fetch(&self, previous: Option<&Validator>) -> Result<Fetch, RefreshError> {
        let mut request = self
            .client
            .get(self.url.clone())
            .header(header::ACCEPT_ENCODING, "identity");
        let previous = previous
            .filter(|validator| validator.url == self.url && validator.format == self.format);
        if let Some(validator) = previous {
            request = request.header(header::IF_NONE_MATCH, &validator.etag);
        }
        let mut response = request.send().await.map_err(|_| RefreshError::Transport)?;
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
            format: self.format,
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

fn opaque_tag(etag: &HeaderValue) -> &[u8] {
    let bytes = etag.as_bytes();
    bytes.strip_prefix(b"W/").unwrap_or(bytes)
}

fn read_etag(headers: &HeaderMap) -> Result<Option<HeaderValue>, RefreshError> {
    let mut values = headers.get_all(header::ETAG).iter();
    let Some(etag) = values.next() else {
        return Ok(None);
    };
    let opaque = opaque_tag(etag);
    if values.next().is_some()
        || opaque.len() < 2
        || opaque[0] != b'"'
        || opaque[opaque.len() - 1] != b'"'
        || opaque[1..opaque.len() - 1]
            .iter()
            .any(|&byte| !matches!(byte, 0x21 | 0x23..=0x7e | 0x80..=0xff))
    {
        return Err(RefreshError::InvalidEtag);
    }
    Ok(Some(etag.clone()))
}
