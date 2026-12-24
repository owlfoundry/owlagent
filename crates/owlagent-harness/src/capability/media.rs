//! Explicit Host policies for model media, network acquisition, and generated images.

use std::{collections::BTreeSet, pin::Pin, sync::Arc, time::Duration};

use bytes::Bytes;
use futures_core::Stream;
use futures_util::StreamExt;
use owlagent_core::{BytesValue, Content, ErrorKind, MediaSource, ModelCallId, SafeFailure};
use owlagent_model::{CancellationToken, ModelFuture, ModelRoute, Support};
use serde::{Deserialize, Serialize};
use serde_json::json;
use url::Url;

use super::{Capability, CapabilityBinding, CapabilityId};
use crate::{
    failure,
    run::{AgentContext, BindContext, RunIdentity, StepFacts},
    tools::{ToolDeclaration, Toolset, registration::validation_failure},
};

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum MediaKind {
    Image,
    Document,
    Audio,
    Video,
}

/// Per-kind support limits. Unset flags and accepted types inherit the serving profile.
#[derive(Clone, Debug, Default)]
pub struct MediaProfileOverride {
    pub image: MediaSupport,
    pub document: MediaSupport,
    pub audio: MediaSupport,
    pub video: MediaSupport,
    /// `Yes` is explicit permission for native `YouTube` URLs, not general video URLs.
    pub youtube: Support,
}

#[derive(Clone, Debug, Default)]
pub struct MediaSupport {
    pub support: Option<Support>,
    pub mime_types: Option<BTreeSet<String>>,
}

#[derive(Clone, Debug)]
pub struct ColdStartFilter {
    pub idle: Duration,
    pub max_string_chars: usize,
}

#[derive(Clone, Debug, Default)]
pub struct ContentFilter {
    pub accepted_media: Option<BTreeSet<MediaKind>>,
    pub max_media_items: Option<usize>,
    pub max_binary_bytes: Option<usize>,
    /// Permit a bounded notice for optional content the route cannot preserve.
    pub lossy: bool,
}

#[derive(Clone, Debug)]
pub struct ImageFilter {
    pub max_dimension: u32,
    pub max_encoded_bytes: usize,
    pub max_images: usize,
}

impl Default for ImageFilter {
    fn default() -> Self {
        Self {
            max_dimension: 8000,
            max_encoded_bytes: 5 * 1024 * 1024,
            max_images: 20,
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct MediaProjection {
    pub profile: MediaProfileOverride,
    pub cold_start: Option<ColdStartFilter>,
    pub file_understanding: Option<FileUnderstanding>,
    pub content: ContentFilter,
    pub images: Option<ImageFilter>,
}

#[derive(Clone, Debug)]
pub struct FileUnderstanding {
    pub intent: String,
}

impl Default for FileUnderstanding {
    fn default() -> Self {
        Self {
            intent: "Describe the supplied file accurately, including text and relevant details."
                .into(),
        }
    }
}

pub struct FileMediaReader<'a> {
    pub model: crate::run::ModelBinding<'a>,
    pub authorize: Arc<MediaDisclosure>,
}

pub struct MediaDisclosureRequest<'a> {
    pub kind: MediaKind,
    pub media_type: &'a str,
    pub digest: &'a str,
    pub intent: &'a str,
    pub route: &'a ModelRoute,
}

/// Return the current disclosure-scope identity, or refuse the specific use.
pub type MediaDisclosure =
    dyn Fn(&RunIdentity, MediaDisclosureRequest<'_>) -> Option<String> + Send + Sync;

#[derive(Clone, Debug, Serialize, Deserialize, Eq, PartialEq, Hash)]
pub struct NativeImageKey {
    pub call: ModelCallId,
    pub occurrence: u32,
    pub sha256: String,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum NativeImageStatus {
    /// No publication exists, and no pending invocation can still publish under this key.
    Missing,
    Confirmed(String),
    /// A dispatched or unavailable invocation may still publish under this key.
    Uncertain,
}

pub trait NativeImageSaver: Send + Sync {
    fn status<'a>(
        &'a self,
        key: &'a NativeImageKey,
    ) -> ModelFuture<'a, Result<NativeImageStatus, SafeFailure>>;
    /// Publish atomically under `key`, or return the reference already bound to it.
    /// On cancellation or loss of the result, `status` must be able to identify an unresolved outcome.
    fn save<'a>(
        &'a self,
        key: &'a NativeImageKey,
        media_type: &'a str,
        bytes: Bytes,
        cancel: CancellationToken,
    ) -> ModelFuture<'a, Result<String, SafeFailure>>;
}

/// Installed tool; network I/O is supplied by an explicit Run-scoped Host binding.
pub struct MediaUrlCapability {
    id: CapabilityId,
}

impl Default for MediaUrlCapability {
    fn default() -> Self {
        Self {
            id: CapabilityId::new("owlagent.media_url"),
        }
    }
}

pub enum MediaUrlHop {
    Redirect(String),
    Body {
        media_type: String,
        chunks: Pin<Box<dyn Stream<Item = Result<Bytes, SafeFailure>> + Send>>,
    },
}

pub trait MediaUrlFetcher: Send + Sync {
    /// Check the current endpoint policy, including DNS/address resolution (for example,
    /// a private-address ban). The same policy must be enforced at connection time.
    fn allows(&self, url: &Url) -> bool;
    /// Request exactly one authorized hop. Never follow redirects automatically.
    fn fetch<'a>(
        &'a self,
        url: &'a Url,
        cancel: CancellationToken,
    ) -> ModelFuture<'a, Result<MediaUrlHop, SafeFailure>>;
}

#[derive(Clone)]
pub(crate) struct UrlFetchBinding {
    pub(crate) fetcher: Arc<dyn MediaUrlFetcher>,
    pub(crate) allowed_hosts: Option<BTreeSet<String>>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct UrlArgs {
    url: String,
}

impl Capability for MediaUrlCapability {
    fn id(&self) -> &CapabilityId {
        &self.id
    }

    fn bind(&self, context: BindContext<'_>) -> Result<CapabilityBinding, SafeFailure> {
        Ok(CapabilityBinding::new(
            context
                .media_url_fetcher()
                .ok_or_else(|| media_error("media_url_fetcher_missing"))?,
        ))
    }

    fn prepare_tools<'a>(
        &'a self,
        mut context: AgentContext<'a>,
        _facts: &'a StepFacts,
    ) -> ModelFuture<'a, Result<Vec<Toolset>, SafeFailure>> {
        Box::pin(async move {
            let binding = context
                .scratch::<UrlFetchBinding>()
                .expect("bound media URL fetcher")
                .clone();
            let mut d = ToolDeclaration::new(
                "read_media_url",
                json!({"type":"object", "properties":{"url":{"type":"string","maxLength":4096}},"required":["url"],"additionalProperties":false}),
            );
            d.max_dispatch_bytes = Some(8192);
            d.max_result_bytes =
                base64::encoded_len(100 * 1024 * 1024, true).expect("bounded media length") + 1024;
            d.retry_limit = 0;
            Ok(vec![Toolset::default().standalone(
                d,
                |value| {
                    let args: UrlArgs =
                        serde_json::from_value(value).map_err(|_| validation_failure())?;
                    if args.url.len() > 4096 {
                        return Err(validation_failure());
                    }
                    Ok(args)
                },
                None,
                move |args, cancel| {
                    let binding = binding.clone();
                    Box::pin(async move { binding.acquire(&args.url, cancel).await })
                },
                |content| Ok(vec![content]),
            )])
        })
    }
}

pub(crate) fn media_error(code: &str) -> SafeFailure {
    failure(
        ErrorKind::OutputOrLimit,
        code,
        "Media could not be delivered under the active policy.",
    )
}

pub(crate) fn checked_url(raw: &str, hosts: Option<&BTreeSet<String>>) -> Result<Url, SafeFailure> {
    // Check the original authority too: parsers can normalize a bare userinfo marker away.
    let url = Url::parse(raw).map_err(|_| media_error("media_url_denied"))?;
    let Some((_, authority)) = raw.split_once("://") else {
        return Err(media_error("media_url_denied"));
    };
    if !matches!(url.scheme(), "http" | "https")
        || !url.username().is_empty()
        || url.password().is_some()
        || authority
            .split(['/', '?', '#'])
            .next()
            .is_none_or(|authority| authority.contains('@') || authority.contains('\\'))
        || raw.chars().any(char::is_control)
        || url
            .host_str()
            .is_none_or(|host| hosts.is_some_and(|hosts| !hosts.contains(host)))
    {
        return Err(media_error("media_url_denied"));
    }
    Ok(url)
}

pub(crate) fn youtube(url: &Url) -> bool {
    url.host_str().is_some_and(|host| {
        let host = host.trim_end_matches('.');
        host == "youtu.be" || host == "youtube.com" || host.ends_with(".youtube.com")
    })
}

impl UrlFetchBinding {
    async fn acquire(self, raw: &str, cancel: CancellationToken) -> Result<Content, SafeFailure> {
        tokio::select! {
            biased;
            () = cancel.cancelled() => Err(media_error("media_url_cancelled")),
            result = tokio::time::timeout(Duration::from_secs(120), self.follow(raw, cancel.clone())) => result.map_err(|_| media_error("media_url_timeout"))?,
        }
    }

    async fn follow(&self, raw: &str, cancel: CancellationToken) -> Result<Content, SafeFailure> {
        let mut url = checked_url(raw, self.allowed_hosts.as_ref())?;
        for hop in 0..=5 {
            if youtube(&url) || !self.fetcher.allows(&url) {
                return Err(media_error("media_url_denied"));
            }
            match self.fetcher.fetch(&url, cancel.clone()).await? {
                MediaUrlHop::Redirect(next) if hop < 5 => {
                    if next.len() > 4096
                        || next.chars().any(char::is_control)
                        || next.contains('\\')
                    {
                        return Err(media_error("media_url_denied"));
                    }
                    let joined = url
                        .join(&next)
                        .map_err(|_| media_error("media_url_denied"))?;
                    if next.starts_with("//") {
                        checked_url(
                            &format!("{}:{next}", url.scheme()),
                            self.allowed_hosts.as_ref(),
                        )?;
                    } else if Url::parse(&next).is_ok() {
                        checked_url(&next, self.allowed_hosts.as_ref())?;
                    }
                    let next = checked_url(joined.as_str(), self.allowed_hosts.as_ref())?;
                    if url.scheme() == "https" && next.scheme() != "https" {
                        return Err(media_error("media_url_denied"));
                    }
                    url = next;
                }
                MediaUrlHop::Redirect(_) => return Err(media_error("media_url_redirect_limit")),
                MediaUrlHop::Body {
                    media_type,
                    mut chunks,
                } => {
                    let media_type = media_type
                        .split(';')
                        .next()
                        .unwrap_or_default()
                        .trim()
                        .to_ascii_lowercase();
                    let (kind, subtype) = media_type
                        .split_once('/')
                        .ok_or_else(|| media_error("media_url_type"))?;
                    if subtype.is_empty() || media_type.len() > 128 {
                        return Err(media_error("media_url_type"));
                    }
                    let limit = match kind {
                        "image" => 100 * 1024 * 1024,
                        "audio" | "video" => 16 * 1024 * 1024,
                        _ => return Err(media_error("media_url_type")),
                    };
                    let mut data = Vec::new();
                    while let Some(chunk) = chunks.next().await {
                        let chunk = chunk?;
                        if chunk.len() > limit - data.len() {
                            return Err(media_error("media_url_size_limit"));
                        }
                        data.extend_from_slice(&chunk);
                    }
                    let source = MediaSource::Bytes(BytesValue::Inline(Bytes::from(data)));
                    return Ok(match kind {
                        "image" => Content::Image {
                            media_type,
                            source,
                            detail: None,
                        },
                        "audio" => Content::Audio {
                            media_type,
                            source,
                            format: None,
                            channels: None,
                        },
                        _ => Content::Video {
                            media_type,
                            source,
                            timing: None,
                        },
                    });
                }
            }
        }
        unreachable!("return at final hop")
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use super::*;

    struct Redirect {
        target: &'static str,
        calls: Mutex<Vec<String>>,
    }

    impl MediaUrlFetcher for Redirect {
        fn allows(&self, url: &Url) -> bool {
            url.host_str() == Some("allowed.example")
        }
        fn fetch<'a>(
            &'a self,
            url: &'a Url,
            _: CancellationToken,
        ) -> ModelFuture<'a, Result<MediaUrlHop, SafeFailure>> {
            self.calls.lock().unwrap().push(url.to_string());
            Box::pin(async { Ok(MediaUrlHop::Redirect(self.target.into())) })
        }
    }

    #[tokio::test]
    async fn denied_redirect_targets_get_zero_requests() {
        for target in [
            "https://blocked.example/a",
            "https://youtu.be/a",
            "http://allowed.example/a",
            "https://@allowed.example/a",
        ] {
            let fetcher = Arc::new(Redirect {
                target,
                calls: Mutex::new(Vec::new()),
            });
            let binding = UrlFetchBinding {
                fetcher: fetcher.clone(),
                allowed_hosts: None,
            };
            let result = binding
                .acquire("https://allowed.example/initial", CancellationToken::new())
                .await;
            assert_eq!(result.unwrap_err().code, "media_url_denied");
            assert_eq!(
                *fetcher.calls.lock().unwrap(),
                ["https://allowed.example/initial"]
            );
        }
    }
}
