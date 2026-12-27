//! Explicit Host policies for model media, network acquisition, and generated images.

use std::{collections::BTreeSet, pin::Pin, sync::Arc, time::Duration};

use bytes::Bytes;
use futures_core::Stream;
use futures_util::StreamExt;
use owlagent_core::BoxFuture;
use owlagent_core::{BytesValue, Content, ErrorKind, MediaSource, ModelCallId, SafeFailure};
use owlagent_model::{CancellationToken, ModelRoute, Support};
use serde::{Deserialize, Serialize};
use serde_json::json;
use url::Url;

use super::{Binding, Capability, CapabilityId};
use crate::{
    failure,
    run::{BindContext, RunIdentity},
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
    /// Reference repeated ordinary inline images in the detached serving request.
    pub reference_duplicate_images: bool,
}

pub type FileUnderstandingPolicy = FileUnderstanding;

#[derive(Clone, Debug)]
pub struct FileUnderstanding {
    pub max_files_per_request: usize,
    pub max_output_chars: usize,
    pub intent: String,
}

impl Default for FileUnderstanding {
    fn default() -> Self {
        Self {
            max_files_per_request: 4,
            max_output_chars: 16_384,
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
    ) -> BoxFuture<'a, Result<NativeImageStatus, SafeFailure>>;
    /// Publish atomically under `key`, or return the reference already bound to it.
    /// On cancellation or loss of the result, `status` must be able to identify an unresolved outcome.
    fn save<'a>(
        &'a self,
        key: &'a NativeImageKey,
        media_type: &'a str,
        bytes: Bytes,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<String, SafeFailure>>;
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
    /// Check the current endpoint authority and ability to enforce the address ceiling.
    fn allows(&self, url: &Url, access: owlagent_core::PrivateNetworkAccess) -> bool;
    /// Request exactly one hop, validating the DNS answer actually used for the connection.
    /// Never follow redirects automatically.
    fn fetch<'a>(
        &'a self,
        url: &'a Url,
        access: owlagent_core::PrivateNetworkAccess,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<MediaUrlHop, SafeFailure>>;
}

#[derive(Clone)]
pub(crate) struct UrlFetchBinding {
    pub(crate) fetcher: Arc<dyn MediaUrlFetcher>,
    pub(crate) allowed_hosts: Option<BTreeSet<String>>,
    pub(crate) private_network_access: owlagent_core::PrivateNetworkAccess,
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

    fn bind(self: std::sync::Arc<Self>, context: BindContext<'_>) -> Result<Binding, SafeFailure> {
        Ok(Binding::shared(
            context
                .media_url_fetcher()
                .ok_or_else(|| media_error("media_url_fetcher_missing"))?,
        )
        .with_hooks(self))
    }
}
impl crate::capability::BoundCapability for MediaUrlCapability {
    fn wraps(&self, _: crate::capability::HookPhase) -> bool {
        false
    }
    fn toolsets(self: std::sync::Arc<Self>) -> Vec<std::sync::Arc<dyn crate::tools::BoundToolset>> {
        vec![self]
    }
}
impl crate::tools::BoundToolset for MediaUrlCapability {
    fn id(&self) -> &'static str {
        "MediaUrlCapability"
    }
    fn prepare<'a>(
        &'a self,
        context: crate::capability::RunView<'a>,
    ) -> crate::capability::HookFuture<'a, crate::tools::Toolset> {
        Box::pin(async move {
            let binding = context
                .service::<UrlFetchBinding>()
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
            Ok(Toolset::default().raw_standalone(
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
            ))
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
    crate::egress::checked_url(raw, hosts).map_err(|_| media_error("media_url_denied"))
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
            if youtube(&url)
                || owlagent_model::validate_media_url(url.as_str()).is_err()
                || owlagent_model::adapters::check_literal(&url, self.private_network_access)
                    .is_err()
                || !self.fetcher.allows(&url, self.private_network_access)
            {
                return Err(media_error("media_url_denied"));
            }
            match self
                .fetcher
                .fetch(&url, self.private_network_access, cancel.clone())
                .await?
            {
                MediaUrlHop::Redirect(next) if hop < 5 => {
                    if next.len() > 4096 {
                        return Err(media_error("media_url_denied"));
                    }
                    url = crate::egress::redirect(&url, &next, self.allowed_hosts.as_ref())
                        .map_err(|_| media_error("media_url_denied"))?;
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
        fn allows(&self, url: &Url, access: owlagent_core::PrivateNetworkAccess) -> bool {
            assert_eq!(access, owlagent_core::PrivateNetworkAccess::Deny);
            url.host_str() == Some("allowed.example")
        }
        fn fetch<'a>(
            &'a self,
            url: &'a Url,
            access: owlagent_core::PrivateNetworkAccess,
            _: CancellationToken,
        ) -> BoxFuture<'a, Result<MediaUrlHop, SafeFailure>> {
            assert_eq!(access, owlagent_core::PrivateNetworkAccess::Deny);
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
                private_network_access: owlagent_core::PrivateNetworkAccess::Deny,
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
