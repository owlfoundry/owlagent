use bytes::Bytes;
use owlagent_core::{BytesValue, Content, MediaSource, RequestPart};
use serde_json::json;

use super::bindings::{LiveRun, interrupted};
use crate::capability::objects::BoundObjects;

const CAPTURE_ANNOTATION: &str = "owlagent.object_capture";

pub(super) async fn capture_inputs(live: &LiveRun, parts: &mut [RequestPart]) {
    if let Some(bound) = &live.object_capture {
        for part in parts {
            if let RequestPart::UserInput {
                content,
                annotations,
                ..
            } = part
            {
                // Steering compares the original submission content, including on restore.
                let captured = capture_values(live, bound, content).await;
                if !captured.is_empty() {
                    annotations.insert(CAPTURE_ANNOTATION.into(), json!(captured));
                }
            }
        }
    }
}

pub(super) async fn capture_content(
    live: &LiveRun,
    bound: &BoundObjects,
    content: &mut Vec<Content>,
) -> bool {
    let captured = capture_values(live, bound, content).await;
    let changed = !captured.is_empty();
    for (index, value) in captured.into_iter().rev() {
        content.insert(index + 1, capture_metadata(value));
    }
    changed
}

async fn capture_values(
    live: &LiveRun,
    bound: &BoundObjects,
    content: &[Content],
) -> BTreeMap<usize, Value> {
    let mut captured = BTreeMap::new();
    for (index, content) in content.iter().enumerate() {
        let Some((mime, source)) = native_source(content) else {
            continue;
        };
        let MediaSource::Bytes(BytesValue::Inline(bytes)) = source else {
            continue;
        };
        let result = tokio::select! {
            biased;
            error = interrupted(&live.cancellation, live.configuration.limits().deadline) => Err(error),
            result = bound.put(bytes.clone(), mime, None) => result.and_then(|info| bound.publish(&info)),
        };
        let value =
            result.unwrap_or_else(|error| json!({"status":"unavailable", "reason":error.code}));
        captured.insert(index, value);
    }
    captured
}

fn capture_metadata(value: Value) -> Content {
    Content::Structured {
        role: CAPTURE_ANNOTATION.into(),
        value,
    }
}

fn native_source(content: &Content) -> Option<(&str, &MediaSource)> {
    match content {
        Content::Image {
            media_type, source, ..
        }
        | Content::Document {
            media_type, source, ..
        }
        | Content::Audio {
            media_type, source, ..
        }
        | Content::Video {
            media_type, source, ..
        } => Some((media_type, source)),
        _ => None,
    }
}

fn inline(source: &MediaSource) -> Option<&Bytes> {
    match source {
        MediaSource::Bytes(BytesValue::Inline(bytes)) => Some(bytes),
        _ => None,
    }
}

mod raster;
mod save;

pub(super) use save::{KEY as NATIVE_IMAGES_ANNOTATION, needs_native_save, output_digest};

pub(super) const GEOMETRY_ANNOTATION: &str = "owlagent.media_geometry";
const BROWSER_GEOMETRY: &str = "browser";
const PIXEL_GEOMETRY: &str = "pixel";

/// Preserve protection only for native screenshot targets admitted by `CodeAct`.
#[cfg(feature = "codeact")]
pub(super) fn callback_image_geometry(
    screenshot_role: Option<&str>,
    annotations: &BTreeMap<String, Value>,
) -> Option<&'static str> {
    match screenshot_role {
        Some("computer") => Some(PIXEL_GEOMETRY),
        Some("browser")
            if annotations.get(GEOMETRY_ANNOTATION).and_then(Value::as_str)
                == Some(BROWSER_GEOMETRY) =>
        {
            Some(BROWSER_GEOMETRY)
        }
        _ => None,
    }
}

#[cfg(feature = "browser")]
pub(super) fn browser_geometry(output: &crate::browser::BrowserOutput) -> BTreeMap<String, Value> {
    if output.jpeg.is_some()
        && output.value["clip"].is_object()
        && output.value["viewport"].is_object()
        && output.value["visual_action"] == true
    {
        BTreeMap::from([(GEOMETRY_ANNOTATION.into(), json!(BROWSER_GEOMETRY))])
    } else {
        BTreeMap::new()
    }
}

use std::{
    borrow::Cow,
    collections::{BTreeMap, BTreeSet, VecDeque},
    time::Duration,
};

use owlagent_core::{
    CanonicalHistory, Message, ModelRequest, ResponseId, ResponsePart, SafeFailure,
};
use owlagent_model::{
    GenerationPath, ModelProfile, NewGenerationReason, ProjectionOptions, Support,
};
use serde_json::Value;
use sha2::{Digest, Sha256};
use time::OffsetDateTime;
use tokio::sync::Semaphore;

use super::{
    bindings::check_running,
    driver::RunDriver,
    generation::{GenerationEnd, GenerationPurpose, usage_limit},
};
use crate::capability::media::{
    MediaDisclosureRequest, MediaKind, MediaProfileOverride, MediaProjection, checked_url,
    media_error, youtube,
};
use raster::{Geometry, encoded_size};

const DOCUMENT_BYTES: usize = 16 * 1024 * 1024;
const IMAGE_BYTES: usize = 100 * 1024 * 1024;
const TEXT_BYTES: usize = 64 * 1024;
const MODALITY_ENCODED: usize = 10 * 1024 * 1024;
static RASTER_WORK: Semaphore = Semaphore::const_new(2);

#[derive(Default)]
pub(super) struct MediaState {
    pub(super) accepted_at: Option<(ResponseId, OffsetDateTime)>,
    descriptions: BTreeMap<(String, String), String>,
    raster: std::sync::Arc<std::sync::Mutex<RasterCache>>,
}

const RASTER_CACHE_ENTRIES: usize = 32;
const RASTER_CACHE_BYTES: usize = 32 * 1024 * 1024;
type Raster = Vec<(&'static str, Bytes)>;

#[derive(PartialEq)]
struct RasterKey {
    digest: [u8; 32],
    mime: String,
    geometry: Geometry,
    limits: (u32, usize, usize),
    output: (bool, bool),
}

#[derive(Default)]
struct RasterCache {
    entries: VecDeque<(RasterKey, Option<Raster>, usize)>,
    bytes: usize,
}

impl RasterCache {
    fn get(&mut self, key: &RasterKey) -> Option<&Option<Raster>> {
        let index = self.entries.iter().position(|entry| &entry.0 == key)?;
        let entry = self.entries.remove(index)?;
        self.entries.push_back(entry);
        self.entries.back().map(|entry| &entry.1)
    }

    fn insert(&mut self, key: RasterKey, result: Option<Raster>) {
        let bytes = result.iter().flatten().map(|entry| entry.1.len()).sum();
        if bytes > RASTER_CACHE_BYTES || self.get(&key).is_some() {
            return;
        }
        while self.entries.len() >= RASTER_CACHE_ENTRIES || self.bytes + bytes > RASTER_CACHE_BYTES
        {
            if let Some(entry) = self.entries.pop_front() {
                self.bytes -= entry.2;
            }
        }
        self.bytes += bytes;
        self.entries.push_back((key, result, bytes));
    }
}

fn prepare_raster(
    cache: &std::sync::Mutex<RasterCache>,
    bytes: &Bytes,
    mime: &str,
    geometry: Geometry,
    limits: &crate::capability::media::ImageFilter,
    output: (bool, bool),
) -> Result<Option<Raster>, SafeFailure> {
    let key = RasterKey {
        digest: Sha256::digest(bytes).into(),
        mime: mime.to_owned(),
        geometry,
        limits: (
            limits.max_dimension,
            limits.max_encoded_bytes,
            limits.max_images,
        ),
        output,
    };
    let hit = cache.lock().expect("raster cache").get(&key).cloned();
    if let Some(result) = hit {
        return Ok(result);
    }
    let result = raster::prepare(bytes, mime, geometry, limits, output)?;
    cache
        .lock()
        .expect("raster cache")
        .insert(key, result.clone());
    Ok(result)
}

#[derive(Clone, Copy, Eq, Ord, PartialEq, PartialOrd)]
struct Position(usize, usize, usize);

#[derive(Clone, Copy, Eq, PartialEq)]
enum MediaRole {
    UserInput,
    ToolReturn,
    Other,
}

struct Item {
    position: Position,
    value: Content,
    kind: MediaKind,
    geometry: Geometry,
    required: bool,
    role: MediaRole,
}

impl Item {
    fn reference_eligible(&self) -> bool {
        self.kind == MediaKind::Image
            && !self.required
            && self.geometry == Geometry::Ordinary
            && self.role != MediaRole::Other
    }

    fn mime_source(&self) -> (&str, &MediaSource) {
        native_source(&self.value).expect("media item")
    }

    fn omit(
        &mut self,
        policy: &MediaProjection,
        code: &'static str,
        notice: &'static str,
    ) -> Result<(), SafeFailure> {
        if self.required || self.geometry != Geometry::Ordinary || !policy.content.lossy {
            return Err(media_error(code));
        }
        self.value = Content::Text(notice.into());
        Ok(())
    }
}

#[derive(Clone, serde::Serialize, serde::Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub(super) struct FileDecision {
    binding: String,
    description: Option<String>,
}

#[derive(Default)]
struct FileDecisions<'a> {
    saved: Option<&'a [FileDecision]>,
    current: Vec<FileDecision>,
    bytes: usize,
}

pub(super) struct MediaRequest<'a> {
    pub(super) files: Vec<FileDecision>,
    pub(super) history: Cow<'a, CanonicalHistory>,
    pub(super) digest: Option<String>,
}

impl RunDriver {
    #[expect(
        clippy::too_many_lines,
        reason = "pre-model phases are intentionally ordered in one pipeline"
    )]
    pub(super) async fn project_media<'a>(
        &mut self,
        live: &LiveRun,
        history: Cow<'a, CanonicalHistory>,
        saved: Option<&[FileDecision]>,
    ) -> Result<MediaRequest<'a>, SafeFailure> {
        let mut history = history;
        let mut edits_digest = Sha256::new();
        let captured = live.object_capture.is_some()
            && project_input_captures(&mut history, &mut edits_digest);
        validate_native_urls(&history, live.configuration.limits().allowed_hosts.as_ref())?;
        let Some(policy) = &live.media_projection else {
            return Ok(MediaRequest {
                files: Vec::new(),
                history,
                digest: captured.then(|| hex::encode(edits_digest.finalize())),
            });
        };
        owlagent_core::validate_history(&history.scope, &history, &BTreeSet::new(), None)
            .map_err(|_| media_error("media_history_invalid"))?;
        self.project_cold(&mut history, policy, &mut edits_digest);
        let mut items = media_items(&history);
        let mut decisions = FileDecisions {
            saved,
            ..Default::default()
        };
        let mut attempted = 0;
        for item in items.iter_mut().rev() {
            let (mime, source) = item.mime_source();
            let mime_for_route = if item.kind == MediaKind::Audio {
                audio_alias(mime).map_or(mime, |(mime, _)| mime)
            } else {
                mime
            };
            let (transport, format) = support(
                item.kind,
                mime_for_route,
                source,
                &live.model.profile,
                &policy.profile,
            );
            if transport != Support::No && format != Support::No {
                continue;
            }
            if item.geometry == Geometry::Ordinary
                && let Some(fallback) = &policy.file_understanding
                && attempted < fallback.max_files_per_request
                && fallback.max_output_chars > 0
            {
                attempted += 1;
                if let Some(bytes) = inline(source) {
                    let mime = mime.to_owned();
                    let replacement = if mime.starts_with("text/") {
                        (bytes.len() <= TEXT_BYTES)
                            .then(|| std::str::from_utf8(bytes).ok())
                            .flatten()
                            .map(|text| text.chars().take(fallback.max_output_chars).collect())
                    } else if bytes.len()
                        <= if item.kind == MediaKind::Image {
                            IMAGE_BYTES
                        } else {
                            DOCUMENT_BYTES
                        }
                        && (item.kind != MediaKind::Document || mime == "application/pdf")
                    {
                        self.read_file(
                            live,
                            item.kind,
                            &mime,
                            fallback,
                            item.value.clone(),
                            bytes,
                            &mut decisions,
                        )
                        .await?
                    } else {
                        None
                    };
                    if let Some(description) = replacement {
                        item.value = Content::Structured {
                            role: "owlagent.file_understanding".into(),
                            value: json!({"description":description, "media_type":mime,"sha256":hex::encode(Sha256::digest(bytes))}),
                        };
                        continue;
                    }
                }
            }
            item.omit(
                policy,
                "media_unsupported",
                "[Media is unsupported by the serving model.]",
            )?;
        }
        content_limits(&mut items, policy)?;
        audio_video(&mut items, live, policy)?;
        let images = if let Some(limits) = &policy.images {
            let jobs: Vec<_> = items
                .iter()
                .filter_map(|item| {
                    let Content::Image {
                        media_type,
                        source,
                        detail,
                    } = &item.value
                    else {
                        return None;
                    };
                    let bytes = inline(source)?.clone();
                    Some((
                        item.position,
                        bytes,
                        media_type.clone(),
                        detail.clone(),
                        item.geometry,
                    ))
                })
                .collect();
            if jobs.is_empty() {
                BTreeMap::new()
            } else {
                let limits = limits.clone();
                let raster_cache = self.media.raster.clone();
                let output = (
                    image_type_allowed(live, policy, "image/png"),
                    image_type_allowed(live, policy, "image/jpeg"),
                );
                tokio::select! {
                    biased;
                    error = interrupted(&live.cancellation, live.configuration.limits().deadline) => return Err(error),
                    result = async move {
                        let permit = RASTER_WORK.acquire().await.expect("process raster semaphore");
                        tokio::task::spawn_blocking(move || {
                            let _permit = permit;
                            jobs.into_iter().filter_map(|(position, bytes, mime, detail, geometry)| {
                                let prepared = prepare_raster(&raster_cache, &bytes, &mime, geometry, &limits, output);
                                match prepared {
                                    Ok(Some(images)) => Some((position, Ok(images.into_iter().map(|(mime, data)| Content::Image {
                                        media_type: mime.into(), source: MediaSource::Bytes(BytesValue::Inline(data)), detail: detail.clone(),
                                    }).collect::<Vec<_>>()))),
                                    Ok(None) => None,
                                    Err(error) => Some((position, Err(error))),
                                }
                            }).collect::<BTreeMap<_, _>>()
                        }).await
                    } => result.map_err(|_| media_error("image_worker_failed"))?,
                }
            }
        } else {
            BTreeMap::new()
        };
        apply_media(&mut history, items, images, live, policy, &mut edits_digest)?;
        Ok(MediaRequest {
            files: decisions.current,
            history,
            digest: Some(hex::encode(edits_digest.finalize())),
        })
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "bind the exact file, policy and private recovery decision"
    )]
    async fn read_file(
        &mut self,
        live: &LiveRun,
        kind: MediaKind,
        mime: &str,
        policy: &crate::capability::media::FileUnderstanding,
        content: Content,
        bytes: &Bytes,
        decisions: &mut FileDecisions<'_>,
    ) -> Result<Option<String>, SafeFailure> {
        let intent = policy.intent.as_str();
        let Some(reader) = live.file_media_understanding.get(&kind) else {
            return Ok(None);
        };
        let hash = hex::encode(Sha256::digest(bytes));
        let disclosure = || {
            (reader.authorize)(
                &live.identity,
                MediaDisclosureRequest {
                    kind,
                    media_type: mime,
                    digest: &hash,
                    intent,
                    route: &reader.model.profile.route,
                },
            )
        };
        let scope = disclosure()
            .filter(|_| live.authorizes_model(&reader.model))
            .ok_or_else(|| media_error("media_disclosure_denied"))?;
        let identity = serde_json::to_vec(&(&hash, mime, intent, &reader.model.profile))
            .map_err(|_| media_error("media_reader_identity_invalid"))?;
        let key = (hex::encode(Sha256::digest(identity)), scope.clone());
        let binding = hex::encode(Sha256::digest(
            json!([key, policy.max_output_chars]).to_string(),
        ));
        let description = if let Some(saved) = decisions.saved {
            saved
                .get(decisions.current.len())
                .filter(|decision| decision.binding == binding)
                .ok_or_else(|| media_error("suspended_media_changed"))?
                .description
                .clone()
        } else {
            self.describe_file(live, reader, policy, content, key, &disclosure)
                .await?
        };
        decisions.bytes += description.as_ref().map_or(0, String::len);
        if decisions.current.len() >= 64 || decisions.bytes > 1024 * 1024 {
            return Err(media_error("media_projection_limit"));
        }
        decisions.current.push(FileDecision {
            binding,
            description: description.clone(),
        });
        Ok(description)
    }

    async fn describe_file(
        &mut self,
        live: &LiveRun,
        reader: &super::bindings::BoundReader,
        policy: &crate::capability::media::FileUnderstanding,
        content: Content,
        key: (String, String),
        disclosure: &(dyn Fn() -> Option<String> + Sync),
    ) -> Result<Option<String>, SafeFailure> {
        let intent = policy.intent.as_str();
        let scope = key.1.clone();
        #[cfg(feature = "otel")]
        let media = self.otel_operation(crate::otel::Kind::Media, None);
        if let Some(hit) = self.media.descriptions.get(&key) {
            return Ok(Some(hit.clone()));
        }
        let Some(prepared) = reader_request(live, reader, intent, content) else {
            return Ok(None);
        };
        let binding = self.generation_binding(&reader.model);
        let before = self.issues.len();
        self.reporting.resume();
        let deadline = tokio::time::Instant::now().into_std() + Duration::from_secs(30);
        let deadline = live
            .configuration
            .limits()
            .deadline
            .map_or(deadline, |run| run.min(deadline));
        let reason = NewGenerationReason::Media;
        let current_disclosure = || disclosure().as_deref() == Some(&scope);
        let generation = Box::pin(self.generate(
            live,
            binding,
            reason,
            GenerationPath::NewGeneration(reason),
            prepared,
            None,
            GenerationPurpose::Media {
                model: &reader.model,
                deadline,
                disclose: &current_disclosure,
            },
            #[cfg(feature = "otel")]
            media.as_ref().and_then(crate::otel::Operation::context),
        ))
        .await;
        self.report_usage(
            live,
            live.configuration.requires_usage_reporting(),
            generation.is_err(),
        )
        .await;
        check_running(&live.cancellation, live.configuration.limits().deadline)?;
        if let Some(issue) = self.issues[before..].iter().find(|issue| issue.required) {
            return Err(issue.failure.clone());
        }
        if live
            .configuration
            .limits()
            .budget
            .exhausted(&self.recovery.lock().totals())
        {
            return Err(usage_limit());
        }
        if disclosure().as_deref() != Some(&scope) || !live.authorizes_model(&reader.model) {
            return Err(media_error("media_disclosure_denied"));
        }
        let candidate = match generation {
            Ok(GenerationEnd::Complete(candidate, _))
                if candidate.finish_reason == owlagent_model::FinishReason::Stop =>
            {
                candidate
            }
            Err(error)
                if matches!(
                    error.code.as_str(),
                    "generation_route_denied"
                        | "generation_permit_denied"
                        | "model_call_check_failed"
                        | "usage_capacity_exceeded"
                        | "usage_limit_exceeded"
                ) =>
            {
                return Err(error);
            }
            _ => return Ok(None),
        };
        let description: String = candidate
            .parts
            .iter()
            .filter_map(|part| {
                if let ResponsePart::Content(Content::Text(text)) = part {
                    Some(text.chars())
                } else {
                    None
                }
            })
            .flatten()
            .take(policy.max_output_chars)
            .collect();
        if description.trim().is_empty() {
            return Ok(None);
        }
        if self.media.descriptions.len() < 64 {
            self.media.descriptions.insert(key, description.clone());
        }
        Ok(Some(description))
    }

    fn project_cold(
        &self,
        history: &mut Cow<'_, CanonicalHistory>,
        policy: &MediaProjection,
        digest: &mut Sha256,
    ) {
        let (Some(filter), Some((id, at))) = (&policy.cold_start, &self.media.accepted_at) else {
            return;
        };
        let elapsed = OffsetDateTime::now_utc() - *at;
        if elapsed.is_negative() || elapsed.unsigned_abs() < filter.idle {
            return;
        }
        let changes = cold_changes(history, id, filter.max_string_chars);
        apply_changes(history, changes, digest);
    }
}

fn reader_request(
    live: &LiveRun,
    reader: &super::bindings::BoundReader,
    intent: &str,
    content: Content,
) -> Option<owlagent_model::PreparedModelRequest> {
    let input = CanonicalHistory {
        scope: live.identity.history.clone(),
        messages: vec![Message::Request(ModelRequest {
            parts: vec![RequestPart::UserInput {
                input: owlagent_core::InputKey {
                    source: owlagent_core::InputSource::new("owlagent.media"),
                    input_id: owlagent_core::InputId::new(uuid::Uuid::new_v4().to_string()),
                },
                content: vec![Content::Text(intent.into()), content],
                annotations: BTreeMap::new(),
            }],
            annotations: BTreeMap::new(),
        })],
    };
    owlagent_model::prepare(
        &input,
        &reader.model.profile,
        ProjectionOptions {
            requested_id: reader.model.selector.id.clone(),
            ..Default::default()
        },
    )
    .ok()
}

fn project_input_captures(history: &mut Cow<'_, CanonicalHistory>, digest: &mut Sha256) -> bool {
    let mut inserts = BTreeMap::new();
    for (i, message) in history.messages.iter().enumerate() {
        let Message::Request(request) = message else {
            continue;
        };
        for (j, part) in request.parts.iter().enumerate() {
            let RequestPart::UserInput {
                content,
                annotations,
                ..
            } = part
            else {
                continue;
            };
            let Some(captured) = annotations
                .get(CAPTURE_ANNOTATION)
                .and_then(Value::as_object)
            else {
                continue;
            };
            for (index, value) in captured {
                if let Ok(k) = index.parse::<usize>()
                    && content.get(k).and_then(native_source).is_some()
                {
                    inserts.insert(Position(i, j, k), capture_metadata(value.clone()));
                }
            }
        }
    }
    let changed = !inserts.is_empty();
    for (position @ Position(i, j, k), metadata) in inserts.into_iter().rev() {
        digest_change(digest, position, std::slice::from_ref(&metadata));
        let Message::Request(request) = &mut history.to_mut().messages[i] else {
            unreachable!()
        };
        let RequestPart::UserInput {
            content,
            annotations,
            ..
        } = &mut request.parts[j]
        else {
            unreachable!()
        };
        annotations.remove(CAPTURE_ANNOTATION);
        content.insert(k + 1, metadata);
    }
    changed
}

fn cold_changes(
    history: &CanonicalHistory,
    id: &ResponseId,
    max: usize,
) -> BTreeMap<Position, Vec<Content>> {
    let Some((last, Message::Response(response))) = history
        .messages
        .iter()
        .enumerate()
        .rev()
        .find(|(_, message)| matches!(message, Message::Response(_)))
    else {
        return BTreeMap::new();
    };
    if &response.id != id {
        return BTreeMap::new();
    }
    let mut replacements = BTreeMap::new();
    for (i, message) in history.messages[..last].iter().enumerate() {
        let Message::Request(request) = message else {
            continue;
        };
        for (j, part) in request.parts.iter().enumerate() {
            let RequestPart::ToolReturn(reply) = part else {
                continue;
            };
            if reply
                .annotations
                .get("owlagent.cold_start")
                .and_then(Value::as_str)
                == Some("preserve")
            {
                continue;
            }
            for (k, content) in reply.content.iter().enumerate() {
                if let Some(clipped) = cold_leaf(content, max) {
                    replacements.insert(Position(i, j, k), vec![clipped]);
                }
            }
        }
    }
    replacements
}

fn cold_leaf(content: &Content, max: usize) -> Option<Content> {
    fn shorten(text: &mut String, max: usize) -> bool {
        if let Some((index, _)) = text.char_indices().nth(max) {
            text.truncate(index);
            text.push_str("… [cold tool result shortened]");
            return true;
        }
        false
    }
    fn walk(value: &mut Value, max: usize) {
        match value {
            Value::String(text) => {
                shorten(text, max);
            }
            Value::Array(values) => values.iter_mut().for_each(|child| walk(child, max)),
            Value::Object(values) => values.values_mut().for_each(|child| walk(child, max)),
            _ => (),
        }
    }
    fn needs(value: &Value, max: usize) -> bool {
        match value {
            Value::String(text) => text.char_indices().nth(max).is_some(),
            Value::Array(values) => values.iter().any(|value| needs(value, max)),
            Value::Object(values) => values.values().any(|value| needs(value, max)),
            _ => false,
        }
    }
    match content {
        Content::Text(text) if text.char_indices().nth(max).is_some() => {
            let mut text = text.clone();
            shorten(&mut text, max);
            Some(Content::Text(text))
        }
        Content::Structured { role, value } if needs(value, max) => {
            let mut value = value.clone();
            walk(&mut value, max);
            Some(Content::Structured {
                role: role.clone(),
                value,
            })
        }
        _ => None,
    }
}

fn support(
    kind: MediaKind,
    mime: &str,
    source: &MediaSource,
    profile: &ModelProfile,
    overrides: &MediaProfileOverride,
) -> (Support, Support) {
    let caps = &profile.capabilities;
    let (types, limits) = match kind {
        MediaKind::Image => (&caps.image_mime, &overrides.image),
        MediaKind::Document => (&caps.document_mime, &overrides.document),
        MediaKind::Audio => (&caps.audio_mime, &overrides.audio),
        MediaKind::Video => (&caps.video_mime, &overrides.video),
    };
    let transport = match source {
        MediaSource::Bytes(_) => caps.media_bytes,
        MediaSource::Url(_) => caps.media_url,
    };
    let transport = if limits.support == Some(Support::No) {
        Support::No
    } else {
        transport
    };
    let format = if limits
        .mime_types
        .as_ref()
        .is_some_and(|types| !types.contains(mime))
    {
        Support::No
    } else {
        types.as_ref().map_or(Support::Unknown, |types| {
            if types.contains(mime) {
                Support::Yes
            } else {
                Support::No
            }
        })
    };
    (transport, format)
}

fn validate_native_urls(
    history: &CanonicalHistory,
    hosts: Option<&BTreeSet<String>>,
) -> Result<(), SafeFailure> {
    let validate = |content: &[Content]| -> Result<(), SafeFailure> {
        content.iter().try_for_each(|value| {
            if let Some((_, MediaSource::Url(raw))) = native_source(value) {
                owlagent_model::validate_media_url(raw)?;
                checked_url(raw, hosts)?;
            }
            Ok(())
        })
    };
    for message in &history.messages {
        match message {
            Message::Request(request) => {
                for part in &request.parts {
                    validate(match part {
                        RequestPart::Instructions { content, .. }
                        | RequestPart::UserInput { content, .. }
                        | RequestPart::RetryPrompt { content, .. } => content,
                        RequestPart::Continuation { context, .. } => context,
                        RequestPart::ToolReturn(reply) => &reply.content,
                    })?;
                }
            }
            Message::Response(response) => {
                for part in &response.parts {
                    if let ResponsePart::Content(value) = part {
                        validate(std::slice::from_ref(value))?;
                    }
                }
            }
        }
    }
    Ok(())
}

fn media_items(history: &CanonicalHistory) -> Vec<Item> {
    let mut items = Vec::new();
    let mut calls = BTreeMap::new();
    for (i, message) in history.messages.iter().enumerate() {
        let mut add = |j, k, content: &Content, geometry, required, role| {
            let kind = match content {
                Content::Image { .. } => MediaKind::Image,
                Content::Audio { .. } => MediaKind::Audio,
                Content::Video { .. } => MediaKind::Video,
                Content::Document { .. } => MediaKind::Document,
                _ => return,
            };
            items.push(Item {
                position: Position(i, j, k),
                value: content.clone(),
                kind,
                geometry,
                required,
                role,
            });
        };
        match message {
            Message::Request(request) => {
                for (j, part) in request.parts.iter().enumerate() {
                    let (content, required, role) = match part {
                        RequestPart::ToolReturn(reply) => {
                            let tool = calls.get(&reply.call).copied();
                            let mut image = 0;
                            for (k, value) in reply.content.iter().enumerate() {
                                let geometry = if matches!(value, Content::Image { .. }) {
                                    let geometry = screenshot(tool, &reply.annotations, image);
                                    image += 1;
                                    geometry
                                } else {
                                    Geometry::Ordinary
                                };
                                add(j, k, value, geometry, false, MediaRole::ToolReturn);
                            }
                            continue;
                        }
                        RequestPart::Instructions { content, .. } => {
                            (content, true, MediaRole::Other)
                        }
                        RequestPart::UserInput { content, .. } => {
                            (content, false, MediaRole::UserInput)
                        }
                        RequestPart::RetryPrompt { content, .. } => {
                            (content, false, MediaRole::Other)
                        }
                        RequestPart::Continuation { context, .. } => {
                            (context, true, MediaRole::Other)
                        }
                    };
                    for (k, value) in content.iter().enumerate() {
                        add(j, k, value, Geometry::Ordinary, required, role);
                    }
                }
            }
            Message::Response(response) => {
                for (j, part) in response.parts.iter().enumerate() {
                    match part {
                        ResponsePart::Content(content) => {
                            add(j, 0, content, Geometry::Ordinary, false, MediaRole::Other);
                        }
                        ResponsePart::ToolCall(call) => {
                            calls.insert(call.key.clone(), call.tool_name.as_str());
                        }
                        _ => (),
                    }
                }
            }
        }
    }
    items
}

fn screenshot(tool: Option<&str>, annotations: &BTreeMap<String, Value>, image: usize) -> Geometry {
    if tool.is_none() {
        return Geometry::Ordinary;
    }
    let geometry = annotations.get(GEOMETRY_ANNOTATION).and_then(|value| {
        // The Harness records nested protection independently of the runner's display name.
        value
            .as_str()
            .or_else(|| value.get(image.to_string()).and_then(Value::as_str))
    });
    match geometry {
        Some(BROWSER_GEOMETRY) => Geometry::Browser,
        Some(PIXEL_GEOMETRY) => Geometry::Pixel,
        _ if tool == Some("computer_observe") => Geometry::Pixel,
        _ => Geometry::Ordinary,
    }
}

fn content_limits(items: &mut [Item], policy: &MediaProjection) -> Result<(), SafeFailure> {
    let mut bytes = 0usize;
    let mut count = 0usize;
    for item in items.iter_mut().rev() {
        let Some((_, source)) = native_source(&item.value) else {
            continue;
        };
        let len = inline(source).map_or(0, Bytes::len);
        let defer_quota = policy.reference_duplicate_images
            && item.reference_eligible()
            && inline(source).is_some();
        if policy
            .content
            .accepted_media
            .as_ref()
            .is_some_and(|accepted| !accepted.contains(&item.kind))
            || !defer_quota
                && (policy
                    .content
                    .max_media_items
                    .is_some_and(|max| count >= max)
                    || policy
                        .content
                        .max_binary_bytes
                        .is_some_and(|max| len.saturating_add(bytes) > max))
        {
            item.omit(
                policy,
                "content_media_limit",
                "[Media omitted under the serving content limit.]",
            )?;
        } else if !defer_quota {
            count += 1;
            bytes = bytes.saturating_add(len);
        }
    }
    Ok(())
}

fn audio_video(
    items: &mut [Item],
    live: &LiveRun,
    policy: &MediaProjection,
) -> Result<(), SafeFailure> {
    let mut audio = MODALITY_ENCODED;
    for item in items.iter_mut().rev() {
        let Content::Audio {
            media_type,
            source,
            format,
            ..
        } = &mut item.value
        else {
            continue;
        };
        if let Some((mime, codec)) = audio_alias(media_type) {
            *media_type = mime.into();
            *format = Some(codec.into());
        }
        if let Some(size) = inline(source)
            .map(|bytes| encoded_size(bytes.len()))
            .filter(|size| *size <= audio)
        {
            audio -= size;
        } else {
            item.omit(
                policy,
                "audio_input_limit",
                "[Audio is unavailable as input; acquire direct audio URLs with read_media_url.]",
            )?;
        }
    }
    let mut video = MODALITY_ENCODED;
    for item in items {
        let Content::Video { source, .. } = &item.value else {
            continue;
        };
        match source {
            MediaSource::Url(raw)
                if live.configuration.limits().allowed_hosts.is_none()
                    && policy.profile.youtube == Support::Yes
                    && youtube(&checked_url(raw, None)?) => {}
            _ => {
                if let Some(size) = inline(source)
                    .map(|bytes| encoded_size(bytes.len()))
                    .filter(|size| *size <= video)
                {
                    video -= size;
                } else {
                    item.omit(policy, "video_input_limit", "[Video is unavailable as input; acquire direct video URLs with read_media_url.]")?;
                }
            }
        }
    }
    Ok(())
}

fn audio_alias(mime: &str) -> Option<(&'static str, &'static str)> {
    match mime.to_ascii_lowercase().as_str() {
        "audio/wav" | "audio/wave" | "audio/x-wav" | "audio/vnd.wave" => Some(("audio/wav", "wav")),
        "audio/mpeg" | "audio/mp3" | "audio/x-mp3" => Some(("audio/mpeg", "mpeg")),
        "audio/ogg" | "application/ogg" => Some(("audio/ogg", "ogg")),
        "audio/flac" | "audio/x-flac" => Some(("audio/flac", "flac")),
        "audio/aiff" | "audio/x-aiff" => Some(("audio/aiff", "aiff")),
        "audio/aac" | "audio/x-aac" => Some(("audio/aac", "aac")),
        "audio/mp4" | "audio/x-m4a" => Some(("audio/mp4", "mp4")),
        "audio/webm" => Some(("audio/webm", "webm")),
        _ => None,
    }
}

fn image_type_allowed(live: &LiveRun, policy: &MediaProjection, mime: &str) -> bool {
    let source = MediaSource::Bytes(BytesValue::Inline(Bytes::new()));
    support(
        MediaKind::Image,
        mime,
        &source,
        &live.model.profile,
        &policy.profile,
    ) == (Support::Yes, Support::Yes)
}

fn apply_media(
    history: &mut Cow<'_, CanonicalHistory>,
    items: Vec<Item>,
    mut images: BTreeMap<Position, Result<Vec<Content>, SafeFailure>>,
    live: &LiveRun,
    policy: &MediaProjection,
    digest: &mut Sha256,
) -> Result<(), SafeFailure> {
    let mut projected = Vec::with_capacity(items.len());
    for mut item in items {
        let replacement = match images.remove(&item.position) {
            Some(Ok(images)) => images,
            Some(Err(error)) => {
                if item.required || item.geometry != Geometry::Ordinary || !policy.content.lossy {
                    return Err(error);
                }
                vec![Content::Text(
                    "[Image could not be decoded or exceeds serving limits.]".into(),
                )]
            }
            None => vec![std::mem::replace(
                &mut item.value,
                Content::Text(String::new()),
            )],
        };
        projected.push((item, replacement));
    }
    let max_images = policy
        .images
        .as_ref()
        .map(|filter| filter.max_images.min(20));
    let references = if policy.reference_duplicate_images {
        Some(ImageReferences::scan(
            &mut projected,
            max_images,
            policy.content.lossy,
        )?)
    } else {
        if let Some(max) = max_images {
            evict_images(&mut projected, max, policy.content.lossy)?;
        }
        None
    };
    recheck_content_limits(&mut projected, policy, references.as_ref())?;
    let markers = references.map_or_else(BTreeMap::new, |references| {
        references.render(&mut projected)
    });
    let mut changes = BTreeMap::new();
    for (item, list) in projected {
        for child in &list {
            if let Some((mime, source)) = native_source(child) {
                if support(
                    item.kind,
                    mime,
                    source,
                    &live.model.profile,
                    &policy.profile,
                ) != (Support::Yes, Support::Yes)
                {
                    return Err(media_error("media_route_unsupported"));
                }
                if matches!(source, MediaSource::Bytes(BytesValue::Ref(_))) {
                    return Err(media_error("media_unresolved"));
                }
            }
        }
        if list.len() != 1 || content_at(history, item.position) != list.first() {
            if !permits_replay_edit(history, item.position, list.len()) {
                return Err(media_error("media_replay_protected"));
            }
            changes.insert(item.position, list);
        }
    }
    apply_changes(history, changes, digest);
    for ((i, j), markers) in markers {
        // Google functionResponse requires all output text before its separate media segment.
        digest_change(digest, Position(i, j, usize::MAX), &markers);
        if let Message::Request(request) = &mut history.to_mut().messages[i]
            && let RequestPart::ToolReturn(reply) = &mut request.parts[j]
        {
            reply.content.splice(0..0, markers);
        }
    }
    Ok(())
}

type ImageFingerprint = [u8; 32];
type ReplyMarkers = BTreeMap<(usize, usize), Vec<Content>>;

struct ImageAnchor {
    id: usize,
    segments: usize,
    last: usize,
    fingerprint: ImageFingerprint,
}

struct ImageReferences {
    anchors: Vec<Option<ImageAnchor>>,
    links: Vec<Option<usize>>,
}

impl ImageReferences {
    fn scan(
        projected: &mut [(Item, Vec<Content>)],
        max: Option<usize>,
        lossy: bool,
    ) -> Result<Self, SafeFailure> {
        let mut references = Self {
            anchors: (0..projected.len()).map(|_| None).collect(),
            links: vec![None; projected.len()],
        };
        let mut fingerprints = BTreeMap::<ImageFingerprint, usize>::new();
        let mut recent = BTreeSet::new();
        let (mut count, mut next_id) = (0usize, 1);
        for slot in 0..projected.len() {
            let (item, list) = &mut projected[slot];
            let segments = list
                .iter()
                .filter(|part| matches!(part, Content::Image { .. }))
                .count();
            if segments == 0 {
                continue;
            }
            let ordinary = !item.required && item.geometry == Geometry::Ordinary;
            if item.reference_eligible()
                && list.len() == segments
                && let Some(fingerprint) = image_fingerprint(list)
            {
                if let Some(&anchor) = fingerprints.get(&fingerprint) {
                    let kept = references.anchors[anchor].as_mut().expect("active anchor");
                    if lossy && max.is_some() {
                        recent.remove(&(kept.last, anchor));
                        recent.insert((slot, anchor));
                    }
                    kept.last = slot;
                    references.links[slot] = Some(anchor);
                    list.clear();
                    continue;
                }
                fingerprints.insert(fingerprint, slot);
                references.anchors[slot] = Some(ImageAnchor {
                    id: next_id,
                    segments,
                    last: slot,
                    fingerprint,
                });
                references.links[slot] = Some(slot);
                next_id += 1;
            }
            let Some(max) = max else { continue };
            count += segments;
            if ordinary && lossy {
                recent.insert((slot, slot));
            }
            if count <= max {
                continue;
            }
            let target = max.saturating_mul(3).div_ceil(5);
            while count > target {
                let Some((recency, oldest)) = recent.pop_first() else {
                    break;
                };
                let (item, list) = &mut projected[oldest];
                let mut remove = count - target;
                if let Some(anchor) = references.anchors[oldest].take() {
                    fingerprints.remove(&anchor.fingerprint);
                    if anchor.last != oldest {
                        // Once referenced, the anchor is indivisible.
                        remove = anchor.segments;
                    }
                }
                let mut keep_images = false;
                list.retain_mut(|part| {
                    if !matches!(part, Content::Image { .. }) {
                        return true;
                    }
                    if remove == 0 {
                        keep_images = true;
                        return true;
                    }
                    remove -= 1;
                    count -= 1;
                    if item.role == MediaRole::ToolReturn {
                        return false;
                    }
                    *part =
                        Content::Text("[Older image omitted under the image count limit.]".into());
                    true
                });
                if keep_images {
                    recent.insert((recency, oldest));
                }
            }
            if count > max {
                return Err(media_error("image_count_limit"));
            }
        }
        Ok(references)
    }

    fn has_duplicates(&self, slot: usize) -> bool {
        self.anchors[slot]
            .as_ref()
            .is_some_and(|anchor| anchor.last != slot)
    }

    fn render(mut self, projected: &mut [(Item, Vec<Content>)]) -> ReplyMarkers {
        for (anchor, (_, list)) in self.anchors.iter_mut().zip(&*projected) {
            if anchor
                .as_ref()
                .is_some_and(|anchor| image_fingerprint(list) != Some(anchor.fingerprint))
            {
                // The final content limit can remove some or all of an anchor's segments.
                *anchor = None;
            }
        }
        let mut markers = BTreeMap::<_, Vec<_>>::new();
        for ((item, list), anchor) in projected.iter_mut().zip(self.links) {
            let Some(anchor) = anchor.and_then(|slot| self.anchors[slot].as_ref()) else {
                continue;
            };
            let marker = Content::Text(format!("[image:img-{}]", anchor.id));
            if item.role == MediaRole::ToolReturn {
                let Position(i, j, _) = item.position;
                markers.entry((i, j)).or_default().push(marker);
            } else {
                list.insert(0, marker);
            }
        }
        markers
    }
}

fn image_fingerprint(list: &[Content]) -> Option<ImageFingerprint> {
    let mut joined = Sha256::new();
    for part in list {
        let Content::Image {
            media_type,
            source: MediaSource::Bytes(BytesValue::Inline(bytes)),
            detail,
        } = part
        else {
            return None;
        };
        let metadata =
            serde_json::to_vec(&(media_type, detail)).expect("image metadata serialization");
        joined.update((metadata.len() as u64).to_le_bytes());
        joined.update(metadata);
        joined.update(Sha256::digest(bytes));
    }
    Some(joined.finalize().into())
}

fn evict_images(
    projected: &mut [(Item, Vec<Content>)],
    max: usize,
    lossy: bool,
) -> Result<(), SafeFailure> {
    let eligible = |item: &Item| lossy && !item.required && item.geometry == Geometry::Ordinary;
    let (total, ordinary) =
        projected
            .iter()
            .fold((0usize, 0usize), |(total, ordinary), (item, parts)| {
                let count = parts
                    .iter()
                    .filter(|part| matches!(part, Content::Image { .. }))
                    .count();
                (
                    total + count,
                    ordinary + if eligible(item) { count } else { 0 },
                )
            });
    let excess = total.saturating_sub(max);
    if excess > ordinary {
        return Err(media_error("image_count_limit"));
    }
    let batch = max - max.saturating_mul(3).div_ceil(5) + 1;
    let remove = excess.div_ceil(batch).saturating_mul(batch).min(ordinary);
    let oldest = projected
        .iter_mut()
        .filter(|(item, _)| eligible(item))
        .flat_map(|(_, parts)| parts)
        .filter(|part| matches!(part, Content::Image { .. }));
    for content in oldest.take(remove) {
        *content = Content::Text("[Older image omitted under the image count limit.]".into());
    }
    Ok(())
}

fn permits_replay_edit(
    history: &CanonicalHistory,
    Position(i, j, _): Position,
    size: usize,
) -> bool {
    let Message::Response(response) = &history.messages[i] else {
        return true;
    };
    response
        .parts
        .iter()
        .filter_map(|part| match part {
            ResponsePart::ThoughtSignature(part) => Some(part.associated_parts),
            ResponsePart::OpaqueReplayArtifact(part) => Some(part.associated_parts),
            _ => None,
        })
        .all(|range| j >= range.end as usize || (size == 1 && j < range.start as usize))
}

fn recheck_content_limits(
    projected: &mut [(Item, Vec<Content>)],
    policy: &MediaProjection,
    references: Option<&ImageReferences>,
) -> Result<(), SafeFailure> {
    let fits = |kind, count, bytes| {
        policy
            .content
            .accepted_media
            .as_ref()
            .is_none_or(|accepted| accepted.contains(&kind))
            && policy
                .content
                .max_media_items
                .is_none_or(|max| count <= max)
            && policy
                .content
                .max_binary_bytes
                .is_none_or(|max| bytes <= max)
    };
    let omission = || Content::Text("[Media omitted under the serving content limit.]".into());
    let (mut count, mut bytes) = (0usize, 0usize);
    for (slot, (item, list)) in projected.iter_mut().enumerate().rev() {
        if references.is_some_and(|window| window.has_duplicates(slot)) {
            let group_bytes = list
                .iter()
                .filter_map(native_source)
                .filter_map(|(_, source)| inline(source))
                .fold(bytes, |total, value| total.saturating_add(value.len()));
            let group_count = count.saturating_add(list.len());
            if fits(item.kind, group_count, group_bytes) {
                (count, bytes) = (group_count, group_bytes);
            } else if !policy.content.lossy {
                return Err(media_error("content_media_limit"));
            } else {
                list.clear();
                if item.role != MediaRole::ToolReturn {
                    list.push(omission());
                }
            }
            continue;
        }
        for index in (0..list.len()).rev() {
            let Some((_, source)) = native_source(&list[index]) else {
                continue;
            };
            let length = inline(source).map_or(0, Bytes::len);
            let next_count = count.saturating_add(1);
            let next_bytes = bytes.saturating_add(length);
            if fits(item.kind, next_count, next_bytes) {
                (count, bytes) = (next_count, next_bytes);
            } else {
                if item.required || item.geometry != Geometry::Ordinary || !policy.content.lossy {
                    return Err(media_error("content_media_limit"));
                }
                if policy.reference_duplicate_images
                    && item.kind == MediaKind::Image
                    && item.role == MediaRole::ToolReturn
                {
                    list.remove(index);
                } else {
                    list[index] = omission();
                }
            }
        }
    }
    Ok(())
}

fn content_at(history: &CanonicalHistory, Position(i, j, k): Position) -> Option<&Content> {
    match &history.messages[i] {
        Message::Request(request) => match &request.parts[j] {
            RequestPart::UserInput { content, .. }
            | RequestPart::Instructions { content, .. }
            | RequestPart::RetryPrompt { content, .. }
            | RequestPart::Continuation {
                context: content, ..
            } => content.get(k),
            RequestPart::ToolReturn(reply) => reply.content.get(k),
        },
        Message::Response(response) => match &response.parts[j] {
            ResponsePart::Content(content) => Some(content),
            _ => None,
        },
    }
}

fn apply_changes(
    history: &mut Cow<'_, CanonicalHistory>,
    changes: BTreeMap<Position, Vec<Content>>,
    digest: &mut Sha256,
) {
    for (position @ Position(i, j, k), replacement) in changes.into_iter().rev() {
        digest_change(digest, position, &replacement);
        match &mut history.to_mut().messages[i] {
            Message::Request(request) => {
                let content = match &mut request.parts[j] {
                    RequestPart::UserInput { content, .. }
                    | RequestPart::Instructions { content, .. }
                    | RequestPart::RetryPrompt { content, .. }
                    | RequestPart::Continuation {
                        context: content, ..
                    } => content,
                    RequestPart::ToolReturn(reply) => &mut reply.content,
                };
                content.splice(k..=k, replacement);
            }
            Message::Response(response) => {
                response
                    .parts
                    .splice(j..=j, replacement.into_iter().map(ResponsePart::Content));
            }
        }
    }
}

fn digest_change(digest: &mut Sha256, Position(i, j, k): Position, content: &[Content]) {
    digest.update((i as u64).to_le_bytes());
    digest.update((j as u64).to_le_bytes());
    digest.update((k as u64).to_le_bytes());
    for item in content {
        if let Some((mime, source)) = native_source(item)
            && let Some(bytes) = inline(source)
        {
            digest.update([0]);
            digest.update(mime.as_bytes());
            digest.update([0]);
            digest.update(Sha256::digest(bytes));
        } else {
            digest.update(serde_json::to_vec(item).expect("model content serialization"));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use owlagent_core::{
        CallDisposition, CallKey, HistoryScope, LineageId, ModelRequest, ModelResponse,
        ResponseStatus, ThreadId, ToolReturnPart,
    };

    #[test]
    fn raster_cache_reuses_transformed_screenshot_bytes_and_isolates_output_formats() {
        use crate::capability::media::ImageFilter;
        let mut source = std::io::Cursor::new(Vec::new());
        image::DynamicImage::new_rgb8(40, 18)
            .write_to(&mut source, image::ImageFormat::Png)
            .unwrap();
        let source = Bytes::from(source.into_inner());
        let cache = std::sync::Mutex::new(RasterCache::default());
        let filter = ImageFilter {
            max_dimension: 20,
            ..ImageFilter::default()
        };
        let project = |formats| {
            prepare_raster(
                &cache,
                &source,
                "image/png",
                Geometry::Browser,
                &filter,
                formats,
            )
            .unwrap()
            .unwrap()
        };
        let first = project((false, true));
        assert_eq!(first[0].0, "image/jpeg");
        for _ in 0..5 {
            let repeated = project((false, true));
            assert_eq!(repeated[0].1.as_ptr(), first[0].1.as_ptr());
        }
        assert_eq!(project((true, false))[0].0, "image/png");
        assert_eq!(cache.lock().unwrap().entries.len(), 2);
    }

    #[test]
    fn raster_cache_evicts_least_recent_entries_under_both_bounds() {
        let key = |id| RasterKey {
            digest: [id; 32],
            mime: "image/jpeg".into(),
            geometry: Geometry::Pixel,
            limits: (1, 1, 1),
            output: (false, true),
        };
        let mut cache = RasterCache::default();
        for id in 0..32 {
            cache.insert(key(id), None);
        }
        assert!(cache.get(&key(0)).is_some());
        cache.insert(key(32), None);
        assert_eq!(cache.entries.len(), RASTER_CACHE_ENTRIES);
        assert!(cache.get(&key(0)).is_some());
        assert!(cache.get(&key(1)).is_none());
        let raster = Bytes::from(vec![0; RASTER_CACHE_BYTES / 2 + 1]);
        cache.insert(key(33), Some(vec![("image/jpeg", raster.clone())]));
        cache.insert(key(34), Some(vec![("image/jpeg", raster)]));
        assert!(cache.get(&key(33)).is_none());
        assert!(cache.get(&key(34)).is_some());
        assert!(cache.bytes <= RASTER_CACHE_BYTES);
    }

    fn image_slot(
        slot: usize,
        role: MediaRole,
        segments: &[&'static [u8]],
    ) -> (Item, Vec<Content>) {
        let parts: Vec<_> = segments
            .iter()
            .map(|bytes| Content::Image {
                media_type: "image/png".into(),
                source: MediaSource::Bytes(BytesValue::Inline(Bytes::from_static(bytes))),
                detail: None,
            })
            .collect();
        (
            Item {
                position: Position(slot, 0, 0),
                value: parts[0].clone(),
                kind: MediaKind::Image,
                required: false,
                geometry: Geometry::Ordinary,
                role,
            },
            parts,
        )
    }

    #[test]
    fn image_reference_window_refreshes_lru_and_never_reuses_old_ids() {
        let mut projected = [
            image_slot(0, MediaRole::UserInput, &[b"a"]),
            image_slot(1, MediaRole::UserInput, &[b"b"]),
            image_slot(2, MediaRole::UserInput, &[b"c"]),
            image_slot(3, MediaRole::ToolReturn, &[b"a"]),
            image_slot(4, MediaRole::UserInput, &[b"d"]),
            image_slot(5, MediaRole::UserInput, &[b"b"]),
        ];
        let references = ImageReferences::scan(&mut projected, Some(3), true).unwrap();
        let markers = references.render(&mut projected);
        assert_eq!(projected[0].1[0], Content::Text("[image:img-1]".into()));
        assert_eq!(
            markers[&(3, 0)],
            vec![Content::Text("[image:img-1]".into())]
        );
        assert!(
            projected[3].1.is_empty(),
            "the marker belongs in tool output, not interleaved with media"
        );
        assert_eq!(projected[5].1[0], Content::Text("[image:img-5]".into()));
        assert!(
            projected[1]
                .1
                .iter()
                .all(|part| !matches!(part, Content::Image { .. }))
        );
        assert!(
            projected[2]
                .1
                .iter()
                .all(|part| !matches!(part, Content::Image { .. }))
        );
    }

    #[test]
    fn partial_or_final_limit_evictions_do_not_leave_dangling_markers() {
        for max in [None, Some(0)] {
            let mut projected = [
                image_slot(0, MediaRole::UserInput, &[b"a", b"b"]),
                image_slot(1, MediaRole::ToolReturn, &[b"a", b"b"]),
            ];
            let references = ImageReferences::scan(&mut projected, max, true).unwrap();
            let policy = MediaProjection {
                content: crate::capability::media::ContentFilter {
                    max_media_items: Some(1),
                    lossy: true,
                    ..Default::default()
                },
                reference_duplicate_images: true,
                ..Default::default()
            };
            recheck_content_limits(&mut projected, &policy, Some(&references)).unwrap();
            assert_eq!(references.render(&mut projected).len(), 0);
            assert!(projected.iter().flat_map(|(_, parts)| parts).all(|part| {
                !matches!(part, Content::Text(text) if text.starts_with("[image:"))
            }));
        }
    }

    #[test]
    fn final_item_and_byte_budgets_keep_referenced_segments_atomic() {
        for (max_media_items, max_binary_bytes) in [(Some(1), None), (None, Some(1))] {
            for anchor_role in [MediaRole::UserInput, MediaRole::ToolReturn] {
                for lossy in [false, true] {
                    let (older, bytes) = image_slot(0, MediaRole::UserInput, &[b"c"]);
                    let mut projected = [
                        (older, bytes.clone()),
                        image_slot(1, anchor_role, &[b"a", b"b"]),
                        image_slot(2, MediaRole::ToolReturn, &[b"a", b"b"]),
                    ];
                    let references = ImageReferences::scan(&mut projected, None, lossy).unwrap();
                    let policy = MediaProjection {
                        content: crate::capability::media::ContentFilter {
                            max_media_items,
                            max_binary_bytes,
                            lossy,
                            ..Default::default()
                        },
                        reference_duplicate_images: true,
                        ..Default::default()
                    };
                    let result = recheck_content_limits(&mut projected, &policy, Some(&references));
                    if !lossy {
                        assert_eq!(result.unwrap_err().code, "content_media_limit");
                        continue;
                    }
                    result.unwrap();
                    assert_eq!(references.render(&mut projected).len(), 0);
                    let parts = projected.iter().flat_map(|(_, parts)| parts);
                    let images = parts
                        .clone()
                        .filter(|part| matches!(part, Content::Image { .. }))
                        .collect::<Vec<_>>();
                    assert_eq!(
                        images,
                        [&bytes[0]],
                        "eviction must not leave a segment or consume its budget"
                    );
                    for part in parts {
                        assert!(
                            !matches!(part, Content::Text(text) if text.contains("[image:img-2]"))
                        );
                    }
                }
            }
        }
    }

    #[cfg(feature = "browser")]
    #[test]
    fn image_eviction_keeps_the_exact_correlated_protected_screenshots() {
        use crate::browser::{BrowserOutput, Dispatch};
        use owlagent_core::ToolCallPart;

        for all_protected in [false, true] {
            let id = ResponseId::new("screenshots");
            let mut calls = Vec::new();
            let mut replies = Vec::new();
            for ordinal in 0..21 {
                let key = CallKey {
                    response_id: id.clone(),
                    ordinal,
                };
                calls.push(ResponsePart::ToolCall(ToolCallPart {
                    key: key.clone(),
                    tool_name: if ordinal == 1 {
                        "computer_observe"
                    } else {
                        "renamed_screenshot"
                    }
                    .into(),
                    provider_call_id: None,
                    arguments: None,
                    annotations: BTreeMap::new(),
                }));
                let jpeg = Bytes::from_static(b"fixture pixels");
                let output = BrowserOutput {
                    value: json!({"clip":{"width":1},"viewport":{"width":1},"visual_action":ordinal != 0 || all_protected}),
                    jpeg: Some(jpeg.clone()),
                    dispatch: Dispatch::Dispatched,
                };
                let annotations = if ordinal == 1 {
                    BTreeMap::new()
                } else {
                    browser_geometry(&output)
                };
                replies.push(RequestPart::ToolReturn(ToolReturnPart {
                    call: key,
                    disposition: CallDisposition::Returned,
                    content: vec![Content::Image {
                        media_type: "image/jpeg".into(),
                        source: MediaSource::Bytes(BytesValue::Inline(jpeg)),
                        detail: Some(ordinal.to_string()),
                    }],
                    annotations,
                }));
            }
            let history = CanonicalHistory {
                scope: HistoryScope {
                    thread_id: ThreadId::new("thread"),
                    lineage_id: LineageId::new("lineage"),
                },
                messages: vec![
                    Message::Response(ModelResponse {
                        id,
                        parts: calls,
                        status: ResponseStatus::Accepted,
                        provider_response_id: None,
                        annotations: BTreeMap::new(),
                    }),
                    Message::Request(ModelRequest {
                        parts: replies,
                        annotations: BTreeMap::new(),
                    }),
                ],
            };
            let mut projected: Vec<_> = media_items(&history)
                .into_iter()
                .map(|item| {
                    let content = item.value.clone();
                    (item, vec![content])
                })
                .collect();
            assert!(projected[1].0.geometry == Geometry::Pixel);
            assert!(projected[2].0.geometry == Geometry::Browser);
            let result = evict_images(&mut projected, 20, true);
            if all_protected {
                assert_eq!(result.unwrap_err().code, "image_count_limit");
            } else {
                assert!(projected[0].0.geometry == Geometry::Ordinary);
                result.unwrap();
                let preserved: Vec<_> = projected
                    .iter()
                    .filter_map(|(_, parts)| match &parts[0] {
                        Content::Image { detail, .. } => detail.as_ref().map(String::as_str),
                        _ => None,
                    })
                    .collect();
                assert_eq!(
                    preserved,
                    (1..21)
                        .map(|ordinal| ordinal.to_string())
                        .collect::<Vec<_>>()
                );
            }
        }
    }

    #[test]
    fn cold_start_protects_marked_and_unconsumed_replies() {
        let data = Content::Structured {
            role: "fixture".into(),
            value: json!({"nested":["界界界", 33]}),
        };
        let reply = |ordinal, preserve| {
            RequestPart::ToolReturn(ToolReturnPart {
                call: CallKey {
                    response_id: ResponseId::new("fixture"),
                    ordinal,
                },
                disposition: CallDisposition::Returned,
                content: vec![data.clone()],
                annotations: if preserve {
                    BTreeMap::from([("owlagent.cold_start".into(), json!("preserve"))])
                } else {
                    BTreeMap::new()
                },
            })
        };
        let request = |parts| {
            Message::Request(ModelRequest {
                parts,
                annotations: BTreeMap::new(),
            })
        };
        let recent = ResponseId::new("recent");
        let history = CanonicalHistory {
            scope: HistoryScope {
                thread_id: ThreadId::new("thread"),
                lineage_id: LineageId::new("lineage"),
            },
            messages: vec![
                request(vec![reply(0, false), reply(1, true)]),
                Message::Response(ModelResponse {
                    id: recent.clone(),
                    parts: vec![],
                    status: ResponseStatus::Accepted,
                    provider_response_id: None,
                    annotations: BTreeMap::new(),
                }),
                request(vec![reply(2, false)]),
            ],
        };
        let changes = cold_changes(&history, &recent, 1);
        assert_eq!(changes.len(), 1);
        assert_eq!(
            changes[&Position(0, 0, 0)],
            [Content::Structured {
                role: "fixture".into(),
                value: json!({"nested":["界… [cold tool result shortened]", 33]})
            }]
        );
        assert_eq!(content_at(&history, Position(0, 0, 0)), Some(&data));
        assert_eq!(
            cold_changes(&history, &ResponseId::new("stale"), 1).len(),
            0
        );
    }
}
