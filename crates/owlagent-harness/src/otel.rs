//! Host-owned OpenTelemetry instrumentation. No global provider or exporter is installed.

use std::{
    collections::BTreeMap,
    sync::Arc,
    time::{Instant, SystemTime},
};

use opentelemetry::{
    Context, KeyValue,
    global::BoxedTracer,
    metrics::{Histogram, Meter, MeterProvider, UpDownCounter},
    trace::{
        Link, Span, SpanContext, SpanRef, Status, TraceContextExt, TraceState, Tracer,
        TracerProvider,
    },
};
use owlagent_core::{BytesValue, Content, MediaSource};
use serde_json::Value;

use crate::run::RunDisposition;

// Share the actual API types with embedders using the facade alone.
pub use opentelemetry as api;

const SCOPE: &str = "owlagent-harness";
const TEXT_LIMIT: usize = 8192;

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum TraceLevel {
    #[default]
    Off,
    Verbose,
}

#[derive(Clone, Copy, Debug, Default, Eq, Ord, PartialEq, PartialOrd)]
pub enum TraceContent {
    None,
    #[default]
    Standard,
    Full,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum MetricsLevel {
    #[default]
    Off,
    Standard,
}

/// Opt in only for sources whose contents the Host has classified as safe for export.
/// Field lists match exact top-level names and permit only scalar values. Nothing is
/// inferred from a model schema, a tool's execution grant, or display visibility alone.
#[derive(Clone, Debug, Default)]
pub struct CapturePolicy {
    pub input_text: bool,
    pub agent_instructions: bool,
    pub public_output_text: bool,
    pub public_output_fields: Vec<String>,
    /// Exact resolved tool names and their explicitly safe argument fields.
    pub tools: BTreeMap<String, Vec<String>>,
    /// Cumulative raw byte allowance for native inline media in fresh input.
    pub input_binary_bytes: usize,
    /// Cumulative UTF-8 byte allowance for safe scalar arguments per occurrence.
    pub tool_argument_bytes: usize,
}

/// Configure both signals for one Agent definition. Provider handles are taken at `build`.
#[derive(Default)]
pub struct OtelConfig {
    pub trace_level: Option<TraceLevel>,
    pub trace_content: Option<TraceContent>,
    pub metrics: Option<MetricsLevel>,
    pub read_env: bool,
    pub capture: CapturePolicy,
    tracer: Option<Box<dyn FnOnce() -> BoxedTracer + Send + Sync>>,
    meter: Option<Box<dyn FnOnce() -> Meter + Send + Sync>>,
}

impl OtelConfig {
    #[must_use]
    pub fn with_tracer_provider<P>(mut self, provider: P) -> Self
    where
        P: TracerProvider + Send + Sync + 'static,
        P::Tracer: Send + Sync + 'static,
        <P::Tracer as Tracer>::Span: Send + Sync + 'static,
    {
        self.tracer = Some(Box::new(move || {
            BoxedTracer::new(Box::new(provider.tracer(SCOPE)))
        }));
        self
    }

    #[must_use]
    pub fn with_meter_provider<P: MeterProvider + Send + Sync + 'static>(
        mut self,
        provider: P,
    ) -> Self {
        self.meter = Some(Box::new(move || provider.meter(SCOPE)));
        self
    }

    pub(crate) fn resolve(self) -> Option<Arc<Signals>> {
        self.resolve_with(|key| std::env::var(key).ok())
    }

    fn resolve_with(self, lookup: impl Fn(&str) -> Option<String>) -> Option<Arc<Signals>> {
        let env = |key| self.read_env.then(|| lookup(key)).flatten();
        let trace =
            self.trace_level
                .unwrap_or_else(|| match env("OWLAGENT_TRACE_LEVEL").as_deref() {
                    Some("verbose") => TraceLevel::Verbose,
                    _ => TraceLevel::Off,
                });
        let trace = if trace == TraceLevel::Verbose {
            let content = self.trace_content.unwrap_or_else(|| {
                match env("OWLAGENT_TRACE_CONTENT").as_deref() {
                    None | Some("standard") => TraceContent::Standard,
                    Some("full") => TraceContent::Full,
                    _ => TraceContent::None,
                }
            });
            self.tracer.map(|factory| (factory(), content))
        } else {
            None
        };
        let metrics = self
            .metrics
            .unwrap_or_else(|| match env("OWLAGENT_METRICS").as_deref() {
                Some("standard") => MetricsLevel::Standard,
                _ => MetricsLevel::Off,
            });
        let metrics = if metrics == MetricsLevel::Standard {
            self.meter.map(|factory| Metrics::new(&factory()))
        } else {
            None
        };
        if trace.is_none() && metrics.is_none() {
            return None;
        }
        Some(Arc::new(Signals {
            trace,
            metrics,
            capture: self.capture,
        }))
    }
}

/// Optional per-Run ceiling on the Agent's configured capture level.
/// It never grants additional capture or enables a signal.
#[derive(Default)]
pub(crate) struct Binding {
    pub(crate) lineage: Lineage,
    pub(crate) ceiling: Option<TraceContent>,
    pub(crate) session_id: Option<Arc<str>>,
    pub(crate) user_id: Option<Arc<str>>,
    pub(crate) root_attributes: Vec<KeyValue>,
}

impl crate::run::RunBindings<'_> {
    /// Set a Host-authorized trace user identifier. Invalid values are omitted.
    #[must_use]
    pub fn with_otel_user_id(mut self, user_id: impl AsRef<str>) -> Self {
        self.otel.user_id = valid_session_id(user_id.as_ref()).map(Arc::from);
        self
    }

    /// Set bounded, Host-approved attributes for the root Run span. Reserved and invalid keys
    /// are omitted. Attach no credentials or other material outside your disclosure policy.
    #[must_use]
    pub fn with_otel_root_attributes(mut self, attributes: BTreeMap<String, String>) -> Self {
        self.otel.root_attributes = attributes
            .into_iter()
            .filter(|(key, value)| {
                !matches!(key.as_str(), "session.id" | "user.id")
                    && !["owlagent.", "langfuse.", "gen_ai."]
                        .iter()
                        .any(|prefix| key.starts_with(prefix))
                    && !key.is_empty()
                    && key.len() <= 128
                    && key.bytes().all(|byte| {
                        byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-')
                    })
                    && value.len() <= 512
                    && !value.chars().any(char::is_control)
            })
            .take(32)
            .map(|(key, value)| KeyValue::new(key, value))
            .collect();
        self
    }
}

#[derive(Default)]
pub(crate) enum Lineage {
    #[default]
    Root,
    Parent(Context),
    Inline(Option<SpanContext>),
    Async(Option<SpanContext>),
}

pub(crate) struct Signals {
    trace: Option<(BoxedTracer, TraceContent)>,
    metrics: Option<Metrics>,
    capture: CapturePolicy,
}

impl Signals {
    pub(crate) fn tracing(&self) -> bool {
        self.trace.is_some()
    }

    pub(crate) fn start(self: &Arc<Self>, binding: Binding, thread: Option<&str>) -> Run {
        let content_policy = self
            .trace
            .as_ref()
            .map_or(TraceContent::None, |(_, content)| {
                binding.ceiling.map_or(*content, |cap| cap.min(*content))
            });
        let session_id = if content_policy == TraceContent::None {
            None
        } else if matches!(binding.lineage, Lineage::Inline(_)) {
            binding.session_id
        } else {
            binding
                .session_id
                .or_else(|| thread.and_then(valid_session_id).map(Arc::from))
        };
        let user_id = (content_policy != TraceContent::None)
            .then_some(binding.user_id)
            .flatten();
        let context = self.trace.as_ref().map(|(tracer, _)| {
            let mut attributes = identity_attributes(session_id.as_deref(), user_id.as_deref());
            if content_policy != TraceContent::None
                && !matches!(binding.lineage, Lineage::Inline(_))
            {
                attributes.extend(binding.root_attributes);
            }
            let mut builder = tracer
                .span_builder("harness.run")
                .with_attributes(attributes);
            let parent = match binding.lineage {
                Lineage::Parent(parent) => parent,
                Lineage::Inline(Some(parent)) => Context::new().with_remote_span_context(parent),
                Lineage::Async(Some(link)) if link.is_valid() => {
                    builder = builder.with_links(vec![Link::with_context(link_context(&link))]);
                    Context::new()
                }
                Lineage::Root | Lineage::Async(_) | Lineage::Inline(None) => Context::new(),
            };
            Context::new().with_span(tracer.build_with_context(builder, &parent))
        });
        let active = self.metrics.as_ref().map(|metrics| {
            metrics.active.add(1, &[]);
            Active {
                signals: self.clone(),
                start: Instant::now(),
                attempts: 0,
            }
        });
        Run {
            signals: self.clone(),
            context,
            content: content_policy,
            session_id,
            user_id,
            active,
        }
    }
}

struct Metrics {
    active: UpDownCounter<i64>,
    duration: Histogram<f64>,
    attempts: Histogram<u64>,
    operation: Histogram<f64>,
}

impl Metrics {
    fn new(meter: &Meter) -> Self {
        Self {
            active: meter
                .i64_up_down_counter("owlagent.harness.run.active")
                .with_unit("{run}")
                .build(),
            duration: meter
                .f64_histogram("owlagent.harness.run.duration")
                .with_unit("s")
                .build(),
            attempts: meter
                .u64_histogram("owlagent.harness.run.model_attempts")
                .with_unit("{attempt}")
                .build(),
            operation: meter
                .f64_histogram("owlagent.harness.operation.duration")
                .with_unit("s")
                .build(),
        }
    }
}

struct Active {
    signals: Arc<Signals>,
    start: Instant,
    attempts: u64,
}

impl Drop for Active {
    fn drop(&mut self) {
        if let Some(metrics) = &self.signals.metrics {
            metrics.active.add(-1, &[]);
        }
    }
}

#[derive(Clone, Copy)]
pub(crate) enum Kind {
    Preparation,
    Attempt,
    Chat,
    Tool,
    Review,
    Recovery,
    Compaction,
    Media,
}

impl Kind {
    fn name(self) -> &'static str {
        match self {
            Self::Preparation => "harness.prepare",
            Self::Attempt => "agent.attempt",
            Self::Chat => "gen_ai.chat",
            Self::Tool => "execute_tool",
            Self::Review => "harness.review_arguments",
            Self::Recovery => "harness.replace_model",
            Self::Compaction => "harness.compact",
            Self::Media => "harness.read_file",
        }
    }

    fn label(self) -> &'static str {
        match self {
            Self::Preparation => "preparation",
            Self::Attempt => "model_attempt",
            Self::Chat => "provider_request",
            Self::Tool => "tool",
            Self::Review => "review_arguments",
            Self::Recovery => "model_recovery",
            Self::Compaction => "compaction",
            Self::Media => "file_media",
        }
    }
}

pub(crate) struct Run {
    signals: Arc<Signals>,
    context: Option<Context>,
    content: TraceContent,
    active: Option<Active>,
    session_id: Option<Arc<str>>,
    user_id: Option<Arc<str>>,
}

impl Run {
    pub(crate) fn decision(&self, decision: Decision) {
        if let Some(context) = &self.context {
            record_decision(context, decision);
        }
    }

    pub(crate) fn operation(&self, kind: Kind, parent: Option<&Context>) -> Operation {
        self.operations(parent).start(kind)
    }

    pub(crate) fn operations(&self, parent: Option<&Context>) -> Operations {
        Operations {
            signals: self.signals.clone(),
            parent: parent.or(self.context.as_ref()).cloned(),
            content: self.content,
            session_id: self.session_id.clone(),
            user_id: self.user_id.clone(),
        }
    }

    pub(crate) fn attempt(&mut self) -> Operation {
        if let Some(active) = &mut self.active {
            active.attempts = active.attempts.saturating_add(1);
        }
        self.operation(Kind::Attempt, None)
    }

    pub(crate) fn input(&self, input: &[Content], instructions: &str) {
        let Some(span) = self.context.as_ref().map(TraceContextExt::span) else {
            return;
        };
        if !span.is_recording() || self.content == TraceContent::None {
            return;
        }
        let policy = &self.signals.capture;
        let mut remaining = TEXT_LIMIT;
        if policy.input_text {
            let mut text = String::new();
            for part in input {
                match part {
                    Content::Text(item)
                    | Content::Speech {
                        transcript: item, ..
                    } => {
                        append(&mut text, item, TEXT_LIMIT);
                    }
                    _ => {}
                }
            }
            if !text.is_empty() {
                remaining -= text.len();
                span.set_attribute(KeyValue::new("owlagent.input", text));
            }
        }
        if policy.agent_instructions {
            let instructions = truncate(instructions, remaining);
            if !instructions.is_empty() {
                span.set_attribute(KeyValue::new(
                    "owlagent.instructions",
                    instructions.to_owned(),
                ));
            }
        }
        if self.content == TraceContent::Full && policy.input_binary_bytes != 0 {
            let mut remaining = policy.input_binary_bytes;
            let mut native = Vec::new();
            for part in input {
                let (Content::Image { source, .. }
                | Content::Audio { source, .. }
                | Content::Video { source, .. }
                | Content::Document { source, .. }) = part
                else {
                    continue;
                };
                if let MediaSource::Bytes(BytesValue::Inline(bytes)) = source {
                    let len = bytes.len().min(remaining);
                    native.extend(bytes[..len].iter().map(|byte| i64::from(*byte)));
                    remaining -= len;
                    if remaining == 0 {
                        break;
                    }
                }
            }
            if !native.is_empty() {
                span.set_attribute(KeyValue::new(
                    "owlagent.input.binary",
                    opentelemetry::Value::Array(opentelemetry::Array::I64(native)),
                ));
            }
        }
    }

    pub(crate) fn finish(mut self, disposition: &RunDisposition, output: Option<&Value>) {
        let outcome = match disposition {
            RunDisposition::Completed => "completed",
            RunDisposition::Failed(_) => "failed",
            RunDisposition::Cancelled => "cancelled",
            RunDisposition::Suspended => "suspended",
        };
        if let Some(context) = self.context.take() {
            let span = context.span();
            if span.is_recording() {
                span.set_attribute(KeyValue::new("owlagent.outcome", outcome));
                if matches!(disposition, RunDisposition::Failed(_)) {
                    span.set_status(Status::error("failed"));
                }
                if matches!(disposition, RunDisposition::Completed)
                    && self.content != TraceContent::None
                    && let Some(output) = output
                {
                    let policy = &self.signals.capture;
                    if let Some(text) = output.as_str().filter(|_| policy.public_output_text) {
                        span.set_attribute(KeyValue::new(
                            "owlagent.output",
                            truncate(text, TEXT_LIMIT).to_owned(),
                        ));
                    } else {
                        scalar_fields(
                            &span,
                            "owlagent.output",
                            output,
                            &policy.public_output_fields,
                            TEXT_LIMIT,
                        );
                    }
                }
            }
            span.end();
        }
        if let Some((active, metrics)) = self.active.as_ref().zip(self.signals.metrics.as_ref()) {
            let labels = [KeyValue::new("outcome", outcome)];
            metrics
                .duration
                .record(active.start.elapsed().as_secs_f64(), &labels);
            metrics.attempts.record(active.attempts, &labels);
        }
    }
}

impl Drop for Run {
    fn drop(&mut self) {
        if let Some(context) = self.context.take() {
            context.span().end();
        }
    }
}

pub(crate) struct Operations {
    signals: Arc<Signals>,
    parent: Option<Context>,
    content: TraceContent,
    session_id: Option<Arc<str>>,
    user_id: Option<Arc<str>>,
}

#[derive(Clone, Copy)]
pub(crate) struct DispatchStart {
    wall: Option<SystemTime>,
    monotonic: Instant,
}

impl DispatchStart {
    pub(crate) fn elapsed(self) -> f64 {
        self.monotonic.elapsed().as_secs_f64()
    }
}

#[derive(Default)]
pub(crate) struct GenerationAttributes {
    pub(crate) requested: Option<String>,
    pub(crate) served: Option<String>,
    provider: Option<String>,
    pub(crate) usage: owlagent_core::Usage,
    pub(crate) skills: u32,
}

impl GenerationAttributes {
    pub(crate) fn new(requested: &str) -> Self {
        Self {
            requested: valid_session_id(requested).map(str::to_owned),
            ..Self::default()
        }
    }

    pub(crate) fn evidence(&mut self, evidence: &owlagent_model::GenerationEvidence) {
        self.provider = valid_session_id(&evidence.binding.route.origin.adapter).map(str::to_owned);
        self.served = evidence
            .served_id
            .as_deref()
            .and_then(valid_session_id)
            .map(str::to_owned);
        self.usage = evidence.usage.usage.counts;
    }
}

impl Operations {
    // A chat is a leaf. Capture the actual boundary without running a Host sampler
    // or processor between the final authorization check and provider dispatch.
    pub(crate) fn mark_dispatch(&self) -> DispatchStart {
        DispatchStart {
            wall: self.parent.as_ref().map(|_| SystemTime::now()),
            monotonic: Instant::now(),
        }
    }

    pub(crate) fn finish_dispatch(
        &self,
        start: DispatchStart,
        first_chunk: Option<f64>,
        generation: &GenerationAttributes,
    ) {
        let duration = start.elapsed();
        if let Some((wall, (parent, (tracer, _)))) = start
            .wall
            .zip(self.parent.as_ref().zip(self.signals.trace.as_ref()))
        {
            let end = SystemTime::now();
            let mut attributes =
                identity_attributes(self.session_id.as_deref(), self.user_id.as_deref());
            attributes.push(KeyValue::new("gen_ai.operation.name", "chat"));
            for (key, value) in [
                ("gen_ai.provider.name", &generation.provider),
                ("gen_ai.request.model", &generation.requested),
                ("gen_ai.response.model", &generation.served),
            ] {
                if let Some(value) = value {
                    attributes.push(KeyValue::new(key, value.clone()));
                }
            }
            for (key, value) in [
                ("gen_ai.usage.input_tokens", generation.usage.input_tokens),
                ("gen_ai.usage.output_tokens", generation.usage.output_tokens),
                (
                    "gen_ai.usage.cache_read.input_tokens",
                    generation.usage.cache_read_tokens,
                ),
                (
                    "gen_ai.usage.cache_creation.input_tokens",
                    generation.usage.cache_write_tokens,
                ),
                (
                    "gen_ai.usage.reasoning.output_tokens",
                    generation.usage.reasoning_tokens,
                ),
            ] {
                if let Some(value) = value.and_then(|value| i64::try_from(value).ok()) {
                    attributes.push(KeyValue::new(key, value));
                }
            }
            if self.content != TraceContent::None && generation.skills > 0 {
                attributes.push(KeyValue::new(
                    "owlagent.skills.available_count",
                    i64::from(generation.skills.min(256)),
                ));
            }
            if let Some(first_chunk) = first_chunk {
                attributes.push(KeyValue::new(
                    "gen_ai.response.time_to_first_chunk",
                    first_chunk,
                ));
            }
            tracer
                .build_with_context(
                    tracer
                        .span_builder(Kind::Chat.name())
                        .with_start_time(wall)
                        .with_attributes(attributes),
                    parent,
                )
                .end_with_timestamp(end);
        }
        if let Some(metrics) = &self.signals.metrics {
            metrics
                .operation
                .record(duration, &[KeyValue::new("kind", Kind::Chat.label())]);
        }
    }

    pub(crate) fn start(&self, kind: Kind) -> Operation {
        let context =
            self.signals
                .trace
                .as_ref()
                .zip(self.parent.as_ref())
                .map(|((tracer, _), parent)| {
                    let mut attributes =
                        identity_attributes(self.session_id.as_deref(), self.user_id.as_deref());
                    if matches!(kind, Kind::Tool) {
                        attributes.push(KeyValue::new("gen_ai.operation.name", "execute_tool"));
                    }
                    let builder = tracer.span_builder(kind.name()).with_attributes(attributes);
                    Context::new().with_span(tracer.build_with_context(builder, parent))
                });
        Operation {
            signals: self.signals.clone(),
            context,
            kind,
            start: self.signals.metrics.as_ref().map(|_| Instant::now()),
            content: self.content,
            session_id: self.session_id.clone(),
            user_id: self.user_id.clone(),
        }
    }
}

pub(crate) struct Operation {
    signals: Arc<Signals>,
    context: Option<Context>,
    kind: Kind,
    start: Option<Instant>,
    content: TraceContent,
    pub(crate) session_id: Option<Arc<str>>,
    pub(crate) user_id: Option<Arc<str>>,
}

impl Operation {
    pub(crate) fn context(&self) -> Option<&Context> {
        self.context.as_ref()
    }

    pub(crate) fn ceiling(&self) -> TraceContent {
        self.content
    }

    pub(crate) fn span_context(&self) -> Option<SpanContext> {
        let span = self.context()?.span();
        let context = span.span_context();
        context.is_valid().then(|| context.clone())
    }

    pub(crate) fn link(&self) -> Option<SpanContext> {
        self.span_context().as_ref().map(link_context)
    }

    pub(crate) fn tool(&self, name: &str, owner: &str, arguments: Option<&Value>) {
        let Some(span) = self.context().map(TraceContextExt::span) else {
            return;
        };
        if !span.is_recording() || self.content == TraceContent::None {
            return;
        }
        let policy = &self.signals.capture;
        if let Some(fields) = policy.tools.get(name) {
            span.set_attribute(KeyValue::new(
                "gen_ai.tool.name",
                truncate(name, TEXT_LIMIT).to_owned(),
            ));
            if let Some(owner) = valid_session_id(owner) {
                span.set_attribute(KeyValue::new("owlagent.capability.id", owner.to_owned()));
            }
            if self.content == TraceContent::Full
                && let Some(arguments) = arguments
            {
                scalar_fields(
                    &span,
                    "owlagent.tool.argument",
                    arguments,
                    fields,
                    policy.tool_argument_bytes,
                );
            }
        }
    }
    pub(crate) fn decision(&self, decision: Decision) {
        if let Some(context) = &self.context {
            record_decision(context, decision);
        }
    }
}

impl Drop for Operation {
    fn drop(&mut self) {
        if let Some(context) = self.context.take() {
            context.span().end();
        }
        if let Some((start, metrics)) = self.start.zip(self.signals.metrics.as_ref()) {
            metrics.operation.record(
                start.elapsed().as_secs_f64(),
                &[KeyValue::new("kind", self.kind.label())],
            );
        }
    }
}

#[derive(Clone, Copy)]
pub(crate) enum Decision {
    Allow,
    Ask,
    Deny,
    Approve,
}

#[cfg(any(feature = "browser", feature = "codeact"))]
pub(crate) fn record_inline_approval(context: Option<&Context>, approved: bool) {
    if let Some(context) = context {
        record_decision(
            context,
            if approved {
                Decision::Approve
            } else {
                Decision::Deny
            },
        );
    }
}

fn record_decision(context: &Context, decision: Decision) {
    let label = match decision {
        Decision::Allow => "allow",
        Decision::Ask => "ask",
        Decision::Deny => "deny",
        Decision::Approve => "approve",
    };
    context.span().add_event(
        "owlagent.approval.decision",
        vec![KeyValue::new("decision", label)],
    );
}

pub(crate) fn valid_session_id(value: &str) -> Option<&str> {
    (value.len() <= 256 && !value.trim().is_empty() && !value.chars().any(char::is_control))
        .then_some(value)
}

fn identity_attributes(session: Option<&str>, user: Option<&str>) -> Vec<KeyValue> {
    [("session.id", session), ("user.id", user)]
        .into_iter()
        .filter_map(|(key, value)| value.map(|id| KeyValue::new(key, id.to_owned())))
        .collect()
}

fn link_context(context: &SpanContext) -> SpanContext {
    // Only correlation IDs and sampling flags cross the async boundary. Vendor trace
    // state may contain data outside the harness attribute allowlist.
    SpanContext::new(
        context.trace_id(),
        context.span_id(),
        context.trace_flags(),
        context.is_remote(),
        TraceState::default(),
    )
}

fn truncate(text: &str, bytes: usize) -> &str {
    &text[..text.floor_char_boundary(bytes)]
}

fn append(output: &mut String, text: &str, max: usize) {
    output.push_str(truncate(text, max - output.len()));
}

fn scalar_fields(
    span: &SpanRef<'_>,
    prefix: &str,
    value: &Value,
    fields: &[String],
    mut budget: usize,
) {
    for field in fields {
        let Some(value) = value.get(field) else {
            continue;
        };
        let Some(remaining) = budget.checked_sub(field.len()) else {
            continue;
        };
        let text = match value {
            Value::String(text) => truncate(text, remaining).to_owned(),
            Value::Bool(_) | Value::Number(_) => value.to_string(),
            _ => continue,
        };
        if !text.is_empty() && text.len() <= remaining {
            budget = remaining - text.len();
            span.set_attribute(KeyValue::new(format!("{prefix}.{field}"), text));
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{
        cell::RefCell,
        sync::atomic::{AtomicUsize, Ordering},
    };

    use opentelemetry_sdk::{
        metrics::SdkMeterProvider,
        trace::{InMemorySpanExporter, SdkTracerProvider},
    };
    use owlagent_core::ObjectRef;

    use super::*;

    #[test]
    fn resolves_only_selected_host_signals_and_never_reads_disabled_content() {
        let observed = RefCell::new(Vec::new());
        let lookup = |key: &str| {
            observed.borrow_mut().push(key.to_owned());
            Some(
                match key {
                    "OWLAGENT_TRACE_LEVEL" => "verbose",
                    "OWLAGENT_TRACE_CONTENT" => "typo",
                    "OWLAGENT_METRICS" => "standard",
                    _ => panic!("unexpected variable"),
                }
                .to_owned(),
            )
        };
        let tc = Arc::new(AtomicUsize::new(0));
        let mc = Arc::new(AtomicUsize::new(0));
        let config = || {
            let t = tc.clone();
            let m = mc.clone();
            OtelConfig {
                read_env: true,
                tracer: Some(Box::new(move || {
                    t.fetch_add(1, Ordering::SeqCst);
                    BoxedTracer::new(Box::new(SdkTracerProvider::default().tracer(SCOPE)))
                })),
                meter: Some(Box::new(move || {
                    m.fetch_add(1, Ordering::SeqCst);
                    SdkMeterProvider::default().meter(SCOPE)
                })),
                ..OtelConfig::default()
            }
        };
        let both = config().resolve_with(lookup).unwrap();
        assert_eq!(both.trace.as_ref().unwrap().1, TraceContent::None);
        assert!(both.metrics.is_some());
        assert_eq!(
            *observed.borrow(),
            [
                "OWLAGENT_TRACE_LEVEL",
                "OWLAGENT_TRACE_CONTENT",
                "OWLAGENT_METRICS"
            ]
        );
        observed.borrow_mut().clear();
        let metrics_only = OtelConfig {
            trace_level: Some(TraceLevel::Off),
            ..config()
        }
        .resolve_with(lookup)
        .unwrap();
        assert!(metrics_only.trace.is_none());
        assert_eq!(*observed.borrow(), ["OWLAGENT_METRICS"]);
        observed.borrow_mut().clear();
        let trace_only = OtelConfig {
            trace_level: Some(TraceLevel::Verbose),
            trace_content: Some(TraceContent::None),
            metrics: Some(MetricsLevel::Off),
            ..config()
        }
        .resolve_with(lookup)
        .unwrap();
        assert_eq!(trace_only.trace.as_ref().unwrap().1, TraceContent::None);
        assert!(trace_only.metrics.is_none());
        assert!(observed.borrow().is_empty());
        assert!(
            OtelConfig {
                trace_level: Some(TraceLevel::Verbose),
                metrics: Some(MetricsLevel::Standard),
                ..OtelConfig::default()
            }
            .resolve_with(lookup)
            .is_none()
        );
        assert!(config().resolve_with(|_| Some("typo".into())).is_none());
        assert_eq!(tc.load(Ordering::SeqCst), 2);
        assert_eq!(mc.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn full_projects_only_native_inline_bytes_and_authorized_public_scalars() {
        let exporter = InMemorySpanExporter::default();
        let provider = SdkTracerProvider::builder()
            .with_simple_exporter(exporter.clone())
            .build();
        let signals = OtelConfig {
            trace_level: Some(TraceLevel::Verbose),
            trace_content: Some(TraceContent::Full),
            capture: CapturePolicy {
                input_text: true,
                input_binary_bytes: 3,
                public_output_fields: vec!["safe".into(), "nested".into()],
                ..CapturePolicy::default()
            },
            ..OtelConfig::default().with_tracer_provider(provider.clone())
        }
        .resolve()
        .unwrap();
        let run = signals.start(Binding::default(), None);
        run.input(
            &[
                Content::Object {
                    reference: ObjectRef {
                        catalog_id: "private-catalog".into(),
                        object_id: "private-object".into(),
                    },
                    media_type: Some("image/png".into()),
                    display_name: Some("private-object-name".into()),
                },
                Content::Document {
                    media_type: "application/pdf".into(),
                    source: MediaSource::Url("private-url".into()),
                    display_name: Some("private-name".into()),
                },
                Content::Document {
                    media_type: "application/pdf".into(),
                    source: MediaSource::Bytes(BytesValue::Inline(vec![42, 43, 44, 45].into())),
                    display_name: None,
                },
            ],
            "private-instructions",
        );
        run.finish(&RunDisposition::Completed, Some(&serde_json::json!({"safe":"allowed","secret":"private-output","nested":{"secret":"private-nested"}})));
        let spans = exporter.get_finished_spans().unwrap();
        assert!(spans[0].attributes.contains(&KeyValue::new(
            "owlagent.input.binary",
            opentelemetry::Value::Array(opentelemetry::Array::I64(vec![42, 43, 44]))
        )));
        assert!(
            spans[0]
                .attributes
                .contains(&KeyValue::new("owlagent.output.safe", "allowed"))
        );
        assert!(!format!("{spans:?}").contains("private-"));
    }
}
