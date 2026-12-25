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
}

#[derive(Default)]
pub(crate) enum Lineage {
    #[default]
    Root,
    Parent(Context),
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

    pub(crate) fn start(self: &Arc<Self>, binding: Binding) -> Run {
        let (context, level) =
            self.trace
                .as_ref()
                .map_or((None, TraceContent::None), |(tracer, content)| {
                    let mut builder = tracer.span_builder("harness.run");
                    let parent = match binding.lineage {
                        Lineage::Parent(parent) => parent,
                        Lineage::Async(Some(link)) if link.is_valid() => {
                            builder =
                                builder.with_links(vec![Link::with_context(link_context(&link))]);
                            Context::new()
                        }
                        Lineage::Root | Lineage::Async(_) => Context::new(),
                    };
                    let span = tracer.build_with_context(builder, &parent);
                    (
                        Some(Context::new().with_span(span)),
                        binding.ceiling.map_or(*content, |cap| cap.min(*content)),
                    )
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
            content: level,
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
}

impl Run {
    pub(crate) fn operation(&self, kind: Kind, parent: Option<&Context>) -> Operation {
        self.operations(parent).start(kind)
    }

    pub(crate) fn operations(&self, parent: Option<&Context>) -> Operations {
        Operations {
            signals: self.signals.clone(),
            parent: parent.or(self.context.as_ref()).cloned(),
            content: self.content,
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
}

#[derive(Clone, Copy)]
pub(crate) struct DispatchStart {
    wall: Option<SystemTime>,
    monotonic: Option<Instant>,
}

impl Operations {
    // A chat is a leaf. Capture the actual boundary without running a Host sampler
    // or processor between the final authorization check and provider dispatch.
    pub(crate) fn mark_dispatch(&self) -> DispatchStart {
        DispatchStart {
            wall: self.parent.as_ref().map(|_| SystemTime::now()),
            monotonic: self.signals.metrics.as_ref().map(|_| Instant::now()),
        }
    }

    pub(crate) fn finish_dispatch(&self, start: DispatchStart) {
        let duration = start.monotonic.map(|start| start.elapsed().as_secs_f64());
        if let Some((wall, (parent, (tracer, _)))) = start
            .wall
            .zip(self.parent.as_ref().zip(self.signals.trace.as_ref()))
        {
            let end = SystemTime::now();
            tracer
                .build_with_context(
                    tracer.span_builder(Kind::Chat.name()).with_start_time(wall),
                    parent,
                )
                .end_with_timestamp(end);
        }
        if let Some((duration, metrics)) = duration.zip(self.signals.metrics.as_ref()) {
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
                    Context::new().with_span(tracer.start_with_context(kind.name(), parent))
                });
        Operation {
            signals: self.signals.clone(),
            context,
            kind,
            start: self.signals.metrics.as_ref().map(|_| Instant::now()),
            content: self.content,
        }
    }
}

pub(crate) struct Operation {
    signals: Arc<Signals>,
    context: Option<Context>,
    kind: Kind,
    start: Option<Instant>,
    content: TraceContent,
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

    pub(crate) fn tool(&self, name: &str, arguments: Option<&Value>) {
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
        let run = signals.start(Binding::default());
        run.input(
            &[
                Content::Object(ObjectRef {
                    catalog_id: "private-catalog".into(),
                    object_id: "private-object".into(),
                }),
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
