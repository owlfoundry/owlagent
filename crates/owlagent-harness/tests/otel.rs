#![cfg(feature = "otel")]

use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

use opentelemetry::{
    Context, KeyValue, Value as Attribute,
    trace::{Span, TraceContextExt, Tracer, TracerProvider},
};
use opentelemetry_sdk::{
    error::{OTelSdkError, OTelSdkResult},
    metrics::{
        InMemoryMetricExporter, PeriodicReader, SdkMeterProvider,
        data::{AggregatedMetrics, Metric, MetricData},
    },
    trace::{InMemorySpanExporter, SdkTracerProvider, SpanData, SpanExporter},
};
use owlagent_core::BoxFuture;
use owlagent_core::{
    Content, ErrorKind, InputId, InputKey, InputSource, RequestUsage, SafeFailure, Usage,
    UsageUpdate, UsageUpdateMode,
};
use owlagent_harness::{
    AgentBuilder, RunInput,
    capability::{Binding, Capability, CapabilityId},
    checkpoint::BoundaryKind,
    composition::BuildError,
    otel::{CapturePolicy, MetricsLevel, OtelConfig, TraceContent, TraceLevel},
    run::{AgentContext, BindContext, RunDisposition},
    testing::{TestExecution, TestHost},
    tools::{Tool, ToolDeclaration},
};
use owlagent_model::{
    FinishReason, PartKind, PartValue, ProviderEvent, ReplayBytes,
    testing::{ScriptedModel, Step, StepBarrier},
};
use serde_json::{Value, json};

fn builder() -> AgentBuilder {
    AgentBuilder::new("otel-test").unpriced()
}

fn input(content: Vec<Content>) -> RunInput {
    RunInput {
        key: InputKey {
            source: InputSource::new("otel"),
            input_id: InputId::new("input"),
        },
        content,
    }
}

fn trace_config(provider: SdkTracerProvider) -> OtelConfig {
    let mut config = OtelConfig::default().with_tracer_provider(provider);
    config.trace_level = Some(TraceLevel::Verbose);
    config
}

fn tracer() -> (SdkTracerProvider, InMemorySpanExporter) {
    let exporter = InMemorySpanExporter::default();
    let provider = SdkTracerProvider::builder()
        .with_simple_exporter(exporter.clone())
        .build();
    (provider, exporter)
}

fn end(reason: FinishReason) -> Step {
    Step::Emit(ProviderEvent::Finished {
        reason,
        safe_detail: None,
    })
}

fn text(text: &str) -> Vec<Step> {
    vec![
        Step::Emit(ProviderEvent::PartStart {
            id: 1,
            kind: PartKind::Text,
        }),
        Step::Emit(ProviderEvent::PartEnd {
            id: 1,
            value: Some(PartValue::Text(text.into())),
        }),
        end(FinishReason::Stop),
    ]
}

fn model(turns: impl IntoIterator<Item = Vec<Step>>) -> Arc<ScriptedModel> {
    Arc::new(ScriptedModel::from_steps(turns))
}

fn fault() -> SafeFailure {
    SafeFailure::new(
        ErrorKind::CapabilityOrLifecycle,
        "secret_error_code",
        "secret_error_message",
    )
}

struct FailureHook {
    id: CapabilityId,
    bind: bool,
}

impl Capability for FailureHook {
    fn id(&self) -> &CapabilityId {
        &self.id
    }

    fn bind(self: std::sync::Arc<Self>, _: BindContext<'_>) -> Result<Binding, SafeFailure> {
        if self.bind {
            return Err(fault());
        }
        Ok(Binding::default().with_hooks(self))
    }
}
impl owlagent_harness::capability::BoundCapability for FailureHook {
    fn on_run_exit<'a>(
        &'a self,
        _: AgentContext<'a>,
        _: &'a RunDisposition,
    ) -> BoxFuture<'a, Result<(), SafeFailure>> {
        Box::pin(async { Err(fault()) })
    }
}

#[test]
fn duplicate_configuration_is_rejected() {
    assert!(matches!(
        builder()
            .otel(OtelConfig::default())
            .otel(OtelConfig::default())
            .build(),
        Err(BuildError::OtelRegistrations(2))
    ));
}

fn span_named<'a>(spans: &'a [SpanData], name: &str) -> &'a SpanData {
    spans
        .iter()
        .find(|span| span.name == name)
        .unwrap_or_else(|| panic!("missing {name}"))
}

fn attr<'a>(span: &'a SpanData, key: &str) -> Option<&'a Attribute> {
    span.attributes
        .iter()
        .find(|attribute| attribute.key.as_str() == key)
        .map(|attribute| &attribute.value)
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "compare the same run script and span topology across all levels"
)]
async fn projection_levels_bound_fresh_text_and_exclude_private_sources() {
    let first = "é".repeat(4094);
    let accepted = format!("public-output-{}", "🦉".repeat(2100));
    for level in [
        TraceContent::None,
        TraceContent::Standard,
        TraceContent::Full,
    ] {
        let (provider, exporter) = tracer();
        let mut config = trace_config(provider.clone());
        config.trace_content = Some(level);
        config.capture = CapturePolicy {
            input_text: true,
            agent_instructions: true,
            public_output_text: true,
            tools: [("tool/native/safe_tool".into(), vec!["safe".into()])].into(),
            tool_argument_bytes: 32,
            input_binary_bytes: 3,
            ..CapturePolicy::default()
        };
        let tool = Tool::raw_standalone(
            ToolDeclaration::new("safe_tool", json!({"type":"object"})),
            Ok::<Value, SafeFailure>,
            None,
            |_, _| Box::pin(async { Err::<(), _>(fault()) }),
            |()| Ok(vec![]),
        );
        let agent = builder()
            .instructions("approved-prompt")
            .tool(tool)
            .otel(config)
            .build()
            .unwrap();
        let script = vec![
            Step::Emit(ProviderEvent::PartStart {
                id: 1,
                kind: PartKind::PrivateReasoning,
            }),
            Step::Emit(ProviderEvent::PartEnd {
                id: 1,
                value: Some(PartValue::Private(ReplayBytes::new(
                    "private-replay".into(),
                ))),
            }),
            Step::Emit(ProviderEvent::PartStart {
                id: 2,
                kind: PartKind::FunctionCall {
                    name: "safe_tool".into(),
                    provider_call_id: None,
                },
            }),
            Step::Emit(ProviderEvent::PartEnd {
                id: 2,
                value: Some(PartValue::Arguments(
                    json!({"safe":"permitted-argument", "secret":"secret-argument"}).to_string(),
                )),
            }),
            end(FinishReason::ToolRequest),
        ];
        let host = TestHost::new(model([script, text(&accepted)]))
            .with_execution(Arc::new(TestExecution::default()), false);
        let mut parent = provider.tracer("test-host").start("host");
        let parent_id = parent.span_context().span_id();
        let parent_context = Context::new().with_remote_span_context(parent.span_context().clone());
        let run = agent
            .run(input(vec![
                Content::Text(first.clone()),
                Content::Text("🦉excluded-tail".into()),
            ]))
            .host(host.bindings().0.with_otel_parent(parent_context))
            .await
            .unwrap();
        assert_eq!(run.outcome.disposition(), &RunDisposition::Completed);
        parent.end();
        let spans = exporter.get_finished_spans().unwrap();
        let root = span_named(&spans, "harness.run");
        let attempt = span_named(&spans, "agent.attempt");
        let chat = span_named(&spans, "gen_ai.chat");
        let tool = span_named(&spans, "execute_tool");
        assert_eq!(root.parent_span_id, parent_id);
        assert_eq!(
            span_named(&spans, "harness.prepare").parent_span_id,
            root.span_context.span_id()
        );
        assert_eq!(attempt.parent_span_id, root.span_context.span_id());
        assert_eq!(chat.parent_span_id, attempt.span_context.span_id());
        assert_eq!(tool.parent_span_id, root.span_context.span_id());
        assert!(attempt.end_time <= tool.start_time);
        assert!(tool.end_time <= root.end_time);
        let visible = level != TraceContent::None;
        assert_eq!(
            attr(root, "owlagent.input"),
            visible
                .then(|| Attribute::from(format!("{first}🦉")))
                .as_ref()
        );
        assert!(
            attr(root, "owlagent.instructions").is_none(),
            "fresh input used its cumulative budget"
        );
        assert_eq!(attr(tool, "gen_ai.tool.name").is_some(), visible);
        assert_eq!(
            attr(root, "owlagent.output"),
            visible
                .then(|| Attribute::from(accepted[..accepted.floor_char_boundary(8192)].to_owned()))
                .as_ref()
        );
        assert_eq!(
            attr(tool, "owlagent.tool.argument.safe"),
            (level == TraceContent::Full)
                .then(|| Attribute::from("permitted-argument"))
                .as_ref()
        );
        let evidence = format!("{spans:?}");
        for secret in [
            "private-replay",
            "secret-argument",
            "secret_error_code",
            "secret_error_message",
            "excluded-tail",
        ] {
            assert!(!evidence.contains(secret));
        }
    }
}

struct Metrics {
    provider: SdkMeterProvider,
    exporter: InMemoryMetricExporter,
}

impl Metrics {
    fn new() -> Self {
        let exporter = InMemoryMetricExporter::default();
        let reader = PeriodicReader::builder(exporter.clone()).build();
        Self {
            provider: SdkMeterProvider::builder().with_reader(reader).build(),
            exporter,
        }
    }

    fn config(&self) -> OtelConfig {
        let mut config = OtelConfig::default().with_meter_provider(self.provider.clone());
        config.metrics = Some(MetricsLevel::Standard);
        config
    }

    fn read(&self, check: impl Fn(&Metric)) {
        self.exporter.reset();
        self.provider.force_flush().unwrap();
        let results = self.exporter.get_finished_metrics().unwrap();
        for scope in results.last().unwrap().scope_metrics() {
            assert_eq!(scope.scope().name(), "owlagent-harness");
            for metric in scope.metrics() {
                check(metric);
            }
        }
    }

    fn active(&self, expected: i64) {
        let seen = std::cell::Cell::new(false);
        self.read(|metric| {
            if metric.name() != "owlagent.harness.run.active" {
                return;
            }
            seen.set(true);
            assert_eq!(metric.unit(), "{run}");
            let AggregatedMetrics::I64(MetricData::Sum(sum)) = metric.data() else {
                panic!("i64 up/down sum")
            };
            assert!(!sum.is_monotonic());
            let point = sum.data_points().next().unwrap();
            assert_eq!(point.attributes().count(), 0);
            assert_eq!(point.value(), expected);
        });
        assert!(seen.get());
    }
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "three run outcomes share the same cumulative metric instruments"
)]
async fn metrics_only_observes_final_classification_and_balances_cancelled_runs() {
    let metrics = Metrics::new();
    let (mut barrier, waiter) = StepBarrier::pair();
    let agent = builder().otel(metrics.config()).build().unwrap();
    let host = TestHost::new(model([vec![Step::Pause(waiter)]]));
    let (bindings, cancel) = host.bindings();
    let run = agent
        .run(input(vec![Content::Text("request".into())]))
        .host(bindings);
    let (cancelled, ()) = tokio::join!(run, async {
        tokio::time::timeout(std::time::Duration::from_secs(5), barrier.arrived())
            .await
            .expect("model started")
            .unwrap();
        metrics.active(1);
        cancel.cancel();
    });
    assert_eq!(
        cancelled.unwrap().outcome.disposition(),
        &RunDisposition::Cancelled
    );
    metrics.active(0);

    for (id, bind, steps) in [
        ("bind-fault", true, vec![]),
        (
            "cleanup-fault",
            false,
            vec![text("accepted-before-cleanup")],
        ),
    ] {
        let agent = builder()
            .otel(metrics.config())
            .capability_arc(Arc::new(FailureHook {
                id: CapabilityId::new(id),
                bind,
            }))
            .build()
            .unwrap();
        let host = TestHost::new(model(steps));
        let failed = agent
            .run(input(vec![Content::Text("request".into())]))
            .host(host.bindings().0)
            .await
            .unwrap();
        assert!(
            matches!(failed.outcome.disposition(), RunDisposition::Failed(_)),
            "{id}"
        );
        if bind {
            assert_eq!(host.evidence().admissions.len(), 0);
        } else {
            assert!(failed.public_view.is_none());
        }
    }
    metrics.active(0);
    let attempts = std::cell::RefCell::new(Vec::new());
    let durations = std::cell::RefCell::new(Vec::new());
    let ops = std::cell::RefCell::new(Vec::new());
    metrics.read(|metric| match metric.name() {
        "owlagent.harness.run.model_attempts" => {
            assert_eq!(metric.unit(), "{attempt}");
            let AggregatedMetrics::U64(MetricData::Histogram(data)) = metric.data() else {
                panic!("u64 histogram")
            };
            attempts
                .borrow_mut()
                .extend(data.data_points().map(|point| {
                    (
                        label(point.attributes(), "outcome"),
                        point.count(),
                        point.sum(),
                    )
                }));
        }
        "owlagent.harness.run.duration" => {
            assert_eq!(metric.unit(), "s");
            let AggregatedMetrics::F64(MetricData::Histogram(data)) = metric.data() else {
                panic!("f64 histogram")
            };
            durations.borrow_mut().extend(
                data.data_points()
                    .map(|point| (label(point.attributes(), "outcome"), point.count())),
            );
        }
        "owlagent.harness.operation.duration" => {
            assert_eq!(metric.unit(), "s");
            let AggregatedMetrics::F64(MetricData::Histogram(data)) = metric.data() else {
                panic!("f64 histogram")
            };
            ops.borrow_mut().extend(
                data.data_points()
                    .map(|point| (label(point.attributes(), "kind"), point.count())),
            );
        }
        "owlagent.harness.run.active" => (),
        other => panic!("unexpected metric {other}"),
    });
    attempts.borrow_mut().sort();
    assert_eq!(
        attempts.into_inner(),
        [("cancelled".into(), 1, 1), ("failed".into(), 2, 1)]
    );
    durations.borrow_mut().sort();
    assert_eq!(
        durations.into_inner(),
        [("cancelled".into(), 1), ("failed".into(), 2)]
    );
    ops.borrow_mut().sort();
    assert_eq!(
        ops.into_inner(),
        [
            ("model_attempt".into(), 2),
            ("preparation".into(), 3),
            ("provider_request".into(), 2)
        ]
    );
}

fn label<'a>(mut labels: impl Iterator<Item = &'a KeyValue>, key: &str) -> String {
    let label = labels.next().unwrap();
    assert_eq!(label.key.as_str(), key);
    assert!(labels.next().is_none());
    label.value.as_str().into_owned()
}

#[derive(Debug, Clone, Default)]
struct FailingExporter(Arc<AtomicUsize>);

impl SpanExporter for FailingExporter {
    fn export(&self, batch: Vec<SpanData>) -> impl Future<Output = OTelSdkResult> + Send {
        self.0.fetch_add(batch.len(), Ordering::SeqCst);
        std::future::ready(Err(OTelSdkError::InternalFailure(
            "fixture export failed".into(),
        )))
    }
}

#[tokio::test]
async fn exporter_errors_leave_admission_accounting_and_publication_unchanged() {
    let failing = FailingExporter::default();
    let provider = SdkTracerProvider::builder()
        .with_simple_exporter(failing.clone())
        .build();
    let mut observed = Vec::new();
    for config in [OtelConfig::default(), trace_config(provider.clone())] {
        let agent = builder().otel(config).build().unwrap();
        let mut steps = text("done");
        steps.insert(
            0,
            Step::Emit(ProviderEvent::Usage(UsageUpdate {
                position: 1,
                mode: UsageUpdateMode::Cumulative,
                usage: RequestUsage {
                    counts: Usage {
                        input_tokens: Some(12),
                        output_tokens: Some(7),
                        ..Usage::default()
                    },
                    issues: vec![],
                },
            })),
        );
        let host = TestHost::new(model([steps]));
        let run = agent
            .run(input(vec![Content::Text("request".into())]))
            .host(host.checkpoint_bindings().0)
            .await
            .unwrap();
        let cut = host.checkpoints().head(&run.public_history.scope).unwrap();
        assert_eq!(cut.kind(), BoundaryKind::Terminal);
        let evidence = host.evidence();
        assert_eq!(evidence.admissions.len(), 1);
        assert_ne!(evidence.offers, []);
        assert!(run.pending_usage.acknowledged_through > 0);
        observed.push((
            run.outcome.disposition().clone(),
            run.outcome.cleanup_issues().to_vec(),
            run.public_view,
            run.usage,
            run.usage_snapshot.scope.sequence,
            run.pending_usage.acknowledged_through,
            evidence
                .admissions
                .iter()
                .map(|request| (request.reason, request.requested_model_id.clone()))
                .collect::<Vec<_>>(),
            evidence
                .offers
                .iter()
                .map(|ack| (ack.after_sequence, ack.scope.sequence))
                .collect::<Vec<_>>(),
            cut.state().history.messages.clone(),
        ));
    }
    assert!(failing.0.load(Ordering::SeqCst) >= 4);
    // Correlation identifiers are minted independently by each script; compare their semantic
    // publication, not the random identities within canonical response messages.
    let (a, b) = (&observed[0], &observed[1]);
    assert_eq!(
        (&a.0, &a.1, &a.2, &a.3, a.4, a.5, &a.6, &a.7),
        (&b.0, &b.1, &b.2, &b.3, b.4, b.5, &b.6, &b.7)
    );
    assert_eq!(a.8.len(), b.8.len());
    assert_eq!(a.0, RunDisposition::Completed);
}

#[tokio::test]
async fn lazy_poll_and_synchronous_bind_failure_keep_explicit_parent() {
    let (provider, exporter) = tracer();
    let agent = builder()
        .otel(trace_config(provider.clone()))
        .capability_arc(Arc::new(FailureHook {
            id: CapabilityId::new("bind-fault"),
            bind: true,
        }))
        .build()
        .unwrap();
    let host = TestHost::new(model([]));
    let parent = provider.tracer("test-host").start("host");
    let parent_id = parent.span_context().span_id();
    let binding = || {
        host.bindings().0.with_otel_parent(
            Context::new().with_remote_span_context(parent.span_context().clone()),
        )
    };
    drop(
        agent
            .run(input(vec![Content::Text("request".into())]))
            .host(binding())
            .stream(),
    );
    assert_eq!(exporter.get_finished_spans().unwrap().len(), 0);
    let run = agent
        .run(input(vec![Content::Text("request".into())]))
        .host(binding())
        .await
        .unwrap();
    assert!(matches!(
        run.outcome.disposition(),
        RunDisposition::Failed(_)
    ));
    let spans = exporter.get_finished_spans().unwrap();
    assert_eq!(spans.len(), 2);
    let root = span_named(&spans, "harness.run");
    assert_eq!(root.parent_span_id, parent_id);
    assert_eq!(
        attr(root, "owlagent.outcome"),
        Some(&Attribute::from("failed"))
    );
    assert!(!format!("{spans:?}").contains("secret_error"));
}

#[tokio::test]
async fn tracing_reports_provider_first_chunk_and_final_usage() {
    for (reasoning, output) in [
        (None, 5),
        (Some(0), 5),
        (Some(3), 5),
        (Some(u64::MAX), u64::MAX),
    ] {
        let (provider, exporter) = tracer();
        let agent = builder()
            .otel(trace_config(provider.clone()))
            .build()
            .unwrap();
        let mut script = text("done");
        script.insert(
            0,
            Step::Emit(ProviderEvent::Usage(UsageUpdate {
                position: 1,
                mode: UsageUpdateMode::Cumulative,
                usage: RequestUsage {
                    counts: Usage {
                        reasoning_tokens: reasoning,
                        input_tokens: Some(20),
                        output_tokens: Some(output),
                        cache_read_tokens: Some(7),
                        cache_write_tokens: Some(0),
                        ..Default::default()
                    },
                    ..Default::default()
                },
            })),
        );
        let host = TestHost::new(model([script]));
        let run = agent
            .run(input(vec![Content::Text("request".into())]))
            .host(
                host.bindings()
                    .0
                    .with_otel_session_id("host-trace-session")
                    .with_otel_user_id("trusted-user")
                    .with_otel_root_attributes(
                        [
                            ("user.id", "forged"),
                            ("session.id", "forged"),
                            ("owlagent.spoof", "forged"),
                            ("langfuse.spoof", "forged"),
                            ("gen_ai.operation.name", "forged"),
                            ("site.workflow", "approved"),
                        ]
                        .into_iter()
                        .map(|(k, v)| (k.to_owned(), v.to_owned()))
                        .collect(),
                    ),
            )
            .await
            .unwrap();
        assert_eq!(run.outcome.disposition(), &RunDisposition::Completed);
        let spans = exporter.get_finished_spans().unwrap();
        let chat = span_named(&spans, "gen_ai.chat");
        for (name, value) in [
            ("session.id", Attribute::from("host-trace-session")),
            ("user.id", Attribute::from("trusted-user")),
            ("gen_ai.operation.name", Attribute::from("chat")),
            ("gen_ai.request.model", Attribute::from("test-model")),
            ("gen_ai.response.model", Attribute::from("test-model")),
            ("gen_ai.provider.name", Attribute::from("testing")),
            ("gen_ai.usage.input_tokens", Attribute::I64(20)),
            ("gen_ai.usage.cache_read.input_tokens", Attribute::I64(7)),
            (
                "gen_ai.usage.cache_creation.input_tokens",
                Attribute::I64(0),
            ),
        ] {
            assert_eq!(attr(chat, name), Some(&value), "attribute {name}");
        }
        assert_eq!(
            attr(chat, "gen_ai.usage.output_tokens").cloned(),
            i64::try_from(output).ok().map(Attribute::from)
        );
        let root = span_named(&spans, "harness.run");
        assert_eq!(
            attr(root, "site.workflow"),
            Some(&Attribute::from("approved"))
        );
        assert_eq!(
            attr(root, "user.id"),
            Some(&Attribute::from("trusted-user"))
        );
        assert!(!format!("{spans:?}").contains("forged"));
        assert_eq!(attr(chat, "owlagent.skills.available_count"), None);
        assert!(
            matches!(attr(chat, "gen_ai.response.time_to_first_chunk"), Some(Attribute::F64(time)) if *time >= 0.0)
        );
        assert_eq!(
            attr(chat, "gen_ai.usage.reasoning.output_tokens").cloned(),
            reasoning
                .and_then(|n| i64::try_from(n).ok())
                .map(Attribute::from)
        );
    }
}

#[tokio::test]
async fn refused_admission_has_an_attempt_but_no_dispatched_chat() {
    let (provider, exporter) = tracer();
    let agent = builder()
        .otel(trace_config(provider.clone()))
        .build()
        .unwrap();
    let model = model([text("not reached")]);
    let host = TestHost::new(model.clone());
    host.reject_admission(true);
    let run = agent
        .run(input(vec![Content::Text("request".into())]))
        .host(host.bindings().0)
        .await
        .unwrap();
    assert!(matches!(
        run.outcome.disposition(),
        RunDisposition::Failed(_)
    ));
    assert!(model.received().is_empty());
    let spans = exporter.get_finished_spans().unwrap();
    assert!(spans.iter().any(|span| span.name == "agent.attempt"));
    assert!(spans.iter().all(|span| span.name != "gen_ai.chat"));
}
