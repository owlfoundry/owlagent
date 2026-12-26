//! End-to-end compositions against the public facade, with bounded local fixtures.

#[path = "full_host/connectors.rs"]
mod connectors;

use std::{
    collections::{BTreeMap, HashMap},
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::SystemTime,
};

use bytes::Bytes;
use futures_util::StreamExt;
use owlagent::{
    core::{
        BytesValue, CallDisposition, CanonicalHistory, Content, InputId, InputKey, InputSource,
        MediaSource, Message, ModelCostQuote, PricingProvenance, RequestPart, RequestUsage,
        SafeFailure, ToolReturnPart, Usage, UsageUpdate, UsageUpdateMode,
    },
    harness::{
        Agent, HarnessBuilder, HarnessRunEvent, RunInput,
        capability::{
            MemoryAccess, ObjectStoreCapability,
            file_memory::{FileMemoryCapability, FileMemoryMount, FileMemoryMounts},
            media::{ContentFilter, MediaProjection},
        },
        checkpoint::{BoundaryKind, CheckpointCompatibility},
        composition::ModelCostPolicy,
        environment::{
            EnvironmentBinding, EnvironmentMount, EnvironmentSource, MountCatalog,
            direct_local::DirectLocal,
        },
        otel::{
            OtelConfig, TraceLevel,
            api::{
                Context, InstrumentationScope,
                trace::{SpanBuilder, Tracer, TracerProvider, noop::NoopSpan},
            },
        },
        run::{EgressPolicy, ModelBinding, RunBindings, RunDisposition, RunOverrides},
        subagents::{ChildEdge, InlineHost, InlineInvocation, ParentCall},
        testing::{ExecutionEvent, TestExecution, TestHost},
        tools::{ObjectExport, ObjectRefTools},
    },
    model::{
        CancellationToken, FinishReason, ModelFuture, PartKind, PartValue, ProviderEvent, Support,
        testing::{ScriptedModel, Step, fixture_profile},
    },
    prices,
    storage::{
        memory::file::{
            ExpectedFile, FileDependencies, FileMemoryStore, FileMutation, FileMutationOutcome,
            MutationOrigin,
        },
        object::{ObjectLimits, ObjectRetention, ObjectStore, ObjectStoreConfig, ObjectUri},
        reference::{InMemoryFileStore, InMemoryObjectStore},
    },
    stream_protocol::{
        AguiEventProcessor, HarnessAguiStreamObserver,
        correlation::CallAssociation,
        display::{
            ContentAvailability, DisplayFold, DisplayIdentity, FrameCorrelation, FramePosition,
            ItemKind, ItemStatus, ResumeExpected,
        },
        wire::{Event, Timestamp},
    },
};
use serde_json::{Value, json};

const PAYLOAD: &[u8] = b"local owl asset";
const FINAL: &str = "Private answer for full host";
const DISPLAY_FINAL: &str = "Published answer for full host";

fn input() -> RunInput {
    RunInput {
        key: InputKey {
            source: InputSource::new("facade"),
            input_id: InputId::new("prompt"),
        },
        content: vec![Content::Text("Run the fixture".into())],
    }
}

fn tool_turn(name: &str, arguments: &Value) -> Vec<Step> {
    [
        ProviderEvent::PartStart {
            id: 0,
            kind: PartKind::FunctionCall {
                name: name.into(),
                provider_call_id: Some(name.into()),
            },
        },
        ProviderEvent::PartEnd {
            id: 0,
            value: Some(PartValue::Arguments(arguments.to_string())),
        },
        ProviderEvent::Finished {
            reason: FinishReason::ToolRequest,
            safe_detail: None,
        },
    ]
    .into_iter()
    .map(Step::Emit)
    .collect()
}

fn text_turn(text: &str) -> Vec<Step> {
    [
        ProviderEvent::PartStart {
            id: 0,
            kind: PartKind::Text,
        },
        ProviderEvent::PartDelta {
            id: 0,
            delta: owlagent::model::PartDelta::Text(text.into()),
        },
        ProviderEvent::PartEnd { id: 0, value: None },
        ProviderEvent::Finished {
            reason: FinishReason::Stop,
            safe_detail: None,
        },
    ]
    .into_iter()
    .map(Step::Emit)
    .collect()
}

fn metered(mut turn: Vec<Step>) -> Vec<Step> {
    turn.insert(
        turn.len() - 1,
        Step::Emit(ProviderEvent::Usage(UsageUpdate {
            position: 1,
            mode: UsageUpdateMode::Cumulative,
            usage: RequestUsage {
                counts: Usage {
                    input_tokens: Some(200),
                    output_tokens: Some(25),
                    cache_read_tokens: Some(0),
                    cache_write_tokens: Some(0),
                    ..Usage::default()
                },
                issues: vec![],
            },
        })),
    );
    turn
}

fn replies(history: &CanonicalHistory) -> impl Iterator<Item = &ToolReturnPart> {
    history
        .messages
        .iter()
        .filter_map(|message| match message {
            Message::Request(request) => Some(request.parts.iter()),
            Message::Response(_) => None,
        })
        .flatten()
        .filter_map(|part| match part {
            RequestPart::ToolReturn(reply) => Some(reply),
            _ => None,
        })
}

fn execution_host(model: Arc<ScriptedModel>) -> (TestHost, Arc<TestExecution>) {
    let execution = Arc::new(TestExecution::default());
    (
        TestHost::new(model).with_execution(execution.clone(), false),
        execution,
    )
}

fn local_mount(directory: &tempfile::TempDir) -> MountCatalog {
    let root = directory.path().to_str().unwrap();
    let source = Arc::new(DirectLocal::new(root, root, None).unwrap());
    let descriptor = source.descriptor();
    MountCatalog::new(
        [EnvironmentMount {
            alias: "work".into(),
            working_directory: None,
            ceiling: descriptor.actions,
            binding: EnvironmentBinding {
                target: descriptor.target,
                configuration_revision: "local-v1".into(),
                authority_revision: "local-grant".into(),
                authority: Arc::new(|_| true),
            },
            source,
        }],
        Some("work"),
    )
    .unwrap()
}

fn object_export(store: Arc<dyn ObjectStore>) -> ObjectExport {
    let entries = Arc::new(Mutex::new(HashMap::new()));
    let published = entries.clone();
    ObjectExport {
        store,
        max_dispatch_bytes: 4096,
        rules: ObjectRefTools::default(),
        resolve: Arc::new(move |uri| entries.lock().unwrap().get(uri).cloned()),
        authorize: Arc::new(|_, _, _| true),
        publish: Some(Arc::new(move |uri, reference| {
            published
                .lock()
                .unwrap()
                .entry(uri.clone())
                .or_insert_with(|| reference.clone())
                == reference
        })),
    }
}

async fn file_memory() -> FileMemoryMounts {
    let store = Arc::new(InMemoryFileStore::default());
    let result = store
        .mutate(
            MutationOrigin {
                conversation: "fixture",
                operation: "seed",
            },
            &FileDependencies::new(),
            FileMutation::Write {
                path: "owl.md".into(),
                expected: ExpectedFile::Absent,
                text: "remembered owl fact".into(),
            },
        )
        .await
        .unwrap();
    assert!(matches!(result, FileMutationOutcome::Applied { .. }));
    FileMemoryMounts(vec![FileMemoryMount {
        name: "notes".into(),
        cursor_key: "notes-v1".into(),
        access: MemoryAccess::ReadOnly,
        always_load: vec!["owl.md".into()],
        store,
    }])
}

const CHILD_AUTHORITY: &str = "full-host:reader";

struct ChildHost {
    model: Arc<ScriptedModel>,
    claims: AtomicUsize,
}

impl InlineHost for ChildHost {
    fn principal(&self, _: &ParentCall, edge: &ChildEdge) -> Result<String, SafeFailure> {
        assert_eq!(edge.name, "reader");
        assert_eq!(edge.authority, CHILD_AUTHORITY);
        Ok("child-reader".into())
    }

    fn claim(&self, invocation: &InlineInvocation) -> ModelFuture<'_, Result<(), SafeFailure>> {
        assert_eq!(invocation.child.principal, "child-reader");
        self.claims.fetch_add(1, Ordering::Relaxed);
        Box::pin(async { Ok(()) })
    }

    fn bind(&self, invocation: &InlineInvocation) -> Result<RunBindings<'static>, SafeFailure> {
        Ok(RunBindings::new(
            invocation.child.clone(),
            ModelBinding::new(self.model.clone(), EgressPolicy::LocalOnly),
            Arc::new(|_, _| true),
            CancellationToken::new(),
        )
        .with_dependencies(()))
    }
}

#[derive(Clone, Default)]
struct CountingTracer(Arc<Mutex<BTreeMap<String, usize>>>);

impl TracerProvider for CountingTracer {
    type Tracer = Self;
    fn tracer_with_scope(&self, _: InstrumentationScope) -> Self::Tracer {
        self.clone()
    }
}

impl Tracer for CountingTracer {
    type Span = NoopSpan;
    fn build_with_context(&self, builder: SpanBuilder, _: &Context) -> Self::Span {
        *self
            .0
            .lock()
            .unwrap()
            .entry(builder.name.into_owned())
            .or_default() += 1;
        NoopSpan::DEFAULT
    }
}

struct Audience;

impl AguiEventProcessor for Audience {
    fn delta(&self, _: &Event, delta: &str) -> Result<String, String> {
        Ok(delta.replace(FINAL, DISPLAY_FINAL))
    }
}

fn check_display_resume(identity: &DisplayIdentity, frames: &[Event], calls: &[CallAssociation]) {
    let journal: Vec<_> = frames
        .iter()
        .map(|frame| {
            let call = match frame {
                Event::ToolCallStart { tool_call_id, .. } => Some(
                    calls
                        .iter()
                        .find(|entry| entry.tool_call_id == *tool_call_id)
                        .unwrap()
                        .clone(),
                ),
                _ => None,
            };
            FrameCorrelation {
                call,
                ..FrameCorrelation::default()
            }
        })
        .collect();
    let split = frames.iter().position(|event| matches!(event, Event::ToolCallStart { tool_call_name, .. } if tool_call_name == "asset_ref")).unwrap() + 1;
    let apply = |fold: &mut DisplayFold, range: std::ops::Range<usize>| {
        for index in range {
            fold.apply(
                FramePosition::Durable(u64::try_from(index + 1).unwrap()),
                frames[index].clone(),
                &journal[index],
            )
            .unwrap();
        }
    };
    let mut continuous = DisplayFold::new(identity.clone());
    apply(&mut continuous, 0..frames.len());
    let mut prefix = DisplayFold::new(identity.clone());
    apply(&mut prefix, 0..split);
    assert!(
        prefix
            .items()
            .iter()
            .any(|item| item.id.kind == ItemKind::ToolCall
                && item.status == ItemStatus::InProgress)
    );
    let snapshot =
        serde_json::from_slice(&serde_json::to_vec(&prefix.snapshot()).unwrap()).unwrap();
    let mut resumed = DisplayFold::new(identity.clone());
    resumed
        .resume(
            snapshot,
            ResumeExpected {
                identity,
                watermark: Some(u64::try_from(split).unwrap()),
                watermark_frame: Some((&frames[split - 1], &journal[split - 1])),
                now: Timestamp::try_from(0).unwrap(),
                content: &|_| ContentAvailability::Unavailable,
            },
        )
        .unwrap();
    apply(&mut resumed, split..frames.len());
    assert_eq!(
        resumed.items(),
        continuous.items(),
        "includes stable IDs, ordinals, statuses and content"
    );
    assert_eq!(resumed.snapshot(), continuous.snapshot());
    let display = serde_json::to_string(resumed.items()).unwrap();
    assert!(display.contains(DISPLAY_FINAL));
    assert!(!display.contains(FINAL));
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "exercise one full fixture from Host binding through durable display"
)]
async fn full_host_streams_assets_memory_and_inline_delegation_into_a_resumable_display() {
    let root = tempfile::tempdir().unwrap();
    std::fs::write(root.path().join("payload"), PAYLOAD).unwrap();
    let store = Arc::new(
        InMemoryObjectStore::new(ObjectStoreConfig {
            scope: "full-host-assets".into(),
            catalog_id: "asset-catalog".into(),
            authorize: Arc::new(|_, _, _| true),
            clock: Arc::new(SystemTime::now),
            limits: ObjectLimits::default(),
        })
        .unwrap(),
    );
    let export = object_export(store.clone());
    let objects = Arc::new(ObjectStoreCapability::default());
    let memory = Arc::new(FileMemoryCapability::default());
    let child: Agent<(), String> = HarnessBuilder::new("reader")
        .cost_policy(ModelCostPolicy::Disabled)
        .build()
        .unwrap();
    let child_host = Arc::new(ChildHost {
        model: Arc::new(ScriptedModel::from_steps([text_turn("Child report")])),
        claims: AtomicUsize::new(0),
    });
    let edge = ChildEdge::new(
        "reader",
        child.definition().clone(),
        CheckpointCompatibility {
            definition: "reader-v1".into(),
            output: "text-v1".into(),
        },
        CHILD_AUTHORITY,
    );
    let catalog = prices::bundled();
    let tracer = CountingTracer::default();
    let mut otel = OtelConfig::default().with_tracer_provider(tracer.clone());
    otel.trace_level = Some(TraceLevel::Verbose);
    let agent: Agent<(), String> = HarnessBuilder::new("full-host")
        .cost_policy(ModelCostPolicy::Catalog(catalog.clone()))
        .otel(otel)
        .capability(objects.clone())
        .capability(memory.clone())
        .child(edge)
        .build()
        .unwrap();
    let mut profile = fixture_profile();
    profile.route.origin.adapter = "openai".into();
    profile.route.origin.model = Some("gpt-5.3".into());
    profile.route.model_id = "gpt-5.3".into();
    profile.capabilities.media_bytes = Support::Yes;
    profile.capabilities.image_mime = Some(["image/png".into()].into());
    let model = Arc::new(
        ScriptedModel::from_steps([
            metered(tool_turn(
                "asset_ref",
                &json!({"path":"payload","media_type":"text/plain"}),
            )),
            metered(tool_turn(
                "delegate",
                &json!({"name":"reader","task":"Read one local task"}),
            )),
            metered(text_turn(FINAL)),
        ])
        .with_profile(profile),
    );
    let (host, execution) = execution_host(model.clone());
    let bindings = host
        .checkpoint_bindings()
        .0
        .with_owner_object_export(objects.owner().clone(), export.clone())
        .with_input(memory.owner().clone(), file_memory().await)
        .with_inline_host(child_host.clone())
        .with_media_projection(MediaProjection {
            content: ContentFilter {
                max_media_items: Some(0),
                lossy: true,
                ..ContentFilter::default()
            },
            ..MediaProjection::default()
        })
        .with_environment(local_mount(&root))
        .0;
    let mut prompt = input();
    // A valid 1x1 grayscale PNG. The projection omits it; canonical history retains it.
    let pixel = Bytes::from_static(b"\x89PNG\r\n\x1a\n\0\0\0\rIHDR\0\0\0\x01\0\0\0\x01\x08\x00\x00\x00\x00\x3a\x7e\x9b\x55\0\0\0\x0aIDAT\x78\x9c\x63\x60\x00\x00\x00\x02\x00\x01\x48\xaf\xa4\x71\0\0\0\0IEND\xae\x42\x60\x82");
    prompt.content.push(Content::Image {
        media_type: "image/png".into(),
        source: MediaSource::Bytes(BytesValue::Inline(pixel)),
        detail: None,
    });
    let display = DisplayIdentity {
        thread: bindings.identity().history.thread_id.clone(),
        run: bindings.identity().run_id.clone(),
        producer_incarnation: "host-v1".into(),
        audience: "fixture".into(),
        processor_version: "audience-v1".into(),
        retention_version: "retention-v1".into(),
    };
    let mut observer = HarnessAguiStreamObserver::new(display.thread.clone(), display.run.clone())
        .with_processor(Audience);
    let mut frames = Vec::new();
    let mut calls = Vec::new();
    let mut terminal = None;
    let mut stream = agent.stream((), prompt, bindings, RunOverrides::default());
    while let Some(item) = stream.next().await {
        let batch = observer.observe(&item).unwrap();
        frames.extend(batch.durable);
        calls.extend(batch.associations);
        if let HarnessRunEvent::Result(event) = item {
            assert!(terminal.replace(event.result).is_none());
        }
    }
    observer.finish().unwrap();
    let result = terminal.expect("root terminal");
    assert_eq!(result.outcome.disposition(), &RunDisposition::Completed);
    assert_eq!(result.output.as_deref(), Some(FINAL));
    let cut = host.checkpoints().head(&result.history.scope).unwrap();
    assert_eq!(cut.kind(), BoundaryKind::Terminal);
    let canonical = &cut.state().history;
    assert_eq!(calls.len(), 2);
    let received = model.received();
    assert_eq!(received.len(), 3);
    let raw = serde_json::to_string(canonical).unwrap();
    let projected = serde_json::to_string(received[0].0.history()).unwrap();
    assert!(raw.contains("image/png"), "{raw}");
    assert!(!raw.contains("remembered owl fact"));
    assert!(projected.contains("remembered owl fact") && projected.contains("Media omitted"));
    assert!(!projected.contains("image/png"));
    let replies = replies(canonical).collect::<Vec<_>>();
    let [asset, delegate] = replies.as_slice() else {
        panic!("expected both root tool replies")
    };
    assert_eq!(asset.disposition, CallDisposition::Returned);
    assert_eq!(delegate.disposition, CallDisposition::Returned);
    let [Content::Structured { value, .. }] = &asset.content[..] else {
        panic!("asset payload")
    };
    let uri: ObjectUri = value["ref"].as_str().unwrap().parse().unwrap();
    let reference = (export.resolve)(&uri).unwrap();
    let stored = store.list(0, None).await.unwrap();
    assert_eq!(stored.len(), 1);
    assert_eq!(stored[0].reference, reference);
    assert_eq!(stored[0].retention, ObjectRetention::Temporary);
    assert_eq!(store.read(&reference).await.unwrap().as_ref(), PAYLOAD);
    let [Content::Structured { role, value, .. }] = &delegate.content[..] else {
        panic!("child payload")
    };
    assert_eq!(role, "owlagent.subagent");
    assert_eq!(value["output"], "Child report");
    assert!(
        value["inline_ref"]
            .as_str()
            .is_some_and(|text| !text.is_empty())
    );
    let model_calls = || {
        (
            model.received().len(),
            child_host.model.received().len(),
            child_host.claims.load(Ordering::Relaxed),
        )
    };
    assert_eq!(model_calls(), (3, 1, 1));
    assert!(
        serde_json::to_string(child_host.model.received()[0].0.history())
            .unwrap()
            .contains("Read one local task")
    );
    let records: Vec<_> = result
        .usage_snapshot
        .records
        .iter()
        .filter(|record| record.model == "gpt-5.3")
        .collect();
    assert_eq!(records.len(), 3);
    for record in records {
        assert_eq!(record.provider, "openai");
        assert_eq!(record.usage.counts.input_tokens, Some(200));
        assert_eq!(record.usage.counts.cache_read_tokens, Some(0));
        assert!(
            matches!(&record.valuation, ModelCostQuote::Estimated { provenance: PricingProvenance::Catalog { revision }, .. } if revision == catalog.revision()),
            "{:?}",
            record.valuation
        );
    }
    assert_eq!(tracer.0.lock().unwrap().get("harness.run"), Some(&1));
    assert_eq!(tracer.0.lock().unwrap().get("execute_tool"), Some(&2));
    let gate_calls = || {
        execution
            .events()
            .iter()
            .filter(|event| matches!(event, ExecutionEvent::Gate(_)))
            .count()
    };
    let before = gate_calls();
    assert!(
        before >= 2,
        "asset and delegate must have passed the execution gate"
    );
    check_display_resume(&display, &frames, &calls);
    assert_eq!(model_calls(), (3, 1, 1));
    assert_eq!(gate_calls(), before);
    assert_eq!(store.list(0, None).await.unwrap().len(), 1);
}

#[cfg(feature = "prices-refresh")]
#[tokio::test]
async fn long_lived_agent_freezes_live_pricing_and_resumes_only_the_original_revision() {
    use owlagent::{
        core::{PriceContext, PricingDecline},
        harness::checkpoint::RestoreRequest,
        prices::{PriceCache, PriceKey, PriceOverlay},
    };

    let cache = PriceCache::github().open().await.unwrap();
    let original = cache.current();
    let agent = HarnessBuilder::<(), String>::new("price-admission")
        .cost_policy(ModelCostPolicy::Live(Arc::new(cache.handle())))
        .build()
        .unwrap();
    let make_host = || {
        TestHost::new(Arc::new(
            ScriptedModel::from_steps([metered(text_turn("done"))]).with_profile(pricing_profile()),
        ))
    };
    let host = make_host();
    let old = agent
        .run((), input(), host.bindings().0, RunOverrides::default())
        .await
        .unwrap();
    assert!(
        matches!(&old.usage_snapshot.records[0].valuation, ModelCostQuote::Estimated { provenance: PricingProvenance::Catalog { revision }, .. } if revision == &original.revision)
    );

    let observed = PriceContext::default()
        .with_entry("service_tier", "fast")
        .unwrap();
    let model = Arc::new(pricing_suspension(&observed).with_profile(pricing_profile()));
    let host = TestHost::new(model.clone());
    let suspended = agent
        .run(
            (),
            input(),
            host.checkpoint_bindings().0,
            RunOverrides::default(),
        )
        .await
        .unwrap();
    assert_eq!(suspended.outcome.disposition(), &RunDisposition::Suspended);
    assert_eq!(suspended.usage_snapshot.records[0].price_context, observed);
    let cut = suspended.checkpoint.latest_candidate().unwrap();

    let mut overlay = PriceOverlay::default();
    overlay
        .set(PriceKey::new("openai", "gpt-5"), vec![])
        .unwrap();
    let new = cache.set_overlay(overlay);
    let next = agent
        .run(
            (),
            input(),
            make_host().bindings().0,
            RunOverrides::default(),
        )
        .await
        .unwrap();
    assert!(
        matches!(&next.usage_snapshot.records[0].valuation, ModelCostQuote::Declined { reason: PricingDecline::NoRuleFamily, provenance: PricingProvenance::Catalog { revision }, .. } if revision == &new.revision)
    );

    let restore = || {
        let mut restore = RestoreRequest::new(cut.clone());
        restore.resume_usage = true;
        restore
    };
    let denied = agent
        .run_from(
            (),
            restore(),
            host.successor_bindings(&cut).unwrap().0,
            RunOverrides::default(),
        )
        .await
        .unwrap();
    assert!(
        matches!(denied.outcome.disposition(), RunDisposition::Failed(failure) if failure.code == "usage_resume_required")
    );
    assert_eq!(model.received().len(), 1);
    let restored = agent
        .run_from(
            (),
            restore(),
            host.successor_bindings(&cut)
                .unwrap()
                .0
                .with_cost_catalog(original.catalog.clone()),
            RunOverrides::default(),
        )
        .await
        .unwrap();
    assert_eq!(restored.outcome.disposition(), &RunDisposition::Completed);
    let record = &restored.usage_snapshot.records[0];
    assert_eq!(record.usage.counts.cache_write_5m_tokens, Some(4));
    assert_eq!(record.usage.counts.cache_write_1h_tokens, Some(2));
    assert_eq!(record.price_context, observed);
    assert!(
        matches!(&record.valuation, ModelCostQuote::Estimated { provenance: PricingProvenance::Catalog { revision }, .. } if revision == &original.revision)
    );
}

#[cfg(feature = "prices-refresh")]
fn pricing_profile() -> owlagent::model::ModelProfile {
    let mut profile = fixture_profile();
    profile.route.origin.adapter = "openai".into();
    profile.route.origin.model = Some("gpt-5".into());
    profile.route.model_id = "gpt-5".into();
    profile
}

#[cfg(feature = "prices-refresh")]
fn pricing_suspension(observed: &owlagent::core::PriceContext) -> ScriptedModel {
    use owlagent::model::{Metadata, PartDelta, SuspensionRequirements};

    let mut suspension = metered(vec![
        Step::Emit(ProviderEvent::PartStart {
            id: 0,
            kind: PartKind::Text,
        }),
        Step::Emit(ProviderEvent::PartDelta {
            id: 0,
            delta: PartDelta::Text("still ".into()),
        }),
        Step::Emit(ProviderEvent::Suspended(SuspensionRequirements {
            predecessor: "old-response".into(),
            continuation: "private-token".into(),
        })),
    ]);
    suspension.insert(
        0,
        Step::Emit(ProviderEvent::Metadata {
            update: Metadata {
                price_context: observed.clone(),
                ..Metadata::default()
            },
            usage: None,
            native_effects: Vec::new(),
        }),
    );
    let mut continuation = metered(vec![
        Step::Emit(ProviderEvent::PartDelta {
            id: 0,
            delta: PartDelta::Text("running".into()),
        }),
        Step::Emit(ProviderEvent::PartEnd { id: 0, value: None }),
        Step::Emit(ProviderEvent::Finished {
            reason: FinishReason::Stop,
            safe_detail: None,
        }),
    ]);
    if let Step::Emit(ProviderEvent::Usage(update)) = &mut continuation[2] {
        update.position = 2;
        update.usage.counts.input_tokens = Some(220);
        update.usage.counts.cache_write_tokens = Some(6);
        update.usage.counts.cache_write_5m_tokens = Some(4);
        update.usage.counts.cache_write_1h_tokens = Some(2);
    } else {
        panic!("missing continuation usage");
    }
    ScriptedModel::from_steps([suspension, continuation])
}
