//! A Host implemented against the default facade, without any OwlAgent fixtures.

use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

use bytes::Bytes;
use owlagent::{
    core::{
        BytesValue, CallDisposition, Content, CurrencyCode, EffectDisposition, HistoryScope,
        InputId, InputKey, InputSource, LineageId, Message, ModelCostQuote, PartRange,
        PricingProvenance, ProviderOrigin, RequestPart, RequestUsage, ResponsePart, RunId,
        SafeFailure, TerminalEffectOutcome, ThreadId, Usage, UsageUpdate, UsageUpdateMode,
    },
    harness::{
        Agent, HarnessBuilder,
        checkpoint::{
            BoundaryKind, BoundarySink, CheckpointCandidate, CheckpointCompatibility,
            CheckpointStatus, Frontier, Publication, PublicationReceipt, PublicationSelection,
        },
        composition::{ModelCostPolicy, OutputContract},
        run::{
            EgressPolicy, ModelBinding, RunBindings, RunDisposition, RunIdentity, RunInput,
            RunOverrides,
        },
        tools::{
            EffectEvidence, EffectGate, EffectIntent, EffectPermit, GateDecision, ThreadOrdering,
            Tool, ToolDeclaration,
        },
    },
    model::{
        CancellationToken, DispatchStream, EstablishError, FinishReason, GenerationAdmission,
        Model, ModelFuture, ModelProfile, ModelProfileOverride, ModelRoute, ModelStream,
        ModelStreamRequest, PartId, PartKind, PartValue, ProviderEvent, ReplayBytes, Support,
        Transport, establish,
    },
    storage::{
        reference::InMemoryStateBlobStore,
        state::{StateBlobStore, StateStoreConfig},
    },
};
use serde_json::{Value, json};

const REPLAY: &[u8] = b"\x00\xff\x01fixture";
const REVISION: &str = "hosted-flow-tariff-v1";

struct LocalModel {
    profile: ModelProfile,
    turns: AtomicUsize,
}

impl LocalModel {
    fn new() -> Self {
        let route = ModelRoute {
            scope: "hosted-flow".into(),
            dialect: "local".into(),
            model_id: "local-model".into(),
            origin: ProviderOrigin {
                adapter: "host".into(),
                api_family: "local".into(),
                endpoint_or_deployment: "in-process".into(),
                account: None,
                model: Some("local-model".into()),
                session: None,
            },
        };
        Self {
            profile: ModelProfile::new(
                route,
                &ModelProfileOverride {
                    in_memory: Some(Support::Yes),
                    function_tools: Some(Support::Yes),
                    instruction_roles: Some(["system".into()].into()),
                    ..ModelProfileOverride::default()
                },
                &ModelProfileOverride::default(),
            ),
            turns: AtomicUsize::new(0),
        }
    }
}

fn part(id: PartId, kind: PartKind, value: PartValue) -> [ProviderEvent; 2] {
    [
        ProviderEvent::PartStart { id, kind },
        ProviderEvent::PartEnd {
            id,
            value: Some(value),
        },
    ]
}

impl Model for LocalModel {
    fn profile(&self) -> &ModelProfile {
        &self.profile
    }

    fn stream<'a>(
        &'a self,
        request: ModelStreamRequest,
        admission: &'a dyn GenerationAdmission,
        cancel: CancellationToken,
    ) -> ModelFuture<'a, Result<ModelStream, EstablishError>> {
        Box::pin(establish(
            &self.profile,
            request,
            admission,
            cancel,
            Transport::InMemory,
            move |dispatch| async move {
                let turn = self.turns.fetch_add(1, Ordering::Relaxed);
                let (mut events, reason, input, output) = match turn {
                    0 => {
                        assert_eq!(dispatch.prepared.tools()[0].name, "local_lookup");
                        (
                            part(
                                0,
                                PartKind::FunctionCall {
                                    name: "local_lookup".into(),
                                    provider_call_id: Some("lookup-1".into()),
                                },
                                PartValue::Arguments(r#"{"key":"owl"}"#.into()),
                            )
                            .to_vec(),
                            FinishReason::ToolRequest,
                            10,
                            2,
                        )
                    }
                    1 => {
                        let messages = &dispatch.prepared.history().messages;
                        let Some(Message::Request(request)) = messages.last() else {
                            panic!("missing tool-return request")
                        };
                        let Some(RequestPart::ToolReturn(reply)) = request.parts.last() else {
                            panic!("missing real tool return")
                        };
                        let Message::Response(previous) = &messages[messages.len() - 2] else {
                            panic!("missing requesting response")
                        };
                        assert_eq!(reply.call.response_id, previous.id);
                        assert_eq!(reply.call.ordinal, 0);
                        assert_eq!(reply.disposition, CallDisposition::Returned);
                        assert_eq!(reply.content, [Content::Text("found owl".into())]);
                        let mut events = part(
                            0,
                            PartKind::Text,
                            PartValue::Text("Hosted flow complete".into()),
                        )
                        .to_vec();
                        events.extend(part(
                            1,
                            PartKind::OpaqueReplayArtifact {
                                kind: "local-replay".into(),
                                associated_parts: PartRange { start: 0, end: 1 },
                            },
                            PartValue::Private(ReplayBytes::new(Bytes::from_static(REPLAY))),
                        ));
                        (events, FinishReason::Stop, 20, 4)
                    }
                    _ => panic!("unexpected third generation"),
                };
                events.push(ProviderEvent::Usage(UsageUpdate {
                    position: 1,
                    mode: UsageUpdateMode::Cumulative,
                    usage: RequestUsage {
                        counts: Usage {
                            input_tokens: Some(input),
                            output_tokens: Some(output),
                            ..Usage::default()
                        },
                        issues: vec![],
                    },
                }));
                events.push(ProviderEvent::Finished {
                    reason,
                    safe_detail: None,
                });
                let mut stream = DispatchStream::new(
                    Box::pin(futures_util::stream::iter(events)),
                    Transport::InMemory,
                );
                stream.served_id = Some(self.profile.route.model_id.clone());
                Ok(stream)
            },
        ))
    }
}

// A single operation in one Run. Reserve its identity before issuing a permit.
#[derive(Default)]
struct SingleEffect(Arc<Mutex<Option<(EffectIntent, EffectEvidence)>>>);

impl EffectGate for SingleEffect {
    fn before_effect<'a>(
        &'a self,
        intent: &'a EffectIntent,
    ) -> ModelFuture<'a, Result<GateDecision, SafeFailure>> {
        Box::pin(async move {
            let mut claim = self.0.lock().unwrap();
            if let Some((original, evidence)) = claim.as_ref() {
                assert_eq!(original, intent, "fixture only admits one effect");
                return Ok(GateDecision::Existing(evidence.clone()));
            }
            *claim = Some((
                intent.clone(),
                EffectEvidence::operation(EffectDisposition::UnknownEffect),
            ));
            let active = self.0.clone();
            let expected = intent.clone();
            Ok(GateDecision::Permit(EffectPermit::issue(
                intent.clone(),
                Instant::now() + Duration::from_secs(10),
                move || {
                    active
                        .lock()
                        .unwrap()
                        .as_ref()
                        .is_some_and(|(current, evidence)| {
                            *current == expected
                                && evidence.disposition == EffectDisposition::UnknownEffect
                        })
                },
            )))
        })
    }

    fn record<'a>(
        &'a self,
        intent: &'a EffectIntent,
        evidence: EffectEvidence,
    ) -> ModelFuture<'a, Result<(), SafeFailure>> {
        Box::pin(async move {
            let mut claim = self.0.lock().unwrap();
            let (original, current) = claim.as_mut().expect("effect was admitted");
            assert_eq!(original, intent);
            *current = evidence;
            Ok(())
        })
    }

    fn reconcile<'a>(
        &'a self,
        caller: &'a RunIdentity,
        intent: &'a EffectIntent,
    ) -> ModelFuture<'a, Result<EffectEvidence, SafeFailure>> {
        Box::pin(async move {
            assert_eq!(caller, &intent.run);
            let claim = self.0.lock().unwrap();
            let (original, evidence) = claim.as_ref().expect("effect was admitted");
            assert_eq!(original, intent);
            Ok(evidence.clone())
        })
    }
}

// Retain the accepted state and its receipt together under one lock.
struct MemorySink {
    selection: PublicationSelection,
    committed: Mutex<Vec<(Arc<CheckpointCandidate>, PublicationReceipt)>>,
}

impl MemorySink {
    fn head(&self) -> Option<(Arc<CheckpointCandidate>, PublicationReceipt)> {
        self.committed.lock().unwrap().last().cloned()
    }
}

impl BoundarySink for MemorySink {
    fn publish(&self, cut: Arc<CheckpointCandidate>) -> ModelFuture<'_, Publication> {
        Box::pin(async move {
            let mut committed = self.committed.lock().unwrap();
            let revision = committed
                .last()
                .map_or(self.selection.base_revision, |(_, head)| {
                    assert!(cut.boundary_seq() > head.boundary_seq);
                    head.committed_revision
                });
            let receipt = PublicationReceipt::for_cut(&cut, revision + 1);
            assert_eq!(receipt.selection, self.selection);
            committed.push((cut, receipt.clone()));
            Publication::Committed(receipt)
        })
    }

    fn reconcile(&self, cut: Arc<CheckpointCandidate>) -> ModelFuture<'_, Publication> {
        Box::pin(async move {
            self.committed
                .lock()
                .unwrap()
                .iter()
                .find(|(candidate, _)| candidate == &cut)
                .map_or(Publication::Declined, |(_, receipt)| {
                    Publication::Committed(receipt.clone())
                })
        })
    }
}

fn quote(amount: u64) -> ModelCostQuote {
    ModelCostQuote::Applied {
        amount: amount.to_string().parse().unwrap(),
        currency: CurrencyCode::USD,
        provenance: PricingProvenance::Policy {
            id: REVISION.into(),
        },
        matched_rule_id: "fixture-per-token".into(),
    }
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "verify the complete default Host boundary in one fixture"
)]
async fn hosted_flow_commits_a_local_tool_run_with_exact_usage_and_sealed_replay() {
    let calls = Arc::new(AtomicUsize::new(0));
    let lookup = Tool::standalone(
        ToolDeclaration::new(
            "local_lookup",
            json!({"type":"object","properties":{"key":{"type":"string"}},"required":["key"]}),
        ),
        Ok::<Value, _>,
        None,
        {
            let calls = calls.clone();
            move |args, _| {
                assert_eq!(args, json!({"key":"owl"}));
                calls.fetch_add(1, Ordering::Relaxed);
                Box::pin(async { Ok(()) })
            }
        },
        |()| Ok(vec![Content::Text("found owl".into())]),
    );
    let agent: Agent<(), String> = HarnessBuilder::new("hosted-flow")
        .output(OutputContract::text())
        .cost_policy(ModelCostPolicy::VersionedCustom {
            revision: REVISION.into(),
            evaluate: Arc::new(|input| {
                quote(input.usage.input_tokens.unwrap() + input.usage.output_tokens.unwrap())
            }),
        })
        .tool(lookup)
        .build()
        .unwrap();
    let model = Arc::new(LocalModel::new());
    let identity = RunIdentity {
        history: HistoryScope {
            thread_id: ThreadId::new("hosted-thread"),
            lineage_id: LineageId::new("hosted-lineage"),
        },
        run_id: RunId::new("hosted-run"),
        principal: "local-owner".into(),
    };
    let selection = PublicationSelection {
        scope: identity.history.clone(),
        writer_run: identity.run_id.clone(),
        predecessor_cut_id: None,
        base_revision: 0,
        writer_epoch: 1,
    };
    let sink = Arc::new(MemorySink {
        selection: selection.clone(),
        committed: Mutex::default(),
    });
    let gate = Arc::new(SingleEffect::default());
    let authority: Arc<owlagent::harness::run::RunAuthority> = Arc::new(|_, _| true);
    let ordering = Arc::new(ThreadOrdering::new(
        identity.history.thread_id.clone(),
        authority.clone(),
    ));
    let store = Arc::new(InMemoryStateBlobStore::new(StateStoreConfig {
        scope: "hosted-flow-private".into(),
        authorize: Arc::new(|_, _| true),
    }));
    let bindings = RunBindings::new(
        identity,
        ModelBinding::new(model.clone(), EgressPolicy::LocalOnly),
        authority,
        CancellationToken::new(),
    )
    .with_thread_ordering(ordering)
    .with_effect_gate(gate.clone())
    .with_boundary_sink(sink.clone())
    .with_publication_selection(selection)
    .with_checkpoint_compatibility(CheckpointCompatibility {
        definition: "definition-v1".into(),
        output: "text-v1".into(),
    })
    .with_checkpoint_store(store.clone());
    let input = RunInput {
        key: InputKey {
            source: InputSource::new("local"),
            input_id: InputId::new("prompt"),
        },
        content: vec![Content::Text("Look up owl".into())],
    };
    let result = agent
        .run((), input, bindings, RunOverrides::default())
        .await
        .unwrap();
    assert_eq!(result.outcome.disposition(), &RunDisposition::Completed);
    assert_eq!(result.output.as_deref(), Some("Hosted flow complete"));
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    assert_eq!(model.turns.load(Ordering::Relaxed), 2);
    assert_eq!(
        gate.0.lock().unwrap().as_ref().unwrap().1.disposition,
        EffectDisposition::Terminal {
            outcome: TerminalEffectOutcome::Succeeded
        }
    );
    assert_eq!(result.usage_snapshot.records.len(), 2);
    for (record, (input, output)) in result.usage_snapshot.records.iter().zip([(10, 2), (20, 4)]) {
        assert_eq!(record.usage.counts.input_tokens, Some(input));
        assert_eq!(record.usage.counts.output_tokens, Some(output));
        assert_eq!(record.valuation, quote(input + output));
    }

    let (terminal, receipt) = sink.head().expect("the Host committed a cut");
    assert!(
        result.checkpoint.latest_candidate().as_deref() == Some(terminal.as_ref()),
        "the Harness must report the same cut that the Host committed"
    );
    assert_eq!(terminal.kind(), BoundaryKind::Terminal);
    assert!(matches!(
        terminal.state().frontier,
        Frontier::Terminal {
            disposition: RunDisposition::Completed,
            ..
        }
    ));
    assert_eq!(
        receipt,
        PublicationReceipt::for_cut(&terminal, receipt.committed_revision)
    );
    assert!(
        matches!(result.checkpoint.status(terminal.cut_id()), Some(CheckpointStatus::Settled(Publication::Committed(committed))) if committed == receipt)
    );
    let Message::Response(last) = terminal.state().history.messages.last().unwrap() else {
        panic!("missing terminal response")
    };
    let Some(ResponsePart::OpaqueReplayArtifact(replay)) = last.parts.last() else {
        panic!("missing private replay artifact")
    };
    let BytesValue::Ref(reference) = &replay.payload else {
        panic!("private bytes were not sealed")
    };
    assert_eq!(store.load(reference).await.unwrap().as_ref(), REPLAY);
}
