#![cfg(feature = "testing")]

use std::{
    collections::{BTreeMap, BTreeSet},
    future::ready,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use bytes::Bytes;
use futures_util::{StreamExt, stream};
use owlagent_core::BoxFuture;
use owlagent_core::{
    BytesValue, CanonicalHistory, Content, CutId, ErrorKind, HistoryScope, InputId, InputKey,
    InputSource, LineageId, MediaSource, Message, ModelRequest, ModelResponse, ModelUsageSource,
    RequestPart, ResponseId, ResponsePart, ResponseStatus, SafeFailure, ThreadId,
};
use owlagent_harness::{
    Agent, AgentBuilder, RunEvent, RunInput,
    capability::{
        CapabilityState, MemoryAccess, Namespace,
        file_memory::{FileMemoryCapability, FileMemoryMount, FileMemoryMounts},
    },
    checkpoint::{
        BoundaryKind, BoundarySink, CheckpointCandidate, CheckpointCompatibility,
        CompactionReplacement, Frontier, HarnessState, Publication, RestoreRequest,
    },
    composition::OutputContract,
    run::{
        CompactionBinding, ContextContribution, ContextRetention, EgressPolicy, HostConfiguration,
        InstructionBlock, InstructionPlacement, ModelBinding, PatchStatus, RequestContext,
        RunBindings, RunDisposition, RunObservation,
    },
    testing::{CutFault, TestExecution, TestHost, TestReporting},
};
use owlagent_model::{
    CancellationToken, DispatchDisposition, DispatchError, DispatchRequest, DispatchStream,
    EstablishError, FinishReason, GenerationAdmission, InstructionStability, Model, ModelProfile,
    ModelStream, ModelStreamRequest, NewGenerationReason, PartDelta, PartKind,
    PreparedModelRequest, ProjectionOptions, ProviderEvent, Rejection, Transport,
    adapters::{
        EndpointPolicy, StaticApiKey, TransportLimits,
        openai::{OpenAiResponses, ResponsesOptions},
    },
    establish, prepare,
    testing::{ScriptedModel, Step, fixture_profile},
};
use owlagent_storage::{
    reference::InMemoryFileStore,
    state::{PinId, StateBlobStore},
};
use serde_json::json;

fn agent() -> Agent<(), String> {
    AgentBuilder::new("compaction")
        .output(OutputContract::text())
        .unpriced()
        .build()
        .unwrap()
}

fn input(id: &str) -> RunInput {
    RunInput {
        key: InputKey {
            source: InputSource::new("test"),
            input_id: InputId::new(id),
        },
        content: vec![Content::Text(id.into())],
    }
}

fn events(text: &str) -> Vec<ProviderEvent> {
    vec![
        ProviderEvent::PartStart {
            id: 1,
            kind: PartKind::Text,
        },
        ProviderEvent::PartDelta {
            id: 1,
            delta: PartDelta::Text(text.into()),
        },
        ProviderEvent::PartEnd { id: 1, value: None },
        finish(FinishReason::Stop),
    ]
}

fn finish(reason: FinishReason) -> ProviderEvent {
    ProviderEvent::Finished {
        reason,
        safe_detail: None,
    }
}
fn turn(text: &str) -> Vec<Step> {
    events(text).into_iter().map(Step::Emit).collect()
}
fn overflow() -> Vec<Step> {
    vec![Step::Emit(finish(FinishReason::ContextExhausted))]
}

fn summary() -> CompactionBinding {
    CompactionBinding {
        summary_timeout: Some(Duration::from_secs(10)),
        ..Default::default()
    }
}

fn fixture_state(id: &str, payload: Option<BytesValue>) -> (HarnessState, Vec<InputKey>) {
    let mut old = input("first task");
    old.content = vec![Content::Text(
        "Earlier discussion and decisions. ".repeat(40),
    )];
    if let Some(value) = payload {
        old.content.push(Content::Document {
            source: MediaSource::Bytes(value),
            media_type: "text/plain".into(),
            display_name: None,
        });
    }
    let manifest = vec![old.key.clone()];
    let history = CanonicalHistory {
        scope: HistoryScope {
            thread_id: ThreadId::new(id),
            lineage_id: LineageId::new(id),
        },
        messages: vec![
            Message::Request(ModelRequest {
                parts: vec![RequestPart::UserInput {
                    input: old.key,
                    content: old.content,
                    annotations: BTreeMap::new(),
                }],
                annotations: BTreeMap::new(),
            }),
            Message::Response(ModelResponse {
                id: ResponseId::new("old-response"),
                provider_response_id: None,
                status: ResponseStatus::Accepted,
                parts: vec![ResponsePart::Content(Content::Text("old answer".into()))],
                annotations: BTreeMap::new(),
            }),
        ],
    };
    let mut state = HarnessState::new(history, fixture_profile(), Frontier::Interrupted);
    state.compatibility = Some(CheckpointCompatibility {
        definition: "fixture-definition".into(),
        output: "fixture-output".into(),
    });
    (state, manifest)
}

async fn publish(
    host: &TestHost,
    state: HarnessState,
    manifest: Vec<InputKey>,
) -> Arc<CheckpointCandidate> {
    let selection = host
        .initial_checkpoint_selection(&state.history.scope)
        .unwrap();
    let cut = Arc::new(
        CheckpointCandidate::new(CutId::new("seed"), &selection, 1, 0, state, manifest).unwrap(),
    );
    assert!(matches!(
        host.publish(cut.clone()).await,
        Publication::Committed(_)
    ));
    cut
}

fn request(cut: Arc<CheckpointCandidate>, next: &str) -> RestoreRequest {
    let mut request = RestoreRequest::new(cut);
    request.input = Some(input(next));
    request
}

fn replacement(text: &str) -> CompactionReplacement {
    CompactionReplacement {
        summary: text.into(),
        input_sources: BTreeSet::from([input("first task").key]),
        response_sources: BTreeSet::from([ResponseId::new("old-response")]),
        replay: BTreeSet::new(),
    }
}

#[tokio::test]
async fn applied_compaction_cannot_relabel_an_unsupported_memory_namespace() {
    let capability = Arc::new(FileMemoryCapability::default());
    let owner = capability.owner().clone();
    let memory_agent = AgentBuilder::new("compaction")
        .output(OutputContract::text())
        .unpriced()
        .capability_arc(capability)
        .build()
        .unwrap();

    for (version, applied, active) in [
        (1, true, true),
        (2, false, true),
        (2, true, true),
        (2, true, false),
    ] {
        let model = Arc::new(ScriptedModel::from_steps([turn("restored")]));
        let host =
            TestHost::new(model.clone()).with_execution(Arc::new(TestExecution::default()), true);
        let (mut state, manifest) = fixture_state("memory-version", None);
        // The payload is valid v1; an Applied patch must not reinterpret it as v1.
        state.capabilities = CapabilityState::new([Namespace {
            id: owner.clone(),
            version,
            payload: BytesValue::Inline(
                serde_json::to_vec(&json!({
                    "issuer": "fixture", "history": state.history.scope,
                    "mounts": {"notes": "scope"}, "cursors": {}, "guards": {},
                    "input": null, "next_input": null,
                }))
                .unwrap()
                .into(),
            ),
            refs: Vec::new(),
        }])
        .unwrap();
        let cut = publish(&host, state, manifest).await;
        let mut restore = request(cut.clone(), "next");
        if applied {
            restore.compaction = Some(
                cut.capture_compaction("patch".into(), 2, replacement("summary"), None)
                    .await
                    .unwrap()
                    .into(),
            );
        }
        let bindings = host.successor_bindings(&cut).unwrap().0;
        let (agent, bindings) = if active {
            (
                memory_agent.clone(),
                bindings.with_erased_capability_input(
                    owner.clone(),
                    FileMemoryMounts(vec![FileMemoryMount {
                        name: "notes".into(),
                        cursor_key: "scope".into(),
                        access: MemoryAccess::ReadWrite,
                        always_load: Vec::new(),
                        store: Arc::new(InMemoryFileStore::default()),
                    }]),
                ),
            )
        } else {
            (agent(), bindings)
        };
        let run = agent.resume(restore).host(bindings).await.unwrap();
        if version == 1 || !active {
            assert_eq!(run.outcome.disposition(), &RunDisposition::Completed);
            assert_eq!(model.received().len(), 1);
            let restored = run.checkpoint.latest_candidate().unwrap();
            assert!(
                restored
                    .state()
                    .context
                    .as_ref()
                    .unwrap()
                    .receipts
                    .contains_key("patch")
            );
            if !active {
                assert_eq!(
                    restored.state().capabilities.get(&owner),
                    cut.state().capabilities.get(&owner),
                );
            }
        } else {
            assert!(
                matches!(run.outcome.disposition(), RunDisposition::Failed(error) if error.code == "unsupported_state_version"),
                "version={version}, applied={applied}: {:?}",
                run.outcome.disposition()
            );
            assert!(model.received().is_empty());
        }
    }
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "verify stable receipts and suffix identities across a sequence of restored writers"
)]
async fn verified_external_bytes_are_equivalent_and_exact_receipt_replay_keeps_the_new_suffix() {
    let model = Arc::new(ScriptedModel::from_steps([
        turn("one"),
        turn("two"),
        turn("three"),
        turn("four"),
    ]));
    let host = TestHost::new(model.clone());
    let store = host.checkpoints().blobs();
    let bytes = Bytes::from_static(b"same content, different storage");
    let reference = store
        .put(&PinId::new("seed-media"), bytes.clone())
        .await
        .unwrap();
    let (mut state, manifest) = fixture_state("external", Some(BytesValue::Ref(reference)));
    let skill = owlagent_harness::run::SkillSelection {
        reference: owlagent_harness::run::SkillRef {
            source: "catalog".into(),
            id: "skill".into(),
            revision: owlagent_harness::run::SkillRevision::Revision("chosen".into()),
        },
        retention: ContextRetention::Optional { priority: 0 },
    };
    state
        .context
        .get_or_insert_with(Default::default)
        .skills
        .push(skill.clone());
    let cut = publish(&host, state, manifest.clone()).await;
    let (inline, _) = fixture_state("external", Some(BytesValue::Inline(bytes)));
    let source = CheckpointCandidate::new(
        CutId::new("inline"),
        &owlagent_harness::checkpoint::PublicationReceipt::for_cut(&cut, 1).selection,
        1,
        0,
        inline,
        manifest.clone(),
    )
    .unwrap();
    let patch = source
        .capture_compaction(
            "patch".into(),
            2,
            replacement("Short historical summary"),
            None,
        )
        .await
        .unwrap();
    let external = cut
        .capture_compaction(
            "external".into(),
            2,
            replacement("Short historical summary"),
            Some(store.as_ref()),
        )
        .await
        .unwrap();
    assert_eq!(external.basis, patch.basis);
    let mut cut = cut;
    let mut installed = None;
    for (index, status) in [
        PatchStatus::Applied,
        PatchStatus::AlreadyApplied,
        PatchStatus::Rejected,
        PatchStatus::Rejected,
    ]
    .into_iter()
    .enumerate()
    {
        let mut delivered = patch.clone();
        if index == 2 {
            delivered.replacement.summary = "Substituted payload".into();
        }
        if index == 3 {
            delivered.basis.version += 1;
        }
        let previously_installed = (index > 0).then(|| cut.state().history.messages.clone());
        let mut request = request(cut.clone(), &format!("new suffix {index}"));
        request.compaction = Some(Arc::new(delivered));
        let mut stream = agent()
            .resume(request)
            .host(host.successor_bindings(&cut).unwrap().0)
            .stream();
        let mut dispositions = Vec::new();
        while let Some(event) = stream.next().await {
            match event {
                RunEvent::Observation {
                    observation: RunObservation::PatchDisposition { disposition, .. },
                    ..
                } => dispositions.push(disposition),
                RunEvent::Result(event) => {
                    assert_eq!(
                        event.result.outcome.disposition(),
                        &RunDisposition::Completed,
                        "iteration {index}, admissions {:?}",
                        host.evidence()
                            .admissions
                            .iter()
                            .map(|entry| entry.reason)
                            .collect::<Vec<_>>(),
                    );
                    cut = event.result.checkpoint.latest_candidate().unwrap();
                }
                RunEvent::Observation { .. } => (),
            }
        }
        assert_eq!(dispositions, [status]);
        if let Some(prior) = previously_installed {
            assert_eq!(&cut.state().history.messages[..prior.len()], prior);
        }
        assert_eq!(cut.state().retired, [ResponseId::new("old-response")]);
        assert!(cut.incorporated_inputs().contains(&manifest[0]));
        let context = cut.state().context.as_ref().unwrap();
        assert_eq!(context.receipts.len(), 1);
        let receipt = &context.receipts[&patch.patch_id];
        assert_eq!(receipt.basis, patch.basis);
        assert_eq!(receipt.result_message_count, 1);
        assert_eq!(receipt, installed.get_or_insert_with(|| receipt.clone()));
        assert_eq!(context.skills.as_slice(), std::slice::from_ref(&skill));
        let semantic: Vec<_> = cut
            .state()
            .history
            .messages
            .iter()
            .filter_map(|message| match message {
                Message::Request(request) => Some(&request.parts),
                Message::Response(_) => None,
            })
            .flatten()
            .filter_map(|part| match part {
                RequestPart::UserInput { input, .. } => Some(input.input_id.as_str()),
                _ => None,
            })
            .collect();
        assert_eq!(
            semantic,
            (0..=index)
                .map(|index| format!("new suffix {index}"))
                .collect::<Vec<_>>()
        );
    }
    let restored = agent()
        .resume(request(cut.clone(), "first task"))
        .host(host.successor_bindings(&cut).unwrap().0)
        .await
        .unwrap();
    assert!(matches!(
        restored.outcome.disposition(),
        RunDisposition::Failed(_)
    ));
    assert_eq!(restored.public_history.messages, []);
    assert_eq!(model.received().len(), 4);
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "compare each typed prefix mutation through the same restore boundary"
)]
async fn changed_prefix_is_stale_without_partial_replacement() {
    use owlagent_core::{
        CallArguments, CallDisposition, CallKey, PartRange, ThoughtSignaturePart, ToolCallPart,
        ToolReturnPart,
    };
    for case in [
        "attachment",
        "signature",
        "source",
        "decision",
        "crossed batch",
    ] {
        let mut profile = fixture_profile();
        profile.capabilities.media_bytes = owlagent_model::Support::Yes;
        profile.capabilities.document_mime = Some(BTreeSet::from(["text/plain".into()]));
        let model = Arc::new(ScriptedModel::from_steps([turn("ok")]).with_profile(profile.clone()));
        let host = TestHost::new(model.clone());
        let (mut state, mut manifest) = fixture_state(
            "changed",
            Some(BytesValue::Inline(Bytes::from_static(b"original"))),
        );
        state.model_profile = profile;
        let Message::Response(old) = &mut state.history.messages[1] else {
            panic!("response");
        };
        let key = CallKey {
            response_id: old.id.clone(),
            ordinal: 0,
        };
        old.parts
            .push(ResponsePart::ThoughtSignature(ThoughtSignaturePart {
                origin: fixture_profile().route.origin.clone(),
                associated_parts: PartRange { start: 0, end: 1 },
                signature: BytesValue::Inline(Bytes::from_static(b"original signature")),
                annotations: BTreeMap::new(),
            }));
        old.parts.push(ResponsePart::ToolCall(ToolCallPart {
            key: key.clone(),
            provider_call_id: None,
            tool_name: "saved".into(),
            arguments: Some(CallArguments::Json(serde_json::json!({}))),
            annotations: BTreeMap::new(),
        }));
        state.history.messages.push(Message::Request(ModelRequest {
            parts: vec![RequestPart::ToolReturn(ToolReturnPart {
                call: key,
                disposition: CallDisposition::Returned,
                content: vec![Content::Text("done".into())],
                annotations: BTreeMap::new(),
            })],
            annotations: BTreeMap::new(),
        }));
        let selected = host
            .initial_checkpoint_selection(&state.history.scope)
            .unwrap();
        let original = CheckpointCandidate::new(
            CutId::new("before"),
            &selected,
            1,
            0,
            state.clone(),
            manifest.clone(),
        )
        .unwrap();
        let mut patch = original
            .capture_compaction("patch".into(), 3, replacement("summary"), None)
            .await
            .unwrap();
        match case {
            "attachment" | "source" => {
                let Message::Request(request) = &mut state.history.messages[0] else {
                    panic!("request");
                };
                let RequestPart::UserInput { input, content, .. } = &mut request.parts[0] else {
                    panic!("input");
                };
                if case == "source" {
                    input.source = InputSource::new("different-source");
                    manifest[0] = input.clone();
                } else {
                    let Content::Document { source, .. } = &mut content[1] else {
                        panic!("document");
                    };
                    *source =
                        MediaSource::Bytes(BytesValue::Inline(Bytes::from_static(b"modified")));
                }
            }
            "signature" => {
                let Message::Response(response) = &mut state.history.messages[1] else {
                    panic!("response");
                };
                let ResponsePart::ThoughtSignature(signature) = &mut response.parts[1] else {
                    panic!("signature");
                };
                signature.signature = BytesValue::Inline(Bytes::from_static(b"modified signature"));
            }
            "decision" => {
                let Message::Request(reply) = &mut state.history.messages[2] else {
                    panic!("reply group");
                };
                let RequestPart::ToolReturn(result) = &mut reply.parts[0] else {
                    panic!("tool return");
                };
                result.disposition = CallDisposition::Denied {
                    reason: "a different decision".into(),
                };
            }
            "crossed batch" => {
                assert!(
                    original
                        .capture_compaction("crossed".into(), 2, replacement("summary"), None)
                        .await
                        .is_err()
                );
                patch.prefix_count = 2;
            }
            _ => unreachable!("known fixture mutation"),
        }
        let changed = Arc::new(
            CheckpointCandidate::new(CutId::new("changed"), &selected, 1, 0, state, manifest)
                .unwrap(),
        );
        assert!(matches!(
            host.publish(changed.clone()).await,
            Publication::Committed(_)
        ));
        let mut restore_request = request(changed.clone(), "latest");
        restore_request.compaction = Some(Arc::new(patch));
        let mut stream = agent()
            .resume(restore_request)
            .host(host.successor_bindings(&changed).unwrap().0)
            .stream();
        let mut rejected_as_stale = false;
        while let Some(event) = stream.next().await {
            match event {
                RunEvent::Observation {
                    observation:
                        RunObservation::PatchDisposition {
                            disposition: PatchStatus::Stale,
                            ..
                        },
                    ..
                } => rejected_as_stale = true,
                RunEvent::Result(event) => {
                    let cut = event.result.checkpoint.latest_candidate().unwrap();
                    assert_eq!(
                        event.result.outcome.disposition(),
                        &RunDisposition::Completed,
                        "{case}"
                    );
                    let received = model.received();
                    assert_eq!(
                        &received[0].0.history().messages[..2],
                        &changed.state().history.messages[..2],
                    );
                    let (Message::Request(current), Message::Request(previous)) = (
                        &cut.state().history.messages[2],
                        &changed.state().history.messages[2],
                    ) else {
                        panic!("reply group");
                    };
                    assert_eq!(current.parts.first(), previous.parts.first(), "{case}");
                    assert_eq!(cut.state().retired, []);
                    assert!(cut.state().context.is_none());
                }
                RunEvent::Observation { .. } => (),
            }
        }
        assert!(rejected_as_stale, "{case}");
    }
}

#[tokio::test]
async fn manual_compaction_commits_only_the_verified_summary_cut() {
    for succeeds in [true, false] {
        let model = Arc::new(ScriptedModel::from_steps([if succeeds {
            turn("Short summary")
        } else {
            overflow()
        }]));
        let host = TestHost::new(model.clone());
        let (mut state, mut manifest) = fixture_state("manual-summary", None);
        let key = input("protected task").key;
        manifest.push(key.clone());
        state.history.messages.extend([
            Message::Request(ModelRequest {
                parts: vec![RequestPart::UserInput {
                    input: key,
                    content: vec![Content::Text("protected question".into())],
                    annotations: BTreeMap::new(),
                }],
                annotations: BTreeMap::new(),
            }),
            Message::Response(ModelResponse {
                id: ResponseId::new("protected-response"),
                provider_response_id: None,
                status: ResponseStatus::Accepted,
                parts: vec![ResponsePart::Content(Content::Text(
                    "protected answer".into(),
                ))],
                annotations: BTreeMap::new(),
            }),
        ]);
        state.frontier = Frontier::Terminal {
            disposition: RunDisposition::Completed,
            cleanup: Vec::new(),
        };
        let cut = publish(&host, state, manifest).await;
        let result = owlagent_harness::run::ManualCompaction {
            cut: cut.clone(),
            instruction: Some("Retain the decision date".into()),
        }
        .run(
            agent().definition(),
            host.successor_bindings(&cut)
                .unwrap()
                .0
                .with_dependencies(())
                .with_compaction(summary()),
            owlagent_harness::run::RunOverrides::default(),
        )
        .await
        .unwrap();
        assert!(result.output.is_none());
        let requests = model.received();
        assert_eq!(requests.len(), 1, "{:?}", result.outcome.disposition());
        assert_eq!(requests[0].0.tools(), []);
        assert!(format!("{:?}", requests[0].0.instructions()).contains("Retain the decision date"));
        assert!(requests[0].0.history().messages.iter().all(|message| {
            matches!(message, Message::Request(request) if request.parts.iter().all(|part| !matches!(part, RequestPart::UserInput { .. })))
        }));
        let head = host.checkpoints().head(&cut.state().history.scope).unwrap();
        if succeeds {
            assert_eq!(result.outcome.disposition(), &RunDisposition::Completed);
            assert_eq!(host.checkpoints().retained().len(), 2);
            assert_eq!(head.kind(), BoundaryKind::Terminal);
            assert_eq!(head.incorporated_inputs(), cut.incorporated_inputs());
            assert_eq!(head.state().context.as_ref().unwrap().receipts.len(), 1);
            assert_eq!(
                head.state().history.messages.last(),
                cut.state().history.messages.last()
            );
            assert_eq!(
                result.usage_snapshot.records[0].source,
                ModelUsageSource::Compaction
            );
        } else {
            assert!(matches!(
                result.outcome.disposition(),
                RunDisposition::Failed(_)
            ));
            assert_eq!(host.checkpoints().retained().len(), 1);
            assert_eq!(head.cut_id(), cut.cut_id());
        }
    }
}

#[tokio::test]
async fn summary_uses_separate_admission_usage_and_observation_without_reply_text() {
    let (mut pause, waiter) = owlagent_model::testing::StepBarrier::pair();
    let mut summarize = vec![Step::Pause(waiter)];
    summarize.extend(turn("Short summary"));
    let model = Arc::new(ScriptedModel::from_steps([
        overflow(),
        summarize,
        turn("completed"),
    ]));
    let host = TestHost::new(model.clone());
    let (state, manifest) = fixture_state("summary", None);
    let cut = publish(&host, state, manifest).await;
    let stream = agent()
        .resume(request(cut.clone(), "latest"))
        .host(
            host.successor_bindings(&cut)
                .unwrap()
                .0
                .with_compaction(summary()),
        )
        .stream();
    let consumer = tokio::spawn(StreamExt::collect::<Vec<_>>(stream));
    pause.arrived().await.unwrap();
    // The initial Ready cut is acknowledged; lose the acknowledgement on the cut with the patch.
    host.checkpoints()
        .fault_next(BoundaryKind::ReadyForModel, CutFault::LoseAck);
    assert!(pause.release());
    let mut observations = Vec::new();
    for event in consumer.await.unwrap() {
        match event {
            RunEvent::Observation { observation, .. } => observations.push(observation),
            RunEvent::Result(event) => {
                assert_eq!(
                    event.result.outcome.disposition(),
                    &RunDisposition::Completed
                );
                let records = &event.result.usage_snapshot.records;
                assert_eq!(
                    records
                        .iter()
                        .map(|record| record.source)
                        .collect::<Vec<_>>(),
                    [
                        ModelUsageSource::Primary,
                        ModelUsageSource::Compaction,
                        ModelUsageSource::Primary
                    ]
                );
                assert!(records.iter().all(|record| record.tool.is_none()));
                let current = event.result.checkpoint.latest_candidate().unwrap();
                let context = current.state().context.as_ref().unwrap();
                assert_eq!(context.receipts.len(), 1);
                assert!(context.recovery.is_none());
                assert!(host.checkpoints().retained().iter().any(|cut| {
                    cut.kind() == BoundaryKind::ReadyForModel
                        && cut
                            .state()
                            .context
                            .as_ref()
                            .is_some_and(|saved| saved.receipts == context.receipts)
                }));
            }
        }
    }
    assert!(
        observations
            .iter()
            .any(|event| matches!(event, RunObservation::SummaryCompleted))
    );
    assert!(observations.iter().any(|event| matches!(
        event,
        RunObservation::PatchDisposition {
            disposition: PatchStatus::Applied,
            ..
        }
    )));
    assert!(!observations.iter().any(|event| matches!(event, RunObservation::ModelTextDelta { text, .. } if text.contains("Short summary"))));
    let evidence = host.evidence();
    assert_eq!(
        evidence
            .admissions
            .iter()
            .map(|item| item.reason)
            .collect::<Vec<_>>(),
        [
            NewGenerationReason::Primary,
            NewGenerationReason::Compaction,
            NewGenerationReason::Recovery
        ]
    );
    assert_eq!(evidence.settlements.len(), 3);
    let received = model.received();
    assert_eq!(received[1].0.tools(), []);
    assert!(!format!("{:?}", received[1].0.history()).contains("latest"));
}

#[tokio::test]
async fn double_native_overflow_consumes_one_durable_loss_allowance_across_takeover() {
    let model = Arc::new(ScriptedModel::from_steps([
        overflow(),
        overflow(),
        overflow(),
        overflow(),
    ]));
    let host = TestHost::new(model.clone());
    let (state, manifest) = fixture_state("loss", None);
    let cut = publish(&host, state, manifest).await;
    let result = agent()
        .resume(request(cut.clone(), "latest"))
        .host(
            host.successor_bindings(&cut)
                .unwrap()
                .0
                .with_compaction(summary()),
        )
        .await
        .unwrap();
    assert!(
        matches!(result.outcome.disposition(), RunDisposition::Failed(failure) if failure.code == "context_recovery_exhausted"),
        "{:?}",
        result.outcome.disposition()
    );
    let taken = result.checkpoint.latest_candidate().unwrap();
    let recovery = taken
        .state()
        .context
        .as_ref()
        .unwrap()
        .recovery
        .as_ref()
        .unwrap();
    assert!(recovery.lossy_consumed);
    assert!(host.checkpoints().retained().iter().any(|cut| {
        cut.kind() == BoundaryKind::ReadyForModel
            && cut
                .state()
                .context
                .as_ref()
                .and_then(|context| context.recovery.as_ref())
                == Some(recovery)
    }));
    let result = agent()
        .resume(request(taken.clone(), "takeover"))
        .host(
            host.successor_bindings(&taken)
                .unwrap()
                .0
                .with_compaction(summary()),
        )
        .await
        .unwrap();
    assert!(
        matches!(result.outcome.disposition(), RunDisposition::Failed(failure) if failure.code == "context_recovery_exhausted"),
        "{:?}",
        result.outcome.disposition()
    );
    assert_eq!(
        result
            .checkpoint
            .latest_candidate()
            .unwrap()
            .state()
            .context
            .as_ref()
            .unwrap()
            .recovery
            .as_ref(),
        Some(recovery)
    );
    assert_eq!(
        host.evidence()
            .admissions
            .iter()
            .filter(|event| event.reason == NewGenerationReason::Compaction)
            .count(),
        1
    );
}

#[tokio::test]
async fn summary_configuration_requires_both_distinct_admission_and_delta_reporting() {
    let model = Arc::new(ScriptedModel::from_steps([]));
    let host = TestHost::new(model.clone()).with_reporting(TestReporting::Full);
    let (plain, _) = host.bindings();
    let no_check = RunBindings::new(
        plain.identity().clone(),
        ModelBinding::new(model.clone(), EgressPolicy::LocalOnly),
        Arc::new(|_, _| true),
        CancellationToken::new(),
    );
    for binding in [plain, no_check] {
        let failed = agent()
            .run(input("required"))
            .host(binding.with_compaction(summary()))
            .await
            .unwrap();
        assert!(
            matches!(failed.outcome.disposition(), RunDisposition::Failed(failure) if failure.code == "compaction_admission_reporting_required")
        );
    }
    assert_eq!(host.evidence().admissions, []);
}

struct DirectModel {
    profile: ModelProfile,
    sends: AtomicUsize,
    repairs: AtomicUsize,
    exact: bool,
    reject_again: bool,
    rejection: Rejection,
    openai: Option<ResponsesTrim>,
}

struct ResponsesTrim {
    model: OpenAiResponses,
    initial: Vec<&'static str>,
    repaired: &'static [&'static str],
}

impl Model for DirectModel {
    fn profile(&self) -> &ModelProfile {
        &self.profile
    }
    fn stream<'a>(
        &'a self,
        request: ModelStreamRequest,
        admission: &'a dyn GenerationAdmission,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<ModelStream, EstablishError>> {
        Box::pin(establish(
            &self.profile,
            request,
            admission,
            cancel,
            Transport::InMemory,
            |request: DispatchRequest| {
                let sent = self.sends.fetch_add(1, Ordering::SeqCst);
                if let Some(openai) = &self.openai {
                    let instruction_text: Vec<_> = request
                        .prepared
                        .instructions()
                        .iter()
                        .map(|instruction| {
                            let [Content::Text(text)] = instruction.content.as_slice() else {
                                panic!("text instruction")
                            };
                            text.as_str()
                        })
                        .collect();
                    assert_eq!(
                        instruction_text,
                        if sent == 0 {
                            &openai.initial
                        } else {
                            openai.repaired
                        }
                    );
                }
                let result = if sent == 0 || self.reject_again {
                    Err(DispatchError::new(
                        SafeFailure {
                            kind: ErrorKind::ModelOrTransport,
                            code: "test_bad_request".into(),
                            message: "Rejected".into(),
                            correlation: None,
                            retry_hint: None,
                            effect: None,
                        },
                        DispatchDisposition::Rejected(self.rejection),
                    ))
                } else {
                    let mut wire =
                        DispatchStream::new(stream::iter(events("ok")), Transport::InMemory);
                    wire.served_id = Some("test-model".into());
                    Ok(wire)
                };
                ready(result)
            },
        ))
    }
    fn repair_projection(
        &self,
        original: &PreparedModelRequest,
        rejection: Rejection,
    ) -> Option<PreparedModelRequest> {
        assert!(matches!(rejection, Rejection::InputCount { .. }));
        self.repairs.fetch_add(1, Ordering::SeqCst);
        if let Some(openai) = &self.openai {
            return openai.model.repair_projection(original, rejection);
        }
        if !self.exact {
            return Some(original.clone());
        }
        prepare(
            original.history(),
            &self.profile,
            ProjectionOptions {
                requested_id: original.requested_id().into(),
                instructions: original
                    .instructions()
                    .iter()
                    .enumerate()
                    .filter(|(index, _)| !original.overlays().contains_key(index))
                    .map(|(_, instruction)| instruction.clone())
                    .collect(),
                settings: original.settings().clone(),
                ..ProjectionOptions::default()
            },
        )
        .ok()
    }
}

#[tokio::test]
async fn input_count_repairs_once_in_the_same_attempt_without_summary_or_reprojection() {
    for (exact, reject_again, rejection, expected_calls, expected_repairs) in [
        (true, false, Rejection::InputCount { max: Some(1) }, 2, 1),
        (false, false, Rejection::InputCount { max: Some(1) }, 1, 1),
        (true, true, Rejection::InputCount { max: Some(1) }, 2, 1),
        (true, true, Rejection::Availability, 1, 0),
    ] {
        let model = Arc::new(DirectModel {
            profile: fixture_profile(),
            sends: AtomicUsize::new(0),
            repairs: AtomicUsize::new(0),
            exact,
            reject_again,
            rejection,
            openai: None,
        });
        let host = TestHost::new(model.clone());
        let snapshots = Arc::new(AtomicUsize::new(0));
        let captured = snapshots.clone();
        let context = RequestContext {
            capture: Some(Arc::new(move |_, _| {
                captured.fetch_add(1, Ordering::SeqCst);
                Ok(ContextContribution {
                    instructions: vec![InstructionBlock {
                        stable_id: "obsolete".into(),
                        placement: InstructionPlacement {
                            position: 0,
                            exclusive: false,
                        },
                        role: None,
                        stability: InstructionStability::Dynamic,
                        text: "stale".into(),
                        retention: ContextRetention::Obsolete { priority: 0 },
                    }],
                    data: Vec::new(),
                })
            })),
            ..Default::default()
        };
        let result = agent()
            .run(input("latest"))
            .host(
                host.bindings()
                    .0
                    .with_request_context(context)
                    .with_compaction(summary())
                    .replace_host_configuration(HostConfiguration::default()),
            )
            .await
            .unwrap();
        assert_eq!(model.sends.load(Ordering::SeqCst), expected_calls);
        assert_eq!(model.repairs.load(Ordering::SeqCst), expected_repairs);
        assert_eq!(snapshots.load(Ordering::SeqCst), 1);
        let evidence = host.evidence();
        assert_eq!(evidence.admissions[0].reason, NewGenerationReason::Primary);
        if expected_calls == 2 {
            let primary = &evidence.admissions[0].binding;
            let trimmed = &evidence.admissions[1];
            assert_eq!(trimmed.reason, NewGenerationReason::Trim);
            assert_eq!(primary.attempt, trimmed.binding.attempt);
            assert_eq!(primary.response, trimmed.binding.response);
            assert_ne!(primary.contribution, trimmed.binding.contribution);
        }
        assert_eq!(evidence.admissions.len(), expected_calls);
        if !reject_again && exact {
            assert_eq!(result.outcome.disposition(), &RunDisposition::Completed);
            let context = result.usage_snapshot.records[0].context.as_ref().unwrap();
            assert!(
                !context
                    .groups
                    .contains_key(&owlagent_core::ContextGroup::System)
            );
        }
    }
}

fn retained_entry(scope: HistoryScope, settled: bool) -> owlagent_harness::tools::ExecutionEntry {
    use owlagent_core::{
        CallKey, EffectDisposition, ExecutionId, OccurrenceId, OperationId, RunId, TargetOccurrence,
    };
    use owlagent_harness::tools::{
        AdmissionKey, EffectOwner, EffectTarget, ExecutionEntry, ExecutionOwner, OperationEvidence,
        OrderingPolicy,
    };
    ExecutionEntry {
        admission: AdmissionKey {
            scope,
            owner: EffectOwner::Tool {
                occurrence: TargetOccurrence {
                    call: CallKey {
                        response_id: ResponseId::new("unrelated-response"),
                        ordinal: 0,
                    },
                    path: vec![OccurrenceId::new("runner")],
                },
                execution: None,
            },
        },
        position: 1,
        producing_run: RunId::new("fixture-original-owner"),
        principal: "fixture".into(),
        policy: OrderingPolicy::Independent,
        predecessors: Vec::new(),
        parent: None,
        execution: Some(ExecutionId::new("retained")),
        owner: if settled {
            ExecutionOwner::Settled
        } else {
            ExecutionOwner::Runtime
        },
        foreground_done: settled,
        receipt: None,
        operations: vec![OperationEvidence {
            target: EffectTarget {
                surface: "fixture".into(),
                provider: None,
                device: None,
                generation: None,
                session: None,
            },
            operation: OperationId::new("op"),
            disposition: Some(if settled {
                EffectDisposition::NotDispatched
            } else {
                EffectDisposition::Dispatched
            }),
        }],
        resolution: None,
    }
}

#[test]
fn ordering_merge_preserves_live_progress_and_rejects_an_interleaved_conflict_atomically() {
    use owlagent_core::{EffectDisposition, OperationId};
    use owlagent_harness::tools::{ExecutionOwner, ExecutionState, ThreadOrdering};

    let (state, _) = fixture_state("merge-interleaved", None);
    let scope = state.history.scope;
    let ordering = ThreadOrdering::new(scope.thread_id.clone(), Arc::new(|_, _| true));
    let entry = |position: u64, settled| {
        let mut entry = retained_entry(scope.clone(), settled);
        entry.position = position;
        if let owlagent_harness::tools::EffectOwner::Tool { occurrence, .. } =
            &mut entry.admission.owner
        {
            occurrence.call.response_id = ResponseId::new(position.to_string());
        }
        entry.operations[0].operation = OperationId::new(position.to_string());
        entry
    };
    ordering
        .merge(ExecutionState {
            high_water: 9,
            entries: vec![entry(2, true), entry(4, true)],
        })
        .unwrap();

    let mut conflicting = entry(3, false);
    conflicting.operations[0].operation = OperationId::new("4");
    let original = ordering.snapshot();
    assert!(
        ordering
            .merge(ExecutionState {
                high_water: 10,
                entries: vec![entry(1, false), conflicting]
            })
            .is_err()
    );
    assert_eq!(ordering.snapshot(), original);

    ordering
        .merge(ExecutionState {
            high_water: 5,
            entries: vec![
                entry(1, false),
                entry(2, false),
                entry(3, false),
                entry(5, true),
            ],
        })
        .unwrap();
    let merged = ordering.snapshot();
    assert_eq!(merged.high_water, 9);
    assert_eq!(
        merged
            .entries
            .iter()
            .map(|entry| entry.position)
            .collect::<Vec<_>>(),
        [1, 2, 3, 4, 5]
    );
    assert_eq!(merged.entries[0].owner, ExecutionOwner::AdmissionUnknown);
    assert_eq!(
        merged.entries[0].operations[0].disposition,
        Some(EffectDisposition::UnknownEffect)
    );
    assert_eq!(merged.entries[1], original.entries[0]);
    assert_eq!(merged.entries[3], original.entries[1]);
    ordering
        .merge(ExecutionState {
            high_water: 2,
            entries: vec![entry(2, false)],
        })
        .unwrap();
    assert_eq!(ordering.snapshot(), merged);
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "follow one proposal through a live runner race and the successor writer"
)]
async fn a_runner_that_acquires_the_covered_catalog_during_summary_defers_the_same_proposal() {
    use owlagent_harness::tools::{CatalogDependency, EffectOwner, ExecutionState, ThreadOrdering};
    use owlagent_model::testing::StepBarrier;
    for case in ["settled", "stale", "unrelated", "authority"] {
        let (mut pause, waiter) = StepBarrier::pair();
        let mut summarization = vec![Step::Pause(waiter)];
        summarization.extend(turn("short result"));
        let model = Arc::new(ScriptedModel::from_steps([
            overflow(),
            summarization,
            turn("recovered latest"),
            turn("new input after settlement"),
        ]));
        let host = TestHost::new(model);
        let (state, manifest) = fixture_state("defer", None);
        let source = publish(&host, state, manifest).await;
        let scope = &source.state().history.scope;
        let ordering = Arc::new(ThreadOrdering::new(
            scope.thread_id.clone(),
            Arc::new(|_, _| true),
        ));
        let active = retained_entry(scope.clone(), false);
        let dependency = CatalogDependency {
            admission: active.admission.clone(),
            execution: active.execution.clone().unwrap(),
            response: ResponseId::new(if case == "unrelated" {
                "unrelated"
            } else {
                "old-response"
            }),
        };
        ordering.register_catalog_dependency(dependency.clone());
        let config = summary();
        let bindings = TestHost::authorize_bindings(
            host.successor_bindings(&source)
                .unwrap()
                .0
                .with_thread_ordering(ordering.clone())
                .with_compaction(config.clone()),
            Arc::new({
                let ordering = ordering.clone();
                let active = active.clone();
                move |_, action| {
                    if case == "authority"
                        && matches!(action, owlagent_harness::run::RunUse::ApplyCompaction(_))
                    {
                        ordering
                            .merge(ExecutionState {
                                high_water: 1,
                                entries: vec![active.clone()],
                            })
                            .unwrap();
                    }
                    true
                }
            }),
        );
        let run = tokio::spawn(
            agent()
                .resume(request(source.clone(), "latest"))
                .host(bindings),
        );
        pause.arrived().await.unwrap();
        if case != "authority" {
            ordering
                .merge(ExecutionState {
                    high_water: 1,
                    entries: vec![active],
                })
                .unwrap();
        }
        assert!(pause.release());
        let first = run.await.unwrap().unwrap();
        if case == "unrelated" {
            assert_eq!(first.outcome.disposition(), &RunDisposition::Completed);
            let current = first.checkpoint.latest_candidate().unwrap();
            assert_eq!(current.state().context.as_ref().unwrap().receipts.len(), 1);
            assert_eq!(host.evidence().admissions.len(), 3);
            continue;
        }
        assert!(
            matches!(first.outcome.disposition(), RunDisposition::Failed(failure) if failure.code == "context_compaction_runner_busy")
        );
        let mut deferred = first.checkpoint.latest_candidate().unwrap();
        let context = deferred.state().context.as_ref().unwrap();
        assert!(context.receipts.is_empty());
        let patch_id = context.deferred.as_ref().unwrap().patch_id.clone();
        if case == "settled" {
            let blocked = agent()
                .resume(RestoreRequest::new(deferred.clone()))
                .host(
                    host.successor_bindings(&deferred)
                        .unwrap()
                        .0
                        .with_thread_ordering(ordering),
                )
                .await
                .unwrap();
            assert!(
                matches!(blocked.outcome.disposition(), RunDisposition::Failed(failure) if failure.code == "context_compaction_runner_busy"),
                "{:?}",
                blocked.outcome.disposition()
            );
            assert_eq!(host.evidence().admissions.len(), 2);
            deferred = blocked.checkpoint.latest_candidate().unwrap();
            assert!(
                deferred
                    .state()
                    .context
                    .as_ref()
                    .unwrap()
                    .receipts
                    .is_empty()
            );
            assert_eq!(
                deferred
                    .state()
                    .context
                    .as_ref()
                    .unwrap()
                    .deferred
                    .as_ref()
                    .unwrap()
                    .patch_id,
                patch_id
            );
        }
        let settled = Arc::new(ThreadOrdering::new(
            scope.thread_id.clone(),
            Arc::new(|_, _| true),
        ));
        let mut entries = vec![retained_entry(scope.clone(), true)];
        if case == "stale" {
            let mut revised = retained_entry(scope.clone(), true);
            revised.position = 2;
            if let EffectOwner::Tool { occurrence, .. } = &mut revised.admission.owner {
                occurrence.call.response_id = ResponseId::new("old-response");
            }
            revised.operations[0].operation = owlagent_core::OperationId::new("covered-decision");
            revised.execution = Some(owlagent_core::ExecutionId::new("covered-execution"));
            entries.push(revised);
        }
        settled
            .merge(ExecutionState {
                high_water: entries.len() as u64,
                entries,
            })
            .unwrap();
        settled.register_catalog_dependency(dependency);
        let resumed = agent()
            .resume(request(deferred.clone(), "later"))
            .host(
                host.successor_bindings(&deferred)
                    .unwrap()
                    .0
                    .with_compaction(config)
                    .with_thread_ordering(settled),
            )
            .await
            .unwrap();
        assert_eq!(resumed.outcome.disposition(), &RunDisposition::Completed);
        let cut = resumed.checkpoint.latest_candidate().unwrap();
        let state = cut.state().context.as_ref().unwrap();
        assert!(state.deferred.is_none());
        if case == "stale" {
            assert!(!state.receipts.contains_key(&patch_id));
            assert_eq!(
                &cut.state().history.messages[..2],
                &deferred.state().history.messages[..2]
            );
            assert_eq!(host.evidence().admissions.len(), 3);
            continue;
        }
        assert!(state.receipts.contains_key(&patch_id));
        assert_eq!(
            host.evidence()
                .admissions
                .iter()
                .map(|item| item.reason)
                .collect::<Vec<_>>(),
            [
                NewGenerationReason::Primary,
                NewGenerationReason::Compaction,
                NewGenerationReason::Recovery,
                NewGenerationReason::Primary
            ],
        );
        for expected in ["latest", "later"] {
            assert_eq!(
                cut.incorporated_inputs()
                    .iter()
                    .filter(|key| key.input_id.as_str() == expected)
                    .count(),
                1
            );
        }
    }
}

struct RejectSummaryReport;

impl owlagent_harness::usage::UsageDeltaReporter for RejectSummaryReport {
    fn report_delta(
        &self,
        writer: owlagent_core::RunId,
        after_sequence: u64,
        scope: owlagent_core::UsageScope,
        records: Vec<owlagent_core::ModelUsageRecord>,
    ) -> BoxFuture<'_, Result<owlagent_harness::usage::UsageAck, SafeFailure>> {
        Box::pin(ready(
            if records
                .iter()
                .any(|record| record.source == ModelUsageSource::Compaction)
            {
                Err(SafeFailure {
                    kind: ErrorKind::StateOrIntegrity,
                    code: "summary_report_rejected".into(),
                    message: "Rejected".into(),
                    correlation: None,
                    retry_hint: None,
                    effect: None,
                })
            } else {
                Ok(owlagent_harness::usage::UsageAck {
                    writer,
                    after_sequence,
                    scope,
                })
            },
        ))
    }
}

#[tokio::test]
async fn summary_reporting_failure_cannot_publish_or_spend_loss_allowance() {
    let model = Arc::new(ScriptedModel::from_steps([overflow(), overflow()]));
    let host = TestHost::new(model);
    let (state, manifest) = fixture_state("report-failed", None);
    let cut = publish(&host, state, manifest).await;
    let failed = agent()
        .resume(request(cut.clone(), "latest"))
        .host(
            host.successor_bindings(&cut)
                .unwrap()
                .0
                .with_compaction(summary())
                .with_usage_delta_reporter(Arc::new(RejectSummaryReport)),
        )
        .await
        .unwrap();
    assert!(
        matches!(failed.outcome.disposition(), RunDisposition::Failed(failure) if failure.code == "usage_report_failed")
    );
    let current = failed.checkpoint.latest_candidate().unwrap();
    let context = current.state().context.as_ref().unwrap();
    assert!(context.receipts.is_empty());
    assert!(!context.recovery.as_ref().unwrap().lossy_consumed);
    assert_eq!(host.evidence().admissions.len(), 2);
}

#[tokio::test]
async fn cancelled_or_timed_out_summary_cannot_open_the_loss_allowance() {
    use owlagent_model::testing::StepBarrier;

    for cancel_summary in [false, true] {
        let (mut pause, waiting) = StepBarrier::pair();
        let model = Arc::new(ScriptedModel::from_steps([
            overflow(),
            vec![Step::Pause(waiting)],
        ]));
        let host = TestHost::new(model.clone());
        let (state, manifest) = fixture_state("stop-summary", None);
        let source = publish(&host, state, manifest).await;
        let (bindings, cancel) = host.successor_bindings(&source).unwrap();
        let config = CompactionBinding {
            summary_timeout: Some(if cancel_summary {
                Duration::from_secs(5)
            } else {
                Duration::from_millis(100)
            }),
            ..Default::default()
        };
        let run = tokio::spawn(
            agent()
                .resume(request(source, "latest"))
                .host(bindings.with_compaction(config)),
        );
        pause.arrived().await.unwrap();
        if cancel_summary {
            cancel.cancel();
        }
        let result = run.await.unwrap().unwrap();
        if cancel_summary {
            assert_eq!(result.outcome.disposition(), &RunDisposition::Cancelled);
        } else {
            assert!(matches!(
                result.outcome.disposition(),
                RunDisposition::Failed(_)
            ));
        }
        assert_eq!(model.received().len(), 2);
        assert!(host.checkpoints().retained().iter().all(|cut| {
            cut.state().retired.is_empty()
                && cut.state().context.as_ref().is_none_or(|state| {
                    state.receipts.is_empty()
                        && state
                            .recovery
                            .as_ref()
                            .is_none_or(|scope| !scope.lossy_consumed)
                })
        }));
    }
}

#[derive(Clone)]
struct RejectSummaryAdmission(TestHost, &'static str);

impl GenerationAdmission for RejectSummaryAdmission {
    fn admit(
        &self,
        request: owlagent_model::GenerationAdmissionRequest,
    ) -> BoxFuture<'_, Result<owlagent_model::AdmittedGeneration, SafeFailure>> {
        if request.reason == NewGenerationReason::Compaction {
            return Box::pin(ready(Err(SafeFailure {
                kind: ErrorKind::InputOrBinding,
                code: self.1.into(),
                message: "Fixture denied the summary generation.".into(),
                correlation: None,
                retry_hint: None,
                effect: None,
            })));
        }
        self.0.admit(request)
    }
}

#[tokio::test]
async fn summary_admission_refusal_does_not_dispatch_or_apply_a_patch() {
    for (reason, expected) in [
        ("summary_check_denied", "model_call_check_failed"),
        ("usage_limit_exceeded", "usage_limit_exceeded"),
    ] {
        let model = Arc::new(ScriptedModel::from_steps([overflow(), overflow()]));
        let host = TestHost::new(model.clone());
        let (state, manifest) = fixture_state("summary-denied", None);
        let source = publish(&host, state, manifest).await;
        let (bindings, _) = host.successor_bindings(&source).unwrap();
        let result = agent()
            .resume(request(source, "latest"))
            .host(
                bindings
                    .with_generation_admission(Arc::new(RejectSummaryAdmission(
                        host.clone(),
                        reason,
                    )))
                    .with_compaction(summary()),
            )
            .await
            .unwrap();
        assert!(
            matches!(result.outcome.disposition(), RunDisposition::Failed(failure) if failure.code == expected)
        );
        assert_eq!(model.received().len(), 1);
        let cut = result.checkpoint.latest_candidate().unwrap();
        let context = cut.state().context.as_ref().unwrap();
        assert_eq!(cut.state().retired, []);
        assert!(context.receipts.is_empty());
        assert!(!context.recovery.as_ref().unwrap().lossy_consumed);
    }
}

#[tokio::test]
async fn accepted_primary_closes_one_recovery_decision_and_allows_a_new_one() {
    let model = Arc::new(ScriptedModel::from_steps([
        overflow(),
        overflow(),
        turn("accepted first"),
        overflow(),
        overflow(),
        turn("accepted second"),
    ]));
    let host = TestHost::new(model);
    let (state, manifest) = fixture_state("loss-renewal", None);
    let mut cut = publish(&host, state, manifest).await;
    for latest in ["first overflow", "second overflow"] {
        let result = agent()
            .resume(request(cut.clone(), latest))
            .host(
                host.successor_bindings(&cut)
                    .unwrap()
                    .0
                    .with_compaction(summary()),
            )
            .await
            .unwrap();
        assert_eq!(result.outcome.disposition(), &RunDisposition::Completed);
        cut = result.checkpoint.latest_candidate().unwrap();
        assert!(cut.state().context.as_ref().unwrap().recovery.is_none());
    }
    let decisions: BTreeSet<_> = host
        .checkpoints()
        .retained()
        .iter()
        .filter_map(|cut| {
            let recovery = cut.state().context.as_ref()?.recovery.as_ref()?;
            recovery
                .lossy_consumed
                .then(|| recovery.decision_id.clone())
        })
        .collect();
    assert_eq!(decisions.len(), 2);
    assert_eq!(cut.state().context.as_ref().unwrap().receipts.len(), 2);
}

#[tokio::test]
async fn a_local_budget_estimate_cannot_unlock_lossy_compaction() {
    let model = Arc::new(ScriptedModel::from_steps([overflow()]));
    let host = TestHost::new(model.clone());
    let (state, manifest) = fixture_state("local-estimate", None);
    let cut = publish(&host, state, manifest).await;
    let bindings = host
        .successor_bindings(&cut)
        .unwrap()
        .0
        .with_compaction(summary())
        .with_request_context(RequestContext {
            budget: Some(owlagent_harness::run::ContextBudget::Characters { input_limit: 500 }),
            ..Default::default()
        });
    let result = agent()
        .resume(request(cut, "required latest"))
        .host(bindings)
        .await
        .unwrap();
    assert!(
        matches!(result.outcome.disposition(), RunDisposition::Failed(failure) if failure.code == "context_summary_exhausted")
    );
    let current = result.checkpoint.latest_candidate().unwrap();
    assert_eq!(current.state().retired, []);
    assert!(current.state().context.is_none());
    assert_eq!(
        host.evidence()
            .admissions
            .iter()
            .map(|admission| admission.reason)
            .collect::<Vec<_>>(),
        [NewGenerationReason::Compaction]
    );
}

#[tokio::test]
async fn openai_trim_follows_emitted_order_and_keeps_unemitted_instructions() {
    use ContextRetention::{Obsolete, Required};
    use InstructionStability::{AppendOnChange, Dynamic, Static};
    let cases: [(&str, &[TrimBlock], &[&str], usize); 3] = [
        (
            "responses",
            &[
                ("obsolete", "developer", Static, Obsolete { priority: 0 }),
                ("request local", "developer", Dynamic, Required),
                ("retained", "system", Static, Required),
            ],
            &["retained", "request local"],
            2,
        ),
        (
            "responses",
            &[
                ("", "developer", Static, Required),
                ("keep", "developer", Static, Required),
                ("stale", "developer", Static, Obsolete { priority: 0 }),
            ],
            &["keep", ""],
            2,
        ),
        (
            "openai-compatible",
            &[
                ("obsolete", "developer", Static, Obsolete { priority: 0 }),
                ("append", "system", AppendOnChange, Required),
                ("dynamic", "developer", Dynamic, Required),
                ("static", "system", Static, Required),
            ],
            &["static", "append", "dynamic"],
            3,
        ),
    ];
    for (api_family, blocks, repaired, max) in cases {
        check_responses_trim(api_family, blocks, repaired, max).await;
    }
}

type TrimBlock = (
    &'static str,
    &'static str,
    InstructionStability,
    ContextRetention,
);

async fn check_responses_trim(
    api_family: &str,
    blocks: &'static [TrimBlock],
    repaired: &'static [&'static str],
    max: usize,
) {
    use owlagent_model::Support;
    let mut profile = fixture_profile();
    profile.route.dialect = "openai".into();
    profile.route.origin.adapter = "openai".into();
    profile.route.origin.api_family = api_family.into();
    profile.capabilities.http = Support::Yes;
    profile.capabilities.request_local_instructions = Support::Yes;
    let openai = OpenAiResponses::bind(
        profile.clone(),
        "https://api.example.com/responses",
        ResponsesOptions::default(),
        &EndpointPolicy::default(),
        TransportLimits::default(),
        Arc::new(StaticApiKey::new("test-only").unwrap()),
    )
    .unwrap();
    let model = Arc::new(DirectModel {
        profile,
        sends: AtomicUsize::new(0),
        repairs: AtomicUsize::new(0),
        exact: true,
        reject_again: false,
        rejection: Rejection::InputCount { max: Some(max) },
        openai: Some(ResponsesTrim {
            model: openai,
            initial: blocks.iter().map(|block| block.0).collect(),
            repaired,
        }),
    });
    let host = TestHost::new(model.clone());
    let binding = RequestContext {
        capture: Some(Arc::new(move |_, _| {
            Ok(ContextContribution {
                instructions: blocks
                    .iter()
                    .copied()
                    .enumerate()
                    .map(
                        |(position, (text, role, stability, retention))| InstructionBlock {
                            stable_id: format!("block:{position}"),
                            text: text.into(),
                            role: Some(role.into()),
                            stability,
                            retention,
                            placement: InstructionPlacement {
                                position: i32::try_from(position).unwrap(),
                                exclusive: false,
                            },
                        },
                    )
                    .collect(),
                data: Vec::new(),
            })
        })),
        ..Default::default()
    };
    let result = Box::pin(
        agent()
            .run(input("trim"))
            .host(host.bindings().0.with_request_context(binding)),
    )
    .await
    .unwrap();
    assert_eq!(result.outcome.disposition(), &RunDisposition::Completed);
    assert_eq!(model.sends.load(Ordering::SeqCst), 2);
    let evidence = host.evidence();
    let [first, trim] = evidence.admissions.as_slice() else {
        panic!("initial and trim admissions")
    };
    assert_eq!(trim.reason, NewGenerationReason::Trim);
    assert_eq!(first.binding.attempt, trim.binding.attempt);
    assert_ne!(first.binding.contribution, trim.binding.contribution);
}

#[tokio::test]
async fn patch_receipts_record_the_installation_frontier_for_each_suffix() {
    let initial_host = TestHost::new(Arc::new(ScriptedModel::from_steps([])));
    let (state, manifest) = fixture_state("receipt-result", None);
    let source = publish(&initial_host, state, manifest).await;
    let patch = Arc::new(
        source
            .capture_compaction("same-proposal".into(), 2, replacement("summary"), None)
            .await
            .unwrap(),
    );
    let mut receipts = Vec::new();
    for suffix in ["alpha suffix", "beta suffix"] {
        let host = TestHost::new(Arc::new(ScriptedModel::from_steps([turn("new answer")])));
        let (mut state, mut incorporated) = fixture_state("receipt-result", None);
        let accepted = input("already incorporated");
        incorporated.push(accepted.key.clone());
        state.history.messages.extend([
            Message::Request(ModelRequest {
                parts: vec![RequestPart::UserInput {
                    input: accepted.key,
                    content: accepted.content,
                    annotations: BTreeMap::new(),
                }],
                annotations: BTreeMap::new(),
            }),
            Message::Response(ModelResponse {
                id: ResponseId::new("suffix-response"),
                provider_response_id: None,
                status: ResponseStatus::Accepted,
                parts: vec![ResponsePart::Content(Content::Text(suffix.into()))],
                annotations: BTreeMap::new(),
            }),
        ]);
        let cut = publish(&host, state, incorporated).await;
        let mut restore = request(cut.clone(), "new input");
        restore.compaction = Some(patch.clone());
        let result = agent()
            .resume(restore)
            .host(host.successor_bindings(&cut).unwrap().0)
            .await
            .unwrap();
        assert_eq!(result.outcome.disposition(), &RunDisposition::Completed);
        let latest = result.checkpoint.latest_candidate().unwrap();
        let receipt = &latest.state().context.as_ref().unwrap().receipts[&patch.patch_id];
        assert_eq!(receipt.basis, patch.basis);
        assert_eq!(receipt.result_message_count, 3);
        receipts.push(receipt.clone());
    }
    assert_eq!(receipts[0].fingerprint, receipts[1].fingerprint);
    assert_ne!(
        receipts[0].result_frontier_digest,
        receipts[1].result_frontier_digest
    );
}

fn grouped_tool_turn(ids: &[u32]) -> Vec<Step> {
    use owlagent_model::PartValue;
    let mut turn = Vec::new();
    for &id in ids {
        turn.push(Step::Emit(ProviderEvent::PartStart {
            id,
            kind: PartKind::FunctionCall {
                name: "known".into(),
                provider_call_id: None,
            },
        }));
        turn.push(Step::Emit(ProviderEvent::PartEnd {
            id,
            value: Some(PartValue::Arguments("{}".into())),
        }));
    }
    turn.push(Step::Emit(finish(FinishReason::ToolRequest)));
    turn
}

#[tokio::test]
async fn one_semantic_input_survives_compaction_between_complete_tool_batches() {
    use owlagent_harness::{
        testing::TestExecution,
        tools::{Tool, ToolDeclaration},
    };
    let model = Arc::new(ScriptedModel::from_steps([
        grouped_tool_turn(&[10]),
        grouped_tool_turn(&[20, 21]),
        overflow(),
        turn("older batch summarized"),
        turn("completed"),
    ]));
    let host =
        TestHost::new(model.clone()).with_execution(Arc::new(TestExecution::default()), false);
    let agent = AgentBuilder::new("compact-tool-rounds")
        .output(OutputContract::text())
        .unpriced()
        .tool(Tool::raw_standalone(
            ToolDeclaration::new("known", serde_json::json!({"type":"object"})),
            Ok::<_, SafeFailure>,
            None,
            |_: serde_json::Value, _| Box::pin(async { Ok(()) }),
            |()| Ok(vec![Content::Text("tool result".repeat(20))]),
        ))
        .build()
        .unwrap();
    let semantic = input("semantic-once");
    let result = agent
        .run(semantic.clone())
        .host(host.bindings().0.with_compaction(summary()))
        .await
        .unwrap();
    assert_eq!(result.outcome.disposition(), &RunDisposition::Completed);
    let calls = host
        .evidence()
        .admissions
        .into_iter()
        .map(|entry| entry.reason)
        .collect::<Vec<_>>();
    assert_eq!(
        calls,
        [
            NewGenerationReason::Primary,
            NewGenerationReason::Primary,
            NewGenerationReason::Primary,
            NewGenerationReason::Compaction,
            NewGenerationReason::Recovery
        ]
    );
    let received = model.received();
    let before = &received[2].0.history().messages;
    let summary = &received[3].0.history().messages;
    let recovered = &received[4].0.history().messages;
    assert_eq!(
        &recovered[recovered.len() - 2..],
        &before[before.len() - 2..]
    );
    let Message::Request(request) = recovered.last().unwrap() else {
        panic!("recent reply batch")
    };
    assert!(matches!(
        request.parts.as_slice(),
        [RequestPart::ToolReturn(_), RequestPart::ToolReturn(_)]
    ));
    let matching_input = |part: &&RequestPart| matches!(part, RequestPart::UserInput { input, content, .. } if input == &semantic.key && content == &semantic.content);
    let count = recovered
        .iter()
        .filter_map(|message| match message {
            Message::Request(request) => Some(&request.parts),
            Message::Response(_) => None,
        })
        .flatten()
        .filter(matching_input)
        .count();
    assert_eq!(count, 1);
    assert!(
        !serde_json::to_string(summary)
            .unwrap()
            .contains("semantic-once")
    );
}

#[tokio::test]
async fn fresh_suppression_covers_primary_summary_and_recovery_without_erasing_audit_identity() {
    use owlagent_core::ContinuationSource;
    use owlagent_harness::run::RunUse;
    let model = Arc::new(ScriptedModel::from_steps([
        overflow(),
        turn("safe summary"),
        turn("ok"),
    ]));
    let host = TestHost::new(model.clone());
    let (mut state, manifest) = fixture_state("fresh-audit", None);
    let Message::Request(first) = &mut state.history.messages[0] else {
        unreachable!()
    };
    let RequestPart::UserInput { content, .. } = &mut first.parts[0] else {
        unreachable!()
    };
    *content = vec![Content::Text("unrepeatable-secret".into())];
    state.history.messages.insert(
        1,
        Message::Request(ModelRequest {
            parts: vec![RequestPart::Continuation {
                source: ContinuationSource::Driver,
                reason: "primary_recovery_after_disclosure".into(),
                context: vec![Content::Text("safe continuation".into())],
                annotations: BTreeMap::new(),
            }],
            annotations: BTreeMap::new(),
        }),
    );
    let cut = publish(&host, state, manifest.clone()).await;
    let crossing = CompactionReplacement {
        input_sources: BTreeSet::new(),
        response_sources: BTreeSet::new(),
        ..replacement("crossing")
    };
    assert!(
        cut.capture_compaction("crossing".into(), 1, crossing, None)
            .await
            .is_err()
    );
    let mut replays = replacement("replay");
    replays.replay.insert(manifest[0].clone());
    assert!(
        cut.capture_compaction("replay".into(), 3, replays, None)
            .await
            .is_err()
    );
    let checked = Arc::new(AtomicUsize::new(0));
    let verified = checked.clone();
    let original_key = manifest[0].clone();
    let bindings = TestHost::authorize_bindings(
        host.successor_bindings(&cut)
            .unwrap()
            .0
            .with_compaction(summary()),
        Arc::new(move |_, action| {
            if let RunUse::CompactionSummary(patch) = action {
                assert_eq!(patch.prefix_count, 3);
                assert!(patch.dependencies.inputs.contains(&original_key));
                assert!(!patch.replacement.replay.contains(&original_key));
                verified.fetch_add(1, Ordering::SeqCst);
            }
            true
        }),
    );
    let result = agent()
        .resume(request(cut.clone(), "next"))
        .host(bindings)
        .await
        .unwrap();
    assert_eq!(result.outcome.disposition(), &RunDisposition::Completed);
    assert_eq!(checked.load(Ordering::SeqCst), 1);
    assert!(
        matches!(&cut.state().history.messages[0], Message::Request(request) if matches!(&request.parts[0], RequestPart::UserInput { input, content, .. } if input == &manifest[0] && content == &vec![Content::Text("unrepeatable-secret".into())]))
    );
    let received = model.received();
    assert_eq!(received.len(), 3);
    for (prepared, _) in received {
        assert!(
            !serde_json::to_string(&prepared.history().messages)
                .unwrap()
                .contains("unrepeatable-secret")
        );
    }
}

#[tokio::test]
async fn window_recovery_includes_queued_steering_accepted_during_summary() {
    use owlagent_core::{InputId, InputKey, InputSource, SubmissionId};
    use owlagent_harness::steering::{HandoffMode, SteeringAdmission, SteeringOptions};
    use owlagent_model::testing::StepBarrier;

    let (mut pause, waiter) = StepBarrier::pair();
    let mut summarization = vec![Step::Pause(waiter)];
    summarization.extend(turn("short summary"));
    let model = Arc::new(ScriptedModel::from_steps([
        overflow(),
        summarization,
        turn("recovered with steering"),
    ]));
    let host = TestHost::new(model.clone());
    let (state, manifest) = fixture_state("steer-recover", None);
    let source = publish(&host, state, manifest).await;
    let checkpoints = host.checkpoints();
    let bindings = host
        .successor_bindings(&source)
        .unwrap()
        .0
        .with_compaction(summary());
    let writer = bindings.identity().clone();
    let stream = agent()
        .resume(request(source, "latest"))
        .host(bindings)
        .stream();
    let handle = stream.steering();
    let task = tokio::spawn(stream.collect());
    pause.arrived().await.unwrap();
    let steered = RunInput {
        key: InputKey {
            source: InputSource::new("fixture"),
            input_id: InputId::new("during-summary"),
        },
        content: vec![Content::Text("steer-during-summary-unique".into())],
    };
    let receipt = handle
        .submit(
            SteeringAdmission {
                input: steered.clone(),
                submission_id: SubmissionId::new("sub-during-summary"),
                mode: HandoffMode::Queued,
            },
            SteeringOptions::default(),
            |record| checkpoints.accept_steering(&writer, record),
        )
        .await
        .unwrap();
    assert_eq!(receipt.input, steered.key);
    assert!(pause.release());
    let result = task.await.unwrap().unwrap();
    assert_eq!(result.outcome.disposition(), &RunDisposition::Completed);
    assert_eq!(result.output.as_deref(), Some("recovered with steering"));
    let received = model.received();
    assert_eq!(received.len(), 3);
    let recovery_request = serde_json::to_string(&received[2].0.history().messages).unwrap();
    assert_eq!(
        recovery_request
            .matches("steer-during-summary-unique")
            .count(),
        1
    );
}

#[tokio::test]
async fn live_runner_adding_prefix_catalog_dependency_blocks_compaction_apply() {
    use owlagent_harness::tools::{CatalogDependency, ExecutionState, ThreadOrdering};

    let model = Arc::new(ScriptedModel::from_steps([
        overflow(),
        turn("short summary"),
    ]));
    let host = TestHost::new(model);
    let (state, manifest) = fixture_state("live-catalog-race", None);
    let source = publish(&host, state, manifest).await;
    let scope = &source.state().history.scope;
    let ordering = Arc::new(ThreadOrdering::new(
        scope.thread_id.clone(),
        Arc::new(|_, _| true),
    ));
    let active = retained_entry(scope.clone(), false);
    ordering
        .merge(ExecutionState {
            high_water: 1,
            entries: vec![active.clone()],
        })
        .unwrap();
    let dependency = CatalogDependency {
        admission: active.admission.clone(),
        execution: active.execution.clone().unwrap(),
        response: ResponseId::new("old-response"),
    };
    let bindings = TestHost::authorize_bindings(
        host.successor_bindings(&source)
            .unwrap()
            .0
            .with_thread_ordering(ordering.clone())
            .with_compaction(summary()),
        Arc::new(move |_, action| {
            if matches!(action, owlagent_harness::run::RunUse::ApplyCompaction(_)) {
                ordering.register_catalog_dependency(dependency.clone());
            }
            true
        }),
    );
    let result = agent()
        .resume(request(source, "latest"))
        .host(bindings)
        .await
        .unwrap();
    assert!(
        matches!(result.outcome.disposition(), RunDisposition::Failed(failure) if failure.code == "context_compaction_runner_busy"),
        "{:?}",
        result.outcome.disposition()
    );
    let deferred = result.checkpoint.latest_candidate().unwrap();
    assert!(
        deferred
            .state()
            .context
            .as_ref()
            .unwrap()
            .receipts
            .is_empty()
    );
}

use owlagent_harness::{
    capability::{
        AttemptProjection, Binding, BoundCapability, Call, Capability, CapabilityId, HistoryPatch,
        HookFuture, RequestView, RunView, TextEdit,
    },
    run::{BindContext, ModelRequirements},
};
fn test_instruction(id: &str, text: &str) -> owlagent_harness::run::InstructionBlock {
    use owlagent_harness::run::{ContextRetention, InstructionBlock, InstructionPlacement};
    InstructionBlock {
        stable_id: id.into(),
        placement: InstructionPlacement {
            position: 0,
            exclusive: false,
        },
        role: None,
        stability: owlagent_model::InstructionStability::Static,
        text: text.into(),
        retention: ContextRetention::Required,
    }
}
struct Redact(CapabilityId, Arc<AtomicUsize>);
impl Capability for Redact {
    fn id(&self) -> &CapabilityId {
        &self.0
    }
    fn bind(self: Arc<Self>, _: BindContext<'_>) -> Result<Binding, SafeFailure> {
        Ok(Binding::default().with_hooks(self))
    }
}
impl BoundCapability for Redact {
    fn process_history<'a>(&'a self, view: RunView<'a>) -> HookFuture<'a, Option<HistoryPatch>> {
        assert_eq!(view.history().messages.len(), 1);
        Box::pin(ready(Ok(Some(HistoryPatch {
            fold: None,
            edits: vec![TextEdit {
                message: 0,
                content: 1,
                part: 0,
                expected: "private-value".into(),
                replacement: "redacted-value".into(),
            }],
        }))))
    }
    fn wrap_model<'a>(&'a self, mut call: Call<'a, RequestView>) -> HookFuture<'a> {
        self.1.fetch_add(1, Ordering::SeqCst);
        call.input
            .instructions
            .push(test_instruction("request-only", "request-only"));
        call.input.messages.edits.push(TextEdit {
            message: 0,
            part: 0,
            content: 1,
            expected: "redacted-value".into(),
            replacement: "wire-only".into(),
        });
        call.proceed()
    }
    fn project<'a>(
        &'a self,
        _: RunView<'a>,
        mut projection: AttemptProjection,
    ) -> HookFuture<'a, AttemptProjection> {
        let id = projection.profile().route.model_id.clone();
        projection
            .instructions
            .push(test_instruction("route", &format!("route:{id}")));
        projection.settings.max_output_tokens = Some(if id == "backup" { 73 } else { 91 });
        Box::pin(ready(Ok(projection)))
    }
}
#[tokio::test]
async fn fallback_rebuilds_only_the_wire_projection_and_charges_the_serving_generation() {
    let primary = Arc::new(DirectModel {
        profile: fixture_profile(),
        sends: AtomicUsize::new(0),
        repairs: AtomicUsize::new(0),
        exact: false,
        reject_again: true,
        rejection: Rejection::Availability,
        openai: None,
    });
    let mut backup = fixture_profile();
    backup.route.model_id = "backup".into();
    backup.route.origin.model = Some("backup".into());
    let serving = Arc::new(
        ScriptedModel::from_steps([events("ok").into_iter().map(Step::Emit).collect()])
            .with_profile(backup),
    );
    let fallback = ModelBinding::new(serving.clone(), EgressPolicy::LocalOnly);
    let host = TestHost::new(primary.clone());
    let steps = Arc::new(AtomicUsize::new(0));
    let agent = AgentBuilder::new("fallback")
        .model_requirements(ModelRequirements {
            allowed_overrides: BTreeSet::from([fallback.default_selector()]),
            ..Default::default()
        })
        .capability(Redact(CapabilityId::new("redactor"), steps.clone()))
        .unpriced()
        .build()
        .unwrap();
    let result = agent
        .run(RunInput {
            content: vec![
                Content::Text("keep".into()),
                Content::Text("private-value".into()),
            ],
            ..input("stable-key")
        })
        .host(host.checkpoint_bindings().0.with_fallback_model(fallback))
        .await
        .unwrap();
    assert_eq!(result.outcome.disposition(), &RunDisposition::Completed);
    assert_eq!(primary.sends.load(Ordering::SeqCst), 1);
    assert_eq!(primary.repairs.load(Ordering::SeqCst), 0);
    assert_eq!(steps.load(Ordering::SeqCst), 1);
    let sent = serving.received();
    assert_eq!(sent.len(), 1);
    let wire = format!("{:?}", sent[0].0.instructions());
    assert!(wire.contains("request-only") && wire.contains("route:backup"));
    assert!(!wire.contains("route:test-model"));
    assert_eq!(sent[0].0.settings().max_output_tokens, Some(73));
    assert!(format!("{:?}", sent[0].0.history()).contains("wire-only"));
    let cut = result.checkpoint.latest_candidate().unwrap();
    let history = serde_json::to_string(&cut.state().history).unwrap();
    assert!(history.contains("redacted-value"));
    assert!(!history.contains("private-value") && !history.contains("request-only"));
    let evidence = host.evidence();
    let [first, second] = &evidence.admissions[..] else {
        panic!("expected two admissions")
    };
    assert_eq!(first.binding.attempt, second.binding.attempt);
    assert_ne!(first.binding.contribution, second.binding.contribution);
    assert_eq!(second.reason, NewGenerationReason::Fallback);
    assert_eq!(result.usage.requests, 1);
}

#[tokio::test]
async fn fallback_reaches_third_route_after_two_predispatch_rejections() {
    let rejecting = |id: &str| {
        let mut profile = fixture_profile();
        profile.route.model_id = id.into();
        profile.route.origin.model = Some(id.into());
        Arc::new(DirectModel {
            profile,
            sends: AtomicUsize::new(0),
            repairs: AtomicUsize::new(0),
            exact: false,
            reject_again: true,
            rejection: Rejection::Availability,
            openai: None,
        })
    };
    let a = rejecting("a");
    let b = rejecting("b");
    let mut profile = fixture_profile();
    profile.route.model_id = "c".into();
    profile.route.origin.model = Some("c".into());
    let c = Arc::new(ScriptedModel::from_steps([turn("third")]).with_profile(profile));
    let b_binding = ModelBinding::new(b.clone(), EgressPolicy::LocalOnly);
    let c_binding = ModelBinding::new(c.clone(), EgressPolicy::LocalOnly);
    let agent = AgentBuilder::new("multi-hop")
        .model_requirements(ModelRequirements {
            allowed_overrides: [b_binding.default_selector(), c_binding.default_selector()].into(),
            ..Default::default()
        })
        .unpriced()
        .build()
        .unwrap();
    let host = TestHost::new(a.clone());
    let result = agent
        .run(input("multi-hop"))
        .host(
            host.bindings()
                .0
                .with_fallback_model(b_binding)
                .with_fallback_model(c_binding),
        )
        .await
        .unwrap();
    assert_eq!(result.outcome.disposition(), &RunDisposition::Completed);
    assert_eq!(a.sends.load(Ordering::SeqCst), 1);
    assert_eq!(b.sends.load(Ordering::SeqCst), 1);
    assert_eq!(c.received().len(), 1);
    assert_eq!(result.usage.requests, 1);
    let evidence = host.evidence();
    assert_eq!(
        evidence
            .admissions
            .iter()
            .map(|entry| entry.binding.route.model_id.as_str())
            .collect::<Vec<_>>(),
        ["a", "b", "c"]
    );
}

#[tokio::test]
async fn detached_text_replay_is_opt_in_and_separately_admitted() {
    use owlagent_core::{PrivateNetworkAccess, RunId};
    use owlagent_harness::run::TextReplayBindings;
    use owlagent_model::ToolChoice;

    let source = TestHost::new(Arc::new(ScriptedModel::from_steps([
        turn("ordinary"),
        turn("settled"),
    ])));
    let agent = agent();
    let ordinary = agent
        .run(input("ordinary request"))
        .host(source.bindings().0)
        .await
        .unwrap();
    assert!(ordinary.settled_text_prefix.is_none());
    let settled = agent
        .run(input("source request"))
        .host(source.bindings().0.with_settled_text_prefix())
        .await
        .unwrap();
    let replay_model = Arc::new(ScriptedModel::from_steps([turn("suggestion")]));
    let replay_host = TestHost::new(replay_model.clone());
    let replay = settled
        .settled_text_prefix
        .unwrap()
        .replay(
            "Predict the next input".into(),
            TextReplayBindings {
                run: RunId::new("prediction-run"),
                model: ModelBinding::new(replay_model.clone(), EgressPolicy::LocalOnly),
                admission: &replay_host,
                cancellation: CancellationToken::new(),
                allowed_hosts: None,
                private_network_access: PrivateNetworkAccess::Deny,
            },
        )
        .await
        .unwrap();
    assert_eq!(replay.text.unwrap(), "suggestion");
    assert!(replay.evidence.is_some());
    let requests = replay_model.received();
    let request = &requests[0].0;
    assert_eq!(request.settings().tool_choice, Some(ToolChoice::None));
    assert_eq!(request.tools(), []);
    let history = format!("{:?}", request.history());
    assert!(
        history.contains("source request")
            && history.contains("settled")
            && history.contains("Predict the next input")
    );
    let evidence = replay_host.evidence();
    assert_eq!(evidence.admissions.len(), 1);
    assert_eq!(
        evidence.admissions[0].reason,
        NewGenerationReason::Prediction
    );
    assert_eq!(
        evidence.admissions[0].binding.run,
        RunId::new("prediction-run")
    );
}

#[tokio::test]
async fn settled_text_prefix_rejects_a_provider_session() {
    let mut profile = owlagent_model::testing::fixture_profile();
    profile.route.origin.session = Some("provider-session".into());
    let source = TestHost::new(Arc::new(
        ScriptedModel::from_steps([turn("settled")]).with_profile(profile),
    ));
    let settled = agent()
        .run(input("source request"))
        .host(source.bindings().0.with_settled_text_prefix())
        .await
        .unwrap();
    assert_eq!(settled.outcome.disposition(), &RunDisposition::Completed);
    assert!(settled.settled_text_prefix.is_none());
}

#[tokio::test]
async fn double_overflow_rebuilds_the_active_task_under_budget_and_retains_wrapped_evidence() {
    use owlagent_harness::run::ContextRecoveryOptions;

    let model = Arc::new(ScriptedModel::from_steps([
        overflow(),
        overflow(),
        turn("recovered"),
    ]));
    let host = TestHost::new(model.clone());
    let (state, manifest) = fixture_state("bounded-recovery", None);
    let source = publish(&host, state, manifest).await;
    let directory = tempfile::tempdir().unwrap();
    let mut latest = input("active-task");
    latest.content = vec![Content::Text(format!(
        "BEGIN CURRENT TASK {} END CURRENT TASK",
        "界".repeat(10_000)
    ))];
    let result = agent()
        .resume(RestoreRequest::new(source.clone()).with_input(latest.clone()))
        .host(
            host.successor_bindings(&source)
                .unwrap()
                .0
                .with_compaction(summary())
                .with_context_recovery(ContextRecoveryOptions {
                    max_characters: 2_048,
                    retained_history_directory: Some(directory.path().into()),
                }),
        )
        .await
        .unwrap();
    assert_eq!(result.outcome.disposition(), &RunDisposition::Completed);
    let received = model.received();
    assert_eq!(received.len(), 3);
    assert_eq!(
        host.evidence().admissions[1].reason,
        NewGenerationReason::Compaction
    );
    let recovered = received[2].0.history();
    assert_eq!(recovered.messages.len(), 1);
    let Message::Request(request) = &recovered.messages[0] else {
        panic!("recovery request")
    };
    let [
        RequestPart::UserInput {
            input,
            content,
            annotations,
        },
    ] = request.parts.as_slice()
    else {
        panic!("recovery input")
    };
    assert_eq!(input, &latest.key);
    assert_eq!(annotations["owlagent.input_provenance"]["kind"], "recovery");
    let [Content::Text(prompt)] = content.as_slice() else {
        panic!("recovery text")
    };
    assert!(prompt.chars().count() <= 2_048);
    assert!(prompt.contains("BEGIN CURRENT TASK") && prompt.contains("END CURRENT TASK"));
    assert!(prompt.contains("Retained history:") && prompt.contains("[... truncated ...]"));
    let mut retained = std::fs::read_dir(directory.path()).unwrap();
    let evidence = std::fs::read_to_string(retained.next().unwrap().unwrap().path()).unwrap();
    assert!(retained.next().is_none());
    assert!(evidence.lines().all(|line| line.chars().count() <= 1_000));
    assert!(evidence.contains("BEGIN CURRENT TASK") && evidence.contains("END CURRENT TASK"));
}

fn usage(tokens: u64) -> Step {
    Step::Emit(ProviderEvent::Usage(owlagent_core::UsageUpdate {
        position: 1,
        mode: owlagent_core::UsageUpdateMode::Cumulative,
        usage: owlagent_core::RequestUsage {
            counts: owlagent_core::Usage {
                input_tokens: Some(tokens),
                output_tokens: Some(2),
                ..Default::default()
            },
            ..Default::default()
        },
    }))
}

fn operator(model: Arc<ScriptedModel>) -> owlagent_harness::run::CompactionOperator<'static> {
    use owlagent_harness::run::{CompactionOperator, CompactionTarget};
    CompactionOperator::new(
        CompactionTarget::new(ModelBinding::new(model, EgressPolicy::LocalOnly)),
        Duration::from_secs(15),
    )
}

fn background_agent() -> Agent<(), String> {
    use owlagent_harness::tools::{Tool, ToolDeclaration};
    AgentBuilder::new("background-compaction")
        .output(OutputContract::text())
        .unpriced()
        .tool(Tool::raw_standalone(
            ToolDeclaration::new("known", json!({"type":"object"})),
            Ok::<_, SafeFailure>,
            None,
            |_: serde_json::Value, _| Box::pin(async { Ok(()) }),
            |()| Ok(vec![Content::Text("latest tool result".into())]),
        ))
        .build()
        .unwrap()
}

#[tokio::test]
async fn soft_watermark_overlaps_the_next_round_but_hard_watermark_joins_and_preserves_its_suffix()
{
    use owlagent_model::testing::StepBarrier;
    let (mut summary_started, summary_pause) = StepBarrier::pair();
    let (mut next_started, next_pause) = StepBarrier::pair();
    let (mut final_started, final_pause) = StepBarrier::pair();
    let mut profile = fixture_profile();
    profile.capabilities.context_limit = Some(1_000);
    let first = vec![usage(900)]
        .into_iter()
        .chain(grouped_tool_turn(&[11]))
        .collect::<Vec<_>>();
    let second = vec![Step::Pause(next_pause), usage(950)]
        .into_iter()
        .chain(grouped_tool_turn(&[21]))
        .collect::<Vec<_>>();
    let final_turn = vec![Step::Pause(final_pause)]
        .into_iter()
        .chain(turn("completed"))
        .collect::<Vec<_>>();
    let primary =
        Arc::new(ScriptedModel::from_steps([first, second, final_turn]).with_profile(profile));
    let mut summary_profile = fixture_profile();
    summary_profile.route.model_id = "detached-summary".into();
    let summary_steps = vec![Step::Pause(summary_pause)]
        .into_iter()
        .chain(turn("compact prefix"))
        .collect::<Vec<_>>();
    let detached =
        Arc::new(ScriptedModel::from_steps([summary_steps]).with_profile(summary_profile));
    let host =
        TestHost::new(primary.clone()).with_execution(Arc::new(TestExecution::default()), false);
    let (mut state, incorporated) = fixture_state("async-watermark", None);
    state.model_profile = primary.profile().clone();
    let source = publish(&host, state, incorporated).await;
    let mut run = tokio::spawn(
        background_agent()
            .resume(request(source.clone(), "new semantic task"))
            .host(
                host.successor_bindings(&source)
                    .unwrap()
                    .0
                    .with_compaction_operator(operator(detached.clone())),
            ),
    );
    tokio::select! {
        started = summary_started.arrived() => assert!(started.is_ok(), "summary not dispatched"),
        result = &mut run => panic!("run completed before summary dispatch: {:?}", result.unwrap().unwrap().outcome.disposition()),
        () = tokio::time::sleep(Duration::from_secs(3)) => panic!("summary dispatch timed out"),
    }
    tokio::time::timeout(Duration::from_secs(3), async {
        next_started.arrived().await.unwrap();
        assert!(next_started.release());
        assert!(
            tokio::time::timeout(Duration::from_millis(50), final_started.arrived())
                .await
                .is_err()
        );
        assert!(summary_started.release());
        final_started.arrived().await.unwrap();
        assert!(final_started.release());
    })
    .await
    .unwrap();
    let result = run.await.unwrap().unwrap();
    assert_eq!(result.outcome.disposition(), &RunDisposition::Completed);
    let received = primary.received();
    let third = &received[2].0.history().messages;
    assert!(format!("{third:?}").contains("compact prefix"));
    assert!(format!("{third:?}").contains("new semantic task"));
    assert_eq!(third.iter().filter(|item| matches!(item, Message::Request(request) if request.parts.iter().any(|part| matches!(part, RequestPart::ToolReturn(_))))).count(), 2);
    assert_eq!(detached.received().len(), 1);
    assert!(
        result
            .usage_snapshot
            .records
            .iter()
            .any(|record| record.source == ModelUsageSource::Compaction
                && record.model == "detached-summary")
    );
}

#[tokio::test]
async fn finishing_does_not_wait_for_the_soft_watermark_worker() {
    use owlagent_model::testing::StepBarrier;
    let (mut summary_started, summary_pause) = StepBarrier::pair();
    let (mut last_started, last_pause) = StepBarrier::pair();
    let mut profile = fixture_profile();
    profile.capabilities.context_limit = Some(1_000);
    let first = vec![usage(900)]
        .into_iter()
        .chain(grouped_tool_turn(&[11]))
        .collect::<Vec<_>>();
    let last = vec![Step::Pause(last_pause)]
        .into_iter()
        .chain(turn("completed"))
        .collect::<Vec<_>>();
    let primary = Arc::new(ScriptedModel::from_steps([first, last]).with_profile(profile));
    let detached = Arc::new(ScriptedModel::from_steps([vec![Step::Pause(
        summary_pause,
    )]]));
    let host =
        TestHost::new(primary.clone()).with_execution(Arc::new(TestExecution::default()), false);
    let (mut state, incorporated) = fixture_state("async-stop", None);
    state.model_profile = primary.profile().clone();
    let source = publish(&host, state, incorporated).await;
    let mut run = tokio::spawn(
        background_agent()
            .resume(request(source.clone(), "task"))
            .host(
                host.successor_bindings(&source)
                    .unwrap()
                    .0
                    .with_compaction_operator(operator(detached)),
            ),
    );
    tokio::select! {
        started = summary_started.arrived() => assert!(started.is_ok(), "summary not dispatched"),
        result = &mut run => panic!("run completed before summary dispatch: {:?}", result.unwrap().unwrap().outcome.disposition()),
        () = tokio::time::sleep(Duration::from_secs(3)) => panic!("summary dispatch timed out"),
    }
    tokio::time::timeout(Duration::from_secs(3), async {
        last_started.arrived().await.unwrap();
        assert!(last_started.release());
        let result = run.await.unwrap().unwrap();
        assert!(!matches!(result.outcome.disposition(), RunDisposition::Failed(error) if error.code == "run_deadline_elapsed"));
    }).await.unwrap();
}
#[tokio::test]
async fn a_native_rejection_without_a_prefix_or_after_a_successful_summary_gets_one_lossy_rebuild()
{
    for has_prefix in [false, true] {
        let mut turns = vec![overflow()];
        if has_prefix {
            turns.extend([turn("brief"), overflow()]);
        }
        turns.push(turn("recovered"));
        let model = Arc::new(ScriptedModel::from_steps(turns));
        let host = TestHost::new(model.clone());
        let result = if has_prefix {
            let (state, manifest) = fixture_state("after-summary", None);
            let source = publish(&host, state, manifest).await;
            agent()
                .resume(request(source.clone(), "latest"))
                .host(
                    host.successor_bindings(&source)
                        .unwrap()
                        .0
                        .with_compaction(summary()),
                )
                .await
                .unwrap()
        } else {
            agent()
                .run("latest")
                .host(host.checkpoint_bindings().0.with_compaction(summary()))
                .await
                .unwrap()
        };
        assert_eq!(result.outcome.disposition(), &RunDisposition::Completed);
        let sent = model.received();
        assert_eq!(sent.len(), if has_prefix { 4 } else { 2 });
        let text = serde_json::to_string(sent.last().unwrap().0.history()).unwrap();
        assert!(text.contains("Latest task") && text.contains("latest"));
    }
}

#[tokio::test]
async fn preflight_compaction_rebuilds_canonical_edits_after_history_replacement() {
    use owlagent_harness::capability::RunFact;
    struct Reproject(CapabilityId, Arc<AtomicUsize>);
    impl Capability for Reproject {
        fn id(&self) -> &CapabilityId {
            &self.0
        }
        fn bind(self: Arc<Self>, _: BindContext<'_>) -> Result<Binding, SafeFailure> {
            Ok(Binding::default().with_hooks(self))
        }
    }
    impl BoundCapability for Reproject {
        fn observe<'a>(&'a self, _: RunView<'a>, fact: &'a RunFact) -> HookFuture<'a, ()> {
            if matches!(fact, RunFact::HistoryReplaced) {
                self.1.fetch_add(1, Ordering::SeqCst);
            }
            Box::pin(ready(Ok(())))
        }
        fn wrap_model<'a>(&'a self, mut call: Call<'a, RequestView>) -> HookFuture<'a> {
            let history = call.view.history();
            let message = history.messages.len() - 1;
            let Message::Request(request) = &history.messages[message] else {
                panic!("request")
            };
            let part = request
                .parts
                .iter()
                .position(|p| matches!(p, RequestPart::UserInput { .. }))
                .unwrap();
            call.input.messages.edits.push(TextEdit {
                message,
                part,
                content: 0,
                expected: "private latest".into(),
                replacement: "projected latest".into(),
            });
            call.proceed()
        }
    }
    let model = Arc::new(ScriptedModel::from_steps([
        turn("compact summary"),
        turn("ok"),
    ]));
    let host = TestHost::new(model.clone());
    let (state, manifest) = fixture_state("reproject-edits", None);
    let cut = publish(&host, state, manifest).await;
    let bindings = host
        .successor_bindings(&cut)
        .unwrap()
        .0
        .with_compaction(summary())
        .with_request_context(RequestContext {
            budget: Some(owlagent_harness::run::ContextBudget::Characters { input_limit: 500 }),
            ..Default::default()
        });
    let swaps = Arc::new(AtomicUsize::new(0));
    let agent = AgentBuilder::new("compaction")
        .output(OutputContract::text())
        .capability(Reproject(CapabilityId::new("request-edits"), swaps.clone()))
        .unpriced()
        .build()
        .unwrap();
    let result = agent
        .resume(request(cut, "private latest"))
        .host(bindings)
        .await
        .unwrap();
    assert_eq!(result.outcome.disposition(), &RunDisposition::Completed);
    assert_eq!(swaps.load(Ordering::SeqCst), 1);
    let sent = model.received();
    let Some(Message::Request(request)) = sent[1].0.history().messages.last() else {
        panic!("missing latest input")
    };
    assert!(request.parts.iter().any(|part| matches!(part, RequestPart::UserInput {content,..} if content == &[Content::Text("projected latest".into())])));
}
