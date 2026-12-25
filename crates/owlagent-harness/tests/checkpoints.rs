use std::{collections::BTreeSet, sync::Arc};

use bytes::Bytes;
use futures_util::StreamExt;
use owlagent_core::{
    BytesValue, Content, InputId, InputKey, InputSource, MediaSource, UsageUpdate, UsageUpdateMode,
};
use owlagent_harness::{
    Agent, HarnessBuilder, HarnessRunEvent, RunInput,
    checkpoint::{
        BoundaryKind, CheckpointCandidate, CheckpointStatus, Frontier, Publication, RestoreRequest,
    },
    composition::{ModelCostPolicy, OutputContract},
    run::{
        BudgetLimits, HarnessObservation, HostConfiguration, RunDisposition, RunLimits,
        RunOverrides,
    },
    testing::{BlobFault, CutFault, TestHost},
};
use owlagent_model::{
    BudgetDisposition, FinishReason, PartDelta, PartKind, ProviderEvent, SuspensionRequirements,
    testing::{ScriptedModel, Step, TestModel},
};
use owlagent_storage::{StoreError, state::StateBlobStore};

fn input(id: &str) -> RunInput {
    RunInput {
        key: InputKey {
            source: InputSource::new("fixture"),
            input_id: InputId::new(id),
        },
        content: vec![Content::Text(id.into())],
    }
}

fn agent() -> Agent<(), String> {
    HarnessBuilder::new("fixture")
        .instructions("system")
        .output(OutputContract::text())
        .cost_policy(ModelCostPolicy::Disabled)
        .build()
        .unwrap()
}

fn required(kinds: impl IntoIterator<Item = BoundaryKind>) -> HostConfiguration {
    HostConfiguration {
        required_boundaries: BTreeSet::from_iter(kinds),
        ..HostConfiguration::default()
    }
}

fn usage(position: u64, input: u64) -> Step {
    use owlagent_core::{RequestUsage, Usage};
    Step::Emit(ProviderEvent::Usage(UsageUpdate {
        position,
        mode: UsageUpdateMode::Cumulative,
        usage: RequestUsage {
            counts: Usage {
                input_tokens: Some(input),
                output_tokens: Some(0),
                ..Usage::default()
            },
            ..RequestUsage::default()
        },
    }))
}

fn left_open() -> Vec<Step> {
    vec![
        Step::Emit(ProviderEvent::PartStart {
            id: 1,
            kind: PartKind::Text,
        }),
        Step::Emit(ProviderEvent::PartDelta {
            id: 1,
            delta: PartDelta::Text("open ".into()),
        }),
        usage(1, 80),
        suspend("provider-prior"),
    ]
}

fn suspend(predecessor: &str) -> Step {
    Step::Emit(ProviderEvent::Suspended(SuspensionRequirements {
        predecessor: predecessor.into(),
        continuation: "private-token".into(),
    }))
}

fn close(position: u64, tokens: u64) -> Vec<Step> {
    vec![
        Step::Emit(ProviderEvent::PartDelta {
            id: 1,
            delta: PartDelta::Text("part".into()),
        }),
        Step::Emit(ProviderEvent::PartEnd { id: 1, value: None }),
        usage(position, tokens),
        Step::Emit(ProviderEvent::Finished {
            reason: FinishReason::Stop,
            safe_detail: None,
        }),
    ]
}

fn continued_text_and_reasoning() -> ScriptedModel {
    let mut first = left_open();
    first.insert(
        0,
        Step::Emit(ProviderEvent::PartStart {
            id: 2,
            kind: PartKind::ReasoningSummary {
                provenance: "fixture".into(),
                item: None,
                summary_index: None,
            },
        }),
    );
    let mut second = close(2, 110);
    second.splice(
        0..0,
        [
            Step::Emit(ProviderEvent::PartDelta {
                id: 2,
                delta: PartDelta::Text("not a public text part".into()),
            }),
            Step::Emit(ProviderEvent::PartEnd { id: 2, value: None }),
        ],
    );
    ScriptedModel::from_steps([first, second])
}

#[tokio::test]
async fn one_held_generation_continues_across_runs_with_only_the_local_usage_delta() {
    let model = Arc::new(continued_text_and_reasoning());
    let host = TestHost::new(model.clone());
    let config = HostConfiguration {
        limits: RunLimits {
            budget: BudgetLimits {
                requests: Some(1),
                ..BudgetLimits::default()
            },
            ..RunLimits::default()
        },
        ..required([
            BoundaryKind::ReadyForModel,
            BoundaryKind::Waiting,
            BoundaryKind::Terminal,
        ])
    };
    let agent = agent();
    let first = agent
        .run(
            (),
            input("first"),
            host.checkpoint_bindings()
                .0
                .with_host_configuration(config.clone()),
            RunOverrides::default(),
        )
        .await
        .unwrap();
    assert_eq!(first.outcome.disposition(), &RunDisposition::Suspended);
    let cut = first.checkpoint.latest_candidate().unwrap();
    let cut = Arc::new(
        serde_json::from_slice::<CheckpointCandidate>(&serde_json::to_vec(&*cut).unwrap()).unwrap(),
    );
    assert_ne!(cut.refs(), []);
    assert_eq!(cut.kind(), BoundaryKind::Terminal);
    let mut request = RestoreRequest::new(cut.clone());
    request.resume_usage = true;
    request.input = Some(input("queued"));
    let mut stream = agent.stream_from(
        (),
        request,
        host.successor_bindings(&cut)
            .unwrap()
            .0
            .with_host_configuration(config),
        RunOverrides::default(),
    );
    let mut display = None;
    let mut text = Vec::new();
    while let Some(event) = stream.next().await {
        match event {
            HarnessRunEvent::Observation {
                observation: HarnessObservation::UsageReport(report),
                ..
            } => display = report.records[0].record.usage.counts.input_tokens,
            HarnessRunEvent::Result(event) => {
                let result = event.result;
                assert_eq!(result.outcome.disposition(), &RunDisposition::Completed);
                assert_eq!(result.output.as_deref(), Some("open part"));
                assert_eq!(result.usage.requests, 0);
                assert_eq!(result.usage.tokens.input_tokens, Some(30));
                assert_eq!(
                    result.usage_snapshot.records[0].usage.counts.input_tokens,
                    Some(110)
                );
                let successor = result.checkpoint.latest_candidate().unwrap();
                assert_eq!(successor.boundary_seq(), 1);
                assert_eq!(successor.state().pending_inputs[0].key, input("queued").key);
                assert_eq!(successor.predecessor_cut_id(), Some(cut.cut_id()));
            }
            HarnessRunEvent::Observation {
                observation: HarnessObservation::ModelTextDelta { text: delta, .. },
                ..
            } => text.push(delta),
            HarnessRunEvent::Observation { .. } => {}
        }
    }
    assert_eq!(text, ["part"]);
    assert_eq!(display, Some(30));
    let received = model.received();
    assert_eq!(received.len(), 2);
    assert_eq!(received[0].1.call_id, received[1].1.call_id);
    assert_eq!(received[0].1.response_id, received[1].1.response_id);
    assert_ne!(received[0].1.attempt_id, received[1].1.attempt_id);
    let evidence = host.evidence();
    assert_eq!(evidence.admissions.len(), 1);
    assert!(matches!(
        &evidence.settlements[..],
        [
            (_, BudgetDisposition::PreserveSuspended),
            (_, BudgetDisposition::Settle(_))
        ]
    ));
}

#[tokio::test]
async fn continuation_can_resuspend_and_requires_explicit_usage_transfer() {
    let model = Arc::new(ScriptedModel::from_steps([
        left_open(),
        vec![usage(2, 90), suspend("provider-second")],
        close(3, 110),
    ]));
    let host = TestHost::new(model.clone());
    let agent = agent();
    let first = agent
        .run(
            (),
            input("first"),
            host.checkpoint_bindings().0,
            RunOverrides::default(),
        )
        .await
        .unwrap();
    let first = first.checkpoint.latest_candidate().unwrap();
    let mut denied = agent.stream_from(
        (),
        RestoreRequest::new(first.clone()),
        host.successor_bindings(&first).unwrap().0,
        RunOverrides::default(),
    );
    let HarnessRunEvent::Result(event) = denied.next().await.unwrap() else {
        panic!("invalid restore must not emit RunStarted");
    };
    assert!(
        matches!(event.result.outcome.disposition(), RunDisposition::Failed(error) if error.code == "usage_resume_required")
    );
    assert_eq!(event.result.history.messages.as_slice(), []);
    assert_eq!(model.received().len(), 1);
    let next = |cut: Arc<CheckpointCandidate>| RestoreRequest {
        cut,
        pending: Vec::new(),
        deferred: None,
        compaction: None,
        resume_usage: true,
        input: None,
    };
    let second = agent
        .run_from(
            (),
            next(first.clone()),
            host.successor_bindings(&first).unwrap().0,
            RunOverrides::default(),
        )
        .await
        .unwrap();
    assert_eq!(second.outcome.disposition(), &RunDisposition::Suspended);
    assert_eq!(second.usage.tokens.input_tokens, Some(10));
    let second = second.checkpoint.latest_candidate().unwrap();
    let third = agent
        .run_from(
            (),
            next(second.clone()),
            host.successor_bindings(&second).unwrap().0,
            RunOverrides::default(),
        )
        .await
        .unwrap();
    assert_eq!(third.outcome.disposition(), &RunDisposition::Completed);
    assert_eq!(third.usage.tokens.input_tokens, Some(20));
    assert_eq!(host.evidence().admissions.len(), 1);
}

struct RebindFixture {
    host: TestHost,
    wrong_predecessor: bool,
    latch: Option<Arc<(tokio::sync::Notify, tokio::sync::Notify)>>,
}

impl owlagent_harness::checkpoint::RestoreAuthority for RebindFixture {
    fn verify<'a>(
        &'a self,
        identity: &'a owlagent_harness::run::RunIdentity,
        selection: &'a owlagent_harness::checkpoint::PublicationSelection,
        request: &'a RestoreRequest,
    ) -> owlagent_model::ModelFuture<'a, Result<(), owlagent_core::SafeFailure>> {
        self.host.verify(identity, selection, request)
    }

    fn rebind<'a>(
        &'a self,
        request: owlagent_harness::checkpoint::ContinuationBinding<'a>,
    ) -> owlagent_model::ModelFuture<
        'a,
        Result<owlagent_harness::checkpoint::ReattachedGeneration, owlagent_core::SafeFailure>,
    > {
        Box::pin(async move {
            if let Some((arrived, release)) = self.latch.as_deref() {
                arrived.notify_one();
                release.notified().await;
            }
            let predecessor = request.cut.cut_id().as_str().to_owned();
            let mut reattached = self.host.rebind(request).await?;
            if self.wrong_predecessor {
                reattached.provider_predecessor = predecessor;
            }
            Ok(reattached)
        })
    }
}

struct WrongTransport(owlagent_model::ModelProfile);

impl owlagent_model::Model for WrongTransport {
    fn profile(&self) -> &owlagent_model::ModelProfile {
        &self.0
    }

    fn stream<'a>(
        &'a self,
        request: owlagent_model::ModelStreamRequest,
        admission: &'a dyn owlagent_model::GenerationAdmission,
        cancel: owlagent_model::CancellationToken,
    ) -> owlagent_model::ModelFuture<
        'a,
        Result<owlagent_model::ModelStream, owlagent_model::EstablishError>,
    > {
        Box::pin(owlagent_model::establish(
            &self.0,
            request,
            admission,
            cancel,
            owlagent_model::Transport::Http,
            |_| async { panic!("incompatible transport reached dispatch") },
        ))
    }
}

fn assert_rejected_restore<O>(
    result: &owlagent_harness::HarnessRunResult<O>,
    model: &ScriptedModel,
    case: &str,
) {
    assert!(
        matches!(result.outcome.disposition(), RunDisposition::Failed(_)),
        "{case}"
    );
    assert!(result.history.messages.is_empty(), "{case}");
    assert!(result.checkpoint.latest_candidate().is_none(), "{case}");
    assert_eq!(model.received().len(), 1, "{case}");
}

#[tokio::test]
async fn restore_rejects_stale_compatibility_and_continuation_evidence_without_new_dispatch() {
    use owlagent_harness::checkpoint::CheckpointCompatibility;
    use owlagent_model::{Support, testing::fixture_profile};

    for case in [
        "forged",
        "revision",
        "profile",
        "origin",
        "pricing",
        "predecessor",
        "projection",
        "transport",
    ] {
        let mut profile = fixture_profile();
        profile.capabilities.http = Support::Yes;
        let model =
            Arc::new(ScriptedModel::from_steps([left_open()]).with_profile(profile.clone()));
        let host = TestHost::new(model.clone());
        let first = agent()
            .run(
                (),
                input("first"),
                host.checkpoint_bindings().0,
                RunOverrides::default(),
            )
            .await
            .unwrap();
        let cut = first.checkpoint.latest_candidate().unwrap();
        let mut bound_host = host.clone();
        if case == "transport" {
            bound_host = bound_host.with_model(Arc::new(WrongTransport(profile)));
        } else if case == "origin" || case == "profile" {
            if case == "origin" {
                profile.route.origin.endpoint_or_deployment = "different-origin".into();
            } else {
                profile.capabilities.predecessor = Support::No;
            }
            bound_host = bound_host.with_model(Arc::new(
                ScriptedModel::from_steps([]).with_profile(profile),
            ));
        }
        let mut bindings = bound_host.successor_bindings(&cut).unwrap().0;
        let mut request = RestoreRequest::new(cut.clone());
        request.resume_usage = true;
        if case == "forged" {
            let mut value = serde_json::to_value(&*cut).unwrap();
            value["observation_through"] = serde_json::json!(cut.observation_through() + 1);
            request.cut = Arc::new(serde_json::from_value(value).unwrap());
        } else if case == "revision" {
            bindings = bindings.with_checkpoint_compatibility(CheckpointCompatibility {
                definition: "test-definition".into(),
                output: "different-output".into(),
            });
        } else if case == "predecessor" {
            bindings = bindings.with_restore_authority(Arc::new(RebindFixture {
                host: host.clone(),
                wrong_predecessor: true,
                latch: None,
            }));
        }
        let definition = HarnessBuilder::new("fixture")
            .instructions(if case == "projection" {
                "different projection"
            } else {
                "system"
            })
            .output(OutputContract::text())
            .cost_policy(if case == "pricing" {
                ModelCostPolicy::VersionedCustom {
                    revision: "replacement".into(),
                    evaluate: Arc::new(|_| panic!("pricing must not run")),
                }
            } else {
                ModelCostPolicy::Disabled
            })
            .build()
            .unwrap();
        let mut stream = definition.stream_from((), request, bindings, RunOverrides::default());
        let mut started = false;
        let result = loop {
            match stream.next().await.unwrap() {
                HarnessRunEvent::Result(event) => break event.result,
                HarnessRunEvent::Observation { observation, .. } => {
                    started |= matches!(observation, HarnessObservation::RunStarted);
                }
            }
        };
        assert_rejected_restore(&result, &model, case);
        assert!(!started, "{case}");
        assert_eq!(host.evidence().admissions.len(), 1, "{case}");
        assert_eq!(host.checkpoints().retained().len(), 3, "{case}");
    }
}

#[tokio::test]
async fn checkpoint_accepts_compatible_nested_extensions_and_keeps_required_fields() {
    use owlagent_harness::checkpoint::{HarnessState, PendingInput, PortableState};
    use serde_json::{json, to_value};

    let host = TestHost::new(Arc::new(ScriptedModel::from_steps([left_open()])));
    let cut = suspended_cut(&host).await;
    let mut state = cut.state().clone();
    let pending = input("pending");
    state.pending_inputs.push(PendingInput {
        key: pending.key,
        content: pending.content,
    });
    state.environments.insert(
        "workspace".into(),
        PortableState {
            version: 3,
            payload: BytesValue::Inline(Bytes::from_static(b"state")),
            refs: vec![],
        },
    );
    state.children.push(state.environments["workspace"].clone());
    let mut wire = to_value(&state).unwrap();
    assert_eq!(wire["version"], 1);
    wire["pending_inputs"][0]["optional"] = json!(true);
    wire["environments"]["workspace"]["optional"] = json!(true);
    wire["children"][0]["optional"] = json!(true);
    wire["frontier"]["optional"] = json!(true);
    wire["compatibility"]["optional"] = json!(true);
    wire["unclaimed"] = json!({"opaque": true});
    state
        .extensions
        .insert("unclaimed".into(), wire["unclaimed"].clone());
    let restored: HarnessState = serde_json::from_value(wire.clone()).unwrap();
    assert!(restored == state);
    assert_eq!(to_value(restored).unwrap()["unclaimed"], wire["unclaimed"]);

    wire["version"] = json!(2);
    assert!(serde_json::from_value::<HarnessState>(wire.clone()).is_err());
    wire["version"] = json!(1);
    wire.as_object_mut().unwrap().remove("compatibility");
    assert!(serde_json::from_value::<HarnessState>(wire).is_err());
}

#[tokio::test]
async fn usage_cursor_rejects_an_impossible_revision_prefix() {
    use serde_json::json;
    let host = TestHost::new(Arc::new(ScriptedModel::from_steps([left_open()])));
    let cut = suspended_cut(&host).await;
    let mut wire = serde_json::to_value(&*cut).unwrap();
    let usage = &mut wire["state"]["owlagent.usage"];
    let original = usage["snapshot"]["records"][0].clone();
    let mut records = Vec::new();
    let mut cursors = Vec::new();
    let mut calls = Vec::new();
    for (index, revision, last) in [(0, 2, 2), (1, 2, 3), (2, 1, 5)] {
        let mut record = original.clone();
        if index != 0 {
            record["key"]["record_id"] = json!(format!("record-{index}"));
            record["call_id"] = json!(format!("call-{index}"));
        }
        record["revision"] = json!(revision);
        cursors.push(json!([record["key"], last]));
        calls.push(record["call_id"].clone());
        records.push(record);
    }
    usage["snapshot"]["scope"]["sequence"] = json!(5);
    usage["snapshot"]["records"] = json!(records);
    usage["last_changed"] = json!(cursors);
    usage["calls"] = json!(calls);
    let error = serde_json::from_value::<CheckpointCandidate>(wire.clone())
        .err()
        .expect("impossible prefix accepted");
    assert!(
        error
            .to_string()
            .contains("invalid checkpoint usage evidence")
    );
    wire["state"]["owlagent.usage"]["last_changed"][1][1] = json!(4);
    assert!(serde_json::from_value::<CheckpointCandidate>(wire).is_ok());
}

#[tokio::test]
async fn late_served_identity_cannot_change_a_published_usage_attribution() {
    for at_establishment in [false, true] {
        let stop = Step::Emit(ProviderEvent::Finished {
            reason: FinishReason::Stop,
            safe_detail: None,
        });
        for (terminal, code, cleanup) in [
            (stop, "model_attribution_conflict", false),
            (
                Step::Emit(ProviderEvent::Interrupted(continued_failure())),
                "fixture_continuation_failed",
                true,
            ),
            (
                suspend("provider-prior"),
                "model_attribution_conflict",
                true,
            ),
        ] {
            Box::pin(assert_served_conflict(
                terminal,
                code,
                cleanup,
                at_establishment,
            ))
            .await;
        }
    }
}

async fn assert_served_conflict(terminal: Step, code: &str, cleanup: bool, at_establishment: bool) {
    use owlagent_model::Metadata;
    let served = |name: &str| {
        Step::Emit(ProviderEvent::Metadata {
            update: Metadata {
                served_id: Some(name.into()),
                ..Metadata::default()
            },
            usage: None,
            native_effects: Vec::new(),
        })
    };
    let mut first = left_open();
    first.insert(0, served("served-a"));
    let mut second = close(2, 110);
    second.pop();
    if !at_establishment {
        second.insert(2, served("served-b"));
    }
    second.insert(2 + usize::from(!at_establishment), served("served-a"));
    second.push(Step::Emit(ProviderEvent::Metadata {
        update: Metadata::default(),
        usage: None,
        native_effects: vec![owlagent_model::NativeEffectEvidence {
            key: owlagent_core::CallKey {
                response_id: owlagent_core::ResponseId::new("native-response"),
                ordinal: 0,
            },
            kind: "fixture".into(),
            provider_call_id: "late-native".into(),
            result_observed: true,
        }],
    }));
    second.push(terminal);
    let model = ScriptedModel::from_steps([first, second]).with_continuation_metadata(Metadata {
        served_id: at_establishment.then(|| "served-b".into()),
        ..Metadata::default()
    });
    let host = TestHost::new(Arc::new(model));
    let agent = HarnessBuilder::new("fixture")
        .instructions("system")
        .output(OutputContract::text())
        .cost_policy(ModelCostPolicy::VersionedCustom {
            revision: "fixture".into(),
            evaluate: Arc::new(|_| panic!("conflicting attribution must not be priced")),
        })
        .build()
        .unwrap();
    let first = agent
        .run(
            (),
            input("first"),
            host.checkpoint_bindings().0,
            RunOverrides::default(),
        )
        .await
        .unwrap();
    assert_eq!(first.usage_snapshot.records[0].model, "served-a");
    let cut = first.checkpoint.latest_candidate().unwrap();
    let result = agent
        .run_from(
            (),
            resume(cut.clone()),
            host.successor_bindings(&cut).unwrap().0,
            RunOverrides::default(),
        )
        .await
        .unwrap();
    assert!(
        matches!(result.outcome.disposition(), RunDisposition::Failed(error) if error.code == code),
        "{:?}",
        result.outcome.disposition()
    );
    assert_eq!(
        result
            .outcome
            .cleanup_issues()
            .iter()
            .any(|issue| issue.failure.code == "model_attribution_conflict"),
        cleanup
    );
    assert_eq!(result.usage_snapshot.records, first.usage_snapshot.records);
    let cut = result.checkpoint.latest_candidate().unwrap();
    let state = serde_json::to_value(&*cut).unwrap();
    let gap = &state["state"]["owlagent.usage"]["accounting_gap"];
    assert_eq!(gap["served_id"], "served-b");
    assert_eq!(gap["usage"]["usage"]["counts"]["input_tokens"], 110);
    assert_eq!(gap["native_effects"][0]["provider_call_id"], "late-native");
}

#[tokio::test]
async fn detached_usage_cursor_and_hold_must_match_before_reattachment() {
    use owlagent_harness::checkpoint::BoundarySink;
    use serde_json::json;

    for field in ["last_position", "response"] {
        let model = Arc::new(ScriptedModel::from_steps([left_open()]));
        let host = TestHost::new(model.clone());
        let first = agent()
            .run(
                (),
                input("first"),
                host.checkpoint_bindings().0,
                RunOverrides::default(),
            )
            .await
            .unwrap();
        let cut = first.checkpoint.latest_candidate().unwrap();
        let mut wire = serde_json::to_value(&*cut).unwrap();
        wire["cut_id"] = json!("corrupt fixture");
        wire["boundary_seq"] = json!(cut.boundary_seq() + 1);
        let hold = &mut wire["state"]["owlagent.usage"]["holds"][0];
        if field == "last_position" {
            hold["usage"][field] = json!(83);
        } else {
            hold["binding"][field] = json!("wrong-response");
        }
        // The Host legitimately read this exact cut, but its internal accounting evidence is inconsistent.
        let malformed = Arc::new(serde_json::from_value::<CheckpointCandidate>(wire).unwrap());
        assert!(matches!(
            host.checkpoints().publish(malformed.clone()).await,
            Publication::Committed(_)
        ));
        let mut request = RestoreRequest::new(malformed.clone());
        request.resume_usage = true;
        let result = agent()
            .run_from(
                (),
                request,
                host.successor_bindings(&malformed).unwrap().0,
                RunOverrides::default(),
            )
            .await
            .unwrap();
        assert!(
            matches!(result.outcome.disposition(), RunDisposition::Failed(f) if f.code == "usage_resume_required")
        );
        assert_rejected_restore(&result, &model, field);
        let evidence = host.evidence();
        assert_eq!(evidence.admissions.len(), 1, "{field}");
        assert_eq!(evidence.settlements.len(), 1, "{field}");
        assert_eq!(
            evidence.writers[&cut.usage_snapshot().scope.usage_id],
            *cut.run_id(),
            "{field}"
        );
    }
}

#[tokio::test]
async fn required_unknown_blocks_without_terminal_and_optional_lost_ack_retains_original_offer() {
    for required_ack in [false, true] {
        let host = TestHost::new(Arc::new(TestModel::new()));
        let checkpoints = host.checkpoints();
        checkpoints.fault_next(
            BoundaryKind::ReadyForModel,
            if required_ack {
                CutFault::Unknown
            } else {
                CutFault::LoseAck
            },
        );
        let config = required(required_ack.then_some(BoundaryKind::ReadyForModel));
        let result = agent()
            .run(
                (),
                input("first"),
                host.checkpoint_bindings().0.with_host_configuration(config),
                RunOverrides::default(),
            )
            .await
            .unwrap();
        let pending = result.checkpoint.uncertain_cuts();
        assert_eq!(pending.len(), 1);
        let Some(CheckpointStatus::Uncertain { cut: Some(cut), .. }) =
            result.checkpoint.status(&pending[0])
        else {
            panic!("missing original cut")
        };
        assert_eq!(cut.kind(), BoundaryKind::ReadyForModel);
        if required_ack {
            assert!(matches!(
                result.outcome.disposition(),
                RunDisposition::Failed(_)
            ));
            assert_eq!(checkpoints.retained().len(), 0);
            assert_eq!(host.evidence().admissions.as_slice(), []);
            assert_eq!(checkpoints.offers().len(), 1);
        } else {
            use owlagent_harness::checkpoint::BoundarySink;
            assert_eq!(result.outcome.disposition(), &RunDisposition::Completed);
            assert_eq!(checkpoints.retained().len(), 2);
            assert!(matches!(
                checkpoints.reconcile(cut).await,
                Publication::Committed(_)
            ));
        }
    }
}

#[tokio::test]
async fn early_drop_keeps_the_original_publication_future_and_saves_cancellation() {
    let host = TestHost::new(Arc::new(TestModel::new()));
    let checkpoints = host.checkpoints();
    checkpoints.fault_next(BoundaryKind::ReadyForModel, CutFault::Pause);
    checkpoints.fault_next(BoundaryKind::Terminal, CutFault::Pause);
    let mut stream = agent().stream(
        (),
        input("first"),
        host.checkpoint_bindings()
            .0
            .with_host_configuration(required([BoundaryKind::ReadyForModel])),
        RunOverrides::default(),
    );
    let _ = stream.next().await.unwrap();
    checkpoints.wait_for_pause().await;
    let handle = stream.checkpoint();
    let ready = handle.latest_candidate().unwrap();
    drop(stream);
    checkpoints.resume_publish();
    checkpoints.wait_for_pause().await;
    let terminal = handle.latest_candidate().unwrap();
    assert!(matches!(
        terminal.state().frontier,
        Frontier::Terminal {
            disposition: RunDisposition::Cancelled,
            ..
        }
    ));
    assert!(matches!(
        handle.status(ready.cut_id()),
        Some(CheckpointStatus::Settled(Publication::Committed(_)))
    ));
    assert_eq!(
        checkpoints
            .offers()
            .iter()
            .filter(|id| *id == ready.cut_id())
            .count(),
        1
    );
    assert_eq!(host.evidence().admissions.as_slice(), []);
    checkpoints.resume_publish();
}

fn media_input() -> RunInput {
    let mut input = input("media");
    input.content.push(Content::Image {
        media_type: "image/png".into(),
        source: MediaSource::Bytes(BytesValue::Inline(Bytes::from_static(b"private"))),
        detail: None,
    });
    input
}

#[tokio::test]
async fn absent_store_allows_new_inline_bytes_but_not_refs_or_required_externalization() {
    use owlagent_harness::run::CheckpointBlobs;
    use owlagent_storage::state::PinId;

    for case in ["inline", "existing_ref", "require_store"] {
        let mut profile = owlagent_model::testing::fixture_profile();
        profile.capabilities.media_bytes = owlagent_model::Support::Yes;
        profile.capabilities.image_mime = Some(BTreeSet::from(["image/png".into()]));
        let host = TestHost::new(Arc::new(
            ScriptedModel::from_steps([left_open()]).with_profile(profile),
        ));
        let mut input = media_input();
        if case == "existing_ref" {
            let reference = host
                .checkpoints()
                .blobs()
                .put(&PinId::new("seed"), Bytes::from_static(b"private"))
                .await
                .unwrap();
            let Content::Image { source, .. } = &mut input.content[1] else {
                unreachable!()
            };
            *source = MediaSource::Bytes(BytesValue::Ref(reference));
        }
        let mut config = HostConfiguration::default();
        if case == "require_store" {
            config.checkpoint_blobs = CheckpointBlobs::RequireStore;
        }
        let result = agent()
            .run(
                (),
                input,
                host.bindings().0.with_host_configuration(config),
                RunOverrides::default(),
            )
            .await
            .unwrap();
        match case {
            "inline" => {
                let cut = result.checkpoint.latest_candidate().unwrap();
                assert_eq!(cut.refs(), []);
                assert!(matches!(
                    result.checkpoint.status(cut.cut_id()),
                    Some(CheckpointStatus::Local)
                ));
            }
            "existing_ref" => {
                assert!(
                    matches!(result.outcome.disposition(), RunDisposition::Failed(f) if f.code == "checkpoint_blob_store_required")
                );
                assert_eq!(host.evidence().admissions.as_slice(), []);
            }
            _ => {
                assert!(result.checkpoint.latest_candidate().is_none());
                assert!(
                    result
                        .outcome
                        .cleanup_issues()
                        .iter()
                        .any(|issue| issue.failure.code == "checkpoint_blob_store_required")
                );
            }
        }
    }
}

#[tokio::test]
async fn blob_failures_keep_the_previous_closure_and_independent_candidate() {
    for fault in [
        BlobFault::Put(StoreError::Io),
        BlobFault::Pin(StoreError::Io),
        BlobFault::Load(StoreError::Io),
        BlobFault::Corrupt,
        BlobFault::Put(StoreError::OutcomeUnknown),
    ] {
        let model = Arc::new(ScriptedModel::from_steps([left_open(), close(2, 110)]));
        let host = TestHost::new(model);
        let first = agent()
            .run(
                (),
                input("first"),
                host.checkpoint_bindings().0,
                RunOverrides::default(),
            )
            .await
            .unwrap();
        let cut = first.checkpoint.latest_candidate().unwrap();
        let store = host.checkpoints().blobs();
        // Exercise a fresh candidate failure in another lineage that shares this store.
        store.fault_next(fault);
        let mut profile = owlagent_model::testing::fixture_profile();
        profile.capabilities.media_bytes = owlagent_model::Support::Yes;
        profile.capabilities.image_mime = Some(BTreeSet::from(["image/png".into()]));
        let other = TestHost::new(Arc::new(
            ScriptedModel::from_steps([]).with_profile(profile),
        ));
        let result = agent()
            .run(
                (),
                media_input(),
                other
                    .checkpoint_bindings()
                    .0
                    .with_checkpoint_store(store.clone())
                    .with_host_configuration(required([BoundaryKind::ReadyForModel])),
                RunOverrides::default(),
            )
            .await
            .unwrap();
        assert!(
            matches!(result.outcome.disposition(), RunDisposition::Failed(error) if error.kind == owlagent_core::ErrorKind::StateOrIntegrity),
            "{:?}",
            result.outcome.disposition()
        );
        assert_eq!(other.evidence().admissions.as_slice(), []);
        assert!(cut.refs().len() == 1 && store.load(&cut.refs()[0]).await.is_ok());
        if fault == BlobFault::Put(StoreError::OutcomeUnknown) {
            assert!(result.checkpoint.latest_candidate().is_none());
            assert_eq!(result.checkpoint.uncertain_cuts().len(), 1);
            assert_eq!(store.retired().as_slice(), [] as [String; 0]);
        } else {
            assert_ne!(store.retired().as_slice(), [] as [String; 0]);
        }
    }
}

async fn suspended_cut(host: &TestHost) -> Arc<CheckpointCandidate> {
    let first = Box::pin(agent().run(
        (),
        input("first"),
        host.checkpoint_bindings().0,
        RunOverrides::default(),
    ))
    .await
    .unwrap();
    assert_eq!(first.outcome.disposition(), &RunDisposition::Suspended);
    first.checkpoint.latest_candidate().unwrap()
}

fn resume(cut: Arc<CheckpointCandidate>) -> RestoreRequest {
    RestoreRequest {
        cut,
        pending: Vec::new(),
        deferred: None,
        compaction: None,
        resume_usage: true,
        input: None,
    }
}

fn continued_failure() -> owlagent_core::SafeFailure {
    owlagent_core::SafeFailure {
        kind: owlagent_core::ErrorKind::ModelOrTransport,
        code: "fixture_continuation_failed".into(),
        message: "The continued provider request failed.".into(),
        retry_hint: None,
        effect: None,
        correlation: None,
    }
}

#[tokio::test]
async fn failed_continuation_establishment_reports_new_usage_and_native_evidence() {
    use owlagent_model::{
        DispatchError, DispatchFailure, DispatchObservation, NativeEffectEvidence, testing::Turn,
    };

    let host = TestHost::new(Arc::new(ScriptedModel::new([
        left_open().into(),
        Turn::Reject(DispatchError {
            cause: None,
            failure: Box::new(continued_failure()),
            disposition: DispatchFailure::UncertainObserved(Box::new(DispatchObservation {
                usage: match usage(2, 110) {
                    Step::Emit(ProviderEvent::Usage(update)) => Some(update),
                    _ => unreachable!(),
                },
                native_effects: vec![NativeEffectEvidence {
                    key: owlagent_core::CallKey {
                        response_id: owlagent_core::ResponseId::new("native-response"),
                        ordinal: 0,
                    },
                    kind: "fixture".into(),
                    provider_call_id: "native-call".into(),
                    result_observed: true,
                }],
                ..DispatchObservation::default()
            })),
        }),
    ])));
    let cut = suspended_cut(&host).await;
    let mut stream = agent().stream_from(
        (),
        resume(cut.clone()),
        host.successor_bindings(&cut).unwrap().0,
        RunOverrides::default(),
    );
    let recovery = stream.usage_recovery();
    let mut display = None;
    let result = loop {
        match stream.next().await.unwrap() {
            HarnessRunEvent::Observation {
                observation: HarnessObservation::RunStarted,
                ..
            } => panic!("failed establishment began a Run"),
            HarnessRunEvent::Observation {
                observation: HarnessObservation::UsageReport(value),
                ..
            } => display = value.records[0].record.usage.counts.input_tokens,
            HarnessRunEvent::Result(event) => break event.result,
            HarnessRunEvent::Observation { .. } => {}
        }
    };
    assert!(
        matches!(result.outcome.disposition(), RunDisposition::Failed(failure) if failure.code == "fixture_continuation_failed")
    );
    assert!(result.checkpoint.latest_candidate().is_none());
    assert_eq!(result.usage.tokens.input_tokens, Some(30));
    assert_eq!(display, Some(30));
    let evidence = host.evidence();
    assert_eq!(evidence.admissions.len(), 1);
    assert_eq!(
        host.checkpoints()
            .head(&cut.state().history.scope)
            .unwrap()
            .cut_id(),
        cut.cut_id()
    );
    let (recovered, pending) = recovery.read();
    for snapshot in [
        &recovered,
        &result.usage_snapshot,
        &evidence.snapshots[&cut.usage_snapshot().scope.usage_id],
    ] {
        assert_eq!(snapshot.records.len(), 1);
        assert_eq!(snapshot.records[0].usage.counts.input_tokens, Some(110));
    }
    assert_eq!(
        pending.native_effects.as_slice(),
        result.pending.native_effects.as_slice()
    );
    assert_eq!(pending.native_effects[0].provider_call_id, "native-call");
    assert_eq!(pending.holds.len(), 1);
    assert_eq!(pending.holds[0].usage.last_position, Some(2));
    assert!(
        matches!(evidence.settlements.last(), Some((_, BudgetDisposition::Reconcile(evidence))) if evidence.native_effects == pending.native_effects)
    );
}

#[tokio::test]
async fn finished_continuation_retires_the_old_suspension_even_when_settlement_fails() {
    for interrupted in [false, true] {
        let mut continuation = close(2, 110);
        if interrupted {
            continuation.pop();
            continuation.push(Step::Fail(continued_failure()));
        }
        let host = TestHost::new(Arc::new(ScriptedModel::from_steps([
            left_open(),
            continuation,
        ])));
        let cut = suspended_cut(&host).await;
        host.fail_next_budget_finish();
        let mut config = required([BoundaryKind::Terminal]);
        if interrupted {
            config.required_boundaries.insert(BoundaryKind::Interrupted);
        }
        let result = agent()
            .run_from(
                (),
                resume(cut.clone()),
                host.successor_bindings(&cut)
                    .unwrap()
                    .0
                    .with_host_configuration(config),
                RunOverrides::default(),
            )
            .await
            .unwrap();
        assert!(matches!(
            result.outcome.disposition(),
            RunDisposition::Failed(_)
        ));
        assert!(result.pending.suspension().is_none());
        assert_eq!(result.pending.holds.len(), 1);
        assert_eq!(result.pending.holds[0].usage.last_position, Some(2));
        let terminal = result.checkpoint.latest_candidate().unwrap();
        assert_eq!(terminal.kind(), BoundaryKind::Terminal);
        assert!(terminal.state().history_evidence.is_none());
        let receipts = host.checkpoints().retained();
        assert_eq!(
            receipts
                .iter()
                .any(|c| c.run_id() == terminal.run_id() && c.kind() == BoundaryKind::Interrupted),
            interrupted
        );
        assert!(
            owlagent_core::validate_history(
                &terminal.state().history.scope,
                &terminal.state().history,
                &BTreeSet::new(),
                None
            )
            .is_ok()
        );
        assert!(
            matches!(terminal.state().history.messages.last(), Some(owlagent_core::Message::Response(response)) if response.status == if interrupted { owlagent_core::ResponseStatus::InterruptedPrefix } else { owlagent_core::ResponseStatus::Accepted })
        );
    }
}

#[tokio::test]
async fn over_budget_suspension_retains_the_waiting_cut_but_fails_the_run() {
    let host = TestHost::new(Arc::new(ScriptedModel::from_steps([left_open()])));
    let config = HostConfiguration {
        limits: RunLimits {
            budget: BudgetLimits {
                input_tokens: Some(50),
                ..BudgetLimits::default()
            },
            ..RunLimits::default()
        },
        ..required([BoundaryKind::Waiting, BoundaryKind::Terminal])
    };
    let result = agent()
        .run(
            (),
            input("first"),
            host.checkpoint_bindings().0.with_host_configuration(config),
            RunOverrides::default(),
        )
        .await
        .unwrap();
    assert!(
        matches!(result.outcome.disposition(), RunDisposition::Failed(failure) if failure.code == "usage_limit_exceeded")
    );
    assert_eq!(result.usage.tokens.input_tokens, Some(80));
    assert_eq!(result.pending.holds.len(), 1);
    let cuts = host.checkpoints().retained();
    assert_eq!(
        cuts.iter().map(|cut| cut.kind()).collect::<Vec<_>>(),
        [
            BoundaryKind::ReadyForModel,
            BoundaryKind::Waiting,
            BoundaryKind::Terminal
        ]
    );
    assert!(cuts[2].state().history_evidence.is_some());
}

#[tokio::test]
async fn durable_sink_requires_a_compatibility_key_and_a_resumable_pricing_basis() {
    use owlagent_harness::{
        checkpoint::PublicationSelection,
        run::{EgressPolicy, ModelBinding, RunBindings, RunIdentity},
    };
    let identity = RunIdentity {
        history: owlagent_core::HistoryScope {
            thread_id: owlagent_core::ThreadId::new("thread"),
            lineage_id: owlagent_core::LineageId::new("lineage"),
        },
        run_id: owlagent_core::RunId::new("run"),
        principal: "fixture".into(),
    };
    let selection = PublicationSelection {
        scope: identity.history.clone(),
        writer_run: identity.run_id.clone(),
        predecessor_cut_id: None,
        base_revision: 0,
        writer_epoch: 1,
    };
    let model = Arc::new(ScriptedModel::from_steps([left_open()]));
    let host = TestHost::new(model.clone());
    let bindings = RunBindings::new(
        identity,
        ModelBinding::new(model.clone(), EgressPolicy::LocalOnly),
        Arc::new(|_, _| true),
        owlagent_model::CancellationToken::new(),
    )
    .with_boundary_sink(host.checkpoints())
    .with_publication_selection(selection);
    let missing = agent()
        .run((), input("first"), bindings, RunOverrides::default())
        .await
        .unwrap();
    assert!(
        matches!(missing.outcome.disposition(), RunDisposition::Failed(f) if f.code == "checkpoint_compatibility_invalid")
    );
    assert!(model.received().is_empty());

    let custom = HarnessBuilder::new("fixture")
        .output(OutputContract::text())
        .cost_policy(ModelCostPolicy::Custom(Arc::new(|_| {
            owlagent_core::ModelCostQuote::NotReached
        })))
        .build()
        .unwrap();
    let result = custom
        .run(
            (),
            input("first"),
            host.checkpoint_bindings()
                .0
                .with_host_configuration(required([BoundaryKind::Waiting])),
            RunOverrides::default(),
        )
        .await
        .unwrap();
    assert!(
        matches!(result.outcome.disposition(), RunDisposition::Failed(f) if f.code == "checkpoint_pricing_revision_required")
    );
    assert!(result.pending.suspension().is_some());
    assert_eq!(
        host.checkpoints()
            .retained()
            .iter()
            .map(|cut| cut.kind())
            .collect::<Vec<_>>(),
        [BoundaryKind::ReadyForModel]
    );
    let local = TestHost::new(Arc::new(ScriptedModel::from_steps([left_open()])));
    let result = custom
        .run(
            (),
            input("first"),
            local.bindings().0,
            RunOverrides::default(),
        )
        .await
        .unwrap();
    assert_eq!(result.outcome.disposition(), &RunDisposition::Suspended);
    let terminal = result.checkpoint.latest_candidate().unwrap();
    assert!(matches!(
        result.checkpoint.status(terminal.cut_id()),
        Some(CheckpointStatus::Local)
    ));
}

#[tokio::test]
async fn local_diagnostics_with_a_store_keep_new_bytes_inline() {
    use owlagent_storage::state::PinId;

    let local = TestHost::new(Arc::new(ScriptedModel::from_steps([left_open()])));
    let store = local.checkpoints().blobs();
    store.fault_next(BlobFault::Put(StoreError::Io));
    let inline = agent()
        .run(
            (),
            input("inline"),
            local.bindings().0.with_checkpoint_store(store.clone()),
            RunOverrides::default(),
        )
        .await
        .unwrap();
    assert_eq!(inline.outcome.disposition(), &RunDisposition::Suspended);
    assert_eq!(inline.checkpoint.latest_candidate().unwrap().refs(), []);
    // The fault remains: local inline diagnostics never attempted a put.
    assert_eq!(
        store.put(&PinId::new("probe"), "probe".into()).await,
        Err(StoreError::Io)
    );
}

#[tokio::test]
async fn sweeping_local_checkpoint_pins_does_not_touch_host_publication() {
    use owlagent_harness::run::CheckpointBlobs;

    let durable = TestHost::new(Arc::new(ScriptedModel::from_steps([left_open()])));
    let committed = suspended_cut(&durable).await;
    let store = durable.checkpoints().blobs();
    let unknown = TestHost::new(Arc::new(ScriptedModel::from_steps([left_open()])));
    unknown
        .checkpoints()
        .fault_next(BoundaryKind::Waiting, CutFault::Unknown);
    let result = agent()
        .run(
            (),
            input("unknown"),
            unknown
                .checkpoint_bindings()
                .0
                .with_checkpoint_store(store.clone())
                .with_host_configuration(required([BoundaryKind::Waiting])),
            RunOverrides::default(),
        )
        .await
        .unwrap();
    let uncertain_id = result.checkpoint.uncertain_cuts().pop().unwrap();
    let Some(CheckpointStatus::Uncertain {
        cut: Some(uncertain),
        ..
    }) = result.checkpoint.status(&uncertain_id)
    else {
        panic!("missing retained uncertain cut")
    };
    assert!(!result.checkpoint.retire_local(&uncertain_id).await.unwrap());

    let local = TestHost::new(Arc::new(ScriptedModel::from_steps([left_open()])));
    let config = HostConfiguration {
        checkpoint_blobs: CheckpointBlobs::RequireStore,
        ..HostConfiguration::default()
    };
    let result = agent()
        .run(
            (),
            input("local"),
            local
                .bindings()
                .0
                .with_checkpoint_store(store.clone())
                .with_host_configuration(config),
            RunOverrides::default(),
        )
        .await
        .unwrap();
    let terminal = result.checkpoint.latest_candidate().unwrap();
    let local_ref = &terminal.refs()[0];
    assert_eq!(
        store.retired().len(),
        1,
        "the Waiting pin was superseded by Terminal"
    );
    assert_eq!(
        result.checkpoint.local_pin_cuts(),
        [terminal.cut_id().clone()]
    );
    assert_eq!(store.sweep_unreferenced().await.unwrap(), 1);
    assert!(store.load(local_ref).await.is_ok());
    assert!(
        result
            .checkpoint
            .retire_local(terminal.cut_id())
            .await
            .unwrap()
    );
    assert_eq!(store.sweep_unreferenced().await.unwrap(), 1);
    assert!(store.load(local_ref).await.is_err());
    assert!(
        !result
            .checkpoint
            .retire_local(committed.cut_id())
            .await
            .unwrap()
    );
    for cut in [committed, uncertain] {
        assert!(store.load(&cut.refs()[0]).await.is_ok());
    }
}

fn answer_with_usage(output_tokens: Option<u64>) -> Vec<Step> {
    let mut steps = close(1, 80);
    steps.insert(
        0,
        Step::Emit(ProviderEvent::PartStart {
            id: 1,
            kind: PartKind::Text,
        }),
    );
    let Step::Emit(ProviderEvent::Usage(update)) = &mut steps[3] else {
        unreachable!()
    };
    update.usage.counts.output_tokens = output_tokens;
    steps
}

#[tokio::test]
async fn restored_historical_unknowns_do_not_pollute_fresh_local_usage() {
    let host = TestHost::new(Arc::new(ScriptedModel::from_steps([
        answer_with_usage(None),
        answer_with_usage(Some(20)),
    ])));
    let first = agent()
        .run(
            (),
            input("first"),
            host.checkpoint_bindings().0,
            RunOverrides::default(),
        )
        .await
        .unwrap();
    assert_eq!(first.outcome.disposition(), &RunDisposition::Completed);
    let cut = first.checkpoint.latest_candidate().unwrap();
    let request = RestoreRequest {
        input: Some(input("second")),
        ..resume(cut.clone())
    };
    let mut stream = agent().stream_from(
        (),
        request,
        host.successor_bindings(&cut).unwrap().0,
        RunOverrides::default(),
    );
    let mut displayed = None;
    loop {
        match stream.next().await.unwrap() {
            HarnessRunEvent::Observation {
                observation: HarnessObservation::UsageReport(report),
                ..
            } => {
                assert_eq!(report.records.len(), 1);
                displayed = report.records[0].record.usage.counts.output_tokens;
            }
            HarnessRunEvent::Result(event) => {
                assert_eq!(
                    event.result.outcome.disposition(),
                    &RunDisposition::Completed
                );
                assert_eq!(event.result.usage.tokens.output_tokens, Some(20));
                assert_eq!(event.result.usage.requests, 1);
                assert_eq!(displayed, event.result.usage.tokens.output_tokens);
                assert_eq!(
                    event.result.usage_snapshot.records[0]
                        .usage
                        .counts
                        .output_tokens,
                    None
                );
                break;
            }
            HarnessRunEvent::Observation { .. } => {}
        }
    }
}

#[tokio::test]
async fn oversized_empty_usage_scope_fails_restore_without_truncating_the_stream() {
    use owlagent_harness::checkpoint::{BoundarySink, HarnessState};
    use serde_json::{json, to_value};

    let host = TestHost::new(Arc::new(TestModel::new()));
    let first = agent()
        .run(
            (),
            input("first"),
            host.checkpoint_bindings().0,
            RunOverrides::default(),
        )
        .await
        .unwrap();
    let cut = first.checkpoint.latest_candidate().unwrap();
    let mut wire = to_value(&*cut).unwrap();
    let mut empty = to_value(HarnessState::new(
        cut.state().history.clone(),
        cut.state().model_profile.clone(),
        cut.state().frontier.clone(),
    ))
    .unwrap();
    wire["state"]["owlagent.usage"] = empty["owlagent.usage"].take();
    wire["state"]["owlagent.usage"]["snapshot"]["scope"]["usage_id"] =
        json!("x".repeat(owlagent_core::MAX_USAGE_SNAPSHOT_BYTES + 1));
    wire["cut_id"] = json!("large-fixture");
    wire["boundary_seq"] = json!(cut.boundary_seq() + 1);
    let malformed = Arc::new(serde_json::from_value::<CheckpointCandidate>(wire).unwrap());
    assert!(matches!(
        host.checkpoints().publish(malformed.clone()).await,
        Publication::Committed(_)
    ));
    let request = RestoreRequest {
        input: Some(input("second")),
        ..resume(malformed.clone())
    };
    let mut stream = agent().stream_from(
        (),
        request,
        host.successor_bindings(&malformed).unwrap().0,
        RunOverrides::default(),
    );
    let Some(HarnessRunEvent::Result(event)) = stream.next().await else {
        panic!("expected safe prestart rejection, not a truncated stream")
    };
    assert!(
        matches!(event.result.outcome.disposition(), RunDisposition::Failed(failure) if failure.code == "usage_resume_required")
    );
    assert_eq!(event.result.history.messages.as_slice(), []);
    assert!(stream.next().await.is_none());
    assert_eq!(host.evidence().admissions.len(), 1);
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "checks the original and cold Runs together"
)]
async fn provider_waiting_cold_restore_retains_pending_blob_and_original_receipt() {
    use owlagent_core::{Message, RequestPart, SubmissionId};
    use owlagent_harness::steering::{
        DeliveryEvidence, HandoffMode, SteeringAdmission, SteeringOptions,
    };
    use owlagent_model::testing::StepBarrier;

    let (mut barrier, waiter) = StepBarrier::pair();
    let mut first = left_open();
    first.insert(first.len() - 1, Step::Pause(waiter));
    let mut profile = owlagent_model::testing::fixture_profile();
    profile.capabilities.media_bytes = owlagent_model::Support::Yes;
    profile.capabilities.image_mime = Some(BTreeSet::from(["image/png".into()]));
    let model = Arc::new(
        ScriptedModel::from_steps([
            first,
            close(2, 110),
            vec![
                Step::Emit(ProviderEvent::PartStart {
                    id: 1,
                    kind: PartKind::Text,
                }),
                Step::Emit(ProviderEvent::PartDelta {
                    id: 1,
                    delta: PartDelta::Text("restored".into()),
                }),
                Step::Emit(ProviderEvent::PartEnd { id: 1, value: None }),
                Step::Emit(ProviderEvent::Finished {
                    reason: FinishReason::Stop,
                    safe_detail: None,
                }),
            ],
        ])
        .with_profile(profile),
    );
    let host = TestHost::new(model.clone());
    let checkpoints = host.checkpoints();
    checkpoints.fault_next(BoundaryKind::Terminal, CutFault::Reject);
    let (bindings, _) = host.checkpoint_bindings();
    let identity = bindings.identity().clone();
    let agent = agent();
    let stream = agent.stream((), input("first"), bindings, RunOverrides::default());
    let steering = stream.steering();
    let task = tokio::spawn(stream.collect());
    barrier.arrived().await.unwrap();
    let offer = SteeringAdmission {
        input: media_input(),
        submission_id: SubmissionId::new("waiting-media"),
        mode: HandoffMode::Queued,
    };
    let receipt = steering
        .submit(offer.clone(), SteeringOptions::default(), |record| {
            checkpoints.accept_steering(&identity, record)
        })
        .await
        .unwrap();
    barrier.release();
    let first = task.await.unwrap().unwrap();
    assert_eq!(first.outcome.disposition(), &RunDisposition::Suspended);
    assert_eq!(
        steering.delivery(&receipt.input.source, &receipt.submission_id),
        DeliveryEvidence::Pending(receipt.clone())
    );
    let cut = checkpoints.head(&identity.history).unwrap();
    assert_eq!(cut.kind(), BoundaryKind::Waiting);
    assert_ne!(cut.refs(), []);
    assert_eq!(
        steering
            .submit(offer.clone(), SteeringOptions::default(), |_| panic!(
                "already accepted"
            ))
            .await
            .unwrap(),
        receipt
    );
    let after_seal = SteeringAdmission {
        input: input("late"),
        submission_id: SubmissionId::new("late"),
        mode: HandoffMode::Queued,
    };
    assert_eq!(
        steering
            .submit(after_seal, SteeringOptions::default(), |_| panic!(
                "sealed guard"
            ))
            .await
            .unwrap_err()
            .code,
        "run_not_active"
    );

    let cold = Arc::new(
        serde_json::from_slice::<CheckpointCandidate>(&serde_json::to_vec(&*cut).unwrap()).unwrap(),
    );
    let mut request = RestoreRequest::new(cold.clone());
    request.resume_usage = true;
    request.input = Some(input("new"));
    let stream = agent.stream_from(
        (),
        request,
        host.successor_bindings(&cold).unwrap().0,
        RunOverrides::default(),
    );
    let handle = stream.steering();
    let restored = stream.collect().await.unwrap();
    assert_eq!(restored.output.as_deref(), Some("restored"));
    assert_eq!(
        handle.delivery(&receipt.input.source, &receipt.submission_id),
        DeliveryEvidence::Incorporated(receipt)
    );
    let inputs: Vec<_> = restored
        .history
        .messages
        .iter()
        .filter_map(|message| match message {
            Message::Request(request) => Some(request.parts.iter()),
            Message::Response(_) => None,
        })
        .flatten()
        .filter_map(|part| match part {
            RequestPart::UserInput { input, .. } => Some(input.input_id.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(inputs, ["first", "media", "new"]);
    let dispatched = model.received();
    assert_eq!(dispatched[0].1.call_id, dispatched[1].1.call_id);
    assert_ne!(dispatched[1].1.call_id, dispatched[2].1.call_id);
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "checks both CAS orders and cold restore of the winner"
)]
async fn withdrawal_cas_fences_observation_and_reconciles_the_same_cut() {
    use owlagent_core::{CutId, SubmissionId};
    use owlagent_harness::steering::{
        DeliveryEvidence, HandoffMode, SteeringAdmission, SteeringOptions,
    };
    use owlagent_model::testing::StepBarrier;

    for competing_fact in [
        Some("accept"),
        Some("incorporate"),
        Some("disclose"),
        Some("unknown"),
        None,
    ] {
        let unknown = competing_fact == Some("unknown");
        let (mut barrier, waiter) = StepBarrier::pair();
        let mut model = ScriptedModel::from_steps([vec![Step::Pause(waiter)]]);
        if unknown {
            let mut profile = owlagent_model::testing::fixture_profile();
            profile.capabilities.media_bytes = owlagent_model::Support::Yes;
            profile.capabilities.image_mime = Some(["image/png".into()].into());
            model = model.with_profile(profile);
        }
        let host = TestHost::new(Arc::new(model));
        let checkpoints = host.checkpoints();
        let (bindings, cancellation) = host.checkpoint_bindings();
        let writer = bindings.identity().clone();
        let initial = if unknown {
            RunInput {
                key: input("retained-media").key,
                ..media_input()
            }
        } else {
            input("first")
        };
        let stream = agent().stream((), initial, bindings, RunOverrides::default());
        let handle = stream.steering();
        let task = tokio::spawn(stream.collect());
        barrier.arrived().await.unwrap();
        let offer = SteeringAdmission {
            input: media_input(),
            submission_id: SubmissionId::new("withdraw"),
            mode: HandoffMode::Queued,
        };
        let receipt = handle
            .submit(offer.clone(), SteeringOptions::default(), |record| {
                checkpoints.accept_steering(&writer, record)
            })
            .await
            .unwrap();
        cancellation.cancel();
        let terminal = task.await.unwrap().unwrap();
        assert_eq!(terminal.outcome.disposition(), &RunDisposition::Cancelled);
        let cut = checkpoints.head(&writer.history).unwrap();
        assert_eq!(cut.kind(), BoundaryKind::Terminal);
        assert_ne!(cut.refs(), []);
        let next = host.thread_bindings(&writer.history).0.identity().clone();
        let (proof, selection) = checkpoints
            .prove_withdrawal(&cut, &receipt.input, &next)
            .unwrap();
        assert!(
            cut.without_input(
                &input("absent").key,
                proof.clone(),
                &selection,
                CutId::new("wrong-key"),
                1
            )
            .is_err()
        );
        let successor = cut
            .without_input(
                &receipt.input,
                proof,
                &selection,
                CutId::new("without-media"),
                1,
            )
            .unwrap();
        assert_eq!(successor.cut().refs().is_empty(), !unknown);
        assert_eq!(successor.cut().state().pending_inputs, []);
        assert_eq!(
            successor.cut().state().withdrawn_inputs.as_slice(),
            std::slice::from_ref(&receipt.input)
        );
        assert_eq!(
            handle.delivery(&receipt.input.source, &receipt.submission_id),
            DeliveryEvidence::Pending(receipt.clone())
        );
        let deadline = (tokio::time::Instant::now() + std::time::Duration::from_secs(2)).into_std();
        let store = checkpoints.blobs();
        if unknown {
            checkpoints.fault_next(BoundaryKind::Terminal, CutFault::Unknown);
            let count = checkpoints.offers().len();
            let successor_id = successor.cut().cut_id().clone();
            assert!(matches!(
                successor
                    .claim(checkpoints.as_ref(), Some(store.as_ref()), deadline)
                    .await,
                Publication::Unknown(_)
            ));
            assert_eq!(checkpoints.offers().len(), count + 1);
            assert_eq!(
                checkpoints.head(&writer.history).unwrap().cut_id(),
                cut.cut_id()
            );
            assert!(host.successor_bindings(&cut).is_err());
            assert!(
                checkpoints
                    .record_input(&writer, &receipt.input, true)
                    .is_err()
            );
            assert!(
                checkpoints
                    .record_input(&next, &receipt.input, true)
                    .is_err()
            );
            assert!(
                !store
                    .retired()
                    .iter()
                    .any(|pin| pin.ends_with(successor_id.as_str()))
            );
        } else if let Some(competing_fact) = competing_fact {
            checkpoints.fault_next(BoundaryKind::Terminal, CutFault::Pause);
            let attempt = successor.claim(checkpoints.as_ref(), Some(store.as_ref()), deadline);
            let observe = async {
                checkpoints.wait_for_pause().await;
                if competing_fact == "accept" {
                    let mut newer = cut.state().admissions.as_ref().unwrap()[0].clone();
                    newer.receipt.input = input("newly-accepted").key;
                    newer.receipt.submission_id = SubmissionId::new("newly-accepted");
                    newer.receipt.position += 1;
                    checkpoints.accept_steering(&writer, &newer).unwrap();
                } else {
                    checkpoints
                        .record_input(&writer, &receipt.input, competing_fact == "disclose")
                        .unwrap();
                }
                checkpoints.resume_publish();
            };
            let (publication, ()) = tokio::join!(attempt, observe);
            assert!(matches!(publication, Publication::Rejected(_)));
            assert_eq!(
                checkpoints.head(&writer.history).unwrap().cut_id(),
                cut.cut_id()
            );
        } else {
            checkpoints.fault_next(BoundaryKind::Terminal, CutFault::LoseAck);
            let count = checkpoints.offers().len();
            let successor_cut = successor.cut().clone();
            assert!(matches!(
                successor
                    .claim(checkpoints.as_ref(), Some(store.as_ref()), deadline)
                    .await,
                Publication::Committed(_)
            ));
            assert_eq!(checkpoints.offers().len(), count + 1);
            assert!(
                checkpoints
                    .record_input(&writer, &receipt.input, true)
                    .is_err()
            );
            assert!(
                checkpoints
                    .prove_withdrawal(&cut, &receipt.input, &writer)
                    .is_err()
            );
            let mut resubmission = cut.state().admissions.as_ref().unwrap()[0].clone();
            resubmission.receipt.submission_id = SubmissionId::new("withdrawn-new-id");
            assert!(checkpoints.accept_steering(&next, &resubmission).is_err());
            let cold = Arc::new(
                serde_json::from_slice::<CheckpointCandidate>(
                    &serde_json::to_vec(&*successor_cut).unwrap(),
                )
                .unwrap(),
            );
            let mut restore = RestoreRequest::new(cold.clone());
            restore.input = Some(input("new"));
            let evidence = cold.state().unresolved_primary.clone().unwrap();
            let host = host.with_model(Arc::new(TestModel::new()));
            let bindings = host
                .successor_bindings(&cold)
                .unwrap()
                .0
                .with_model_recovery(owlagent_harness::run::ModelRecoveryPolicy {
                    verify_effects: Some(Arc::new(move |_, observed| {
                        assert_eq!(observed, evidence.as_ref());
                        Box::pin(std::future::ready(Ok(())))
                    })),
                    ..Default::default()
                });
            let stream = agent().stream_from((), restore, bindings, RunOverrides::default());
            let handle = stream.steering();
            let restored = stream.collect().await.unwrap();
            assert_eq!(restored.outcome.disposition(), &RunDisposition::Completed);
            assert_eq!(
                handle.delivery(&receipt.input.source, &receipt.submission_id),
                DeliveryEvidence::ConfirmedNotDelivered(Some(receipt.clone()))
            );
            assert_eq!(
                handle
                    .submit(offer, SteeringOptions::default(), |_| panic!(
                        "withdrawn guard"
                    ))
                    .await
                    .unwrap(),
                receipt
            );
        }
    }
}

#[tokio::test]
async fn restore_requires_all_newer_accepted_facts_and_folds_exact_delta_duplicates() {
    use owlagent_core::{Message, RequestPart, SubmissionId};
    use owlagent_harness::{
        checkpoint::{PendingInput, RestorePendingInput},
        steering::{
            AdmissionRecord, DeliveryEvidence, HandoffAction, HandoffMode, SteeringReceipt,
        },
    };
    use sha2::{Digest, Sha256};

    for include_delta in [false, true] {
        let host = TestHost::new(Arc::new(TestModel::new()));
        let checkpoints = host.checkpoints();
        let bindings = host.checkpoint_bindings().0;
        let identity = bindings.identity().clone();
        let agent = agent();
        let first = agent
            .run((), input("first"), bindings, RunOverrides::default())
            .await
            .unwrap();
        assert_eq!(first.outcome.disposition(), &RunDisposition::Completed);
        let cut = checkpoints.head(&identity.history).unwrap();
        let mut delta_input = input("before-new");
        let record = AdmissionRecord {
            receipt: SteeringReceipt {
                input: delta_input.key.clone(),
                submission_id: SubmissionId::new("after-cut"),
                mode: HandoffMode::Queued,
                action: HandoffAction::Queue,
                position: 1,
            },
            fingerprint: hex::encode(Sha256::digest(
                serde_json::to_vec(&delta_input.content).unwrap(),
            )),
        };
        checkpoints.accept_steering(&identity, &record).unwrap();
        let mut request = RestoreRequest::new(cut.clone());
        if include_delta {
            let delta = RestorePendingInput {
                record: record.clone(),
                input: PendingInput {
                    key: delta_input.key,
                    content: std::mem::take(&mut delta_input.content),
                },
            };
            request.pending = vec![delta.clone(), delta];
        }
        request.input = Some(input("new"));
        let stream = agent.stream_from(
            (),
            request,
            host.successor_bindings(&cut).unwrap().0,
            RunOverrides::default(),
        );
        let handle = stream.steering();
        let result = stream.collect().await.unwrap();
        if include_delta {
            assert_eq!(result.outcome.disposition(), &RunDisposition::Completed);
            assert_eq!(
                handle.delivery(&record.receipt.input.source, &record.receipt.submission_id),
                DeliveryEvidence::Incorporated(record.receipt.clone())
            );
            let seen: Vec<_> = result
                .history
                .messages
                .iter()
                .filter_map(|event| match event {
                    Message::Request(request) => Some(request.parts.iter()),
                    Message::Response(_) => None,
                })
                .flatten()
                .filter_map(|part| match part {
                    RequestPart::UserInput { input, .. } => Some(input.input_id.as_str()),
                    _ => None,
                })
                .collect();
            assert_eq!(seen, ["first", "before-new", "new"]);
        } else {
            assert!(matches!(
                result.outcome.disposition(),
                RunDisposition::Failed(_)
            ));
            assert_eq!(host.evidence().admissions.len(), 1);
        }
    }
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "one authoritative checkpoint drives the latch, steering, and both cold successors"
)]
async fn provider_rebind_keeps_steering_closed_until_started_and_open_failures_need_verification() {
    use owlagent_core::{Message, RequestPart, SubmissionId};
    use owlagent_harness::{
        run::ModelRecoveryPolicy,
        steering::{HandoffMode, SteeringAdmission, SteeringOptions},
    };
    use owlagent_model::{DispatchEvidence, PartValue, testing::StepBarrier};
    use std::{
        sync::atomic::{AtomicUsize, Ordering},
        time::Duration,
    };
    use tokio::{sync::Notify, time::timeout};

    for (wrong_predecessor, interrupt) in [(true, false), (false, false), (false, true)] {
        let (mut opened, waiter) = StepBarrier::pair();
        let mut second = vec![Step::Pause(waiter)];
        if interrupt {
            second.push(Step::Emit(ProviderEvent::Interrupted(continued_failure())));
        } else {
            second.extend(close(2, 110));
        }
        let replacement = vec![
            Step::Emit(ProviderEvent::PartStart {
                id: 1,
                kind: PartKind::Text,
            }),
            Step::Emit(ProviderEvent::PartEnd {
                id: 1,
                value: Some(PartValue::Text("replacement".into())),
            }),
            Step::Emit(ProviderEvent::Finished {
                reason: FinishReason::Stop,
                safe_detail: None,
            }),
        ];
        let model = Arc::new(ScriptedModel::from_steps([
            left_open(),
            second,
            replacement,
        ]));
        let host = TestHost::new(model.clone());
        let waiting = suspended_cut(&host).await;
        let checkpoints = host.checkpoints();
        let prior_offers = checkpoints.offers();
        let latch = Arc::new((Notify::new(), Notify::new()));
        let bindings = host
            .successor_bindings(&waiting)
            .unwrap()
            .0
            .with_restore_authority(Arc::new(RebindFixture {
                host: host.clone(),
                wrong_predecessor,
                latch: Some(latch.clone()),
            }));
        let writer = bindings.identity().clone();
        let mut stream = agent().stream_from(
            (),
            resume(waiting.clone()),
            bindings,
            RunOverrides::default(),
        );
        let handle = stream.steering();
        let runner = tokio::spawn(async move {
            let mut observations = Vec::new();
            loop {
                match stream.next().await.unwrap() {
                    HarnessRunEvent::Observation { observation, .. } => {
                        observations.push(observation);
                    }
                    HarnessRunEvent::Result(event) => break (observations, event.result),
                }
            }
        });
        timeout(Duration::from_secs(2), latch.0.notified())
            .await
            .unwrap();
        let guards = AtomicUsize::new(0);
        let next = input("queued-after-rebind");
        let submitting = handle.submit(
            SteeringAdmission {
                input: next.clone(),
                submission_id: SubmissionId::new("rebind-race"),
                mode: HandoffMode::Queued,
            },
            SteeringOptions::default(),
            |record| {
                guards.fetch_add(1, Ordering::SeqCst);
                checkpoints.accept_steering(&writer, record)
            },
        );
        tokio::pin!(submitting);
        assert!(futures_util::poll!(&mut submitting).is_pending());
        assert_eq!(guards.load(Ordering::SeqCst), 0);
        latch.1.notify_one();
        if !wrong_predecessor {
            timeout(Duration::from_secs(2), opened.arrived())
                .await
                .unwrap()
                .unwrap();
        }
        let receipt = timeout(Duration::from_secs(2), &mut submitting)
            .await
            .unwrap();
        if !wrong_predecessor {
            opened.release();
        }
        let (observations, result) = timeout(Duration::from_secs(2), runner)
            .await
            .unwrap()
            .unwrap();
        if wrong_predecessor {
            assert!(receipt.is_err());
            assert_eq!(guards.load(Ordering::SeqCst), 0);
            assert!(
                observations.is_empty(),
                "unexpected prestart observations: {observations:?}"
            );
            assert!(result.checkpoint.latest_candidate().is_none());
            assert_eq!(checkpoints.offers(), prior_offers);
            assert_eq!(
                checkpoints.head(&writer.history).unwrap().cut_id(),
                waiting.cut_id()
            );
            assert_eq!(model.received().len(), 1);
            continue;
        }
        let receipt = receipt.unwrap();
        assert_eq!(guards.load(Ordering::SeqCst), 1);
        assert!(matches!(
            observations.first(),
            Some(HarnessObservation::RunStarted)
        ));
        assert!(observations.iter().skip(1).any(|event| matches!(event, HarnessObservation::SteeringAccepted(accepted) if accepted == &receipt)));
        if !interrupt {
            continue;
        }
        assert!(
            matches!(result.outcome.disposition(), RunDisposition::Failed(failure) if failure.code == "fixture_continuation_failed")
        );
        let terminal = checkpoints.head(&writer.history).unwrap();
        assert_eq!(terminal.kind(), BoundaryKind::Terminal);
        let expected = *terminal.state().unresolved_primary.clone().unwrap();
        assert_eq!(expected.dispatch, DispatchEvidence::Dispatched);
        let cold: CheckpointCandidate =
            serde_json::from_slice(&serde_json::to_vec(&*terminal).unwrap()).unwrap();
        let cold = Arc::new(cold);
        let refused = agent()
            .run_from(
                (),
                RestoreRequest::new(cold.clone()),
                host.successor_bindings(&cold).unwrap().0,
                RunOverrides::default(),
            )
            .await
            .unwrap();
        assert!(
            matches!(refused.outcome.disposition(), RunDisposition::Failed(failure) if failure.code == "model_recovery_unresolved")
        );
        assert_eq!(model.received().len(), 2);
        let binding = host
            .successor_bindings(&cold)
            .unwrap()
            .0
            .with_model_recovery(ModelRecoveryPolicy {
                verify_effects: Some(Arc::new(move |_, evidence| {
                    assert_eq!(evidence, &expected);
                    Box::pin(std::future::ready(Ok(())))
                })),
                ..Default::default()
            });
        let restored = agent()
            .run_from((), resume(cold), binding, RunOverrides::default())
            .await
            .unwrap();
        assert_eq!(restored.output.as_deref(), Some("replacement"));
        let requests = model.received();
        assert_eq!(requests.len(), 3);
        let sent = requests[2]
            .0
            .history()
            .messages
            .iter()
            .filter_map(|message| match message {
                Message::Request(request) => Some(request.parts.iter()),
                Message::Response(_) => None,
            })
            .flatten()
            .filter_map(|part| match part {
                RequestPart::UserInput { input, .. } => Some(input),
                _ => None,
            })
            .collect::<Vec<_>>();
        assert_eq!(sent, [&next.key]);
    }
}

#[test]
fn checkpoint_validate_inputs_enforces_steering_receipt_order_and_incorporation() {
    use owlagent_core::{
        CanonicalHistory, CutId, HistoryScope, LineageId, Message, ModelRequest, RequestPart,
        RunId, SubmissionId, ThreadId,
    };
    use owlagent_harness::{
        checkpoint::{HarnessState, PendingInput, PublicationSelection},
        steering::{AdmissionRecord, HandoffAction, HandoffMode, SteeringReceipt},
    };
    use owlagent_model::Model;

    let scope = HistoryScope {
        thread_id: ThreadId::new("thread-order"),
        lineage_id: LineageId::new("lineage-order"),
    };
    let profile = TestModel::new().profile().clone();
    let initial = input("initial");
    let selection = PublicationSelection {
        scope: scope.clone(),
        writer_run: RunId::new("run-order"),
        predecessor_cut_id: None,
        base_revision: 0,
        writer_epoch: 1,
    };
    let pending = |id| PendingInput {
        key: input(id).key,
        content: vec![Content::Text(id.into())],
    };
    let (a, b, seed) = (pending("a"), pending("b"), pending("host-seed"));
    let record = |key: &InputKey, sub: &str, position: u64| AdmissionRecord {
        receipt: SteeringReceipt {
            input: key.clone(),
            submission_id: SubmissionId::new(sub),
            mode: HandoffMode::Queued,
            action: HandoffAction::Queue,
            position,
        },
        fingerprint: "0".repeat(64),
    };
    let admissions = Some(vec![record(&a.key, "sub-a", 1), record(&b.key, "sub-b", 2)]);
    let build = |id: &str, pending_inputs: Vec<PendingInput>, incorporated: Vec<InputKey>| {
        let mut state = HarnessState::new(
            CanonicalHistory {
                scope: scope.clone(),
                messages: vec![Message::Request(ModelRequest {
                    parts: vec![RequestPart::UserInput {
                        input: initial.key.clone(),
                        content: initial.content.clone(),
                        annotations: std::collections::BTreeMap::new(),
                    }],
                    annotations: std::collections::BTreeMap::new(),
                })],
            },
            profile.clone(),
            Frontier::Interrupted,
        );
        state.admissions.clone_from(&admissions);
        state.pending_inputs = pending_inputs;
        CheckpointCandidate::new(CutId::new(id), &selection, 1, 0, state, incorporated)
    };

    // Valid: steering receipts A@1, B@2 in order alongside a receipt-free Host seed.
    assert!(
        build(
            "cut-valid",
            vec![seed, a.clone(), b.clone()],
            vec![initial.key.clone()]
        )
        .is_ok()
    );
    // Invalid: A@1, B@2 receipts present, but pending_inputs are reversed [B, A].
    assert_eq!(
        build(
            "cut-reversed",
            vec![b.clone(), a.clone()],
            vec![initial.key.clone()]
        )
        .err()
        .unwrap()
        .code,
        "checkpoint_frontier_invalid"
    );
    // Invalid: later receipt B@2 is incorporated while earlier receipt A@1 is still pending.
    assert_eq!(
        build("cut-skipped", vec![a], vec![initial.key.clone(), b.key])
            .err()
            .unwrap()
            .code,
        "checkpoint_frontier_invalid"
    );
}
