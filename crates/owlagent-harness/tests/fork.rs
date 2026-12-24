#![cfg(feature = "testing")]

use std::{
    collections::BTreeMap,
    sync::Arc,
    time::{Duration, Instant},
};

use bytes::Bytes;
use owlagent_core::{
    BlobRef, BytesValue, CanonicalHistory, Content, CutId, HistoryScope, InputId, InputKey,
    InputSource, LineageId, Message, ModelRequest, RequestPart, ResponseId, ThreadId,
};
use owlagent_harness::{
    HarnessBuilder, RunInput,
    capability::{CapabilityId, CapabilityState, Namespace},
    checkpoint::{
        BoundarySink, CheckpointCandidate, CheckpointCompatibility, ForkStores, ForkTarget,
        Frontier, HarnessState, PassiveChild, PendingInput, PortableState, Publication,
        PublicationSelection, RestoreRequest,
    },
    composition::{ModelCostPolicy, OutputContract},
    run::{RunDisposition, RunOverrides},
    testing::{BlobFault, TestHost},
};
use owlagent_model::{
    FinishReason, PartDelta, PartKind, ProviderEvent,
    testing::{ScriptedModel, Step, fixture_profile},
};
use owlagent_storage::{
    StoreError,
    reference::InMemoryStateBlobStore,
    state::{PinId, StateBlobStore, StateStoreConfig},
};

fn state(id: &str) -> (HarnessState, Vec<InputKey>) {
    let input = InputKey {
        source: InputSource::new("fork-test"),
        input_id: InputId::new(id),
    };
    let history = CanonicalHistory {
        scope: HistoryScope {
            thread_id: ThreadId::new(id),
            lineage_id: LineageId::new(id),
        },
        messages: vec![Message::Request(ModelRequest {
            parts: vec![RequestPart::UserInput {
                input: input.clone(),
                content: vec![Content::Text(format!("History {id}"))],
                annotations: BTreeMap::new(),
            }],
            annotations: BTreeMap::new(),
        })],
    };
    let mut state = HarnessState::new(history, fixture_profile(), Frontier::Interrupted);
    state.compatibility = Some(CheckpointCompatibility {
        definition: "fixture-definition".into(),
        output: "fixture-output".into(),
    });
    (state, vec![input])
}

async fn external_child(
    store: &dyn StateBlobStore,
    pin: &PinId,
    state: HarnessState,
    inputs: Vec<InputKey>,
) -> PortableState {
    let mut child = (PassiveChild {
        state,
        incorporated_inputs: inputs,
    })
    .encode()
    .unwrap();
    let BytesValue::Inline(payload) = child.payload else {
        panic!("inline codec")
    };
    child.payload = BytesValue::Ref(store.put(pin, payload).await.unwrap());
    child
}

async fn decode(store: &dyn StateBlobStore, entry: &PortableState) -> PassiveChild {
    let payload = match &entry.payload {
        BytesValue::Inline(bytes) => bytes.clone(),
        BytesValue::Ref(reference) => store.load(reference).await.unwrap(),
    };
    serde_json::from_slice(&payload).unwrap()
}

fn source() -> InMemoryStateBlobStore {
    InMemoryStateBlobStore::new(StateStoreConfig {
        scope: "fork-source-only".into(),
        authorize: Arc::new(|_, _| true),
    })
}

fn cut(state: HarnessState, inputs: Vec<InputKey>) -> CheckpointCandidate {
    use owlagent_core::RunId;
    let selection = PublicationSelection {
        scope: state.history.scope.clone(),
        writer_run: RunId::new("source-writer"),
        predecessor_cut_id: None,
        base_revision: 0,
        writer_epoch: 1,
    };
    CheckpointCandidate::new(CutId::new("source-cut"), &selection, 1, 0, state, inputs).unwrap()
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "one end-to-end fixture follows the nested cut across publication and restore"
)]
async fn fork_reauthorizes_nested_state_and_round_trips_passive_children_after_publish() {
    let source = source();
    let pin = PinId::new("source-live");
    let model = Arc::new(ScriptedModel::from_steps([vec![
        Step::Emit(ProviderEvent::PartStart {
            id: 1,
            kind: PartKind::Text,
        }),
        Step::Emit(ProviderEvent::PartDelta {
            id: 1,
            delta: PartDelta::Text("fork complete".into()),
        }),
        Step::Emit(ProviderEvent::PartEnd { id: 1, value: None }),
        Step::Emit(ProviderEvent::Finished {
            reason: FinishReason::Stop,
            safe_detail: None,
        }),
    ]]));
    let host = TestHost::new(model);
    let target_store = host.checkpoints().blobs();
    let (mut root, incorporated) = state("root");
    let (mut child, child_inputs) = state("child");
    let (mut grandchild, grandchild_inputs) = state("grandchild");
    let env = source
        .put(&pin, Bytes::from_static(b"never transfer this environment"))
        .await
        .unwrap();
    for node in [&mut root, &mut child, &mut grandchild] {
        node.environments.insert(
            "old-host".into(),
            PortableState {
                version: 1,
                payload: BytesValue::Ref(env.clone()),
                refs: Vec::new(),
            },
        );
    }
    let active = source
        .put(&pin, Bytes::from_static(b"active payload"))
        .await
        .unwrap();
    let inactive = source
        .put(&pin, Bytes::from_static(b"inactive payload"))
        .await
        .unwrap();
    let embedded = source
        .put(&pin, Bytes::from_static(b"embedded reference"))
        .await
        .unwrap();
    root.capabilities = CapabilityState::new([
        Namespace {
            id: CapabilityId::new("active"),
            version: 1,
            payload: BytesValue::Ref(active.clone()),
            refs: Vec::new(),
        },
        Namespace {
            id: CapabilityId::new("inactive"),
            version: 1,
            payload: BytesValue::Inline(Bytes::copy_from_slice(embedded.locator.as_bytes())),
            refs: vec![embedded.clone()],
        },
    ])
    .unwrap();
    grandchild.companions.push(inactive.clone());
    child
        .children
        .push(external_child(&source, &pin, grandchild, grandchild_inputs.clone()).await);
    root.children
        .push(external_child(&source, &pin, child, child_inputs.clone()).await);
    root.retired.push(ResponseId::new("prior-retired"));
    let source = (source, cut(root, incorporated.clone()));
    let target = ForkTarget::allocate();
    let writer = host.initial_checkpoint_selection(&target.scope).unwrap();
    let rebind = |namespace: &Namespace, mappings: &[(BlobRef, BlobRef)]| {
        let [(old, new)] = mappings else {
            panic!("one declared embedded reference")
        };
        let BytesValue::Inline(bytes) = &namespace.payload else {
            panic!("authorized payload")
        };
        assert_eq!(bytes.as_ref(), old.locator.as_bytes());
        Ok(BytesValue::Inline(Bytes::copy_from_slice(
            new.locator.as_bytes(),
        )))
    };
    let successor = Arc::new(
        source
            .1
            .fork(
                &target,
                &writer,
                ForkStores {
                    source: Some(&source.0),
                    target: Some(target_store.as_ref()),
                    rebind_namespace: Some(&rebind),
                    verify_external_settlement: None,
                },
                Instant::now() + Duration::from_secs(5),
            )
            .await
            .unwrap(),
    );
    assert_eq!(successor.state().history.scope, target.scope);
    assert_ne!(successor.run_id(), source.1.run_id());
    assert_eq!(successor.incorporated_inputs(), incorporated);
    assert_eq!(
        successor.state().retired,
        [ResponseId::new("prior-retired")]
    );
    assert_eq!(successor.state().execution.high_water, 0);
    assert!(successor.state().admissions.is_none());
    let copied_child = decode(target_store.as_ref(), &successor.state().children[0]).await;
    let copied_grandchild = decode(target_store.as_ref(), &copied_child.state.children[0]).await;
    assert_eq!(copied_child.incorporated_inputs, child_inputs);
    assert_eq!(copied_grandchild.incorporated_inputs, grandchild_inputs);
    assert_ne!(
        copied_child.state.history.scope.thread_id,
        ThreadId::new("child")
    );
    assert_ne!(
        copied_grandchild.state.history.scope.thread_id,
        ThreadId::new("grandchild")
    );
    assert!(successor.state().environments.is_empty());
    assert!(copied_child.state.environments.is_empty());
    assert!(copied_grandchild.state.environments.is_empty());
    assert!(source.1.state().environments.contains_key("old-host"));
    assert!(
        successor
            .refs()
            .iter()
            .all(|new| new.integrity != env.integrity)
    );
    assert_eq!(
        target_store.load(&active).await,
        Err(StoreError::InvalidRef)
    );
    assert_eq!(
        source.0.load(&active).await.unwrap(),
        Bytes::from_static(b"active payload")
    );
    assert!(matches!(
        host.publish(successor.clone()).await,
        Publication::Committed(_)
    ));
    let mut request = RestoreRequest::new(successor.clone());
    request.input = Some(RunInput {
        key: InputKey {
            source: InputSource::new("fork-test"),
            input_id: InputId::new("followup"),
        },
        content: vec![Content::Text("continue".into())],
    });
    let result = HarnessBuilder::new("fork")
        .output(OutputContract::text())
        .cost_policy(ModelCostPolicy::Disabled)
        .build()
        .unwrap()
        .run_from(
            (),
            request,
            host.successor_bindings(&successor).unwrap().0,
            RunOverrides::default(),
        )
        .await
        .unwrap();
    assert_eq!(result.outcome.disposition(), &RunDisposition::Completed);
    let recut = result.checkpoint.latest_candidate().unwrap();
    let reloaded = decode(target_store.as_ref(), &recut.state().children[0]).await;
    assert_eq!(
        reloaded.state.history.scope,
        copied_child.state.history.scope
    );
    assert_eq!(reloaded.state.children.len(), 1);
    assert!(
        recut
            .state()
            .capabilities
            .get(&CapabilityId::new("inactive"))
            .is_some()
    );
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "exercise several failure classes against the same cross-store fork fixture"
)]
async fn fork_rejects_pending_or_opaque_children_and_reclaims_only_definite_target_failures() {
    let source = source();
    let host = TestHost::new(Arc::new(ScriptedModel::from_steps([])));
    let target_store = host.checkpoints().blobs();
    for mode in [
        "pending",
        "opaque",
        "incomplete child closure",
        "source denied",
        "missing",
        "corrupt",
        "unbound codec",
        "target reject",
        "target unknown",
    ] {
        let (mut root, incorporated) = state("root");
        let target = ForkTarget::allocate();
        let writer = host.initial_checkpoint_selection(&target.scope).unwrap();
        let original_pin = PinId::new("original");
        let reference = source
            .put(&original_pin, Bytes::from_static(b"companion"))
            .await
            .unwrap();
        match mode {
            "pending" => root.pending_inputs.push(PendingInput {
                key: InputKey {
                    source: InputSource::new("fork-test"),
                    input_id: InputId::new("unincorporated"),
                },
                content: vec![Content::Text("pending".into())],
            }),
            "opaque" => root.children.push(PortableState {
                version: 7,
                payload: BytesValue::Inline(Bytes::from_static(b"opaque")),
                refs: Vec::new(),
            }),
            "incomplete child closure" => {
                let (mut child, child_inputs) = state("incomplete-child");
                child.companions.push(reference.clone());
                let mut child = external_child(&source, &original_pin, child, child_inputs).await;
                child.refs.clear();
                root.children.push(child);
            }
            "source denied" => root.companions.push(reference.clone()),
            "missing" => {
                let mut missing = reference.clone();
                missing.locator.push_str("missing");
                root.companions.push(missing);
            }
            "corrupt" => {
                let mut corrupt = reference.clone();
                corrupt.expected_len += 1;
                root.companions.push(corrupt);
            }
            "unbound codec" => {
                root.capabilities = CapabilityState::new([Namespace {
                    id: CapabilityId::new("opaque"),
                    version: 1,
                    payload: BytesValue::Inline(Bytes::from_static(b"foreign locator encoding")),
                    refs: vec![reference.clone()],
                }])
                .unwrap();
            }
            _ => {
                root.companions.push(reference.clone());
                target_store.fault_next(BlobFault::Pin(if mode == "target reject" {
                    StoreError::Denied
                } else {
                    StoreError::OutcomeUnknown
                }));
            }
        }
        let denied_source = InMemoryStateBlobStore::new(StateStoreConfig {
            scope: "fork-source-only".into(),
            authorize: Arc::new(|_, _| false),
        });
        let result = cut(root, incorporated)
            .fork(
                &target,
                &writer,
                ForkStores {
                    source: Some(if mode == "source denied" {
                        &denied_source
                    } else {
                        &source
                    }),
                    target: Some(target_store.as_ref()),
                    rebind_namespace: None,
                    verify_external_settlement: None,
                },
                Instant::now() + Duration::from_secs(5),
            )
            .await;
        assert!(result.is_err(), "{mode}");
        let pin = target.pin_id();
        let retired = target_store.retired().iter().any(|id| id == pin.as_str());
        match mode {
            "target unknown" => {
                assert_eq!(
                    result.err().unwrap().code,
                    "checkpoint_fork_outcome_unknown"
                );
                assert!(!retired);
            }
            "target reject" | "unbound codec" => assert!(retired),
            _ => assert!(!retired),
        }
        assert_eq!(
            source.load(&reference).await.unwrap(),
            Bytes::from_static(b"companion")
        );
    }
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "compare the same release receipt as its execution moves from open to settled"
)]
async fn fork_preserves_a_settled_release_as_history_without_transferring_execution() {
    use owlagent_core::{
        CallDisposition, CallKey, EffectDisposition, ExecutionId, ModelResponse, OccurrenceId,
        OperationId, ResponsePart, ResponseStatus, RunId, TargetOccurrence, ToolCallPart,
        ToolReturnPart,
    };
    use owlagent_harness::tools::{
        AdmissionKey, EffectOwner, EffectTarget, ExecutionEntry, ExecutionOwner, ExecutionState,
        ExecutionStatus, OperationEvidence, OrderingPolicy, ReleaseReceipt,
    };
    let (mut original, inputs) = state("settled-release");
    let response = ResponseId::new("released-response");
    let call = CallKey {
        response_id: response.clone(),
        ordinal: 0,
    };
    let execution = ExecutionId::new("old-handle");
    let admission = AdmissionKey {
        scope: original.history.scope.clone(),
        owner: EffectOwner::Tool {
            occurrence: TargetOccurrence {
                call: call.clone(),
                path: vec![OccurrenceId::new("fixture")],
            },
            execution: None,
        },
    };
    original.history.messages.extend([
        Message::Response(ModelResponse {
            id: response,
            provider_response_id: Some("old-route".into()),
            status: ResponseStatus::Accepted,
            parts: vec![ResponsePart::ToolCall(ToolCallPart {
                key: call.clone(),
                provider_call_id: None,
                tool_name: "fixture".into(),
                arguments: None,
                annotations: BTreeMap::new(),
            })],
            annotations: BTreeMap::new(),
        }),
        Message::Request(ModelRequest {
            parts: vec![RequestPart::ToolReturn(ToolReturnPart {
                call,
                disposition: CallDisposition::Retained {
                    execution_id: execution.clone(),
                },
                content: vec![Content::Text("historical release report".into())],
                annotations: BTreeMap::new(),
            })],
            annotations: BTreeMap::new(),
        }),
    ]);
    let host = TestHost::new(Arc::new(ScriptedModel::from_steps([])));
    for owner in [
        ExecutionOwner::Runtime,
        ExecutionOwner::AdmissionUnknown,
        ExecutionOwner::Unowned,
        ExecutionOwner::Settled,
    ] {
        let target = ForkTarget::allocate();
        let selection = host.initial_checkpoint_selection(&target.scope).unwrap();
        original.execution = ExecutionState {
            high_water: 1,
            entries: vec![ExecutionEntry {
                admission: admission.clone(),
                position: 1,
                producing_run: RunId::new("source-writer"),
                principal: "fixture".into(),
                policy: OrderingPolicy::Barrier,
                predecessors: vec![],
                parent: None,
                execution: Some(execution.clone()),
                owner: owner.clone(),
                foreground_done: true,
                receipt: Some(ReleaseReceipt {
                    execution: execution.clone(),
                    status_at_release: ExecutionStatus::Running,
                }),
                operations: vec![OperationEvidence {
                    target: EffectTarget {
                        surface: "fixture".into(),
                        provider: None,
                        device: None,
                        generation: None,
                        session: None,
                    },
                    operation: OperationId::new("original-operation"),
                    disposition: Some(if owner == ExecutionOwner::Settled {
                        EffectDisposition::Terminal {
                            outcome: owlagent_core::TerminalEffectOutcome::Succeeded,
                        }
                    } else {
                        EffectDisposition::Dispatched
                    }),
                }],
                resolution: None,
            }],
        };
        let original_cut = cut(original.clone(), inputs.clone());
        let result = original_cut
            .fork(
                &target,
                &selection,
                ForkStores {
                    source: None,
                    target: None,
                    rebind_namespace: None,
                    verify_external_settlement: None,
                },
                Instant::now() + Duration::from_secs(5),
            )
            .await;
        if owner == ExecutionOwner::Settled {
            let derived = result.unwrap();
            assert_eq!(
                derived.state().history.messages[2],
                original.history.messages[2]
            );
            assert_eq!(derived.state().execution, ExecutionState::default());
            assert_ne!(derived.state().history.scope, admission.scope);
            let Message::Response(response) = &derived.state().history.messages[1] else {
                panic!("retained response");
            };
            assert_eq!(response.provider_response_id, None);
            let target = ForkTarget::allocate();
            let selection = host.initial_checkpoint_selection(&target.scope).unwrap();
            let forked_again = derived
                .fork(
                    &target,
                    &selection,
                    ForkStores {
                        source: None,
                        target: None,
                        rebind_namespace: None,
                        verify_external_settlement: None,
                    },
                    Instant::now() + Duration::from_secs(5),
                )
                .await
                .unwrap();
            assert_eq!(
                derived.state().history.messages,
                forked_again.state().history.messages
            );
            assert_eq!(forked_again.state().execution, ExecutionState::default());
            let (mut parent, parent_inputs) = state("historical-parent");
            parent.children.push(
                PassiveChild {
                    state: forked_again.state().clone(),
                    incorporated_inputs: forked_again.incorporated_inputs().to_vec(),
                }
                .encode()
                .unwrap(),
            );
            let target = ForkTarget::allocate();
            let selection = host.initial_checkpoint_selection(&target.scope).unwrap();
            let copied_parent = cut(parent, parent_inputs)
                .fork(
                    &target,
                    &selection,
                    ForkStores {
                        source: None,
                        target: None,
                        rebind_namespace: None,
                        verify_external_settlement: None,
                    },
                    Instant::now() + Duration::from_secs(5),
                )
                .await
                .unwrap();
            let child = decode(&source(), &copied_parent.state().children[0]).await;
            assert_eq!(
                child.state.history.messages,
                forked_again.state().history.messages
            );
            assert_eq!(child.state.execution, ExecutionState::default());
        } else {
            assert_eq!(
                result.err().unwrap().code,
                "checkpoint_fork_invalid",
                "{owner:?}"
            );
        }
    }
    for fault in [
        "missing entry",
        "wrong call",
        "wrong execution",
        "wrong operation",
        "settled unknown",
    ] {
        let mut attempted = original.clone();
        if fault == "missing entry" {
            attempted.execution = ExecutionState::default();
        } else {
            let entry = &mut attempted.execution.entries[0];
            match fault {
                "wrong call" => {
                    let EffectOwner::Tool { occurrence, .. } = &mut entry.admission.owner else {
                        unreachable!()
                    };
                    occurrence.call.ordinal += 1;
                }
                "wrong execution" => {
                    let unrelated = ExecutionId::new("unrelated-handle");
                    entry.execution = Some(unrelated.clone());
                    entry.receipt.as_mut().unwrap().execution = unrelated;
                }
                _ => {
                    let Message::Request(request) = &mut attempted.history.messages[2] else {
                        unreachable!()
                    };
                    let RequestPart::ToolReturn(reply) = &mut request.parts[0] else {
                        unreachable!()
                    };
                    reply.disposition = CallDisposition::Interrupted {
                        effect: EffectDisposition::UnknownEffect,
                        operations: vec![OperationId::new(if fault == "settled unknown" {
                            "original-operation"
                        } else {
                            "wrong-operation"
                        })],
                    };
                }
            }
        }
        let target = ForkTarget::allocate();
        let selection = host.initial_checkpoint_selection(&target.scope).unwrap();
        let derived = cut(attempted, inputs.clone())
            .fork(
                &target,
                &selection,
                ForkStores {
                    source: None,
                    target: None,
                    rebind_namespace: None,
                    verify_external_settlement: None,
                },
                Instant::now() + Duration::from_secs(5),
            )
            .await;
        if fault == "settled unknown" {
            assert_eq!(
                derived.unwrap().state().execution,
                ExecutionState::default()
            );
        } else {
            assert_eq!(
                derived.err().unwrap().code,
                "checkpoint_fork_invalid",
                "{fault}"
            );
        }
    }
    check_failed_effect_receipts(&host, &original, &inputs).await;
}

async fn fork_inline(
    host: &TestHost,
    source: &CheckpointCandidate,
) -> Result<CheckpointCandidate, owlagent_core::SafeFailure> {
    let target = ForkTarget::allocate();
    let selection = host.initial_checkpoint_selection(&target.scope).unwrap();
    source
        .fork(
            &target,
            &selection,
            ForkStores {
                source: None,
                target: None,
                rebind_namespace: None,
                verify_external_settlement: None,
            },
            Instant::now() + Duration::from_secs(5),
        )
        .await
}

async fn check_failed_effect_receipts(
    host: &TestHost,
    original: &HarnessState,
    inputs: &[InputKey],
) {
    use owlagent_core::{
        CallDisposition, EffectDisposition, ErrorKind, FailureCorrelation, OperationId, SafeFailure,
    };
    use owlagent_harness::tools::{EffectOwner, ExecutionState};
    for effect in [
        EffectDisposition::UnknownEffect,
        EffectDisposition::Dispatched,
    ] {
        for fault in ["missing", "wrong call", "wrong operation", "closed"] {
            let mut attempted = original.clone();
            let Message::Request(request) = &mut attempted.history.messages[2] else {
                unreachable!()
            };
            let RequestPart::ToolReturn(reply) = &mut request.parts[0] else {
                unreachable!()
            };
            reply.disposition = CallDisposition::Failed(SafeFailure {
                kind: ErrorKind::ToolOrExecution,
                code: "unconfirmed_failure".into(),
                message: "The tool failed before its effect could be verified.".into(),
                correlation: if fault == "wrong operation"
                    || effect == EffectDisposition::UnknownEffect
                {
                    Some(FailureCorrelation::Operation(OperationId::new(
                        if fault == "wrong operation" {
                            "wrong-operation"
                        } else {
                            "original-operation"
                        },
                    )))
                } else {
                    None
                },
                retry_hint: None,
                effect: Some(effect),
            });
            match fault {
                "missing" => attempted.execution = ExecutionState::default(),
                "wrong call" => {
                    let EffectOwner::Tool { occurrence, .. } =
                        &mut attempted.execution.entries[0].admission.owner
                    else {
                        unreachable!()
                    };
                    occurrence.call.ordinal += 1;
                }
                _ => (),
            }
            let source = cut(attempted, inputs.to_vec());
            let forked = fork_inline(host, &source).await;
            if fault == "closed" {
                let forked = forked.unwrap();
                assert_eq!(
                    forked.state().history.messages[2],
                    source.state().history.messages[2]
                );
                assert_eq!(forked.state().execution, ExecutionState::default());
                let reforked = fork_inline(host, &forked).await.unwrap();
                assert_ne!(reforked.state().history.scope, forked.state().history.scope);
                assert_eq!(
                    reforked.state().history.messages,
                    forked.state().history.messages
                );
                assert_eq!(reforked.state().execution, ExecutionState::default());
            } else {
                assert_eq!(
                    forked.err().unwrap().code,
                    "checkpoint_fork_invalid",
                    "{fault}: {effect:?}"
                );
            }
        }
    }
}

#[tokio::test]
async fn fork_rejects_a_held_provider_generation_before_copying_blobs() {
    let model = Arc::new(ScriptedModel::from_steps([vec![Step::Emit(
        ProviderEvent::Suspended(owlagent_model::SuspensionRequirements {
            predecessor: "provider-parent".into(),
            continuation: "opaque".into(),
        }),
    )]]));
    let host = TestHost::new(model);
    let result = HarnessBuilder::new("fork-open-generation")
        .output(OutputContract::text())
        .cost_policy(ModelCostPolicy::Disabled)
        .build()
        .unwrap()
        .run(
            (),
            RunInput {
                key: InputKey {
                    source: InputSource::new("test"),
                    input_id: InputId::new("live"),
                },
                content: vec![Content::Text("begin a held generation".into())],
            },
            host.checkpoint_bindings().0,
            RunOverrides::default(),
        )
        .await
        .unwrap();
    assert_eq!(result.outcome.disposition(), &RunDisposition::Suspended);
    let source = result.checkpoint.latest_candidate().unwrap();
    let target = ForkTarget::allocate();
    let writer = host.initial_checkpoint_selection(&target.scope).unwrap();
    let store = host.checkpoints().blobs();
    let rejected = source
        .fork(
            &target,
            &writer,
            ForkStores {
                source: Some(store.as_ref()),
                target: Some(store.as_ref()),
                rebind_namespace: None,
                verify_external_settlement: None,
            },
            Instant::now() + Duration::from_secs(5),
        )
        .await;
    assert_eq!(rejected.err().unwrap().code, "checkpoint_fork_invalid");
    assert!(
        !store
            .retired()
            .contains(&target.pin_id().as_str().to_owned())
    );
}
