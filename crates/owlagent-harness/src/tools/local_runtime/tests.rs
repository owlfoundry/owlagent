use owlagent_core::{
    CallKey, HistoryScope, LineageId, OccurrenceId, OperationId, ResponseId, TargetOccurrence,
    ThreadId,
};
use owlagent_storage::reference::InMemoryStateBlobStore;
use serde_json::json;
use tokio::sync::Notify;

use crate::tools::{EffectEvidence, EffectOwner, EffectTarget};

use super::*;

fn request(ordinal: u32, external: bool) -> AdmissionRequest {
    let occurrence = TargetOccurrence {
        call: CallKey {
            response_id: ResponseId::new("response"),
            ordinal,
        },
        path: vec![OccurrenceId::new("fixture")],
    };
    let owner = if external {
        EffectOwner::External { occurrence }
    } else {
        EffectOwner::Tool {
            occurrence,
            execution: None,
        }
    };
    let history = HistoryScope {
        thread_id: ThreadId::new("thread"),
        lineage_id: LineageId::new("lineage"),
    };
    AdmissionRequest {
        key: AdmissionKey {
            scope: history.clone(),
            owner: owner.clone(),
        },
        origin: RunIdentity {
            history,
            run_id: RunId::new("run"),
            principal: "owner".into(),
        },
        policy: OrderingPolicy::Independent,
        effect: Arc::new(EffectFrontier {
            owner,
            target: EffectTarget {
                surface: "fixture".into(),
                session: None,
                provider: None,
                device: None,
                generation: None,
            },
            method: "run".into(),
            operands: Arc::new(json!({})),
            proposal: Arc::new(json!(null)),
            decision: Arc::new(json!(null)),
            operation: OperationId::new(format!("operation-{ordinal}")),
        }),
    }
}

fn contract() -> ExternalContract {
    ExternalContract::new(
        "fixture-v1",
        json!({"type":"object"}),
        Ok,
        |_, result| match result {
            ExternalResult::Success { value, .. } => Ok(value.clone()),
            _ => Err(unavailable()),
        },
    )
}

fn external(ordinal: u32) -> ExternalAdmission {
    ExternalAdmission {
        admission: request(ordinal, true),
        expires_at: OffsetDateTime::now_utc() + Duration::from_secs(60),
        contract: contract(),
        max_result_bytes: 1024,
    }
}

fn allow() -> Arc<ExecutionAuthorizer> {
    Arc::new(|_, _, _| true)
}

fn soon() -> Instant {
    Instant::now() + Duration::from_secs(2)
}

#[derive(Default)]
struct Head(Mutex<Option<ExecutionRecordPointer>>);

impl ExecutionRecordHead for Head {
    fn current(&self) -> BoxFuture<'_, Result<Option<ExecutionRecordPointer>, SafeFailure>> {
        Box::pin(async { Ok(self.0.lock().unwrap().clone()) })
    }
    fn publish(&self, pointer: ExecutionRecordPointer) -> BoxFuture<'_, Result<(), SafeFailure>> {
        Box::pin(async move {
            *self.0.lock().unwrap() = Some(pointer);
            Ok(())
        })
    }
}

#[tokio::test]
async fn external_pending_and_result_reopen_without_replay_or_stale_writes() {
    let store = Arc::new(BlobBackedExecutionRecordStore::new(
        Arc::new(InMemoryStateBlobStore::new(
            owlagent_storage::state::StateStoreConfig {
                scope: "execution-records".into(),
                authorize: Arc::new(|_, _| true),
            },
        )),
        Arc::new(Head::default()),
    ));
    let open = || {
        LocalToolExecutionRuntime::open(
            store.clone(),
            LocalExecutionLimits::default(),
            allow(),
            Arc::new(|_, version| (version == "fixture-v1").then(contract)),
        )
    };
    let first = open().await.unwrap();
    let request = external(1);
    let AdmissionStatus::Accepted(execution) = first.admit_external(&request).await else {
        panic!("admission")
    };
    let mut control = ExecutionControl {
        caller: request.admission.origin.clone(),
        execution,
    };
    assert_eq!(first.close(soon()).await, CloseStatus::Closed);
    assert_eq!(
        first.inspect(&control).await.unwrap(),
        ExecutionStatus::Queued
    );
    assert_eq!(
        first.admit_external(&external(2)).await,
        AdmissionStatus::Refused
    );
    assert!(first.retire(soon()).await);
    assert!(first.inspect(&control).await.is_err());

    let second = open().await.unwrap();
    let receipt = second.release_or_result(&control).await.unwrap();
    control.caller.principal = "stranger".into();
    let answer = ExternalResult::Success {
        value: json!({"ok":true}),
        attachments: vec![],
    };
    assert!(
        second
            .answer_external(&control, answer.clone(), |_| true)
            .await
            .is_err()
    );
    control.caller.principal = "owner".into();
    assert_eq!(
        second
            .answer_external(&control, answer, |_| true)
            .await
            .unwrap(),
        ExecutionStatus::Succeeded
    );
    assert_eq!(second.release_or_result(&control).await.unwrap(), receipt);
    assert!(second.retire(soon()).await);
    let third = open().await.unwrap();
    assert!(matches!(
        third.result(&control).await.unwrap(),
        RetainedResult::Ready(_)
    ));
    assert_eq!(
        third
            .reconcile_external(&control.caller, &request.admission)
            .await
            .unwrap(),
        AdmissionStatus::Accepted(control.execution)
    );
}

#[tokio::test]
async fn waiting_and_closing_have_deadlines_even_during_a_store_write() {
    #[derive(Default)]
    struct Paused {
        inner: InMemoryExecutionRecordStore,
        started: Notify,
        resume: Notify,
    }
    impl ExecutionRecordStore for Paused {
        fn load(&self) -> BoxFuture<'_, Result<Option<Bytes>, SafeFailure>> {
            self.inner.load()
        }
        fn save(&self, bytes: Bytes) -> BoxFuture<'_, Result<(), SafeFailure>> {
            Box::pin(async move {
                self.started.notify_one();
                self.resume.notified().await;
                self.inner.save(bytes).await
            })
        }
    }
    let store = Arc::new(Paused::default());
    let runtime = LocalToolExecutionRuntime::open(
        store.clone(),
        LocalExecutionLimits::default(),
        allow(),
        Arc::new(|_, _| None),
    )
    .await
    .unwrap();
    let admit = tokio::spawn({
        let runtime = runtime.clone();
        async move { runtime.admit_external(&external(1)).await }
    });
    store.started.notified().await;
    let control = ExecutionControl {
        caller: request(1, true).origin,
        execution: ExecutionId::new("unobserved"),
    };
    let deadline = || Instant::now() + Duration::from_millis(5);
    assert!(
        tokio::time::timeout(Duration::from_secs(1), runtime.wait(&control, deadline()))
            .await
            .unwrap()
            .is_err()
    );
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(1), runtime.close(deadline()))
            .await
            .unwrap(),
        CloseStatus::Draining(_)
    ));
    store.resume.notify_one();
    assert!(matches!(admit.await.unwrap(), AdmissionStatus::Accepted(_)));
    assert!(runtime.retire(soon()).await);
}

#[tokio::test]
async fn native_owner_cancels_drains_and_retains_original_release() {
    let runtime = LocalToolExecutionRuntime::in_memory(LocalExecutionLimits::default(), allow())
        .await
        .unwrap();
    let request = request(1, false);
    let invocation = OwnedInvocation::new(|lease| {
        Box::pin(async move {
            lease.cancellation().cancelled().await;
            EffectEvidence {
                disposition: EffectDisposition::NotDispatched,
                reply: None,
            }
        })
    });
    let AdmissionDecision::Accepted(execution) = runtime.admit(&request, invocation).await else {
        panic!("admission")
    };
    let control = ExecutionControl {
        caller: request.origin,
        execution,
    };
    let released = runtime.release_or_result(&control).await.unwrap();
    assert!(matches!(released, Foreground::Released(_)));
    assert_eq!(runtime.close(soon()).await, CloseStatus::Closed);
    assert_eq!(
        runtime.inspect(&control).await.unwrap(),
        ExecutionStatus::Cancelled
    );
    assert_eq!(runtime.release_or_result(&control).await.unwrap(), released);
}

#[tokio::test]
async fn recovered_native_admission_is_lost_instead_of_reexecuted() {
    let admission = request(1, false);
    let record = Record::new(&admission, None);
    let execution = record.execution.clone();
    let store = Arc::new(InMemoryExecutionRecordStore::default());
    store
        .save(Bytes::from(
            serde_json::to_vec(&Snapshot {
                version: SNAPSHOT_VERSION,
                records: BTreeMap::from([(execution.clone(), Arc::new(record))]),
            })
            .unwrap(),
        ))
        .await
        .unwrap();
    let runtime = LocalToolExecutionRuntime::open(
        store,
        LocalExecutionLimits::default(),
        allow(),
        Arc::new(|_, _| None),
    )
    .await
    .unwrap();
    let control = ExecutionControl {
        caller: admission.origin.clone(),
        execution,
    };
    assert_eq!(
        runtime.inspect(&control).await.unwrap(),
        ExecutionStatus::Lost
    );
    assert_eq!(
        runtime.result(&control).await.unwrap(),
        RetainedResult::Lost
    );
    assert_eq!(
        runtime
            .reconcile(&admission.origin, &admission)
            .await
            .unwrap(),
        AdmissionStatus::Accepted(control.execution)
    );
}

#[tokio::test]
async fn capability_projects_pending_and_controls_the_attached_owner() {
    use owlagent_core::{InputId, InputKey, InputSource};
    use owlagent_model::{
        FinishReason, PartKind, PartValue, ProviderEvent,
        testing::{ScriptedModel, Step},
    };

    let runtime = LocalToolExecutionRuntime::open(
        Arc::new(InMemoryExecutionRecordStore::default()),
        LocalExecutionLimits::default(),
        allow(),
        Arc::new(|_, _| None),
    )
    .await
    .unwrap();
    let host = crate::testing::TestHost::new(Arc::new(ScriptedModel::from_steps([])));
    let (bindings, _) = host.bindings();
    let mut request = external(1);
    request.admission.origin = bindings.identity().clone();
    request.admission.key.scope = bindings.identity().history.clone();
    let AdmissionStatus::Accepted(execution) = runtime.admit_external(&request).await else {
        panic!("admission")
    };
    let scripted = Arc::new(ScriptedModel::from_steps([
        vec![
            Step::Emit(ProviderEvent::PartStart {
                id: 1,
                kind: PartKind::FunctionCall {
                    name: "tool_execution_cancel".into(),
                    provider_call_id: None,
                },
            }),
            Step::Emit(ProviderEvent::PartEnd {
                id: 1,
                value: Some(PartValue::Arguments(
                    json!({"execution":execution}).to_string(),
                )),
            }),
            Step::Emit(ProviderEvent::Finished {
                reason: FinishReason::ToolRequest,
                safe_detail: None,
            }),
        ],
        vec![
            Step::Emit(ProviderEvent::PartStart {
                id: 2,
                kind: PartKind::Text,
            }),
            Step::Emit(ProviderEvent::PartEnd {
                id: 2,
                value: Some(PartValue::Text("done".into())),
            }),
            Step::Emit(ProviderEvent::Finished {
                reason: FinishReason::Stop,
                safe_detail: None,
            }),
        ],
    ]));
    let host = crate::testing::TestHost::new(scripted)
        .with_execution(Arc::new(crate::testing::TestExecution::default()), false);
    let bindings = host.thread_bindings(&request.admission.origin.history).0;
    let capability = Arc::new(crate::tools::ToolExecutionCapability::default());
    let agent = crate::AgentBuilder::new("execution-test")
        .unpriced()
        .capability_arc(capability.clone())
        .build()
        .unwrap();
    let completed = agent
        .run(crate::RunInput {
            key: InputKey {
                source: InputSource::new("fixture"),
                input_id: InputId::new("start"),
            },
            content: vec![Content::Text("Look up the execution.".into())],
        })
        .host(capability.attach(bindings, runtime.clone()))
        .await
        .unwrap();
    assert_eq!(
        completed.outcome.disposition(),
        &crate::run::RunDisposition::Completed
    );
    assert_eq!(
        runtime
            .inspect(&ExecutionControl {
                caller: request.admission.origin,
                execution
            })
            .await
            .unwrap(),
        ExecutionStatus::Cancelled
    );
    assert!(completed.usage_snapshot.records.iter().any(|record| {
        record.context.as_ref().is_some_and(|context| {
            context
                .groups
                .contains_key(&owlagent_core::ContextGroup::RuntimeState)
        })
    }));
}

#[tokio::test]
async fn delivery_acknowledgment_is_durable_and_idempotent() {
    let store = Arc::new(InMemoryExecutionRecordStore::default());
    let runtime = LocalToolExecutionRuntime::open(
        store.clone(),
        LocalExecutionLimits::default(),
        allow(),
        Arc::new(|_, _| Some(contract())),
    )
    .await
    .unwrap();
    let input = external(1);
    let AdmissionStatus::Accepted(execution) = runtime.admit_external(&input).await else {
        panic!("expected an execution");
    };
    assert!(
        runtime
            .acknowledge_delivery(execution.as_str())
            .await
            .is_err()
    );
    let control = ExecutionControl {
        caller: input.admission.origin.clone(),
        execution: execution.clone(),
    };
    runtime
        .answer_external(
            &control,
            ExternalResult::Success {
                value: json!("result"),
                attachments: vec![],
            },
            |_| true,
        )
        .await
        .unwrap();
    let before = store.load().await.unwrap().unwrap();
    let snapshot: Snapshot = serde_json::from_slice(&before).unwrap();
    assert_eq!(snapshot.encode().unwrap(), before);
    assert_eq!(serde_json::to_vec(&snapshot).unwrap(), before);
    assert!(!snapshot.records[&execution].delivery_acknowledged);
    runtime
        .acknowledge_delivery(execution.as_str())
        .await
        .unwrap();
    let acknowledged = store.load().await.unwrap().unwrap();
    assert!(
        serde_json::from_slice::<Snapshot>(&acknowledged)
            .unwrap()
            .records[&execution]
            .delivery_acknowledged
    );
    runtime
        .acknowledge_delivery(execution.as_str())
        .await
        .unwrap();
    assert_eq!(store.load().await.unwrap().unwrap(), acknowledged);
}
