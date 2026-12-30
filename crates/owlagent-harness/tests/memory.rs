#![cfg(feature = "testing")]

#[path = "memory/wire.rs"]
mod wire;

use std::{collections::BTreeSet, sync::Arc};

use owlagent_core::{
    BytesValue, CallDisposition, Content, InputId, InputKey, InputSource, Message, RequestPart,
};
use owlagent_harness::{
    AgentBuilder, RunInput,
    capability::{
        MemoryAccess,
        file_memory::{FileMemoryCapability, FileMemoryMount, FileMemoryMounts},
    },
    checkpoint::{CheckpointCandidate, CompactionReplacement, RestoreRequest},
    run::{
        CompactionBinding, ContextBlock, ContextBudget, ContextContribution, ContextRetention,
        RequestContext, RunDisposition,
    },
    testing::{TestExecution, TestHost},
};
use owlagent_model::{
    FinishReason, PartKind, PartValue, ProviderEvent,
    testing::{ScriptedModel, Step},
};
use owlagent_storage::{
    memory::file::{
        ExpectedFile, FileDependencies, FileMemoryStore, FileMutation, FileMutationOutcome,
        MutationOrigin,
    },
    reference::InMemoryFileStore,
};
use serde_json::{Value, json};

fn memory_agent(
    name: &str,
    capability: Arc<FileMemoryCapability>,
) -> owlagent_harness::Agent<(), String> {
    AgentBuilder::new(name)
        .instructions("stable instructions")
        .default_dependencies(|| ())
        .unpriced()
        .capability_arc(capability)
        .output_text()
        .build()
        .unwrap()
}

fn input(id: &str) -> RunInput {
    RunInput {
        key: InputKey {
            source: InputSource::new("memory-tests"),
            input_id: InputId::new(id),
        },
        content: vec![Content::Text(id.into())],
    }
}

fn done() -> Vec<Step> {
    vec![
        Step::Emit(ProviderEvent::PartStart {
            id: 0,
            kind: PartKind::Text,
        }),
        Step::Emit(ProviderEvent::PartEnd {
            id: 0,
            value: Some(PartValue::Text("done".into())),
        }),
        Step::Emit(ProviderEvent::Finished {
            reason: FinishReason::Stop,
            safe_detail: None,
        }),
    ]
}

fn tools<const N: usize>(calls: [(&str, Value); N]) -> Vec<Step> {
    let mut steps = Vec::new();
    for (id, (name, arguments)) in (0..).zip(calls) {
        let mut arguments = arguments;
        arguments["mount"] = json!("notes");
        steps.extend([
            Step::Emit(ProviderEvent::PartStart {
                id,
                kind: PartKind::FunctionCall {
                    name: format!("memory_file_{name}"),
                    provider_call_id: None,
                },
            }),
            Step::Emit(ProviderEvent::PartEnd {
                id,
                value: Some(PartValue::Arguments(arguments.to_string())),
            }),
        ]);
    }
    steps.push(Step::Emit(ProviderEvent::Finished {
        reason: FinishReason::ToolRequest,
        safe_detail: None,
    }));
    steps
}

async fn write(
    store: &InMemoryFileStore,
    path: &str,
    expected: ExpectedFile,
    text: &str,
) -> String {
    let FileMutationOutcome::Applied {
        entry: Some(entry), ..
    } = store
        .mutate(
            MutationOrigin {
                conversation: "external",
                operation: "write",
            },
            &FileDependencies::new(),
            FileMutation::Write {
                path: path.into(),
                expected,
                text: text.into(),
            },
        )
        .await
        .unwrap()
    else {
        panic!("external write should succeed");
    };
    entry.version
}

async fn delete(store: &InMemoryFileStore, path: &str, version: String) {
    let result = store
        .mutate(
            MutationOrigin {
                conversation: "external",
                operation: "delete",
            },
            &FileDependencies::new(),
            FileMutation::Delete {
                path: path.into(),
                version,
            },
        )
        .await
        .unwrap();
    assert!(matches!(result, FileMutationOutcome::Applied { .. }));
}

#[tokio::test]
async fn detached_session_keeps_delivery_and_version_guards() {
    use owlagent_core::{HistoryScope, LineageId, ThreadId};
    use owlagent_harness::capability::file_memory::FileMemorySession;

    let store = Arc::new(InMemoryFileStore::default());
    let original = write(&store, "a.md", ExpectedFile::Absent, "first").await;
    let scope = HistoryScope {
        thread_id: ThreadId::new("peer"),
        lineage_id: LineageId::new("peer"),
    };
    let mut files = FileMemorySession::new(
        &scope,
        FileMemoryMounts(vec![FileMemoryMount {
            name: "notes".into(),
            cursor_key: "scope".into(),
            access: MemoryAccess::ReadWrite,
            always_load: vec!["a.md".into()],
            store: store.clone(),
        }]),
        None,
    )
    .unwrap();
    assert!(
        files
            .declarations()
            .iter()
            .any(|tool| tool.name == "memory_file_append")
    );
    let projection = files.project_context().await;
    assert!(
        projection
            .blocks()
            .any(|(_, _, text)| text.contains("first"))
    );
    drop(projection);
    let projection = files.project_context().await;
    let delivered: BTreeSet<_> = projection.blocks().map(|(index, _, _)| index).collect();
    assert!(!delivered.is_empty());
    let reports = projection.confirm_delivery(&delivered);
    assert_eq!(reports.len(), 1);
    assert_eq!(reports[0].mount, "notes");
    assert!(files.project_context().await.blocks().next().is_none());

    let view = json!({"mount":"notes","path":"a.md"});
    files
        .call("memory_file_view", view)
        .await
        .unwrap()
        .confirm_delivery();
    let projection = files.project_context().await;
    let delivered = projection.blocks().map(|(index, _, _)| index).collect();
    let _ = projection.confirm_delivery(&delivered);
    write(
        &store,
        "a.md",
        ExpectedFile::Version(original),
        "concurrent",
    )
    .await;
    let append = files
        .call(
            "memory_file_append",
            json!({"mount":"notes","path":"a.md","text":"must not overwrite"}),
        )
        .await;
    assert!(
        append
            .as_ref()
            .map_or(true, |reply| reply.error().is_some())
    );
    drop(append);
    assert!(
        files
            .call(
                "memory_file_view",
                json!({"mount":"notes","path":"../a.md"})
            )
            .await
            .is_err()
    );
}

fn trim_memory() -> RequestContext {
    RequestContext {
        capture: Some(Arc::new(|_, _| {
            Ok(ContextContribution {
                data: vec![ContextBlock::new(
                    "working:required",
                    owlagent_core::ContextGroup::RuntimeState,
                    "host-data",
                    ContextRetention::Required,
                )],
                ..Default::default()
            })
        })),
        budget: Some(ContextBudget::Tokens {
            estimate: Arc::new(|prepared| {
                let history = serde_json::to_string(prepared.history()).unwrap();
                Ok(if history.contains("<memory-context") {
                    2
                } else {
                    1
                })
            }),
            limit: Some(1),
            reserve_output: 0,
        }),
        ..Default::default()
    }
}

fn compaction_budget() -> RequestContext {
    RequestContext {
        budget: Some(ContextBudget::Tokens {
            estimate: Arc::new(|prepared| {
                let old_input = prepared.history().messages.iter().any(|message| {
                    matches!(message, Message::Request(request) if request.parts.iter().any(|part| {
                        matches!(part, RequestPart::UserInput { input, .. } if input.input_id.as_str() == "first")
                    }))
                });
                Ok(u64::from(old_input) + 1)
            }),
            limit: Some(1),
            reserve_output: 0,
        }),
        ..Default::default()
    }
}

async fn compact_without_memory(
    host: &TestHost,
    cut: &Arc<CheckpointCandidate>,
    online: bool,
) -> Arc<CheckpointCandidate> {
    let agent = AgentBuilder::new("memory")
        .instructions("stable instructions")
        .default_dependencies(|| ())
        .unpriced()
        .output_text()
        .build()
        .unwrap();
    let mut request = RestoreRequest::new(cut.clone());
    request.input = Some(input("second"));
    let bindings = host.successor_bindings(cut).unwrap().0;
    let bindings = if online {
        bindings
            .with_compaction(CompactionBinding {
                summary_timeout: Some(std::time::Duration::from_secs(1)),
                ..Default::default()
            })
            .with_request_context(compaction_budget())
    } else {
        let [Message::Request(_), Message::Response(old)] = cut.state().history.messages.as_slice()
        else {
            panic!("the first Run should have exactly one completed turn");
        };
        let replacement = CompactionReplacement {
            summary: "Previous turn summary".into(),
            input_sources: [input("first").key].into(),
            response_sources: [old.id.clone()].into(),
            replay: BTreeSet::new(),
        };
        request.compaction = Some(
            cut.capture_compaction("memory-patch".into(), 2, replacement, None)
                .await
                .unwrap()
                .into(),
        );
        bindings
    };
    let run = agent.resume(request).host(bindings).await.unwrap();
    assert_eq!(run.outcome.disposition(), &RunDisposition::Completed);
    let restored = run.checkpoint.latest_candidate().unwrap();
    assert_eq!(restored.state().context.as_ref().unwrap().receipts.len(), 1);
    restored
}

async fn reactivation_after_inactive_compaction(online: bool, delete_observed_file: bool) {
    let store = Arc::new(InMemoryFileStore::default());
    let version = write(&store, "a.md", ExpectedFile::Absent, "<remembered>").await;
    let capability = Arc::new(FileMemoryCapability::default());
    let owner = capability.owner().clone();
    let mount = || {
        FileMemoryMounts(vec![FileMemoryMount {
            name: "notes".into(),
            cursor_key: "scope".into(),
            access: MemoryAccess::ReadWrite,
            always_load: vec!["a.md".into()],
            store: store.clone(),
        }])
    };
    let agent = memory_agent("memory", capability);
    let first = Arc::new(ScriptedModel::from_steps([done()]));
    let host =
        TestHost::new(first.clone()).with_execution(Arc::new(TestExecution::default()), true);
    let run = agent
        .run(input("first"))
        .host(
            host.checkpoint_bindings()
                .0
                .with_erased_capability_input(owner.clone(), mount()),
        )
        .await
        .unwrap();
    assert_eq!(run.outcome.disposition(), &RunDisposition::Completed);
    assert!(
        serde_json::to_string(first.received()[0].0.history())
            .unwrap()
            .contains("&lt;remembered&gt;")
    );
    let cut = run.checkpoint.latest_candidate().unwrap();
    let namespace = cut.state().capabilities.get(&owner).unwrap();
    let BytesValue::Ref(reference) = &namespace.payload else {
        panic!("checkpoint publication should externalize the active namespace");
    };
    let middle = Arc::new(ScriptedModel::from_steps(if online {
        vec![done(), done()]
    } else {
        vec![done()]
    }));
    let after = compact_without_memory(&host.clone().with_model(middle), &cut, online).await;
    assert_eq!(after.state().capabilities.get(&owner), Some(namespace));
    assert!(after.refs().contains(reference));

    let third = Arc::new(ScriptedModel::from_steps(if delete_observed_file {
        delete(&store, "a.md", version).await;
        vec![
            tools([("create", json!({"path":"new.md","text":"created"}))]),
            done(),
        ]
    } else {
        vec![done()]
    }));
    let host = host.with_model(third.clone());
    let mut request = RestoreRequest::new(after.clone());
    request.input = Some(input("third"));
    let bindings = host
        .successor_bindings(&after)
        .unwrap()
        .0
        .with_erased_capability_input(owner, mount());
    let bindings = if delete_observed_file {
        // A fresh memory block must not be what advances the old dependency to absence.
        bindings.with_request_context(trim_memory())
    } else {
        bindings
    };
    let run = agent.resume(request).host(bindings).await.unwrap();
    assert_eq!(run.outcome.disposition(), &RunDisposition::Completed);
    let history = serde_json::to_string(third.received()[0].0.history()).unwrap();
    if delete_observed_file {
        assert!(!history.contains("<memory-context"));
        assert_eq!(
            store.read("new.md", 64).await.unwrap().unwrap().text,
            "created"
        );
    } else {
        assert!(history.contains("&lt;remembered&gt;"), "{history}");
    }
}

#[tokio::test]
async fn inactive_compaction_preserves_the_ref_and_reinjects_unchanged_files_on_reactivation() {
    for online in [false, true] {
        reactivation_after_inactive_compaction(online, false).await;
    }
}

#[tokio::test]
async fn inactive_compaction_discards_old_write_guards_on_reactivation() {
    for online in [false, true] {
        reactivation_after_inactive_compaction(online, true).await;
    }
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "one scripted conversation exercises the restore and acceptance boundaries"
)]
async fn accepted_delivery_and_tool_results_guard_the_next_batch_across_restore() {
    let store = Arc::new(InMemoryFileStore::default());
    let v1 = write(&store, "a.md", ExpectedFile::Absent, "<original>&").await;
    write(&store, "owned.md", ExpectedFile::Absent, "owned").await;
    let capability = Arc::new(FileMemoryCapability::default());
    let mount = |key: &str| {
        FileMemoryMounts(vec![FileMemoryMount {
            name: "notes".into(),
            cursor_key: key.into(),
            access: MemoryAccess::ReadWrite,
            always_load: vec!["a.md".into()],
            store: store.clone(),
        }])
    };
    let owner = capability.owner().clone();
    let agent = memory_agent("memory", capability);
    let create = ("create", json!({"path":"b.md","text":"created"}));
    let model = Arc::new(ScriptedModel::from_steps([
        tools([("view", json!({"path":"moved.md"}))]),
        done(),
        // Neither write sees v2 until this entire response has been accepted.
        tools([
            create.clone(),
            ("create", json!({"path":"blocked.md","text":"same batch"})),
            ("view", json!({"path":"../invalid"})),
        ]),
        tools([
            create,
            ("move", json!({"path":"owned.md","destination":"moved.md"})),
            ("append", json!({"path":"moved.md","text":"updated"})),
        ]),
        done(),
        done(), // Compaction summary.
        tools([(
            "create",
            json!({"path":"compacted.md","text":"after compaction"}),
        )]),
        done(),
    ]));
    let host =
        TestHost::new(model.clone()).with_execution(Arc::new(TestExecution::default()), true);
    let first = agent
        .run(input("first"))
        .host(
            host.checkpoint_bindings()
                .0
                .with_erased_capability_input(owner.clone(), mount("scope")),
        )
        .await
        .unwrap();
    assert_eq!(first.outcome.disposition(), &RunDisposition::Completed);
    let cut = first.checkpoint.latest_candidate().unwrap();
    let v2 = write(&store, "a.md", ExpectedFile::Version(v1), "external-v2").await;
    let restore = || {
        let mut request = RestoreRequest::new(cut.clone());
        request.input = Some(input("second"));
        request
    };
    let restored = agent
        .resume(restore())
        .host(
            host.successor_bindings(&cut)
                .unwrap()
                .0
                .with_erased_capability_input(owner.clone(), mount("scope"))
                .with_request_context(trim_memory()),
        )
        .await
        .unwrap();
    assert_eq!(restored.outcome.disposition(), &RunDisposition::Completed);
    let after = restored.checkpoint.latest_candidate().unwrap();
    let requests = model.received();
    let projected = |i: usize| serde_json::to_string(requests[i].0.history()).unwrap();
    assert!(projected(0).contains("&lt;original&gt;&amp;"));
    assert!(!projected(1).contains("<memory-context"));
    assert!(projected(2).contains("host-data"));
    assert!(!projected(2).contains("<memory-context"));
    assert_eq!(requests[0].0.instructions(), requests[2].0.instructions());
    let failed: Vec<_> = after
        .state()
        .history
        .messages
        .iter()
        .filter_map(|message| match message {
            Message::Request(request) => Some(request),
            Message::Response(_) => None,
        })
        .flat_map(|request| &request.parts)
        .filter_map(|part| {
            let RequestPart::ToolReturn(part) = part else {
                return None;
            };
            assert!(!part.annotations.contains_key("owlagent.memory_evidence"));
            match &part.disposition {
                CallDisposition::Failed(failure) => Some(failure.code.as_str()),
                _ => None,
            }
        })
        .collect();
    assert_eq!(
        failed,
        ["read_conflict", "read_conflict", "memory_invalid_reference"]
    );
    assert!(store.read("blocked.md", 64).await.unwrap().is_none());
    // Check the actual outbound wire shapes, using the next request from this Run.
    wire::assert_file_conflicts(&requests[3].0, &v2).await;
    assert!(
        !serde_json::to_string(&restored.public_history)
            .unwrap()
            .contains("<memory-context")
    );
    assert!(store.read("owned.md", 64).await.unwrap().is_none());
    assert_eq!(
        store.read("moved.md", 64).await.unwrap().unwrap().text,
        "owned\nupdated"
    );
    assert_eq!(
        store.read("b.md", 64).await.unwrap().unwrap().text,
        "created"
    );

    write(&store, "a.md", ExpectedFile::Version(v2), "external-v3").await;
    let mut request = RestoreRequest::new(after.clone());
    request.input = Some(input("third"));
    let compacted = agent
        .resume(request)
        .host(
            host.successor_bindings(&after)
                .unwrap()
                .0
                .with_erased_capability_input(owner.clone(), mount("scope"))
                .with_compaction(CompactionBinding {
                    summary_timeout: Some(std::time::Duration::from_secs(1)),
                    ..Default::default()
                })
                .with_request_context(compaction_budget()),
        )
        .await
        .unwrap();
    assert_eq!(compacted.outcome.disposition(), &RunDisposition::Completed);
    assert_eq!(
        store.read("compacted.md", 64).await.unwrap().unwrap().text,
        "after compaction"
    );
    let requests = model.received();
    assert!(
        !serde_json::to_string(requests[6].0.history())
            .unwrap()
            .contains("<memory-context")
    );
    assert_eq!(requests[0].0.instructions(), requests[6].0.instructions());
    let after = compacted.checkpoint.latest_candidate().unwrap();
    let mismatch = agent
        .resume(RestoreRequest::new(after.clone()))
        .host(
            host.successor_bindings(&after)
                .unwrap()
                .0
                .with_erased_capability_input(owner, mount("other-tenant")),
        )
        .await
        .unwrap();
    assert!(
        matches!(mismatch.outcome.disposition(), RunDisposition::Failed(error) if error.code == "memory_scope_changed")
    );
    assert_eq!(model.received().len(), 8);
}

struct StalledRecall(std::sync::atomic::AtomicUsize);

impl owlagent_storage::memory::record::RecordMemoryStore for StalledRecall {
    fn egress(&self) -> owlagent_storage::memory::MemoryEgress {
        owlagent_storage::memory::MemoryEgress::LocalOnly
    }

    fn support(&self) -> owlagent_storage::memory::record::RecordSupport {
        owlagent_storage::memory::record::RecordSupport {
            update: false,
            delete: false,
        }
    }

    fn search<'a>(
        &'a self,
        _: &'a str,
        _: usize,
    ) -> owlagent_storage::StoreFuture<'a, Vec<owlagent_storage::memory::record::MemoryRecord>>
    {
        self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Box::pin(std::future::pending())
    }

    fn list<'a>(
        &'a self,
        _: Option<&'a str>,
        _: usize,
    ) -> owlagent_storage::StoreFuture<'a, owlagent_storage::memory::record::RecordPage> {
        panic!("recall only searches");
    }

    fn add<'a>(
        &'a self,
        _: &'a str,
    ) -> owlagent_storage::StoreFuture<'a, owlagent_storage::memory::record::MemoryRecord> {
        panic!("recall does not write");
    }
}

#[tokio::test(start_paused = true)]
async fn recall_keeps_successes_with_one_deadline_for_all_mounts() {
    use owlagent_harness::capability::record_memory::{
        RecordMemoryCapability, RecordMemoryMount, RecordMemoryMounts,
    };
    use owlagent_storage::{memory::record::RecordMemoryStore, reference::InMemoryRecordStore};
    use std::{sync::atomic::Ordering, time::Duration};

    let capable = Arc::new(RecordMemoryCapability::default());
    let owner = capable.owner().clone();
    let model = Arc::new(ScriptedModel::from_steps([done()]));
    let host =
        TestHost::new(model.clone()).with_execution(Arc::new(TestExecution::default()), true);
    let agent = AgentBuilder::new("recall")
        .default_dependencies(|| ())
        .unpriced()
        .capability_arc(capable)
        .output_text()
        .build()
        .unwrap();
    let ready = Arc::new(InMemoryRecordStore::default());
    ready.add("known <topic>").await.unwrap();
    let stalled = Arc::new(StalledRecall(0.into()));
    let mounts = (0..7)
        .map(|i| RecordMemoryMount {
            name: format!("collection-{i}"),
            cursor_key: format!("scope-{i}"),
            access: MemoryAccess::ReadOnly,
            recall: true,
            store: if i == 2 {
                ready.clone()
            } else {
                stalled.clone()
            },
        })
        .collect();
    let start = tokio::time::Instant::now();
    let outcome = agent
        .run(input("known topic"))
        .host(
            host.bindings()
                .0
                .with_erased_capability_input(owner, RecordMemoryMounts(mounts)),
        )
        .await
        .unwrap();
    assert_eq!(outcome.outcome.disposition(), &RunDisposition::Completed);
    assert_eq!(start.elapsed(), Duration::from_secs(2));
    assert_eq!(stalled.0.load(Ordering::Relaxed), 4);
    let projected = serde_json::to_string(model.received()[0].0.history()).unwrap();
    assert!(projected.contains("known &lt;topic&gt;"));
    assert!(
        !serde_json::to_string(&outcome.public_history)
            .unwrap()
            .contains("<memory-recall")
    );
}

#[tokio::test]
async fn strict_steering_does_not_reinject_memory_or_change_the_cache_prefix() {
    use owlagent_core::SubmissionId;
    use owlagent_harness::steering::{
        HandoffAction, HandoffMode, SteeringAdmission, SteeringOptions,
    };
    use owlagent_model::{
        PromptCacheConfig,
        testing::{StepBarrier, fixture_profile},
    };

    let (mut barrier, waiter) = StepBarrier::pair();
    let mut before = done();
    before.insert(2, Step::Pause(waiter));
    let mut profile = fixture_profile();
    profile.route.origin.adapter = "anthropic".into();
    let model = Arc::new(ScriptedModel::from_steps([before, done()]).with_profile(profile));
    let host =
        TestHost::new(model.clone()).with_execution(Arc::new(TestExecution::default()), true);
    let capability = Arc::new(FileMemoryCapability::default());
    let store = Arc::new(InMemoryFileStore::default());
    write(&store, "a.md", ExpectedFile::Absent, "before steering").await;
    let bindings = host
        .bindings()
        .0
        .with_erased_capability_input(
            capability.owner().clone(),
            FileMemoryMounts(vec![FileMemoryMount {
                name: "notes".into(),
                cursor_key: "scope".into(),
                access: MemoryAccess::ReadOnly,
                always_load: vec!["a.md".into()],
                store,
            }]),
        )
        .with_request_context(RequestContext {
            anthropic_cache: Some(PromptCacheConfig::OFF),
            ..Default::default()
        });
    let agent = memory_agent("steering-memory", capability);
    let stream = agent.run(input("ordinary")).host(bindings).stream();
    let steering = stream.steering();
    let task = tokio::spawn(stream.collect());
    barrier.arrived().await.unwrap();
    let receipt = steering
        .submit(
            SteeringAdmission {
                input: input("steered"),
                submission_id: SubmissionId::new("steered"),
                mode: HandoffMode::StrictPreempt,
            },
            SteeringOptions::default(),
            |_| Ok(()),
        )
        .await
        .unwrap();
    assert_eq!(receipt.action, HandoffAction::CancelAttempt);
    let result = task.await.unwrap().unwrap();
    assert_eq!(result.outcome.disposition(), &RunDisposition::Completed);
    let requests = model.received();
    let [(ordinary, _), (steered, _)] = requests.as_slice() else {
        panic!("two requests");
    };
    assert!(
        serde_json::to_string(ordinary.history())
            .unwrap()
            .contains("before steering")
    );
    let history = serde_json::to_string(steered.history()).unwrap();
    assert!(history.contains("steered") && !history.contains("<memory-context"));
    assert_eq!(ordinary.instructions(), steered.instructions());
    assert_eq!(
        ordinary.settings().anthropic_cache,
        Some(PromptCacheConfig::OFF)
    );
    assert_eq!(
        steered.settings().anthropic_cache,
        ordinary.settings().anthropic_cache
    );
}
