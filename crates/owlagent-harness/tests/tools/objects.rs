use std::{collections::HashMap, sync::atomic::AtomicBool, time::SystemTime};

use tokio::sync::Notify;

use bytes::Bytes;
use owlagent_core::{EffectDisposition, ObjectRef, TerminalEffectOutcome};
use owlagent_harness::{
    checkpoint::{BoundaryKind, Frontier},
    run::HostConfiguration,
    testing::GateFault,
    tools::{ObjectExport, ObjectRefTools, ToolSource},
};
use owlagent_storage::{
    StoreError, StoreFuture,
    object::{ObjectInfo, ObjectLimits, ObjectStore, ObjectStoreConfig, ObjectUri},
    reference::InMemoryObjectStore,
};
use serde::{Deserialize, Serialize};

use super::*;

const PAYLOAD: &str = "abcdefghijklmno";
const ENCODED: &str = "YWJjZGVmZ2hpamtsbW5v";

enum Fault {
    None,
    Corrupt,
    ReadFailure,
    PromoteUnknown,
    Pause(Arc<ReadPause>),
}

#[derive(Default)]
struct ReadPause {
    started: Notify,
    release: Notify,
}

struct Counted {
    inner: InMemoryObjectStore,
    fault: Fault,
    reads: AtomicUsize,
    info: AtomicUsize,
    replaced: AtomicBool,
}

impl ObjectStore for Counted {
    fn put<'a>(
        &'a self,
        bytes: Bytes,
        media_type: &'a str,
        name: Option<&'a str>,
    ) -> StoreFuture<'a, ObjectInfo> {
        self.inner.put(bytes, media_type, name)
    }
    fn read<'a>(&'a self, reference: &'a ObjectRef) -> StoreFuture<'a, Bytes> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        Box::pin(async move {
            match &self.fault {
                Fault::Corrupt => Ok(Bytes::from_static(b"abcdefghijklmnp")),
                Fault::ReadFailure => Err(StoreError::Unavailable),
                Fault::None | Fault::PromoteUnknown => self.inner.read(reference).await,
                Fault::Pause(pause) => {
                    pause.started.notify_one();
                    pause.release.notified().await;
                    self.inner.read(reference).await
                }
            }
        })
    }
    fn info<'a>(&'a self, reference: &'a ObjectRef) -> StoreFuture<'a, ObjectInfo> {
        self.info.fetch_add(1, Ordering::SeqCst);
        Box::pin(async move {
            let mut info = self.inner.info(reference).await?;
            if self.replaced.load(Ordering::SeqCst) {
                info.sha256 = "0".repeat(64);
            }
            Ok(info)
        })
    }
    fn store<'a>(&'a self, reference: &'a ObjectRef) -> StoreFuture<'a, ObjectInfo> {
        if matches!(self.fault, Fault::PromoteUnknown) {
            return Box::pin(async { Err(StoreError::OutcomeUnknown) });
        }
        self.inner.store(reference)
    }
    fn list(&self, offset: usize, limit: Option<usize>) -> StoreFuture<'_, Vec<ObjectInfo>> {
        self.inner.list(offset, limit)
    }
    fn delete<'a>(&'a self, reference: &'a ObjectRef) -> StoreFuture<'a, ()> {
        self.inner.delete(reference)
    }
}

async fn export(
    fault: Fault,
    cap: usize,
    wrong_catalog: bool,
) -> (Arc<Counted>, ObjectExport, String) {
    export_for(fault, cap, wrong_catalog, "tool/native/store").await
}

async fn export_for(
    fault: Fault,
    cap: usize,
    wrong_catalog: bool,
    target_name: &'static str,
) -> (Arc<Counted>, ObjectExport, String) {
    let store = Arc::new(Counted {
        inner: InMemoryObjectStore::new(ObjectStoreConfig {
            scope: "test-scope".into(),
            catalog_id: "catalog".into(),
            authorize: Arc::new(|_, _, _| true),
            clock: Arc::new(SystemTime::now),
            limits: ObjectLimits::default(),
        })
        .unwrap(),
        fault,
        reads: AtomicUsize::new(0),
        info: AtomicUsize::new(0),
        replaced: AtomicBool::new(false),
    });
    let mut reference = store
        .put(
            Bytes::from_static(PAYLOAD.as_bytes()),
            "application/octet-stream",
            Some("private-attached-object.txt"),
        )
        .await
        .unwrap()
        .reference;
    let uri = ObjectUri::from_reference(&reference).unwrap();
    if wrong_catalog {
        reference.catalog_id = "wrong-catalog".into();
    }
    let export = ObjectExport::from_references(
        store.clone(),
        HashMap::from([(uri.clone(), reference)]),
        cap,
        Arc::new(move |_, target, _| target == target_name),
    );
    (store, export, uri.to_string())
}

pub(super) async fn counted_export(
    target: &'static str,
) -> (impl Fn() -> usize, ObjectExport, String) {
    let (store, export, uri) = export_for(Fault::None, 1024, false, target).await;
    (move || store.reads.load(Ordering::SeqCst), export, uri)
}

#[derive(Deserialize, Serialize)]
struct Arguments {
    field: String,
    array: Vec<String>,
    text: String,
}

#[derive(Default)]
struct Counts {
    decode: AtomicUsize,
    dispatch: AtomicUsize,
}

fn tool(
    counts: &Arc<Counts>,
    mode: PermissionMode,
    forwarded: bool,
    export_on: bool,
    projection_failure: bool,
) -> Tool<()> {
    tool_for_source(
        counts,
        ToolSource::Native,
        mode,
        forwarded,
        export_on,
        projection_failure,
    )
}

fn tool_for_source(
    counts: &Arc<Counts>,
    source: ToolSource,
    mode: PermissionMode,
    forwarded: bool,
    export_on: bool,
    projection_failure: bool,
) -> Tool<()> {
    let mut declaration = ToolDeclaration::new("store", json!({"type":"object"}));
    declaration.source = source;
    declaration.version = "fixture".into();
    declaration.permission = mode;
    declaration.supports_object_refs = export_on;
    if forwarded {
        group(&mut declaration);
    }
    let decode = counts.clone();
    let invoke = counts.clone();
    Tool::standalone(
        declaration,
        move |value| {
            decode.decode.fetch_add(1, Ordering::SeqCst);
            serde_json::from_value::<Arguments>(value).map_err(|_| failure("test_decode"))
        },
        Some(|arguments: &mut Arguments, visit| {
            visit(&mut arguments.field);
            for value in &mut arguments.array {
                visit(value);
            }
        }),
        move |arguments, _| {
            invoke.dispatch.fetch_add(1, Ordering::SeqCst);
            assert_eq!(arguments.field, ENCODED);
            assert_eq!(arguments.array, [ENCODED]);
            assert!(arguments.text.contains("owlagent-object://"));
            Box::pin(async { Ok(()) })
        },
        move |()| {
            if projection_failure {
                Err(failure("test_projection"))
            } else {
                Ok(vec![Content::Text("stored".into())])
            }
        },
    )
}

pub(super) async fn approval_export() -> (
    impl Fn(bool) -> (usize, usize),
    ObjectExport,
    Tool<()>,
    Value,
) {
    let (store, export, uri) = export(Fault::None, 4096, false).await;
    let counts = Arc::new(Counts::default());
    let tool = tool(&counts, PermissionMode::Ask, false, true, false);
    let inspect = move |replaced: bool| {
        store.replaced.store(replaced, Ordering::SeqCst);
        (
            store.reads.load(Ordering::SeqCst),
            counts.dispatch.load(Ordering::SeqCst),
        )
    };
    (inspect, export, tool, arguments(&uri))
}

fn arguments(uri: &str) -> Value {
    json!({"field":uri,"array":[uri],"text":"prefix owlagent-object://obj_literal"})
}

#[tokio::test]
async fn front_gate_and_permit_denials_read_no_object_bytes_on_direct_or_proxy_paths() {
    for forwarded in [false, true] {
        for (permission, gate, expected_decode, expected_info, reason) in [
            (
                PermissionMode::Deny,
                None,
                0,
                0,
                Some("tool_permission_denied"),
            ),
            (
                PermissionMode::Ask,
                None,
                0,
                0,
                Some("approval_unsupported"),
            ),
            (PermissionMode::Allow, Some(GateFault::Refuse), 1, 1, None),
            (
                PermissionMode::Allow,
                Some(GateFault::ExpiredPermit),
                1,
                1,
                None,
            ),
        ] {
            let (store, export, uri) = export(Fault::None, 4096, false).await;
            let counts = Arc::new(Counts::default());
            let agent = builder()
                .tool(tool(&counts, permission, forwarded, true, false))
                .build()
                .unwrap();
            let turn = if forwarded {
                argument_turn(
                    "call_tool",
                    &json!({"group":"files_","name":"store","arguments":arguments(&uri)}),
                )
            } else {
                argument_turn("store", &arguments(&uri))
            };
            let execution = Arc::new(TestExecution::default());
            if let Some(gate) = gate {
                execution.fault_gate(gate);
            }
            let host = TestHost::new(model([turn, text("done")])).with_execution(execution, false);
            let result = agent
                .run(
                    (),
                    input(),
                    host.bindings().0.with_tool_object_export(export),
                    RunOverrides::default(),
                )
                .await
                .unwrap();
            if let Some(expected) = reason {
                assert!(
                    matches!(disposition(&reply_group(&result, 0)[0]), CallDisposition::Denied { reason } if reason == expected)
                );
            }
            assert_eq!(counts.decode.load(Ordering::SeqCst), expected_decode);
            assert_eq!(store.info.load(Ordering::SeqCst), expected_info);
            assert_eq!(store.reads.load(Ordering::SeqCst), 0);
            assert_eq!(counts.dispatch.load(Ordering::SeqCst), 0);
        }
    }
}

#[tokio::test]
async fn reference_encoding_is_cached_bounded_and_private_to_the_actual_target() {
    let cap = serde_json::to_vec(&arguments(ENCODED)).unwrap().len();
    for (fault, limit, wrong_catalog, projection_failure, expected_reads, expected_code) in [
        (Fault::None, cap, false, false, 1, None),
        (
            Fault::None,
            cap - 1,
            false,
            false,
            0,
            Some("object_dispatch_size_exceeded"),
        ),
        (
            Fault::Corrupt,
            cap,
            false,
            false,
            1,
            Some("object_integrity_failed"),
        ),
        (
            Fault::ReadFailure,
            cap,
            false,
            false,
            1,
            Some("object_read_failed"),
        ),
        (
            Fault::None,
            cap,
            true,
            false,
            0,
            Some("object_ref_unavailable"),
        ),
        (Fault::None, cap, false, true, 1, Some("test_projection")),
    ] {
        let (store, export, uri) = export(fault, limit, wrong_catalog).await;
        let counts = Arc::new(Counts::default());
        let agent = builder()
            .tool(tool(
                &counts,
                PermissionMode::Allow,
                true,
                true,
                projection_failure,
            ))
            .build()
            .unwrap();
        let host_model = model([
            argument_turn(
                "call_tool",
                &json!({"group":"files_","name":"store","arguments":arguments(&uri)}),
            ),
            text("done"),
        ]);
        let execution = Arc::new(TestExecution::default());
        let host = TestHost::new(host_model.clone()).with_execution(execution.clone(), false);
        let config = HostConfiguration {
            required_boundaries: [BoundaryKind::BeforeEffect].into(),
            ..HostConfiguration::default()
        };
        let result = agent
            .run(
                (),
                input(),
                host.checkpoint_bindings()
                    .0
                    .with_host_configuration(config)
                    .with_tool_object_export(export),
                RunOverrides::default(),
            )
            .await
            .unwrap();
        assert_eq!(result.output.as_deref(), Some("done"));
        assert_eq!(counts.decode.load(Ordering::SeqCst), 1);
        assert_eq!(store.reads.load(Ordering::SeqCst), expected_reads);
        assert_eq!(
            counts.dispatch.load(Ordering::SeqCst),
            usize::from(expected_code.is_none() || projection_failure)
        );
        assert_payload_is_private(&result, &host_model, &host, &uri);
        if let Some(code) = expected_code {
            assert!(
                matches!(disposition(&reply_group(&result, 0)[0]), CallDisposition::Failed(error) if error.code == code)
            );
        } else {
            assert_eq!(
                disposition(&reply_group(&result, 0)[0]),
                &CallDisposition::Returned
            );
        }
        if projection_failure {
            assert_effect_succeeded(&result, &execution);
        }
    }
}

fn assert_effect_succeeded(result: &HarnessRunResult<String>, execution: &TestExecution) {
    let ordering = execution.ordering(&result.outcome.identity().history.thread_id);
    let state = ordering.snapshot();
    assert_eq!(
        state.entries[0].operations[0].disposition,
        Some(EffectDisposition::Terminal {
            outcome: TerminalEffectOutcome::Succeeded
        })
    );
}

fn assert_payload_is_private(
    result: &HarnessRunResult<String>,
    model: &ScriptedModel,
    host: &TestHost,
    uri: &str,
) {
    assert!(
        !serde_json::to_string(&result.history)
            .unwrap()
            .contains(ENCODED)
    );
    assert!(
        !serde_json::to_string(model.received()[1].0.history())
            .unwrap()
            .contains(ENCODED)
    );
    for cut in host.checkpoints().retained() {
        assert!(
            !serde_json::to_string(cut.state())
                .unwrap()
                .contains(ENCODED)
        );
        if let Frontier::BeforeEffect { effect } = &cut.state().frontier {
            assert_eq!(effect.proposal["outer"]["tool_name"], "call_tool");
            assert_eq!(effect.operands["field"], uri);
        }
    }
}

#[tokio::test]
async fn disabled_and_unsupported_reference_paths_never_inspect_or_read_objects() {
    for (with_binding, trusted, code) in [
        (true, false, "object_refs_disabled"),
        (false, true, "object_refs_not_supported"),
    ] {
        let (store, export, uri) = export(Fault::None, 4096, false).await;
        let counts = Arc::new(Counts::default());
        let agent = builder()
            .tool(tool(&counts, PermissionMode::Allow, false, trusted, false))
            .build()
            .unwrap();
        let bindings = TestHost::new(model([
            argument_turn("store", &arguments(&uri)),
            text("done"),
        ]))
        .with_execution(Arc::new(TestExecution::default()), false)
        .bindings()
        .0;
        let bindings = if with_binding {
            bindings.with_tool_object_export(export)
        } else {
            bindings
        };
        let result = agent
            .run((), input(), bindings, RunOverrides::default())
            .await
            .unwrap();
        assert!(
            matches!(disposition(&reply_group(&result, 0)[0]), CallDisposition::Failed(error) if error.code == code)
        );
        assert_eq!(store.info.load(Ordering::SeqCst), 0);
        assert_eq!(store.reads.load(Ordering::SeqCst), 0);
        assert_eq!(counts.dispatch.load(Ordering::SeqCst), 0);
    }
}

#[tokio::test]
async fn threshold_denial_precedes_validation_and_object_lookup_on_both_routes() {
    for forwarded in [false, true] {
        let (store, export, uri) = export(Fault::None, 4096, false).await;
        let counts = Arc::new(Counts::default());
        let agent = builder()
            .tool(tool(
                &counts,
                PermissionMode::Review,
                forwarded,
                true,
                false,
            ))
            .build()
            .unwrap();
        let issue = if forwarded {
            argument_turn(
                "call_tool",
                &json!({"group":"files_","name":"store","arguments":arguments(&uri)}),
            )
        } else {
            argument_turn("store", &arguments(&uri))
        };
        let host = TestHost::new(model([issue, text(r#"{"risk":"high"}"#), text("done")]))
            .with_execution(Arc::new(TestExecution::default()), false);
        let bindings = host
            .bindings()
            .0
            .with_tool_object_export(export)
            .with_tool_reviewer(owlagent_harness::tools::ToolReviewer::default());
        let result = agent
            .run((), input(), bindings, RunOverrides::default())
            .await
            .unwrap();
        assert!(
            matches!(disposition(&reply_group(&result, 0)[0]), CallDisposition::Denied { reason } if reason == "tool_review_denied")
        );
        assert_eq!(counts.decode.load(Ordering::SeqCst), 0);
        assert_eq!(counts.dispatch.load(Ordering::SeqCst), 0);
        assert_eq!(store.info.load(Ordering::SeqCst), 0);
        assert_eq!(store.reads.load(Ordering::SeqCst), 0);
    }
}

#[tokio::test]
async fn direct_reference_cap_and_disclosure_preserve_the_real_completion() {
    #[derive(Deserialize, Serialize)]
    struct OneField {
        field: String,
    }

    let exact = serde_json::to_vec(&json!({"field":ENCODED})).unwrap().len();
    for (cap, expected, dispatched) in [
        (exact - 1, "object_dispatch_size_exceeded", false),
        (exact, "tool_result_projection_failed", true),
    ] {
        let (store, export, uri) = export(Fault::None, cap, false).await;
        let calls = Arc::new(AtomicUsize::new(0));
        let invoke = calls.clone();
        let mut declaration = ToolDeclaration::new("store", json!({"type":"object"}));
        declaration.supports_object_refs = true;
        let registered = Tool::standalone(
            declaration,
            |value| serde_json::from_value::<OneField>(value).map_err(|_| failure("test_decode")),
            Some(|value: &mut OneField, visit| visit(&mut value.field)),
            move |value, _| {
                invoke.fetch_add(1, Ordering::SeqCst);
                Box::pin(async move { Ok(value) })
            },
            |value| Ok(vec![Content::Text(value.field)]),
        );
        let agent = builder().tool(registered).build().unwrap();
        let model = model([argument_turn("store", &json!({"field":uri})), text("done")]);
        let execution = Arc::new(TestExecution::default());
        let host = TestHost::new(model.clone()).with_execution(execution.clone(), false);
        let result = agent
            .run(
                (),
                input(),
                host.bindings().0.with_tool_object_export(export),
                RunOverrides::default(),
            )
            .await
            .unwrap();
        assert_eq!(result.output.as_deref(), Some("done"));
        assert_eq!(calls.load(Ordering::SeqCst), usize::from(dispatched));
        assert_eq!(store.reads.load(Ordering::SeqCst), usize::from(dispatched));
        assert!(
            matches!(disposition(&reply_group(&result, 0)[0]), CallDisposition::Failed(error) if error.code == expected)
        );
        assert!(
            !serde_json::to_string(model.received()[1].0.history())
                .unwrap()
                .contains(ENCODED)
        );
        if dispatched {
            assert_effect_succeeded(&result, &execution);
        }
    }
}

#[tokio::test]
async fn equally_specific_allow_globs_deny_until_a_stronger_match() {
    for mcp in [false, true] {
        for narrower in [None, Some("st*"), Some("store")] {
            let (store, mut export, uri) = export(Fault::None, 4096, false).await;
            let (source, identity) = if mcp {
                (ToolSource::Mcp("x".into()), "mcp/x/store")
            } else {
                (ToolSource::Native, "tool/native/store")
            };
            export.authorize = Arc::new(move |_, target, _| target == identity);
            for rule in [Some("s*"), Some("*e"), narrower].into_iter().flatten() {
                if mcp {
                    export.rules.mcp.insert(format!("mcp/x/{rule}"), true);
                } else {
                    export
                        .rules
                        .native
                        .insert(("native".into(), rule.into()), true);
                }
            }
            let counts = Arc::new(Counts::default());
            let agent = builder()
                .tool(tool_for_source(
                    &counts,
                    source,
                    PermissionMode::Allow,
                    false,
                    true,
                    false,
                ))
                .build()
                .unwrap();
            let host = TestHost::new(model([
                argument_turn("store", &arguments(&uri)),
                text("done"),
            ]))
            .with_execution(Arc::new(TestExecution::default()), false);
            let result = agent
                .run(
                    (),
                    input(),
                    host.bindings().0.with_tool_object_export(export),
                    RunOverrides::default(),
                )
                .await
                .unwrap();
            let expected = usize::from(narrower.is_some());
            assert_eq!(store.reads.load(Ordering::SeqCst), expected);
            assert_eq!(counts.dispatch.load(Ordering::SeqCst), expected);
            if narrower.is_none() {
                assert!(
                    matches!(disposition(&reply_group(&result, 0)[0]), CallDisposition::Failed(error) if error.code == "object_refs_disabled")
                );
            }
        }
    }
}

#[tokio::test]
async fn revocation_during_payload_read_prevents_dispatch_without_a_second_read() {
    let pause = Arc::new(ReadPause::default());
    let (store, mut export, uri) = export(Fault::Pause(pause.clone()), 4096, false).await;
    let allowed = Arc::new(AtomicBool::new(true));
    export.authorize = Arc::new({
        let allowed = allowed.clone();
        move |_, _, _| allowed.load(Ordering::SeqCst)
    });
    let counts = Arc::new(Counts::default());
    let agent = builder()
        .tool(tool(&counts, PermissionMode::Allow, false, true, false))
        .build()
        .unwrap();
    let execution = Arc::new(TestExecution::default());
    let host = TestHost::new(model([
        argument_turn("store", &arguments(&uri)),
        text("done"),
    ]))
    .with_execution(execution.clone(), false);
    let (result, ()) = tokio::join!(
        agent.run(
            (),
            input(),
            host.bindings().0.with_tool_object_export(export),
            RunOverrides::default()
        ),
        async {
            pause.started.notified().await;
            allowed.store(false, Ordering::SeqCst);
            pause.release.notify_one();
        }
    );
    let result = result.unwrap();
    assert_eq!(store.reads.load(Ordering::SeqCst), 1);
    assert_eq!(counts.decode.load(Ordering::SeqCst), 1);
    assert_eq!(counts.dispatch.load(Ordering::SeqCst), 0);
    let entry = &execution
        .ordering(&result.history.scope.thread_id)
        .snapshot()
        .entries[0];
    assert_eq!(
        entry.operations[0].disposition,
        Some(EffectDisposition::NotDispatched)
    );
}

#[tokio::test]
async fn owner_store_and_export_conflict_in_either_binding_order() {
    let (_, export, _) = export(Fault::None, 4096, false).await;
    let (other, _, _) = self::export(Fault::None, 4096, false).await;
    let owner = owlagent_harness::capability::CapabilityId::new("test-owner");
    for export_first in [false, true] {
        let host = TestHost::new(model([text("done")]));
        let bindings = host.bindings().0;
        let bindings = if export_first {
            bindings
                .with_owner_object_export(owner.clone(), export.clone())
                .with_object_store(owner.clone(), other.clone())
        } else {
            bindings
                .with_object_store(owner.clone(), other.clone())
                .with_owner_object_export(owner.clone(), export.clone())
        };
        let agent = builder().build().unwrap();
        let result = agent
            .run((), input(), bindings, RunOverrides::default())
            .await
            .unwrap();
        assert!(
            matches!(result.outcome.disposition(), RunDisposition::Failed(error) if error.code == "tool_object_store_mismatch")
        );
    }
}

#[tokio::test]
async fn export_resolver_observes_a_catalog_mapping_added_after_binding() {
    let (store, mut export, uri) = export(Fault::None, 4096, false).await;
    let locator = uri.parse().unwrap();
    let reference = (export.resolve)(&locator).unwrap();
    let catalog = Arc::new(std::sync::Mutex::new(HashMap::<ObjectUri, ObjectRef>::new()));
    export.resolve = Arc::new({
        let catalog = catalog.clone();
        move |locator| catalog.lock().unwrap().get(locator).cloned()
    });
    let publish = Tool::standalone(
        ToolDeclaration::new("publish", json!({"type":"object"})),
        Ok::<Value, _>,
        None,
        move |_, _| {
            catalog
                .lock()
                .unwrap()
                .insert(locator.clone(), reference.clone());
            Box::pin(async { Ok(()) })
        },
        |()| Ok(Vec::new()),
    );
    let counts = Arc::new(Counts::default());
    let agent = builder()
        .tool(publish)
        .tool(tool(&counts, PermissionMode::Allow, false, true, false))
        .build()
        .unwrap();
    let host = TestHost::new(model([
        argument_turn("publish", &json!({})),
        argument_turn("store", &arguments(&uri)),
        text("done"),
    ]))
    .with_execution(Arc::new(TestExecution::default()), false);
    let result = agent
        .run(
            (),
            input(),
            host.bindings().0.with_tool_object_export(export),
            RunOverrides::default(),
        )
        .await
        .unwrap();
    assert_eq!(result.output.as_deref(), Some("done"));
    assert_eq!(counts.dispatch.load(Ordering::SeqCst), 1);
    assert_eq!(store.reads.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn object_management_reports_missing_and_orphan_store_bindings() {
    use owlagent_harness::capability::{CapabilityId, ObjectStoreCapability};
    let capability = ObjectStoreCapability::default();
    let agent = HarnessBuilder::new("objects")
        .capability(Arc::new(capability.clone()))
        .output(OutputContract::text())
        .cost_policy(ModelCostPolicy::Disabled)
        .build()
        .unwrap();
    let model = Arc::new(ScriptedModel::from_steps([]));
    let host = TestHost::new(model.clone());
    let result = agent
        .run((), input(), host.bindings().0, RunOverrides::default())
        .await
        .unwrap();
    assert!(
        matches!(result.outcome.disposition(), RunDisposition::Failed(error) if error.code == "capability_object_store_missing")
    );
    let store = Arc::new(
        InMemoryObjectStore::new(ObjectStoreConfig {
            scope: "scope".into(),
            catalog_id: "catalog".into(),
            authorize: Arc::new(|_, _, _| true),
            clock: Arc::new(SystemTime::now),
            limits: ObjectLimits::default(),
        })
        .unwrap(),
    );
    let bindings = host
        .bindings()
        .0
        .with_object_store(capability.owner().clone(), store.clone())
        .with_object_store(CapabilityId::new("absent"), store);
    let result = agent
        .run((), input(), bindings, RunOverrides::default())
        .await
        .unwrap();
    assert!(
        matches!(result.outcome.disposition(), RunDisposition::Failed(error) if error.code == "capability_object_store_orphaned")
    );
    assert!(model.received().is_empty());
}

fn dynamic_export(store: Arc<dyn ObjectStore>) -> ObjectExport {
    let index = Arc::new(std::sync::Mutex::new(HashMap::<ObjectUri, ObjectRef>::new()));
    let publisher = index.clone();
    ObjectExport {
        store,
        max_dispatch_bytes: 4096,
        resolve: Arc::new(move |uri| index.lock().unwrap().get(uri).cloned()),
        authorize: Arc::new(|_, _, _| true),
        rules: ObjectRefTools::default(),
        publish: Some(Arc::new(move |uri, reference| {
            publisher
                .lock()
                .unwrap()
                .entry(uri.clone())
                .or_insert_with(|| reference.clone())
                == reference
        })),
    }
}

pub(super) fn local_mount(
    directory: &tempfile::TempDir,
) -> owlagent_harness::environment::EnvironmentMount {
    use owlagent_harness::environment::{
        EnvironmentBinding, EnvironmentMount, EnvironmentSource, direct_local::DirectLocal,
    };
    let root = directory.path().to_str().unwrap();
    let source = Arc::new(DirectLocal::new(root, root, None).unwrap());
    let descriptor = source.descriptor();
    EnvironmentMount {
        alias: "work".into(),
        working_directory: None,
        ceiling: descriptor.actions,
        binding: EnvironmentBinding {
            target: descriptor.target,
            configuration_revision: "initial".into(),
            authority_revision: "grant".into(),
            authority: Arc::new(|_| true),
        },
        source,
    }
}

#[tokio::test]
async fn local_asset_promotion_failure_preserves_import_and_unknown_effect() {
    use owlagent_harness::{capability::ObjectStoreCapability, environment::MountCatalog};
    use owlagent_storage::object::{ObjectOperation, ObjectRetention};
    let root = tempfile::tempdir().unwrap();
    std::fs::write(root.path().join("payload"), PAYLOAD).unwrap();
    for uncertain in [false, true] {
        let store = Arc::new(Counted {
            inner: InMemoryObjectStore::new(ObjectStoreConfig {
                scope: "asset-test".into(),
                catalog_id: "private-catalog".into(),
                authorize: Arc::new(|_, _, operation| {
                    !matches!(operation, ObjectOperation::Store(_))
                }),
                clock: Arc::new(SystemTime::now),
                limits: ObjectLimits::default(),
            })
            .unwrap(),
            fault: if uncertain {
                Fault::PromoteUnknown
            } else {
                Fault::None
            },
            reads: AtomicUsize::new(0),
            info: AtomicUsize::new(0),
            replaced: AtomicBool::new(false),
        });
        let export = dynamic_export(store.clone());
        let capability = ObjectStoreCapability::default();
        let agent = builder()
            .capability(Arc::new(capability.clone()))
            .build()
            .unwrap();
        let sibling = tempfile::tempdir().unwrap();
        std::fs::write(sibling.path().join("payload"), "wrong sibling").unwrap();
        let mut selected = local_mount(&root);
        selected.alias = "selected".into();
        let host = TestHost::new(model([
            argument_turn("asset_store", &json!({"alias":"selected","path":"payload"})),
            text("done"),
        ]))
        .with_execution(Arc::new(TestExecution::default()), false);
        let (bindings, _) = host
            .bindings()
            .0
            .with_owner_object_export(capability.owner().clone(), export.clone())
            .with_environment(
                MountCatalog::new([local_mount(&sibling), selected], Some("work")).unwrap(),
            );
        let result = agent
            .run((), input(), bindings, RunOverrides::default())
            .await
            .unwrap();
        let objects = store.list(0, None).await.unwrap();
        assert_eq!(objects.len(), 1, "{:?}", result.outcome.disposition());
        assert_eq!(objects[0].retention, ObjectRetention::Temporary);
        assert_eq!(store.read(&objects[0].reference).await.unwrap(), PAYLOAD);
        if uncertain {
            assert_ne!(result.execution_obligations, []);
        } else {
            let replies = reply_group(&result, 0);
            assert!(
                matches!(disposition(&replies[0]), CallDisposition::Failed(error) if error.code == "object_access_denied")
            );
            let RequestPart::ToolReturn(reply) = &replies[0] else {
                panic!("asset reply")
            };
            let [Content::Structured { value, .. }] = &reply.content[..] else {
                panic!("partial import")
            };
            assert_eq!(value["promotion"], "failed");
            assert_eq!(value["alias"], "selected");
            let reference = value["object"]["ref"].as_str().unwrap().parse().unwrap();
            assert_eq!(
                (export.resolve)(&reference),
                Some(objects[0].reference.clone())
            );
            assert!(!value.to_string().contains("private-catalog"));
        }
    }
}

#[tokio::test]
async fn local_asset_import_cannot_read_through_a_replaced_pin() {
    use owlagent_harness::{capability::ObjectStoreCapability, environment::MountCatalog};
    let root = tempfile::tempdir().unwrap();
    let replacement = tempfile::tempdir().unwrap();
    std::fs::write(root.path().join("payload"), PAYLOAD).unwrap();
    std::fs::write(replacement.path().join("payload"), "replacement").unwrap();
    let store = Arc::new(
        InMemoryObjectStore::new(ObjectStoreConfig {
            scope: "asset-test".into(),
            catalog_id: "private-catalog".into(),
            authorize: Arc::new(|_, _, _| true),
            clock: Arc::new(SystemTime::now),
            limits: ObjectLimits::default(),
        })
        .unwrap(),
    );
    let execution = Arc::new(TestExecution::default());
    execution.fault_gate(GateFault::Pause);
    let capability = ObjectStoreCapability::default();
    let host = TestHost::new(model([
        argument_turn(
            "asset_ref",
            &json!({"path":"payload", "media_type":"text/plain"}),
        ),
        text("done"),
    ]))
    .with_execution(execution.clone(), false);
    let (bindings, environment) = host
        .bindings()
        .0
        .with_owner_object_export(capability.owner().clone(), dynamic_export(store.clone()))
        .with_environment(MountCatalog::new([local_mount(&root)], Some("work")).unwrap());
    let agent = builder().capability(Arc::new(capability)).build().unwrap();
    let run = agent.run((), input(), bindings, RunOverrides::default());
    let mutate = async {
        execution.wait_for_gate().await;
        environment.replace(local_mount(&replacement)).unwrap();
        execution.resume_gate();
    };
    let run = Box::pin(run);
    let (result, ()) = tokio::time::timeout(std::time::Duration::from_secs(4), async {
        tokio::join!(run, mutate)
    })
    .await
    .unwrap();
    let result = result.unwrap();
    assert_ne!(
        disposition(&reply_group(&result, 0)[0]),
        &CallDisposition::Returned
    );
    assert_eq!(store.list(0, None).await.unwrap(), []);
}
