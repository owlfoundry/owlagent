use std::{sync::Arc, time::Duration};

use owlagent_core::{BlobIntegrity, BlobRef, BytesValue, CutId, SafeFailure};
use owlagent_harness::{
    capability::{
        CapabilityBinding, CapabilityId, CapabilityState, Namespace, PostRunContext,
        PostRunParticipant, ResourceRequirement, SettledFacts, StateCodec,
    },
    checkpoint::{
        BoundarySink, CheckpointCandidate, Publication, PublicationReceipt, RestoreRequest,
    },
    run::{EgressPolicy, ModelBinding, RunBindings, RunDisposition, RunOverrides},
    testing::{TestHost, TestRunContext},
};
use owlagent_model::{CancellationToken, ModelFuture, testing::TestModel};
use owlagent_storage::state::{PinId, StateBlobStore};
use serde_json::json;

use crate::common::{Events, TestCapability, bindings, failure, identity, text_builder};

fn namespace(owner: &str, version: u32, value: &'static str) -> Namespace {
    Namespace {
        id: CapabilityId::new(owner),
        version,
        payload: BytesValue::Inline(value.into()),
        refs: vec![],
    }
}

struct Codec {
    events: Events,
    migration_fails: bool,
    cancellation: Option<CancellationToken>,
}

impl Codec {
    fn new(events: &Events) -> Self {
        Self {
            events: events.clone(),
            migration_fails: false,
            cancellation: None,
        }
    }
}

impl StateCodec for Codec {
    fn version(&self) -> u32 {
        2
    }

    fn validate(&self, value: &Namespace) -> Result<(), SafeFailure> {
        self.events.push(format!("validate:{}", value.id.as_str()));
        if value.payload == BytesValue::Inline("invalid".into()) {
            Err(failure("invalid_payload"))
        } else {
            Ok(())
        }
    }

    fn migrate(&self, value: &Namespace) -> Result<Namespace, SafeFailure> {
        self.events.push(format!("migrate:{}", value.id.as_str()));
        if self.migration_fails || value.version != 1 {
            return Err(failure("migration_failed"));
        }
        if let Some(token) = &self.cancellation {
            token.cancel();
        }
        let mut value = value.clone();
        value.version = 2;
        value.payload = BytesValue::Inline("migrated".into());
        Ok(value)
    }

    fn initialize(&self, owner: &CapabilityId) -> Result<Option<Namespace>, SafeFailure> {
        self.events.push(format!("initialize:{}", owner.as_str()));
        Ok(Some(namespace(owner.as_str(), 2, "initial")))
    }
}

#[test]
fn envelope_rejects_duplicates_and_preserves_exact_ids_and_reference_closure() {
    let first = namespace("\u{e9}", 44, "");
    let mut second = namespace("e\u{301}", 0, "opaque");
    let reference = BlobRef {
        locator: "private/ref".into(),
        expected_len: 5,
        integrity: BlobIntegrity::Sha256("a".repeat(64)),
    };
    second.refs.push(reference.clone());
    second.payload = BytesValue::Ref(reference.clone());
    let state = CapabilityState::new([first.clone(), second.clone()]).unwrap();
    assert_eq!(state.get(&first.id), Some(&first));
    assert_eq!(state.get(&second.id), Some(&second));
    assert!(
        state
            .namespaces()
            .any(|value| value.blob_refs().any(|r| r == &reference))
    );
    let encoded = serde_json::to_vec(&state).unwrap();
    assert_eq!(
        serde_json::from_slice::<CapabilityState>(&encoded).unwrap(),
        state
    );
    let duplicate = serde_json::to_value([&first, &first]).unwrap();
    assert!(serde_json::from_value::<CapabilityState>(duplicate).is_err());
    assert!(CapabilityState::new([namespace("", 0, "")]).is_err());
    second.refs[0].expected_len = 6;
    assert!(CapabilityState::new([second]).is_err());
}

fn restore_input(content: &str) -> owlagent_harness::RunInput {
    use owlagent_core::{Content, InputId, InputKey, InputSource};
    owlagent_harness::RunInput {
        key: InputKey {
            source: InputSource::new("fixture"),
            input_id: InputId::new(content),
        },
        content: vec![Content::Text(content.into())],
    }
}

#[tokio::test]
async fn restore_stages_all_active_codecs_and_preserves_inactive_state() {
    for migration_fails in [true, false] {
        let host = TestHost::new(Arc::new(TestModel::new()));
        let checkpoint_host = host.checkpoints();
        let first = text_builder()
            .build()
            .unwrap()
            .run(
                (),
                restore_input("seed"),
                host.checkpoint_bindings().0,
                RunOverrides::default(),
            )
            .await
            .unwrap();
        let first = first.checkpoint.latest_candidate().unwrap();
        let reference = checkpoint_host
            .blobs()
            .put(&PinId::new("fixture/source"), "opaque".into())
            .await
            .unwrap();
        let mut inactive = namespace("inactive", 900, "opaque");
        inactive.payload = BytesValue::Ref(reference.clone());
        inactive.refs.push(reference.clone());
        let mut one = namespace("one", 1, "old");
        one.payload = BytesValue::Ref(reference.clone());
        let two = namespace("two", 1, "old");
        let mut state = first.state().clone();
        state.capabilities = CapabilityState::new([one.clone(), two, inactive.clone()]).unwrap();
        state
            .extensions
            .insert("future_optional".into(), json!({"opaque": [1, "two"]}));
        let writer = PublicationReceipt::for_cut(&first, 0).selection;
        let predecessor = Arc::new(
            CheckpointCandidate::new(
                CutId::new("fixture/predecessor"),
                &writer,
                first.boundary_seq() + 1,
                first.observation_through(),
                state,
                first.incorporated_inputs().to_vec(),
            )
            .unwrap(),
        );
        assert_eq!(predecessor.refs(), std::slice::from_ref(&reference));
        assert!(matches!(
            checkpoint_host.publish(predecessor.clone()).await,
            Publication::Committed(_)
        ));

        let events = Events::default();
        let mut a = TestCapability::new("one", &events);
        a.codec = Some(Arc::new(Codec::new(&events)));
        let mut b = TestCapability::new("two", &events);
        let mut codec = Codec::new(&events);
        codec.migration_fails = migration_fails;
        b.codec = Some(Arc::new(codec));
        let agent = text_builder()
            .capability(Arc::new(a))
            .capability(Arc::new(b))
            .build()
            .unwrap();
        let mut request = RestoreRequest::new(predecessor.clone());
        request.input = Some(restore_input("new"));
        let result = agent
            .run_from(
                (),
                request,
                host.successor_bindings(&predecessor).unwrap().0,
                RunOverrides::default(),
            )
            .await
            .unwrap();
        if migration_fails {
            assert!(
                matches!(result.outcome.disposition(), RunDisposition::Failed(failure) if failure.code == "migration_failed")
            );
            assert_eq!(events.get(), ["migrate:one", "validate:one", "migrate:two"]);
            assert!(result.checkpoint.latest_candidate().is_none());
            assert_eq!(
                checkpoint_host.head(&writer.scope).unwrap().cut_id(),
                predecessor.cut_id()
            );
            assert_eq!(predecessor.state().capabilities.get(&one.id), Some(&one));
        } else {
            assert_eq!(result.outcome.disposition(), &RunDisposition::Completed);
            let cut = result.checkpoint.latest_candidate().unwrap();
            assert_eq!(cut.state().capabilities.get(&inactive.id), Some(&inactive));
            assert_eq!(cut.state().extensions, predecessor.state().extensions);
            let active = cut.state().capabilities.get(&one.id).unwrap();
            assert_eq!(active.version, 2);
            assert!(
                matches!(&active.payload, BytesValue::Ref(payload) if cut.refs().contains(payload) && payload != &reference)
            );
        }
    }
}

#[test]
fn version_activation_is_atomic_on_migration_failure_and_cancellation() {
    for cancel in [false, true] {
        let events = Events::default();
        let token = CancellationToken::new();
        let mut one = TestCapability::new("one", &events);
        one.codec = Some(Arc::new(Codec::new(&events)));
        let mut two = TestCapability::new("two", &events);
        let mut codec = Codec::new(&events);
        codec.migration_fails = !cancel;
        codec.cancellation = cancel.then(|| token.clone());
        two.codec = Some(Arc::new(codec));
        let one_before = namespace("one", 1, "before-one");
        let two_before = namespace("two", 1, "before-two");
        let mut inactive = namespace("inactive", 9, "opaque");
        inactive.refs.push(BlobRef {
            locator: "private/opaque".into(),
            expected_len: 5,
            integrity: BlobIntegrity::Sha256("b".repeat(64)),
        });
        let previous =
            CapabilityState::new([one_before.clone(), two_before.clone(), inactive.clone()])
                .unwrap();
        let run = RunBindings::new(
            identity("atomic"),
            ModelBinding::new(Arc::new(TestModel::new()), EgressPolicy::LocalOnly),
            Arc::new(|_, _| true),
            token,
        );
        let agent = text_builder()
            .capability(Arc::new(one))
            .capability(Arc::new(two))
            .build()
            .unwrap();
        let failure =
            TestRunContext::bind(agent.definition(), run, RunOverrides::default(), &previous)
                .err()
                .unwrap();
        assert_eq!(
            failure.code,
            if cancel {
                "run_cancelled"
            } else {
                "migration_failed"
            }
        );
        let mut expected = vec!["migrate:one", "validate:one", "migrate:two"];
        if cancel {
            expected.push("validate:two");
        }
        assert_eq!(events.get(), expected); // No binding observes either replacement.
        assert_eq!(previous.get(&one_before.id), Some(&one_before));
        assert_eq!(previous.get(&two_before.id), Some(&two_before));
        assert_eq!(previous.get(&inactive.id), Some(&inactive));
    }
}

#[tokio::test]
async fn missing_and_empty_state_follow_different_paths_and_writes_validate_before_replace() {
    let events = Events::default();
    let mut absent = TestCapability::new("absent", &events);
    absent.codec = Some(Arc::new(Codec::new(&events)));
    absent.bind = Some(Box::new(|cx| {
        assert_eq!(cx.state(), Some(&namespace("absent", 2, "initial")));
        Ok(CapabilityBinding::default())
    }));
    let mut empty = TestCapability::new("empty", &events);
    empty.codec = Some(Arc::new(Codec::new(&events)));
    empty.enter = Some(Box::new(|mut cx| {
        Box::pin(async move {
            let original = namespace("empty", 2, "");
            assert_eq!(cx.state(), Some(&original));
            assert_eq!(
                cx.write_state(namespace("absent", 2, "replacement"))
                    .unwrap_err()
                    .code,
                "invalid_state_namespace"
            );
            assert_eq!(
                cx.write_state(namespace("empty", 1, "replacement"))
                    .unwrap_err()
                    .code,
                "invalid_state_namespace"
            );
            assert_eq!(
                cx.write_state(namespace("empty", 2, "invalid"))
                    .unwrap_err()
                    .code,
                "invalid_payload"
            );
            assert_eq!(cx.state(), Some(&original));
            cx.write_state(namespace("empty", 2, "replacement"))
        })
    }));
    let mut inactive = TestCapability::new("inactive", &events);
    inactive.codec = Some(Arc::new(Codec::new(&events)));
    inactive.requirements.host_input = ResourceRequirement::SkipIfMissing;
    let mut opaque = namespace("inactive", 77, "opaque-data");
    opaque.refs.push(BlobRef {
        locator: "private/ref".into(),
        expected_len: 6,
        integrity: BlobIntegrity::Sha256("c".repeat(64)),
    });
    let old = namespace("empty", 2, "");
    let previous = CapabilityState::new([old.clone(), opaque.clone()]).unwrap();
    let agent = text_builder()
        .capability(Arc::new(absent))
        .capability(Arc::new(empty))
        .capability(Arc::new(inactive))
        .build()
        .unwrap();
    let bound = TestRunContext::bind(
        agent.definition(),
        bindings("state"),
        RunOverrides::default(),
        &previous,
    )
    .unwrap();
    assert_eq!(bound.state().get(&opaque.id), Some(&opaque));
    let result = bound
        .enter()
        .await
        .unwrap()
        .exit(RunDisposition::Completed)
        .await;
    assert_eq!(
        result.outcome().state().get(&old.id),
        Some(&namespace("empty", 2, "replacement"))
    );
    assert_eq!(result.outcome().state().get(&opaque.id), Some(&opaque));
    assert_eq!(previous.get(&old.id), Some(&old));
    assert_eq!(
        events.get(),
        [
            "initialize:absent",
            "validate:absent",
            "validate:empty",
            "bind:absent",
            "bind:empty",
            "enter:absent",
            "enter:empty",
            "validate:empty",
            "validate:empty",
            "exit:empty",
            "exit:absent"
        ]
    );
}

struct RecordedPostRun {
    id: &'static str,
    action: PostAction,
    events: Events,
}

#[derive(Clone, Copy)]
enum PostAction {
    Ok,
    Fail,
    Cancel,
}

impl PostRunParticipant for RecordedPostRun {
    fn invoke<'a>(
        &'a mut self,
        context: PostRunContext<'a>,
    ) -> ModelFuture<'a, Result<(), SafeFailure>> {
        Box::pin(async move {
            self.events.push(format!("post:{}", self.id));
            assert_eq!(context.identity.run_id.as_str(), "post-run");
            assert_ne!(context.disposition, &RunDisposition::Cancelled);
            assert_eq!(context.facts.public_result, Some(json!({"answer": 42})));
            assert_eq!(context.facts.metadata, Some(json!("committed")));
            match self.action {
                PostAction::Ok => Ok(()),
                PostAction::Fail => Err(failure("independent_failure")),
                PostAction::Cancel => {
                    context.cancellation.cancel();
                    std::future::pending().await
                }
            }
        })
    }
}

fn post_run_owner(id: &'static str, action: PostAction, events: &Events) -> TestCapability {
    let mut owner = TestCapability::new(id, events);
    let events = events.clone();
    owner.bind = Some(Box::new(move |_| {
        Ok(CapabilityBinding::new(()).with_post_run(RecordedPostRun {
            id,
            action,
            events: events.clone(),
        }))
    }));
    owner
}

fn participant(id: &'static str, action: PostAction, events: &Events) -> Arc<TestCapability> {
    Arc::new(post_run_owner(id, action, events))
}

#[tokio::test]
async fn cooperative_entry_cancellation_unwinds_without_a_post_run_session() {
    let events = Events::default();
    let token = CancellationToken::new();
    let waiting = Arc::new(tokio::sync::Notify::new());
    let mut a = post_run_owner("a", PostAction::Ok, &events);
    a.exit = Some(Box::new(|cx, disposition| {
        Box::pin(async move {
            assert_eq!(disposition, &RunDisposition::Cancelled);
            assert!(!cx.cancellation().is_cancelled());
            Ok(())
        })
    }));
    let mut b = TestCapability::new("b", &events);
    b.enter = Some(Box::new({
        let waiting = waiting.clone();
        let events = events.clone();
        move |cx| {
            let (waiting, events) = (waiting.clone(), events.clone());
            Box::pin(async move {
                waiting.notify_one();
                cx.cancellation().cancelled().await;
                events.push("b:partial_cleanup");
                Err(failure("entry_interrupted"))
            })
        }
    }));
    let agent = text_builder()
        .capability(Arc::new(a))
        .capability(Arc::new(b))
        .capability(Arc::new(TestCapability::new("c", &events)))
        .build()
        .unwrap();
    let run = RunBindings::new(
        identity("cooperative-cancel"),
        ModelBinding::new(Arc::new(TestModel::new()), EgressPolicy::LocalOnly),
        Arc::new(|_, _| true),
        token.clone(),
    );
    let staged = TestRunContext::bind(
        agent.definition(),
        run,
        RunOverrides::default(),
        &CapabilityState::default(),
    )
    .unwrap();
    let (entered, ()) = tokio::time::timeout(Duration::from_secs(2), async {
        tokio::join!(staged.enter(), async {
            waiting.notified().await;
            token.cancel();
        })
    })
    .await
    .unwrap();
    let (outcome, session) = entered.err().unwrap().settle(true);
    assert_eq!(outcome.disposition(), &RunDisposition::Cancelled);
    assert_eq!(
        outcome.cancelled_entry_failure(),
        Some(&failure("entry_interrupted"))
    );
    assert!(session.is_none());
    assert_eq!(
        events.get(),
        [
            "bind:a",
            "bind:b",
            "bind:c",
            "enter:a",
            "enter:b",
            "b:partial_cleanup",
            "exit:a"
        ]
    );
}

#[tokio::test]
async fn post_run_is_delivered_only_and_errors_are_independent() {
    for (disposition, delivered, eligible) in [
        (RunDisposition::Completed, true, true),
        (RunDisposition::Suspended, true, true),
        (RunDisposition::Failed(failure("primary")), true, true),
        (RunDisposition::Cancelled, true, false),
        (RunDisposition::Completed, false, false),
    ] {
        let events = Events::default();
        let agent = text_builder()
            .capability(participant("a", PostAction::Ok, &events))
            .capability(participant("b", PostAction::Fail, &events))
            .capability(participant("c", PostAction::Fail, &events))
            .build()
            .unwrap();
        let (settled, session) = TestRunContext::bind(
            agent.definition(),
            bindings("post-run"),
            RunOverrides::default(),
            &CapabilityState::default(),
        )
        .unwrap()
        .enter()
        .await
        .unwrap()
        .exit(disposition.clone())
        .await
        .settle(delivered);
        assert_eq!(settled.disposition(), &disposition);
        assert_eq!(session.is_some(), eligible);
        assert!(!events.get().iter().any(|event| event.starts_with("post:")));
        if let Some(session) = session {
            let post = session
                .invoke(
                    SettledFacts {
                        public_result: Some(json!({"answer": 42})),
                        metadata: Some(json!("committed")),
                    },
                    CancellationToken::new(),
                )
                .await;
            assert!(
                events
                    .get()
                    .ends_with(&["post:c".into(), "post:b".into(), "post:a".into()])
            );
            assert_eq!(
                post.issues
                    .iter()
                    .map(|issue| issue.owner.as_str())
                    .collect::<Vec<_>>(),
                ["c", "b"]
            );
            assert!(
                post.issues
                    .iter()
                    .all(|issue| issue.failure.code == "independent_failure")
            );
            assert!(!post.cancelled);
            assert_eq!(settled.disposition(), &disposition);
        }
    }
    let agent = text_builder().build().unwrap();
    let (_, session) = TestRunContext::bind(
        agent.definition(),
        bindings("post-run"),
        RunOverrides::default(),
        &CapabilityState::default(),
    )
    .unwrap()
    .enter()
    .await
    .unwrap()
    .exit(RunDisposition::Completed)
    .await
    .settle(true);
    assert!(session.is_none());
}

#[tokio::test]
async fn cancelling_post_run_stops_without_touching_settled_run() {
    let events = Events::default();
    let agent = text_builder()
        .capability(participant("a", PostAction::Ok, &events))
        .capability(participant("b", PostAction::Cancel, &events))
        .capability(participant("c", PostAction::Fail, &events))
        .build()
        .unwrap();
    let (settled, session) = TestRunContext::bind(
        agent.definition(),
        bindings("post-run"),
        RunOverrides::default(),
        &CapabilityState::default(),
    )
    .unwrap()
    .enter()
    .await
    .unwrap()
    .exit(RunDisposition::Suspended)
    .await
    .settle(true);
    let result = session
        .unwrap()
        .invoke(
            SettledFacts {
                public_result: Some(json!({"answer": 42})),
                metadata: Some(json!("committed")),
            },
            CancellationToken::new(),
        )
        .await;
    assert!(result.cancelled);
    assert_eq!(result.issues.len(), 1);
    assert_eq!(result.issues[0].owner.as_str(), "c");
    assert!(events.get().ends_with(&["post:c".into(), "post:b".into()]));
    assert_eq!(settled.disposition(), &RunDisposition::Suspended);
}

#[test]
fn successful_migration_is_validated_before_a_binding_sees_it() {
    let events = Events::default();
    let mut owner = TestCapability::new("migrated", &events);
    owner.codec = Some(Arc::new(Codec::new(&events)));
    owner.bind = Some(Box::new(|cx| {
        assert_eq!(cx.state(), Some(&namespace("migrated", 2, "migrated")));
        Ok(CapabilityBinding::default())
    }));
    let agent = text_builder().capability(Arc::new(owner)).build().unwrap();
    let original = namespace("migrated", 1, "old");
    let previous = CapabilityState::new([original.clone()]).unwrap();
    let staged = TestRunContext::bind(
        agent.definition(),
        bindings("migrated"),
        RunOverrides::default(),
        &previous,
    )
    .unwrap();
    assert_eq!(
        staged.state().get(&original.id),
        Some(&namespace("migrated", 2, "migrated"))
    );
    assert_eq!(previous.get(&original.id), Some(&original));
    assert_eq!(
        events.get(),
        ["migrate:migrated", "validate:migrated", "bind:migrated"]
    );
}

fn shared_reference() -> BlobRef {
    BlobRef {
        locator: "private/shared".into(),
        expected_len: 4,
        integrity: BlobIntegrity::Sha256("a".repeat(64)),
    }
}

#[test]
fn envelope_requires_consistent_references_across_owners() {
    let reference = shared_reference();
    let mut a = namespace("a", 1, "");
    a.payload = BytesValue::Ref(reference.clone());
    let mut b = namespace("b", 2, "");
    b.refs.push(reference);
    let consistent = CapabilityState::new([a.clone(), b.clone()]).unwrap();
    assert_eq!(consistent.get(&a.id), Some(&a));
    assert_eq!(consistent.get(&b.id), Some(&b));

    b.refs[0].expected_len += 1;
    assert!(matches!(
        CapabilityState::new([a.clone(), b.clone()]),
        Err(owlagent_harness::capability::StateEnvelopeError::InvalidReferences),
    ));
    let encoded = serde_json::to_value([a, b]).unwrap();
    assert!(serde_json::from_value::<CapabilityState>(encoded).is_err());
}

struct MigrateReference(BlobRef);

impl StateCodec for MigrateReference {
    fn version(&self) -> u32 {
        2
    }

    fn validate(&self, _: &Namespace) -> Result<(), SafeFailure> {
        Ok(())
    }

    fn migrate(&self, original: &Namespace) -> Result<Namespace, SafeFailure> {
        let mut replacement = original.clone();
        replacement.version = 2;
        replacement.payload = BytesValue::Ref(self.0.clone());
        Ok(replacement)
    }
}

#[test]
fn migrated_references_must_match_the_complete_staged_snapshot() {
    let events = Events::default();
    let reference = shared_reference();
    let changed = BlobRef {
        integrity: BlobIntegrity::Sha256("b".repeat(64)),
        ..reference.clone()
    };
    let mut a = namespace("a", 1, "");
    a.payload = BytesValue::Ref(reference.clone());
    let mut b = namespace("b", 1, "");
    b.payload = BytesValue::Ref(reference);
    let previous = CapabilityState::new([a.clone(), b.clone()]).unwrap();
    let migrator = |id| {
        let mut owner = TestCapability::new(id, &events);
        owner.codec = Some(Arc::new(MigrateReference(changed.clone())));
        Arc::new(owner)
    };
    let bind = |agent: &owlagent_harness::Agent| {
        TestRunContext::bind(
            agent.definition(),
            bindings("ref-staging"),
            RunOverrides::default(),
            &previous,
        )
    };
    let only_a = text_builder().capability(migrator("a")).build().unwrap();
    assert_eq!(
        bind(&only_a).err().unwrap().code,
        "invalid_state_references"
    );
    assert_eq!(events.get(), Vec::<String>::new()); // No binding observes the conflicting candidate.
    assert_eq!(previous.get(&a.id), Some(&a));
    assert_eq!(previous.get(&b.id), Some(&b));

    let both = text_builder()
        .capability(migrator("a"))
        .capability(migrator("b"))
        .build()
        .unwrap();
    let staged = bind(&both).unwrap();
    for value in staged.state().namespaces() {
        assert_eq!(value.version, 2);
        assert_eq!(value.payload, BytesValue::Ref(changed.clone()));
    }
    assert_eq!(events.get(), ["bind:a", "bind:b"]);
}

#[tokio::test]
async fn a_conflicting_single_write_keeps_the_previous_namespace() {
    let events = Events::default();
    let reference = shared_reference();
    let mut inactive = namespace("inactive", 44, "");
    inactive.payload = BytesValue::Ref(reference.clone());
    let mut active = namespace("active", 2, "original");
    active.refs.push(reference);
    let mut owner = TestCapability::new("active", &events);
    owner.codec = Some(Arc::new(Codec::new(&events)));
    owner.enter = Some(Box::new(|mut cx| {
        Box::pin(async move {
            let original = cx.state().unwrap().clone();
            let mut conflict = original.clone();
            conflict.refs[0].integrity = BlobIntegrity::Sha256("b".repeat(64));
            assert_eq!(
                cx.write_state(conflict).unwrap_err().code,
                "invalid_state_references"
            );
            assert_eq!(cx.state(), Some(&original));
            let mut valid = original;
            valid.payload = BytesValue::Inline("updated".into());
            cx.write_state(valid)
        })
    }));
    let previous = CapabilityState::new([inactive.clone(), active.clone()]).unwrap();
    let agent = text_builder().capability(Arc::new(owner)).build().unwrap();
    let result = TestRunContext::bind(
        agent.definition(),
        bindings("ref-write"),
        RunOverrides::default(),
        &previous,
    )
    .unwrap()
    .enter()
    .await
    .unwrap()
    .exit(RunDisposition::Completed)
    .await;
    assert_eq!(result.outcome().state().get(&inactive.id), Some(&inactive));
    assert_eq!(previous.get(&active.id), Some(&active));
    active.payload = BytesValue::Inline("updated".into());
    assert_eq!(result.outcome().state().get(&active.id), Some(&active));
}
