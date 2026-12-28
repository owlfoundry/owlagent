use std::collections::BTreeMap;

use owlagent_core::{CallKey, ModelAttemptId, ResponseId, RunId, ThreadId};
use owlagent_harness::{
    RunEvent,
    run::{EventHeader, MemoryDelivery, MemoryStatus, RunObservation},
};
use owlagent_stream_protocol::{
    AguiEventProcessor, AguiObserver,
    consumer::StreamConsumer,
    correlation::{CallAssociation, ScopedCall},
    display::{
        ContentAvailability, ContentRef, DisplayFold, DisplayIdentity, DisplaySnapshot,
        FIELD_CHARS, FrameCorrelation, FramePosition, InteractionPrompt, ItemChange, ItemFields,
        ItemId, ItemKind, ItemList, ItemPatch, ItemStatus, ItemValue, PendingInteraction,
        ResumeExpected,
    },
    extension::{CitationProjection, CitationText, TextCitation},
    fragment::{self, FRAGMENT_NAME},
    wire::{BaseEvent, Event, Message, Timestamp},
};
use serde_json::{Value, json};
use time::OffsetDateTime;

fn identity() -> DisplayIdentity {
    DisplayIdentity {
        thread: ThreadId::new("thread"),
        run: RunId::new("run"),
        producer_incarnation: "inc-1".into(),
        audience: "viewer".into(),
        processor_version: "redaction-1".into(),
        retention_version: "retention-1".into(),
    }
}

fn timestamp(value: i64) -> Timestamp {
    Timestamp::try_from(value).unwrap()
}

fn expected<'a>(
    identity: &'a DisplayIdentity,
    watermark: Option<u64>,
    content: &'a dyn Fn(&ContentRef) -> ContentAvailability,
) -> ResumeExpected<'a> {
    ResumeExpected {
        identity,
        watermark,
        watermark_frame: None,
        now: timestamp(100),
        content,
    }
}

fn reference(identity: &DisplayIdentity, id: &str, required: bool) -> ContentRef {
    ContentRef {
        id: id.into(),
        scope: identity.clone(),
        required,
        expires_at: Some(timestamp(200)),
        unavailable: false,
    }
}

fn event(value: Value) -> Event {
    serde_json::from_value(value).unwrap()
}

fn custom(name: &str, value: Value) -> Event {
    Event::Custom {
        header: BaseEvent::default(),
        subagent_run_id: None,
        name: name.into(),
        value,
    }
}

fn begin() -> Event {
    event(json!({"type":"RUN_STARTED","threadId":"thread","runId":"run","protocolVersion":"1.0"}))
}

fn send(fold: &mut DisplayFold, position: u64, event: Event) -> Option<ItemPatch> {
    fold.apply(
        FramePosition::Durable(position),
        event,
        &FrameCorrelation::default(),
    )
    .unwrap()
    .patch
}

#[derive(Default)]
struct Journal {
    head: u64,
    frames: Vec<(FramePosition, Event, FrameCorrelation)>,
}

impl Journal {
    fn push(&mut self, frame: Event, correlation: FrameCorrelation) {
        let position = if fragment::is_transient(&frame) {
            FramePosition::Transient
        } else {
            self.head += 1;
            FramePosition::Durable(self.head)
        };
        self.frames.push((position, frame, correlation));
    }

    fn wire(&mut self, frame: Value) {
        self.push(event(frame), FrameCorrelation::default());
    }
}

struct Filter;

impl AguiEventProcessor for Filter {
    fn delta(&self, _: &Event, delta: &str) -> Result<String, String> {
        Ok(delta.trim_start_matches("not visible ").into())
    }
}

fn source_prefix(scope: &DisplayIdentity, journal: &mut Journal) -> String {
    let response = ResponseId::new("response");
    let mut observer =
        AguiObserver::run_tree(scope.thread.clone(), scope.run.clone()).with_processor(Filter);
    let source = [
        RunObservation::RunStarted,
        RunObservation::MemoryContext {
            response: response.clone(),
            mounts: vec![MemoryDelivery {
                mount: "workspace".into(),
                status: MemoryStatus::Full,
                cursor: Some("v3".into()),
                digests: [("memo.md".into(), "digest".into())].into(),
                truncated: false,
            }],
            truncated: false,
        },
        // One source item opens a resumed part and sends its first delta: two visible frames.
        RunObservation::ModelTextDelta {
            attempt: ModelAttemptId::new("attempt"),
            response: response.clone(),
            part: 0,
            text: "not visible 🦉é".into(),
        },
        RunObservation::ModelResponse {
            response,
            accepted: true,
        },
    ];
    let mut message = None;
    for (index, observation) in source.into_iter().enumerate() {
        let sequence = index as u64 + 1;
        let batch = observer
            .observe(&RunEvent::<()>::Observation {
                header: EventHeader {
                    thread_id: scope.thread.clone(),
                    run_id: scope.run.clone(),
                    sequence,
                    occurred_at: OffsetDateTime::UNIX_EPOCH,
                },
                observation,
            })
            .unwrap();
        if sequence == 3 {
            assert_eq!(batch.durable.len(), 2);
        }
        for frame in batch.durable {
            if let Event::TextMessageStart { message_id, .. } = &frame {
                message = Some(message_id.clone());
            }
            journal.push(
                frame,
                FrameCorrelation {
                    request: Some("request".into()),
                    ..FrameCorrelation::default()
                },
            );
        }
    }
    message.unwrap()
}

fn add_calls(scope: &DisplayIdentity, journal: &mut Journal) -> (ScopedCall, ScopedCall) {
    journal.wire(json!({"type":"SUBAGENT_STARTED","subagentRunId":"child","name":"worker"}));
    let same_label = CallKey {
        response_id: ResponseId::new("same-response-label"),
        ordinal: 0,
    };
    let root = ScopedCall {
        run: scope.run.clone(),
        call: same_label.clone(),
    };
    let child = ScopedCall {
        run: RunId::new("child-source"),
        call: same_label,
    };
    for (id, call, owner) in [("root", &root, None), ("child", &child, Some("child"))] {
        let mut start = json!({"type":"TOOL_CALL_START","toolCallId":id,"toolCallName":"lookup"});
        if let Some(owner) = owner {
            start["subagentRunId"] = owner.into();
        }
        journal.push(
            event(start),
            FrameCorrelation {
                call: Some(CallAssociation {
                    thread: scope.thread.clone(),
                    source: call.clone(),
                    tool_call_id: id.into(),
                }),
                ..FrameCorrelation::default()
            },
        );
    }
    journal.wire(json!({"type":"TOOL_CALL_ARGS","toolCallId":"root","delta":"{\"a\":"}));
    journal.wire(json!({"type":"TOOL_CALL_ARGS","toolCallId":"child","subagentRunId":"child","delta":"{\"b\":"}));
    for (name, value) in [
        (
            "owlagent.harness.tool_progress",
            json!({"tool_call_id":"root","message":"transient text"}),
        ),
        (
            "owlagent.browser.human_control",
            json!({"tool_call_id":"root","phase":"waiting"}),
        ),
        ("owlagent.desktop.overlay", json!({"revision":1})),
    ] {
        journal.push(custom(name, value), FrameCorrelation::default());
    }
    let fragments = fragment::fragment(
        event(
            json!({"type":"CUSTOM","name":"view.large", "subagentRunId":"child",
        "value":{"data":"🦉".repeat(22_000)}}),
        ),
        22,
        1,
    )
    .unwrap();
    assert!(fragments.len() > 1);
    let mut fragments = fragments.into_iter();
    journal.push(fragments.next().unwrap(), FrameCorrelation::default());
    journal.wire(json!({"type":"TOOL_CALL_ARGS","toolCallId":"root","delta":"1}"}));
    for slice in fragments {
        journal.push(slice, FrameCorrelation::default());
    }
    journal.wire(
        json!({"type":"TOOL_CALL_ARGS","toolCallId":"child","subagentRunId":"child","delta":"2}"}),
    );
    journal.wire(json!({"type":"TOOL_CALL_END","toolCallId":"root"}));
    journal.wire(json!({"type":"TOOL_CALL_END","toolCallId":"child","subagentRunId":"child"}));
    journal.wire(
        json!({"type":"TOOL_CALL_RESULT","toolCallId":"child","messageId":"reply",
        "content":"delivery retained","metadata":{"owlagent.system_failure":true}}),
    );
    journal.wire(json!({"type":"SUBAGENT_FINISHED","subagentRunId":"child"}));
    (root, child)
}

fn citation(end: usize, title: &str) -> Value {
    json!({"anchor":{"target":"content","start":0,"end":end},"sources":[{"title":title,"locator":"x".repeat(2049)}]})
}

fn fixture(scope: &DisplayIdentity) -> (Journal, String, ScopedCall, ScopedCall) {
    let mut journal = Journal::default();
    let message = source_prefix(scope, &mut journal);
    journal.wire(json!({"type":"STEP_STARTED","stepName":"scoped-step"}));
    journal.wire(json!({"type":"STATE_SNAPSHOT","snapshot":{"visible":1}}));
    let (root, child) = add_calls(scope, &mut journal);
    let valid = citation(2, "first");
    journal.push(custom("owlagent.text_citations", json!({"message_id":message,"citations":[valid, valid, citation(14,"redacted offsets")]})), FrameCorrelation::default());
    journal.wire(json!({"type":"TEXT_MESSAGE_START","messageId":message}));
    journal.wire(json!({"type":"TEXT_MESSAGE_CONTENT","messageId":message,"delta":"!"}));
    journal.wire(json!({"type":"TEXT_MESSAGE_END","messageId":message,"metadata":{"marker":"🦉"}}));
    let body = CitationText {
        original: "🦉é!",
        visible: "🦉é!",
    };
    let marker = CitationText {
        original: "🦉",
        visible: "🦉",
    };
    let entries: Vec<TextCitation> = serde_json::from_value(json!([citation(3,"final"),
        {"anchor":{"target":"marker","start":0,"end":1},"sources":[{"title":"marker"}]}]))
    .unwrap();
    let projected = CitationProjection::new(message.clone(), None)
        .unwrap()
        .project(BaseEvent::default(), &body, Some(&marker), entries, true)
        .unwrap();
    journal.push(projected, FrameCorrelation::default());
    journal.wire(json!({"type":"REASONING_MESSAGE_START","messageId":"reason","role":"reasoning"}));
    journal.push(event(json!({"type":"REASONING_MESSAGE_CONTENT","messageId":"reason","delta":"a".repeat(FIELD_CHARS + 1)})), FrameCorrelation {
        content_refs: [("content".into(), reference(scope, "long-reason", true))].into(), ..FrameCorrelation::default()
    });
    journal.wire(
        json!({"type":"REASONING_MESSAGE_CONTENT","messageId":"reason","delta":"keep reference"}),
    );
    journal.wire(json!({"type":"REASONING_MESSAGE_END","messageId":"reason"}));
    journal
        .wire(json!({"type":"TOOL_CALL_START","toolCallId":"unresolved","toolCallName":"lookup"}));
    journal.wire(json!({"type":"TOOL_CALL_END","toolCallId":"unresolved"}));
    journal.wire(json!({"type":"STEP_FINISHED","stepName":"scoped-step"}));
    journal
        .wire(json!({"type":"STATE_DELTA","delta":[{"op":"replace","path":"/visible","value":2}]}));
    journal.wire(json!({"type":"RUN_FINISHED","threadId":"thread","runId":"run","outcome":{"type":"interrupt","interrupts":[{"id":"input","reason":"question","toolCallId":"root"}]}}));
    journal.wire(json!({"type":"RUN_ERROR","message":"late transport error"}));
    (journal, message, root, child)
}

fn replay(
    fold: &mut DisplayFold,
    frames: &[(FramePosition, Event, FrameCorrelation)],
    replica: &mut ItemList,
) -> Vec<(FramePosition, ItemPatch)> {
    frames
        .iter()
        .filter_map(|(position, frame, correlation)| {
            let observed = fold
                .apply(*position, frame.clone(), correlation)
                .unwrap_or_else(|err| panic!("{position:?} {}: {err}", frame.kind()));
            if *position == FramePosition::Transient {
                assert!(observed.patch.is_none());
            }
            observed.patch.map(|patch| {
                patch.apply(replica).unwrap();
                (*position, patch)
            })
        })
        .collect()
}

#[test]
#[expect(
    clippy::too_many_lines,
    reason = "one end-to-end cut and sidecar scenario"
)]
fn every_durable_cut_replays_the_same_suffix_and_patches() {
    let scope = identity();
    let (journal, message, root, child) = fixture(&scope);
    let whole = &journal.frames;
    let mut uninterrupted = DisplayFold::new(scope.clone());
    let mut replica = ItemList::default();
    let all_patches = replay(&mut uninterrupted, whole, &mut replica);
    let final_cut = uninterrupted.snapshot();
    assert_eq!(uninterrupted.items(), replica.items());
    assert_eq!(uninterrupted.state(), &json!({"visible":2}));
    assert_eq!(
        uninterrupted.call(&root).unwrap().data["args"],
        ItemValue::Inline("{\"a\":1}".into())
    );
    assert_eq!(
        uninterrupted.call(&root).unwrap().status,
        ItemStatus::Waiting
    );
    assert_eq!(
        uninterrupted.call(&child).unwrap().data["args"],
        ItemValue::Inline("{\"b\":2}".into())
    );
    assert_eq!(
        uninterrupted.call(&child).unwrap().status,
        ItemStatus::Failed
    );
    let text = uninterrupted
        .items()
        .iter()
        .find(|item| item.id.id == message)
        .unwrap();
    assert_eq!(text.data["content"], ItemValue::Inline("🦉é!".into()));
    let ItemValue::Json(memory) = &text.data["memory_sources"] else {
        panic!("memory delivery missing");
    };
    assert_eq!(memory[0]["mounts"][0]["digests"]["memo.md"], "digest");
    let ItemValue::Json(citations) = &text.data["citations"] else {
        panic!("citations missing");
    };
    assert_eq!(citations.as_array().unwrap().len(), 2);
    assert_eq!(citations[0]["sources"][0], json!({"title":"final"}));
    assert!(
        whole.iter().any(
            |(_, event, _)| matches!(event, Event::Custom { name, .. } if name == FRAGMENT_NAME)
        )
    );

    let mut live = DisplayFold::new(scope.clone());
    let mut prefix_replica = ItemList::default();
    let mut prefix = Vec::new();
    for (index, (position, delivery, _)) in whole.iter().enumerate() {
        prefix.extend(replay(
            &mut live,
            &whole[index..=index],
            &mut prefix_replica,
        ));
        let FramePosition::Durable(position) = position else {
            continue;
        };
        let json = serde_json::to_string(&live.snapshot()).unwrap();
        for forbidden in [
            "raw_history",
            "provisional",
            "owlagent.harness.tool_progress",
            "owlagent.browser.human_control",
            "owlagent.desktop.overlay",
            "not visible",
        ] {
            assert!(!json.contains(forbidden), "snapshot contains {forbidden}");
        }
        let detached = serde_json::from_str::<DisplaySnapshot>(&json).unwrap();
        let mut restored = DisplayFold::new(scope.clone());
        restored
            .resume(
                detached,
                expected(&scope, Some(*position), &|_| ContentAvailability::Available),
            )
            .unwrap_or_else(|err| panic!("cut at {position} {}: {err}", delivery.kind()));
        assert_eq!(restored.snapshot(), live.snapshot());
        assert_eq!(
            restored.tail(None, Some("request")),
            live.tail(None, Some("request"))
        );
        let mut patches = prefix.clone();
        let mut replay_replica = ItemList::default();
        for (_, patch) in &patches {
            patch.apply(&mut replay_replica).unwrap();
        }
        patches.extend(replay(
            &mut restored,
            &whole[index + 1..],
            &mut replay_replica,
        ));
        assert_eq!(patches, all_patches);
        assert_eq!(restored.snapshot(), final_cut);
        assert_eq!(replay_replica.items(), restored.items());
    }
    let sidecar = PendingInteraction {
        request: "mcp-input".into(),
        thread: scope.thread.clone(),
        run: scope.run.clone(),
        tool_call_id: "root".into(),
        server: "mcp".into(),
        expires_at: timestamp(300),
        message: "Please select an account".into(),
        prompt: InteractionPrompt::Url {
            url: "https://accounts.example/connect".into(),
            display_host: "accounts.example".into(),
        },
    };
    assert!(
        uninterrupted
            .replace_pending_interactions(vec![sidecar.clone()], timestamp(100), |_, _, _| false)
            .is_err()
    );
    uninterrupted
        .replace_pending_interactions(
            vec![sidecar.clone()],
            timestamp(100),
            |server, url, host| {
                (server, url, host)
                    == (
                        "mcp",
                        "https://accounts.example/connect",
                        "accounts.example",
                    )
            },
        )
        .unwrap();
    assert_eq!(uninterrupted.pending_interactions().entries(), &[sidecar]);
    uninterrupted
        .replace_pending_interactions(Vec::new(), timestamp(100), |_, _, _| false)
        .unwrap();
    assert_eq!(uninterrupted.pending_interactions().entries(), []);
    assert_eq!(uninterrupted.snapshot(), final_cut);
}

#[test]
#[expect(
    clippy::too_many_lines,
    reason = "one unchanged-state baseline across all rejection cases"
)]
fn bad_positions_cuts_and_patches_do_not_publish_partial_state() {
    let scope = identity();
    let mut fold = DisplayFold::new(scope.clone());
    send(&mut fold, 1, begin());
    let mut replica = ItemList::default();
    for (number, id, required) in [(2, "required", true), (3, "optional", false)] {
        let correlation = FrameCorrelation {
            content_refs: [("event".into(), reference(&scope, id, required))].into(),
            ..FrameCorrelation::default()
        };
        fold.apply(
            FramePosition::Durable(number),
            custom("view.data", json!({"body":"externalized-sensitive-text"})),
            &correlation,
        )
        .unwrap()
        .patch
        .unwrap()
        .apply(&mut replica)
        .unwrap();
    }
    let before = fold.snapshot();
    assert!(
        !serde_json::to_string(&before)
            .unwrap()
            .contains("externalized-sensitive-text")
    );
    let mut resend = DisplayFold::new(scope.clone());
    send(&mut resend, 1, begin());
    assert!(
        resend
            .apply(
                FramePosition::Durable(1),
                begin(),
                &FrameCorrelation::default()
            )
            .unwrap()
            .event
            .is_none()
    );
    for position in [2, 3, 5] {
        assert!(
            fold.apply(
                FramePosition::Durable(position),
                custom("view.conflict", Value::Null),
                &FrameCorrelation::default()
            )
            .is_err()
        );
        assert_eq!(fold.snapshot(), before);
    }
    let available = |_: &ContentRef| ContentAvailability::Available;
    for path in [
        "/continuation/version",
        "/continuation/identity/audience",
        "/continuation/identity/processor_version",
        "/continuation/identity/retention_version",
        "/continuation/identity/producer_incarnation",
        "/continuation/watermark",
        "/items/0/ordinal",
        "/items/1/id/id",
        "/continuation/content_refs/0/reference/id",
    ] {
        let mut value = serde_json::to_value(&before).unwrap();
        let changed = value.pointer_mut(path).unwrap();
        *changed = if changed.is_number() {
            99.into()
        } else {
            "2".into()
        };
        assert!(
            fold.resume(
                serde_json::from_value(value).unwrap(),
                expected(&scope, Some(3), &available)
            )
            .is_err(),
            "accepted {path}"
        );
        assert_eq!(fold.snapshot(), before);
    }
    for unavailable in [
        ContentAvailability::Invalid,
        ContentAvailability::Unavailable,
    ] {
        assert!(
            fold.resume(before.clone(), expected(&scope, Some(3), &|_| unavailable))
                .is_err()
        );
        assert_eq!(fold.snapshot(), before);
    }
    let item = &before.items[0];
    let update = |id, status, set| ItemChange::Update {
        id,
        fields: ItemFields {
            status,
            ..ItemFields::default()
        },
        set,
        unset: Vec::new(),
        append: BTreeMap::new(),
    };
    let patch = ItemPatch {
        changes: vec![
            update(item.id.clone(), Some(ItemStatus::Failed), BTreeMap::new()),
            update(
                ItemId {
                    kind: ItemKind::ToolCall,
                    id: "absent".into(),
                },
                None,
                BTreeMap::new(),
            ),
        ],
    };
    assert!(patch.apply(&mut replica).is_err());
    assert_eq!(replica.items(), before.items);
    fold.resume(
        before,
        expected(&scope, Some(3), &|ref_: &ContentRef| {
            if ref_.required {
                ContentAvailability::Available
            } else {
                ContentAvailability::Unavailable
            }
        }),
    )
    .unwrap();
    assert!(
        matches!(&fold.items()[1].data["event"], ItemValue::Reference(reference) if reference.unavailable)
    );
}

#[test]
fn child_cut_preserves_snapshot_replacement_and_waiting_tool() {
    let scope = identity();
    let mut fold = DisplayFold::new(scope.clone());
    let mut journal = Journal::default();
    journal.push(begin(), FrameCorrelation::default());
    for frame in [
        json!({"type":"SUBAGENT_STARTED","subagentRunId":"child","name":"worker"}),
        json!({"type":"TEXT_MESSAGE_START","messageId":"answer","subagentRunId":"child"}),
        json!({"type":"TEXT_MESSAGE_CONTENT","messageId":"answer","delta":"old"}),
        json!({"type":"MESSAGES_SNAPSHOT","messages":[{"id":"answer","role":"assistant","subagentRunId":"child","content":"new"}, {"id":"added","role":"assistant","content":"history"}]}),
        json!({"type":"TEXT_MESSAGE_CONTENT","messageId":"answer","delta":"!"}),
        json!({"type":"TEXT_MESSAGE_END","messageId":"answer"}),
        json!({"type":"TOOL_CALL_START","toolCallId":"question","toolCallName":"ask","subagentRunId":"child"}),
        json!({"type":"TOOL_CALL_END","toolCallId":"question"}),
    ] {
        journal.wire(frame);
    }
    let slices = fragment::fragment(event(json!({"type":"CUSTOM","name":"test.chunk","subagentRunId":"child","value":"🦉".repeat(20_000)})), 9, 1).unwrap();
    journal.push(slices[0].clone(), FrameCorrelation::default());
    let mut replica = ItemList::default();
    replay(&mut fold, &journal.frames, &mut replica);
    assert_eq!(fold.items(), replica.items());
    let suspended = event(
        json!({"type":"SUBAGENT_FINISHED","subagentRunId":"child","outcome":{"type":"suspended","interruptIds":["input"]}}),
    );
    let prior = fold.snapshot();
    assert!(
        fold.apply(
            FramePosition::Durable(journal.head + 1),
            suspended.clone(),
            &FrameCorrelation::default()
        )
        .is_err()
    );
    assert_eq!(fold.snapshot(), prior);
    for (index, slice) in slices.into_iter().skip(1).enumerate() {
        send(&mut fold, journal.head + 1 + index as u64, slice);
    }
    let next = fold.watermark().unwrap() + 1;
    send(&mut fold, next, suspended);
    let cut = fold.snapshot();
    let mut missing = cut.clone();
    missing.items.remove(0);
    for (index, item) in missing.items.iter_mut().enumerate() {
        item.ordinal = 1 + index as u64;
    }
    missing.continuation.next_ordinal -= 1;
    assert!(
        fold.resume(
            missing,
            expected(&scope, Some(next), &|_| ContentAvailability::Available)
        )
        .is_err()
    );
    assert_eq!(fold.snapshot(), cut);
    fold.resume(
        cut,
        expected(&scope, Some(next), &|_| ContentAvailability::Available),
    )
    .unwrap();
    send(
        &mut fold,
        next + 1,
        event(
            json!({"type":"RUN_FINISHED","threadId":"thread","runId":"run","outcome":{"type":"interrupt","interrupts":[{"id":"input","reason":"question","toolCallId":"question","subagentRunId":"child"}]}}),
        ),
    );
    assert_eq!(
        fold.items()[0].data["content"],
        ItemValue::Inline("new!".into())
    );
    assert_eq!(fold.items()[2].status, ItemStatus::Waiting);
}

fn assert_every_cut(scope: &DisplayIdentity, journal: &Journal) -> DisplaySnapshot {
    let mut live = DisplayFold::new(scope.clone());
    let mut replica = ItemList::default();
    let patches = replay(&mut live, &journal.frames, &mut replica);
    let final_cut = live.snapshot();
    assert_eq!(replica.items(), final_cut.items);
    for split in 0..=journal.frames.len() {
        let mut prefix = DisplayFold::new(scope.clone());
        let mut replica = ItemList::default();
        let prefix_patches = replay(&mut prefix, &journal.frames[..split], &mut replica);
        let cut = serde_json::from_value(serde_json::to_value(prefix.snapshot()).unwrap()).unwrap();
        let mut resumed = DisplayFold::new(scope.clone());
        resumed
            .resume(
                cut,
                expected(scope, prefix.watermark(), &|_| {
                    ContentAvailability::Available
                }),
            )
            .unwrap_or_else(|err| panic!("cut at {:?}: {err}", prefix.watermark()));
        assert_eq!(
            replay(&mut resumed, &journal.frames[split..], &mut replica),
            patches[prefix_patches.len()..]
        );
        assert_eq!(resumed.snapshot(), final_cut);
        assert_eq!(replica.items(), final_cut.items);
    }
    final_cut
}

#[test]
fn snapshots_coordinate_tool_arguments_parents_and_replies_at_every_cut() {
    let scope = identity();
    let mut journal = Journal::default();
    journal.push(begin(), FrameCorrelation::default());
    for frame in [
        json!({"type":"TOOL_CALL_START","toolCallId":"settled","toolCallName":"fetch"}),
        json!({"type":"TOOL_CALL_END","toolCallId":"settled"}),
        json!({"type":"TOOL_CALL_START","toolCallId":"enriched","toolCallName":"ask"}),
        json!({"type":"TOOL_CALL_END","toolCallId":"enriched"}),
        json!({"type":"MESSAGES_SNAPSHOT","messages":[
            {"id":"parent","role":"assistant","content":"", "toolCalls":[
                {"id":"introduced","type":"function","function":{"name":"fetch","arguments":"{\"id\":7}"}},
                {"id":"history","type":"function","function":{"name":"fetch","arguments":"{}"}},
                {"id":"enriched","type":"function","function":{"name":"ask","arguments":"{\"question\":true}"},"encryptedValue":"old-artifact","metadata":{"stale":true}}
            ]},
            {"id":"snapshot-reply","role":"tool","toolCallId":"settled","content":"failed","error":"offline","metadata":{"stale":true}}
        ]}),
        json!({"type":"TOOL_CALL_RESULT","toolCallId":"introduced","messageId":"event-reply","content":"done"}),
        json!({"type":"MESSAGES_SNAPSHOT","messages":[
            {"id":"parent","role":"assistant","content":"", "toolCalls":[
                {"id":"history","type":"function","function":{"name":"fetch","arguments":"{}"}},
                {"id":"enriched","type":"function","function":{"name":"ask","arguments":"{\"question\":true}"}}
            ]},
            {"id":"snapshot-reply","role":"tool","toolCallId":"settled","content":"updated"}
        ]}),
        json!({"type":"RUN_FINISHED","threadId":"thread","runId":"run","outcome":{"type":"success","pendingToolCallIds":["enriched"]}}),
    ] {
        journal.wire(frame);
    }
    let cut = assert_every_cut(&scope, &journal);
    let tool = |id| {
        cut.items
            .iter()
            .find(|item| item.id.kind == ItemKind::ToolCall && item.id.id == id)
            .unwrap()
    };
    assert_eq!(tool("settled").status, ItemStatus::Failed);
    assert_eq!(
        tool("settled").data["result"],
        ItemValue::Inline("updated".into())
    );
    assert!(!tool("settled").data.contains_key("result_error"));
    assert!(!tool("settled").data.contains_key("metadata.stale"));
    assert!(!tool("enriched").data.contains_key("encrypted_value"));
    assert!(!tool("enriched").data.contains_key("metadata.stale"));
    assert_eq!(
        tool("settled").data["result_message_id"],
        ItemValue::Inline("snapshot-reply".into())
    );
    assert_eq!(tool("introduced").status, ItemStatus::Completed);
    assert_eq!(
        tool("introduced").data["args"],
        ItemValue::Inline("{\"id\":7}".into())
    );
    assert_eq!(
        tool("introduced").data["result"],
        ItemValue::Inline("done".into())
    );
    assert_eq!(tool("enriched").ordinal, 2);
    assert_eq!(
        tool("enriched").shape.parent_message_id.as_deref(),
        Some("parent")
    );
    assert_eq!(
        tool("enriched").data["args"],
        ItemValue::Inline("{\"question\":true}".into())
    );
    assert_eq!(tool("enriched").status, ItemStatus::Waiting);
    assert_eq!(tool("history").status, ItemStatus::Interrupted);
}

#[test]
fn reopening_a_snapshot_tombstone_starts_fresh_but_keeps_a_visible_reference() {
    let scope = identity();
    let mut journal = Journal::default();
    journal.push(begin(), FrameCorrelation::default());
    for frame in [
        json!({"type":"TEXT_MESSAGE_START","messageId":"removed"}),
        json!({"type":"TEXT_MESSAGE_CONTENT","messageId":"removed","delta":"old"}),
        json!({"type":"TEXT_MESSAGE_END","messageId":"removed"}),
        json!({"type":"MESSAGES_SNAPSHOT","messages":[]}),
        json!({"type":"TEXT_MESSAGE_START","messageId":"removed"}),
        json!({"type":"TEXT_MESSAGE_CONTENT","messageId":"removed","delta":"new"}),
        json!({"type":"TEXT_MESSAGE_END","messageId":"removed"}),
    ] {
        journal.wire(frame);
    }
    let reference = reference(&scope, "held", true);
    journal.push(
        event(json!({"type":"TEXT_MESSAGE_START","messageId":"referenced"})),
        FrameCorrelation {
            content_refs: [("content".into(), reference.clone())].into(),
            ..FrameCorrelation::default()
        },
    );
    for frame in [
        json!({"type":"TEXT_MESSAGE_END","messageId":"referenced"}),
        json!({"type":"TEXT_MESSAGE_START","messageId":"referenced"}),
        json!({"type":"TEXT_MESSAGE_CONTENT","messageId":"referenced","delta":"not persisted"}),
        json!({"type":"TEXT_MESSAGE_END","messageId":"referenced"}),
    ] {
        journal.wire(frame);
    }
    let cut = assert_every_cut(&scope, &journal);
    assert_eq!(cut.items[0].ordinal, 1);
    assert!(cut.items[0].is_visible());
    assert_eq!(
        cut.items[0].data["content"],
        ItemValue::Inline("new".into())
    );
    assert_eq!(
        cut.items[1].data["content"],
        ItemValue::Reference(reference)
    );
}

#[test]
fn restored_redelivery_requires_host_evidence_for_the_exact_watermark() {
    let scope = identity();
    let available = |_: &ContentRef| ContentAvailability::Available;
    let correlation = FrameCorrelation::default();
    let watermark = event(json!({"type":"STATE_SNAPSHOT","snapshot":{"ready":true}}));
    let mut fold = DisplayFold::new(scope.clone());
    send(&mut fold, 1, begin());
    send(&mut fold, 2, watermark.clone());
    let cut = fold.snapshot();
    let trusted = ResumeExpected {
        watermark_frame: Some((&watermark, &correlation)),
        ..expected(&scope, Some(2), &available)
    };
    let mut forged = serde_json::to_value(&cut).unwrap();
    forged["continuation"]["evidence"] =
        json!(serde_json::to_string(&(begin(), &correlation)).unwrap());
    let forged: DisplaySnapshot = serde_json::from_value(forged).unwrap();
    assert!(fold.resume(forged.clone(), trusted).is_err());
    assert_eq!(fold.snapshot(), cut);
    let wrong_correlation = FrameCorrelation {
        request: Some("other".into()),
        ..correlation.clone()
    };
    assert!(
        fold.resume(
            cut.clone(),
            ResumeExpected {
                watermark_frame: Some((&watermark, &wrong_correlation)),
                ..trusted
            }
        )
        .is_err()
    );
    assert_eq!(fold.snapshot(), cut);
    fold.resume(cut.clone(), trusted).unwrap();
    let replay = fold
        .apply(FramePosition::Durable(2), watermark.clone(), &correlation)
        .unwrap();
    assert!(replay.event.is_none() && replay.patch.is_none());
    assert!(
        fold.apply(FramePosition::Durable(2), begin(), &correlation)
            .is_err()
    );
    assert!(
        fold.apply(FramePosition::Durable(1), begin(), &correlation)
            .is_err()
    );
    assert_eq!(fold.snapshot(), cut);
    for unverified in [cut, forged] {
        fold.resume(unverified.clone(), expected(&scope, Some(2), &available))
            .unwrap();
        assert!(
            fold.apply(FramePosition::Durable(2), begin(), &correlation)
                .is_err()
        );
        assert!(
            fold.apply(FramePosition::Durable(2), watermark.clone(), &correlation)
                .is_err()
        );
        assert_eq!(fold.snapshot(), unverified);
        send(
            &mut fold,
            3,
            event(json!({"type":"STATE_SNAPSHOT","snapshot":{"ready":false}})),
        );
        assert_eq!(fold.state(), &json!({"ready":false}));
    }
}

fn assert_rejects_changes(
    fold: &mut DisplayFold,
    scope: &DisplayIdentity,
    changes: &[(&str, Value)],
) {
    let cut = fold.snapshot();
    let expected = expected(scope, fold.watermark(), &|_| ContentAvailability::Available);
    for (path, replacement) in changes {
        let mut corrupt = serde_json::to_value(&cut).unwrap();
        *corrupt
            .pointer_mut(path)
            .unwrap_or_else(|| panic!("missing fixture field {path}")) = replacement.clone();
        let corrupt = serde_json::from_value(corrupt).unwrap();
        assert!(
            fold.resume(corrupt, expected).is_err(),
            "accepted corruption at {path}"
        );
        assert_eq!(fold.snapshot(), cut);
    }
}

#[test]
fn cut_rejects_inconsistent_tool_pending_reply_and_settlement_facts() {
    let scope = identity();
    let mut fold = DisplayFold::new(scope.clone());
    send(&mut fold, 1, begin());
    for (index, frame) in [
        json!({"type":"TOOL_CALL_START","toolCallId":"answered","toolCallName":"lookup"}),
        json!({"type":"TOOL_CALL_END","toolCallId":"answered"}),
        json!({"type":"TOOL_CALL_RESULT","toolCallId":"answered","messageId":"reply","content":"failure","metadata":{"owlagent.system_failure":true}}),
        json!({"type":"TOOL_CALL_START","toolCallId":"waiting","toolCallName":"ask"}),
        json!({"type":"TOOL_CALL_END","toolCallId":"waiting"}),
    ].into_iter().enumerate() {
        send(&mut fold, index as u64 + 2, event(frame));
    }
    assert_rejects_changes(
        &mut fold,
        &scope,
        &[
            ("/continuation/grammar/pending", json!([])),
            (
                "/continuation/grammar/pending",
                json!([["answered", 0], ["waiting", 1]]),
            ),
            ("/continuation/grammar/replies", json!([])),
            (
                "/continuation/grammar/replies/0/1/message",
                json!("not-the-reply"),
            ),
            ("/continuation/grammar/replies/0/1/failed", json!(false)),
            (
                "/continuation/grammar/entities/0/1/document/toolCallId",
                json!("waiting"),
            ),
            ("/items/0/status", json!("completed")),
            ("/items/0/data/result_message_id/value", json!("wrong")),
            ("/items/1/status", json!("waiting")),
            ("/items/1/status", json!("interrupted")),
        ],
    );
    let cut = fold.snapshot();
    let mut missing = cut.clone();
    missing.items.pop();
    missing.continuation.next_ordinal -= 1;
    assert!(
        fold.resume(
            missing,
            expected(&scope, Some(6), &|_| ContentAvailability::Available)
        )
        .is_err()
    );
    assert_eq!(fold.snapshot(), cut);
    send(
        &mut fold,
        7,
        event(json!({"type":"RUN_FINISHED","threadId":"thread","runId":"run"})),
    );
    assert_eq!(fold.items()[1].status, ItemStatus::Waiting);
    send(
        &mut fold,
        8,
        event(json!({"type":"RUN_ERROR","message":"late failure"})),
    );
    assert_eq!(fold.items()[1].status, ItemStatus::Waiting);
    let cut = fold.snapshot();
    fold.resume(
        cut,
        expected(&scope, Some(8), &|_| ContentAvailability::Available),
    )
    .unwrap();
    assert_rejects_changes(
        &mut fold,
        &scope,
        &[
            ("/items/1/status", json!("interrupted")),
            ("/continuation/grammar/display_finish", Value::Null),
        ],
    );
}

#[test]
fn tool_argument_and_result_cuts_preserve_only_projected_metadata() {
    let scope = identity();
    let mut fold = DisplayFold::new(scope.clone());
    send(&mut fold, 1, begin());
    send(
        &mut fold,
        2,
        event(json!({"type":"TOOL_CALL_START","toolCallId":"call","toolCallName":"fetch"})),
    );
    send(
        &mut fold,
        3,
        event(
            json!({"type":"TOOL_CALL_ARGS","toolCallId":"call","delta":"{}","metadata":{"marker":"args-secret"}}),
        ),
    );
    assert!(
        !serde_json::to_string(&fold.snapshot())
            .unwrap()
            .contains("args-secret")
    );
    send(
        &mut fold,
        4,
        event(json!({"type":"TOOL_CALL_END","toolCallId":"call"})),
    );
    let ref_ = reference(&scope, "ref", true);
    fold.apply(FramePosition::Durable(5), event(json!({
        "type":"TOOL_CALL_RESULT","toolCallId":"call","messageId":"reply","content":"failed",
        "metadata":{"owlagent.system_failure":true, "foo":"external-secret", "large":"omitted-secret".repeat(FIELD_CHARS / 10), "marker":"unprojected-secret", ("k".repeat(120)):"long-key-secret"}
    })), &FrameCorrelation {
        content_refs: [("metadata.foo".into(), ref_.clone())].into(),
        ..FrameCorrelation::default()
    }).unwrap();
    assert_eq!(
        fold.items()[0].data["metadata.foo"],
        ItemValue::Reference(ref_)
    );
    assert_eq!(fold.items()[0].data["metadata.large"], ItemValue::Omitted);
    let cut = fold.snapshot();
    let encoded = serde_json::to_string(&cut).unwrap();
    for secret in [
        "args-secret",
        "external-secret",
        "omitted-secret",
        "unprojected-secret",
        "long-key-secret",
    ] {
        assert!(!encoded.contains(secret), "{secret}");
    }
    assert_eq!(
        fold.items()[0].data["result"],
        ItemValue::Inline("failed".into())
    );
    fold.resume(
        cut,
        expected(&scope, Some(5), &|_| ContentAvailability::Available),
    )
    .unwrap();
    assert_eq!(fold.items()[0].status, ItemStatus::Failed);
}

#[test]
fn cut_checks_activity_objects_and_call_counter_before_the_suffix() {
    let scope = identity();
    let mut fold = DisplayFold::new(scope.clone());
    send(&mut fold, 1, begin());
    send(
        &mut fold,
        2,
        event(
            json!({"type":"ACTIVITY_SNAPSHOT","messageId":"activity","activityType":"build","content":{"progress":0},"metadata":{"category":"test"}}),
        ),
    );
    assert_rejects_changes(
        &mut fold,
        &scope,
        &[
            (
                "/continuation/grammar/entities/0/1/document",
                json!("not an object"),
            ),
            (
                "/continuation/grammar/entities/0/1/document/content",
                json!([]),
            ),
            (
                "/continuation/grammar/entities/0/1/document/metadata",
                json!(false),
            ),
            (
                "/continuation/grammar/entities/0/1/document/activityType",
                json!(123),
            ),
            ("/continuation/grammar/next_call", json!(usize::MAX)),
            ("/continuation/grammar/next_call", json!(3)),
        ],
    );
    let cut = fold.snapshot();
    fold.resume(
        cut,
        expected(&scope, Some(2), &|_| ContentAvailability::Available),
    )
    .unwrap();
    let observed = fold.apply(FramePosition::Durable(3), event(json!({"type":"ACTIVITY_DELTA","messageId":"activity","activityType":"build","patch":[{"op":"replace","path":"/progress","value":1}]})), &FrameCorrelation::default()).unwrap();
    assert!(observed.event.is_some());
    assert_eq!(
        serde_json::to_value(fold.snapshot()).unwrap()["continuation"]["grammar"]["entities"][0][1]
            ["document"]["content"],
        json!({"progress":1})
    );
    send(
        &mut fold,
        4,
        event(json!({"type":"TOOL_CALL_START","toolCallId":"next","toolCallName":"fetch"})),
    );
    assert_eq!(fold.items()[0].status, ItemStatus::InProgress);
}

#[test]
fn field_only_references_cannot_bind_to_multiple_snapshot_targets() {
    let scope = identity();
    let mut fold = DisplayFold::new(scope.clone());
    send(&mut fold, 1, begin());
    let before = fold.snapshot();
    let ref_ = reference(&scope, "one-message", false);
    let correlation = FrameCorrelation {
        content_refs: [("content".into(), ref_.clone())].into(),
        ..FrameCorrelation::default()
    };
    let first = json!({"id":"first","role":"assistant","content":"one"});
    let second = json!({"id":"second","role":"assistant","content":"two"});
    assert!(
        fold.apply(
            FramePosition::Durable(2),
            event(json!({"type":"MESSAGES_SNAPSHOT","messages":[&first, second]})),
            &correlation
        )
        .is_err()
    );
    assert_eq!(fold.snapshot(), before);
    fold.apply(
        FramePosition::Durable(2),
        event(json!({"type":"MESSAGES_SNAPSHOT","messages":[first]})),
        &correlation,
    )
    .unwrap();
    assert_eq!(fold.items()[0].data["content"], ItemValue::Reference(ref_));
}

#[test]
fn snapshot_only_reply_is_retained_as_a_fact_until_its_call_is_projected() {
    let scope = identity();
    let mut journal = Journal::default();
    journal.push(begin(), FrameCorrelation::default());
    journal.wire(json!({"type":"MESSAGES_SNAPSHOT","messages":[
        {"id":"prior-reply","role":"tool","toolCallId":"prior-call","content":"unprojected-history","metadata":{"owlagent.system_failure":true}}
    ]}));
    journal.wire(json!({"type":"MESSAGES_SNAPSHOT","messages":[
        {"id":"prior-parent","role":"assistant","content":"", "toolCalls":[
            {"id":"prior-call","type":"function","function":{"name":"fetch","arguments":"{}"}}
        ]}
    ]}));
    let cut = assert_every_cut(&scope, &journal);
    assert_eq!(cut.items[1].status, ItemStatus::Failed);
    assert_eq!(
        cut.items[1].data["result_message_id"],
        ItemValue::Inline("prior-reply".into())
    );
    assert_eq!(cut.items[1].data["result"], ItemValue::Omitted);
    assert!(
        !serde_json::to_string(&cut)
            .unwrap()
            .contains("unprojected-history")
    );
}

#[test]
fn classified_results_survive_reordered_and_sparse_snapshots_at_every_cut() {
    let scope = identity();
    let mut journal = Journal::default();
    journal.push(begin(), FrameCorrelation::default());
    for frame in [
        json!({"type":"TOOL_CALL_START","toolCallId":"live-call","toolCallName":"fetch"}),
        json!({"type":"TOOL_CALL_END","toolCallId":"live-call"}),
        json!({"type":"TOOL_CALL_RESULT","toolCallId":"live-call","messageId":"live-reply",
               "content":"redacted","metadata":{"owlagent.tool_outcome":"denied","replace_me":"old"}}),
        json!({"type":"MESSAGES_SNAPSHOT","messages":[
            {"id":"past-reply","role":"tool","toolCallId":"past-call","content":"unprojected-history",
                "metadata":{"owlagent.tool_outcome":"skipped"}},
            {"id":"live-reply","role":"tool","toolCallId":"live-call","content":"redacted"}
        ]}),
        json!({"type":"MESSAGES_SNAPSHOT","messages":[
            {"id":"past-parent","role":"assistant","content":"","toolCalls":[
                {"id":"past-call","type":"function","function":{"name":"fetch","arguments":"{}"}}
            ]}
        ]}),
        json!({"type":"MESSAGES_SNAPSHOT","messages":[
            {"id":"past-parent","role":"assistant","content":"","toolCalls":[
                {"id":"past-call","type":"function","function":{"name":"fetch","arguments":"{}"}}
            ]},
            {"id":"live-reply","role":"tool","toolCallId":"live-call","content":"redacted"}
        ]}),
    ] {
        journal.wire(frame);
    }
    let cut = assert_every_cut(&scope, &journal);
    for (id, outcome, status, content) in [
        (
            "live-call",
            "denied",
            ItemStatus::Failed,
            ItemValue::Inline("redacted".into()),
        ),
        (
            "past-call",
            "skipped",
            ItemStatus::Completed,
            ItemValue::Omitted,
        ),
    ] {
        let item = cut.items.iter().find(|item| item.id.id == id).unwrap();
        assert_eq!(item.status, status);
        assert_eq!(
            item.data["result_outcome"],
            ItemValue::Inline(outcome.into())
        );
        assert_eq!(item.data["result"], content);
        assert!(!item.data.contains_key("metadata.owlagent.tool_outcome"));
    }
    let mut fold = DisplayFold::new(scope.clone());
    let mut consumer = StreamConsumer::default();
    for (position, frame, correlation) in &journal.frames {
        fold.apply(*position, frame.clone(), correlation).unwrap();
        consumer
            .observe(serde_json::to_value(frame).unwrap(), |_| Ok(()))
            .unwrap();
        if let Event::MessagesSnapshot { messages, .. } = frame
            && messages
                .iter()
                .any(|message| matches!(message, Message::Tool { id, .. } if id == "live-reply"))
        {
            let reply = consumer
                .messages()
                .find(|msg| msg["id"] == "live-reply")
                .unwrap();
            assert_eq!(reply["metadata"], json!({"owlagent.tool_outcome":"denied"}));
        }
    }
    let resume = expected(&scope, Some(journal.head), &|_| {
        ContentAvailability::Available
    });
    for replacement in [None, Some(ItemValue::Inline("skipped".into()))] {
        let mut corrupted = cut.clone();
        let item = corrupted
            .items
            .iter_mut()
            .find(|item| item.id.id == "live-call")
            .unwrap();
        item.data.remove("result_outcome");
        if let Some(value) = replacement {
            item.data.insert("result_outcome".into(), value);
        }
        assert!(fold.resume(corrupted, resume).is_err());
        assert_eq!(fold.snapshot(), cut);
    }
    let conflict = event(json!({"type":"MESSAGES_SNAPSHOT","messages":[
        {"id":"live-reply","role":"tool","toolCallId":"live-call","content":"a replacement",
            "metadata":{"owlagent.tool_outcome":"skipped"}}
    ]}));
    assert!(
        fold.apply(
            FramePosition::Durable(journal.head + 1),
            conflict,
            &FrameCorrelation::default()
        )
        .is_err()
    );
    assert_eq!(fold.snapshot(), cut);
}

#[test]
fn snapshot_replacement_closes_a_standalone_transcript_but_not_an_explicit_message() {
    let scope = identity();
    let mut journal = Journal::default();
    journal.push(begin(), FrameCorrelation::default());
    journal.push(
        custom(
            "owlagent.realtime.transcript",
            json!({"message_id":"temporary","text":"partial","final":false}),
        ),
        FrameCorrelation::default(),
    );
    journal.wire(json!({"type":"TEXT_MESSAGE_START","messageId":"explicit"}));
    journal.push(
        custom(
            "owlagent.realtime.transcript",
            json!({"message_id":"explicit","text":"partial","final":false}),
        ),
        FrameCorrelation::default(),
    );
    journal.wire(json!({"type":"MESSAGES_SNAPSHOT","messages":[
        {"id":"temporary","role":"assistant","content":"complete"},
        {"id":"explicit","role":"assistant","content":"prefix"}
    ]}));
    journal.wire(json!({"type":"TEXT_MESSAGE_CONTENT","messageId":"explicit","delta":"+suffix"}));
    journal.wire(json!({"type":"TEXT_MESSAGE_END","messageId":"explicit"}));
    let cut = assert_every_cut(&scope, &journal);
    assert_eq!(cut.items[0].status, ItemStatus::Completed);
    assert_eq!(
        cut.items[0].data["content"],
        ItemValue::Inline("complete".into())
    );
    assert!(!cut.items[0].data.contains_key("transcript"));
    assert_eq!(
        cut.items[1].data["content"],
        ItemValue::Inline("prefix+suffix".into())
    );
}

#[test]
fn pruned_snapshot_call_rejects_orphan_results_live_and_after_resume() {
    let scope = identity();
    let mut journal = Journal::default();
    journal.push(begin(), FrameCorrelation::default());
    let call = json!({"id":"parent","role":"assistant","toolCalls":[
        {"id":"pruned","type":"function","function":{"name":"lookup","arguments":"old"}}
    ]});
    journal.wire(json!({"type":"MESSAGES_SNAPSHOT","messages":[&call]}));
    journal.wire(json!({"type":"MESSAGES_SNAPSHOT","messages":[]}));
    let mut live = DisplayFold::new(scope.clone());
    let mut replica = ItemList::default();
    replay(&mut live, &journal.frames, &mut replica);
    let cut = live.snapshot();
    assert_eq!(replica.items(), cut.items);
    assert!(!cut.items[1].is_visible());
    assert_eq!(cut.items[1].data["args"], ItemValue::Omitted);
    let mut resumed = DisplayFold::new(scope.clone());
    resumed
        .resume(
            cut.clone(),
            expected(&scope, Some(3), &|_| ContentAvailability::Available),
        )
        .unwrap();
    for fold in [&mut live, &mut resumed] {
        let orphan = event(
            json!({"type":"TOOL_CALL_RESULT","toolCallId":"pruned","messageId":"orphan","content":"done"}),
        );
        assert!(
            fold.apply(
                FramePosition::Durable(4),
                orphan,
                &FrameCorrelation::default()
            )
            .is_err()
        );
        assert_eq!(fold.snapshot(), cut);
    }
    // A historical reply alone does not revive the live call. Reintroducing its opener in
    // a later snapshot revives the same ordinal, with the already accepted reply fact.
    journal.wire(json!({"type":"MESSAGES_SNAPSHOT","messages":[
        {"id":"history","role":"tool","toolCallId":"pruned","content":"done"}
    ]}));
    journal.wire(json!({"type":"MESSAGES_SNAPSHOT","messages":[call]}));
    let reintroduced = assert_every_cut(&scope, &journal);
    assert!(reintroduced.items[1].is_visible());
    assert_eq!(reintroduced.items[1].ordinal, cut.items[1].ordinal);
    assert_eq!(reintroduced.items[1].status, ItemStatus::Completed);
    assert_eq!(
        reintroduced.items[1].data["result_message_id"],
        ItemValue::Inline("history".into())
    );
}

#[test]
fn standalone_snapshot_reply_prevents_a_later_live_opener() {
    let scope = identity();
    let mut fold = DisplayFold::new(scope.clone());
    send(&mut fold, 1, begin());
    send(
        &mut fold,
        2,
        event(json!({"type":"MESSAGES_SNAPSHOT","messages":[
            {"id":"prior-reply","role":"tool","toolCallId":"prior-call","content":"done"}
        ]})),
    );
    let cut = fold.snapshot();
    let opener =
        event(json!({"type":"TOOL_CALL_START","toolCallId":"prior-call","toolCallName":"lookup"}));
    assert!(
        fold.apply(
            FramePosition::Durable(3),
            opener,
            &FrameCorrelation::default()
        )
        .is_err()
    );
    assert_eq!(fold.snapshot(), cut);
    fold.resume(
        cut,
        expected(&scope, Some(2), &|_| ContentAvailability::Available),
    )
    .unwrap();
}

#[test]
fn pending_order_is_checked_against_first_explicit_openings() {
    let scope = identity();
    let mut fold = DisplayFold::new(scope.clone());
    send(&mut fold, 1, begin());
    for (offset, frame) in [
        json!({"type":"MESSAGES_SNAPSHOT","messages":[{
            "id":"parent","role":"assistant","toolCalls":[{"id":"B","type":"function","function":{"name":"lookup","arguments":"{}"}}]
        }]}),
        json!({"type":"TOOL_CALL_START","toolCallId":"A","toolCallName":"lookup"}),
        json!({"type":"TOOL_CALL_END","toolCallId":"A"}),
        json!({"type":"TOOL_CALL_START","toolCallId":"B","toolCallName":"lookup","parentMessageId":"parent"}),
        json!({"type":"TOOL_CALL_END","toolCallId":"B"}),
        json!({"type":"TOOL_CALL_START","toolCallId":"A","toolCallName":"lookup"}),
        json!({"type":"TOOL_CALL_END","toolCallId":"A"}),
        json!({"type":"TOOL_CALL_START","toolCallId":"C","toolCallName":"lookup"}),
        json!({"type":"TOOL_CALL_END","toolCallId":"C"}),
        json!({"type":"TOOL_CALL_RESULT","toolCallId":"C","messageId":"reply","content":"done"}),
    ].into_iter().enumerate() {
        send(&mut fold, offset as u64 + 2, event(frame));
    }
    let cut = fold.snapshot();
    let json = serde_json::to_value(&cut).unwrap();
    assert_eq!(
        json["continuation"]["grammar"]["pending"],
        json!([["A", 0], ["B", 1]])
    );
    // 2 remains within next_call, and is unique in pending now that C has a result.
    assert_rejects_changes(
        &mut fold,
        &scope,
        &[("/continuation/grammar/pending/0/1", json!(2))],
    );
    let watermark = fold.watermark();
    fold.resume(
        cut,
        expected(&scope, watermark, &|_| ContentAvailability::Available),
    )
    .unwrap();
    send(
        &mut fold,
        12,
        event(
            json!({"type":"RUN_FINISHED","threadId":"thread","runId":"run","outcome":{
                "type":"success","pendingToolCallIds":["A","B"]
            }}),
        ),
    );
    assert_eq!(
        fold.items()
            .iter()
            .filter(|item| item.status == ItemStatus::Waiting)
            .count(),
        2
    );
}

#[test]
fn paged_cut_reuses_sealed_items_and_restores_hundreds_of_correlated_calls() {
    use owlagent_stream_protocol::display::{DISPLAY_PAGE_ITEMS, PagedDisplaySnapshot};
    use std::sync::Arc;

    let scope = identity();
    let mut fold = DisplayFold::new(scope.clone());
    send(&mut fold, 1, begin());
    let mut position = 1;
    let response = ResponseId::new("response");
    let source = |ordinal| ScopedCall {
        run: scope.run.clone(),
        call: CallKey {
            response_id: response.clone(),
            ordinal,
        },
    };
    for i in 0..330 {
        let id = format!("tool-{i}");
        let binding = CallAssociation {
            thread: scope.thread.clone(),
            source: source(i),
            tool_call_id: id.clone(),
        };
        position += 1;
        fold.apply(
            FramePosition::Durable(position),
            event(json!({"type":"TOOL_CALL_START","toolCallId":id,"toolCallName":"lookup"})),
            &FrameCorrelation {
                call: Some(binding),
                ..FrameCorrelation::default()
            },
        )
        .unwrap();
        position += 1;
        send(
            &mut fold,
            position,
            event(json!({"type":"TOOL_CALL_END", "toolCallId":id})),
        );
        position += 1;
        let content_refs = if matches!(i, 0 | 325) {
            [(
                "result".into(),
                reference(&scope, &format!("ref-{i}"), false),
            )]
            .into()
        } else {
            BTreeMap::new()
        };
        fold.apply(FramePosition::Durable(position), event(json!({"type":"TOOL_CALL_RESULT","toolCallId":id,"messageId":format!("result-{i}"),"content":"value"})), &FrameCorrelation { content_refs, ..FrameCorrelation::default() }).unwrap();
    }
    let first = fold.export_paged_snapshot();
    assert_eq!(first.sealed_pages.len(), 330 / DISPLAY_PAGE_ITEMS);
    assert_eq!(first.sealed_pages[0].content_bindings.len(), 1);
    assert_eq!(first.tail_bindings.len(), 1);
    assert_eq!(first.continuation.content_refs, []);
    position += 1;
    send(
        &mut fold,
        position,
        custom("test.append", json!({"value":"new"})),
    );
    let next = fold.export_paged_snapshot();
    for (a, b) in first.sealed_pages.iter().zip(&next.sealed_pages) {
        assert!(Arc::ptr_eq(a, b));
    }
    let encoded = serde_json::to_vec(&next).unwrap();
    let decoded: PagedDisplaySnapshot = serde_json::from_slice(&encoded).unwrap();
    assert_eq!(decoded, next);
    assert_eq!(
        serde_json::to_vec(&decoded.clone().into_snapshot()).unwrap(),
        serde_json::to_vec(&fold.snapshot()).unwrap()
    );
    let mut restored = DisplayFold::from_paged_snapshot(
        next.clone(),
        expected(&scope, Some(position), &|_| ContentAvailability::Available),
    )
    .unwrap();
    let reexported = restored.export_paged_snapshot();
    assert!(Arc::ptr_eq(
        &next.sealed_pages[0],
        &reexported.sealed_pages[0]
    ));
    for i in 0..330 {
        assert_eq!(restored.call(&source(i)), fold.call(&source(i)));
    }
    let mut serialized_restore = DisplayFold::from_paged_snapshot(
        decoded,
        expected(&scope, Some(position), &|_| ContentAvailability::Available),
    )
    .unwrap();
    position += 1;
    let suffix = custom("test.suffix", json!("continued"));
    send(&mut fold, position, suffix.clone());
    send(&mut restored, position, suffix.clone());
    send(&mut serialized_restore, position, suffix);
    assert_eq!(restored.snapshot(), fold.snapshot());
    assert_eq!(serialized_restore.snapshot(), fold.snapshot());
}

#[test]
fn late_events_replace_only_the_affected_sealed_page_suffix() {
    use owlagent_stream_protocol::display::DISPLAY_PAGE_ITEMS;
    use std::sync::Arc;

    let scope = identity();
    let mut fold = DisplayFold::new(scope);
    let mut position = 1;
    send(&mut fold, position, begin());
    for _ in 0..DISPLAY_PAGE_ITEMS {
        position += 1;
        send(
            &mut fold,
            position,
            custom("test.prefix", json!("untouched")),
        );
    }
    for i in 0..2 * DISPLAY_PAGE_ITEMS {
        let id = format!("reason-{i}");
        for frame in [
            json!({"type":"REASONING_MESSAGE_START","messageId":id,"role":"reasoning"}),
            json!({"type":"REASONING_MESSAGE_END","messageId":id}),
        ] {
            position += 1;
            send(&mut fold, position, event(frame));
        }
    }
    let original = fold.export_paged_snapshot();
    assert_eq!(original.sealed_pages.len(), 3);
    position += 1;
    send(
        &mut fold,
        position,
        event(
            json!({"type":"REASONING_ENCRYPTED_VALUE","subtype":"message","entityId":"reason-0","encryptedValue":"opaque"}),
        ),
    );
    let encrypted = fold.export_paged_snapshot();
    assert!(Arc::ptr_eq(
        &original.sealed_pages[0],
        &encrypted.sealed_pages[0]
    ));
    assert!(!Arc::ptr_eq(
        &original.sealed_pages[1],
        &encrypted.sealed_pages[1]
    ));
    assert!(!Arc::ptr_eq(
        &original.sealed_pages[2],
        &encrypted.sealed_pages[2]
    ));
    assert_eq!(
        original.sealed_pages[2].digest_sha256,
        encrypted.sealed_pages[2].digest_sha256
    );
    assert_ne!(
        original.sealed_pages[1].digest_sha256,
        encrypted.sealed_pages[1].digest_sha256
    );
    assert!(
        !original.sealed_pages[1].items[0]
            .data
            .contains_key("encrypted_value")
    );
    assert_eq!(
        encrypted.sealed_pages[1].items[0].data["encrypted_value"],
        ItemValue::Inline("opaque".into())
    );
    assert_eq!(encrypted.clone().into_snapshot(), fold.snapshot());

    position += 1;
    send(
        &mut fold,
        position,
        event(
            json!({"type":"MESSAGES_SNAPSHOT","messages":[{"role":"reasoning","id":"reason-0","content":"replacement"}]}),
        ),
    );
    let replaced = fold.export_paged_snapshot();
    assert!(Arc::ptr_eq(
        &original.sealed_pages[0],
        &replaced.sealed_pages[0]
    ));
    assert!(!Arc::ptr_eq(
        &encrypted.sealed_pages[1],
        &replaced.sealed_pages[1]
    ));
    assert!(
        !replaced.sealed_pages[1].items[0]
            .data
            .contains_key("encrypted_value")
    );
    assert_eq!(replaced.into_snapshot(), fold.snapshot());
}

#[test]
fn args_end_is_not_a_reply_and_step_finish_releases_the_text_tail() {
    use owlagent_stream_protocol::display::DISPLAY_PAGE_ITEMS;

    let mut fold = DisplayFold::new(identity());
    let mut position = 1;
    send(&mut fold, position, begin());
    for frame in [
        json!({"type":"STEP_STARTED","stepName":"step"}),
        json!({"type":"STEP_STARTED","stepName":"overlapping"}),
        json!({"type":"TEXT_MESSAGE_START","messageId":"text"}),
        json!({"type":"TEXT_MESSAGE_END","messageId":"text"}),
        json!({"type":"TOOL_CALL_START","toolCallId":"pending","toolCallName":"lookup"}),
        json!({"type":"TOOL_CALL_END","toolCallId":"pending"}),
    ] {
        position += 1;
        send(&mut fold, position, event(frame));
    }
    for _ in 2..DISPLAY_PAGE_ITEMS {
        position += 1;
        send(&mut fold, position, custom("test.padding", json!(null)));
    }
    assert_eq!(fold.export_paged_snapshot().sealed_pages.len(), 0);
    position += 1;
    send(
        &mut fold,
        position,
        event(json!({"type":"STEP_FINISHED","stepName":"step"})),
    );
    assert!(fold.tail(None, None).is_some());
    position += 1;
    send(
        &mut fold,
        position,
        event(json!({"type":"STEP_FINISHED","stepName":"overlapping"})),
    );
    assert!(fold.tail(None, None).is_none());
    assert_eq!(fold.export_paged_snapshot().sealed_pages.len(), 0);
    position += 1;
    send(
        &mut fold,
        position,
        event(
            json!({"type":"TOOL_CALL_RESULT","toolCallId":"pending","messageId":"reply","content":"done"}),
        ),
    );
    assert_eq!(fold.export_paged_snapshot().sealed_pages.len(), 1);
}

#[test]
fn paged_restore_rejects_corruption_and_recomputes_optional_content() {
    use std::{fmt::Write as _, sync::Arc};

    use owlagent_stream_protocol::display::{DISPLAY_PAGE_ITEMS, PagedDisplaySnapshot};
    use sha2::{Digest, Sha256};

    let scope = identity();
    let mut fold = DisplayFold::new(scope.clone());
    send(&mut fold, 1, begin());
    fold.apply(
        FramePosition::Durable(2),
        custom("test.referenced", json!("externalized")),
        &FrameCorrelation {
            content_refs: [("event".into(), reference(&scope, "optional", false))].into(),
            ..FrameCorrelation::default()
        },
    )
    .unwrap();
    let watermark = DISPLAY_PAGE_ITEMS as u64 + 1;
    for position in 3..=watermark {
        send(
            &mut fold,
            position,
            custom("test.padding", json!(51.248_178_375_505_404_f64)),
        );
    }
    let cut = fold.export_paged_snapshot();
    let cut: PagedDisplaySnapshot =
        serde_json::from_slice(&serde_json::to_vec(&cut).unwrap()).unwrap();
    let mut corrupt = cut.clone();
    Arc::make_mut(&mut corrupt.sealed_pages[0]).items[0].position += 1;
    let available = expected(&scope, Some(watermark), &|_| ContentAvailability::Available);
    cut.sealed_pages[0].verify().unwrap();
    assert!(corrupt.sealed_pages[0].verify().is_err());
    let flat = cut.clone().into_snapshot();
    let restored = DisplayFold::from_snapshot(flat.clone(), available).unwrap();
    assert_eq!(restored.snapshot(), flat);
    let mut stale = flat;
    stale.continuation.watermark = None;
    assert!(DisplayFold::from_snapshot(stale, available).is_err());
    assert!(DisplayFold::from_paged_snapshot(corrupt, available).is_err());
    let mut misplaced = cut.clone();
    let page = Arc::make_mut(&mut misplaced.sealed_pages[0]);
    misplaced.tail_bindings = std::mem::take(&mut page.content_bindings);
    let bytes = serde_json::to_vec(&(
        page.page_index,
        page.first_ordinal,
        page.last_ordinal,
        &page.items,
        &page.content_bindings,
    ))
    .unwrap();
    page.digest_sha256.clear();
    for byte in Sha256::digest(bytes) {
        write!(&mut page.digest_sha256, "{byte:02x}").unwrap();
    }
    assert_eq!(
        misplaced.clone().into_snapshot(),
        cut.clone().into_snapshot()
    );
    assert!(DisplayFold::from_paged_snapshot(misplaced, available).is_err());
    let mut restored = DisplayFold::from_paged_snapshot(
        cut.clone(),
        expected(&scope, Some(watermark), &|_| {
            ContentAvailability::Unavailable
        }),
    )
    .unwrap();
    let unavailable = restored.export_paged_snapshot();
    assert_ne!(
        cut.sealed_pages[0].digest_sha256,
        unavailable.sealed_pages[0].digest_sha256
    );
    assert!(
        unavailable.sealed_pages[0].content_bindings[0]
            .reference
            .unavailable
    );
    assert_eq!(unavailable.into_snapshot(), restored.snapshot());
}
