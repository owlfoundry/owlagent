use std::collections::BTreeSet;

use owlagent_stream_protocol::{
    consumer::StreamConsumer,
    wire::{Event, WireWarning, decode_event, decode_run_input},
};
use serde_json::{Value, json};

#[test]
fn all_standard_events_are_official_schema_values() {
    let schema: Value =
        serde_json::from_str(include_str!("fixtures/agui-1.0/schema.json")).unwrap();
    let validator = jsonschema::draft202012::new(&schema).unwrap();
    let wire = [
        json!({"type":"RUN_STARTED","threadId":"t","runId":"r","protocolVersion":"1.0"}),
        json!({"type":"RUN_FINISHED","threadId":"t","runId":"r","outcome":{"type":"interrupt","interrupts":[{"id":"i","reason":"approval","toolCallId":"c"}]},"usage":[{"provider":"fixture","model":"test","inputTokens":0}]}),
        json!({"type":"RUN_ERROR","message":"failure","code":"failed"}),
        json!({"type":"STEP_STARTED","stepName":"sampling"}),
        json!({"type":"STEP_FINISHED","stepName":"sampling"}),
        json!({"type":"TEXT_MESSAGE_START","messageId":"m"}),
        json!({"type":"TEXT_MESSAGE_CONTENT","messageId":"m","delta":"x"}),
        json!({"type":"TEXT_MESSAGE_END","messageId":"m"}),
        json!({"type":"TEXT_MESSAGE_CHUNK","messageId":"x","role":"assistant","delta":"x"}),
        json!({"type":"TOOL_CALL_START","toolCallId":"c","toolCallName":"lookup","parentMessageId":"m"}),
        json!({"type":"TOOL_CALL_ARGS","toolCallId":"c","delta":"{}"}),
        json!({"type":"TOOL_CALL_END","toolCallId":"c"}),
        json!({"type":"TOOL_CALL_CHUNK","toolCallId":"c2","toolCallName":"lookup","delta":"{}"}),
        json!({"type":"TOOL_CALL_RESULT","toolCallId":"c","messageId":"result","role":"tool","content":[{"type":"text","text":"ok"},{"type":"image","source":{"type":"url","value":"https://example.test/image"}}]}),
        json!({"type":"REASONING_START","messageId":"s"}),
        json!({"type":"REASONING_END","messageId":"s"}),
        json!({"type":"REASONING_MESSAGE_START","messageId":"q","role":"reasoning"}),
        json!({"type":"REASONING_MESSAGE_CONTENT","messageId":"q","delta":"summary"}),
        json!({"type":"REASONING_MESSAGE_END","messageId":"q"}),
        json!({"type":"REASONING_MESSAGE_CHUNK","messageId":"q2","delta":"summary"}),
        json!({"type":"REASONING_ENCRYPTED_VALUE","subtype":"message","entityId":"q","encryptedValue":"opaque"}),
        json!({"type":"STATE_SNAPSHOT","snapshot":null}),
        json!({"type":"STATE_DELTA","delta":[{"op":"add","path":"/x","value":null,"extra":true}]}),
        json!({"type":"ACTIVITY_SNAPSHOT","messageId":"a","activityType":"test","content":{},"replace":false}),
        json!({"type":"ACTIVITY_DELTA","messageId":"a","activityType":"test","patch":[{"op":"remove","path":"/x"}]}),
        json!({"type":"MESSAGES_SNAPSHOT","messages":[{"id":"m","role":"assistant","content":"ok"}]}),
        json!({"type":"SUBAGENT_STARTED","subagentRunId":"child","name":"helper"}),
        json!({"type":"SUBAGENT_FINISHED","subagentRunId":"child","outcome":{"type":"suspended","interruptIds":["i"]}}),
        json!({"type":"SUBAGENT_ERROR","subagentRunId":"child","message":"stopped","code":"cancelled"}),
        json!({"type":"RAW","source":"native","event":null}),
        json!({"type":"CUSTOM","name":"fixture.test","value":null,"timestamp":-9_007_199_254_740_991_i64,"metadata":{"nullable":null}}),
    ];
    let events: Vec<Event> = wire
        .iter()
        .map(|value| serde_json::from_value(value.clone()).unwrap())
        .collect();
    let actual: BTreeSet<_> = events.iter().map(Event::kind).collect();
    let expected: BTreeSet<_> = schema["$defs"]["EventType"]["enum"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap())
        .collect();
    assert_eq!(actual, expected);
    assert_eq!(events.len(), expected.len());
    for (event, expected) in events.iter().zip(&wire) {
        let value = serde_json::to_value(event).unwrap();
        assert_eq!(&value, expected, "{}", event.kind());
        if let Err(error) = validator.validate(&value) {
            panic!("{}: {error}", event.kind());
        }
    }
    insta::assert_json_snapshot!(
        "representative_wire",
        [&events[0], &events[1], &events[13], &events[30]]
    );
}

#[test]
fn enforce_known_values_preserve_open_json_and_prune_unknown_unions() {
    for malformed in [
        json!({"type":"RAW"}),
        json!({"type":"CUSTOM","name":"x"}),
        json!({"type":"STATE_SNAPSHOT"}),
        json!({"type":"RUN_ERROR","message":"x","rawEvent":null}),
        json!({"type":"RUN_ERROR","message":"x","timestamp":9_007_199_254_740_992_u64}),
        json!({"type":"RUN_ERROR","message":"x","usage":[{"inputTokens":-1}]}),
        json!({"type":"RUN_FINISHED","threadId":"t","runId":"r","result":null}),
        json!({"type":"TEXT_MESSAGE_CHUNK","messageId":null}),
        json!({"type":"REASONING_MESSAGE_START","messageId":"x"}),
    ] {
        assert!(
            decode_event(malformed.clone(), |_| Ok(())).is_err(),
            "accepted {malformed}"
        );
    }
    let (event, warnings) = decode_event(json!({"type":"FUTURE"}), |_| Ok(())).unwrap();
    assert!(event.is_none());
    assert_eq!(warnings, [WireWarning::UnknownEvent("FUTURE".into())]);
    let (input, warnings) = decode_run_input(json!({"threadId":"t","runId":"r","state":null,"messages":[
        {"id":"unknown","role":"future"}, {"id":"u","role":"user","extra":false,"content":[{"type":"image","source":{"type":"future"}},{"type":"text","text":"x","metadata":{"nested":null}}]},
        {"id":"a","role":"activity","activityType":"x","content":{}}]}), |_| Ok(())).unwrap();
    assert_eq!(warnings.len(), 2);
    let projected = serde_json::to_value(input.for_run()).unwrap();
    assert_eq!(
        projected,
        json!({"threadId":"t","runId":"r","state":null,"messages":[{"id":"u","role":"user","content":[{"type":"text","text":"x","metadata":{"nested":null}}]}]})
    );
}

#[test]
fn lanes_snapshots_and_patches_are_atomic() {
    let mut stream = StreamConsumer::default();
    let read = |stream: &mut StreamConsumer, value| stream.observe(value, |_| Ok(()));
    read(
        &mut stream,
        json!({"type":"RUN_STARTED","threadId":"t","runId":"r"}),
    )
    .unwrap();
    read(
        &mut stream,
        json!({"type":"STATE_SNAPSHOT","snapshot":{"count":1}}),
    )
    .unwrap();
    let batch = read(&mut stream, json!({"type":"STATE_DELTA","delta":[{"op":"replace","path":"/count","value":2},{"op":"test","path":"/count","value":1}]})).unwrap();
    assert_eq!(batch.warnings, [WireWarning::StateNeedsSnapshot]);
    assert_eq!(stream.state(), &json!({"count":1}));
    read(
        &mut stream,
        json!({"type":"TEXT_MESSAGE_CHUNK","messageId":"a","delta":"one"}),
    )
    .unwrap();
    assert!(
        read(
            &mut stream,
            json!({"type":"TEXT_MESSAGE_CONTENT","messageId":"a","delta":"bad"})
        )
        .is_err()
    );
    assert!(
        read(
            &mut stream,
            json!({"type":"STATE_DELTA","delta":[{"op":"remove","path":"malformed"}]})
        )
        .is_err()
    );
    read(
        &mut stream,
        json!({"type":"TEXT_MESSAGE_CHUNK","metadata":{"key":null},"delta":"two"}),
    )
    .unwrap();
    assert_eq!(
        stream.messages().next().unwrap(),
        &json!({"id":"a","role":"assistant","content":"onetwo","metadata":{"key":null}})
    );
    assert!(stream.finish().is_err());
    let terminal = read(
        &mut stream,
        json!({"type":"RUN_FINISHED","threadId":"t","runId":"r"}),
    )
    .unwrap();
    assert!(matches!(
        terminal.events.as_slice(),
        [Event::TextMessageEnd { .. }, Event::RunFinished { .. }]
    ));
    let late = read(
        &mut stream,
        json!({"type":"RUN_ERROR","message":"late","usage":[{"inputTokens":1}]}),
    )
    .unwrap();
    assert!(matches!(
        late.events.as_slice(),
        [Event::RunError { usage: None, .. }]
    ));
    assert!(
        read(
            &mut stream,
            json!({"type":"RUN_ERROR","message":"duplicate"})
        )
        .is_err()
    );
}

fn consume(stream: &mut StreamConsumer, event: Value) -> bool {
    stream.observe(event, |_| Ok(())).is_ok()
}

#[test]
fn pending_calls_are_exactly_this_runs_unanswered_calls_in_opening_order() {
    let mut stream = StreamConsumer::default();
    let start = |run| json!({"type":"RUN_STARTED","threadId":"t","runId":run});
    let success = |run, ids| json!({"type":"RUN_FINISHED","threadId":"t","runId":run,"outcome":{"type":"success","pendingToolCallIds":ids}});
    let interrupt = |tool| json!({"type":"RUN_FINISHED","threadId":"t","runId":"r1","outcome":{"type":"interrupt","interrupts":[{"id":"i","reason":"approval","toolCallId":tool}]}});
    assert!(consume(&mut stream, start("r1")));
    for id in ["z", "replied", "a"] {
        assert!(consume(
            &mut stream,
            json!({"type":"TOOL_CALL_START","toolCallId":id,"toolCallName":"tool"})
        ));
        assert!(consume(
            &mut stream,
            json!({"type":"TOOL_CALL_END","toolCallId":id})
        ));
    }
    assert!(consume(
        &mut stream,
        json!({"type":"TOOL_CALL_RESULT","toolCallId":"replied","messageId":"receipt","content":"retained"})
    ));
    assert!(!consume(&mut stream, interrupt("replied")));
    for ids in [
        json!(["a"]),
        json!(["a", "z"]),
        json!(["z", "replied", "a"]),
        json!(["z", "z"]),
    ] {
        assert!(!consume(&mut stream, success("r1", ids)));
    }
    assert!(consume(&mut stream, success("r1", json!(["z", "a"]))));
    assert!(consume(&mut stream, start("r2")));
    assert!(!consume(&mut stream, success("r2", json!(["z", "a"]))));
    assert!(consume(&mut stream, success("r2", json!([]))));
    let mut with_reply = start("r3");
    with_reply["input"] = json!({"threadId":"t","runId":"r3","messages":[{"id":"application-reply","role":"tool","toolCallId":"z","content":"completed"}]});
    assert!(consume(&mut stream, with_reply));
    let mut stale_interrupt = interrupt("z");
    stale_interrupt["runId"] = json!("r3");
    assert!(!consume(&mut stream, stale_interrupt));
    assert!(consume(&mut stream, success("r3", json!([]))));
}

#[test]
fn assistant_calls_and_replies_survive_snapshot_and_stream_roundtrips() {
    let mut stream = StreamConsumer::default();
    let snapshot = |messages| json!({"type":"MESSAGES_SNAPSHOT","messages":messages});
    assert!(consume(
        &mut stream,
        json!({"type":"RUN_STARTED","threadId":"t","runId":"r"})
    ));
    let assistant = json!({"id":"parent","role":"assistant","subagentRunId":"caller","content":"hello","toolCalls":[
        {"id":"known","type":"function","function":{"name":"lookup","arguments":"{}"}}
    ]});
    let encrypted = |id| json!({"type":"REASONING_ENCRYPTED_VALUE","subtype":"tool-call","entityId":id,"encryptedValue":"opaque"});
    let reply = |id, message| json!({"type":"TOOL_CALL_RESULT","toolCallId":id,"messageId":message,"content":"done"});
    assert!(consume(&mut stream, snapshot(json!([assistant]))));
    let artifact = stream.observe(encrypted("known"), |_| Ok(())).unwrap();
    assert_eq!(artifact.warnings, []);
    let mut supervisor_reply = reply("known", "reply");
    supervisor_reply["subagentRunId"] = json!("supervisor");
    assert!(consume(&mut stream, supervisor_reply));
    assert!(consume(
        &mut stream,
        json!({"type":"TOOL_CALL_START","toolCallId":"streamed","toolCallName":"lookup","parentMessageId":"parent","subagentRunId":"caller"})
    ));
    assert!(consume(
        &mut stream,
        json!({"type":"TOOL_CALL_ARGS","toolCallId":"streamed","delta":"{\"id\":1}","metadata":{"tag":true}})
    ));
    assert!(!consume(&mut stream, snapshot(json!([]))));
    assert!(consume(
        &mut stream,
        json!({"type":"TOOL_CALL_END","toolCallId":"streamed"})
    ));
    let cut: Vec<_> = stream.messages().cloned().collect();
    assert_eq!(cut[1]["subagentRunId"], "supervisor");
    assert_eq!(cut[0]["toolCalls"][0]["encryptedValue"], "opaque");
    assert_eq!(
        cut[0]["toolCalls"][1],
        json!({"id":"streamed","type":"function","function":{"name":"lookup","arguments":"{\"id\":1}"},"metadata":{"tag":true}})
    );
    let mut reconnected = StreamConsumer::default();
    assert!(consume(
        &mut reconnected,
        json!({"type":"RUN_STARTED","threadId":"t","runId":"next"})
    ));
    let mut invalid_cut = cut.clone();
    invalid_cut
        .push(json!({"role":"tool","id":"duplicate","toolCallId":"known","content":"duplicate"}));
    assert!(!consume(&mut reconnected, snapshot(json!(invalid_cut))));
    assert_eq!(reconnected.messages().count(), 0);
    assert!(consume(&mut reconnected, snapshot(json!(cut))));
    assert!(!consume(&mut reconnected, reply("known", "second-reply")));
    assert!(consume(
        &mut reconnected,
        reply("streamed", "streamed-reply")
    ));
}

#[test]
fn suspended_children_match_their_root_interrupts_and_only_resume_in_a_new_run() {
    let mut stream = StreamConsumer::default();
    let start = |run| json!({"type":"RUN_STARTED","threadId":"t","runId":run});
    let child = json!({"type":"SUBAGENT_STARTED","subagentRunId":"child","name":"helper"});
    let suspended = json!({"type":"SUBAGENT_FINISHED","subagentRunId":"child","outcome":{"type":"suspended","interruptIds":["approval"]}});
    let completed =
        json!({"type":"SUBAGENT_FINISHED","subagentRunId":"child","outcome":{"type":"success"}});
    let interrupt = |value| json!({"type":"RUN_FINISHED","threadId":"t","runId":"r1","outcome":{"type":"interrupt","interrupts":[value]}});
    assert!(consume(&mut stream, start("r1")));
    assert!(consume(&mut stream, child.clone()));
    assert!(consume(&mut stream, suspended));
    assert!(!consume(&mut stream, child.clone()));
    for value in [
        json!({"id":"approval","reason":"approval"}),
        json!({"id":"wrong-id","reason":"approval","subagentRunId":"child"}),
        json!({"id":"approval","reason":"approval","subagentRunId":"wrong-owner"}),
    ] {
        assert!(!consume(&mut stream, interrupt(value)));
    }
    assert!(consume(
        &mut stream,
        interrupt(json!({"id":"approval","reason":"approval","subagentRunId":"child"}))
    ));
    assert!(consume(&mut stream, start("r2")));
    assert!(consume(&mut stream, child.clone()));
    assert!(consume(&mut stream, completed));
    assert!(consume(
        &mut stream,
        json!({"type":"RUN_FINISHED","threadId":"t","runId":"r2"})
    ));
    assert!(consume(&mut stream, start("r3")));
    assert!(!consume(&mut stream, child));
}

#[test]
fn snapshot_prunes_attached_tool_indexes() {
    let mut stream = StreamConsumer::default();
    assert!(consume(
        &mut stream,
        json!({"type":"RUN_STARTED","threadId":"t","runId":"r"})
    ));
    assert!(consume(
        &mut stream,
        json!({"type":"MESSAGES_SNAPSHOT","messages":[{
            "id":"assistant","role":"assistant","toolCalls":[{"id":"removed","type":"function","function":{"name":"lookup","arguments":"{}"}}]
        }]})
    ));
    assert!(consume(
        &mut stream,
        json!({"type":"MESSAGES_SNAPSHOT","messages":[]})
    ));
    assert!(!consume(
        &mut stream,
        json!({"type":"TOOL_CALL_RESULT","toolCallId":"removed","messageId":"orphan","content":"done"})
    ));
    assert_eq!(stream.messages().count(), 0);
}

#[test]
fn suspended_subagent_without_own_interrupt_requires_a_suspended_descendant() {
    let mut stream = StreamConsumer::default();
    let parent_suspended =
        json!({"type":"SUBAGENT_FINISHED","subagentRunId":"parent","outcome":{"type":"suspended"}});
    assert!(consume(
        &mut stream,
        json!({"type":"RUN_STARTED","threadId":"t","runId":"r"})
    ));
    assert!(consume(
        &mut stream,
        json!({"type":"SUBAGENT_STARTED","subagentRunId":"parent","name":"parent"})
    ));
    assert!(consume(
        &mut stream,
        json!({"type":"SUBAGENT_STARTED","subagentRunId":"child","parentSubagentRunId":"parent","name":"child"})
    ));
    assert!(consume(
        &mut stream,
        json!({"type":"SUBAGENT_FINISHED","subagentRunId":"child","outcome":{"type":"suspended"}})
    ));
    assert!(consume(&mut stream, parent_suspended));
    assert!(!consume(
        &mut stream,
        json!({"type":"RUN_FINISHED","threadId":"t","runId":"r","outcome":{"type":"success"}})
    ));
    assert!(consume(
        &mut stream,
        json!({"type":"RUN_FINISHED","threadId":"t","runId":"r","outcome":{"type":"interrupt","interrupts":[{"id":"i","reason":"approval","subagentRunId":"child"}]}})
    ));
}
