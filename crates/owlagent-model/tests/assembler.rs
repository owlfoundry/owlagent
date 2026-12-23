mod common;

use bytes::Bytes;
use owlagent_core::{
    BytesValue, CallArguments, Content, MediaSource, MediaTiming, PartRange, ResponseId,
    ResponsePart,
};
use owlagent_model::{
    CancellationToken, FinishReason, Model, ModelStreamEvent, PartDelta, PartKind, PartValue,
    ProviderEvent, ReplayBytes, StreamAssembler, StreamDisposition,
    testing::{ScriptedModel, Step, Turn, fixture_profile},
};
use pretty_assertions::assert_eq;
use serde_json::{Value, json};

use common::{Admission, request};

fn assembler() -> StreamAssembler {
    StreamAssembler::new(ResponseId::new("response"), fixture_profile().route.origin)
}
fn start(id: u32, kind: PartKind) -> ProviderEvent {
    ProviderEvent::PartStart { id, kind }
}
fn delta(id: u32, delta: PartDelta) -> ProviderEvent {
    ProviderEvent::PartDelta { id, delta }
}
fn end(id: u32, value: Option<PartValue>) -> ProviderEvent {
    ProviderEvent::PartEnd { id, value }
}
fn finish() -> ProviderEvent {
    ProviderEvent::Finished {
        reason: FinishReason::Stop,
        safe_detail: None,
    }
}
fn function() -> PartKind {
    PartKind::FunctionCall {
        name: "lookup".into(),
        provider_call_id: None,
    }
}
fn native_call() -> PartKind {
    PartKind::NativeCall {
        kind: "search".into(),
        provider_call_id: "n-1".into(),
    }
}
fn native_result(call: u32) -> PartKind {
    PartKind::NativeResult {
        call,
        provider_call_id: "n-1".into(),
    }
}

#[test]
fn reverse_closes_preserve_emission_order_and_exact_argument_states() {
    let mut assembler = assembler();
    let events = [
        start(18, PartKind::Text),
        start(12, function()),
        start(50, native_call()),
        start(
            5,
            PartKind::OutputCall {
                name: "emit".into(),
                provider_call_id: Some("wire".into()),
            },
        ),
        start(9, function()),
        start(7, function()),
        start(99, native_result(50)),
        delta(18, PartDelta::Text("t".into())),
        delta(5, PartDelta::Arguments("nu".into())),
        delta(5, PartDelta::Arguments("ll".into())),
        end(99, Some(PartValue::Json(json!({"result": 1})))),
        end(7, Some(PartValue::Arguments("{broken".into()))),
        end(9, Some(PartValue::Arguments(String::new()))),
        end(5, None),
        end(50, Some(PartValue::Json(json!({})))),
        end(12, None),
        end(18, None),
        finish(),
    ];
    for event in events {
        assembler.push(&event).unwrap();
    }
    let parts = assembler.complete_parts().unwrap();
    let [
        ResponsePart::Content(Content::Text(text)),
        ResponsePart::ToolCall(a),
        ResponsePart::NativeToolCall(native),
        ResponsePart::OutputCall(b),
        ResponsePart::ToolCall(c),
        ResponsePart::ToolCall(d),
        ResponsePart::NativeToolResult(result),
    ] = parts.as_slice()
    else {
        panic!("unexpected normalized order");
    };
    assert_eq!(text, "t");
    assert_eq!(
        [
            a.key.ordinal,
            native.key.ordinal,
            b.key.ordinal,
            c.key.ordinal,
            d.key.ordinal
        ],
        [0, 1, 2, 3, 4]
    );
    assert_eq!(result.call_key, native.key);
    assert_eq!(a.arguments, None);
    assert_eq!(b.arguments, Some(CallArguments::Json(Value::Null)));
    assert_eq!(c.arguments, Some(CallArguments::InvalidRaw(String::new())));
    assert_eq!(
        d.arguments,
        Some(CallArguments::InvalidRaw("{broken".into()))
    );
    assert_eq!(
        assembler.push(&finish()).unwrap_err().code,
        "event_after_terminal"
    );
}

fn replay(bytes: &'static [u8]) -> ReplayBytes {
    ReplayBytes::new(Bytes::from_static(bytes))
}
fn image(bytes: &'static [u8]) -> Content {
    Content::Image {
        media_type: "image/png".into(),
        source: MediaSource::Bytes(BytesValue::Inline(Bytes::from_static(bytes))),
        detail: None,
    }
}

#[test]
#[expect(clippy::too_many_lines, reason = "exhaustive fixture table")]
fn atomic_and_delta_parts_are_identical_for_the_full_vocabulary() {
    let mut atomic = assembler();
    let mut incremental = assembler();
    let timing = Some(MediaTiming {
        start_ms: 9,
        end_ms: 90,
    });
    let range = PartRange { start: 0, end: 2 };
    let cases = [
        (
            PartKind::Text,
            PartValue::Text("hello".into()),
            vec![PartDelta::Text("he".into()), PartDelta::Text("llo".into())],
        ),
        (
            PartKind::Structured {
                role: "output".into(),
            },
            PartValue::Json(json!({"a": 2})),
            vec![
                PartDelta::Json("{\"a\":".into()),
                PartDelta::Json("2}".into()),
            ],
        ),
        (
            PartKind::Media,
            PartValue::Content(image(b"abc")),
            vec![
                PartDelta::Media(image(b"a")),
                PartDelta::Media(image(b"bc")),
            ],
        ),
        (
            PartKind::Speech { timing },
            PartValue::Text("speech".into()),
            vec![PartDelta::Text("speech".into())],
        ),
        (
            PartKind::PrivateReasoning,
            PartValue::Private(replay(b"private-secret")),
            vec![
                PartDelta::Private(replay(b"private-")),
                PartDelta::Private(replay(b"secret")),
            ],
        ),
        (
            PartKind::ThoughtSignature {
                associated_parts: range,
            },
            PartValue::Private(replay(b"sig")),
            vec![PartDelta::Private(replay(b"sig"))],
        ),
        (
            PartKind::OpaqueReplayArtifact {
                kind: "opaque".into(),
                associated_parts: range,
            },
            PartValue::Private(replay(b"opaque")),
            vec![PartDelta::Private(replay(b"opaque"))],
        ),
        (
            PartKind::PublicEncryptedReasoning {
                disclosure_designation: "authorized".into(),
                item: None,
            },
            PartValue::Text("encrypted".into()),
            vec![PartDelta::Text("encrypted".into())],
        ),
        (
            PartKind::ReasoningSummary {
                provenance: "provider".into(),
                item: None,
                summary_index: None,
            },
            PartValue::Text("summary".into()),
            vec![PartDelta::Text("summary".into())],
        ),
        (
            function(),
            PartValue::Arguments("{\"a\":2}".into()),
            vec![
                PartDelta::Arguments("{\"a\":".into()),
                PartDelta::Arguments("2}".into()),
            ],
        ),
        (
            PartKind::OutputCall {
                name: "out".into(),
                provider_call_id: None,
            },
            PartValue::Arguments("[]".into()),
            vec![PartDelta::Arguments("[]".into())],
        ),
        (
            native_call(),
            PartValue::Json(json!({})),
            vec![PartDelta::Json("{}".into())],
        ),
        (
            native_result(11),
            PartValue::Json(json!([1, 2])),
            vec![PartDelta::Json("[1,".into()), PartDelta::Json("2]".into())],
        ),
    ];
    for (index, (kind, final_value, deltas)) in cases.into_iter().enumerate() {
        let id = u32::try_from(index).unwrap();
        let event = start(id, kind);
        atomic.push(&event).unwrap();
        incremental.push(&event).unwrap();
        for fragment in deltas {
            incremental.push(&delta(id, fragment)).unwrap();
        }
        atomic.push(&end(id, Some(final_value))).unwrap();
        incremental.push(&end(id, None)).unwrap();
    }
    atomic.push(&finish()).unwrap();
    incremental.push(&finish()).unwrap();
    assert_eq!(
        atomic.complete_parts().unwrap(),
        incremental.complete_parts().unwrap()
    );
    assert!(
        !format!(
            "{incremental:?} {:?}",
            incremental.complete_parts().unwrap()
        )
        .contains("private-secret")
    );
}

#[test]
fn invalid_transitions_and_attachments_fail_with_safe_codes() {
    let mut fold = assembler();
    assert_eq!(
        fold.push(&end(0, None)).unwrap_err().code,
        "unknown_part_id"
    );
    fold.push(&start(1, function())).unwrap();
    assert_eq!(
        fold.push(&start(1, function())).unwrap_err().code,
        "duplicate_part_id"
    );
    assert_eq!(
        fold.push(&delta(1, PartDelta::Text("wrong".into())))
            .unwrap_err()
            .code,
        "mismatched_part_delta"
    );
    fold.push(&delta(1, PartDelta::Arguments("null".into())))
        .unwrap();
    assert_eq!(
        fold.push(&end(1, Some(PartValue::Arguments("[]".into()))))
            .unwrap_err()
            .code,
        "conflicting_part_final"
    );
    assert_eq!(fold.push(&finish()).unwrap_err().code, "unclosed_parts");
    fold.push(&end(1, Some(PartValue::Arguments("null".into()))))
        .unwrap();
    assert_eq!(fold.push(&end(1, None)).unwrap_err().code, "closed_part");
    assert_eq!(
        fold.push(&start(2, native_result(1))).unwrap_err().code,
        "invalid_native_result"
    );
    fold.push(&start(3, native_call())).unwrap();
    fold.push(&end(3, Some(PartValue::Json(json!({})))))
        .unwrap();
    assert_eq!(
        fold.push(&finish()).unwrap_err().code,
        "dangling_native_call"
    );
    fold.push(&start(4, native_result(3))).unwrap();
    fold.push(&end(4, Some(PartValue::Json(json!({})))))
        .unwrap();
    fold.push(&start(
        5,
        PartKind::ThoughtSignature {
            associated_parts: PartRange { start: 1, end: 10 },
        },
    ))
    .unwrap();
    fold.push(&end(5, Some(PartValue::Private(replay(b"bad-range")))))
        .unwrap();
    assert_eq!(
        fold.push(&finish()).unwrap_err().code,
        "invalid_attachment_range"
    );
    assert_eq!(
        FinishReason::OutputLimit.with_context_limit(true),
        FinishReason::ContextExhausted
    );
}

#[tokio::test]
async fn eof_and_post_exposure_failures_are_terminal_once() {
    use futures_util::StreamExt;
    let model = ScriptedModel::new([
        Turn::from(vec![Step::Truncate]),
        Turn::Stream {
            steps: vec![],
            eof_is_success: true,
        },
        Turn::Stream {
            steps: vec![Step::Emit(start(0, PartKind::Text))],
            eof_is_success: true,
        },
        Turn::from(vec![
            Step::Emit(start(3, PartKind::PrivateReasoning)),
            Step::Emit(delta(3, PartDelta::Private(replay(b"secret")))),
            Step::Truncate,
        ]),
    ]);
    let admission = Admission::default();
    for (i, expected) in [Some("missing_terminal_frame"), None, Some("unclosed_parts")]
        .into_iter()
        .enumerate()
    {
        let mut exposed = model
            .stream(
                request(model.profile(), u32::try_from(i).unwrap()),
                &admission,
                CancellationToken::new(),
            )
            .await
            .unwrap();
        while let Some(event) = exposed.next().await {
            match event {
                ModelStreamEvent::Interrupted(failure) => {
                    assert_eq!(Some(failure.code.as_str()), expected);
                }
                ModelStreamEvent::Finished { .. } => assert!(expected.is_none()),
                _ => (),
            }
        }
        assert!(exposed.next().await.is_none());
        assert!(exposed.outcome().is_some());
    }
    let mut private = model
        .stream(
            request(model.profile(), 3),
            &admission,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    private.next().await.unwrap();
    let Some(ModelStreamEvent::PartDelta {
        delta: PartDelta::Private(bytes),
        ..
    }) = private.next().await
    else {
        panic!("expected redacted event");
    };
    assert_ne!(bytes, replay(b"secret"));
    assert!(matches!(
        private.collect().await.disposition,
        StreamDisposition::Interrupted { .. }
    ));
}

#[test]
fn interrupted_prefix_excludes_unaccepted_calls_and_retains_native_effect_evidence() {
    let mut fold = assembler();
    for event in [
        start(0, PartKind::Text),
        delta(0, PartDelta::Text("prefix".into())),
        start(1, function()),
        end(1, None),
        start(2, native_call()),
        end(2, Some(PartValue::Json(json!({})))),
        start(3, native_result(2)),
        end(3, Some(PartValue::Json(json!({})))),
        start(
            4,
            PartKind::ThoughtSignature {
                associated_parts: PartRange { start: 0, end: 1 },
            },
        ),
        end(
            4,
            Some(PartValue::Private(replay(b"signature-of-unclosed-text"))),
        ),
        ProviderEvent::Interrupted(common::failure("cancelled")),
    ] {
        fold.push(&event).unwrap();
    }
    // The exposed native pair stays in effect evidence because removing ordinal 0 leaves a gap.
    assert_eq!(
        fold.interrupted_parts(),
        [ResponsePart::Content(Content::Text("prefix".into()))]
    );
    assert_eq!(fold.native_effects().len(), 1);
    assert_eq!(fold.native_effects()[0].key.ordinal, 1);
    assert!(fold.native_effects()[0].result_observed);
}

#[test]
fn interrupted_prefix_removes_private_group_when_associated_local_call_is_excluded() {
    let mut fold = assembler();
    for event in [
        start(0, PartKind::PrivateReasoning),
        end(0, Some(PartValue::Private(replay(b"private")))),
        start(1, function()),
        end(1, None),
        start(
            2,
            PartKind::ThoughtSignature {
                associated_parts: PartRange { start: 0, end: 2 },
            },
        ),
        end(2, Some(PartValue::Private(replay(b"signature")))),
        start(3, PartKind::Text),
        end(3, Some(PartValue::Text("independent text".into()))),
        start(4, native_call()),
        end(4, Some(PartValue::Json(json!({})))),
        start(5, native_result(4)),
        end(5, Some(PartValue::Json(json!({})))),
        ProviderEvent::Interrupted(common::failure("cancelled")),
    ] {
        fold.push(&event).unwrap();
    }
    assert_eq!(
        fold.interrupted_parts(),
        [ResponsePart::Content(Content::Text(
            "independent text".into()
        ))]
    );
    let evidence = fold.native_effects();
    assert_eq!(evidence.len(), 1);
    assert_eq!(evidence[0].key.ordinal, 1);
    assert!(evidence[0].result_observed);
}

#[test]
fn conflicting_close_retains_buffer_and_consuming_completion_moves_the_parts() {
    let mut fold = assembler();
    fold.push(&start(1, PartKind::Text)).unwrap();
    fold.push(&delta(
        1,
        PartDelta::Text("a long streamed value".repeat(200)),
    ))
    .unwrap();
    let before = fold.export_state();
    assert!(
        fold.push(&end(1, Some(PartValue::Text("conflict".into()))))
            .is_err()
    );
    assert_eq!(fold.export_state(), before);
    fold.push(&end(1, None)).unwrap();
    fold.push(&finish()).unwrap();
    let copied = fold.complete_parts().unwrap();
    assert_eq!(fold.into_complete_parts().unwrap(), copied);
}
