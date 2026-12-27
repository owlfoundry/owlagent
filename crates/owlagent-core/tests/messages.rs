use std::collections::BTreeSet;

use bytes::Bytes;
use owlagent_core::*;
use pretty_assertions::assert_eq;
use serde_json::{Value, json};

fn scope(lineage: &str) -> HistoryScope {
    HistoryScope {
        thread_id: ThreadId::new("thread-ä"),
        lineage_id: LineageId::new(lineage),
    }
}

fn key(response: &str, ordinal: u32) -> CallKey {
    CallKey {
        response_id: ResponseId::new(response),
        ordinal,
    }
}

fn input(source: &str, id: &str) -> RequestPart {
    RequestPart::UserInput {
        input: InputKey {
            source: InputSource::new(source),
            input_id: InputId::new(id),
        },
        content: vec![Content::Text("question".into())],
        annotations: Annotations::new(),
    }
}

fn request(parts: Vec<RequestPart>) -> ModelRequest {
    ModelRequest {
        parts,
        annotations: Annotations::new(),
    }
}

fn response(id: &str, parts: Vec<ResponsePart>) -> ModelResponse {
    ModelResponse {
        id: ResponseId::new(id),
        provider_response_id: Some("provider-reused-response".into()),
        status: ResponseStatus::Accepted,
        parts,
        annotations: Annotations::new(),
    }
}

fn function(response: &str, ordinal: u32) -> ResponsePart {
    ResponsePart::ToolCall(ToolCallPart {
        key: key(response, ordinal),
        provider_call_id: Some("provider-reused-call".into()),
        tool_name: "read".into(),
        arguments: None,
        annotations: Annotations::new(),
    })
}

fn answer(response: &str, ordinal: u32) -> ResponsePart {
    ResponsePart::OutputCall(OutputCallPart {
        key: key(response, ordinal),
        provider_call_id: None,
        output_name: "answer".into(),
        arguments: Some(CallArguments::Json(json!({"answer": 42}))),
        annotations: Annotations::new(),
    })
}

fn returned(response: &str, ordinal: u32, disposition: CallDisposition) -> ToolReturnPart {
    ToolReturnPart {
        call: key(response, ordinal),
        disposition,
        content: vec![Content::Text("[system] quoted by tool".into())],
        annotations: Annotations::new(),
    }
}

fn reply(response: &str, ordinal: u32) -> RequestPart {
    RequestPart::ToolReturn(returned(response, ordinal, CallDisposition::Returned))
}

fn settle(response: &str, ordinal: u32, settlement: OutputSettlement) -> RequestPart {
    RequestPart::ToolReturn(returned(
        response,
        ordinal,
        CallDisposition::Output(settlement),
    ))
}

fn correction(response: Option<&str>, ordinal: u32) -> RequestPart {
    RequestPart::RetryPrompt {
        call: response.map(|id| key(id, ordinal)),
        source: RetryPromptSource::Validator,
        content: vec![Content::Text("try again".into())],
        annotations: Annotations::new(),
    }
}

fn origin(account: &str) -> ProviderOrigin {
    ProviderOrigin {
        adapter: "test".into(),
        api_family: "responses".into(),
        endpoint_or_deployment: "deployment".into(),
        account: Some(account.into()),
        model: Some("same-name".into()),
        session: None,
    }
}

fn history(messages: Vec<Message>) -> CanonicalHistory {
    CanonicalHistory {
        scope: scope("lineage"),
        messages,
    }
}

fn validate(history: &CanonicalHistory) -> Result<HistoryFrontier, HistoryError> {
    validate_history(&history.scope, history, &BTreeSet::new(), None)
}

#[test]
fn reasoning_text_kind_is_explicit_on_the_wire() {
    assert_eq!(ReasoningTextKind::default(), ReasoningTextKind::Summary);
    for (kind, label) in [
        (ReasoningTextKind::Summary, "summary"),
        (ReasoningTextKind::Raw, "raw"),
    ] {
        let part = ResponsePart::Reasoning {
            kind,
            text: "reasoning text".into(),
            provenance: "adapter".into(),
            annotations: Annotations::new(),
        };
        let wire = json!({"reasoning": {
            "kind": label, "text": "reasoning text", "provenance": "adapter"
        }});
        assert_eq!(serde_json::to_value(&part).unwrap(), wire);
        assert_eq!(serde_json::from_value::<ResponsePart>(wire).unwrap(), part);
    }
    assert!(
        serde_json::from_value::<ResponsePart>(json!({"reasoning_summary": {
            "text": "reasoning text", "provenance": "adapter"
        }}))
        .is_err()
    );
    assert!(
        serde_json::from_value::<ResponsePart>(json!({"reasoning": {
            "text": "reasoning text", "provenance": "adapter"
        }}))
        .is_err()
    );
}

#[test]
fn object_content_keeps_metadata_outside_the_storage_identity() {
    let reference = ObjectRef {
        catalog_id: "catalog".into(),
        object_id: "obj_image".into(),
    };
    let key = json!({"catalog_id": "catalog", "object_id": "obj_image"});
    assert_eq!(serde_json::to_value(&reference).unwrap(), key);
    for (media_type, display_name) in [
        (None, None),
        (Some("image/png".into()), Some("image.png".into())),
    ] {
        let content = Content::Object {
            reference: reference.clone(),
            media_type,
            display_name,
        };
        let wire = if matches!(
            &content,
            Content::Object {
                media_type: Some(_),
                ..
            }
        ) {
            json!({"object": {"reference": key, "media_type": "image/png", "display_name": "image.png"}})
        } else {
            json!({"object": {"reference": key}})
        };
        assert_eq!(serde_json::to_value(&content).unwrap(), wire);
        assert_eq!(serde_json::from_value::<Content>(wire).unwrap(), content);
    }
}

#[test]
fn toolset_instruction_source_round_trips_as_distinct_provenance() {
    let source = InstructionSource::Toolset("files".into());
    let wire = json!({"toolset": "files"});
    assert_eq!(serde_json::to_value(&source).unwrap(), wire);
    assert_eq!(
        serde_json::from_value::<InstructionSource>(wire).unwrap(),
        source
    );
    let instructions = |source| {
        history(vec![Message::Request(request(vec![
            RequestPart::Instructions {
                source,
                scope: "global".into(),
                content: vec![Content::Text("toolset instructions".into())],
                annotations: Annotations::new(),
            },
        ]))])
    };
    assert!(validate(&instructions(source)).is_ok());
    assert!(matches!(
        validate(&instructions(InstructionSource::Toolset(String::new()))),
        Err(HistoryError::InvalidProvenance)
    ));
}

#[test]
fn opaque_ids_preserve_empty_unicode_and_leading_zeroes() {
    for value in ["", "  ä\u{301}  ", "thread-ä", "run-01", "197"] {
        let id = RunId::new(value);
        assert_eq!(id.as_str(), value);
        assert_eq!(serde_json::to_value(&id).unwrap(), json!(value));
        assert_eq!(serde_json::from_value::<RunId>(json!(value)).unwrap(), id);
    }
    assert_ne!(RunId::new("run-01"), RunId::new("run-1"));
    assert_ne!(RunId::new("é"), RunId::new("e\u{301}"));
    assert_eq!(
        ModelCallId::new("🌕".repeat(128)).unwrap().as_str().len(),
        512
    );
    assert!(ModelCallId::new("🌕".repeat(129)).is_err());
    assert!(serde_json::from_value::<ModelCallId>(json!("🌕".repeat(128))).is_ok());
    assert!(serde_json::from_value::<ModelCallId>(json!("🌕".repeat(129))).is_err());
}

#[test]
fn opaque_types_preserve_separate_domains_and_call_paths() {
    let first = TargetOccurrence {
        call: key("same", 0),
        path: vec![OccurrenceId::new("map-01")],
    };
    let mut second = first.clone();
    second.path[0] = OccurrenceId::new("map-1");
    assert_ne!(first, second);
    let value = serde_json::to_value(&first).unwrap();
    assert_eq!(
        serde_json::from_value::<TargetOccurrence>(value).unwrap(),
        first
    );
    assert!(
        serde_json::from_value::<CallKey>(
            json!({"response_id":"same", "ordinal": 0, "thread_id":"foreign"})
        )
        .is_err()
    );
}

#[test]
fn binary_round_trip_keeps_media_order_and_strict_blob_object_shapes() {
    let blob = BlobRef {
        locator: "private bytes".into(),
        expected_len: 2,
        integrity: BlobIntegrity::Sha256("digest".into()),
    };
    let object = ObjectRef {
        catalog_id: "private catalog".into(),
        object_id: "obj_1".into(),
    };
    let blob_json = serde_json::to_value(&blob).unwrap();
    let object_json = serde_json::to_value(&object).unwrap();
    assert!(serde_json::from_value::<ObjectRef>(blob_json).is_err());
    assert!(serde_json::from_value::<BlobRef>(object_json).is_err());
    let inline = BytesValue::Inline(Bytes::from_static(&[0xff, 0]));
    let image = |bytes| Content::Image {
        media_type: "image/png".into(),
        source: MediaSource::Bytes(bytes),
        detail: None,
    };
    let mut contents = vec![
        Content::Text("before".into()),
        image(inline.clone()),
        Content::Text("after".into()),
    ];
    assert_eq!(
        serde_json::from_str::<Vec<Content>>(&serde_json::to_string(&contents).unwrap()).unwrap(),
        contents
    );
    contents[1] = image(BytesValue::Ref(blob.clone()));
    assert_eq!(
        serde_json::from_value::<Vec<Content>>(serde_json::to_value(&contents).unwrap()).unwrap(),
        contents
    );
    assert_ne!(inline, BytesValue::Ref(blob));
    let wire = serde_json::to_string(&inline).unwrap();
    assert_eq!(wire, r#"{"inline":"/wA="}"#);
    assert_eq!(serde_json::from_str::<BytesValue>(&wire).unwrap(), inline);
    assert_eq!(
        serde_json::to_value(BytesValue::Inline(Bytes::new())).unwrap(),
        json!({"inline":""})
    );
    for invalid in ["/wA", "-wA=", "/wB=", "/wA==", "/wA=\n", "===="] {
        assert!(
            serde_json::from_value::<BytesValue>(json!({"inline":invalid})).is_err(),
            "{invalid}"
        );
    }
    let debug = format!(
        "{:?}",
        BytesValue::Inline(Bytes::from_static(b"hidden bytes"))
    );
    assert_eq!(debug, "Inline { len: 12 }");
}

#[test]
fn argument_wire_forms_preserve_absent_null_empty_and_invalid() {
    let values = [
        None,
        Some(CallArguments::Json(Value::Null)),
        Some(CallArguments::Json(json!(""))),
        Some(CallArguments::Json(json!({}))),
        Some(CallArguments::InvalidRaw(String::new())),
        Some(CallArguments::InvalidRaw("{unclosed".into())),
    ];
    let wires = values
        .iter()
        .map(|arguments| serde_json::to_string(arguments).unwrap())
        .collect::<BTreeSet<_>>();
    assert_eq!(wires.len(), values.len());
    for arguments in values {
        let wire = serde_json::to_string(&arguments).unwrap();
        assert_eq!(
            serde_json::from_str::<Option<CallArguments>>(&wire).unwrap(),
            arguments
        );
    }
    let precise = r#"{"json":9007199254740993}"#;
    assert_eq!(
        serde_json::to_string(&serde_json::from_str::<CallArguments>(precise).unwrap()).unwrap(),
        precise
    );
}

#[test]
fn request_direction_annotation_and_strict_required_parts() {
    let mut req = request(vec![reply("r", 0), input("chat", "01")]);
    req.annotations
        .insert("future_metadata".into(), json!({"label": "advisory"}));
    let message = Message::Request(req);
    let wire = serde_json::to_value(&message).unwrap();
    let mut snapshot = wire.clone();
    snapshot["request"]["parts"][0]["tool_return"]["call"]["response_id"] = json!("[response]");
    snapshot["request"]["parts"][1]["user_input"]["input"]["input_id"] = json!("[input]");
    insta::assert_snapshot!(
        "tool_return_direction",
        serde_json::to_string_pretty(&snapshot).unwrap()
    );
    assert_eq!(
        serde_json::from_value::<Message>(wire.clone()).unwrap(),
        message
    );
    let mut bad = wire;
    bad["request"]["required"] = json!(true);
    assert!(serde_json::from_value::<Message>(bad).is_err());
    assert!(
        serde_json::from_value::<RequestPart>(
            json!({"retry_prompt":{"source":"validator","content":[],"required":true}})
        )
        .is_err()
    );
    assert!(serde_json::from_value::<Message>(json!({"future_required":{"parts":[]}})).is_err());
    assert!(serde_json::from_value::<EffectDisposition>(json!("forgotten_future_effect")).is_err());
    assert!(
        serde_json::from_value::<EffectDisposition>(
            json!({"terminal":{"outcome":"cancelled","rollback":true}})
        )
        .is_err()
    );
    assert_eq!(
        serde_json::to_value(RetryHint::DependencyChange).unwrap(),
        "dependency_change"
    );
}

#[test]
fn restricted_artifacts_keep_origin_and_have_redacted_debug() {
    let original = origin("first account");
    let other = origin("second account");
    assert!(!original.is_compatible_with(&other));
    assert!(original.is_compatible_with(&original));
    let private = BytesValue::Ref(BlobRef {
        locator: "private-locator".into(),
        expected_len: 3,
        integrity: BlobIntegrity::Sha256("private-integrity".into()),
    });
    let range = PartRange { start: 0, end: 1 };
    let parts = vec![
        ResponsePart::PrivateReasoning(PrivateReasoningPart {
            origin: original.clone(),
            payload: private.clone(),
            annotations: Annotations::new(),
        }),
        ResponsePart::ThoughtSignature(ThoughtSignaturePart {
            origin: original.clone(),
            associated_parts: range,
            signature: private.clone(),
            annotations: Annotations::new(),
        }),
        ResponsePart::OpaqueReplayArtifact(OpaqueReplayArtifact {
            origin: original.clone(),
            kind: "private-kind".into(),
            associated_parts: range,
            payload: private,
            annotations: Annotations::new(),
        }),
        ResponsePart::PublicEncryptedReasoning(PublicEncryptedReasoning {
            origin: original,
            disclosure_designation: "adapter public".into(),
            encrypted_value: "unchanged exact ciphertext==".into(),
            annotations: Annotations::new(),
        }),
        ResponsePart::Content(Content::Text("answer".into())),
    ];
    let debug = format!("{parts:?}");
    for marker in ["private-locator", "private-integrity", "private-kind"] {
        assert!(!debug.contains(marker));
    }
    let wire = serde_json::to_value(&parts).unwrap();
    assert_eq!(
        wire[3]["public_encrypted_reasoning"]["encrypted_value"],
        "unchanged exact ciphertext=="
    );
    assert!(wire[2].get("public_encrypted_reasoning").is_none());
    assert_eq!(
        serde_json::from_value::<Vec<ResponsePart>>(wire).unwrap(),
        parts
    );
    assert_eq!(
        validate(&history(vec![Message::Response(response(
            "r",
            parts.clone()
        ))])),
        Ok(HistoryFrontier::Complete)
    );
    let mut parts = parts;
    let ResponsePart::ThoughtSignature(signature) = &mut parts[1] else {
        unreachable!()
    };
    let valid_origin = std::mem::replace(&mut signature.origin, other);
    assert_eq!(
        validate(&history(vec![Message::Response(response(
            "r",
            parts.clone()
        ))])),
        Err(HistoryError::InvalidAttachment)
    );
    let ResponsePart::ThoughtSignature(signature) = &mut parts[1] else {
        unreachable!()
    };
    signature.origin = valid_origin;
    signature.associated_parts.end = 100;
    assert_eq!(
        validate(&history(vec![Message::Response(response("r", parts))])),
        Err(HistoryError::InvalidAttachment)
    );
}

#[test]
fn ordinals_count_native_calls_but_never_native_results_or_text() {
    let native = NativeToolCallPart {
        key: key("r", 1),
        origin: origin("account"),
        provider_call_id: "native-id".into(),
        kind: "provider_tool".into(),
        payload: json!({"call":true}),
        annotations: Annotations::new(),
    };
    let result = NativeToolResultPart {
        call_key: native.key.clone(),
        origin: native.origin.clone(),
        provider_call_id: native.provider_call_id.clone(),
        payload: json!("native result"),
        annotations: Annotations::new(),
    };
    let r = response(
        "r",
        vec![
            ResponsePart::Content(Content::Text("before".into())),
            function("r", 0),
            ResponsePart::NativeToolCall(native.clone()),
            ResponsePart::NativeToolResult(result.clone()),
            function("r", 2),
            ResponsePart::Content(Content::Text("after".into())),
            answer("r", 3),
        ],
    );
    let scope = scope("lineage");
    let batch = CallBatch::from_response(scope.clone(), &r).unwrap();
    assert_eq!(
        batch
            .slots()
            .iter()
            .map(|slot| slot.key.ordinal)
            .collect::<Vec<_>>(),
        vec![0, 2, 3]
    );
    let req = request(vec![
        reply("r", 0),
        reply("r", 2),
        settle("r", 3, OutputSettlement::Selected),
    ]);
    assert_eq!(validate_batch_for_request(&scope, &batch, &req), Ok(()));
    assert_eq!(
        validate(&history(vec![Message::Response(r), Message::Request(req)])),
        Ok(HistoryFrontier::Complete)
    );
    let mut bad_result = result.clone();
    bad_result.origin = origin("foreign");
    for parts in [
        vec![
            function("r", 0),
            ResponsePart::NativeToolCall(native.clone()),
        ],
        vec![
            function("r", 0),
            ResponsePart::NativeToolResult(result),
            ResponsePart::NativeToolCall(native.clone()),
        ],
        vec![
            function("r", 0),
            ResponsePart::NativeToolCall(native),
            ResponsePart::NativeToolResult(bad_result),
        ],
    ] {
        assert_eq!(
            CallBatch::from_response(scope.clone(), &response("r", parts)),
            Err(HistoryError::InvalidNativeGroup)
        );
    }
}

#[test]
fn batch_requires_order_kind_scope_and_one_settlement_for_each_slot() {
    let expected = scope("lineage");
    let batch = CallBatch::from_response(
        expected.clone(),
        &response("r", vec![function("r", 0), answer("r", 1)]),
    )
    .unwrap();
    let ok = vec![
        reply("r", 0),
        settle("r", 1, OutputSettlement::Selected),
        input("steering", "1"),
    ];
    assert_eq!(
        validate_batch_for_request(&scope("fork"), &batch, &request(ok.clone())),
        Err(HistoryError::ScopeMismatch)
    );
    assert_eq!(
        validate_batch_for_request(&expected, &batch, &request(ok)),
        Ok(())
    );
    for (parts, error) in [
        (
            vec![settle("r", 1, OutputSettlement::Selected), reply("r", 0)],
            HistoryError::ReplyOutOfOrder,
        ),
        (
            vec![reply("r", 0), reply("r", 1)],
            HistoryError::WrongReplyKind,
        ),
        (
            vec![reply("r", 0), reply("r", 0)],
            HistoryError::DuplicateReply,
        ),
        (
            vec![reply("r", 0), correction(None, 0)],
            HistoryError::MissingReply,
        ),
        (
            vec![
                reply("r", 0),
                input("steering", "1"),
                settle("r", 1, OutputSettlement::Selected),
            ],
            HistoryError::ReplyOutOfOrder,
        ),
        (vec![reply("old", 0)], HistoryError::ForeignCall),
    ] {
        assert_eq!(
            validate_batch_for_request(&expected, &batch, &request(parts)),
            Err(error)
        );
    }
}

#[test]
fn output_correction_closes_first_candidate_and_function_correction_suppresses_all() {
    let expected = scope("lineage");
    let batch = CallBatch::from_response(
        expected.clone(),
        &response("r", vec![answer("r", 0), function("r", 1), answer("r", 2)]),
    )
    .unwrap();
    for (parts, expected_result) in [
        (
            vec![
                correction(Some("r"), 0),
                reply("r", 1),
                settle("r", 2, OutputSettlement::Unused),
            ],
            Ok(()),
        ),
        (
            vec![
                settle("r", 0, OutputSettlement::Suppressed),
                correction(Some("r"), 1),
                settle("r", 2, OutputSettlement::Suppressed),
            ],
            Ok(()),
        ),
        (
            vec![
                settle("r", 0, OutputSettlement::Selected),
                correction(Some("r"), 1),
                settle("r", 2, OutputSettlement::Unused),
            ],
            Err(HistoryError::InvalidOutputSettlement),
        ),
        (
            vec![
                settle("r", 0, OutputSettlement::Unused),
                reply("r", 1),
                settle("r", 2, OutputSettlement::Selected),
            ],
            Err(HistoryError::InvalidOutputSettlement),
        ),
        (
            vec![
                settle("r", 0, OutputSettlement::Selected),
                reply("r", 1),
                settle("r", 2, OutputSettlement::Selected),
            ],
            Err(HistoryError::InvalidOutputSettlement),
        ),
    ] {
        assert_eq!(
            validate_batch_for_request(&expected, &batch, &request(parts)),
            expected_result
        );
    }
}

#[test]
fn pending_approval_preserves_completed_siblings_and_steering_order() {
    let r = response(
        "r",
        vec![function("r", 0), function("r", 1), answer("r", 2)],
    );
    let pending_history = history(vec![Message::Response(r)]);
    assert_eq!(
        validate(&pending_history),
        Err(HistoryError::MissingEvidence)
    );
    let completed = returned("r", 0, CallDisposition::Returned);
    let evidence = FrontierEvidence::PendingBatch {
        scope: pending_history.scope.clone(),
        response_id: ResponseId::new("r"),
        batch_id: BatchId::new("batch"),
        completed_replies: vec![CallReply::Return(completed.clone())],
        pending_slots: vec![
            PendingSlot {
                key: key("r", 1),
                kind: PendingSlotKind::Approval {
                    request_id: "review-01".into(),
                },
            },
            PendingSlot {
                key: key("r", 2),
                kind: PendingSlotKind::AwaitingOutput,
            },
        ],
    };
    let frontier = validate_history(
        &pending_history.scope,
        &pending_history,
        &BTreeSet::new(),
        Some(&evidence),
    )
    .unwrap();
    let HistoryFrontier::PendingBatch { batch, .. } = frontier else {
        panic!("expected pending batch")
    };
    let mut altered = completed.clone();
    altered.disposition = CallDisposition::Denied {
        reason: "changed".into(),
    };
    assert_eq!(
        validate_batch_for_request(
            batch.scope(),
            &batch,
            &request(vec![
                RequestPart::ToolReturn(altered),
                reply("r", 1),
                settle("r", 2, OutputSettlement::Selected)
            ])
        ),
        Err(HistoryError::ConflictingSettlement)
    );
    assert_eq!(
        validate_batch_for_request(
            batch.scope(),
            &batch,
            &request(vec![
                RequestPart::ToolReturn(completed),
                correction(Some("r"), 1),
                settle("r", 2, OutputSettlement::Suppressed),
                input("steering", "1")
            ])
        ),
        Ok(())
    );
    let FrontierEvidence::PendingBatch {
        scope: _,
        response_id,
        batch_id,
        completed_replies,
        pending_slots,
    } = evidence
    else {
        unreachable!()
    };
    let foreign = FrontierEvidence::PendingBatch {
        scope: scope("fork"),
        response_id,
        batch_id,
        completed_replies,
        pending_slots,
    };
    assert_eq!(
        validate_history(
            &pending_history.scope,
            &pending_history,
            &BTreeSet::new(),
            Some(&foreign)
        ),
        Err(HistoryError::ScopeMismatch)
    );
}

#[test]
fn interrupted_prefix_accepts_text_but_rejects_unaccepted_local_calls() {
    let mut prefix = response(
        "r",
        vec![ResponsePart::Content(Content::Text(
            "finished fragment".into(),
        ))],
    );
    prefix.status = ResponseStatus::InterruptedPrefix;
    assert_eq!(
        validate(&history(vec![Message::Response(prefix.clone())])),
        Ok(HistoryFrontier::InterruptedPrefix(ResponseId::new("r")))
    );
    assert_eq!(
        CallBatch::from_response(scope("lineage"), &prefix),
        Err(HistoryError::InvalidPrefix)
    );
    assert_eq!(
        validate(&history(vec![
            Message::Response(prefix.clone()),
            Message::Request(request(vec![input("chat", "again")]))
        ])),
        Ok(HistoryFrontier::Complete)
    );
    assert_eq!(
        validate(&history(vec![
            Message::Response(prefix.clone()),
            Message::Request(request(vec![reply("r", 0)]))
        ])),
        Err(HistoryError::OrphanReply)
    );
    for local in [function("r", 0), answer("r", 0)] {
        let mut malformed = prefix.clone();
        malformed.parts.push(local);
        assert_eq!(
            validate(&history(vec![Message::Response(malformed.clone())])),
            Err(HistoryError::InvalidPrefix)
        );
        assert_eq!(
            validate(&history(vec![
                Message::Response(malformed),
                Message::Request(request(vec![input("chat", "again")]))
            ])),
            Err(HistoryError::InvalidPrefix)
        );
    }
    prefix.parts.clear();
    assert_eq!(
        validate(&history(vec![Message::Response(prefix)])),
        Err(HistoryError::InvalidPrefix)
    );
}

#[test]
fn interrupted_frontier_preserves_unanswered_effect_and_operation_evidence() {
    let h = history(vec![Message::Response(response(
        "r",
        vec![function("r", 0), function("r", 1)],
    ))]);
    let uncertain = CallReply::Return(returned(
        "r",
        0,
        CallDisposition::Interrupted {
            effect: EffectDisposition::UnknownEffect,
            operations: vec![OperationId::new("original operation")],
        },
    ));
    let unanswered = UnansweredCall {
        key: key("r", 1),
        effect: Some(EffectDisposition::Dispatched),
        operations: vec![OperationId::new("unanswered operation")],
    };
    let evidence = FrontierEvidence::Interrupted {
        scope: h.scope.clone(),
        response_id: ResponseId::new("r"),
        completed_replies: vec![uncertain.clone()],
        unanswered: vec![unanswered.clone()],
    };
    let wire = serde_json::to_value(&evidence).unwrap();
    assert_eq!(
        serde_json::from_value::<FrontierEvidence>(wire).unwrap(),
        evidence
    );
    let result = validate_history(&h.scope, &h, &BTreeSet::new(), Some(&evidence)).unwrap();
    let HistoryFrontier::Interrupted {
        batch,
        unanswered: actual,
    } = result
    else {
        panic!("expected interrupted batch")
    };
    assert_eq!(batch.completed_replies(), &[uncertain]);
    assert_eq!(actual, vec![unanswered]);
}

#[test]
fn provider_suspension_carries_bound_generation_and_ledger_identity() {
    let h = history(vec![Message::Request(request(vec![input("chat", "1")]))]);
    let suspension = |continuation_token_or_ref| FrontierEvidence::ProviderSuspended {
        scope: h.scope.clone(),
        call_id: ModelCallId::new("admitted").unwrap(),
        origin: origin("provider account"),
        continuation_token_or_ref,
        usage_id: UsageId::new("existing usage"),
    };
    let evidence = suspension(BytesValue::Inline(Bytes::from_static(
        b"private continuation",
    )));
    assert_eq!(
        validate_history(&h.scope, &h, &BTreeSet::new(), Some(&evidence)),
        Ok(HistoryFrontier::ProviderSuspended(evidence.clone()))
    );
    assert!(!format!("{evidence:?}").contains("private continuation"));
    let blob = |expected_len| {
        BytesValue::Ref(BlobRef {
            locator: "private replay token".into(),
            expected_len,
            integrity: BlobIntegrity::Sha256("digest".into()),
        })
    };
    let retained = suspension(blob(1));
    assert_eq!(
        validate_history(&h.scope, &h, &BTreeSet::new(), Some(&retained)),
        Ok(HistoryFrontier::ProviderSuspended(retained.clone()))
    );
    for empty in [BytesValue::Inline(Bytes::new()), blob(0)] {
        assert_eq!(
            validate_history(&h.scope, &h, &BTreeSet::new(), Some(&suspension(empty))),
            Err(HistoryError::EvidenceMismatch)
        );
    }
    assert!(serde_json::from_value::<FrontierEvidence>(json!({"provider_suspended":{"scope": h.scope,"call_id":"admitted","origin":origin("provider account"), "continuation_token_or_ref":{"inline":"dG9rZW4="}}})).is_err());
}

#[test]
fn repeated_provider_ids_do_not_replace_canonical_ids_or_open_closed_slots() {
    let prior = Message::Response(response("first", vec![function("first", 0)]));
    let settled = Message::Request(request(vec![reply("first", 0)]));
    let new = Message::Response(response("second", vec![function("second", 0)]));
    assert_eq!(
        validate(&history(vec![
            prior.clone(),
            settled.clone(),
            new.clone(),
            Message::Request(request(vec![reply("second", 0)]))
        ])),
        Ok(HistoryFrontier::Complete)
    );
    assert_eq!(
        validate(&history(vec![
            prior.clone(),
            settled.clone(),
            new.clone(),
            settled.clone()
        ])),
        Err(HistoryError::ForeignCall)
    );
    assert_eq!(
        validate(&history(vec![prior.clone(), new])),
        Err(HistoryError::OutstandingBatch)
    );
    let consistent = history(vec![prior, settled.clone()]);
    let mut compacted = consistent.clone();
    compacted.messages.remove(0);
    assert_eq!(validate(&compacted), Err(HistoryError::OrphanReply));
    assert_eq!(validate(&consistent), Ok(HistoryFrontier::Complete));
    let mut closed = consistent;
    closed.messages.push(settled);
    assert_eq!(validate(&closed), Err(HistoryError::OrphanReply));
}

#[test]
fn no_call_responses_and_prefixes_reserve_ids_and_inputs_are_source_scoped() {
    let no_calls = response(
        "r",
        vec![ResponsePart::Content(Content::Text("text".into()))],
    );
    let mut prefix = no_calls.clone();
    prefix.status = ResponseStatus::InterruptedPrefix;
    let h = history(vec![
        Message::Response(no_calls),
        Message::Response(prefix.clone()),
    ]);
    assert_eq!(validate(&h), Err(HistoryError::DuplicateResponse));
    let h = history(vec![Message::Response(prefix)]);
    assert_eq!(
        validate_history(&h.scope, &h, &BTreeSet::from([ResponseId::new("r")]), None),
        Err(HistoryError::RetiredResponse)
    );
    let h = history(vec![Message::Request(request(vec![
        input("chat", "same"),
        input("steering", "same"),
    ]))]);
    assert_eq!(validate(&h), Ok(HistoryFrontier::Complete));
    let mut duplicate = h;
    duplicate
        .messages
        .push(Message::Request(request(vec![input("chat", "same")])));
    assert_eq!(validate(&duplicate), Err(HistoryError::DuplicateInput));
}

#[test]
fn unresolved_dispatch_suppresses_output_without_equating_retained_or_terminal_effects() {
    let expected = scope("lineage");
    let batch = CallBatch::from_response(
        expected.clone(),
        &response("r", vec![function("r", 0), answer("r", 1)]),
    )
    .unwrap();
    let failure = |effect| {
        CallDisposition::Failed(SafeFailure {
            kind: ErrorKind::ToolOrExecution,
            code: "effect_evidence".into(),
            message: "tool returned failure evidence".into(),
            correlation: Some(FailureCorrelation::Operation(OperationId::new("original"))),
            retry_hint: None,
            effect: Some(effect),
        })
    };
    let interrupted = |effect| CallDisposition::Interrupted {
        effect,
        operations: vec![OperationId::new("original")],
    };
    let check = |disposition, settlement| {
        validate_batch_for_request(
            &expected,
            &batch,
            &request(vec![
                RequestPart::ToolReturn(returned("r", 0, disposition)),
                settle("r", 1, settlement),
            ]),
        )
    };
    for effect in [
        EffectDisposition::Dispatched,
        EffectDisposition::UnknownEffect,
    ] {
        for disposition in [interrupted(effect), failure(effect)] {
            assert_eq!(
                check(disposition.clone(), OutputSettlement::Selected),
                Err(HistoryError::InvalidOutputSettlement)
            );
            assert_eq!(check(disposition, OutputSettlement::Suppressed), Ok(()));
        }
    }
    for disposition in [
        CallDisposition::Retained {
            execution_id: ExecutionId::new("original owner"),
        },
        failure(EffectDisposition::Terminal {
            outcome: TerminalEffectOutcome::Failed,
        }),
    ] {
        assert_eq!(check(disposition, OutputSettlement::Selected), Ok(()));
    }
}

#[test]
fn interrupted_prefix_keeps_a_complete_native_group_but_rejects_a_broken_group() {
    let origin = origin("account");
    let call_key = key("r", 0);
    let native = NativeToolCallPart {
        key: call_key.clone(),
        origin: origin.clone(),
        provider_call_id: "native".into(),
        kind: "provider_tool".into(),
        payload: Value::Null,
        annotations: Annotations::new(),
    };
    let result = NativeToolResultPart {
        call_key,
        origin,
        provider_call_id: "native".into(),
        payload: Value::Null,
        annotations: Annotations::new(),
    };
    let mut prefix = response(
        "r",
        vec![
            ResponsePart::NativeToolCall(native),
            ResponsePart::NativeToolResult(result),
        ],
    );
    prefix.status = ResponseStatus::InterruptedPrefix;
    assert_eq!(
        validate(&history(vec![Message::Response(prefix.clone())])),
        Ok(HistoryFrontier::InterruptedPrefix(ResponseId::new("r")))
    );
    prefix.parts.pop();
    assert_eq!(
        validate(&history(vec![Message::Response(prefix)])),
        Err(HistoryError::InvalidNativeGroup)
    );
}

#[test]
fn pending_batch_requires_typed_ordered_slots_and_distinct_deferred_requests() {
    use PendingSlotKind::{Approval, AwaitingOutput, ExternalResult};
    let pending = |kind0, kind1, kind2| {
        vec![
            PendingSlot {
                key: key("r", 0),
                kind: kind0,
            },
            PendingSlot {
                key: key("r", 1),
                kind: kind1,
            },
            PendingSlot {
                key: key("r", 2),
                kind: kind2,
            },
        ]
    };
    let validate_pending = |h: &CanonicalHistory, pending_slots| {
        let evidence = FrontierEvidence::PendingBatch {
            scope: h.scope.clone(),
            response_id: ResponseId::new("r"),
            batch_id: BatchId::new("batch"),
            completed_replies: vec![],
            pending_slots,
        };
        let restored: FrontierEvidence =
            serde_json::from_value(serde_json::to_value(&evidence).unwrap()).unwrap();
        validate_history(&h.scope, h, &BTreeSet::new(), Some(&restored))
    };
    let h = history(vec![Message::Response(response(
        "r",
        vec![function("r", 0), function("r", 1), answer("r", 2)],
    ))]);
    let approval = |id: &str| Approval {
        request_id: id.into(),
    };
    let external = |id: &str| ExternalResult {
        request_id: id.into(),
    };
    let valid = pending(approval("a"), external("b"), AwaitingOutput);
    let HistoryFrontier::PendingBatch { pending_slots, .. } =
        validate_pending(&h, valid.clone()).unwrap()
    else {
        panic!("expected pending batch")
    };
    assert_eq!(pending_slots, valid);
    for malformed in [
        pending(AwaitingOutput, external("b"), AwaitingOutput),
        pending(approval("a"), external("b"), approval("c")),
        pending(approval(""), external("b"), AwaitingOutput),
        pending(approval("a"), external("a"), AwaitingOutput),
        {
            let mut reordered = valid;
            reordered.swap(0, 1);
            reordered
        },
    ] {
        assert_eq!(
            validate_pending(&h, malformed),
            Err(HistoryError::EvidenceMismatch)
        );
    }
    let output_only = history(vec![Message::Response(response("r", vec![answer("r", 0)]))]);
    assert_eq!(
        validate_pending(
            &output_only,
            vec![PendingSlot {
                key: key("r", 0),
                kind: AwaitingOutput
            }]
        ),
        Err(HistoryError::EvidenceMismatch)
    );
}
