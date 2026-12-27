use std::num::NonZeroU64;

use bytes::{BufMut as _, Bytes};
use owlagent_envd_client::{
    EgressDestinations, EgressSecret, EgressUpdateParams,
    eipd::{self, Frame, FrameError, Kind, ResetStatus, Selectors, TransferError, TransferState},
    esf1,
    inventory::{
        self, Admission, Capabilities, CapabilityError, Direction, METHODS, ReplayClass, Scope,
        TransferAction,
    },
    protocol::{
        self, Effect, EncodedBytes, ErrorKind, Limits, ProtocolError, Request, RequestId, Response,
        RoutedResponse, Session, SessionId,
    },
};
use pretty_assertions::assert_eq;
use serde_json::{Value, json};

const LIMITS: Limits = Limits {
    request: 4096,
    response: 4096,
    frame: 131_072,
};

#[test]
fn typed_egress_update_uses_pinned_wire_fields_and_schema_limits() {
    let session = Session {
        id: SessionId::new("session-a").unwrap(),
        owner_epoch: NonZeroU64::MIN,
    };
    let mut params = EgressUpdateParams {
        expected_revision: NonZeroU64::new(u64::MAX).unwrap(),
        destinations: None,
        upsert_secrets: Vec::new(),
        remove_secrets: Vec::new(),
    };
    let encode = |params: &EgressUpdateParams| {
        Request {
            id: RequestId::Integer(1),
            method: "egress.update",
            session: Some(&session),
            params,
        }
        .encode(LIMITS)
    };
    let wire = encode(&params).unwrap();
    let wire: Value = serde_json::from_slice(&wire).unwrap();
    assert_eq!(wire["params"], json!({"expected_revision": u64::MAX}));

    params.destinations = Some(EgressDestinations::Allowlist {
        hosts: vec!["api.example.com".into()],
    });
    params.upsert_secrets.push(EgressSecret {
        env: "API_KEY".into(),
        value: "test-value".into(),
        inject_hosts: vec!["api.example.com".into()],
    });
    params.remove_secrets.push("OLD_KEY".into());
    let wire = encode(&params).unwrap();
    let wire: Value = serde_json::from_slice(&wire).unwrap();
    assert_eq!(
        wire["params"],
        json!({
            "expected_revision": u64::MAX,
            "destinations": {"mode":"allowlist","hosts":["api.example.com"]},
            "set_secrets": [{"env":"API_KEY","value":"test-value","inject_hosts":["api.example.com"]}],
            "remove_secrets": ["OLD_KEY"]
        })
    );

    for bad in [
        EgressUpdateParams {
            destinations: Some(EgressDestinations::Allowlist {
                hosts: vec!["x".into(); 257],
            }),
            ..params.clone()
        },
        EgressUpdateParams {
            remove_secrets: vec!["X".into(); 65],
            ..params.clone()
        },
        EgressUpdateParams {
            upsert_secrets: vec![EgressSecret {
                value: String::new(),
                ..params.upsert_secrets[0].clone()
            }],
            ..params.clone()
        },
        EgressUpdateParams {
            upsert_secrets: vec![EgressSecret {
                inject_hosts: Vec::new(),
                ..params.upsert_secrets[0].clone()
            }],
            ..params
        },
    ] {
        assert_eq!(encode(&bad), Err(ProtocolError::Payload));
    }
    let zero = br#"{"jsonrpc":"2.0","id":1,"method":"egress.update","eip_session":"session-a","eip_owner_epoch":1,"eip_max_response_bytes":4096,"params":{"expected_revision":0}}"#;
    assert!(matches!(
        protocol::decode_request(zero, LIMITS.request),
        Err(ProtocolError::Payload)
    ));
}

#[test]
fn pinned_method_inventory_matches_every_column() {
    let artifact: Value =
        serde_json::from_str(include_str!("fixtures/eip-v1/methods.json")).unwrap();
    let entries = artifact["methods"].as_array().unwrap();
    assert_eq!(METHODS.len(), 153);
    assert_eq!(entries.len(), METHODS.len());
    assert_eq!(artifact["method_count"], METHODS.len());
    assert!(METHODS.windows(2).all(|pair| pair[0].name < pair[1].name));
    for (actual, expected) in METHODS.iter().zip(entries) {
        let (action, direction) = actual.transfer.map_or((None, None), |(action, direction)| {
            (
                Some(match action {
                    TransferAction::Open => "open",
                    TransferAction::Close => "close",
                    TransferAction::Abort => "abort",
                    TransferAction::Commit => "commit",
                }),
                Some(match direction {
                    Direction::ServerToClient => "server_to_client",
                    Direction::ClientToServer => "client_to_server",
                }),
            )
        });
        let replay = match actual.replay_class {
            ReplayClass::ActiveOnly => "active_only",
            ReplayClass::TerminalEvidence => "terminal_evidence",
            ReplayClass::LedgerExternal => "ledger_external",
        };
        let admission = match actual.admission {
            Admission::Ordinary => "ordinary",
            Admission::Control => "control",
            Admission::Keepalive => "keepalive",
            Admission::Reconcile => "reconcile",
        };
        assert_eq!(
            *expected,
            json!({
                "rpc_name": actual.rpc_name, "jsonrpc_method": actual.name, "device_scoped": actual.scope == Scope::Device,
                "error_family": actual.error_family, "introduced": actual.introduced, "kind": actual.kind,
                "params_type": actual.params_type, "result_type": actual.result_type, "transfer_action": action,
                "transfer_direction": direction, "replay_class": replay, "admission": admission
            })
        );
        assert_eq!(inventory::method(actual.name), Some(actual));
    }
    assert!(matches!(
        Capabilities::advertised(["future.method", "future.method"]),
        Err(CapabilityError::Duplicate)
    ));
    let a = Capabilities::advertised(["future.method", "file.stat", "file.open_reader"]).unwrap();
    let b = Capabilities::advertised(["file.stat", "file.open_writer"]).unwrap();
    let effective = a.intersect(&b);
    assert!(effective.require("file.stat").is_ok());
    assert_eq!(
        effective.require("file.open_reader"),
        Err(CapabilityError::Unsupported)
    );
    assert_eq!(
        effective.require("future.method"),
        Err(CapabilityError::Unknown)
    );
}

#[test]
fn all_error_pairs_and_effect_evidence_are_validated_and_redacted() {
    let expected = [
        (-32700, "parse_error"),
        (-32600, "invalid_request"),
        (-32601, "method_not_found"),
        (-32602, "invalid_params"),
        (-32603, "internal_error"),
        (-32001, "not_initialized"),
        (-32002, "already_initialized"),
        (-32003, "protocol_incompatible"),
        (-32010, "denied"),
        (-32011, "not_found_or_denied"),
        (-32012, "unsupported"),
        (-32020, "stale_generation"),
        (-32021, "invalid_handle"),
        (-32030, "busy"),
        (-32031, "quota_exceeded"),
        (-32032, "output_limit_exceeded"),
        (-32040, "timeout"),
        (-32041, "cancelled"),
        (-32042, "unknown_outcome"),
        (-32043, "operation_in_progress"),
        (-32050, "provider_unavailable"),
        (-32051, "execution_isolation_failed"),
        (-32052, "cleanup_failed"),
        (-32053, "command_start_failed"),
        (-32060, "conflict"),
        (-32061, "integrity_mismatch"),
        (-32022, "session_expired"),
        (-32023, "session_not_found"),
        (-32004, "not_ready"),
        (-32033, "response_too_large"),
    ];
    assert_eq!(ErrorKind::ALL.len(), expected.len());
    for (code, name) in expected {
        let secret = "fixture-secret-credential";
        let response = json!({"jsonrpc": "2.0", "id": secret, "eip_session": secret,
            "error": {"code": code, "message": secret, "data": {"error_type": name, "retry_hint": "never",
                "dispatch_stage": "pre_dispatch", "session_id": secret, "safe_detail": secret}}}).to_string();
        let routed = RoutedResponse::route(response.as_bytes(), 4096).unwrap();
        assert!(!format!("{:?}", routed.route).contains(secret));
        let Response::Error(error) = routed
            .decode(inventory::method("file.stat").unwrap(), 4096)
            .unwrap()
        else {
            panic!("typed error missing")
        };
        assert_eq!(error.kind.pair(), (code, name));
        assert_eq!(error.effect(), Effect::NotDispatched);
        assert!(!format!("{error:?} {error}").contains(secret));
    }
    let response = br#"{"jsonrpc":"2.0","id":1,"eip_session":"s","error":{"code":-32051,"message":"no","data":{"error_type":"conflict","retry_hint":"never","dispatch_stage":"pre_dispatch"}}}"#;
    assert!(matches!(
        RoutedResponse::route(response, 4096)
            .unwrap()
            .decode(inventory::method("file.stat").unwrap(), 4096),
        Err(ProtocolError::Payload)
    ));
    let golden: Value = serde_json::from_str(include_str!("fixtures/eip-v1/golden.json")).unwrap();
    for entry in golden["cases"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|case| case["type"] == "EIPError")
    {
        let body =
            json!({"jsonrpc":"2.0", "id":1, "eip_session":"s", "error":entry["value"]}).to_string();
        let response = RoutedResponse::route(body.as_bytes(), 4096)
            .unwrap()
            .decode(inventory::method("file.stat").unwrap(), 4096)
            .unwrap();
        assert!(matches!(response, Response::Error(_)));
    }
}

#[test]
fn envelope_routes_before_budget_and_typed_payload() {
    let method = inventory::method("file.stat").unwrap();
    let valid = br#"{"jsonrpc":"2.0","id":-9223372036854775808,"eip_session":"s","result":{"info":{"kind":"file","path":{"path":"/fixture","extra":true},"future":true}},"new_field":true}"#;
    let decoded = RoutedResponse::route(valid, 4096)
        .unwrap()
        .decode(method, valid.len())
        .unwrap();
    let Response::Result(data) = decoded else {
        panic!("expected result")
    };
    assert_eq!(
        data,
        json!({"info":{"kind":"file","path":{"path":"/fixture"}}})
    );
    for raw in [
        r#""result":{"info":{"kind":"file","path":{"path":"/a","path":"/b"}}}"#,
        r#""result":{"info":{"kind":"future_kind","path":{"path":"/a"}}}"#,
        r#""result":null,"error":null"#,
        r#""result":null,"result":null"#,
        r#""result":null,"eip_future":1"#,
        r#""result":null,"future":[{"unknown":[],"unknown":[]}]"#,
    ] {
        let body = format!(r#"{{"jsonrpc":"2.0","id":1,"eip_session":"s",{raw}}}"#);
        assert!(matches!(
            RoutedResponse::route(body.as_bytes(), 4096)
                .unwrap()
                .decode(method, body.len() - 1),
            Err(ProtocolError::TooLarge)
        ));
        assert!(matches!(
            RoutedResponse::route(body.as_bytes(), 4096)
                .unwrap()
                .decode(method, 4096),
            Err(ProtocolError::Payload)
        ));
    }
    for raw in [
        r#""id":1,"id":2"#,
        r#""id":true"#,
        r#""id":null"#,
        r#""id":1.0"#,
        r#""id":9223372036854775808"#,
        r#""id":"""#,
        r#""id":1,"eip_session":"a","eip_session":"b"#,
    ] {
        let body = format!(r#"{{"jsonrpc":"2.0",{raw},"result":null}}"#);
        assert!(matches!(
            RoutedResponse::route(body.as_bytes(), 4096),
            Err(ProtocolError::Route)
        ));
    }
}

#[test]
fn request_scope_epoch_limits_and_encoded_bytes() {
    let session = Session {
        id: SessionId::new("secret-session").unwrap(),
        owner_epoch: NonZeroU64::new(2).unwrap(),
    };
    let params = json!({"context":{"operation_id":"file-op"},"path":{"path":"/hello"}});
    let request = || Request {
        id: RequestId::Integer(1),
        method: "file.stat",
        session: Some(&session),
        params: &params,
    };
    let body = request().encode(LIMITS).unwrap();
    let decoded = protocol::decode_request(&body, LIMITS.request).unwrap();
    assert_eq!(decoded.owner_epoch, Some(session.owner_epoch));
    assert_eq!(decoded.response_limit, 4096);
    assert_eq!(decoded.params, params);
    assert_eq!(
        request().encode(Limits {
            request: body.len() - 1,
            ..LIMITS
        }),
        Err(ProtocolError::TooLarge)
    );
    assert_eq!(
        request().encode(Limits {
            response: 4095,
            ..LIMITS
        }),
        Err(ProtocolError::Budget)
    );
    assert!(
        Limits {
            frame: 131_071,
            ..LIMITS
        }
        .initial()
        .is_err()
    );
    for value in [json!(0), json!(1.2), json!(null)] {
        let mut raw: Value = serde_json::from_slice(&body).unwrap();
        raw["eip_owner_epoch"] = value;
        assert!(protocol::decode_request(raw.to_string().as_bytes(), LIMITS.request).is_err());
    }
    let bad = [
        (
            "initialize",
            json!({"client":{"name":"fixture","version":"1"},"version":1}),
        ),
        (
            "session.open",
            json!({"expected_device_id":"test","expected_generation":1}),
        ),
        (
            "initialize",
            json!({"client":{"name":"fixture","version":"1","extra":false}}),
        ),
    ];
    for (method, params) in bad {
        assert_eq!(
            Request {
                id: RequestId::Integer(1),
                method,
                session: None,
                params
            }
            .encode(LIMITS),
            Err(ProtocolError::Payload)
        );
    }
    assert_eq!(
        Request {
            id: RequestId::Text("é".repeat(65)),
            ..request()
        }
        .encode(LIMITS),
        Err(ProtocolError::Route)
    );
    assert_eq!(
        Request {
            session: None,
            ..request()
        }
        .encode(LIMITS),
        Err(ProtocolError::Route)
    );
    assert_eq!(
        serde_json::to_value(EncodedBytes(Bytes::from_static(&[0xff]))).unwrap(),
        json!({"encoding":"base64","data":"/w"})
    );
    assert!(EncodedBytes::decode("/w==").is_err());
    assert!(EncodedBytes::decode("_w").is_err());
}

#[test]
fn pinned_eipd_vectors_and_length_status_validation() {
    let golden: Value =
        serde_json::from_str(include_str!("fixtures/eip-v1/data-frame-golden.json")).unwrap();
    let profile: Value =
        serde_json::from_str(include_str!("fixtures/eip-v1/data-frame-profile.json")).unwrap();
    assert_eq!(profile["header_bytes"], eipd::HEADER_LEN);
    assert_eq!(profile["transfer_window_chunks"], eipd::WINDOW);
    for case in golden["cases"].as_array().unwrap() {
        let kind: Kind = match case["kind"].as_str().unwrap() {
            "attach" => Kind::Attach,
            "attached" => Kind::Attached,
            "chunk" => Kind::Chunk,
            "end" => Kind::End,
            "end_ack" => Kind::EndAck,
            "reset" => Kind::Reset,
            "credit" => Kind::Credit,
            _ => panic!(),
        };
        assert_eq!(profile["kinds"][case["kind"].as_str().unwrap()], kind as u8);
        let selectors = Selectors::new(
            case["session_id"].as_str().unwrap(),
            case["handle"].as_str().unwrap(),
        )
        .unwrap();
        let wire = Bytes::from(hex::decode(case["frame_hex"].as_str().unwrap()).unwrap());
        let frame = Frame::decode(&wire, LIMITS.frame).unwrap();
        assert_eq!(frame.kind, kind);
        assert_eq!(frame.selectors, selectors);
        assert_eq!(frame.offset, case["offset"].as_u64().unwrap());
        assert_eq!(hex::encode(&frame.payload), case["payload_hex"]);
        if !frame.payload.is_empty() {
            assert_eq!(
                frame.payload.as_ptr(),
                wire[selectors.overhead()..].as_ptr()
            );
        }
        assert_eq!(
            frame.reset,
            (kind == Kind::Reset).then_some(ResetStatus::Source)
        );
        assert_eq!(frame.encode(LIMITS.frame).unwrap(), wire);
        assert!(!format!("{frame:?}").contains(selectors.handle()));
        for (index, bad) in [(5, 8), (7, 255), (23, 255)] {
            let mut malformed = wire.to_vec();
            malformed[index] = bad;
            assert_eq!(
                Frame::decode(&malformed.into(), LIMITS.frame).unwrap_err(),
                FrameError::Malformed(selectors.clone())
            );
        }
        assert_eq!(
            Frame::decode(&wire, wire.len() - 1).unwrap_err(),
            FrameError::Malformed(selectors)
        );
    }
    assert_eq!(
        Frame::decode(&Bytes::from_static(b"EIPD"), 4096).unwrap_err(),
        FrameError::Unrouteable
    );
}

#[test]
fn eipd_isolates_invalid_transitions_and_cumulative_credits() {
    let selectors = Selectors::new("a", "handle").unwrap();
    let incoming = |kind, offset| Frame {
        selectors: selectors.clone(),
        kind,
        reset: None,
        offset,
        payload: Bytes::new(),
    };
    let mut writer = TransferState::new(selectors.clone(), Direction::ClientToServer);
    assert_eq!(writer.attach().unwrap().kind, Kind::Attach);
    assert!(writer.attach().is_err());
    writer.receive(&incoming(Kind::Attached, 0)).unwrap();
    assert!(writer.receive(&incoming(Kind::Attached, 0)).is_err());
    for offset in (0..16).step_by(2) {
        assert_eq!(
            writer.send_chunk(Bytes::from_static(b"hi")).unwrap().offset,
            offset
        );
    }
    assert_eq!(
        writer.send_chunk(Bytes::from_static(b"hi")).unwrap_err(),
        TransferError::NoCredit
    );
    assert!(writer.receive(&incoming(Kind::Credit, 3)).is_err());
    writer.receive(&incoming(Kind::Credit, 12)).unwrap();
    assert_eq!(writer.outstanding(), 2);
    assert!(writer.receive(&incoming(Kind::Credit, 12)).is_err());
    assert_eq!(writer.send_end().unwrap_err(), TransferError::NoCredit);
    writer.receive(&incoming(Kind::Credit, 16)).unwrap();
    assert_eq!(writer.send_end().unwrap().offset, 16);
    writer.receive(&incoming(Kind::EndAck, 16)).unwrap();
    assert!(writer.receive(&incoming(Kind::EndAck, 16)).is_err());

    let mut reader = TransferState::new(selectors.clone(), Direction::ServerToClient);
    reader.attach().unwrap();
    reader.receive(&incoming(Kind::Attached, 0)).unwrap();
    assert!(reader.send_chunk(Bytes::from_static(b"a")).is_err());
    let mut chunk = incoming(Kind::Chunk, u64::MAX);
    chunk.payload = Bytes::from_static(b"abc");
    assert!(reader.receive(&chunk).is_err());
    chunk.offset = 0;
    reader.receive(&chunk).unwrap();
    assert!(reader.receive(&incoming(Kind::End, 3)).is_err());
    assert_eq!(reader.credit(3).unwrap().kind, Kind::Credit);
    reader.receive(&incoming(Kind::End, 3)).unwrap();
    assert!(reader.receive(&chunk).is_err());
}

fn record(seq: u64, size: u32) -> Vec<u8> {
    let mut data = b"ESF1".to_vec();
    data.put_u64(seq);
    data.put_i64(-1);
    data.put_u32(4);
    data.put_u32(3);
    data.put_u32(size);
    data
}

#[test]
fn esf1_incremental_frames_and_bounds() {
    let mut first = record(1, 3);
    first.extend_from_slice(b"one");
    first.extend(record(2, 3));
    first.extend_from_slice(b"two");
    let mut parser = esf1::Parser::new(4).unwrap();
    for byte in &first[..34] {
        assert!(
            parser
                .push(&mut std::slice::from_ref(byte))
                .unwrap()
                .is_none()
        );
    }
    let mut rest = &first[34..];
    let one = parser.push(&mut rest).unwrap().unwrap();
    let two = parser.push(&mut rest).unwrap().unwrap();
    assert_eq!(
        (one.sequence, one.captured_at_ms, one.jpeg.as_ref()),
        (1, -1, b"one".as_slice())
    );
    assert_eq!(two.jpeg, b"two".as_slice());
    assert_eq!(rest, b"");
    parser.finish().unwrap();
    for input in [record(2, 2), record(1, 4_194_305), record(1, 0)] {
        assert_eq!(
            esf1::Parser::new(4)
                .unwrap()
                .push(&mut input.as_slice())
                .unwrap_err(),
            esf1::ScreenError::Invalid
        );
    }
    for size in [4, 32, 34] {
        let mut partial = esf1::Parser::new(4).unwrap();
        partial.push(&mut &first[..size]).unwrap();
        assert_eq!(partial.finish(), Err(esf1::ScreenError::Partial));
    }
    assert!(
        esf1::Parser::new(3)
            .unwrap()
            .push(&mut first.as_slice())
            .is_err()
    );
}

#[test]
fn eipd_chunk_offset_overflow_is_rejected_with_selectors() {
    let selectors = Selectors::new("session", "reader").unwrap();
    let mut frame = Frame {
        selectors: selectors.clone(),
        kind: Kind::Chunk,
        reset: None,
        offset: u64::MAX - 1,
        payload: Bytes::from_static(b"x"),
    };
    let mut bytes = frame.encode(LIMITS.frame).unwrap().to_vec();
    bytes[12..20].copy_from_slice(&u64::MAX.to_be_bytes());
    assert_eq!(
        Frame::decode(&bytes.into(), LIMITS.frame).unwrap_err(),
        FrameError::Malformed(selectors)
    );
    frame.offset = u64::MAX;
    assert!(matches!(
        frame.encode(LIMITS.frame),
        Err(TransferError::Malformed)
    ));
}

#[test]
fn esf1_owned_payload_shares_carrier_storage_and_consumes_one_record() {
    let mut data = record(1, 3);
    data.extend_from_slice(b"one");
    data.extend(record(2, 3));
    data.extend_from_slice(b"two");
    let mut data = Bytes::from(data);
    let first = data[esf1::HEADER_LEN..].as_ptr();
    let mut parser = esf1::Parser::new(4).unwrap();
    let frame = parser.push_bytes(&mut data).unwrap().unwrap();
    assert_eq!(frame.jpeg.as_ptr(), first);
    assert_eq!(frame.jpeg, "one");
    let header_fragment = &mut data.split_to(7);
    assert!(parser.push_bytes(header_fragment).unwrap().is_none());
    let frame = parser.push_bytes(&mut data).unwrap().unwrap();
    assert_eq!(frame.jpeg, "two");
    assert_eq!(parser.finish(), Ok(()));
}
