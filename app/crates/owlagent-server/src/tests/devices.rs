use super::{
    CredentialRegistry, Server, Socket, data, done, invalidation, recv, response, segment, send,
};
use futures_util::StreamExt as _;
use owlagent::{
    HistoryScope, LineageId, RunId, ThreadId,
    core::{CanonicalHistory, CutId},
    envd_client::inventory::METHODS,
    harness::checkpoint::{CheckpointCandidate, Frontier, HarnessState, PublicationSelection},
    model::testing::{ScriptedModel, fixture_profile},
    stream_protocol::display::{DisplayFold, DisplayIdentity},
};
use serde_json::{Value, json};
use std::{fs, sync::Arc};
use tokio_tungstenite::{connect_async, tungstenite::client::IntoClientRequest};

fn descriptor(epoch: Option<u64>) -> Value {
    let mut d = json!({
        "device_id":"fixture", "generation":7, "path_style":"posix", "directory_discovery":false,
        "available_methods":METHODS.iter().map(|method|method.name).collect::<Vec<_>>(),
        "lifecycle":{"idle_timeout_ms":10000}, "boundary":{"sandbox":{"mode":"disabled"},"egress":"inherit","privilege_gain_blocked":false,"backend":"native","policy_digest":"0".repeat(64)},
        "limits":{"max_request_bytes":16384,"max_response_bytes":8192,"max_transfer_frame_bytes":131_072,
            "max_concurrent_operations":32,"max_processes":16,"max_operation_duration_ms":30000,
            "max_output_preview_bytes":32768,"max_output_bytes_per_stream":100_000,
            "max_concurrent_file_transfers":16,"max_file_transfer_bytes":10_000_000,"max_file_bytes":10_000_000}
    });
    if let Some(epoch) = epoch {
        d["session_id"] = json!("retained");
        d["owner_epoch"] = json!(epoch);
        d["working_directory"] = json!("/test");
        d["system_info"] = json!({"os":"linux"});
        d["execution_features"] = json!({"process_count_limit":false,"memory_bytes_limit":false,"cpu_time_limit":false,"signal_interrupt":true,"signal_terminate":true});
    } else {
        d["default_working_directory"] = json!("/test");
    }
    d
}
async fn reply(ws: &mut Socket, req: &Value, result: Value) {
    let mut v = json!({"jsonrpc":"2.0","id":req["id"],"result":result});
    if let Some(s) = req.get("eip_session") {
        v["eip_session"] = s.clone();
    }
    send(ws, v).await;
}
async fn remote(server: &Server) -> Socket {
    let mut notices = server.summary().await;
    let mut r = server
        .url("devices/ws")
        .replacen("http:", "ws:", 1)
        .into_client_request()
        .unwrap();
    r.headers_mut()
        .insert("Sec-WebSocket-Protocol", "eip.v1".parse().unwrap());
    r.headers_mut()
        .insert("Authorization", "Bearer device-secret".parse().unwrap());
    let (mut ws, _) = connect_async(r).await.unwrap();
    let req = recv(&mut ws).await;
    assert_eq!(req["method"], "initialize");
    reply(
        &mut ws,
        &req,
        json!({"server":{"name":"a13n-envd","version":"1.0"},"descriptor":descriptor(None)}),
    )
    .await;
    assert_eq!(invalidation(&mut notices, "device").await, "remote");
    ws
}
#[tokio::test]
async fn reverse_carrier_reserves_the_epoch_before_reattach() {
    let dir = tempfile::tempdir().unwrap();
    fs::create_dir(dir.path().join("devices")).unwrap();
    fs::write(
        dir.path().join("owlagent.yaml"),
        "capabilities: {file_context: false, workspace_outline: false}\n",
    )
    .unwrap();
    fs::write(dir.path().join("devices/remote.yaml"),"transport: reverse_ws\ndevice_id: fixture\ngeneration: 7\ncredential_ref: remote\npath_style: posix\nroot: /test\nconfiguration:\n  working_directory: /test\n").unwrap();
    let mut id = String::new();
    for epoch in 1..=2 {
        let server = Server::start(dir.path(), |root| {
            let registry = CredentialRegistry::open(root)?;
            *registry.fixture.lock().unwrap() = Some(Arc::new(ScriptedModel::from_steps([
                super::turn(
                    owlagent::model::PartKind::FunctionCall {
                        name: "file_stat".into(),
                        provider_call_id: None,
                    },
                    owlagent::model::PartValue::Arguments(json!({"path":"sample"}).to_string()),
                    owlagent::model::FinishReason::ToolRequest,
                ),
                done(),
            ])));
            Ok(registry)
        })
        .await;
        if epoch == 1 {
            server.vault("remote", "device-secret").await;
            let t = data(server.post("threads", &json!({}))).await;
            id = t["thread_id"].as_str().unwrap().into();
            data(server.client.patch(server.url(&format!("threads/{id}/config"))).bearer_auth(&server.file.api_key).json(&json!({"expected_config_version":t["config_version"],"environment_profile_id":"remote"}))).await;
        }
        let mut ws = remote(&server).await;
        let mut focus = server.focus(&id).await;
        data(server.post(&format!("threads/{id}/runs"), &json!({"parts":["hello"]}))).await;
        let check = async {
            let req = recv(&mut ws).await;
            assert_eq!(
                req["method"],
                if epoch == 1 {
                    "session.open"
                } else {
                    "session.attach"
                }
            );
            let stored = || {
                let db = rusqlite::Connection::open(dir.path().join("data/state.db")).unwrap();
                db.query_row("SELECT eip_session_id,eip_owner_epoch FROM envd_sessions WHERE thread_id=? AND device_id='fixture' AND device_generation='7'",[&id],|r|Ok((r.get::<_,String>(0)?,r.get::<_,u64>(1)?))).unwrap()
            };
            if epoch == 2 {
                assert_eq!(req["eip_owner_epoch"], epoch);
                assert_eq!(stored(), ("retained".into(), epoch));
            } else {
                assert_eq!(stored(), (String::new(), 0));
            }
            reply(&mut ws, &req, json!({"descriptor":descriptor(Some(epoch))})).await;
            let ready = recv(&mut ws).await;
            assert_eq!(ready["method"], "environment.readiness");
            reply(
                &mut ws,
                &ready,
                json!({"ready":true,"device_id":"fixture","generation":7,"session_id":"retained"}),
            )
            .await;
            let stat = recv(&mut ws).await;
            assert_eq!(stat["method"], "file.stat");
            reply(
                &mut ws,
                &stat,
                json!({"info":{"path":stat["params"]["path"],"kind":"file"}}),
            )
            .await;
            let close = recv(&mut ws).await;
            assert_eq!(close["method"], "session.detach");
            assert_eq!(stored(), ("retained".into(), epoch));
            reply(&mut ws, &close, json!({"detached":true})).await;
        };
        tokio::join!(check, segment(&mut focus, "completed"));
        server.stop().await;
    }
}
fn computer() -> Value {
    let scope = HistoryScope {
        thread_id: ThreadId::new("thread_computer"),
        lineage_id: LineageId::new("desktop"),
    };
    let sel = PublicationSelection {
        scope: scope.clone(),
        writer_run: RunId::new("computer-run"),
        predecessor_cut_id: None,
        base_revision: 0,
        writer_epoch: 1,
    };
    let state = HarnessState::new(
        CanonicalHistory {
            scope: scope.clone(),
            messages: vec![],
        },
        fixture_profile(),
        Frontier::Terminal {
            disposition: owlagent::harness::run::RunDisposition::Cancelled,
            cleanup: vec![],
        },
    );
    let cut =
        CheckpointCandidate::new(CutId::new("desktop-cut"), &sel, 1, 0, state, vec![]).unwrap();
    let mut fold = DisplayFold::new(DisplayIdentity {
        thread: scope.thread_id,
        run: sel.writer_run,
        producer_incarnation: "desktop".into(),
        audience: "owner".into(),
        processor_version: "1".into(),
        retention_version: "1".into(),
    });
    json!({"writer_epoch":0,"expected_cut_id":null,"checkpoint":cut,"display":fold.export_paged_snapshot()})
}
#[tokio::test]
async fn desktop_attachment_retires_and_computer_has_one_writer() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::start(dir.path(), CredentialRegistry::open).await;
    let mut notices = server.summary().await;
    let mut ws = server.ws("browsers/attach").await;
    send(&mut ws,json!({"type":"browser.hello","browser_key":"desktop","protocol":"cdp.v1","supports_resize":false,"tab_access":"owned"})).await;
    assert_eq!(invalidation(&mut notices, "browser").await, "desktop");
    for action in ["takeover", "handback"] {
        assert_eq!(
            response(server.post(&format!("browsers/desktop/{action}"), &json!({})))
                .await
                .status(),
            204
        );
        assert_eq!(invalidation(&mut notices, "browser").await, "desktop");
    }
    ws.close(None).await.unwrap();
    invalidation(&mut notices, "browser").await;
    assert_eq!(
        data(server.get("selectors")).await["browsers"],
        json!(["host"])
    );
    let body = computer();
    let save = || server.post("threads/thread_computer/checkpoints", &body);
    let head = data(save()).await;
    assert_eq!(head["writer_epoch"], 1);
    assert_eq!(save().send().await.unwrap().status(), 409);
    let mut replay = body.clone();
    replay["writer_epoch"] = head["writer_epoch"].clone();
    replay["expected_cut_id"] = head["cut_id"].clone();
    assert_eq!(
        server
            .post("threads/thread_computer/checkpoints", &replay)
            .send()
            .await
            .unwrap()
            .status(),
        409
    );
    assert_eq!(
        data(server.get("computer/config")).await["cut_id"],
        head["cut_id"]
    );
    server.stop().await;
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn upstream_pairing_enrolls_a_digest_and_revokes_the_live_carrier() {
    use sha2::{Digest, Sha256};
    let directory = tempfile::tempdir().unwrap();
    let server = Server::start(directory.path(), CredentialRegistry::open).await;
    let credential = "a".repeat(64);
    let input = json!({"device_id":"fixture","name":"Fixture laptop"});
    let request = |versioned: bool| {
        let route = if versioned {
            "/api/v1/envd/pair"
        } else {
            "/api/envd/pair"
        };
        server
            .client
            .post(format!("{}{route}", server.file.url))
            .bearer_auth(&credential)
            .json(&input)
    };
    let first = data(request(false)).await;
    let again = data(request(true)).await;
    assert_eq!(again["state"], "pending");
    assert_eq!(first["status"], "pending");
    assert_eq!(first["challenge"], again["challenge"]);
    assert!(first.get("state").is_none());
    let code = first["challenge"]["verification_code"].as_str().unwrap();
    let mut expected = Sha256::new();
    expected.update(Sha256::digest(&credential));
    expected.update(b"fixture");
    let expected = expected.finalize();
    assert_eq!(
        code,
        format!(
            "{:06}",
            u32::from_be_bytes(expected[..4].try_into().unwrap()) % 1_000_000
        )
    );
    assert_eq!(
        data(server.get("envd/pair")).await["pending"],
        json!([{"device_id":"fixture","name":"Fixture laptop"}])
    );
    assert_eq!(
        server
            .post(
                "envd/pair/fixture/approve",
                &json!({"verification_code":"wrong"})
            )
            .send()
            .await
            .unwrap()
            .status(),
        403
    );
    data(server.post(
        "envd/pair/fixture/approve",
        &json!({"verification_code":code}),
    ))
    .await;
    let configured = fs::read_to_string(directory.path().join("devices/fixture.yaml")).unwrap();
    assert!(!configured.contains(&credential));
    assert!(configured.contains(&crate::checkpoint::hash(credential.as_bytes())));
    assert_eq!(
        data(request(false)).await,
        json!({"status":"approved","resource_id":"fixture","websocket_url":"/api/v1/devices/ws"})
    );

    let mut updates = server.summary().await;
    let mut handshake = server
        .url("devices/ws")
        .replacen("http:", "ws:", 1)
        .into_client_request()
        .unwrap();
    handshake
        .headers_mut()
        .insert("Sec-WebSocket-Protocol", "eip.v1".parse().unwrap());
    handshake.headers_mut().insert(
        "Authorization",
        format!("Bearer {credential}").parse().unwrap(),
    );
    let (mut socket, _) = connect_async(handshake.clone()).await.unwrap();
    let call = recv(&mut socket).await;
    let mut device = descriptor(None);
    device["directory_discovery"] = json!(true);
    device["path_style"] = json!("windows");
    device["default_working_directory"] = json!("C:/test");
    reply(
        &mut socket,
        &call,
        json!({"server":{"name":"a13n-envd","version":"1.2.2"},"descriptor":device}),
    )
    .await;
    let describe = recv(&mut socket).await;
    assert_eq!(describe["method"], "device.describe");
    reply(&mut socket, &describe, json!({"descriptor":device})).await;
    assert_eq!(invalidation(&mut updates, "device").await, "fixture");
    assert!(
        fs::read_to_string(directory.path().join("devices/fixture.yaml"))
            .unwrap()
            .contains("path_style: windows")
    );
    let listed = data(
        server
            .get("devices/fixture/ls")
            .query(&[("path", "C:/test"), ("limit", "8")]),
    );
    let carrier = async {
        let describe = recv(&mut socket).await;
        assert_eq!(describe["method"], "device.describe");
        reply(&mut socket, &describe, json!({"descriptor":device})).await;
        let ls = recv(&mut socket).await;
        assert_eq!(ls["method"], "directory.list");
        assert_eq!(ls["params"]["expected_generation"], 7);
        assert_eq!(ls["params"]["expected_device_id"], "fixture");
        reply(
            &mut socket,
            &ls,
            json!({"path":"C:/test","parent_path":"C:/","next_offset":null,"entries":[{"name":"src","path":"C:/test/src"}]}),
        )
        .await;
    };
    let (listed, ()) = tokio::join!(listed, carrier);
    assert_eq!(listed["entries"][0]["path"], "C:/test/src");
    fs::create_dir(directory.path().join("projects")).unwrap();
    fs::write(
        directory.path().join("projects/remote.yaml"),
        "remote_roots:\n  - device_id: fixture\n    working_directory: C:/test/src\n",
    )
    .unwrap();
    crate::config::validate_file_at(
        &directory.path().join("owlagent.yaml"),
        &directory.path().join("data"),
    )
    .unwrap();
    assert_eq!(
        response(server.post("devices/fixture/revoke", &json!({})))
            .await
            .status(),
        204
    );
    let eof = tokio::time::timeout(std::time::Duration::from_secs(2), socket.next())
        .await
        .unwrap();
    assert!(
        eof.is_none_or(
            |message| message.is_err() || message.is_ok_and(|message| message.is_close())
        )
    );
    assert!(connect_async(handshake).await.is_err());
    assert_eq!(request(true).send().await.unwrap().status(), 403);
    assert!(
        fs::read_to_string(directory.path().join("devices/fixture.yaml"))
            .unwrap()
            .contains("revoked: true")
    );
    server.stop().await;
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn viewer_multiplexes_cdp_and_notifies_one_registered_thread_after_handback() {
    use tokio_tungstenite::tungstenite::Message;

    let dir = tempfile::tempdir().unwrap();
    let (server, app) = Server::inspected(dir.path()).await;
    let created = data(server.post("threads", &json!({}))).await;
    let thread = created["thread_id"].as_str().unwrap();
    let key = thread.to_owned();
    // Hold the drain gate so the handback must be persisted with a full queue.
    let drain = app.thread_bus.lock(thread).await;
    app.db
        .write(move |db| {
            for _ in 0..128 {
                crate::thread_bus::insert(db, &key, None, "task", "Waiting for dispatch")?;
            }
            Ok(())
        })
        .await
        .unwrap();
    let mut notices = server.summary().await;
    let mut attachment = server.ws("browsers/attach").await;
    send(&mut attachment, json!({"type":"browser.hello","browser_key":"desktop","protocol":"cdp.v1","supports_resize":true,"tab_access":"owned"})).await;
    assert_eq!(invalidation(&mut notices, "browser").await, "desktop");
    let (seen, mut input) = tokio::sync::mpsc::unbounded_channel();
    let cdp = tokio::spawn(async move {
        while let Some(Ok(Message::Text(raw))) = attachment.next().await {
            let request: Value = serde_json::from_str(&raw).unwrap();
            let method = request["method"].as_str().unwrap();
            assert!((1 << 30..=i32::MAX as u64).contains(&request["id"].as_u64().unwrap()));
            let result = match method {
                "Target.getTargets" => {
                    json!({"targetInfos":[{"targetId":"tab","type":"page","url":"about:blank"}]})
                }
                "Target.attachToTarget" => json!({"sessionId":"viewer-session"}),
                "Input.dispatchMouseEvent" => {
                    seen.send(request["params"].clone()).unwrap();
                    json!({})
                }
                "Page.enable"
                | "Page.bringToFront"
                | "Page.startScreencast"
                | "Page.screencastFrameAck"
                | "Page.stopScreencast"
                | "Target.detachFromTarget" => json!({}),
                _ => panic!("unexpected CDP request {request}"),
            };
            send(&mut attachment, json!({"id":request["id"],"result":result})).await;
            if method == "Page.startScreencast" {
                send(&mut attachment, json!({"method":"Page.screencastFrame","sessionId":"viewer-session",
                    "params":{"data":"/9j/2Q==","sessionId":1,"metadata":{"deviceWidth":639.8,"deviceHeight":480.2}}})).await;
            }
        }
    });
    let mut owner = server.ws("browsers/desktop/viewer/ws").await;
    assert_eq!(recv(&mut owner).await["target"], "tab");
    assert_eq!(recv(&mut owner).await["width"], 640);
    assert!(matches!(owner.next().await, Some(Ok(Message::Binary(_)))));
    let mut observer = server.ws("browsers/desktop/viewer/ws").await;
    let state = recv(&mut observer).await;
    assert_eq!(state["target"], "tab");
    assert_eq!(state["tabs"][0]["id"], "tab");
    assert_eq!(state["controlling"], false);
    assert!(state["epoch"].is_null());
    assert!(state["lease_expires_at"].is_null());
    assert_eq!(recv(&mut observer).await["width"], 640);
    assert!(matches!(
        observer.next().await,
        Some(Ok(Message::Binary(_)))
    ));
    send(&mut owner, json!({"type":"takeover"})).await;
    let control = recv(&mut owner).await;
    let epoch = control["epoch"].clone();
    assert_eq!(control["controlling"], true);
    send(&mut owner, json!({"type":"renew","epoch":epoch})).await;
    let renewed = recv(&mut owner).await;
    assert_eq!(renewed["epoch"], epoch);
    let expiry = |frame: &Value| frame["lease_expires_at"].as_u64().unwrap();
    assert!(expiry(&renewed) >= expiry(&control));
    send(&mut observer, json!({"type":"takeover"})).await;
    assert_eq!(recv(&mut observer).await["code"], "viewer_action_rejected");
    assert_eq!(
        crate::browser::observe_handback(&app, thread, "desktop").unwrap()["status"],
        "registered"
    );
    assert_eq!(
        crate::browser::observe_handback(&app, thread, "desktop").unwrap()["status"],
        "registered"
    );
    send(&mut owner, json!({"type":"pointer","epoch":epoch,"event":"down","x":0.25,"y":0.5,"button":"left","buttons":1,"modifiers":0})).await;
    assert_eq!(recv(&mut owner).await["type"], "ack");
    let down = tokio::time::timeout(super::LIMIT, input.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(down["x"], 160.0);
    assert_eq!(down["buttons"], 1);
    assert_eq!(down["clickCount"], 1);
    assert_eq!(down["y"], 240.0);
    assert_eq!(
        response(server.post("browsers/desktop/handback", &json!({"note":"Ready"})))
            .await
            .status(),
        204
    );
    let up = tokio::time::timeout(super::LIMIT, input.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(up["type"], "mouseReleased");
    for viewer in [&mut owner, &mut observer] {
        let released = recv(viewer).await;
        assert_eq!(released["type"], "control");
        assert!(released["epoch"].is_null());
    }
    send(
        &mut owner,
        json!({"type":"pointer","epoch":epoch,"event":"move","x":0.1,"y":0.1,"modifiers":0}),
    )
    .await;
    assert_eq!(recv(&mut owner).await["code"], "viewer_action_rejected");
    let key = thread.to_owned();
    let notices = tokio::time::timeout(super::LIMIT, async {
        loop {
            let key = key.clone();
            let queued = app
                .db
                .read(move |db| {
                    let mut query = db.prepare(
                        "SELECT body FROM thread_mailbox WHERE to_thread_id=?1
                        AND delivered_at IS NULL AND instr(body,'browser_handback')>0",
                    )?;
                    Ok(query
                        .query_map([key], |r| r.get::<_, String>(0))?
                        .collect::<rusqlite::Result<Vec<_>>>()?)
                })
                .await
                .unwrap();
            if !queued.is_empty() {
                return queued;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(notices.len(), 1);
    let notice: Value = serde_json::from_str(&notices[0]).unwrap();
    assert_eq!(notice["event"], "browser_handback");
    assert_eq!(notice["note"], "Ready");
    assert_eq!(
        data(server.get(&format!("threads/{thread}"))).await["pending_mailbox_count"],
        129
    );
    drop(drain);
    owner.close(None).await.unwrap();
    observer.close(None).await.unwrap();
    cdp.abort();
    drop(app);
    server.stop().await;
}

async fn fixture_realtime(
    mut socket: axum::extract::ws::WebSocket,
    report: tokio::sync::mpsc::UnboundedSender<Value>,
) {
    use axum::extract::ws::Message;
    let mut long_answer = false;
    while let Some(Ok(Message::Text(text))) = socket.recv().await {
        let request: Value = serde_json::from_str(&text).unwrap();
        let method = request["type"].as_str().unwrap();
        report.send(request.clone()).unwrap();
        let events = match method {
            "session.update" => vec![
                json!({"type":"session.created"}),
                json!({"type":"session.updated","session":{"audio":{"input":{"turn_detection":null,"transcription":null}}}}),
            ],
            "conversation.item.create" => {
                long_answer = request["item"]["content"][0]["text"] == "Write a long answer";
                vec![json!({"type":"conversation.item.added","item":request["item"]})]
            }
            "response.create" => {
                let text = if long_answer {
                    "a".repeat(70 * 1024)
                } else {
                    "Fixture answer".into()
                };
                let mut events = vec![
                    json!({"type":"response.created","response":{"id":"realtime-fixture","metadata":request["response"]["metadata"]}}),
                ];
                for chunk in text.as_bytes().chunks(4096) {
                    events.push(json!({"type":"response.output_text.delta","response_id":"realtime-fixture","item_id":"item-fixture","output_index":0,"content_index":0,"delta":std::str::from_utf8(chunk).unwrap()}));
                }
                events.push(json!({"type":"response.output_text.done","response_id":"realtime-fixture","item_id":"item-fixture","output_index":0,"content_index":0,"text":text}));
                events.push(json!({"type":"response.done","response":{"id":"realtime-fixture","status":"completed","metadata":request["response"]["metadata"],"usage":{"input_tokens":20,"output_tokens":6}}}));
                events
            }
            _ => continue,
        };
        for event in events {
            if socket
                .send(Message::Text(event.to_string().into()))
                .await
                .is_err()
            {
                return;
            }
        }
    }
}

async fn computer_event(socket: &mut Socket, event: &str) -> Value {
    loop {
        let message = recv(socket).await;
        if message["type"] == event {
            return message;
        }
        assert_ne!(message["type"], "error", "{message}");
        assert_ne!(message["type"], "stopped", "{message}");
    }
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "exercise Desktop, Live resume and compaction, and the fenced reset through one daemon"
)]
async fn computer_websocket_restores_desktop_and_rebinds_across_model_and_instruction_updates() {
    use axum::{
        Router,
        extract::{Query, State, WebSocketUpgrade},
        routing::get,
    };
    use owlagent::model::testing::{Step, StepBarrier};
    use std::collections::BTreeMap;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}/v1", listener.local_addr().unwrap());
    let (observed, mut reports) = tokio::sync::mpsc::unbounded_channel::<Value>();
    let provider = Router::new()
        .route(
            "/v1/realtime",
            get(
                async |Query(query): Query<BTreeMap<String, String>>,
                       State(observed): State<tokio::sync::mpsc::UnboundedSender<Value>>,
                       socket: WebSocketUpgrade| {
                    observed.send(json!({"model": query["model"]})).unwrap();
                    socket.on_upgrade(move |socket| fixture_realtime(socket, observed))
                },
            ),
        )
        .with_state(observed);
    let provider = tokio::spawn(async move {
        axum::serve(listener, provider).await.unwrap();
    });
    let dir = tempfile::tempdir().unwrap();
    fs::create_dir(dir.path().join("devices")).unwrap();
    fs::write(dir.path().join("devices/remote.yaml"), "transport: reverse_ws\ndevice_id: fixture\ngeneration: 7\ncredential_ref: remote\npath_style: posix\nroot: /test\nfull_control: true\nconfiguration:\n  working_directory: /test\n").unwrap();
    let configure = |model, instructions| {
        fs::write(dir.path().join("owlagent.yaml"), json!({
        "pricing":{"auto_refresh":false},
        "providers":{"fixture":{"kind":"openai_compatible","base_url":endpoint,"allow_loopback":true,"auth":{"key_ref":"fixture"}}},
        "computer":{"enabled":true,"model":model,"compaction_model":"fixture/summary","instructions":instructions}
    }).to_string()).unwrap();
    };
    configure("fixture/first", "Initial instructions");
    let (mut compaction, pause) = StepBarrier::pair();
    let server = Server::start(dir.path(), move |root| {
        let registry = CredentialRegistry::open(root)?;
        *registry.fixture.lock().unwrap() =
            Some(Arc::new(ScriptedModel::from_steps([vec![Step::Pause(
                pause,
            )]])));
        Ok(registry)
    })
    .await;
    server.vault("remote", "device-secret").await;
    server.vault("fixture", "fixture-provider-secret").await;
    let mut device = remote(&server).await;
    let carrier = tokio::spawn(async move {
        while let Some(Ok(message)) = device.next().await {
            let Ok(text) = message.to_text() else {
                continue;
            };
            let Ok(call) = serde_json::from_str::<Value>(text) else {
                continue;
            };
            let result = match call["method"].as_str().unwrap_or_default() {
                "session.open" | "session.attach" => {
                    let mut session =
                        descriptor(Some(call["eip_owner_epoch"].as_u64().unwrap_or(1)));
                    // A text-only device can settle without starting a separate media stream.
                    session["available_methods"]
                        .as_array_mut()
                        .unwrap()
                        .retain(|method| {
                            !matches!(
                                method.as_str(),
                                Some(
                                    "computer.open_screen_stream" | "computer.close_screen_stream"
                                )
                            )
                        });
                    json!({"descriptor":session})
                }
                "environment.readiness" => {
                    json!({"ready":true,"device_id":"fixture","generation":7,"session_id":"retained"})
                }
                "session.detach" => json!({"detached":true}),
                "session.close" => json!({"closed":true}),
                "device.metrics" => json!({"sample":{}}),
                unexpected => panic!("unexpected EIP call {unexpected}"),
            };
            reply(&mut device, &call, result).await;
        }
    });
    let mut head = data(server.post("threads/thread_computer/checkpoints", &computer())).await;
    for (model, instructions) in [
        ("first", "Initial instructions"),
        ("second", "Updated instructions"),
    ] {
        if model == "second" {
            configure("fixture/second", instructions);
            tokio::time::timeout(super::LIMIT, async {
                while data(server.get("computer/config")).await["model_id"] != "fixture/second" {
                    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                }
            })
            .await
            .unwrap();
        }
        let mut ws = server.ws("computer/ws").await;
        send(
            &mut ws,
            json!({"type":"start","target_id":"remote#screen","mode":"guide"}),
        )
        .await;
        assert_eq!(
            computer_event(&mut ws, "started").await["cut_id"],
            head["cut_id"]
        );
        let clear = || {
            server.post(
                "computer/clear",
                &json!({"expected_cut_id":head["cut_id"],"writer_epoch":head["writer_epoch"]}),
            )
        };
        assert_eq!(clear().send().await.unwrap().status(), 409);
        let handshake = tokio::select! {
            report = tokio::time::timeout(super::LIMIT, reports.recv()) => report.unwrap().unwrap(),
            message = computer_event(&mut ws, "unexpected") => panic!("{message}"),
        };
        assert_eq!(handshake["model"], model);
        let update = tokio::time::timeout(super::LIMIT, reports.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(
            update["session"]["instructions"]
                .as_str()
                .unwrap()
                .contains(instructions),
            "{update}"
        );
        if model == "second" {
            let previous = tokio::time::timeout(super::LIMIT, reports.recv())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(previous["item"]["content"][0]["text"], "Prior question");
        }
        send(&mut ws, json!({"type":"text","text":"Prior question"})).await;
        computer_event(&mut ws, "response").await;
        loop {
            let display = computer_event(&mut ws, "display").await;
            if display["event"].to_string().contains("Fixture answer") {
                break;
            }
        }
        send(&mut ws, json!({"type":"stop"})).await;
        let stopped = computer_event(&mut ws, "stopped").await;
        assert!(stopped["head"]["cut_id"].is_string(), "{stopped}");
        assert_ne!(stopped["head"]["cut_id"], head["cut_id"]);
        head = stopped["head"].clone();
        ws.close(None).await.ok();
        while reports.try_recv().is_ok() {}
    }
    let start = json!({"type":"start","target_id":"remote#screen","mode":"guide"});
    let mut ws = server.ws("computer/ws").await;
    send(&mut ws, start.clone()).await;
    assert_eq!(
        computer_event(&mut ws, "started").await["cut_id"],
        head["cut_id"]
    );
    send(&mut ws, json!({"type":"text","text":"Write a long answer"})).await;
    computer_event(&mut ws, "response").await;
    tokio::time::timeout(super::LIMIT, compaction.arrived())
        .await
        .unwrap()
        .unwrap();
    send(&mut ws, json!({"type":"stop"})).await;
    assert_eq!(
        computer_event(&mut ws, "stopped").await["checkpoint"],
        "usage_unconfirmed"
    );
    ws.close(None).await.ok();
    while reports.try_recv().is_ok() {}
    let mut ws = server.ws("computer/ws").await;
    send(&mut ws, start).await;
    assert_eq!(
        computer_event(&mut ws, "started").await["cut_id"],
        head["cut_id"]
    );
    assert_eq!(
        tokio::time::timeout(super::LIMIT, reports.recv())
            .await
            .unwrap()
            .unwrap()["model"],
        "second"
    );
    send(&mut ws, json!({"type":"stop"})).await;
    let restarted = computer_event(&mut ws, "stopped").await;
    if let Some(next) = restarted.get("head") {
        head = next.clone();
    }
    let clear = || {
        server.post(
            "computer/clear",
            &json!({"expected_cut_id":head["cut_id"],"writer_epoch":head["writer_epoch"]}),
        )
    };
    let reset = data(clear()).await;
    assert_eq!(
        reset,
        json!({"cut_id":null,"writer_epoch":head["writer_epoch"].as_u64().unwrap()+1})
    );
    assert_eq!(clear().send().await.unwrap().status(), 409);
    assert_eq!(
        data(server.get("computer/config")).await["cut_id"],
        Value::Null
    );
    assert_eq!(
        server
            .post("threads/thread_computer/checkpoints", &computer())
            .send()
            .await
            .unwrap()
            .status(),
        409
    );
    server.stop().await;
    carrier.abort();
    provider.abort();
}

#[tokio::test]
async fn http_directory_replaces_stale_generation_without_evicting_a_concurrent_replacement() {
    use axum::{Json, Router, extract::State, http::HeaderMap, routing::post};
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use tokio::{sync::Notify, time::timeout};

    struct Peer {
        generation: AtomicU64,
        initializations: AtomicU64,
        hold: AtomicBool,
        parked: Notify,
        release: Notify,
    }
    let peer = Arc::new(Peer {
        generation: AtomicU64::new(7),
        initializations: AtomicU64::default(),
        hold: AtomicBool::default(),
        parked: Notify::new(),
        release: Notify::new(),
    });
    let router = Router::new().route("/eip/control", post(
        async |State(peer): State<Arc<Peer>>, headers: HeaderMap, Json(request): Json<Value>| {
            let device_id = match headers["authorization"].to_str().unwrap() {
                "Bearer device-secret" => "fixture",
                "Bearer pinned-secret" => "pinned",
                _ => panic!("unexpected test credential"),
            };
            let method = request["method"].as_str().unwrap();
            if method == "device.describe" && peer.hold.swap(false, Ordering::AcqRel) {
                peer.parked.notify_one();
                peer.release.notified().await;
            }
            let generation = peer.generation.load(Ordering::Acquire);
            let mut device = descriptor(None);
            device["device_id"] = json!(device_id);
            device["generation"] = json!(generation);
            device["directory_discovery"] = json!(true);
            let mut result = match method {
                "initialize" => {
                    peer.initializations.fetch_add(1, Ordering::AcqRel);
                    json!({"server":{"name":"a13n-envd","version":"1.0"},"descriptor":device})
                }
                "device.describe" => json!({"descriptor":device}),
                "device.metrics" => json!({"device_id":device_id,"generation":generation,"sample_interval_ms":1000}),
                "directory.list" => {
                    assert_eq!(request["params"]["expected_generation"], generation);
                    json!({"path":"/test","entries":[]})
                }
                other => panic!("unexpected method {other}"),
            };
            Json(json!({"jsonrpc":"2.0","id":request["id"],"result":result.take()}))
        },
    )).with_state(peer.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let loopback = format!("http://{}", listener.local_addr().unwrap());
    let endpoint = "https://device-fixture.example";
    let listener = tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });
    let dir = tempfile::tempdir().unwrap();
    fs::create_dir(dir.path().join("devices")).unwrap();
    for (alias, id, pin) in [
        ("remote", "fixture", ""),
        ("pinned", "pinned", "generation: 7\n"),
    ] {
        fs::write(dir.path().join(format!("devices/{alias}.yaml")), format!(
            "transport: !http\n  url: {endpoint}\ndevice_id: {id}\ncredential_ref: {alias}\npath_style: posix\nroot: /test\n{pin}"
        )).unwrap();
    }
    let (server, app) = Server::inspected(dir.path()).await;
    app.envd.use_http_fixture(endpoint.into(), loopback);
    server.vault("remote", "device-secret").await;
    server.vault("pinned", "pinned-secret").await;
    assert_eq!(app.config.borrow().resolved.root.devices.len(), 2);
    let listing = || server.get("devices/remote/ls");
    assert_eq!(data(listing()).await["path"], "/test");
    assert_eq!(peer.initializations.load(Ordering::Acquire), 1);
    peer.generation.store(8, Ordering::Release);
    peer.hold.store(true, Ordering::Release);
    let pending = listing();
    let late = tokio::spawn(async move { pending.send().await.unwrap().status() });
    timeout(super::LIMIT, peer.parked.notified()).await.unwrap();
    assert_eq!(listing().send().await.unwrap().status(), 502);
    assert_eq!(data(listing()).await["path"], "/test");
    let admitted = peer.initializations.load(Ordering::Acquire);
    assert_eq!(admitted, 2);
    peer.release.notify_one();
    assert_eq!(late.await.unwrap(), 502);
    assert_eq!(data(listing()).await["path"], "/test");
    assert_eq!(peer.initializations.load(Ordering::Acquire), admitted);
    assert_eq!(
        server
            .get("devices/pinned/ls")
            .send()
            .await
            .unwrap()
            .status(),
        502
    );
    drop(app);
    server.stop().await;
    listener.abort();
}
