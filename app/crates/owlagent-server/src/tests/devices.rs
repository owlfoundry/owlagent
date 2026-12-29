use super::{
    CredentialRegistry, Server, Socket, data, done, invalidation, recv, response, segment, send,
};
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
    assert_eq!(data(server.get("selectors")).await["browsers"], json!([]));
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
