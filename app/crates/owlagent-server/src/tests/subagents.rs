use super::until;
use super::{CredentialRegistry, Server, data, done, segment, turn};
use owlagent::model::{FinishReason, PartKind, PartValue, testing::ScriptedModel};
use serde_json::{Value, json};
use std::{fs, sync::Arc};

async fn configure(
    dir: &std::path::Path,
    config: Value,
    steps: Vec<Vec<owlagent::model::testing::Step>>,
) -> Server {
    fs::write(
        dir.join("owlagent.yaml"),
        serde_json::to_vec(&config).unwrap(),
    )
    .unwrap();
    let provider = Arc::new(ScriptedModel::from_steps(steps));
    Server::start(dir, move |root| {
        let registry = CredentialRegistry::open(root)?;
        *registry.fixture.lock().unwrap() = Some(provider);
        Ok(registry)
    })
    .await
}

fn delegate(tool: &str, child: &str) -> Vec<owlagent::model::testing::Step> {
    turn(
        PartKind::FunctionCall {
            name: tool.into(),
            provider_call_id: None,
        },
        PartValue::Arguments(json!({"name":child,"task":"Find the child evidence"}).to_string()),
        FinishReason::ToolRequest,
    )
}

#[tokio::test]
async fn native_inline_child_uses_the_parent_run_without_creating_a_child_thread() {
    let dir = tempfile::tempdir().unwrap();
    let server = configure(
        dir.path(),
        json!({"pricing":{"auto_refresh":false}}),
        vec![
            delegate("delegate", "explorer"),
            turn(
                PartKind::Text,
                PartValue::Text("inline child evidence".into()),
                FinishReason::Stop,
            ),
            done(),
        ],
    )
    .await;
    let parent = data(server.post("threads", &json!({}))).await;
    let id = parent["thread_id"].as_str().unwrap();
    let mut focus = server.focus(id).await;
    data(server.post(
        &format!("threads/{id}/runs"),
        &json!({"parts":["Delegate the task"]}),
    ))
    .await;
    let (frames, _) = segment(&mut focus, "completed").await;
    assert!(
        frames
            .iter()
            .any(|frame| frame.to_string().contains("inline child evidence")),
        "{frames:?}"
    );
    server.stop().await;
    let db = rusqlite::Connection::open(dir.path().join("data/state.db")).unwrap();
    assert_eq!(
        db.query_row(
            "SELECT count(*) FROM threads WHERE kind='async_child'",
            [],
            |r| r.get::<_, u32>(0)
        )
        .unwrap(),
        0
    );
    assert_eq!(
        db.query_row("SELECT count(*) FROM inline_subagent_claims", [], |r| r
            .get::<_, u32>(0))
            .unwrap(),
        1
    );
}

#[cfg(unix)]
const APPROVAL_PEER: &str = r#"
while IFS= read -r line; do
  id=${line#*'"id":'}; id=${id%%,*}
  case "$line" in
    *'"method":"initialize"'*)
      printf '{"jsonrpc":"2.0","id":%s,"result":{"protocolVersion":1,"agentCapabilities":{"mcpCapabilities":{"http":true}}}}\n' "$id" ;;
    *'"method":"session/new"'*)
      printf '{"jsonrpc":"2.0","id":%s,"result":{"sessionId":"child-session"}}\n' "$id" ;;
    *'"method":"session/prompt"'*'Find the child evidence'*)
      prompt_id=$id
      printf '%s\n' '{"jsonrpc":"2.0","id":"permission","method":"session/request_permission","params":{"sessionId":"child-session","toolCall":{"toolCallId":"child-action","title":"Child permission"},"options":[{"optionId":"allow","name":"Allow once","kind":"allow_once"}]}}' ;;
    *'"id":"permission"'*'"optionId":"allow"'*)
      printf '%s\n' '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"child-session","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"asynchronous ACP evidence"}}}}'
      printf '{"jsonrpc":"2.0","id":%s,"result":{"stopReason":"end_turn"}}\n' "$prompt_id" ;;
    *) exit 90 ;;
  esac
done
"#;

#[cfg(unix)]
#[tokio::test]
async fn native_parent_admits_an_independent_acp_child_with_its_own_approval() {
    let dir = tempfile::tempdir().unwrap();
    let peer = dir.path().join("peer.sh");
    fs::write(&peer, APPROVAL_PEER).unwrap();
    let server = configure(
        dir.path(),
        json!({"pricing":{"auto_refresh":false},"agents":{
            "default":{"subagents":["local-peer"]},
            "local-peer":{"runtime":"acp","preset":"custom","command":"/bin/sh","args":[peer]},
        }}),
        vec![delegate("delegate_async", "local-peer"), done()],
    )
    .await;
    let parent = data(server.post("threads", &json!({}))).await;
    let id = parent["thread_id"].as_str().unwrap();
    let mut root = server.focus(id).await;
    let original = data(server.post(
        &format!("threads/{id}/runs"),
        &json!({"parts":["Delegate the task"]}),
    ))
    .await;
    let (events, _) = segment(&mut root, "completed").await;
    assert!(
        events.iter().any(|f| f.to_string().contains("execution_")),
        "{events:?}"
    );
    let db = rusqlite::Connection::open(dir.path().join("data/state.db")).unwrap();
    let (child, child_run): (String,String) = db.query_row("SELECT child_thread_id,child_run_id FROM subagent_executions WHERE parent_thread_id=? AND parent_run_id=?", [id,original["run_id"].as_str().unwrap()], |r| Ok((r.get(0)?,r.get(1)?))).unwrap();
    let mut focus = server.focus(&child).await;
    let waiting = db.query_row(
        "SELECT approval_revision FROM runs WHERE run_id=? AND status='waiting_approval'",
        [&child_run],
        |r| r.get::<_, u64>(0),
    );
    let revision = match waiting {
        Ok(value) => value,
        Err(rusqlite::Error::QueryReturnedNoRows) => loop {
            let update = until(&mut focus, "focus.approval_state").await;
            if update["status"] == "running" {
                continue;
            }
            assert_eq!(update["status"], "waiting_approval");
            break update["approval_revision"].as_u64().unwrap();
        },
        Err(error) => panic!("{error}"),
    };
    let before = data(server.get(&format!("threads/{id}"))).await;
    assert_eq!(
        server
            .client
            .delete(server.url(&format!("threads/{id}")))
            .bearer_auth(&server.file.api_key)
            .query(&[(
                "expected_metadata_version",
                parent["metadata_version"].as_u64().unwrap()
            )])
            .send()
            .await
            .unwrap()
            .status(),
        reqwest::StatusCode::CONFLICT
    );
    assert_eq!(server.post(&format!("threads/{id}/clear-context"), &json!({
        "expected_cut_id":before["selected_cut_id"], "writer_epoch":before["writer_epoch"],
    })).send().await.unwrap().status(), reqwest::StatusCode::CONFLICT);
    let response = data(server.post(
        &format!("threads/{child}/runs/{child_run}/approvals"),
        &json!({"expected_approval_revision":revision,"decision":"approve"}),
    ))
    .await;
    assert_eq!(response["run_id"], child_run);
    loop {
        let update = until(&mut focus, "focus.approval_state").await;
        if matches!(
            update["status"].as_str(),
            Some("running" | "waiting_approval")
        ) {
            continue;
        }
        assert_eq!(update["status"], "completed");
        break;
    }
    let (runtime, answer): (String, String) = db.query_row("SELECT c.agent_runtime,e.answer_excerpt FROM subagent_executions e JOIN thread_configs c ON c.thread_id=e.child_thread_id WHERE child_run_id=?", [&child_run], |r| Ok((r.get(0)?,r.get(1)?))).unwrap();
    assert_eq!(runtime, "acp");
    assert_eq!(answer, "asynchronous ACP evidence");
    server.stop().await;
}

async fn await_child(server: &Server, thread: &str, run: &str) {
    let (mut focus, snapshot) = server.focus_snapshot(thread).await;
    // The writer orders the focus snapshot after any earlier post-commit callbacks.
    // If the Run was still active at that barrier, wait for its terminal publication:
    // an independent HTTP read can see the row before the supervisor releases the slot.
    let active = &snapshot["active_run"];
    if active.is_null() {
        let runs = data(server.get("runs")).await;
        assert!(
            runs.as_array()
                .unwrap()
                .iter()
                .any(|item| item["run_id"] == run && item["status"] == "completed"),
            "{runs}"
        );
        return;
    }
    assert_eq!(active["run_id"], run);
    loop {
        let state = until(&mut focus, "focus.approval_state").await;
        if state["run_id"] == run && state["status"] != "running" {
            assert_eq!(state["status"], "completed", "{state}");
            return;
        }
    }
}

async fn await_terminal_delivery(
    server: &Server,
    db: &rusqlite::Connection,
    parent: &str,
    child_run: &str,
) {
    let mut focus = server.focus(parent).await;
    let delivered = loop {
        let run: Option<String> = db.query_row(
            "SELECT delivered_run_id FROM thread_mailbox WHERE to_thread_id=? AND from_run_id=? AND kind='subagent_terminal'",
            [parent, child_run], |r| r.get(0),
        ).unwrap();
        if let Some(delivered) = run {
            break delivered;
        }
        super::recv(&mut focus).await;
    };
    await_child(server, parent, &delivered).await;
}

#[tokio::test]
async fn native_async_resume_uses_the_selected_child_cut_and_keeps_the_original_receipt() {
    let dir = tempfile::tempdir().unwrap();
    let config = json!({"pricing":{"auto_refresh":false}});
    let server = configure(
        dir.path(),
        config.clone(),
        vec![
            delegate("delegate_async", "executor"),
            done(),
            done(),
            done(),
        ],
    )
    .await;
    let parent = data(server.post("threads", &json!({}))).await;
    let parent = parent["thread_id"].as_str().unwrap();
    let mut focus = server.focus(parent).await;
    data(server.post(
        &format!("threads/{parent}/runs"),
        &json!({"parts":["Delegate"]}),
    ))
    .await;
    segment(&mut focus, "completed").await;
    let db = rusqlite::Connection::open(dir.path().join("data/state.db")).unwrap();
    let (execution, child, original_run): (String, String, String) = db.query_row(
        "SELECT execution_id,child_thread_id,admitted_run_id FROM subagent_executions WHERE parent_thread_id=?",
        [parent], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
    ).unwrap();
    await_child(&server, &child, &original_run).await;
    let child_head = data(server.get(&format!("threads/{child}"))).await;
    let cut = child_head["selected_cut_id"].as_str().unwrap();
    await_terminal_delivery(&server, &db, parent, &original_run).await;
    server.stop().await;

    let resume = turn(
        PartKind::FunctionCall {
            name: "resume_subagent_async".into(),
            provider_call_id: None,
        },
        PartValue::Arguments(
            json!({"name":"executor","task":"Continue work","execution":execution,"cut":cut})
                .to_string(),
        ),
        FinishReason::ToolRequest,
    );
    let server = configure(dir.path(), config, vec![resume, done(), done(), done()]).await;
    let mut focus = server.focus(parent).await;
    data(server.post(
        &format!("threads/{parent}/runs"),
        &json!({"parts":["Resume the child"]}),
    ))
    .await;
    segment(&mut focus, "completed").await;
    let (next, same_thread, next_run, predecessor): (String, String, String, String) = db.query_row(
        "SELECT e.execution_id,e.child_thread_id,e.admitted_run_id,r.predecessor_cut_id
         FROM subagent_executions e JOIN runs r ON r.run_id=e.admitted_run_id WHERE e.resumed_from=?",
        [&execution], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
    ).unwrap();
    assert_ne!(next, execution);
    assert_ne!(next_run, original_run);
    assert_eq!(same_thread, child);
    assert_eq!(predecessor, cut);
    await_child(&server, &child, &next_run).await;
    await_terminal_delivery(&server, &db, parent, &next_run).await;
    server.stop().await;
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "exercise parent and child routing through daemon shutdown in one HTTP fixture"
)]
async fn native_async_child_inherits_explicit_parent_run_model_without_a_registry_fixture() {
    use axum::{Json, Router, extract::State, routing::post};
    let (seen, mut requests) = tokio::sync::mpsc::unbounded_channel::<Value>();
    let route = post(
        |State(seen): State<tokio::sync::mpsc::UnboundedSender<Value>>, Json(body): Json<Value>| async move {
            let messages = body["messages"].to_string();
            let child = messages.contains("Report the child evidence");
            let returned = body["messages"]
                .as_array()
                .unwrap()
                .iter()
                .any(|msg| msg["role"] == "tool");
            seen.send(body).unwrap();
            if child || returned || messages.contains("subagent_terminal") {
                super::accounts::chat_reply(
                    json!({"role":"assistant","content":"completed"}),
                    "stop",
                )
            } else {
                super::accounts::chat_reply(
                    json!({"role":"assistant","tool_calls":[{
                        "index":0,"id":"delegate-fixture","type":"function","function":{
                            "name":"delegate_async", "arguments":json!({"name":"explorer","task":"Report the child evidence"}).to_string()
                        }
                    }]}),
                    "tool_calls",
                )
            }
        },
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}/v1", listener.local_addr().unwrap());
    let peer = tokio::spawn(async move {
        axum::serve(
            listener,
            Router::new()
                .route("/v1/chat/completions", route)
                .with_state(seen),
        )
        .await
        .unwrap();
    });
    let dir = tempfile::tempdir().unwrap();
    fs::write(dir.path().join("owlagent.yaml"), json!({"pricing":{"auto_refresh":false},
        "providers":{"gateway":{"kind":"openai_compatible","base_url":endpoint,"allow_loopback":true}},
        "defaults":{"model":"gateway/global","builtin_subagents":["explorer"]},
        "agents":{"default":{"private_network_access":"allow_local"},
                  "explorer":{"private_network_access":"allow_local"}}
    }).to_string()).unwrap();
    let server = Server::start(dir.path(), CredentialRegistry::open).await;
    let client = owlagent_client::Client::remote(&server.file.url, server.file.api_key.clone())
        .await
        .unwrap();
    client
        .set_key(
            "gateway",
            &owlagent_protocol::KeyInput {
                api_key: "fixture-key".into(),
            },
        )
        .await
        .unwrap();
    let (prompt, model) = ("Async parent", "async-picked");
    let thread = data(server.post("threads", &json!({}))).await;
    let id = thread["thread_id"].as_str().unwrap();
    let input = serde_json::from_value(json!({"expected_config_version":thread["config_version"],"default_model_id":"gateway/thread"})).unwrap();
    client.patch_config(id, &input).await.unwrap();
    let mut focus = server.focus(id).await;
    data(server.post(
        &format!("threads/{id}/runs"),
        &json!({"parts":[prompt],"run_model_id":format!("gateway/{model}")}),
    ))
    .await;
    segment(&mut focus, "completed").await;
    let mut child = 0;
    for _ in 0..3 {
        let request = tokio::time::timeout(super::LIMIT, requests.recv())
            .await
            .expect("parent and child model requests")
            .unwrap();
        assert_eq!(request["model"], model, "{request}");
        let messages = request["messages"].as_array().unwrap();
        child += usize::from(messages.iter().any(|m| {
            m["role"] == "user"
                && m["content"]
                    .to_string()
                    .contains("Report the child evidence")
        }));
    }
    assert_eq!(child, 1);

    let children = data(server.get(&format!("threads/{id}/subagents"))).await;
    let child = children["items"][0]["thread_id"].as_str().unwrap();
    let state = data(server.get(&format!("threads/{child}"))).await;
    assert_eq!(state["config"]["default_model_id"], "gateway/async-picked");
    let runs = data(server.get("runs")).await;
    let child_run = runs
        .as_array()
        .unwrap()
        .iter()
        .find(|run| run["thread_id"] == child)
        .unwrap();
    let child_run = child_run["run_id"].as_str().unwrap();
    await_child(&server, child, child_run).await;
    let db = rusqlite::Connection::open(dir.path().join("data/state.db")).unwrap();
    await_terminal_delivery(&server, &db, id, child_run).await;
    drop(focus);
    server.stop().await;
    peer.abort();
}
