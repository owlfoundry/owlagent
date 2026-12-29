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
    let mut focus = server.focus(thread).await;
    let runs = data(server.get("runs")).await;
    if let Some(item) = runs
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["run_id"] == run)
    {
        if item["status"] == "completed" {
            return;
        }
        assert_eq!(item["status"], "running", "{item}");
    }
    loop {
        let state = until(&mut focus, "focus.approval_state").await;
        if state["run_id"] == run && state["status"] != "running" {
            assert_eq!(state["status"], "completed", "{state}");
            return;
        }
    }
}

#[tokio::test]
async fn native_async_resume_uses_the_selected_child_cut_and_keeps_the_original_receipt() {
    let dir = tempfile::tempdir().unwrap();
    let config = json!({"pricing":{"auto_refresh":false}});
    let server = configure(
        dir.path(),
        config.clone(),
        vec![delegate("delegate_async", "executor"), done(), done()],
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
    let server = configure(dir.path(), config, vec![resume, done(), done()]).await;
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
    server.stop().await;
}
