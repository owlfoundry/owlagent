use super::{
    AppClient, CredentialRegistry, LIMIT, Server, data, done, fs, recv, response, send, turn, until,
};
use futures_util::StreamExt;
use owlagent::model::{
    FinishReason, PartKind, PartValue,
    testing::{ScriptedModel, Step, StepBarrier},
};
use owlagent_protocol::{CoordinationPatch, LinkKind, LinkResource, SideEvent, ThreadRole};
use rusqlite::{Connection, params};
use serde_json::{Value, json};
use std::{path::Path, sync::Arc};
use tokio::time::timeout;

async fn native(dir: &Path, config: Value, model: Arc<ScriptedModel>) -> Server {
    fs::write(
        dir.join("owlagent.yaml"),
        serde_json::to_vec(&config).unwrap(),
    )
    .unwrap();
    Server::start(dir, move |root| {
        let registry = CredentialRegistry::open(root)?;
        *registry.fixture.lock().unwrap() = Some(model);
        Ok(registry)
    })
    .await
}

async fn client(server: &Server) -> AppClient {
    AppClient::remote(&server.file.url, server.file.api_key.clone())
        .await
        .unwrap()
}

async fn status(ws: &mut super::Socket, wanted: &str) -> String {
    loop {
        let frame = recv(ws).await;
        if frame["op"] == "focus.approval_state" && frame["status"] == wanted {
            return frame["run_id"].as_str().unwrap().to_owned();
        }
    }
}

fn text(reply: &str) -> Vec<Step> {
    turn(
        PartKind::Text,
        PartValue::Text(reply.into()),
        FinishReason::Stop,
    )
}

fn tool(name: &str, args: &Value) -> Vec<Step> {
    turn(
        PartKind::FunctionCall {
            name: name.into(),
            provider_call_id: None,
        },
        PartValue::Arguments(args.to_string()),
        FinishReason::ToolRequest,
    )
}

fn db(dir: &Path) -> Connection {
    Connection::open(dir.join("data/state.db")).unwrap()
}

#[tokio::test]
async fn coordinator_creates_owned_and_independent_threads_and_posts_inbox() {
    let dir = tempfile::tempdir().unwrap();
    let model = Arc::new(ScriptedModel::from_steps([
        tool("create_worker", &json!({"title":"Owned"})),
        tool("create_thread", &json!({"title":"Independent"})),
        tool(
            "post_to_inbox",
            &json!({"kind":"result","title":"Evidence","message":"Fixture result"}),
        ),
        done(),
    ]));
    let server = native(dir.path(), json!({"pricing":{"auto_refresh":false},"capabilities":{"inbox":true},"projects":{"fixture":{"roots":[dir.path()]}}}), model).await;
    let client = client(&server).await;
    let root = data(server.post(
        "threads",
        &json!({"project_id":"fixture","title":"Coordinator"}),
    ))
    .await;
    let id = root["thread_id"].as_str().unwrap();
    client
        .coordination(
            id,
            &CoordinationPatch {
                role: Some(ThreadRole::Coordinator),
                auto_followup: Some(false),
            },
        )
        .await
        .unwrap();
    let mut summary = server.ws("realtime/ws").await;
    send(
        &mut summary,
        json!({"op":"subscribe","stream":"summary","channel":"inbox"}),
    )
    .await;
    until(&mut summary, "summary.open").await;
    let mut focus = server.focus(id).await;
    response(server.post(
        &format!("threads/{id}/runs"),
        &json!({"parts":["Set up collaboration"]}),
    ))
    .await;
    loop {
        let notice = until(&mut summary, "summary.invalidation").await;
        if notice["kind"] == "inbox" {
            assert_eq!(notice["metadata"]["title"], "Evidence");
            break;
        }
    }
    status(&mut focus, "completed").await;
    let threads = client.threads().await.unwrap();
    let worker = threads
        .iter()
        .find(|t| t.title.as_deref() == Some("Owned"))
        .unwrap();
    assert_eq!(worker.role, ThreadRole::Worker);
    assert_eq!(worker.coordinator_thread_id.as_deref(), Some(id));
    let independent = threads
        .iter()
        .find(|t| t.title.as_deref() == Some("Independent"))
        .unwrap();
    assert_eq!(independent.role, ThreadRole::Ordinary);
    assert_eq!(independent.project_id.as_deref(), Some("fixture"));
    assert!(independent.coordinator_thread_id.is_none());
    let inbox = client.inbox(None).await.unwrap();
    assert_eq!(inbox.unread_count, 1);
    assert_eq!(inbox.items[0].thread_id, id);
    assert!(inbox.items[0].run_id.is_some());
    client
        .read_inbox_item(&inbox.items[0].item_id)
        .await
        .unwrap();
    assert_eq!(client.inbox(None).await.unwrap().unread_count, 0);
    let mut link = LinkResource {
        kind: LinkKind::Url,
        target: "https://example.invalid/progress".into(),
        label: None,
    };
    let first = client.link_thread_resource(id, &link).await.unwrap();
    link.label = Some("Evidence".into());
    assert_eq!(
        client
            .link_thread_resource(id, &link)
            .await
            .unwrap()
            .link_id,
        first.link_id
    );
    assert_eq!(
        client.thread_links(id).await.unwrap()[0].resource.label,
        link.label
    );
    client.unlink_thread_resource(id, &link).await.unwrap();
    assert!(client.thread_links(id).await.unwrap().is_empty());
    drop(focus);
    drop(summary);
    server.stop().await;
}

#[tokio::test]
async fn goal_self_verifies_and_retry_is_fenced_at_first_dispatch() {
    let dir = tempfile::tempdir().unwrap();
    let server = native(
        dir.path(),
        json!({"pricing":{"auto_refresh":false}}),
        Arc::new(ScriptedModel::from_steps([
            text("Work complete"),
            text("Evidence checked\n[GOAL_VERIFIED]"),
            text("Cannot obtain approval\n[GOAL_BLOCKED]"),
            done(),
        ])),
    )
    .await;
    let client = client(&server).await;
    let root = data(server.post("threads", &json!({}))).await;
    let id = root["thread_id"].as_str().unwrap();
    let mut focus = server.focus(id).await;
    let route = format!("threads/{id}/runs");
    response(server.post(
        &route,
        &json!({"parts":["Verify the fixture"],"mode":"goal","max_iterations":2}),
    ))
    .await;
    let first = status(&mut focus, "completed").await;
    let second = status(&mut focus, "completed").await;
    assert_ne!(first, second);
    assert_eq!(
        json!(client.thread(id).await.unwrap().goal.unwrap())["status"],
        "verified"
    );
    let window = client.display(id, None).await.unwrap();
    assert_eq!(window.turns.len(), 1);
    assert_eq!(window.turns[0].run_id, first);
    assert_eq!(window.turns[0].input_excerpt, "Verify the fixture");
    response(server.post(
        &route,
        &json!({"parts":["Demonstrate a blocker"],"mode":"goal"}),
    ))
    .await;
    let blocked = status(&mut focus, "completed").await;
    assert_eq!(
        json!(client.thread(id).await.unwrap().goal.unwrap())["status"],
        "blocked"
    );
    // Emulate recovery of the same authored Run before dispatch, independently
    // of the real provider test's dispatch timing. The selected head stays put.
    let store = db(dir.path());
    store.execute("UPDATE runs SET status='failed',predecessor_cut_id=(SELECT selected_cut_id FROM threads WHERE thread_id=?1),goal_json=NULL WHERE run_id=?2", params![id, blocked]).unwrap();
    assert!(client.retry_run(id, &blocked).await.is_err());
    store.execute("UPDATE runs SET dispatched=0,input_json=json_set(input_json,'$.mode','normal') WHERE run_id=?", [&blocked]).unwrap();
    assert_eq!(
        client.thread(id).await.unwrap().retryable_run_id.as_deref(),
        Some(blocked.as_str())
    );
    let retried = client.retry_run(id, &blocked).await.unwrap();
    assert_ne!(retried.run_id, blocked);
    assert_eq!(status(&mut focus, "completed").await, retried.run_id);
    let thread = client.thread(id).await.unwrap();
    assert!(thread.retryable_run_id.is_none());
    client.clear_context(&thread).await.unwrap();
    let cleared = client.display(id, None).await.unwrap();
    assert_eq!(cleared.history_revision, window.history_revision + 1);
    assert!(cleared.turns.is_empty());
    drop(focus);
    server.stop().await;
}

#[tokio::test]
async fn native_side_turn_does_not_publish_a_run_or_interrupt_main() {
    let dir = tempfile::tempdir().unwrap();
    let (mut barrier, wait) = StepBarrier::pair();
    let model = Arc::new(ScriptedModel::from_steps([
        text("saved main evidence"),
        {
            let mut steps = vec![Step::Pause(wait)];
            steps.extend(text("main finished"));
            steps
        },
        text("side answer"),
    ]));
    let server = native(dir.path(), json!({"pricing":{"auto_refresh":false}}), model).await;
    let client = client(&server).await;
    let root = data(server.post("threads", &json!({}))).await;
    let id = root["thread_id"].as_str().unwrap();
    let mut focus = server.focus(id).await;
    let path = format!("threads/{id}/runs");
    response(server.post(&path, &json!({"parts":["save this question"]}))).await;
    status(&mut focus, "completed").await;
    response(server.post(&path, &json!({"parts":["still running"]}))).await;
    timeout(LIMIT, barrier.arrived()).await.unwrap().unwrap();
    let store = db(dir.path());
    let head = client.thread(id).await.unwrap().selected_cut_id;
    let answer = side_answer(&client, id).await;
    assert_eq!(answer, "side answer");
    assert_eq!(
        store
            .query_row("SELECT count(*) FROM runs", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        2
    );
    assert_eq!(client.thread(id).await.unwrap().selected_cut_id, head);
    assert!(barrier.release());
    status(&mut focus, "completed").await;
    drop(focus);
    server.stop().await;
}

async fn side_answer(client: &AppClient, id: &str) -> String {
    let side = client.side(id, "what was saved?".into()).await.unwrap();
    tokio::pin!(side);
    let mut answer = String::new();
    while let Some(event) = side.next().await {
        match event.unwrap() {
            SideEvent::Text { delta } => answer.push_str(&delta),
            SideEvent::Done => return answer,
            other => panic!("{other:?}"),
        }
    }
    panic!("missing terminal side event")
}

#[cfg(unix)]
mod peer;

#[tokio::test]
async fn only_planned_boot_automatically_drains_a_non_goal_mailbox() {
    let dir = tempfile::tempdir().unwrap();
    let config = json!({"pricing":{"auto_refresh":false}});
    let start = |steps| {
        native(
            dir.path(),
            config.clone(),
            Arc::new(ScriptedModel::from_steps([steps])),
        )
    };
    let server = start(done()).await;
    let root = data(server.post("threads", &json!({}))).await;
    let id = root["thread_id"].as_str().unwrap();
    server.stop().await;
    let store = db(dir.path());
    crate::thread_bus::insert(&store, id, None, "task", "recover explicitly").unwrap();
    let server = start(done()).await;
    let api = client(&server).await;
    assert_eq!(api.thread(id).await.unwrap().pending_mailbox_count, 1);
    assert_eq!(
        store
            .query_row("SELECT count(*) FROM runs", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        0
    );
    let mut focus = server.focus(id).await;
    assert!(api.drain_mailbox(id).await.unwrap().run_id.is_some());
    status(&mut focus, "completed").await;
    drop(focus);
    response(server.post(
        "daemon/shutdown",
        &json!({"expected_instance_id":server.file.instance_id,"planned_restart":true}),
    ))
    .await;
    timeout(LIMIT, server.task).await.unwrap().unwrap().unwrap();
    crate::thread_bus::insert(&store, id, None, "task", "resume on restart").unwrap();
    let (mut barrier, wait) = StepBarrier::pair();
    let mut step = vec![Step::Pause(wait)];
    step.extend(done());
    let server = start(step).await;
    let mut focus = server.focus(id).await;
    timeout(LIMIT, barrier.arrived()).await.unwrap().unwrap();
    assert_eq!(
        client(&server)
            .await
            .thread(id)
            .await
            .unwrap()
            .pending_mailbox_count,
        0
    );
    assert!(!dir.path().join("data/planned-restart").exists());
    assert!(barrier.release());
    status(&mut focus, "completed").await;
    drop(focus);
    drop(store);
    server.stop().await;
}
