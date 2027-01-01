use super::{
    AppClient, CredentialRegistry, LIMIT, Server, data, done, fs, recv, response, send, turn, until,
};
use futures_util::StreamExt;
use owlagent::model::{
    FinishReason, PartKind, PartValue,
    testing::{ScriptedModel, Step, StepBarrier},
};
use owlagent_protocol::{
    CoordinationPatch, CoordinationRole, LinkKind, LinkResource, SideEvent, ThreadRole,
};
use rusqlite::{Connection, params};
use serde_json::{Value, json};
use std::{path::Path, sync::Arc, time::Duration};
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

pub(super) fn db(dir: &Path) -> Connection {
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
                expected_metadata_version: root["metadata_version"].as_u64().unwrap(),
                role: Some(CoordinationRole::Coordinator),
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
    assert_demotion_conflicts(&server, &client, id).await;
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

async fn assert_demotion_conflicts(server: &Server, client: &owlagent_client::Client, id: &str) {
    let url = server.url(&format!("threads/{id}"));
    let version = client.thread(id).await.unwrap().metadata_version;
    let patch = |input: Value| {
        server
            .client
            .patch(&url)
            .bearer_auth(&server.file.api_key)
            .json(&input)
    };
    let stale = patch(json!({"expected_metadata_version":version-1,"auto_followup":true}))
        .send()
        .await
        .unwrap();
    assert_eq!(stale.status(), 409);
    let restricted = patch(json!({"expected_metadata_version":version,"role":"worker"}))
        .send()
        .await
        .unwrap();
    assert_eq!(restricted.status(), 422);
    let demotion = patch(json!({"expected_metadata_version":version,"role":"ordinary"}))
        .send()
        .await
        .unwrap();
    assert_eq!(demotion.status(), 409);
    assert!(demotion.text().await.unwrap().contains("owned Workers"));
    assert_eq!(client.thread(id).await.unwrap().metadata_version, version);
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
#[expect(
    clippy::too_many_lines,
    reason = "exercise successive revisions and late markers on the same Goal"
)]
async fn edited_goal_rejects_stale_markers_and_keeps_the_winning_objective_file() {
    let dir = tempfile::tempdir().unwrap();
    let (mut old, pause_old) = StepBarrier::pair();
    let (mut new, pause_new) = StepBarrier::pair();
    let (mut final_turn, pause_final) = StepBarrier::pair();
    let scripted = |pause, answer| {
        let mut steps = vec![Step::Pause(pause)];
        steps.extend(text(answer));
        steps
    };
    let model = Arc::new(ScriptedModel::from_steps([
        text("Initial work"),
        scripted(
            pause_old,
            "Only the old objective was checked\n[GOAL_VERIFIED]",
        ),
        scripted(pause_new, "Only one change was checked\n[GOAL_VERIFIED]"),
        scripted(pause_final, "Both changes were checked\n[GOAL_VERIFIED]"),
    ]));
    let server = native(
        dir.path(),
        json!({"pricing":{"auto_refresh":false}}),
        model.clone(),
    )
    .await;
    let api = client(&server).await;
    let thread = data(server.post("threads", &json!({}))).await;
    let id = thread["thread_id"].as_str().unwrap();
    let mut focus = server.focus(id).await;
    let objective = |first, last| {
        format!(
            "Check {first} A\nKeep the existing evidence from the fixture and review all prior acceptance criteria independently.\nCheck {last} B"
        )
    };
    let admitted = data(server.post(
        &format!("threads/{id}/runs"),
        &json!({
            "parts":[objective("old", "old")], "mode":"goal", "max_iterations":5
        }),
    ))
    .await;
    let gid = &admitted["goal"]["goal_id"];
    assert!(gid.is_string());
    status(&mut focus, "completed").await;
    timeout(LIMIT, old.arrived()).await.unwrap().unwrap();
    let patch = |objective: &str, revision| {
        server.client.patch(server.url(&format!("threads/{id}/goal")))
        .bearer_auth(&server.file.api_key)
        .json(&json!({"objective":objective,"expected_goal_id":gid,"expected_revision":revision,"notify":false}))
    };
    let revision_two = objective("current", "old");
    let result = patch(&revision_two, 1).send().await.unwrap();
    assert_eq!(result.status(), 200);
    assert_eq!(result.json::<Value>().await.unwrap()["notified"], false);
    let conflict = patch("Losing objective", 1).send().await.unwrap();
    assert_eq!(conflict.status(), 409);
    let conflict = conflict.json::<Value>().await.unwrap();
    assert_eq!(conflict["goal"]["revision"], 2);
    assert_eq!(conflict["goal"]["objective"], revision_two);
    assert_eq!(
        fs::read_to_string(
            dir.path()
                .join("data/threads")
                .join(id)
                .join("attachments/goal.md")
        )
        .unwrap(),
        revision_two
    );
    assert!(old.release());
    let stale_run = status(&mut focus, "completed").await;
    timeout(LIMIT, new.arrived()).await.unwrap().unwrap();
    let observed: String = db(dir.path())
        .query_row(
            "SELECT goal_json FROM runs WHERE run_id=?",
            [&stale_run],
            |row| row.get(0),
        )
        .unwrap();
    let observed: Value = serde_json::from_str(&observed).unwrap();
    assert_eq!(observed["status"], "waiting");
    assert_eq!(observed["delivered_revision"], 1);
    let revision_three = objective("current", "current");
    assert_eq!(
        patch(&revision_three, 2).send().await.unwrap().status(),
        200
    );
    assert!(new.release());
    status(&mut focus, "completed").await;
    timeout(LIMIT, final_turn.arrived()).await.unwrap().unwrap();
    let requests = model.received();
    let prepared = &requests.last().unwrap().0;
    let messages = serde_json::to_value(&prepared.history().messages).unwrap();
    let parts = messages.as_array().unwrap().last().unwrap()["request"]["parts"]
        .as_array()
        .unwrap();
    let guidance = parts.last().unwrap()["continuation"]["context"][0]["text"]
        .as_str()
        .unwrap();
    assert!(
        guidance.contains(&format!(
            "Work toward this objective: {}",
            serde_json::to_string(&revision_three).unwrap()
        )),
        "{guidance}"
    );
    assert!(!guidance.contains("Full objective:"));
    assert!(final_turn.release());
    status(&mut focus, "completed").await;
    let goal = api.thread(id).await.unwrap().goal.unwrap();
    assert_eq!(goal.revision, 3);
    assert_eq!(goal.delivered_revision, Some(3));
    assert_eq!(goal.status, owlagent_protocol::GoalStatus::Verified);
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
            SideEvent::Admission(receipt) => assert!(receipt.accepted),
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

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "the same Coordinator and Worker span all waiting Goal transitions"
)]
async fn waiting_coordinator_keeps_goal_through_user_guidance_and_drain_then_verifies_report() {
    let dir = tempfile::tempdir().unwrap();
    let config =
        json!({"pricing":{"auto_refresh":false},"projects":{"fixture":{"roots":[dir.path()]}}});
    let server = native(
        dir.path(),
        config.clone(),
        Arc::new(ScriptedModel::from_steps([
            tool("create_worker", &json!({"title":"Verifier"})),
            done(),
        ])),
    )
    .await;
    let root = data(server.post("threads", &json!({"project_id":"fixture"}))).await;
    let id = root["thread_id"].as_str().unwrap();
    let route = format!("threads/{id}/runs");
    client(&server)
        .await
        .coordination(
            id,
            &CoordinationPatch {
                expected_metadata_version: root["metadata_version"].as_u64().unwrap(),
                role: Some(CoordinationRole::Coordinator),
                auto_followup: None,
            },
        )
        .await
        .unwrap();
    let mut focus = server.focus(id).await;
    response(server.post(&route, &json!({"parts":["Create the Worker"]}))).await;
    status(&mut focus, "completed").await;
    let worker = client(&server)
        .await
        .threads()
        .await
        .unwrap()
        .into_iter()
        .find(|t| t.role == ThreadRole::Worker)
        .unwrap()
        .thread_id;
    drop(focus);
    server.stop().await;

    let (mut barrier, pause) = StepBarrier::pair();
    let mut report = vec![Step::Pause(pause)];
    report.extend(tool("send_thread_message", &json!({"thread_id":id,"kind":"report","message":"Reviewed the fixture and verified the evidence"})));
    let server = native(
        dir.path(),
        config,
        Arc::new(ScriptedModel::from_steps([
            report,
            text("Waiting for the Worker before verification."),
            text("The Worker is checking the evidence."),
            text("I recorded the owner's guidance."),
            text("I read the mailbox without advancing verification."),
            done(),
            text("The Worker verified the evidence.\n[GOAL_VERIFIED]"),
        ])),
    )
    .await;
    let api = client(&server).await;
    let mut focus = server.focus(id).await;
    let mut worker_focus = server.focus(&worker).await;
    response(server.post(
        &format!("threads/{worker}/runs"),
        &json!({"parts":["Check evidence"]}),
    ))
    .await;
    timeout(LIMIT, barrier.arrived()).await.unwrap().unwrap();
    response(server.post(&route, &json!({"parts":["End this Goal"],"mode":"goal"}))).await;
    let waiting = status(&mut focus, "completed").await;
    response(server.post(&format!("{route}/{waiting}/cancel"), &json!({}))).await;
    assert_eq!(
        api.thread(id).await.unwrap().goal.unwrap().status,
        owlagent_protocol::GoalStatus::UnverifiedStop
    );
    response(server.post(&route, &json!({"parts":["Verify evidence"],"mode":"goal"}))).await;
    status(&mut focus, "completed").await;
    assert_waiting_goal(&api, id).await;
    let stale = server
        .post(&format!("{route}/{waiting}/cancel"), &json!({}))
        .send()
        .await
        .unwrap();
    assert_eq!(stale.status(), 409);
    let before = api.thread(id).await.unwrap();
    let schedule = data(server.post(
        "schedules",
        &json!({
            "name":"Do not replace the Goal", "prompt":"Scheduled input", "enabled":true,
            "target":{"mode":"thread","thread_id":id}, "rule":{"kind":"interval","seconds":3600}
        }),
    ))
    .await;
    let schedule = schedule["schedule_id"].as_str().unwrap();
    let receipt = data(server.post(&format!("schedules/{schedule}/run"), &json!({}))).await;
    let manual = receipt["occurrence_id"].as_str().unwrap();
    let store = db(dir.path());
    timeout(LIMIT, async {
        loop {
            let outcome: Option<String> = store
                .query_row(
                    "SELECT outcome FROM schedule_runs WHERE occurrence_id=?",
                    [manual],
                    |r| r.get(0),
                )
                .unwrap();
            if let Some(outcome) = outcome {
                assert_eq!(outcome, "target_busy");
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    store
        .execute(
            "UPDATE schedules SET next_at=unixepoch() WHERE schedule_id=?",
            [schedule],
        )
        .unwrap();
    // Updating a separate schedule wakes the timer without editing the due slot.
    data(server.post(
        "schedules",
        &json!({
            "name":"Wake scheduler", "prompt":"Unused", "enabled":false,
            "target":{"mode":"new_thread"}, "rule":{"kind":"interval","seconds":3600}
        }),
    ))
    .await;
    timeout(LIMIT, async {
        loop {
            let skipped: u32 = store.query_row("SELECT count(*) FROM schedule_runs WHERE schedule_id=?1
                AND status='skipped' AND outcome='target_busy' AND (occurrence_id=?2 OR trigger='timer')",
                params![schedule,manual], |r|r.get(0)).unwrap();
            if skipped == 2 { break; }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }).await.unwrap();
    assert_eq!(api.thread(id).await.unwrap().goal, before.goal);
    let cancel_route = format!("threads/{id}/cancel-goal");
    let stale_cancel = server.post(&cancel_route, &json!({"expected_continuation_id":waiting}));
    assert_eq!(stale_cancel.send().await.unwrap().status(), 409);
    let replacement = server.post(
        &route,
        &json!({"parts":["Do not replace this Goal"],"mode":"goal"}),
    );
    assert_eq!(replacement.send().await.unwrap().status(), 409);
    let compact = server
        .post(&format!("threads/{id}/compact"), &json!({}))
        .send()
        .await
        .unwrap();
    assert_eq!(compact.status(), 409);
    let after = api.thread(id).await.unwrap();
    assert_eq!(after.goal, before.goal);
    assert_eq!(after.selected_cut_id, before.selected_cut_id);

    let guided = data(server.post(&route, &json!({"parts":["Use the fixture result"]}))).await;
    assert_eq!(guided["goal"]["objective"], "Verify evidence");
    assert_eq!(
        guided["goal"]["goal_id"].as_str(),
        before.goal.as_ref().unwrap().goal_id.as_deref()
    );
    assert_eq!(guided["goal"]["status"], "running");
    status(&mut focus, "completed").await;
    assert_waiting_goal(&api, id).await;

    crate::thread_bus::insert(
        &store,
        id,
        None,
        "task",
        "Note this while the Worker is active",
    )
    .unwrap();
    let explicit = api.drain_mailbox(id).await.unwrap().run_id.unwrap();
    assert_eq!(status(&mut focus, "completed").await, explicit);
    assert_waiting_goal(&api, id).await;

    assert!(barrier.release());
    let worker_run = status(&mut worker_focus, "completed").await;
    let verified = status(&mut focus, "completed").await;
    let thread = api.thread(id).await.unwrap();
    let goal = thread.goal.as_ref().unwrap();
    assert_eq!(goal.status, owlagent_protocol::GoalStatus::Verified);
    assert_eq!(goal.iteration, 2);
    let exact = thread.selected_cut_id.as_deref().unwrap_or(&verified);
    let terminal_cancel = server.post(&cancel_route, &json!({"expected_continuation_id":exact}));
    assert_eq!(terminal_cancel.send().await.unwrap().status(), 409);
    assert_eq!(api.thread(id).await.unwrap().goal.as_ref(), Some(goal));
    let report: (String, String) = store
        .query_row(
            "SELECT kind,delivered_run_id FROM thread_mailbox WHERE from_run_id=?",
            [&worker_run],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(report, ("report".to_owned(), verified.clone()));
    let cleared = api.clear_context(&thread).await.unwrap();
    assert!(cleared.goal.is_none());
    assert!(api.thread(id).await.unwrap().goal.is_none());
    // The Goal snapshot remains on the historical Run; projection is fenced by revision.
    let old: String = store
        .query_row(
            "SELECT goal_json FROM runs WHERE run_id=?",
            [&verified],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&old).unwrap()["status"],
        "verified"
    );
    drop(focus);
    drop(worker_focus);
    drop(store);
    server.stop().await;
}

async fn assert_waiting_goal(client: &AppClient, id: &str) {
    let goal = client.thread(id).await.unwrap().goal.unwrap();
    assert_eq!(goal.objective, "Verify evidence");
    assert_eq!(goal.status, owlagent_protocol::GoalStatus::Waiting);
    assert_eq!(goal.iteration, 1);
}

#[tokio::test]
async fn cancelling_side_releases_the_slot_before_a_replacement_request() {
    let dir = tempfile::tempdir().unwrap();
    let (mut barrier, pause) = StepBarrier::pair();
    let model = Arc::new(ScriptedModel::from_steps([
        vec![Step::Pause(pause)],
        text("replacement answer"),
    ]));
    let server = native(dir.path(), json!({"pricing":{"auto_refresh":false}}), model).await;
    let api = client(&server).await;
    let thread = data(server.post("threads", &json!({}))).await;
    let id = thread["thread_id"].as_str().unwrap();
    let original_id = uuid::Uuid::new_v4().to_string();
    let unrelated_id = uuid::Uuid::new_v4().to_string();
    let original = api
        .side_stream(
            id,
            owlagent_protocol::SidePrompt {
                question: "hold this side turn".into(),
                side_id: None,
                request_id: Some(original_id.clone()),
                acp_ancestry: None,
            },
        )
        .await
        .unwrap();
    tokio::pin!(original);
    assert!(matches!(
        original.next().await.unwrap().unwrap(),
        SideEvent::Admission(_)
    ));
    timeout(LIMIT, barrier.arrived()).await.unwrap().unwrap();
    api.cancel_side_request(id, unrelated_id.clone())
        .await
        .unwrap();
    assert!(
        api.side(id, "the first client still owns the slot".into())
            .await
            .is_err()
    );
    api.cancel_side_request(id, original_id).await.unwrap();
    assert!(
        api.side_stream(
            id,
            owlagent_protocol::SidePrompt {
                question: "a POST arriving after its own cancellation".into(),
                side_id: None,
                request_id: Some(unrelated_id),
                acp_ancestry: None,
            }
        )
        .await
        .is_err()
    );
    assert_eq!(side_answer(&api, id).await, "replacement answer");
    assert!(matches!(
        original.next().await.unwrap().unwrap(),
        SideEvent::Cancelled
    ));
    assert!(!barrier.release());
    server.stop().await;
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "exercise a committed Worker cut across daemon instances"
)]
async fn restart_recovers_worker_after_a_crash_before_the_successor_cut() {
    let dir = tempfile::tempdir().unwrap();
    let config =
        json!({"pricing":{"auto_refresh":false},"projects":{"fixture":{"roots":[dir.path()]}}});
    let start = |steps| {
        native(
            dir.path(),
            config.clone(),
            Arc::new(ScriptedModel::from_steps(steps)),
        )
    };
    let server = start(vec![
        tool("create_worker", &json!({"title":"Worker fixture"})),
        done(),
    ])
    .await;
    let api = client(&server).await;
    let thread = data(server.post("threads", &json!({"project_id":"fixture"}))).await;
    let owner = thread["thread_id"].as_str().unwrap();
    api.coordination(
        owner,
        &CoordinationPatch {
            expected_metadata_version: 1,
            role: Some(CoordinationRole::Coordinator),
            auto_followup: Some(false),
        },
    )
    .await
    .unwrap();
    let mut focus = server.focus(owner).await;
    data(server.post(
        &format!("threads/{owner}/runs"),
        &json!({"parts":["Create a Worker"]}),
    ))
    .await;
    status(&mut focus, "completed").await;
    let worker = api
        .threads()
        .await
        .unwrap()
        .into_iter()
        .find(|t| t.role == ThreadRole::Worker)
        .unwrap()
        .thread_id;
    drop(focus);
    server.stop().await;

    let (mut barrier, wait) = StepBarrier::pair();
    let mut step = vec![Step::Pause(wait)];
    step.extend(done());
    let server = start(vec![step]).await;
    let mut focus = server.focus(&worker).await;
    data(server.post(
        &format!("threads/{worker}/runs"),
        &json!({"parts":["Work before the crash"]}),
    ))
    .await;
    timeout(LIMIT, barrier.arrived()).await.unwrap().unwrap();
    let crash = dir.path().join("crash.db");
    {
        let store = db(dir.path());
        assert_eq!(
            store
                .query_row(
                    "SELECT count(*) FROM restart_handoffs WHERE state='watching'",
                    [],
                    |row| row.get::<_, usize>(0)
                )
                .unwrap(),
            1
        );
        // Capture the committed ReadyForModel cut without killing an in-process test daemon.
        store
            .execute("VACUUM INTO ?", [crash.to_str().unwrap()])
            .unwrap();
    }
    assert!(barrier.release());
    status(&mut focus, "completed").await;
    drop(focus);
    server.stop().await;
    fs::copy(crash, dir.path().join("data/state.db")).unwrap();
    // Model a second crash after reserving a successor, before it publishes a cut.
    db(dir.path()).execute_batch(
        "UPDATE runs SET status='failed',ended_at='first-crash' WHERE run_id IN (SELECT run_id FROM restart_handoffs WHERE state='watching');
         UPDATE threads SET writer_epoch=writer_epoch+1 WHERE role='worker';
         INSERT INTO runs(run_id,thread_id,instance_id,writer_epoch,composition_digest,predecessor_cut_id,status,started_at)
         SELECT 'second-crash',thread_id,instance_id,writer_epoch+1,composition_digest,latest_cut_id,'running','second-crash'
         FROM runs WHERE run_id IN (SELECT run_id FROM restart_handoffs WHERE state='watching');",
    ).unwrap();

    let (mut resumed, wait) = StepBarrier::pair();
    let mut step = vec![Step::Pause(wait)];
    step.extend(done());
    let server = start(vec![step]).await;
    let mut focus = server.focus(&worker).await;
    timeout(LIMIT, resumed.arrived()).await.unwrap().unwrap();
    assert_eq!(
        client(&server)
            .await
            .thread(owner)
            .await
            .unwrap()
            .pending_mailbox_count,
        0
    );
    assert!(resumed.release());
    status(&mut focus, "completed").await;
    let store = db(dir.path());
    let notices = crate::thread_bus::pending(&store, owner).unwrap();
    assert_eq!(notices.len(), 1);
    let notice: Value = serde_json::from_str(&notices[0].text()).unwrap();
    assert_eq!(notice["meta"][&worker]["status"], "completed");
    drop(focus);
    drop(store);
    server.stop().await;
}

#[tokio::test]
async fn settling_recovery_before_its_first_cut_retires_the_predecessor() {
    let dir = tempfile::tempdir().unwrap();
    let start = |steps| {
        native(
            dir.path(),
            json!({"pricing":{"auto_refresh":false}}),
            Arc::new(ScriptedModel::from_steps(steps)),
        )
    };
    let (mut barrier, wait) = StepBarrier::pair();
    let mut step = vec![Step::Pause(wait)];
    step.extend(done());
    let server = start(vec![step]).await;
    let thread = data(server.post("threads", &json!({}))).await;
    let id = thread["thread_id"].as_str().unwrap();
    let mut focus = server.focus(id).await;
    let run = data(server.post(
        &format!("threads/{id}/runs"),
        &json!({"parts":["Remember this cut"]}),
    ))
    .await;
    let run = run["run_id"].as_str().unwrap();
    timeout(LIMIT, barrier.arrived()).await.unwrap().unwrap();
    let crash = dir.path().join("handoff.db");
    db(dir.path())
        .execute("VACUUM INTO ?", [crash.to_str().unwrap()])
        .unwrap();
    assert!(barrier.release());
    status(&mut focus, "completed").await;
    drop(focus);
    server.stop().await;
    fs::copy(crash, dir.path().join("data/state.db")).unwrap();
    let state = db(dir.path());
    // The paused fixture had already entered the model call. Make the captured
    // state represent the earlier crash, after the cut but before provider admission.
    state
        .execute("DELETE FROM generation_admissions WHERE run_id=?", [run])
        .unwrap();
    state
        .execute("UPDATE runs SET dispatched=0 WHERE run_id=?", [run])
        .unwrap();
    state
        .execute_batch(
            "CREATE TRIGGER fail_successor_cut BEFORE UPDATE OF selected_cut_id ON threads
         WHEN OLD.selected_cut_id IS NOT NULL
         BEGIN SELECT RAISE(ABORT, 'injected checkpoint write failure'); END;",
        )
        .unwrap();
    let server = start(vec![]).await;
    timeout(LIMIT, async {
        while !state
            .prepare(
                "SELECT 1 FROM runs WHERE thread_id=?1 AND run_id<>?2 AND ended_at IS NOT NULL",
            )
            .unwrap()
            .exists([id, run])
            .unwrap()
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("recovery successor did not settle");
    let settled: (String, Option<String>) = state
        .query_row(
            "SELECT status,latest_cut_id FROM runs WHERE thread_id=?1 AND run_id<>?2",
            [id, run],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(settled, ("failed".to_owned(), None));
    let handoff: String = state
        .query_row(
            "SELECT state FROM restart_handoffs WHERE run_id=?",
            [run],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(handoff, "consumed");
    assert!(
        !state
            .query_row(crate::retention::BUSY, [id], |row| row.get::<_, bool>(0))
            .unwrap()
    );
    state
        .execute_batch("DROP TRIGGER fail_successor_cut")
        .unwrap();
    server.stop().await;
    let server = start(vec![]).await;
    let runs: u64 = state
        .query_row("SELECT count(*) FROM runs WHERE thread_id=?", [id], |row| {
            row.get(0)
        })
        .unwrap();
    assert_eq!(runs, 2, "startup must not create another successor");
    server.stop().await;
}

#[tokio::test]
async fn inbox_cursor_survives_read_changes() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::start(dir.path(), CredentialRegistry::open).await;
    let thread = data(server.post("threads", &json!({}))).await;
    let thread = thread["thread_id"].as_str().unwrap();
    let api = client(&server).await;
    for title in ["one", "two", "three"] {
        data(server.post(
            &format!("threads/{thread}/inbox"),
            &json!({"kind":"result","title":title,"message":"fixture"}),
        ))
        .await;
    }
    let all = api.inbox(None).await.unwrap();
    let first = api.inbox(Some(1)).await.unwrap();
    let cursor = first.before.as_deref().unwrap();
    assert_eq!(first.items[0].item_id, all.items[0].item_id);
    let zero_limit = api.inbox(Some(0)).await.unwrap();
    assert_eq!(zero_limit.items.len(), 1);
    assert_eq!(zero_limit.items[0].item_id, first.items[0].item_id);
    assert_eq!(zero_limit.before.as_deref(), Some(cursor));
    api.read_inbox_item(cursor).await.unwrap();
    let second = api.inbox_before(Some(2), Some(cursor)).await.unwrap();
    assert_eq!(second.unread_count, 2);
    assert!(second.before.is_none());
    assert!(
        second
            .items
            .iter()
            .zip(&all.items[1..])
            .all(|(a, b)| a.item_id == b.item_id)
    );
    assert_eq!(second.items.len(), 2);
    server.stop().await;
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "compare all three roles in the same project topology"
)]
async fn independent_thread_visibility_pages_across_projects_and_fences_workers() {
    use crate::thread_bus::{CreateChat, Source, ThreadBus};
    let dir = tempfile::tempdir().unwrap();
    let a = dir.path().join("a");
    let b = dir.path().join("b");
    fs::create_dir(&a).unwrap();
    fs::create_dir(&b).unwrap();
    fs::write(
        dir.path().join("owlagent.yaml"),
        json!({"projects":{"a":{"roots":[a]},"b":{"roots":[b]}}}).to_string(),
    )
    .unwrap();
    let (server, app) = Server::inspected(dir.path()).await;
    let api = client(&server).await;
    let coord =
        data(server.post("threads", &json!({"project_id":"a","title":"Coordinator"}))).await;
    let cid = coord["thread_id"].as_str().unwrap();
    let coord = api
        .coordination(
            cid,
            &CoordinationPatch {
                expected_metadata_version: coord["metadata_version"].as_u64().unwrap(),
                role: Some(CoordinationRole::Coordinator),
                auto_followup: None,
            },
        )
        .await
        .unwrap();
    let worker = data(server.post(
        &format!("threads/{cid}/workers"),
        &json!({"expected_metadata_version":coord.metadata_version}),
    ))
    .await;
    let wid = worker["thread_id"].as_str().unwrap();
    let remote = data(server.post("threads", &json!({"project_id":"b","title":"Remote"}))).await;
    let rid = remote["thread_id"].as_str().unwrap();
    let store = db(dir.path());
    for (id, run) in [(cid, "coord-run"), (wid, "worker-run"), (rid, "remote-run")] {
        store.execute("INSERT INTO runs(run_id,thread_id,instance_id,writer_epoch,composition_digest,status,started_at) SELECT ?1,thread_id,'test',writer_epoch,'fixture','running','now' FROM threads WHERE thread_id=?2", params![run,id]).unwrap();
    }
    let source = |thread: &str, run: &str| Source {
        thread: thread.into(),
        run: run.into(),
    };
    let list = |source, args| ThreadBus::list(&app, source, serde_json::from_value(args).unwrap());
    let page = list(
        source(cid, "coord-run"),
        json!({"project_id":"b","limit":1}),
    )
    .await
    .unwrap();
    assert_eq!(page["threads"][0]["thread_id"], rid);
    assert!(page["next_cursor"].is_null());
    assert_eq!(
        ThreadBus::get(&app, source(rid, "remote-run"), cid.into())
            .await
            .unwrap()["thread_id"],
        cid
    );
    assert!(
        ThreadBus::get(&app, source(wid, "worker-run"), rid.into())
            .await
            .is_err()
    );
    assert!(
        ThreadBus::stop(
            &app,
            source(cid, "coord-run"),
            rid.into(),
            "old-receipt".into()
        )
        .await
        .is_err()
    );
    assert!(
        ThreadBus::stop(
            &app,
            source(wid, "worker-run"),
            cid.into(),
            "coord-run".into()
        )
        .await
        .is_err()
    );
    let intent = || CreateChat {
        worker: false,
        coordinator: false,
        project: None,
        explicit_project: true,
        title: Some("Personal Created".into()),
        agent: None,
        model: None,
        task: Some("Start without an available model".into()),
    };
    assert!(
        ThreadBus::create(&app, source(wid, "worker-run"), intent())
            .await
            .is_err()
    );
    let created = ThreadBus::create(&app, source(rid, "remote-run"), intent())
        .await
        .unwrap();
    assert_eq!(created["admitted"], false);
    let created_id = created["thread_id"].as_str().unwrap();
    assert_eq!(created["thread_url"], format!("/threads/{created_id}"));
    let personal = list(
        source(cid, "coord-run"),
        json!({"projectless":true,"query":"Personal Created"}),
    )
    .await
    .unwrap();
    assert_eq!(personal["threads"][0]["thread_id"], created_id);
    store
        .execute(
            "UPDATE runs SET status='failed',ended_at='now' WHERE instance_id='test'",
            [],
        )
        .unwrap();
    drop(store);
    drop(app);
    server.stop().await;
}

#[tokio::test]
async fn completed_side_request_cannot_reuse_its_turn_or_cancel_a_successor() {
    use owlagent_protocol::{SideCancel, SidePrompt};
    let dir = tempfile::tempdir().unwrap();
    let (mut barrier, pause) = StepBarrier::pair();
    let mut next = vec![Step::Pause(pause)];
    next.extend(text("next answer"));
    let model = Arc::new(ScriptedModel::from_steps([text("first answer"), next]));
    let server = native(dir.path(), json!({"pricing":{"auto_refresh":false}}), model).await;
    let api = client(&server).await;
    let thread = data(server.post("threads", &json!({}))).await;
    let id = thread["thread_id"].as_str().unwrap();
    let request = uuid::Uuid::new_v4().to_string();
    let first = api
        .side_stream(
            id,
            SidePrompt {
                question: "first".into(),
                side_id: None,
                request_id: Some(request.clone()),
                acp_ancestry: None,
            },
        )
        .await
        .unwrap();
    tokio::pin!(first);
    let Some(Ok(SideEvent::Admission(first_receipt))) = first.next().await else {
        panic!("missing first admission")
    };
    let first_turn = first_receipt.turn_id.unwrap();
    assert_ne!(first_turn, request);
    while let Some(event) = first.next().await {
        if matches!(event.unwrap(), SideEvent::Done) {
            break;
        }
    }
    let followup = |request_id| SidePrompt {
        question: "follow-up".into(),
        side_id: Some(first_receipt.side_id.clone()),
        request_id: Some(request_id),
        acp_ancestry: None,
    };
    assert!(api.side_stream(id, followup(request)).await.is_err());
    let next = api
        .side_stream(id, followup(uuid::Uuid::new_v4().to_string()))
        .await
        .unwrap();
    tokio::pin!(next);
    let Some(Ok(SideEvent::Admission(second))) = next.next().await else {
        panic!("missing second admission")
    };
    assert_eq!(second.side_id, first_receipt.side_id);
    assert_ne!(second.turn_id.as_deref(), Some(first_turn.as_str()));
    timeout(LIMIT, barrier.arrived()).await.unwrap().unwrap();
    api.cancel_side_turn(
        id,
        SideCancel {
            side_id: Some(first_receipt.side_id),
            turn_id: first_turn,
        },
    )
    .await
    .unwrap();
    assert!(barrier.release());
    let mut answer = String::new();
    while let Some(event) = next.next().await {
        match event.unwrap() {
            SideEvent::Text { delta } => answer.push_str(&delta),
            SideEvent::Done => break,
            other => panic!("unexpected event {other:?}"),
        }
    }
    assert_eq!(answer, "next answer");
    server.stop().await;
}
