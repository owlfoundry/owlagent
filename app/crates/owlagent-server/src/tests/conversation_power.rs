use super::{
    AppClient, CredentialRegistry, FinishReason, LIMIT, PartKind, PartValue, ScriptedModel, Server,
    Step, StepBarrier, data, fs, segment, timeout, turn,
};
use owlagent_protocol::{BranchPoints, CoordinationPatch, CoordinationRole, CreateWorker, Thread};
use serde_json::{Value, json};
use std::{path::Path, sync::Arc, time::Duration};

fn text(value: &str) -> Vec<Step> {
    turn(
        PartKind::Text,
        PartValue::Text(value.into()),
        FinishReason::Stop,
    )
}

async fn configured(
    dir: &Path,
    config: Value,
    model: Arc<ScriptedModel>,
) -> (Server, AppClient, crate::http::Shared) {
    fs::write(
        dir.join("owlagent.yaml"),
        serde_json::to_vec(&config).unwrap(),
    )
    .unwrap();
    crate::validate_configuration(&dir.join("owlagent.yaml"))
        .expect("valid conversation fixture config");
    let (tx, rx) = tokio::sync::oneshot::channel();
    let server = Server::launch(
        dir,
        move |root| {
            let registry = CredentialRegistry::open(root)?;
            *registry.fixture.lock().unwrap() = Some(model);
            Ok(registry)
        },
        Some(tx),
    )
    .await;
    let client = AppClient::remote(&server.file.url, server.file.api_key.clone())
        .await
        .unwrap();
    (server, client, rx.await.unwrap())
}

async fn root(server: &Server, config: Value) -> Thread {
    serde_json::from_value(data(server.post("threads", &config)).await).unwrap()
}

async fn chat(server: &Server, id: &str, prompt: &str) -> Value {
    chat_parts(server, id, json!([prompt])).await
}

async fn chat_parts(server: &Server, id: &str, parts: Value) -> Value {
    let mut socket = server.focus(id).await;
    let run = data(server.post(&format!("threads/{id}/runs"), &json!({"parts":parts}))).await;
    let (_, settled) = segment(&mut socket, "completed").await;
    assert_eq!(settled["run_id"], run["run_id"]);
    settled
}

async fn ledger_status(app: &crate::http::Shared, run: &str, purpose: &'static str) -> String {
    use rusqlite::OptionalExtension;
    timeout(LIMIT,async {
        loop {
            let run=run.to_owned();
            if let Some(status)=app.db.read(move |db| {
                Ok(db.query_row("SELECT status FROM auxiliary_jobs WHERE source_run_id=? AND purpose=? AND ended_at IS NOT NULL",rusqlite::params![run,purpose],|r|r.get::<_,String>(0)).optional()?)
            }).await.unwrap() { return status; }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }).await.expect("auxiliary job did not settle")
}

#[tokio::test]
async fn historical_branch_and_edit_select_only_the_retained_prefix() {
    let dir = tempfile::tempdir().unwrap();
    let mut profile = owlagent::model::testing::fixture_profile();
    profile.capabilities.media_bytes = owlagent::model::Support::Yes;
    profile.capabilities.document_mime = Some(["text/plain".to_owned()].into());
    let model = Arc::new(
        ScriptedModel::from_steps([
            text("RetainedAnswer"),
            text("DiscardedAnswer"),
            text("ReplacementAnswer"),
            text("ForkAnswer"),
        ])
        .with_profile(profile),
    );
    let (server, client, _) =
        configured(dir.path(), json!({"auto_chat_title":false}), model.clone()).await;
    let id = root(&server, json!({})).await.thread_id;
    let upload = data(
        server
            .post(
                &format!("threads/{id}/attachments?filename=note.txt&media_type=text%2Fplain"),
                &json!(null),
            )
            .body("retained attachment bytes"),
    )
    .await;
    let original = upload["attachment_id"].as_str().unwrap();
    chat_parts(
        &server,
        &id,
        json!(["RetainedQuestion",{"attachment_id":original}]),
    )
    .await;
    chat(&server, &id, "DiscardedQuestion").await;
    let BranchPoints { head, points } = client.branch_points(&id).await.unwrap();
    assert_eq!(points.len(), 2);
    assert!(points[0].editable && points[1].forkable, "{points:?}");
    let fork = client
        .fork_from(&id, head.clone(), points[1].from_cut_id.clone().unwrap())
        .await
        .unwrap();
    let edit = server
        .post(
            &format!("threads/{id}/edit-message"),
            &json!({"head":head,"turn_key":points[0].turn_key,"parts":["ReplacementQuestion"]}),
        )
        .send()
        .await
        .unwrap();
    assert_eq!(edit.status(), 202, "{}", edit.text().await.unwrap());
    timeout(LIMIT, async {
        while client
            .thread(&id)
            .await
            .unwrap()
            .latest_reply_excerpt
            .as_deref()
            != Some("ReplacementAnswer")
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let display = data(server.get(&format!("threads/{id}/display")))
        .await
        .to_string();
    assert!(
        display.contains("RetainedQuestion") && display.contains("ReplacementAnswer"),
        "{display}"
    );
    assert!(!display.contains("Discarded"), "{display}");
    client
        .delete(&client.thread(&id).await.unwrap())
        .await
        .unwrap();
    let anchors =
        serde_json::to_value(client.branch_points(&fork.thread_id).await.unwrap()).unwrap();
    let inherited = &anchors["points"][0];
    assert_eq!(inherited["editable"], false);
    let attachment = inherited["authored_parts"][1]["attachment_id"]
        .as_str()
        .unwrap();
    assert_ne!(attachment, original);
    let remapped = super::response(server.get(&format!(
        "threads/{}/attachments/{attachment}",
        fork.thread_id
    )))
    .await;
    assert_eq!(remapped.text().await.unwrap(), "retained attachment bytes");
    chat(&server, &fork.thread_id, "ForkQuestion").await;
    for idx in [2, 3] {
        let received = model.received();
        let history = serde_json::to_string(received[idx].0.history()).unwrap();
        assert!(
            history.contains("RetainedQuestion") && !history.contains("Discarded"),
            "{history}"
        );
    }
    server.stop().await;
}

#[tokio::test]
async fn unread_cas_rejects_stale_completion_and_reports_owner_summary() {
    let dir = tempfile::tempdir().unwrap();
    let model = Arc::new(ScriptedModel::from_steps([text("first"), text("second")]));
    let (server, client, _) = configured(dir.path(), json!({}), model).await;
    let id = root(&server, json!({})).await.thread_id;
    chat(&server, &id, "first").await;
    let first = client.thread(&id).await.unwrap();
    assert!(first.unread);
    assert_eq!(client.summary().await.unwrap().counts.threads_unread, 1);
    chat(&server, &id, "second").await;
    let stale=server.post(&format!("threads/{id}/read"),&json!({"read_state_version":first.read_state_version,"completion_version":first.completion_version})).send().await.unwrap();
    assert_eq!(stale.status(), 409);
    let second = client.thread(&id).await.unwrap();
    assert_eq!(second.completion_version, first.completion_version + 1);
    let read = client.set_thread_unread(&second, false).await.unwrap();
    assert!(!read.unread);
    assert_eq!(client.summary().await.unwrap().counts.threads_unread, 0);
    server.stop().await;
}

#[tokio::test]
async fn prompt_share_cancels_private_replay_and_new_prediction_uses_guest_text() {
    let dir = tempfile::tempdir().unwrap();
    fs::write(dir.path().join("AGENTS.md"), "PRIVATE_OWNER_CONTEXT_MARKER").unwrap();
    let (mut barrier, wait) = StepBarrier::pair();
    let mut private = text("This must not publish");
    private.insert(0, Step::Pause(wait));
    let model = Arc::new(ScriptedModel::from_steps([
        text("VisibleAnswerOne"),
        private,
        text("VisibleAnswerTwo"),
        text("Could you show an example?"),
    ]));
    let (server,_,app)=configured(dir.path(),json!({"auto_chat_title":false,"defaults":{"model":"openai/gpt-5-fixture"},"input_prediction":{"enabled":true}}),model.clone()).await;
    let id = root(&server, json!({})).await.thread_id;
    let first = chat(&server, &id, "VisibleQuestionOne").await;
    timeout(LIMIT, barrier.arrived()).await.unwrap().unwrap();
    let private = model.received();
    assert!(format!("{:?}", private[1].0.instructions()).contains("PRIVATE_OWNER_CONTEXT_MARKER"));
    data(server.post(
        "shares",
        &json!({"scope":"thread","target_id":id,"permission":"prompt"}),
    ))
    .await;
    assert_eq!(
        ledger_status(&app, first["run_id"].as_str().unwrap(), "input_prediction").await,
        "cancelled"
    );
    let second = chat(&server, &id, "VisibleQuestionTwo").await;
    assert_eq!(
        ledger_status(&app, second["run_id"].as_str().unwrap(), "input_prediction").await,
        "completed"
    );
    let shared = model.received();
    let scoped = serde_json::to_string(shared[3].0.history()).unwrap();
    assert!(!scoped.contains("PRIVATE_OWNER_CONTEXT_MARKER"));
    assert!(
        scoped.contains("VisibleQuestionTwo") && scoped.contains("VisibleAnswerTwo"),
        "{scoped}"
    );
    assert_eq!(shared[3].0.instructions(), []);
    drop(app);
    server.stop().await;
}

#[tokio::test]
async fn first_title_uses_its_own_job_and_does_not_change_touch_time() {
    let dir = tempfile::tempdir().unwrap();
    let (mut barrier, wait) = StepBarrier::pair();
    let mut title = text("A focused title");
    title.insert(0, Step::Pause(wait));
    let model = Arc::new(ScriptedModel::from_steps([text("Finished reply"), title]));
    let (server, client, app) = configured(
        dir.path(),
        json!({"defaults":{"model":"openai/gpt-5-fixture"}}),
        model,
    )
    .await;
    let id = root(&server, json!({})).await.thread_id;
    let run = chat(&server, &id, "A focused request").await;
    timeout(LIMIT, barrier.arrived()).await.unwrap().unwrap();
    let before = client.thread(&id).await.unwrap();
    assert!(before.title.is_none());
    barrier.release();
    assert_eq!(
        ledger_status(&app, run["run_id"].as_str().unwrap(), "chat_title").await,
        "completed"
    );
    let titled = client.thread(&id).await.unwrap();
    assert_eq!(titled.title.as_deref(), Some("A focused title"));
    assert_eq!(before.touched_at, titled.touched_at);
    assert_eq!(client.runs().await.unwrap().len(), 1);
    drop(app);
    server.stop().await;
}

#[tokio::test]
async fn family_delete_stops_worker_without_removing_the_project_root() {
    let dir = tempfile::tempdir().unwrap();
    let project = dir.path().join("project");
    fs::create_dir(&project).unwrap();
    fs::write(project.join("keep.txt"), "not owned by the Thread").unwrap();
    let (mut barrier, wait) = StepBarrier::pair();
    let model = Arc::new(ScriptedModel::from_steps([vec![Step::Pause(wait)]]));
    let (server, client, _) = configured(
        dir.path(),
        json!({"projects":{"sample":{"roots":[project]}}}),
        model,
    )
    .await;
    let coordinator = root(&server, json!({"project_id":"sample"})).await;
    let coordinator = client
        .coordination(
            &coordinator.thread_id,
            &CoordinationPatch {
                expected_metadata_version: 1,
                role: Some(CoordinationRole::Coordinator),
                auto_followup: None,
            },
        )
        .await
        .unwrap();
    let worker = client
        .create_worker(
            &coordinator.thread_id,
            &CreateWorker {
                expected_metadata_version: coordinator.metadata_version,
                title: Some("Worker".into()),
                agent_id: None,
                model_id: None,
                prompt: Some("Start the blocked task".into()),
            },
        )
        .await
        .unwrap();
    timeout(LIMIT, barrier.arrived()).await.unwrap().unwrap();
    assert!(
        client
            .delete_family(&coordinator, false, true)
            .await
            .is_err()
    );
    client
        .delete_family(&coordinator, true, true)
        .await
        .unwrap();
    assert!(client.thread(&worker.thread_id).await.is_err());
    assert!(client.thread(&coordinator.thread_id).await.is_err());
    assert!(project.join("keep.txt").is_file());
    server.stop().await;
}

#[tokio::test]
async fn rewind_resets_guest_cache_and_replaces_the_first_auto_title() {
    use super::{sharing::Guest, until};
    use reqwest::Method;

    let dir = tempfile::tempdir().unwrap();
    let (mut barrier, wait) = StepBarrier::pair();
    let mut replacement = text("Visible replacement answer");
    replacement.insert(0, Step::Pause(wait));
    let model = Arc::new(ScriptedModel::from_steps([
        text("Discarded first answer"),
        text("Discarded automatic title"),
        replacement,
        text("Replacement title"),
    ]));
    let (server, client, app) = configured(
        dir.path(),
        json!({"defaults":{"model":"openai/gpt-5-fixture"}}),
        model,
    )
    .await;
    let id = root(&server, json!({})).await.thread_id;
    let first = chat(&server, &id, "Discarded first question").await;
    assert_eq!(
        ledger_status(&app, first["run_id"].as_str().unwrap(), "chat_title").await,
        "completed"
    );
    let guest = Guest::new(&server, "thread", &id, "view").await;
    let mut socket = guest
        .socket(&server, &format!("ws/threads/{id}"))
        .await
        .unwrap();
    let snapshot = until(&mut socket, "guest.snapshot").await;
    assert!(snapshot.to_string().contains("Discarded first answer"));
    let revision = snapshot["display"]["history_revision"].as_u64().unwrap();
    let points = client.branch_points(&id).await.unwrap();
    let edit = data(server.post(&format!("threads/{id}/edit-message"),
        &json!({"head":points.head,"turn_key":points.points[0].turn_key,"parts":["Replacement question"]}))).await;
    timeout(LIMIT, barrier.arrived()).await.unwrap().unwrap();
    let reset = until(&mut socket, "guest.reset").await;
    assert_eq!(reset["display"]["history_revision"], revision + 1);
    assert!(!reset.to_string().contains("Discarded"), "{reset}");
    let access = data(guest.request(&server, Method::GET, "access")).await;
    assert_eq!(access["title"], "Replacement question");
    let stale = guest
        .request(
            &server,
            Method::GET,
            &format!("threads/{id}/display?before=1&history_revision={revision}"),
        )
        .send()
        .await
        .unwrap();
    assert_eq!(stale.status(), 409);
    barrier.release();
    assert_eq!(
        ledger_status(&app, edit["run_id"].as_str().unwrap(), "chat_title").await,
        "completed"
    );
    assert_eq!(
        data(guest.request(&server, Method::GET, "access")).await["title"],
        "Replacement title"
    );
    drop((socket, app));
    server.stop().await;
}

#[tokio::test]
async fn approval_extension_fences_revision_and_rejects_edits_of_redacted_operands() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::start(dir.path(), super::approval_fixture(dir.path())).await;
    let id = root(&server, json!({})).await.thread_id;
    let mut focus = server.focus(&id).await;
    let run = data(server.post(
        &format!("threads/{id}/runs"),
        &json!({"parts":["Write a note"]}),
    ))
    .await;
    let (_, waiting) = segment(&mut focus, "waiting_approval").await;
    let path = format!(
        "threads/{id}/runs/{}/approvals",
        run["run_id"].as_str().unwrap()
    );
    let cut = &waiting["latest_cut_id"];
    let revision = waiting["approval_revision"].as_u64().unwrap();
    let too_long = server.post(&path, &json!({"expected_cut_id":cut,"expected_approval_revision":revision,"extend_seconds":901})).send().await.unwrap();
    assert_eq!(too_long.status(), 409);
    let extended = data(server.post(
        &path,
        &json!({"expected_cut_id":cut,"expected_approval_revision":revision,"extend_seconds":30}),
    ))
    .await;
    assert_eq!(extended["approval_revision"], revision + 1);
    let request_id = &waiting["pending_approvals"][0]["request_id"];
    let entries = json!([{"request_id":request_id,"decision":"approve","edited_arguments":{"key":"edited","value":"authorized"}}]);
    let stale = server
        .post(
            &path,
            &json!({"expected_cut_id":cut,"expected_approval_revision":revision,"entries":entries}),
        )
        .send()
        .await
        .unwrap();
    assert_eq!(stale.status(), 409);
    let redacted = server.post(&path, &json!({"expected_cut_id":cut,"expected_approval_revision":revision+1,"entries":entries})).send().await.unwrap();
    assert_eq!(redacted.status(), 422);
    let denied = json!([{"request_id":request_id,"decision":"deny","deny_reason":"The note is intentionally blocked"}]);
    data(server.post(
        &path,
        &json!({"expected_cut_id":cut,"expected_approval_revision":revision+1,"entries":denied}),
    ))
    .await;
    let terminal = timeout(LIMIT, async {
        loop {
            let frame = super::until(&mut focus, "focus.approval_state").await;
            if frame["status"] == "completed" {
                return frame;
            }
            assert_ne!(frame["status"], "failed", "{frame}");
        }
    })
    .await
    .unwrap();
    assert_eq!(terminal["status"], "completed");
    assert_eq!(
        data(server.get(&format!("threads/{id}/work"))).await["notes"],
        json!({})
    );
    drop(focus);
    server.stop().await;
}

#[tokio::test]
async fn native_compaction_is_silent_and_only_success_replaces_the_head() {
    let dir = tempfile::tempdir().unwrap();
    let model = Arc::new(ScriptedModel::from_steps([
        text("The older reply includes enough context to summarize in fewer words."),
        text("The most recent answer"),
        text(&"Oversized summary. ".repeat(128)),
        text("Older context summarized."),
    ]));
    let (server, client, app) =
        configured(dir.path(), json!({"auto_chat_title":false}), model.clone()).await;
    let id = root(&server, json!({})).await.thread_id;
    chat(
        &server,
        &id,
        "An older question with context that can be summarized",
    )
    .await;
    chat(&server, &id, "The recent question").await;
    let before = client.thread(&id).await.unwrap();
    let display_path = format!("threads/{id}/display");
    let display = data(server.get(&display_path)).await;
    let mut focus = server.focus(&id).await;
    let mut head = before.clone();
    for (status, instruction) in [
        ("failed", "Return a compact summary"),
        ("completed", "Keep the older context"),
    ] {
        let run = client
            .compact_thread(&head, Some(instruction.into()))
            .await
            .unwrap();
        let frame = timeout(LIMIT, async {
            loop {
                let frame = super::until(&mut focus, "focus.approval_state").await;
                if frame["run_id"] == run.run_id && frame["status"] != "running" {
                    return frame;
                }
            }
        })
        .await
        .unwrap();
        if frame["status"] != status {
            let failed_run = run.run_id;
            let failure: Option<String> = app
                .db
                .read(move |db| {
                    Ok(db.query_row(
                        "SELECT safe_failure_json FROM runs WHERE run_id=?",
                        [failed_run],
                        |r| r.get(0),
                    )?)
                })
                .await
                .unwrap();
            panic!(
                "expected {status}, got {frame}: {failure:?}; {} model calls",
                model.received().len()
            );
        }
        head = client.thread(&id).await.unwrap();
        assert_eq!(
            head.selected_cut_id == before.selected_cut_id,
            status == "failed"
        );
        assert_eq!(head.completion_version, before.completion_version);
        assert_eq!(head.read_state_version, before.read_state_version);
        assert_eq!(head.touched_at, before.touched_at);
        assert!(head.unread);
        let current = data(server.get(&display_path)).await;
        assert_eq!(current["runs"], display["runs"]);
    }
    let context = client.thread_context(&id).await.unwrap();
    assert_eq!(context.as_of_cut, head.selected_cut_id);
    let received = model.received();
    assert!(format!("{:?}", received[3].0.instructions()).contains("Keep the older context"));
    drop((focus, app));
    server.stop().await;
}
