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
        true,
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
#[expect(
    clippy::too_many_lines,
    reason = "exercise the same fork before and after source deletion"
)]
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
    assert_eq!(attachment, original);
    let path = format!("threads/{}", fork.thread_id);
    let guest = super::sharing::Guest::new(&server, "thread", &fork.thread_id, "view").await;
    let shared =
        data(guest.request(&server, reqwest::Method::GET, &format!("{path}/display"))).await;
    let user = shared["runs"][0]["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["role"] == "user")
        .unwrap();
    assert_eq!(user["attachments"][0]["attachment_id"], attachment);
    let route = format!("{path}/attachments/{attachment}");
    for get in [
        server.get(&route),
        guest.request(&server, reqwest::Method::GET, &route),
    ] {
        let copy = super::response(get).await;
        assert_eq!(copy.text().await.unwrap(), "retained attachment bytes");
    }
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
    let model = Arc::new(ScriptedModel::from_steps([
        text("Finished reply"),
        title,
        text("The answer in the fork"),
    ]));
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
    let fork = client.fork(&titled).await.unwrap();
    let key = fork.thread_id.clone();
    let inherited = app
        .db
        .read(move |db| {
            Ok(db.query_row(
                "SELECT first_human_completed FROM threads WHERE thread_id=?",
                [key],
                |r| r.get::<_, bool>(0),
            )?)
        })
        .await
        .unwrap();
    assert!(inherited);
    chat(&server, &fork.thread_id, "Continue in the fork").await;
    assert_eq!(
        client.thread(&fork.thread_id).await.unwrap().title,
        titled.title
    );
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
#[expect(
    clippy::too_many_lines,
    reason = "live and reconnect pagination share the same rewound Thread"
)]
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
    for query in [
        "before=1".to_owned(),
        format!("before=1&history_revision={revision}"),
    ] {
        let page = format!("threads/{id}/display?{query}");
        assert_eq!(server.get(&page).send().await.unwrap().status(), 409);
        assert_eq!(
            guest
                .request(&server, Method::GET, &page)
                .send()
                .await
                .unwrap()
                .status(),
            409
        );
    }
    for query in [
        "after=1".to_owned(),
        format!("after=1&history_revision={revision}"),
    ] {
        let mut reconnected = guest
            .socket(&server, &format!("ws/threads/{id}?{query}"))
            .await
            .unwrap();
        let reset = until(&mut reconnected, "guest.reset").await;
        assert_eq!(reset["display"]["history_revision"], revision + 1);
        assert!(!reset.to_string().contains("Discarded"));
    }
    let page = format!(
        "threads/{id}/display?before=1&history_revision={}",
        revision + 1
    );
    assert!(
        server
            .get(&page)
            .send()
            .await
            .unwrap()
            .status()
            .is_success()
    );
    assert!(
        guest
            .request(&server, Method::GET, &page)
            .send()
            .await
            .unwrap()
            .status()
            .is_success()
    );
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

#[tokio::test]
async fn unresolved_effects_and_admitted_or_lost_executions_fence_rewind() {
    let dir = tempfile::tempdir().unwrap();
    let model = Arc::new(ScriptedModel::from_steps([text("The first answer")]));
    let (server, client, app) =
        configured(dir.path(), json!({"auto_chat_title":false}), model).await;
    let id = root(&server, json!({})).await.thread_id;
    let first = chat(&server, &id, "The first question").await;
    let clean = client.branch_points(&id).await.unwrap();
    assert!(clean.points[0].editable);
    for unresolved in ["unknown_effect", "admitted", "lost"] {
        let (thread, run) = (id.clone(), first["run_id"].as_str().unwrap().to_owned());
        app.db.write(move |tx| {
            tx.execute("DELETE FROM effects WHERE thread_id=?", [&thread])?;
            tx.execute("DELETE FROM retained_executions WHERE thread_id=?", [&thread])?;
            if unresolved == "unknown_effect" {
                tx.execute("INSERT INTO effects VALUES(?,'fixture_operation',?,'fixture_intent',json_array('unknown_effect'))", rusqlite::params![thread, run])?;
            } else {
                tx.execute("INSERT INTO retained_executions(execution_id,thread_id,origin_run_id,kind,status,target_json,updated_at)
                    VALUES('fixture_execution',?,?,'mcp_task',?,'{}',?)",
                    rusqlite::params![thread, run, unresolved, crate::now()?])?;
            }
            Ok(())
        }).await.unwrap();
        let points = client.branch_points(&id).await.unwrap();
        assert!(!points.points[0].editable, "{unresolved}");
        let refused = server.post(&format!("threads/{id}/edit-message"),
          &json!({"head":clean.head,"turn_key":clean.points[0].turn_key,"parts":["Try to replace the first turn"]})).send().await.unwrap();
        assert_eq!(refused.status(), 409, "{unresolved}");
        assert_eq!(
            client.thread(&id).await.unwrap().history_revision,
            clean.head.history_revision.unwrap()
        );
    }
    drop(app);
    server.stop().await;
}

#[tokio::test]
async fn renaming_cancels_the_running_title_provider_job() {
    let dir = tempfile::tempdir().unwrap();
    let (mut barrier, wait) = StepBarrier::pair();
    let mut title = text("Title that must never be applied");
    title.insert(0, Step::Pause(wait));
    let model = Arc::new(ScriptedModel::from_steps([text("Finished reply"), title]));
    let (server, client, app) = configured(
        dir.path(),
        json!({"defaults":{"model":"openai/gpt-5-fixture"}}),
        model,
    )
    .await;
    let id = root(&server, json!({})).await.thread_id;
    let run = chat(&server, &id, "Generate a title").await;
    timeout(LIMIT, barrier.arrived()).await.unwrap().unwrap();
    let thread = client.thread(&id).await.unwrap();
    client
        .patch_metadata(
            &id,
            &owlagent_protocol::MetadataPatch {
                expected_metadata_version: u64::try_from(thread.metadata_version).unwrap(),
                title: Some("Owner title".into()),
                archived: None,
                starred: None,
                pinned: None,
            },
        )
        .await
        .unwrap();
    // Don't release the fake provider: cancellation must settle it before its normal deadline.
    let status = timeout(
        Duration::from_secs(8),
        ledger_status(&app, run["run_id"].as_str().unwrap(), "chat_title"),
    )
    .await
    .unwrap();
    assert_eq!(status, "cancelled");
    assert_eq!(
        client.thread(&id).await.unwrap().title.as_deref(),
        Some("Owner title")
    );
    drop((barrier, app));
    server.stop().await;
}

#[tokio::test]
async fn restart_settles_a_compaction_whose_cut_was_already_selected() {
    let dir = tempfile::tempdir().unwrap();
    let model = Arc::new(ScriptedModel::from_steps([
        text("The older answer contains background that can be condensed."),
        text("The latest answer"),
        text("Earlier background summarized."),
    ]));
    let (server, client, app) =
        configured(dir.path(), json!({"auto_chat_title":false}), model).await;
    let id = root(&server, json!({})).await.thread_id;
    chat(
        &server,
        &id,
        "A longer early question with background detail",
    )
    .await;
    chat(&server, &id, "A recent question").await;
    let before = client.thread(&id).await.unwrap();
    let mut focus = server.focus(&id).await;
    let run = client.compact_thread(&before, None).await.unwrap();
    timeout(LIMIT, async {
        loop {
            let frame = super::until(&mut focus, "focus.approval_state").await;
            if frame["run_id"] == run.run_id && frame["status"] != "running" {
                assert_eq!(frame["status"], "completed", "{frame}");
                break;
            }
        }
    })
    .await
    .unwrap();
    let selected = client.thread(&id).await.unwrap().selected_cut_id;
    assert_ne!(selected, before.selected_cut_id);
    drop((focus, app));
    server.stop().await;

    // Restore the metadata state at the crash point, leaving the real checkpoint committed.
    let db = rusqlite::Connection::open(dir.path().join("data/state.db")).unwrap();
    db.execute(
        "UPDATE runs SET status='running',ended_at=NULL WHERE run_id=?",
        [&run.run_id],
    )
    .unwrap();
    let server = Server::start(dir.path(), CredentialRegistry::open).await;
    let restored = data(server.get(&format!("threads/{id}"))).await;
    assert_eq!(restored["selected_cut_id"], json!(selected));
    let state = db
        .query_row(
            "SELECT status,ended_at IS NOT NULL,safe_failure_json FROM runs WHERE run_id=?",
            [&run.run_id],
            |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, bool>(1)?,
                    r.get::<_, Option<String>>(2)?,
                ))
            },
        )
        .unwrap();
    assert_eq!(state, ("completed".into(), true, None));
    server.stop().await;
}

#[tokio::test]
async fn preview_and_create_agree_on_default_explicit_and_personal_projects() {
    let dir = tempfile::tempdir().unwrap();
    let model = Arc::new(ScriptedModel::from_steps([text("No dispatch")]));
    let (server, _, app) = configured(
        dir.path(),
        json!({
            "defaults":{"project":"work","model":"openai/personal"},
            "projects":{
                "work":{"roots":[dir.path()],"model":"openai/work"},
                "other":{"roots":[dir.path()],"model":"openai/other"}
            }
        }),
        model,
    )
    .await;
    let draft = super::drafts::Editor::open(&server, "new:").await;
    for (query, body, project, model) in [
        ("", json!({}), Some("work"), "openai/work"),
        (
            "?project_id=other",
            json!({"project_id":"other"}),
            Some("other"),
            "openai/other",
        ),
        (
            "?project_id=",
            json!({"project_id":""}),
            None,
            "openai/personal",
        ),
        (
            "?project_id=",
            json!({"consume_draft_scope":{"scope_key":"new:","draft_id":draft.id}}),
            None,
            "openai/personal",
        ),
    ] {
        let preview = data(server.get(&format!("models/controls{query}"))).await;
        let created = root(&server, body).await;
        assert_eq!(created.project_id.as_deref(), project);
        assert_eq!(preview["model_id"], model);
        let actual =
            data(server.get(&format!("models/controls?thread_id={}", created.thread_id))).await;
        assert_eq!(preview, actual);
    }
    drop((draft, app));
    server.stop().await;
}

#[tokio::test]
async fn preview_and_create_use_the_same_sticky_controls() {
    let dir = tempfile::tempdir().unwrap();
    let mut profile = owlagent::model::testing::fixture_profile();
    profile.route.origin.adapter = "openai".into();
    profile.route.origin.api_family = "responses".into();
    profile.route.origin.endpoint_or_deployment = "https://api.openai.com/v1".into();
    let model = Arc::new(ScriptedModel::from_steps([text("No dispatch")]).with_profile(profile));
    let (server, client, app) =
        configured(dir.path(), json!({"auto_chat_title":false}), model).await;
    let preview = data(server.get("models/controls?model_id=openai%2Fgpt-5-fixture")).await;
    assert_eq!(preview["controls"]["fast"]["available"], true);
    let refused = server
        .post(
            "threads",
            &json!({"config_patch":{"model_controls":{"fast":"on","service_tier":"auto"}}}),
        )
        .send()
        .await
        .unwrap();
    assert_eq!(refused.status(), 422);
    let thread = root(&server, json!({"config_patch":{"default_model_id":"openai/gpt-5-fixture","model_controls":{"fast":"on"}}})).await;
    let config = client.thread(&thread.thread_id).await.unwrap().config;
    assert_eq!(
        config.default_model_id.as_deref(),
        Some("openai/gpt-5-fixture")
    );
    assert_eq!(
        serde_json::to_value(config.model_controls).unwrap(),
        json!({"fast":"on"})
    );
    drop(app);
    server.stop().await;
}

#[tokio::test]
async fn run_override_cannot_admit_an_invalid_sticky_control() {
    let dir = tempfile::tempdir().unwrap();
    let mut profile = owlagent::model::testing::fixture_profile();
    profile.route.origin.adapter = "openai".into();
    profile.route.origin.api_family = "responses".into();
    profile.route.origin.endpoint_or_deployment = "https://api.openai.com/v1".into();
    let model =
        Arc::new(ScriptedModel::from_steps([text("Never dispatch this")]).with_profile(profile));
    let (server, client, app) =
        configured(dir.path(), json!({"auto_chat_title":false}), model.clone()).await;
    let thread = root(&server, json!({})).await;
    let refused = server.post(&format!("threads/{}/runs", thread.thread_id), &json!({
        "parts":["Use a valid per-Run control"], "run_model_id":"openai/gpt-5-fixture",
        "model_controls":{"fast":"on"},
        "config_patch":{"expected_config_version":thread.config_version,"model_controls":{"service_tier":"ultrafast"}}
    })).send().await.unwrap();
    assert_eq!(refused.status(), 422);
    assert_eq!(
        client
            .thread(&thread.thread_id)
            .await
            .unwrap()
            .config_version,
        thread.config_version
    );
    assert!(client.runs().await.unwrap().is_empty());
    assert!(model.received().is_empty());
    drop(app);
    server.stop().await;
}

#[tokio::test]
async fn cancelled_fork_request_keeps_queued_commit_pin_live_through_gc() {
    use axum::{
        Json,
        body::Bytes,
        extract::{Path as RoutePath, State},
    };
    use owlagent::storage::state::{PinId, StateBlobStore};
    use owlagent_protocol::ForkThread;
    use std::cell::RefCell;
    use tokio::sync::oneshot;

    let dir = tempfile::tempdir().unwrap();
    let model = Arc::new(ScriptedModel::from_steps([text("A forkable answer")]));
    let (server, client, app) =
        configured(dir.path(), json!({"auto_chat_title":false}), model).await;
    let id = root(&server, json!({})).await.thread_id;
    chat(&server, &id, "Save a terminal checkpoint").await;
    // The chat's settlement notification can precede its own blob guard drop.
    drop(timeout(LIMIT, app.blob_users.write()).await.unwrap());
    let head = client.branch_points(&id).await.unwrap().head;
    let (ready, pin) = oneshot::channel();
    let (resume, paused) = oneshot::channel();
    let mut request = Box::pin(crate::checkpoint::FORK_COMMIT_PAUSE.scope(
        RefCell::new(Some((ready, paused))),
        crate::checkpoint::fork(
            State(app.clone()),
            RoutePath(id),
            Json(ForkThread {
                head,
                from_cut_id: None,
                workspace: None,
                system_prompt_append: None,
                acp_options: std::collections::BTreeMap::new(),
                acp_ancestry: None,
            }),
        ),
    ));
    let pin = timeout(LIMIT, async {
        tokio::select! {
            pin = pin => pin.unwrap(),
            _ = &mut request => panic!("fork did not reach its commit"),
        }
    })
    .await
    .unwrap();
    // Text alone may have no SDK blobs. Register a payload owned only by the fork pin.
    let payload = Bytes::from_static(b"retained by the fork pin");
    let blob = app
        .blobs
        .put(&PinId::new(&pin), payload.clone())
        .await
        .unwrap();

    let (entered, running) = oneshot::channel();
    let (release, blocked) = oneshot::channel();
    let mut writer = Box::pin(app.db.barrier(move |_| {
        let _ = entered.send(());
        blocked.blocking_recv()?;
        Ok(())
    }));
    assert!(futures_util::poll!(&mut writer).is_pending());
    timeout(LIMIT, running).await.unwrap().unwrap();
    resume.send(()).unwrap();
    // The barrier holds the writer. One poll enqueues the fork and waits for its reply.
    assert!(futures_util::poll!(&mut request).is_pending());
    drop(request);

    assert!(
        app.blob_users.try_write().is_err(),
        "queued fork lost its GC guard on request drop"
    );
    timeout(LIMIT, crate::retention::retire_blobs(&app))
        .await
        .unwrap()
        .unwrap();
    release.send(()).unwrap();
    writer.await.unwrap();
    // The fork still commits even though nobody is waiting for the HTTP response.
    let committed = app.db.barrier(move |db| {
        Ok(db.query_row("SELECT EXISTS(SELECT 1 FROM threads t JOIN turn_cuts c USING(thread_id)
            WHERE t.selected_cut_id=c.cut_id AND c.kind='fork_base' AND t.selected_state_pin_id=?1 AND c.pin_id=?1)",
            [pin], |r| r.get::<_, bool>(0))?)
    }).await.unwrap();
    assert!(committed);
    app.blobs.sweep_unreferenced().await.unwrap();
    assert_eq!(app.blobs.load(&blob).await.unwrap(), payload);
    drop(app);
    server.stop().await;
}
