use super::{CredentialRegistry, LIMIT, Server, data, json};
use reqwest::{Method, RequestBuilder, StatusCode};
use serde_json::Value;

const VERSION: &str = "2026-07-28";
const TASKS: &str = "io.modelcontextprotocol/tasks";

fn rpc(server: &Server, method: &str, params: &Value) -> RequestBuilder {
    server
        .post(
            "automation/mcp",
            &json!({"jsonrpc":"2.0","id":1,"method":method,"params":params}),
        )
        .header("MCP-Protocol-Version", VERSION)
}

async fn tool(server: &Server, name: &str, arguments: Value) -> Value {
    let rpc = data(rpc(
        server,
        "tools/call",
        &json!({"name":name,"arguments":arguments}),
    ))
    .await;
    assert!(rpc["error"].is_null(), "{name}: {rpc}");
    let output = &rpc["result"]["structuredContent"];
    assert_ne!(output["ok"], false, "{name}: {rpc}");
    output.clone()
}

fn task_params(mut params: Value) -> Value {
    params["_meta"] =
        json!({"io.modelcontextprotocol/clientCapabilities":{"extensions":{TASKS:{}}}});
    params
}

async fn browser_login(server: &Server) -> String {
    let response = server
        .client
        .post(server.url("auth/session"))
        .header("Origin", &server.file.url)
        .header("X-OwlAgent-Csrf", "1")
        .json(&json!({"api_key":server.file.api_key}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
    let cookie = response.headers()["set-cookie"].to_str().unwrap();
    assert!(cookie.contains("Max-Age=604800") && cookie.contains("HttpOnly"));
    cookie.split(';').next().unwrap().to_owned()
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "exercise the shared transport and session across restart"
)]
async fn management_transport_requires_owner_bearer_and_public_pwa_survives_restart() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::start(dir.path(), CredentialRegistry::open).await;
    let cookie = browser_login(&server).await;
    let thread = data(server.post("threads", &json!({}))).await;
    let grant = data(server.post(
        "shares",
        &json!({"scope":"thread","target_id":thread["thread_id"],"permission":"prompt"}),
    ))
    .await;
    let guest = grant["key"].as_str().unwrap();
    let body = json!({"jsonrpc":"2.0","id":1,"method":"server/discover"});
    let endpoint = format!("{}/api/automation/mcp", server.file.url);
    let request = || server.client.post(&endpoint).json(&body);
    for (call, expected) in [
        (
            request().header("Cookie", &cookie),
            StatusCode::UNAUTHORIZED,
        ),
        (request().bearer_auth(guest), StatusCode::FORBIDDEN),
        (
            request()
                .bearer_auth(&server.file.api_key)
                .header("Origin", "https://untrusted.invalid"),
            StatusCode::FORBIDDEN,
        ),
        (
            request()
                .bearer_auth(&server.file.api_key)
                .header("Host", "untrusted.invalid"),
            StatusCode::FORBIDDEN,
        ),
        (
            server
                .client
                .get(&endpoint)
                .bearer_auth(&server.file.api_key),
            StatusCode::METHOD_NOT_ALLOWED,
        ),
        (
            server
                .client
                .delete(&endpoint)
                .bearer_auth(&server.file.api_key),
            StatusCode::METHOD_NOT_ALLOWED,
        ),
    ] {
        assert_eq!(call.send().await.unwrap().status(), expected);
    }
    let modern = data(request().bearer_auth(&server.file.api_key)).await;
    assert_eq!(
        modern["result"]["capabilities"]["extensions"][TASKS],
        json!({})
    );
    assert_eq!(
        modern["result"]["supportedVersions"]
            .as_array()
            .unwrap()
            .len(),
        4
    );
    let notify = server
        .post(
            "automation/mcp",
            &json!({"jsonrpc":"2.0","method":"notifications/initialized"}),
        )
        .send()
        .await
        .unwrap();
    assert_eq!(notify.status(), StatusCode::ACCEPTED);
    assert!(notify.bytes().await.unwrap().is_empty());
    for path in ["schedules", "bot", "push/configuration"] {
        assert_eq!(
            server
                .client
                .get(server.url(path))
                .bearer_auth(guest)
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::FORBIDDEN,
            "{path}"
        );
    }
    let sw = server
        .client
        .get(format!("{}/sw.js", server.file.url))
        .send()
        .await
        .unwrap();
    assert_eq!(sw.status(), StatusCode::OK);
    assert_eq!(sw.headers()["cache-control"], "no-cache");
    assert_eq!(sw.headers()["service-worker-allowed"], "/");
    assert!(
        sw.headers()["content-security-policy"]
            .to_str()
            .unwrap()
            .contains("worker-src 'self'")
    );
    let script = sw.text().await.unwrap();
    assert!(script.contains("showNotification") && !script.contains("addEventListener('fetch'"));
    let manifest = data(
        server
            .client
            .get(format!("{}/manifest.webmanifest", server.file.url)),
    )
    .await;
    assert_eq!(manifest["display"], "standalone");
    let key = data(server.get("push/configuration")).await;
    server.stop().await;
    let store = std::fs::read_to_string(dir.path().join("data/auth/sessions.json")).unwrap();
    assert!(!store.contains(cookie.split_once('=').unwrap().1));
    let server = Server::start(dir.path(), CredentialRegistry::open).await;
    assert_eq!(key, data(server.get("push/configuration")).await);
    assert_eq!(
        server
            .client
            .get(server.url("threads"))
            .header("Cookie", &cookie)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    server.stop().await;
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "check multiple tool families through one authenticated instance"
)]
async fn management_catalog_routes_owner_services_and_archive_pauses_a_schedule() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::start(dir.path(), CredentialRegistry::open).await;
    let listed = data(rpc(&server, "tools/list", &json!({}))).await;
    assert_eq!(listed["result"]["tools"].as_array().unwrap().len(), 26);
    let resource = data(rpc(
        &server,
        "resources/read",
        &json!({"uri":"owlagent://status"}),
    ))
    .await;
    assert_eq!(
        resource["result"]["contents"][0]["mimeType"],
        "application/json"
    );
    let project = tool(
        &server,
        "create_project",
        json!({"name":"Test Project","roots":[dir.path()]}),
    )
    .await;
    assert_eq!(project["status"], "created");
    let project_id = project["project"]["id"].as_str().unwrap();
    assert_eq!(
        tool(&server, "get_project", json!({"project_id":project_id})).await["project"]["name"],
        "Test Project"
    );
    let thread = tool(&server, "create_thread", json!({"title":"Personal"})).await;
    let id = thread["thread_id"].as_str().unwrap();
    let target = tool(&server, "get_thread", json!({"thread_id":id})).await;
    assert!(target["thread"]["thread"]["project_id"].is_null());
    let (name, arguments) = (
        "post_to_inbox",
        json!({"thread_id":id,"kind":"milestone","title":"猫".repeat(120),"message":"Delivered"}),
    );
    assert!(tool(&server, name, arguments).await["item_id"].is_string());
    for (name, arguments) in [
        ("list_projects", json!({"query":"Test"})),
        ("list_threads", json!({"query":"Personal"})),
        ("get_thread_work", json!({"thread_id":id})),
        (
            "manage_thread_links",
            json!({"action":"list","thread_id":id}),
        ),
        (
            "manage_mailbox",
            json!({"action":"send","thread_id":id,"message":"Retained owner task"}),
        ),
        (
            "manage_mailbox",
            json!({"action":"list_pending","thread_id":id}),
        ),
        ("manage_inbox", json!({"action":"list"})),
        ("manage_memory", json!({"action":"list_mounts"})),
        ("manage_bot", json!({"action":"status"})),
        (
            "manage_bot",
            json!({"action":"write_note","thread_id":id,"input":{"text":"retained note"}}),
        ),
        (
            "manage_shares",
            json!({"action":"list","scope":"thread","target_id":id}),
        ),
        ("inspect_runtime", json!({"action":"config"})),
        ("inspect_usage_and_daemon", json!({"action":"status"})),
    ] {
        tool(&server, name, arguments).await;
    }
    assert_eq!(
        tool(
            &server,
            "manage_bot",
            json!({"action":"get_note","thread_id":id})
        )
        .await["data"]["text"],
        "retained note"
    );
    let input = json!({"name":"Archive target","prompt":"Review status","target":{"mode":"thread","thread_id":id},"rule":{"kind":"interval","seconds":3600}});
    let schedule = tool(
        &server,
        "manage_schedule",
        json!({"action":"create","input":input}),
    )
    .await;
    let schedule_id = schedule["data"]["schedule_id"].as_str().unwrap();
    assert_eq!(
        tool(&server, "list_schedules", json!({})).await["data"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    let current = data(server.get(&format!("threads/{id}"))).await;
    let patch = server
        .client
        .request(Method::PATCH, server.url(&format!("threads/{id}/metadata")))
        .bearer_auth(&server.file.api_key)
        .json(&json!({"expected_metadata_version":current["metadata_version"],"archived":true}));
    let _ = data(patch).await;
    let schedule = data(server.get(&format!("schedules/{schedule_id}"))).await;
    assert_eq!(schedule["paused_reason"], "target_archived");
    assert_eq!(schedule["schedule"]["enabled"], false);
    server.stop().await;
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "preserve one exact task across limits, later work and restart"
)]
async fn wait_and_task_results_retain_the_exact_run_across_later_turn_and_restart() {
    use owlagent::model::testing::{ScriptedModel, Step, StepBarrier};
    use std::sync::Arc;
    let dir = tempfile::tempdir().unwrap();
    let (mut gate, wait) = StepBarrier::pair();
    let mut first = vec![Step::Pause(wait)];
    first.extend(super::done());
    let model = Arc::new(ScriptedModel::from_steps([first, super::done()]));
    let server = Server::start(dir.path(), move |root| {
        let registry = CredentialRegistry::open(root)?;
        *registry.fixture.lock().unwrap() = Some(model);
        Ok(registry)
    })
    .await;
    let seed = data(rpc(
        &server,
        "tools/call",
        &task_params(json!({"name":"create_thread","arguments":{"prompt":"First"}})),
    ))
    .await;
    let run = seed["result"]["taskId"]
        .as_str()
        .unwrap_or_else(|| panic!("{seed}"));
    assert_eq!(seed["result"]["resultType"], "task");
    tokio::time::timeout(LIMIT, gate.arrived())
        .await
        .unwrap()
        .unwrap();
    let snapshot = tool(&server, "wait_run", json!({"run_id":run})).await;
    let thread = snapshot["run"]["thread_id"].as_str().unwrap();
    let guest = super::sharing::Guest::new(&server, "thread", thread, "prompt").await;
    let rejected = guest.request(&server, Method::POST, &format!("threads/{thread}/runs/{run}/steer"))
        .json(&json!({"submission_id":"guest-attempt","input_id":"guest-attempt","parts":["Steer"],"mode":"queued"})).send().await.unwrap();
    assert_eq!(rejected.status(), StatusCode::FORBIDDEN);
    assert!(
        rejected
            .text()
            .await
            .unwrap()
            .contains("guest_cannot_steer_privileged_run")
    );
    let task = task_params(json!({"taskId":run}));
    let working = data(rpc(&server, "tasks/get", &task)).await;
    assert_eq!(working["result"]["resultType"], "complete");
    assert_eq!(working["result"]["status"], "working");
    assert_eq!(
        data(rpc(&server, "tasks/get", &task).header("Mcp-Name", "wrong")).await["error"]["code"],
        -32602
    );
    assert_eq!(
        data(rpc(&server, "tasks/get", &json!({"taskId":run}))).await["error"]["code"],
        -32021
    );
    assert_eq!(
        tool(&server, "wait_run", json!({"run_id":run,"timeout_ms":0})).await["timed_out"],
        true
    );
    let wait = rpc(
        &server,
        "tools/call",
        &json!({"name":"wait_run","arguments":{"run_id":run,"timeout_ms":5000}}),
    );
    let waiter = tokio::spawn(data(wait));
    assert!(gate.release());
    let state = waiter.await.unwrap()["result"]["structuredContent"].clone();
    assert_eq!(state["timed_out"], false);
    assert_eq!(state["run"]["status"], "completed");
    let id = state["run"]["thread_id"].as_str().unwrap();
    let legacy = data(server.post("automation/mcp", &json!({"jsonrpc":"2.0","id":1,"method":"tools/call","params":task_params(json!({"name":"send_thread_message","arguments":{"thread_id":id,"message":"Second"}}))})).header("MCP-Protocol-Version", "2025-11-25")).await;
    assert_eq!(legacy["result"]["structuredContent"]["mode"], "run");
    let second: String = rusqlite::Connection::open(dir.path().join("data/state.db"))
        .unwrap()
        .query_row(
            "SELECT run_id FROM runs WHERE thread_id=? ORDER BY writer_epoch DESC LIMIT 1",
            [id],
            |r| r.get(0),
        )
        .unwrap();
    assert_ne!(run, second);
    let state = tool(
        &server,
        "wait_run",
        json!({"run_id":second,"timeout_ms":5000}),
    )
    .await;
    assert!(!state["run"]["ended_at"].is_null(), "{state}");
    let latest = tool(
        &server,
        "get_thread",
        json!({"thread_id":id,"history_limit":2}),
    )
    .await;
    assert_eq!(
        latest["thread"]["thread"]["configuration"]["agent_source"]["kind"],
        "agent"
    );
    assert_eq!(
        latest["transcript"]["entries"][0]["parts"][0]["text"],
        "Second"
    );
    assert_eq!(
        latest["transcript"]["entries"][1]["parts"][0]["text"],
        "ready"
    );
    let earlier = tool(&server,"get_thread",json!({"thread_id":id,"history_limit":2,"history_cursor":latest["transcript"]["next_cursor"]})).await;
    assert_eq!(
        earlier["transcript"]["entries"][0]["parts"][0]["text"],
        "First"
    );
    assert!(earlier["transcript"]["next_cursor"].is_null());
    let finished = data(rpc(&server, "tasks/get", &task)).await;
    let outcome = &finished["result"]["result"]["structuredContent"];
    assert_eq!(outcome["output"], "ready", "{finished}");
    assert_eq!(outcome["output_omitted"], false);
    server.stop().await;
    let server = Server::start(dir.path(), CredentialRegistry::open).await;
    assert_eq!(data(rpc(&server, "tasks/get", &task)).await, finished);
    assert_eq!(data(rpc(&server, "tasks/cancel", &task)).await, finished);
    server.stop().await;
}

#[tokio::test]
async fn scheduled_approval_remains_actionable_after_restart() {
    let dir = tempfile::tempdir().unwrap();
    let fixture = super::approval_fixture(dir.path());
    let server = Server::start(dir.path(), fixture.clone()).await;
    let thread = data(server.post("threads", &json!({}))).await;
    let id = thread["thread_id"].as_str().unwrap();
    let mut focus = server.focus(id).await;
    let schedule = data(server.post("schedules", &json!({
        "name":"Needs approval","prompt":"Write a note","target":{"mode":"thread","thread_id":id},
        "rule":{"kind":"interval","seconds":3600}
    }))).await;
    let sid = schedule["schedule_id"].as_str().unwrap();
    let receipt = data(server.post(&format!("schedules/{sid}/run"), &json!({}))).await;
    let occ = receipt["occurrence_id"].as_str().unwrap();
    let (_, waiting) = super::segment(&mut focus, "waiting_approval").await;
    let run = waiting["run_id"].as_str().unwrap();
    let info = tool(&server, "wait_run", json!({"run_id":run,"timeout_ms":5000})).await;
    assert_eq!(info["run"]["human_input"], true);
    assert_eq!(info["timed_out"], false);
    assert_eq!(
        server
            .post(&format!("schedules/{sid}/run"), &json!({}))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::CONFLICT
    );
    drop(focus);
    server.stop().await;

    let server = Server::start(dir.path(), fixture).await;
    let (_, snapshot) = server.focus_snapshot(id).await;
    let active = &snapshot["active_run"];
    assert_eq!(active["run_id"], run);
    let occurrence = format!("schedules/{sid}/occurrences/{occ}");
    let recovered = data(server.get(&occurrence)).await;
    assert_eq!(recovered["run_id"], run);
    assert_eq!(recovered["status"], "running");
    let successor = tool(
        &server,
        "respond_to_run",
        json!({
            "action":"approval","run_id":run,"input":{"expected_cut_id":active["latest_cut_id"],
            "expected_approval_revision":active["approval_revision"],"decision":"deny"}
        }),
    )
    .await;
    let next = successor["data"]["run_id"]
        .as_str()
        .unwrap_or_else(|| panic!("{successor}"));
    assert_ne!(next, run);
    let done = tool(
        &server,
        "wait_run",
        json!({"run_id":next,"timeout_ms":5000}),
    )
    .await;
    assert_eq!(done["run"]["status"], "completed", "{done}");
    let settled = data(server.get(&occurrence)).await;
    assert_eq!(settled["run_id"], next);
    assert_eq!(settled["status"], "succeeded");
    server.stop().await;
}

#[tokio::test]
async fn dictation_preserves_raw_speech_and_respects_thread_and_project_grants() {
    use axum::{Json, Router, body::Bytes, http::HeaderMap, routing::post};
    use base64::{Engine as _, engine::general_purpose::STANDARD};
    use owlagent::model::testing::ScriptedModel;
    use std::{fs, sync::Arc};
    const WAV: &[u8] = b"RIFF\x26\0\0\0WAVEfmt \x10\0\0\0\x01\0\x01\0\x80\x3e\0\0\0\x7d\0\0\x02\0\x10\0data\x02\0\0\0\0\0";
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}/v1", listener.local_addr().unwrap());
    let peer = tokio::spawn(async move {
        axum::serve(
            listener,
            Router::new().route(
                "/v1/audio/transcriptions",
                post(async |headers: HeaderMap, body: Bytes| {
                    assert_eq!(headers["authorization"], "Bearer fixture-key");
                    assert!(
                        headers["content-type"]
                            .to_str()
                            .unwrap()
                            .starts_with("multipart/form-data; boundary=")
                    );
                    assert!(body.windows(WAV.len()).any(|w| w == WAV));
                    Json(json!({"text":"raw heard words"}))
                }),
            ),
        )
        .await
        .unwrap();
    });
    let dir = tempfile::tempdir().unwrap();
    let project = dir.path().join("workspace");
    fs::create_dir(&project).unwrap();
    fs::write(project.join("GLOSSARY.md"), "ProjectTerminologyFixture").unwrap();
    fs::write(dir.path().join("AGENTS.md"), "PrivateInstanceFixture").unwrap();
    fs::write(dir.path().join("owlagent.yaml"), json!({
        "pricing":{"auto_refresh":false},"providers":{"gateway":{"kind":"openai_compatible","base_url":endpoint,"allow_loopback":true}},
        "dictation":{"backend":"openai_transcribe","model":"gateway/gpt-transcribe","cleanup_model":"gateway/cleanup"},
        "projects":{"shared":{"roots":[project]}}
    }).to_string()).unwrap();
    let failed_cleanup = Arc::new(ScriptedModel::from_steps([]));
    let model = failed_cleanup.clone();
    let server = Server::start(dir.path(), move |path| {
        let registry = CredentialRegistry::open(path)?;
        *registry.fixture.lock().unwrap() = Some(model);
        Ok(registry)
    })
    .await;
    server.vault("gateway", "fixture-key").await;
    let thread = data(server.post("threads", &json!({"project_id":"shared"}))).await;
    let id = thread["thread_id"].as_str().unwrap();
    let guest_view = super::sharing::Guest::new(&server, "thread", id, "view").await;
    let guest_thread = super::sharing::Guest::new(&server, "thread", id, "prompt").await;
    let guest_project = super::sharing::Guest::new(&server, "project", "shared", "prompt").await;
    let body =
        json!({"wav_base64":STANDARD.encode(WAV),"thread_id":id,"context":"GuestComposerFixture"});
    assert_eq!(
        guest_view
            .request(&server, Method::POST, "dictation")
            .json(&body)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::FORBIDDEN
    );
    for guest in [&guest_thread, &guest_project] {
        let result = data(
            guest
                .request(&server, Method::POST, "dictation")
                .json(&body),
        )
        .await;
        assert_eq!(
            result,
            json!({"text":"raw heard words","warning":"cleanup_failed"})
        );
    }
    let requests = failed_cleanup.received();
    assert_eq!(requests.len(), 2);
    let thread = serde_json::to_string(&requests[0].0.history().messages).unwrap();
    let project = serde_json::to_string(&requests[1].0.history().messages).unwrap();
    assert!(
        thread.contains("GuestComposerFixture") && !thread.contains("ProjectTerminologyFixture"),
        "{thread}"
    );
    assert!(project.contains("ProjectTerminologyFixture"), "{project}");
    assert!(
        !thread.contains("PrivateInstanceFixture") && !project.contains("PrivateInstanceFixture")
    );
    server.stop().await;
    peer.abort();
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "drive the scripted assistant across two runs and restart"
)]
async fn bot_introduces_once_and_mounts_a_target_in_a_quiet_heartbeat() {
    use owlagent::model::{
        FinishReason, PartKind, PartValue,
        testing::{ScriptedModel, Step, StepBarrier},
    };
    use std::{fs, sync::Arc};
    let dir = tempfile::tempdir().unwrap();
    let workspace = dir.path().join("bot");
    crate::files::private_dir(&workspace).unwrap();
    let target = dir.path().join("project");
    fs::create_dir(&target).unwrap();
    fs::write(
        workspace.join("AGENTS.md"),
        "Assistant-specific project guidance marker",
    )
    .unwrap();
    fs::write(
        workspace.join("HEARTBEAT.md"),
        "Initial checklist must not be cached",
    )
    .unwrap();
    fs::write(dir.path().join("owlagent.yaml"),format!("webui:\n  bot:\n    enabled: true\n    heartbeat_enabled: false\nprojects:\n  demo:\n    roots: [{}]\n",target.display())).unwrap();
    let (mut intro_gate, intro_wait) = StepBarrier::pair();
    let (mut beat_gate, beat_wait) = StepBarrier::pair();
    let mut intro = vec![Step::Pause(intro_wait)];
    intro.extend(super::done());
    let call = |name: &str, arguments: Value| {
        super::turn(
            PartKind::FunctionCall {
                name: name.to_owned(),
                provider_call_id: None,
            },
            PartValue::Arguments(arguments.to_string()),
            FinishReason::ToolRequest,
        )
    };
    let mut beat = vec![Step::Pause(beat_wait)];
    beat.extend(call("open_environment_target", json!({"target":"demo:1"})));
    let model = Arc::new(ScriptedModel::from_steps([
        intro,
        beat,
        call("finish_silently", json!({})),
        super::done(),
    ]));
    let observed = model.clone();
    let server = Server::start(dir.path(), move |root| {
        let registry = CredentialRegistry::open(root)?;
        *registry.fixture.lock().unwrap() = Some(model);
        Ok(registry)
    })
    .await;
    let db = || rusqlite::Connection::open(dir.path().join("data/state.db")).unwrap();
    let run = || {
        db().query_row(
            "SELECT run_id FROM bot_inputs WHERE run_id IS NOT NULL ORDER BY rowid DESC LIMIT 1",
            [],
            |r| r.get::<_, String>(0),
        )
        .unwrap()
    };
    tokio::time::timeout(LIMIT, intro_gate.arrived())
        .await
        .unwrap()
        .unwrap();
    let first = run();
    assert_eq!(
        db().query_row(
            "SELECT input_id FROM bot_inputs WHERE run_id=?",
            [&first],
            |r| r.get::<_, String>(0)
        )
        .unwrap(),
        "input-workspace-introduction"
    );
    assert!(intro_gate.release());
    let intro = tool(
        &server,
        "wait_run",
        json!({"run_id":first,"timeout_ms":5000}),
    )
    .await;
    assert_eq!(intro["run"]["status"], "completed");
    let status = tool(&server, "manage_bot", json!({"action":"status"})).await;
    assert_eq!(status["data"]["introduced"], true);
    assert_eq!(status["data"]["unread"], 1);
    let fresh = "Fresh heartbeat checklist after first admission";
    fs::write(workspace.join("HEARTBEAT.md"), fresh).unwrap();
    assert_eq!(
        server
            .post("bot/heartbeat", &json!({}))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::ACCEPTED
    );
    tokio::time::timeout(LIMIT, beat_gate.arrived())
        .await
        .unwrap()
        .unwrap();
    let second = run();
    assert_ne!(first, second);
    let history =
        |i: usize| serde_json::to_string(&observed.received()[i].0.history().messages).unwrap();
    assert!(history(1).contains(fresh));
    assert!(!history(1).contains("Initial checklist must not be cached"));
    assert!(beat_gate.release());
    let beat = tool(
        &server,
        "wait_run",
        json!({"run_id":second,"timeout_ms":5000}),
    )
    .await;
    assert_eq!(beat["run"]["status"], "completed");
    assert!(history(2).contains("target-"), "{}", history(2));
    assert_eq!(
        tool(&server, "manage_bot", json!({"action":"status"})).await["data"]["unread"],
        1
    );
    server.stop().await;
    let server = Server::start(dir.path(), CredentialRegistry::open).await;
    assert_eq!(
        tool(&server, "manage_bot", json!({"action":"status"})).await["data"]["introduced"],
        true
    );
    assert_eq!(
        db().query_row(
            "SELECT count(*) FROM bot_inputs WHERE input_id='input-workspace-introduction'",
            [],
            |r| r.get::<_, u64>(0)
        )
        .unwrap(),
        1
    );
    server.stop().await;
}
