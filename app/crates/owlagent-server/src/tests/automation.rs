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

pub(super) async fn tool(server: &Server, name: &str, arguments: Value) -> Value {
    let output = call_tool(server, name, arguments).await;
    assert_ne!(output["ok"], false, "{name}: {output}");
    output
}

pub(super) async fn call_tool(server: &Server, name: &str, arguments: Value) -> Value {
    let rpc = data(rpc(
        server,
        "tools/call",
        &json!({"name":name,"arguments":arguments}),
    ))
    .await;
    assert!(rpc["error"].is_null(), "{name}: {rpc}");
    rpc["result"]["structuredContent"].clone()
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
    for path in ["schedules", "bot", "push/configuration", "models/controls"] {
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
        tool(&server, "list_schedules", json!({})).await["data"]["schedules"]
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
    let snapshot = tool(
        &server,
        "manage_run",
        json!({"action":"inspect","run_id":run}),
    )
    .await;
    let active = &snapshot["run"];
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
    let old = tool(&server, "wait_run", json!({"run_id":run})).await;
    assert_eq!(old["run"]["human_input"], false);
    assert_eq!(old["run"]["pending_approvals"], json!([]));
    server.stop().await;
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "exercise the cross-family fence and restart/approval against real SQLite"
)]
async fn deleting_a_schedule_creator_cannot_strand_another_threads_approval() {
    let dir = tempfile::tempdir().unwrap();
    let fixture = super::approval_fixture(dir.path());
    let (server, app) = Server::inspected_with(dir.path(), fixture.clone()).await;
    let thread = data(server.post("threads", &json!({}))).await;
    let id = thread["thread_id"].as_str().unwrap();
    let schedule = data(server.post(
        "schedules",
        &json!({
            "name":"Needs approval","prompt":"Write a note","target":{"mode":"new_thread"},
            "rule":{"kind":"interval","seconds":3600}
        }),
    ))
    .await;
    let sid = schedule["schedule_id"].as_str().unwrap();
    let (creator, schedule_id) = (id.to_owned(), sid.to_owned());
    app.db
        .write(move |db| {
            db.execute(
                "UPDATE schedules SET created_by_thread_id=?1 WHERE schedule_id=?2",
                [&creator, &schedule_id],
            )?;
            Ok(())
        })
        .await
        .unwrap();
    let running = await_occurrence(&server, &app, sid).await;
    let occ = running["occurrence_id"].as_str().unwrap();
    let run = running["run_id"].as_str().unwrap();
    assert_ne!(running["thread_id"], id);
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
    let delete = |server: &Server| {
        server
            .client
            .delete(server.url(&format!("threads/{id}?expected_metadata_version=1")))
            .bearer_auth(&server.file.api_key)
    };
    assert_eq!(
        delete(&server).send().await.unwrap().status(),
        StatusCode::CONFLICT
    );
    drop(app);
    server.stop().await;

    let server = Server::start(dir.path(), fixture).await;
    let snapshot = tool(
        &server,
        "manage_run",
        json!({"action":"inspect","run_id":run}),
    )
    .await;
    let active = &snapshot["run"];
    assert_eq!(active["run_id"], run);
    let occurrence = format!("schedules/{sid}/occurrences/{occ}");
    let recovered = data(server.get(&occurrence)).await;
    assert_eq!(recovered["run_id"], run);
    assert_eq!(recovered["status"], "running");
    let generated = recovered["thread_id"].as_str().unwrap();
    let (focus, state) = server.focus_snapshot(generated).await;
    let run_view = data(server.get(&format!("runs?active=true&run_id={run}"))).await;
    for field in ["approval_soft_deadline", "approval_hard_deadline"] {
        assert!(run_view[0][field].is_i64());
        assert_eq!(state["active_run"][field], run_view[0][field]);
    }
    drop(focus);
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
    let old = tool(&server, "wait_run", json!({"run_id":run})).await;
    assert_eq!(old["run"]["human_input"], false);
    assert_eq!(old["run"]["pending_approvals"], json!([]));
    assert_eq!(
        delete(&server).send().await.unwrap().status(),
        StatusCode::NO_CONTENT
    );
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
                    assert!(
                        body.windows(b"fixture-transcribe".len())
                            .any(|w| w == b"fixture-transcribe")
                    );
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
        "dictation":{"backend":"auto","model":"gateway/fixture-transcribe","cleanup_model":"gateway/cleanup"},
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
    assert_eq!(data(server.get("threads/thread_bot")).await["kind"], "bot");
    assert_eq!(data(server.get("threads")).await, json!([]));
    assert_eq!(
        data(server.get("runs?active=true")).await[0]["thread_id"],
        "thread_bot"
    );
    drop(server.focus("thread_bot").await);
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
    assert_eq!(
        data(server.get("bot/messages")).await["messages"][0]["role"],
        "assistant"
    );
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

#[tokio::test]
async fn bot_inbox_pages_owner_receipts_and_bars_thread_shares() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("owlagent.yaml"),
        "webui:\n  bot:\n    enabled: true\n    heartbeat_enabled: false\n",
    )
    .unwrap();
    let server = Server::start(dir.path(), CredentialRegistry::open).await;
    assert_eq!(
        server
            .post("bot/pause", &json!({}))
            .send()
            .await
            .unwrap()
            .status(),
        204
    );
    let a = data(server.post("bot/messages", &json!({"text":"first owner message"}))).await;
    let b = data(server.post("bot/messages", &json!({"text":"second owner message"}))).await;
    // A backwards wall clock does not reorder messages already accepted by the writer.
    let db = rusqlite::Connection::open(dir.path().join("data/state.db")).unwrap();
    db.busy_timeout(std::time::Duration::from_secs(5)).unwrap();
    db.execute(
        "UPDATE bot_messages SET created_at=CASE WHEN message_id=? THEN 2 ELSE 1 END",
        [a["input_id"].as_str().unwrap()],
    )
    .unwrap();
    drop(db);
    let page = data(server.get("bot/messages?limit=1")).await;
    let cursor = page["next_cursor"].as_str().unwrap();
    assert_eq!(page["messages"][0]["message_id"], cursor);
    let older = data(server.get(&format!("bot/messages?limit=1&before={cursor}"))).await;
    assert!(older["next_cursor"].is_null());
    assert_eq!(page["messages"][0]["message_id"], b["input_id"]);
    assert_eq!(older["messages"][0]["message_id"], a["input_id"]);
    assert_eq!(page["messages"][0]["role"], "user");
    assert_eq!(older["messages"][0]["role"], "user");
    let denied = server
        .post(
            "shares",
            &json!({"scope":"thread","target_id":"thread_bot","permission":"view"}),
        )
        .send()
        .await
        .unwrap();
    assert_eq!(denied.status(), 404);
    server.stop().await;
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "one Bot conversation covers enqueue, draft rollback, and model delivery"
)]
async fn bot_send_consumes_draft_with_owned_attachment_and_delivers_fifo() {
    use super::{ScriptedModel, done, segment};
    use std::sync::Arc;

    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("owlagent.yaml"),
        "webui:\n  bot:\n    enabled: true\n    heartbeat_enabled: false\n",
    )
    .unwrap();
    let (server, app) = Server::inspected(dir.path()).await;
    assert_eq!(
        server
            .post("bot/pause", &json!({}))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::NO_CONTENT
    );
    app.db
        .write(|db| {
            db.execute("UPDATE bot_state SET introduced=1 WHERE singleton=1", [])?;
            Ok(())
        })
        .await
        .unwrap();
    let model = Arc::new(ScriptedModel::from_steps([done()]));
    *app.credentials.fixture.lock().unwrap() = Some(model.clone());
    let id = crate::bot::ID;
    tokio::time::timeout(LIMIT, async {
        while !server
            .get(&format!("threads/{id}"))
            .send()
            .await
            .unwrap()
            .status()
            .is_success()
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let send = |body| server.post("bot/messages", &body);
    let a = data(send(json!({"text":"first FIFO marker"}))).await;
    let b = data(send(json!({"parts":["second FIFO marker"]}))).await;
    let first = a["input_id"].as_str().unwrap().to_owned();
    let second = b["input_id"].as_str().unwrap().to_owned();
    app.db
        .write(move |db| {
            for (old, new) in [(first, "zz-first"), (second, "aa-second")] {
                db.execute(
                    "UPDATE bot_inbox SET envelope_id=?1,created_at=0 WHERE envelope_id=?2",
                    rusqlite::params![new, old],
                )?;
                db.execute(
                    "UPDATE bot_messages SET message_id=?1,created_at=0 WHERE message_id=?2",
                    rusqlite::params![new, old],
                )?;
            }
            Ok(())
        })
        .await
        .unwrap();
    let other = data(server.post("threads", &json!({}))).await;
    let upload = |thread: &str| {
        server
            .client
            .post(server.url(&format!("threads/{thread}/attachments")))
            .bearer_auth(&server.file.api_key)
            .query(&[
                ("filename", "bot-cells.xlsx"),
                ("media_type", crate::native_documents::XLSX_MEDIA_TYPE),
            ])
            .body(crate::native_documents::tests::sample_workbook())
    };
    let foreign = data(upload(other["thread_id"].as_str().unwrap())).await;
    assert_eq!(
        send(json!({"parts":[{"attachment_id":foreign["attachment_id"]}]}))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::NOT_FOUND
    );
    let sheet = data(upload(id)).await;
    let att = sheet["attachment_id"].as_str().unwrap();
    let scope = format!("thread:{id}");
    let mut editor = super::drafts::Editor::open(&server, &scope).await;
    let capture = editor.saturated_attachment(att).await;
    let parts = json!([{"attachment_id":att}]);
    let mut wrong = capture.clone();
    wrong.draft_id = crate::threads::new_id("draft");
    assert_eq!(
        send(json!({"parts":parts,"draft":wrong}))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::CONFLICT
    );
    let pending = data(server.get("bot/messages")).await;
    assert_eq!(pending["messages"].as_array().unwrap().len(), 2);
    assert_ne!(
        super::drafts::Editor::open(&server, &scope).await.text(),
        ""
    );
    let accepted = data(send(json!({"parts":parts,"draft":capture}))).await;
    assert_eq!(
        super::drafts::Editor::open(&server, &scope).await.text(),
        ""
    );
    let messages = data(server.get("bot/messages")).await;
    let message = &messages["messages"][0];
    assert_eq!(message["message_id"], accepted["input_id"]);
    assert_eq!(message["text"], "");
    assert_eq!(message["attachments"][0]["attachment_id"], att);
    assert_eq!(message["attachments"][0]["text_offset"], 0);
    assert_eq!(messages["messages"][1]["message_id"], "aa-second");
    assert_eq!(messages["messages"][2]["message_id"], "zz-first");
    app.db
        .write(|db| {
            crate::bot::enqueue(
                db,
                "heartbeat-fixture",
                "heartbeat",
                &json!({"text":"heartbeat marker"}),
            )
        })
        .await
        .unwrap();
    let mut focus = server.focus(id).await;
    assert_eq!(
        server
            .post("bot/resume", &json!({}))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::NO_CONTENT
    );
    let (_, terminal) = segment(&mut focus, "completed").await;
    let calls = model.received();
    assert_eq!(calls.len(), 1);
    let prompt = serde_json::to_string(&calls[0].0.history().messages).unwrap();
    let heartbeat = prompt.find("heartbeat marker").unwrap();
    let first = prompt.find("first FIFO marker").unwrap();
    let second = prompt.find("second FIFO marker").unwrap();
    assert!(heartbeat < first && first < second, "{prompt}");
    assert!(prompt.contains("snow&ice"), "{prompt}");
    let messages = data(server.get("bot/messages")).await;
    let attached = messages["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["message_id"] == accepted["input_id"])
        .unwrap();
    assert_eq!(attached["run_id"], terminal["run_id"]);
    let display = data(server.get(&format!("threads/{id}/display"))).await;
    assert!(!display.to_string().contains("snow&ice"));
    assert!(!messages.to_string().contains("snow&ice"));
    drop((editor, focus, app));
    server.stop().await;
}

#[tokio::test]
async fn management_mcp_preserves_nested_query_fences_and_scope() {
    let (endpoint, _, peer_task) = super::mcp::peer().await;
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("project");
    std::fs::create_dir(&root).unwrap();
    std::fs::write(
        root.join(".mcp.json"),
        json!({"mcpServers":{"repo":{"url":endpoint}}}).to_string(),
    )
    .unwrap();
    let server = Server::start(dir.path(), CredentialRegistry::open).await;
    let project = tool(
        &server,
        "create_project",
        json!({"name":"Project","roots":[root]}),
    )
    .await;
    let project_id = project["project"]["id"].as_str().unwrap();
    let listed = data(server.get(&format!("projects/{project_id}/mcp"))).await;
    let trusted = server
        .post(
            &format!("projects/{project_id}/mcp/repo/trust"),
            &json!({"expected_sha256":listed[0]["config_sha256"]}),
        )
        .send()
        .await
        .unwrap();
    assert_eq!(trusted.status(), StatusCode::NO_CONTENT);
    let probe = tool(
        &server,
        "manage_environment",
        json!({"action":"mcp_probe","server_id":"repo","input":{"project_id":project_id}}),
    )
    .await;
    assert_eq!(probe["data"]["tools"], json!(["lookup"]));

    tool(&server, "manage_memory", json!({"action":"write","scope":"global","input":{"path":"note.md","expected_version":null,"text":"This is a file."}})).await;
    let read = tool(
        &server,
        "manage_memory",
        json!({"action":"read","scope":"global","input":{"path":"note.md"}}),
    )
    .await;
    assert_eq!(read["data"][0]["text"], "This is a file.");
    let list = tool(
        &server,
        "manage_memory",
        json!({"action":"list_files","scope":"global","input":{"path":"not-a-filter.md"}}),
    )
    .await;
    assert!(list["data"].to_string().contains("note.md"));
    let missing = call_tool(
        &server,
        "manage_memory",
        json!({"action":"read","scope":"global"}),
    )
    .await;
    assert_eq!(missing["error"]["code"], "invalid_arguments");

    let created = tool(&server, "create_thread", json!({"title":"Disposable"})).await;
    let id = created["thread_id"].as_str().unwrap();
    let row = data(server.get(&format!("threads/{id}"))).await;
    let delete = |version: Value| json!({"action":"delete","thread_id":id,"input":{"expected_metadata_version":version,"stop_active":false,"cascade_workers":false,"workspace_session":false}});
    let stale = call_tool(&server, "manage_thread", delete(json!(0))).await;
    assert_eq!(stale["error"]["code"], "conflict");
    tool(
        &server,
        "manage_thread",
        delete(row["metadata_version"].clone()),
    )
    .await;
    let deleted = call_tool(&server, "get_thread", json!({"thread_id":id})).await;
    assert_eq!(deleted["error"]["code"], "not_found");
    server.stop().await;
    peer_task.abort();
}

#[tokio::test]
async fn management_mcp_can_resolve_a_pending_approval_without_a_focus_socket() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::start(dir.path(), super::approval_fixture(dir.path())).await;
    let thread = tool(&server, "create_thread", json!({})).await;
    let id = thread["thread_id"].as_str().unwrap();
    let sent = tool(
        &server,
        "send_thread_message",
        json!({"thread_id":id,"message":"Write a note"}),
    )
    .await;
    let run = sent["run_id"].as_str().unwrap_or_else(|| panic!("{sent}"));
    let held = tool(&server, "wait_run", json!({"run_id":run,"timeout_ms":5000})).await;
    let held = &held["run"];
    let request = &held["pending_approvals"][0];
    assert_eq!(held["human_input"], true);
    assert!(held["latest_cut_id"].is_string());
    assert!(request["request_id"].is_string());
    assert_eq!(request["kind"], "approval");
    assert!(!request.to_string().contains("never"));
    let activity = tool(&server, "get_thread", json!({"thread_id":id})).await;
    assert_eq!(
        activity["thread"]["thread"]["root_activity"],
        json!({"state":"waiting_approval","run_id":run,"available_actions":["respond","cancel"]})
    );
    let respond = |revision| {
        json!({"action":"approval","run_id":run,"input":{
        "expected_cut_id":held["latest_cut_id"],"expected_approval_revision":revision,
        "entries":[{"request_id":request["request_id"],"decision":"deny"}]}})
    };
    let bad = call_tool(&server, "respond_to_run", respond(json!(0))).await;
    assert_eq!(bad["error"]["code"], "conflict");
    let receipt = tool(
        &server,
        "respond_to_run",
        respond(held["approval_revision"].clone()),
    )
    .await;
    let next = &receipt["data"]["run_id"];
    assert!(next.is_string());
    let done = tool(
        &server,
        "wait_run",
        json!({"run_id":next,"timeout_ms":5000}),
    )
    .await;
    assert_eq!(done["run"]["status"], "completed");
    let old = tool(&server, "wait_run", json!({"run_id":run,"timeout_ms":5000})).await;
    assert_eq!(old["timed_out"], false);
    assert_eq!(old["run"]["human_input"], false);
    assert_eq!(old["run"]["pending_approvals"], json!([]));
    server.stop().await;
}

#[tokio::test]
async fn scheduled_ready_handoff_keeps_its_occurrence_and_generated_chat_is_separate() {
    use owlagent::model::testing::{ScriptedModel, Step, StepBarrier};
    use std::sync::Arc;
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("owlagent.yaml"),
        "auto_chat_title: true\ninput_prediction:\n  enabled: true\n",
    )
    .unwrap();
    let start = |steps| {
        Server::start(dir.path(), move |root| {
            let registry = CredentialRegistry::open(root)?;
            *registry.fixture.lock().unwrap() = Some(Arc::new(ScriptedModel::from_steps([steps])));
            Ok(registry)
        })
    };
    let (mut initial, pause) = StepBarrier::pair();
    let mut steps = vec![Step::Pause(pause)];
    steps.extend(super::done());
    let server = start(steps).await;
    let schedule = data(server.post(
        "schedules",
        &json!({
            "name":"Restart test","prompt":"Check the schedule","target":{"mode":"new_thread"},
            "rule":{"kind":"interval","seconds":3600}
        }),
    ))
    .await;
    let sid = schedule["schedule_id"].as_str().unwrap();
    let accepted = data(server.post(&format!("schedules/{sid}/run"), &json!({}))).await;
    let occ = accepted["occurrence_id"].as_str().unwrap();
    let path = format!("schedules/{sid}/occurrences/{occ}");
    tokio::time::timeout(LIMIT, initial.arrived())
        .await
        .unwrap()
        .unwrap();
    let active = data(server.get(&path)).await;
    let run = active["run_id"].as_str().unwrap();
    let id = active["thread_id"].as_str().unwrap();
    let db_path = dir.path().join("data/state.db");
    let crash = dir.path().join("ready.db");
    {
        let db = rusqlite::Connection::open(&db_path).unwrap();
        let cut: String = db.query_row("SELECT latest_boundary_kind FROM runs JOIN restart_handoffs USING(run_id) WHERE run_id=? AND state='watching'", [run], |r| r.get(0)).unwrap();
        assert_eq!(cut, "ReadyForModel");
        db.execute("VACUUM INTO ?", [crash.to_str().unwrap()])
            .unwrap();
    }
    assert!(initial.release());
    tool(&server, "wait_run", json!({"run_id":run,"timeout_ms":5000})).await;
    server.stop().await;
    std::fs::copy(crash, &db_path).unwrap();

    let (mut recovered, pause) = StepBarrier::pair();
    let mut steps = vec![Step::Pause(pause)];
    steps.extend(super::done());
    let server = start(steps).await;
    tokio::time::timeout(LIMIT, recovered.arrived())
        .await
        .unwrap()
        .unwrap();
    let during = data(server.get(&path)).await;
    let next = during["run_id"].as_str().unwrap();
    assert_ne!(next, run);
    assert_eq!(during["thread_id"], id);
    assert_eq!(during["status"], "running");
    let duplicate = server
        .post(&format!("schedules/{sid}/run"), &json!({}))
        .send()
        .await
        .unwrap();
    assert_eq!(duplicate.status(), StatusCode::CONFLICT);
    assert!(recovered.release());
    let outcome = tool(
        &server,
        "wait_run",
        json!({"run_id":next,"timeout_ms":5000}),
    )
    .await;
    assert_eq!(outcome["run"]["status"], "completed");
    let settled = data(server.get(&path)).await;
    assert_eq!(settled["status"], "succeeded");
    assert_eq!(settled["unread"], true);
    {
        let db = rusqlite::Connection::open(db_path).unwrap();
        let (title, unread, first, draft, auxiliary): (String, bool, bool, bool, bool) = db.query_row("SELECT title,unread,first_human_completed,
            EXISTS(SELECT 1 FROM composer_drafts WHERE thread_id=?1),EXISTS(SELECT 1 FROM auxiliary_jobs WHERE thread_id=?1)
            FROM threads WHERE thread_id=?1", [id], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?))).unwrap();
        assert!(title.starts_with("Restart test"), "{title}");
        assert!(!unread && !first && !draft && !auxiliary);
    }
    server.stop().await;
}

#[tokio::test]
async fn schedule_retention_preserves_a_generated_family_with_a_suspended_child() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("owlagent.yaml"),
        json!({"projects":{"sample":{"roots":[dir.path()]}}}).to_string(),
    )
    .unwrap();
    let (server, app) = Server::inspected(dir.path()).await;
    let thread = data(server.post("threads", &json!({"project_id":"sample"}))).await;
    let id = thread["thread_id"].as_str().unwrap().to_owned();
    let schedule = data(server.post(
        "schedules",
        &json!({
            "name":"Retention fixture","prompt":"Check something","target":{"mode":"new_thread"},
            "rule":{"kind":"interval","seconds":3600}
        }),
    ))
    .await;
    let sid = schedule["schedule_id"].as_str().unwrap().to_owned();
    let key = id.clone();
    app.db.write(move |tx| {
        tx.execute("UPDATE threads SET schedule_id=?1,schedule_occurrence_id='fixture', touched_at='2026-01-01T00:00:00Z' WHERE thread_id=?2", rusqlite::params![sid,key])?;
        // The target is on a later cap page, not the prefix of newer protected roots.
        for n in 0..90 {
            let id = format!("thread_{n:032x}");
            tx.execute("INSERT INTO threads(thread_id,lineage_id,kind,pinned_at,schedule_id,schedule_occurrence_id,
                created_at,updated_at,activity_at,touched_at) VALUES(?1,?1,'root','2026-02-01',?2,?1,
                '2026-02-01','2026-02-01','2026-02-01','2026-02-01')", rusqlite::params![id,sid])?;
        }
        tx.execute("INSERT INTO threads(thread_id,lineage_id,kind,parent_thread_id,title,auto_followup,created_at,updated_at,activity_at,touched_at)
            VALUES('thread_ffffffffffffffffffffffffffffffff','child-lineage','async_child',?,'Protected child',0,'now','now','now','now')", [&key])?;
        tx.execute("INSERT INTO runs(run_id,thread_id,instance_id,writer_epoch,composition_digest,status,started_at,ended_at)
            VALUES('suspended','thread_ffffffffffffffffffffffffffffffff','prior',1,'composition','provider_suspended','now','now')", [])?;
        Ok(())
    }).await.unwrap();
    let promotion = server
        .client
        .patch(server.url(&format!("threads/{id}")))
        .bearer_auth(&server.file.api_key)
        .json(&json!({"expected_metadata_version":thread["metadata_version"],"role":"coordinator"}))
        .send()
        .await
        .unwrap();
    assert_eq!(promotion.status(), StatusCode::NOT_FOUND);
    let present = || {
        app.db.read(|db| Ok(db.query_row("SELECT count(*) FROM threads WHERE schedule_occurrence_id='fixture' OR thread_id='thread_ffffffffffffffffffffffffffffffff'", [], |r| r.get::<_,usize>(0))?))
    };
    crate::schedules::prune_generated(&app).await.unwrap();
    assert_eq!(present().await.unwrap(), 2);
    app.db
        .write(|tx| {
            tx.execute(
                "UPDATE runs SET status='completed' WHERE run_id='suspended'",
                [],
            )?;
            Ok(())
        })
        .await
        .unwrap();
    crate::schedules::prune_generated(&app).await.unwrap();
    assert_eq!(present().await.unwrap(), 0);
    drop(app);
    server.stop().await;
}

#[tokio::test]
async fn owner_edit_keeps_the_creator_quota_for_new_thread_schedules() {
    let dir = tempfile::tempdir().unwrap();
    let (server, app) = Server::inspected(dir.path()).await;
    let owner = data(server.post("threads", &json!({}))).await;
    let id = owner["thread_id"].as_str().unwrap().to_owned();
    let mut input = json!({"name":"Additional schedule","prompt":"Check status","target":{"mode":"new_thread"},
        "enabled":false,"rule":{"kind":"interval","seconds":3600},"max_runs":12});
    let reserve = data(server.post("schedules", &input)).await;
    let disabled = reserve["schedule_id"].as_str().unwrap().to_owned();
    let key = disabled.clone();
    app.db.write(move |tx| {
        tx.execute("UPDATE schedules SET created_by_thread_id=? WHERE schedule_id=?", [&id,&key])?;
        for count in 0..10 {
            tx.execute("INSERT INTO schedules(schedule_id,name,prompt,target_mode,rule_kind,rule_json,enabled,next_at,max_lateness_seconds,created_at,updated_at,created_by_thread_id)
                SELECT ?1,name,prompt,target_mode,rule_kind,rule_json,1,unixepoch()+3600,max_lateness_seconds,created_at,updated_at,created_by_thread_id FROM schedules WHERE schedule_id=?2", [&format!("sch_{count:032x}"),&key])?;
        }
        Ok(())
    }).await.unwrap();
    input["enabled"] = json!(true);
    let request = || {
        server
            .client
            .put(server.url(&format!("schedules/{disabled}")))
            .bearer_auth(&server.file.api_key)
            .json(&json!({"version":reserve["version"],"schedule":input}))
    };
    assert_eq!(
        request().send().await.unwrap().status(),
        StatusCode::CONFLICT
    );
    app.db
        .write(|tx| {
            tx.execute(
                "UPDATE schedules SET enabled=0 WHERE schedule_id='sch_00000000000000000000000000000000'",
                [],
            )?;
            Ok(())
        })
        .await
        .unwrap();
    assert_eq!(data(request()).await["schedule"]["enabled"], true);
    drop(app);
    server.stop().await;
}

async fn await_occurrence(server: &Server, app: &crate::http::Shared, schedule: &str) -> Value {
    let mut events = app.hub.notifications();
    let receipt = data(server.post(&format!("schedules/{schedule}/run"), &json!({}))).await;
    let suffix = receipt["occurrence_id"].as_str().unwrap();
    let path = format!("schedules/{schedule}/occurrences/{suffix}");
    tokio::time::timeout(LIMIT, async {
        loop {
            let occurrence = data(server.get(&path)).await;
            if occurrence["status"] != "dispatching" {
                break occurrence;
            }
            events.recv().await.unwrap();
        }
    })
    .await
    .unwrap()
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "cover dispatch and writer fences across both live pause and restart"
)]
async fn bot_schedule_rechecks_pause_at_dispatch_and_steering_then_disable_after_restart() {
    use owlagent::model::testing::{ScriptedModel, Step, StepBarrier};
    let dir = tempfile::tempdir().unwrap();
    let config = dir.path().join("owlagent.yaml");
    std::fs::write(
        &config,
        "webui:\n  bot:\n    enabled: true\n    heartbeat_enabled: false\n",
    )
    .unwrap();
    let (mut paused, wait) = StepBarrier::pair();
    let mut turn = vec![Step::Pause(wait)];
    turn.extend(super::done());
    let (server, app) = Server::inspected_with(dir.path(), move |root| {
        let registry = CredentialRegistry::open(root)?;
        *registry.fixture.lock().unwrap() =
            Some(std::sync::Arc::new(ScriptedModel::from_steps([turn])));
        Ok(registry)
    })
    .await;
    tokio::time::timeout(LIMIT, paused.arrived())
        .await
        .unwrap()
        .unwrap();
    let schedule = data(server.post("schedules", &json!({"name":"Bot schedule","prompt":"Review work",
        "target":{"mode":"thread","thread_id":"thread_bot"},"rule":{"kind":"interval","seconds":3600}}))).await;
    let sid = schedule["schedule_id"].as_str().unwrap();
    assert_eq!(
        server
            .post("bot/pause", &json!({}))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::NO_CONTENT
    );
    let skipped = await_occurrence(&server, &app, sid).await;
    assert_eq!(skipped["status"], "skipped");
    assert_eq!(skipped["outcome"], crate::bot::NOT_DISPATCHABLE);
    let active = app
        .db
        .read(|db| {
            Ok(db.query_row(
                "SELECT run_id FROM runs WHERE thread_id='thread_bot' AND ended_at IS NULL",
                [],
                |r| r.get::<_, String>(0),
            )?)
        })
        .await
        .unwrap();
    let steer = crate::runs::steer_scheduled_bot(
        &app,
        active.clone(),
        owlagent_protocol::Steer {
            submission_id: "blocked".into(),
            input_id: "blocked".into(),
            mode: owlagent_protocol::SteerMode::Queued,
            parts: vec![json!("No delivery")],
            draft: None,
        },
    )
    .await
    .unwrap_err();
    assert_eq!(
        crate::http::ApiError::from(steer).1,
        Some(crate::bot::NOT_DISPATCHABLE)
    );
    assert!(paused.release());
    tool(
        &server,
        "wait_run",
        json!({"run_id":active,"timeout_ms":5000}),
    )
    .await;
    // Settlement can be observed before the mailbox drain releases the Thread gate.
    // Require the named writer rejection, not the drain's unqualified conflict.
    for bot_input in [None, Some("paused-input")] {
        let blocked = tokio::time::timeout(LIMIT, async {
            loop {
                let admission = crate::runs::start_automation(
                    &app,
                    "thread_bot".into(),
                    vec![json!("No delivery")],
                    bot_input.is_none().then(|| crate::schedules::Origin {
                        occurrence: skipped["occurrence_id"].as_str().unwrap().into(),
                        schedule: sid.into(),
                        name: "Bot schedule".into(),
                    }),
                    bot_input.map(str::to_owned),
                )
                .await
                .err()
                .expect("paused Bot admission must fail");
                let crate::http::ApiError(code, detail) = admission.into();
                if (code, detail) != (StatusCode::CONFLICT, None) {
                    break (code, detail);
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("scheduled Bot admission should reach the writer fence");
        assert_eq!(
            blocked,
            (StatusCode::CONFLICT, Some(crate::bot::NOT_DISPATCHABLE))
        );
    }
    assert_eq!(
        server
            .post("bot/resume", &json!({}))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::NO_CONTENT
    );
    drop(app);
    server.stop().await;
    std::fs::write(config, "webui:\n  bot:\n    enabled: false\n").unwrap();
    let (server, app) = Server::inspected(dir.path()).await;
    let skipped = await_occurrence(&server, &app, sid).await;
    assert_eq!(skipped["status"], "skipped");
    assert_eq!(skipped["outcome"], crate::bot::NOT_DISPATCHABLE);
    drop(app);
    server.stop().await;
}

#[tokio::test]
async fn due_heartbeat_drains_a_full_legacy_bot_inbox() {
    use owlagent::model::testing::{ScriptedModel, Step, StepBarrier};
    let dir = tempfile::tempdir().unwrap();
    let config = dir.path().join("owlagent.yaml");
    let (server, app) = Server::inspected(dir.path()).await;
    app.db.write(|tx| {
        tx.execute("UPDATE bot_state SET introduced=1,paused=0,last_heartbeat_at=1", [])?;
        tx.execute("WITH RECURSIVE samples(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM samples WHERE n<1024)
            INSERT INTO bot_inbox(envelope_id,kind,payload_json,created_at)
            SELECT 'old-'||n,'message',json_object('text','Retained'),1 FROM samples", [])?;
        Ok(())
    }).await.unwrap();
    drop(app);
    server.stop().await;
    std::fs::write(
        config,
        "webui:\n  bot:\n    enabled: true\n    heartbeat_enabled: true\n",
    )
    .unwrap();
    let (mut gate, wait) = StepBarrier::pair();
    let mut turn = vec![Step::Pause(wait)];
    turn.extend(super::done());
    let model = std::sync::Arc::new(ScriptedModel::from_steps([turn]));
    let (server, app) = Server::inspected_with(dir.path(), move |root| {
        let registry = CredentialRegistry::open(root)?;
        *registry.fixture.lock().unwrap() = Some(model);
        Ok(registry)
    })
    .await;
    tokio::time::timeout(LIMIT, gate.arrived())
        .await
        .unwrap()
        .unwrap();
    let status = data(server.get("bot")).await;
    assert_eq!(status["queued"], 993);
    assert!(status["last_heartbeat_at"].as_i64().unwrap() > 1);
    let run = app
        .db
        .read(|db| {
            Ok(db.query_row(
                "SELECT run_id FROM bot_inputs WHERE run_id IS NOT NULL",
                [],
                |r| r.get::<_, String>(0),
            )?)
        })
        .await
        .unwrap();
    assert_eq!(
        server
            .post("bot/pause", &json!({}))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::NO_CONTENT
    );
    assert!(gate.release());
    let finished = tool(&server, "wait_run", json!({"run_id":run,"timeout_ms":5000})).await;
    assert_eq!(finished["run"]["status"], "completed");
    drop(app);
    server.stop().await;
}

#[tokio::test]
async fn saving_a_key_wakes_an_idle_bot_without_a_heartbeat() {
    let dir = tempfile::tempdir().unwrap();
    let peer = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}/v1", peer.local_addr().unwrap());
    std::fs::write(dir.path().join("owlagent.yaml"), json!({"providers":{"local":{"kind":"openai_compatible","base_url":endpoint,"allow_loopback":true,"auth":{"key_ref":"bot-key"}}},
        "webui":{"bot":{"enabled":true,"heartbeat_enabled":false,"model":"local/gpt-4o-mini"}}}).to_string()).unwrap();
    let (server, app) = Server::inspected(dir.path()).await;
    let mut events = app.hub.notifications();
    let path = "auth/keys/bot-key";
    assert_eq!(data(server.get(path)).await["configured"], false);
    let set = server
        .client
        .put(server.url(path))
        .bearer_auth(&server.file.api_key)
        .json(&json!({"api_key":"fixture"}))
        .send()
        .await
        .unwrap();
    assert_eq!(set.status(), StatusCode::NO_CONTENT);
    // Admission is enough to prove the wake. No provider response is needed.
    tokio::time::timeout(LIMIT, async {
        loop {
            if app
                .db
                .read(|db| {
                    Ok(db.query_row("SELECT introduced FROM bot_state", [], |r| {
                        r.get::<_, bool>(0)
                    })?)
                })
                .await
                .unwrap()
            {
                break;
            }
            events.recv().await.unwrap();
        }
    })
    .await
    .unwrap();
    let run = app
        .db
        .read(|db| {
            Ok(db.query_row(
                "SELECT run_id FROM bot_inputs WHERE input_id='input-workspace-introduction'",
                [],
                |r| r.get::<_, String>(0),
            )?)
        })
        .await
        .unwrap();
    drop(peer);
    let finished = tool(
        &server,
        "wait_run",
        json!({"run_id":run,"timeout_ms":15000}),
    )
    .await;
    assert!(finished["run"]["ended_at"].is_string(), "{finished}");
    drop(app);
    server.stop().await;
}

#[tokio::test]
async fn reenabling_an_oauth_account_wakes_an_idle_bot_for_its_introduction() {
    use owlagent::model::oauth::OAuthClient;
    let dir = tempfile::tempdir().unwrap();
    let peer = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = peer.local_addr().unwrap();
    let open = move |root: &std::path::Path| {
        CredentialRegistry::with_client(root, OAuthClient::loopback(addr).unwrap())
    };
    let registry = open(&dir.path().join("data")).unwrap();
    let account = registry.fixture_copilot("bot").unwrap();
    let route = format!("auth/accounts/{account}");
    let set_enabled = |server: &Server, enabled| {
        server
            .client
            .patch(server.url(&route))
            .bearer_auth(&server.file.api_key)
            .json(&json!({"enabled":enabled}))
    };
    let server = Server::start(dir.path(), move |_| Ok(registry)).await;
    assert_eq!(data(set_enabled(&server, false)).await["enabled"], false);
    server.stop().await;
    std::fs::write(
        dir.path().join("owlagent.yaml"),
        json!({
            "pricing":{"auto_refresh":false},
            "providers":{"copilot":{"kind":"copilot","accounts":[account]}},
            "webui":{"bot":{"enabled":true,"heartbeat_enabled":false,"model":"copilot/example"}}
        })
        .to_string(),
    )
    .unwrap();
    let (server, app) = Server::inspected_with(dir.path(), open).await;
    // The initial tick writes its heartbeat baseline even with heartbeats off.
    // Wait for that tick to observe the disabled account and leave no work queued.
    tokio::time::timeout(LIMIT, async {
        loop {
            let (ticked, introduced, queued): (bool, bool, bool) = app.db.read(|db| Ok(db.query_row(
                "SELECT last_heartbeat_at IS NOT NULL,introduced,EXISTS(SELECT 1 FROM bot_inbox) FROM bot_state",
                [], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )?)).await.unwrap();
            assert!(!introduced && !queued);
            if ticked { break; }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    }).await.unwrap();
    let mut events = app.hub.notifications();
    assert_eq!(data(set_enabled(&server, true)).await["enabled"], true);
    let run = tokio::time::timeout(LIMIT, async {
        loop {
            use rusqlite::OptionalExtension as _;
            if let Some(run) = app.db.read(|db| Ok(db.query_row(
                "SELECT run_id FROM bot_inputs WHERE input_id='input-workspace-introduction' AND run_id IS NOT NULL",
                [], |r| r.get::<_, String>(0),
            ).optional()?)).await.unwrap() {
                break run;
            }
            events.recv().await.unwrap();
        }
    }).await.expect("enabling the account should wake the dispatcher");
    // The exact introduction was admitted. Provider output is not part of the wake contract.
    drop(peer);
    let finished = tool(
        &server,
        "wait_run",
        json!({"run_id":run,"timeout_ms":15000}),
    )
    .await;
    assert!(finished["run"]["ended_at"].is_string(), "{finished}");
    drop(app);
    server.stop().await;
}

#[tokio::test]
async fn interactive_schedule_tools_share_occurrence_pages_and_fence_the_writer() {
    use crate::schedules::{Caller, tool_call};
    let dir = tempfile::tempdir().unwrap();
    let (server, app) = Server::inspected(dir.path()).await;
    let root = data(server.post("threads", &json!({}))).await;
    let id = root["thread_id"].as_str().unwrap();
    let schedule = data(server.post("schedules", &json!({
        "name":"Owner interval", "prompt":"Fixture", "target":{"mode":"thread","thread_id":id}, "rule":{"kind":"interval","seconds":3600}
    }))).await;
    let sid = schedule["schedule_id"].as_str().unwrap();
    let store = super::coordination::db(dir.path());
    for n in 1..=3 {
        store.execute("INSERT INTO schedule_runs(occurrence_id,schedule_id,trigger,scheduled_at,status,created_at,ended_at) VALUES(?1,?2,'manual',10,'skipped',?3,?3)",rusqlite::params![format!("occ_{n:032x}"),sid,n]).unwrap();
    }
    store.execute("INSERT INTO runs(run_id,thread_id,instance_id,writer_epoch,composition_digest,status,started_at,schedule_authority) SELECT 'interactive',thread_id,'test',writer_epoch,'fixture','running','now','interactive' FROM threads WHERE thread_id=?",[id]).unwrap();
    let caller = Caller {
        thread: id.into(),
        run: "interactive".into(),
    };
    let tool_first = tool_call(
        &app,
        caller.clone(),
        "inspect_schedule_runs",
        json!({"schedule_id":sid,"limit":2}),
    )
    .await
    .unwrap();
    let route = format!("schedules/{sid}/occurrences");
    let http_first = data(server.get(&format!("{route}?limit=2"))).await;
    assert_eq!(http_first, tool_first);
    let next = tool_first["next_cursor"].as_str().unwrap();
    let second = data(server.get(&format!("{route}?limit=2&cursor={next}"))).await;
    let mcp_page = async |args| tool(&server, "manage_schedule", args).await["data"].clone();
    let mut mcp_args = json!({"action":"occurrences","schedule_id":sid,"limit":2});
    let first_mcp = mcp_page(mcp_args.clone()).await;
    assert_eq!(first_mcp, http_first);
    mcp_args["cursor"] = first_mcp["next_cursor"].clone();
    assert_eq!(mcp_page(mcp_args).await, second);
    assert_eq!(second["items"].as_array().unwrap().len(), 1);
    assert!(second["next_cursor"].is_null());
    for item in tool_first["items"].as_array().unwrap() {
        assert_ne!(item["occurrence_id"], second["items"][0]["occurrence_id"]);
    }
    let paused = tool_call(
        &app,
        caller.clone(),
        "manage_schedules",
        json!({"action":"update","schedule_id":sid,"version":schedule["version"],"enabled":false}),
    )
    .await
    .unwrap();
    assert!(tool_call(&app,caller.clone(),"manage_schedules",json!({"action":"update","schedule_id":sid,"version":paused["schedule"]["version"],"enabled":true})).await.is_err());
    assert!(
        tool_call(
            &app,
            caller.clone(),
            "manage_schedules",
            json!({"action":"delete","schedule_id":sid,"expected_version":schedule["version"]})
        )
        .await
        .is_err()
    );
    store
        .execute(
            "UPDATE runs SET schedule_authority='scheduled',schedule_id=?1,schedule_occurrence_id=?2,
            schedule_name_snapshot='Owner interval' WHERE run_id='interactive'",
            rusqlite::params![sid, format!("occ_{:032x}", 1)],
        )
        .unwrap();
    assert!(
        tool_call(
            &app,
            caller.clone(),
            "manage_schedules",
            json!({"action":"list"})
        )
        .await
        .is_err()
    );
    store.execute("UPDATE runs SET schedule_authority='interactive',schedule_id=NULL,schedule_occurrence_id=NULL,
        schedule_name_snapshot=NULL,writer_epoch=writer_epoch+1 WHERE run_id='interactive'",[]).unwrap();
    assert!(
        tool_call(
            &app,
            caller,
            "inspect_schedule_runs",
            json!({"schedule_id":sid})
        )
        .await
        .is_err()
    );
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
async fn acp_schedule_pages_and_get_keep_a_full_large_prompt_reachable() {
    use crate::schedules::{Caller, tool_call};
    let dir = tempfile::tempdir().unwrap();
    let (server, app) = Server::inspected(dir.path()).await;
    let thread = data(server.post("threads", &json!({}))).await;
    let id = thread["thread_id"].as_str().unwrap();
    let prompt = format!("x{}λy", "\u{1}".repeat(65_532));
    assert_eq!(prompt.len(), 64 * 1024);
    let create = |name: &str, prompt: &str| {
        server.post("schedules", &json!({"name":name,"prompt":prompt,"target":{"mode":"thread","thread_id":id},"rule":{"kind":"interval","seconds":3600}}))
    };
    let name = format!("{}Large prompt", "\t".repeat(64 * 1024));
    let big = data(create(&name, &prompt)).await;
    let small = data(create("Small prompt", "Only a short check")).await;
    let store = super::coordination::db(dir.path());
    store.execute("INSERT INTO runs(run_id,thread_id,instance_id,writer_epoch,composition_digest,status,started_at,schedule_authority) SELECT 'schedule-view',thread_id,'test',writer_epoch,'fixture','running','now','interactive' FROM threads WHERE thread_id=?", [id]).unwrap();
    let caller = Caller {
        thread: id.into(),
        run: "schedule-view".into(),
    };
    let call = async |args| {
        let value = tool_call(&app, caller.clone(), "manage_schedules", args)
            .await
            .unwrap();
        let wire = crate::acp_bridge::reply(value.clone());
        assert!(wire.to_string().len() < 60 * 1024);
        let delivered: Value =
            serde_json::from_str(wire["content"][0]["text"].as_str().unwrap()).unwrap();
        assert_eq!(delivered, value);
        delivered
    };
    let listed = call(json!({"action":"list"})).await;
    let summaries = listed["schedules"].as_array().unwrap();
    assert_eq!(summaries.len(), 2);
    for schedule in [&big, &small] {
        let summary = summaries
            .iter()
            .find(|row| row["schedule_id"] == schedule["schedule_id"])
            .unwrap();
        assert_eq!(summary["version"], schedule["version"]);
        assert!(summary["prompt_preview"].as_str().unwrap().len() <= 256);
    }
    let first = call(json!({"action":"list","limit":1})).await;
    let last = call(json!({"action":"list","limit":1,"cursor":first["next_cursor"]})).await;
    assert_ne!(
        first["schedules"][0]["schedule_id"],
        last["schedules"][0]["schedule_id"]
    );
    assert!(last["next_cursor"].is_null());
    let mut reconstructed = String::new();
    loop {
        let detail = call(json!({"action":"get","schedule_id":big["schedule_id"],"version":big["version"],"prompt_offset":reconstructed.len()})).await;
        assert_eq!(detail["schedule"]["name"], "Large prompt");
        assert_eq!(detail["prompt_offset"], reconstructed.len());
        reconstructed.push_str(detail["schedule"]["prompt"].as_str().unwrap());
        let Some(offset) = detail["next_prompt_offset"].as_u64() else {
            break;
        };
        assert_eq!(offset, reconstructed.len() as u64);
    }
    assert_eq!(reconstructed, prompt);
    for args in [
        json!({"action":"get","schedule_id":big["schedule_id"],"version":2}),
        json!({"action":"get","schedule_id":big["schedule_id"],"version":2.0}),
        json!({"action":"get","schedule_id":big["schedule_id"],"version":big["version"],"prompt_offset":8192.0}),
        json!({"action":"list","limit":1.0}),
    ] {
        assert!(
            tool_call(&app, caller.clone(), "manage_schedules", args)
                .await
                .is_err()
        );
    }
    store
        .execute(
            "UPDATE runs SET status='failed',ended_at='now' WHERE run_id='schedule-view'",
            [],
        )
        .unwrap();
    drop(store);
    drop(app);
    server.stop().await;
}

#[tokio::test]
async fn owner_schedule_pages_keep_old_enabled_and_bound_large_mcp_lists() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("owlagent.yaml"), json!({
        "pricing":{"auto_refresh":false},
        "providers":{"fixture":{"kind":"openai_compatible","base_url":"http://127.0.0.1:9","allow_loopback":true}}
    }).to_string()).unwrap();
    let server = Server::start(dir.path(), CredentialRegistry::open).await;
    let thread = data(server.post("threads", &json!({}))).await;
    let create = |name: &str, enabled, prompt: &str| {
        server.post(
            "schedules",
            &json!({"name":name,"enabled":enabled,"prompt":prompt,
            "target":{"mode":"thread","thread_id":thread["thread_id"]},
            "rule":{"kind":"interval","seconds":3600}}),
        )
    };
    let live = data(create("Old enabled schedule", true, "Check in")).await;
    let prompt = "d".repeat(64 * 1024);
    let model = format!("fixture/{}", "m".repeat(25_000));
    let large = data(server.post("schedules", &json!({"name":"Large disabled schedule","enabled":false,"prompt":prompt,
        "target":{"mode":"new_thread","model_id":model}, "rule":{"kind":"interval","seconds":3600}}))).await;
    for n in 1..500 {
        data(create(
            &format!("Disabled schedule {n}"),
            false,
            if n < 64 { &prompt } else { "Check in" },
        ))
        .await;
    }
    let store = super::coordination::db(dir.path());
    store
        .execute(
            "UPDATE schedules SET created_at=CASE enabled WHEN 1 THEN 0 ELSE 1+rowid%7 END",
            [],
        )
        .unwrap();
    let expected = store.prepare("SELECT schedule_id FROM schedules ORDER BY enabled DESC,created_at DESC,schedule_id ASC")
        .unwrap().query_map([], |row| row.get::<_, String>(0)).unwrap()
        .collect::<rusqlite::Result<Vec<_>>>().unwrap();
    let http = data(server.get("schedules?limit=1")).await;
    assert_eq!(http["schedules"][0]["schedule_id"], live["schedule_id"]);
    assert!(http["next_cursor"].is_string());

    let mut cursor = None;
    let mut seen = Vec::new();
    let mut pages = 0;
    loop {
        let request = cursor.map_or_else(
            || json!({"limit":50}),
            |cursor| json!({"limit":50,"cursor":cursor}),
        );
        let page = tool(&server, "list_schedules", request).await;
        assert!(page.to_string().len() < 32 * 1024);
        pages += 1;
        for summary in page["data"]["schedules"].as_array().unwrap() {
            assert!(summary.get("prompt").is_none() && summary.get("schedule").is_none());
            assert!(summary["prompt_preview"].as_str().unwrap().len() <= 256);
            seen.push(summary["schedule_id"].as_str().unwrap().to_owned());
        }
        let Some(next) = page["data"]["next_cursor"].as_str() else {
            break;
        };
        cursor = Some(next.to_owned());
    }
    assert!(pages > 1);
    assert_eq!(seen.len(), 501);
    assert_eq!(seen, expected);
    let detail = tool(
        &server,
        "manage_schedule",
        json!({"action":"get","schedule_id":large["schedule_id"]}),
    )
    .await;
    assert_eq!(detail["data"]["schedule"]["prompt"], prompt);
    assert_eq!(detail["data"]["schedule"]["target"]["model_id"], model);
    server.stop().await;
}

#[tokio::test]
async fn owner_mailbox_inspection_pages_all_pending_rows_without_claiming_any() {
    let dir = tempfile::tempdir().unwrap();
    let (server, app) = Server::inspected(dir.path()).await;
    let thread = data(server.post("threads", &json!({}))).await;
    let id = thread["thread_id"].as_str().unwrap();
    let key = id.to_owned();
    let expected = app
        .db
        .write(move |db| {
            let mut ids = Vec::new();
            let ordinary = "\u{1}".repeat(8192);
            let max_escaped = "\u{1}".repeat(16_384 - "message-00 ".len());
            for n in 0..39 {
                let suffix = if n == 0 { &max_escaped } else { &ordinary };
                ids.push(crate::thread_bus::insert(
                    db,
                    &key,
                    None,
                    "task",
                    &format!("message-{n:02} {suffix}"),
                )?);
            }
            db.execute(
                "UPDATE thread_mailbox SET created_at='same instant' WHERE to_thread_id=?",
                [&key],
            )?;
            Ok(ids)
        })
        .await
        .unwrap();
    let mut cursor: Option<String> = None;
    let mut seen = Vec::new();
    for _ in 0..39 {
        let mut args = json!({"action":"list_pending","thread_id":id,"limit":50});
        if let Some(cursor) = cursor.take() {
            args["cursor"] = json!(cursor);
        }
        let response = data(rpc(
            &server,
            "tools/call",
            &json!({"name":"manage_mailbox","arguments":args}),
        ))
        .await;
        assert!(response.to_string().len() <= 240 * 1024);
        let page = &response["result"]["structuredContent"];
        assert_eq!(page["ok"], true);
        let messages = page["messages"].as_array().unwrap();
        for message in messages {
            assert!(
                message["body"]
                    .as_str()
                    .unwrap()
                    .starts_with(&format!("message-{:02} ", seen.len()))
            );
            seen.push(message["message_id"].as_str().unwrap().to_owned());
        }
        cursor = page["next_cursor"].as_str().map(str::to_owned);
        if cursor.is_none() {
            break;
        }
    }
    assert_eq!(seen, expected);
    assert!(cursor.is_none());
    let key = id.to_owned();
    assert_eq!(
        app.db
            .read(move |db| Ok(db.query_row(
                "SELECT count(*) FROM thread_mailbox
        WHERE to_thread_id=? AND delivered_at IS NULL AND delivered_run_id IS NULL",
                [&key],
                |row| row.get::<_, i64>(0)
            )?))
            .await
            .unwrap(),
        39
    );
    drop(app);
    server.stop().await;
}
