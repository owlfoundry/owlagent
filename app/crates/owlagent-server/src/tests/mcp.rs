use super::{CredentialRegistry, Server, data, done, segment};
use axum::{
    Json, Router,
    extract::State,
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::post,
};
use owlagent::model::testing::ScriptedModel;
use serde_json::{Value, json};
use std::{
    fs,
    sync::{Arc, Mutex},
};
use tokio::{net::TcpListener, task::JoinHandle};

#[derive(Clone, Default)]
pub(super) struct Requests(Arc<Mutex<Vec<(String, String)>>>);

async fn legacy(
    State(requests): State<Requests>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    let method = body["method"].as_str().unwrap();
    let version = headers["mcp-protocol-version"].to_str().unwrap();
    requests
        .0
        .lock()
        .unwrap()
        .push((method.into(), version.into()));
    let id = &body["id"];
    let result = match method {
        "server/discover" => return Json(
            json!({"jsonrpc":"2.0","id":id,"error":{"code":-32601,"message":"Unsupported method"}}),
        )
        .into_response(),
        "initialize" => json!({"protocolVersion":"2025-06-18","capabilities":{"tools":{}}}),
        "notifications/initialized" => return StatusCode::ACCEPTED.into_response(),
        "tools/list" => {
            json!({"tools":[{"name":"lookup","description":"Fixture lookup","inputSchema":{"type":"object","properties":{},"additionalProperties":false}}]})
        }
        _ => return StatusCode::BAD_REQUEST.into_response(),
    };
    Json(json!({"jsonrpc":"2.0","id":id,"result":result})).into_response()
}

pub(super) async fn peer() -> (String, Requests, JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let requests = Requests::default();
    let router = Router::new()
        .route("/", post(legacy))
        .with_state(requests.clone());
    let task = tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });
    (format!("http://{address}/"), requests, task)
}

#[tokio::test]
async fn mcp_auto_caches_legacy_handshake_for_sdk_runs() {
    let (endpoint, peer, peer_task) = peer().await;
    let dir = tempfile::tempdir().unwrap();
    fs::write(
        dir.path().join("owlagent.yaml"),
        serde_json::to_vec(&json!({
            "pricing":{"auto_refresh":false},
            "defaults":{"mcp_servers":["fixture"]},
            "agents":{"default":{"private_network_access":"allow_local"}},
            "mcp":{"fixture":{"url":endpoint,"protocol":"auto"}},
        }))
        .unwrap(),
    )
    .unwrap();
    let model = Arc::new(ScriptedModel::from_steps([done(), done()]));
    let provider = model.clone();
    let server = Server::start(dir.path(), move |root| {
        let registry = CredentialRegistry::open(root)?;
        *registry.fixture.lock().unwrap() = Some(provider);
        Ok(registry)
    })
    .await;
    let thread = data(server.post("threads", &json!({}))).await;
    let id = thread["thread_id"].as_str().unwrap();
    for prompt in ["First", "Second"] {
        let mut focus = server.focus(id).await;
        data(server.post(&format!("threads/{id}/runs"), &json!({"parts":[prompt]}))).await;
        segment(&mut focus, "completed").await;
    }
    let calls = peer.0.lock().unwrap().clone();
    assert_eq!(
        calls.iter().filter(|(m, _)| m == "server/discover").count(),
        1
    );
    assert_eq!(
        calls
            .iter()
            .filter(|(m, v)| m == "initialize" && v == "2025-11-25")
            .count(),
        1
    );
    assert_eq!(
        calls
            .iter()
            .filter(|(m, v)| m == "initialize" && v == "2025-06-18")
            .count(),
        3
    );
    assert_eq!(calls.iter().filter(|(m, _)| m == "tools/list").count(), 2);
    assert_eq!(model.received().len(), 2);
    let listed = data(server.get("mcp")).await;
    assert_eq!(listed[0]["protocol_version"], "2025-06-18");
    assert_eq!(listed[0]["health"], "ready");
    server.stop().await;
    peer_task.abort();
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "one MCP peer observes the configuration change and root move"
)]
async fn changed_project_mcp_digest_revokes_execution_without_launching_it() {
    let (endpoint, peer, peer_task) = peer().await;
    let dir = tempfile::tempdir().unwrap();
    let project = dir.path().join("project");
    fs::create_dir(&project).unwrap();
    fs::write(
        dir.path().join("owlagent.yaml"),
        serde_json::to_vec(&json!({
            "pricing":{"auto_refresh":false},"projects":{"demo":{"roots":[project]}},
        }))
        .unwrap(),
    )
    .unwrap();
    let write = |url: &str| {
        fs::write(
            project.join(".mcp.json"),
            serde_json::to_vec(&json!({"mcpServers":{"repo":{"url":url}}})).unwrap(),
        )
        .unwrap();
    };
    write(&endpoint);
    let server = Server::start(dir.path(), CredentialRegistry::open).await;
    let listed = data(server.get("projects/demo/mcp")).await;
    assert_eq!(listed[0]["trust"], "untrusted");
    let hash = listed[0]["config_sha256"].clone();
    let probe = "mcp/repo/probe?project_id=demo";
    assert_eq!(
        server
            .post(probe, &json!({}))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::CONFLICT
    );
    assert!(peer.0.lock().unwrap().is_empty());
    let trust = "projects/demo/mcp/repo/trust";
    assert_eq!(
        server
            .post(trust, &json!({"expected_sha256":hash}))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::NO_CONTENT
    );
    let offered = data(server.post(probe, &json!({}))).await;
    assert_eq!(offered["protocol_version"], "2025-06-18");
    assert_eq!(offered["tools"], json!(["lookup"]));
    let count = peer.0.lock().unwrap().len();
    write(&format!("{endpoint}new"));
    let changed = data(server.get("projects/demo/mcp")).await;
    assert_eq!(changed[0]["trust"], "untrusted_changed");
    assert_ne!(changed[0]["config_sha256"], hash);
    assert_eq!(
        server
            .post(trust, &json!({"expected_sha256":hash}))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::CONFLICT
    );
    assert_eq!(
        server
            .post(probe, &json!({}))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::CONFLICT
    );
    assert_eq!(peer.0.lock().unwrap().len(), count);
    server.stop().await;

    // Identical declarations at another canonical root do not carry approval.
    write(&endpoint);
    let other = dir.path().join("other");
    fs::create_dir(&other).unwrap();
    fs::copy(project.join(".mcp.json"), other.join(".mcp.json")).unwrap();
    fs::write(
        dir.path().join("owlagent.yaml"),
        json!({
            "pricing":{"auto_refresh":false},"projects":{"demo":{"roots":[other]}},
        })
        .to_string(),
    )
    .unwrap();
    let server = Server::start(dir.path(), CredentialRegistry::open).await;
    let moved = data(server.get("projects/demo/mcp")).await;
    assert_eq!(moved[0]["trust"], "untrusted_changed");
    assert_ne!(moved[0]["config_sha256"], hash);
    assert_eq!(moved[0]["preview"]["url"], endpoint);
    assert_eq!(
        server
            .post(probe, &json!({}))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::CONFLICT
    );
    assert_eq!(peer.0.lock().unwrap().len(), count);
    server.stop().await;
    peer_task.abort();
}

async fn current(
    State(requests): State<Arc<Mutex<Vec<Value>>>>,
    Json(body): Json<Value>,
) -> Response {
    requests.lock().unwrap().push(body.clone());
    let id = &body["id"];
    let result = match body["method"].as_str() {
        Some("server/discover") => {
            json!({"resultType":"complete","cacheScope":"private","ttlMs":1000,
            "supportedVersions":["2026-07-28"],"capabilities":{"tools":{}}})
        }
        Some("tools/list") => json!({"resultType":"complete","cacheScope":"private","ttlMs":1000,
            "tools":[{"name":"lookup","inputSchema":{"type":"object","properties":{},"additionalProperties":false}}]}),
        Some("tools/call") if body["params"]["requestState"].is_null() => {
            json!({"resultType":"input_required","requestState":"opaque",
            "inputRequests":{"confirm":{"method":"elicitation/create","params":{"mode":"form","message":"Select a color",
                "requestedSchema":{"type":"object","properties":{"color":{"type":"string"}},"required":["color"],"additionalProperties":false}}}}})
        }
        Some("tools/call") => {
            json!({"resultType":"complete","content":[{"type":"text","text":"accepted"}]})
        }
        _ => return StatusCode::BAD_REQUEST.into_response(),
    };
    Json(json!({"jsonrpc":"2.0","id":id,"result":result})).into_response()
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "exercise one original MCP round and its responses across the wire"
)]
async fn mcp_form_responds_to_the_original_call_and_rejects_stale_answers() {
    use owlagent::model::{FinishReason, PartKind, PartValue};
    let wire = Arc::new(Mutex::new(Vec::new()));
    let router = Router::new()
        .route("/", post(current))
        .with_state(wire.clone());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let peer_task = tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });
    let dir = tempfile::tempdir().unwrap();
    fs::write(
        dir.path().join("owlagent.yaml"),
        serde_json::to_vec(&json!({
            "pricing":{"auto_refresh":false},"defaults":{"mcp_servers":["fixture"]},
            "agents":{"default":{"private_network_access":"allow_local"}},
            "mcp":{"fixture":{"url":format!("http://{address}/"),"protocol":"2026-07-28"}},
        }))
        .unwrap(),
    )
    .unwrap();
    let call = super::turn(
        PartKind::FunctionCall {
            name: "fixture_lookup".into(),
            provider_call_id: None,
        },
        PartValue::Arguments("{}".into()),
        FinishReason::ToolRequest,
    );
    let model = Arc::new(ScriptedModel::from_steps([call, done()]));
    let server = Server::start(dir.path(), move |root| {
        let registry = CredentialRegistry::open(root)?;
        *registry.fixture.lock().unwrap() = Some(model);
        Ok(registry)
    })
    .await;
    let thread = data(server.post("threads", &json!({}))).await;
    let id = thread["thread_id"].as_str().unwrap();
    let mut focus = server.focus(id).await;
    let run = data(server.post(
        &format!("threads/{id}/runs"),
        &json!({"parts":["Use the fixture"]}),
    ))
    .await;
    let interaction = loop {
        let frame = super::recv(&mut focus).await;
        if let Some(interaction) = frame["pending_interactions"]
            .as_array()
            .and_then(|items| items.first())
        {
            assert_eq!(frame["run_id"], run["run_id"]);
            assert_eq!(interaction["message"], "Select a color");
            break interaction["interaction_id"].as_str().unwrap().to_owned();
        }
        assert!(
            !matches!(frame["status"].as_str(), Some("failed" | "completed")),
            "{frame}"
        );
    };
    let info = super::automation::tool(&server, "wait_run", json!({"run_id":run["run_id"]})).await;
    assert_eq!(info["run"]["human_input"], true);
    let prompt = &info["run"]["pending_interactions"][0];
    assert_eq!(prompt["interaction_id"], interaction);
    assert_eq!(
        prompt["prompt"]["schema"]["properties"]["color"]["type"],
        "string"
    );
    let answer = format!("threads/{id}/interactions/{interaction}/respond");
    let send = |v: Value| server.post(&answer, &v).send();
    assert_eq!(
        send(json!({"action":"accept","content":{"color":42}}))
            .await
            .unwrap()
            .status(),
        StatusCode::UNPROCESSABLE_ENTITY
    );
    super::automation::tool(
        &server,
        "respond_to_run",
        json!({"action":"mcp_interaction","run_id":run["run_id"],"interaction_id":interaction,
        "input":{"action":"accept","content":{"color":"orange"}}}),
    )
    .await;
    assert!(matches!(
        send(json!({"action":"decline"})).await.unwrap().status(),
        StatusCode::NOT_FOUND | StatusCode::CONFLICT
    ));
    loop {
        let frame = super::recv(&mut focus).await;
        if frame["status"] == "completed" {
            break;
        }
        assert_ne!(frame["status"], "failed", "{frame}");
    }
    let calls = wire
        .lock()
        .unwrap()
        .iter()
        .filter(|r| r["method"] == "tools/call")
        .cloned()
        .collect::<Vec<_>>();
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[0]["params"]["name"], "lookup");
    assert_eq!(calls[1]["params"]["requestState"], "opaque");
    assert_eq!(
        calls[1]["params"]["inputResponses"],
        json!({"confirm":{"action":"accept","content":{"color":"orange"}}})
    );
    server.stop().await;
    peer_task.abort();
}

#[derive(Clone)]
struct TaskPeer {
    wire: Arc<Mutex<Vec<Value>>>,
    allow_prompt: tokio::sync::watch::Receiver<bool>,
    started: time::OffsetDateTime,
}

impl TaskPeer {
    fn snapshot(&self, version: i64, status: &str) -> Value {
        use time::format_description::well_known::Rfc3339;
        json!({"taskId":"task-original","status":status,"createdAt":self.started.format(&Rfc3339).unwrap(),
            "lastUpdatedAt":(self.started + time::Duration::milliseconds(version)).format(&Rfc3339).unwrap(),
            "ttlMs":null,"pollIntervalMs":20})
    }
}

async fn task_peer(State(mut peer): State<TaskPeer>, Json(body): Json<Value>) -> Response {
    peer.wire.lock().unwrap().push(body.clone());
    let id = &body["id"];
    let params = &body["params"];
    let mut result = match body["method"].as_str() {
        Some("server/discover") => json!({"supportedVersions":["2026-07-28"],"capabilities":{
            "tools":{},"extensions":{"io.modelcontextprotocol/tasks":{}}},"ttlMs":0,"cacheScope":"private"}),
        Some("tools/list") => {
            json!({"tools":[{"name":"lookup","inputSchema":{"type":"object","properties":{}}}],"ttlMs":0,"cacheScope":"private"})
        }
        Some("tools/call") => {
            assert!(params["_meta"]["io.modelcontextprotocol/clientCapabilities"]["extensions"]["io.modelcontextprotocol/tasks"].is_object());
            let mut task = peer.snapshot(0, "working");
            task["resultType"] = json!("task");
            task
        }
        Some("tasks/get") => {
            assert_eq!(params["taskId"], "task-original");
            peer.allow_prompt.wait_for(|ready| *ready).await.unwrap();
            let answered = peer
                .wire
                .lock()
                .unwrap()
                .iter()
                .any(|v| v["method"] == "tasks/update");
            if answered {
                let mut task = peer.snapshot(2, "completed");
                task["result"] = json!({"content":[{"type":"text","text":"fixture selected"}]});
                task
            } else {
                let mut task = peer.snapshot(1, "input_required");
                task["inputRequests"] = json!({"choice":{"method":"elicitation/create","params":{"mode":"form","message":"Choose a value",
                    "requestedSchema":{"type":"object","properties":{"value":{"type":"string"}},"required":["value"],"additionalProperties":false}}}});
                task
            }
        }
        Some("tasks/update") => {
            assert_eq!(params["taskId"], "task-original");
            assert_eq!(
                params["inputResponses"],
                json!({"choice":{"action":"accept","content":{"value":"blue"}}})
            );
            json!({})
        }
        Some("subscriptions/listen" | "tasks/cancel") => {
            return StatusCode::METHOD_NOT_ALLOWED.into_response();
        }
        _ => panic!("unexpected task request: {body}"),
    };
    if result.get("resultType").is_none() {
        result["resultType"] = json!("complete");
    }
    Json(json!({"jsonrpc":"2.0","id":id,"result":result})).into_response()
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "exercise one released task across Run settlement and late owner input"
)]
async fn released_mcp_task_keeps_exact_owner_after_run_completes() {
    use owlagent::model::{FinishReason, PartKind, PartValue};
    let (allow_prompt, gate) = tokio::sync::watch::channel(false);
    let wire = Arc::new(Mutex::new(Vec::new()));
    let router = Router::new()
        .route("/", post(task_peer))
        .with_state(TaskPeer {
            wire: wire.clone(),
            allow_prompt: gate,
            started: time::OffsetDateTime::now_utc(),
        });
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let peer_task = tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });
    let dir = tempfile::tempdir().unwrap();
    fs::write(dir.path().join("owlagent.yaml"), serde_json::to_vec(&json!({
        "pricing":{"auto_refresh":false},"defaults":{"mcp_servers":["fixture"]},
        "agents":{"default":{"private_network_access":"allow_local"}},
        "mcp":{"fixture":{"url":format!("http://{address}/"),"protocol":"2026-07-28","task_release_after_secs":1}},
    })).unwrap()).unwrap();
    let call = super::turn(
        PartKind::FunctionCall {
            name: "fixture_lookup".into(),
            provider_call_id: None,
        },
        PartValue::Arguments("{}".into()),
        FinishReason::ToolRequest,
    );
    let model = Arc::new(ScriptedModel::from_steps([call, done()]));
    let server = Server::start(dir.path(), move |root| {
        let registry = CredentialRegistry::open(root)?;
        *registry.fixture.lock().unwrap() = Some(model);
        Ok(registry)
    })
    .await;
    let thread = data(server.post("threads", &json!({}))).await;
    let id = thread["thread_id"].as_str().unwrap();
    let mut focus = server.focus(id).await;
    let run = data(server.post(
        &format!("threads/{id}/runs"),
        &json!({"parts":["Use the fixture"]}),
    ))
    .await;
    let db = rusqlite::Connection::open(dir.path().join("data/state.db")).unwrap();
    let origin_finished = tokio::time::timeout(std::time::Duration::from_secs(8), async {
        loop {
            let frame = super::recv(&mut focus).await;
            assert_ne!(frame["status"], "failed", "{frame}");
            if frame["run_id"] == run["run_id"] && frame["status"] == "completed" {
                assert_eq!(frame["pending_interactions"], json!([]));
                break;
            }
        }
    })
    .await;
    assert!(origin_finished.is_ok(), "origin did not release the task: {}; wire: {:?}",
        db.query_row("SELECT json_group_array(json_object('status',status,'target',target_json)) FROM retained_executions", [], |row| row.get::<_, String>(0)).unwrap(),
        wire.lock().unwrap());
    let (execution, origin, status, task): (String, String, String, String) = db.query_row(
        "SELECT execution_id,origin_run_id,status,json_extract(target_json,'$.task.task_id') FROM retained_executions WHERE thread_id=? AND kind='mcp_task'",
        [id], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
    ).unwrap();
    assert_eq!(origin, run["run_id"]);
    assert_eq!(status, "running");
    assert_eq!(task, "task-original");
    assert_ne!(execution, "");
    allow_prompt.send(true).unwrap();
    let interaction = loop {
        let frame = super::recv(&mut focus).await;
        if let Some(prompt) = frame["pending_interactions"]
            .as_array()
            .and_then(|p| p.first())
        {
            assert_eq!(frame["status"], "completed");
            assert_eq!(prompt["message"], "Choose a value");
            break prompt["interaction_id"].as_str().unwrap().to_owned();
        }
    };
    let answer = format!("threads/{id}/interactions/{interaction}/respond");
    let input = json!({"action":"accept","content":{"value":"blue"}});
    assert_eq!(
        server.post(&answer, &input).send().await.unwrap().status(),
        StatusCode::NO_CONTENT
    );
    assert!(matches!(
        server.post(&answer, &input).send().await.unwrap().status(),
        StatusCode::NOT_FOUND | StatusCode::CONFLICT
    ));
    loop {
        let frame = super::until(&mut focus, "summary.invalidation").await;
        if frame["kind"] == "execution" && frame["id"] == id {
            break;
        }
    }
    let status: String = db
        .query_row(
            "SELECT status FROM retained_executions WHERE execution_id=?",
            [&execution],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(status, "observed");
    drop(db);
    drop(focus);
    server.stop().await;
    let counts = |method: &str| {
        wire.lock()
            .unwrap()
            .iter()
            .filter(|req| req["method"] == method)
            .count()
    };
    assert_eq!(counts("tools/call"), 1);
    assert_eq!(counts("tasks/update"), 1);
    assert!(counts("tasks/get") >= 2);
    peer_task.abort();
}

async fn app_peer(
    State(calls): State<Arc<Mutex<Vec<String>>>>,
    Json(body): Json<Value>,
) -> Response {
    let id = &body["id"];
    let reply = match body["method"].as_str().unwrap() {
        "initialize" => {
            json!({"protocolVersion":"2025-06-18","capabilities":{"tools":{},"resources":{}}})
        }
        "notifications/initialized" => return StatusCode::ACCEPTED.into_response(),
        "tools/list" => json!({"tools":[{
            "name":"show","inputSchema":{"type":"object"},"_meta":{"ui":{"resourceUri":"ui://fixture/app"}}
        }]}),
        "tools/call" => {
            calls.lock().unwrap().push("call".into());
            json!({"content":[{"type":"text","text":"fixture UI"}]})
        }
        "resources/list" => {
            json!({"resources":[{"uri":"fixture://assets/static","name":"Static"}]})
        }
        "resources/templates/list" => {
            json!({"resourceTemplates":[{"uriTemplate":"fixture://assets/items/{id}","name":"Item"}]})
        }
        "resources/read" => {
            let uri = body["params"]["uri"].as_str().unwrap();
            calls.lock().unwrap().push(uri.to_owned());
            let (mime, text) = if uri == "ui://fixture/app" {
                (
                    "text/html;profile=mcp-app",
                    "<!doctype html><p>Fixture App</p>",
                )
            } else {
                ("text/plain", "Fixture resource")
            };
            json!({"contents":[{"uri":uri,"mimeType":mime,"text":text}]})
        }
        _ => {
            return Json(
                json!({"jsonrpc":"2.0","id":id,"error":{"code":-32601,"message":"Unsupported"}}),
            )
            .into_response();
        }
    };
    Json(json!({"jsonrpc":"2.0","id":id,"result":reply})).into_response()
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "one real daemon and peer own the full App lifecycle"
)]
async fn apps_follow_rewind_and_clear_on_a_fresh_daemon() {
    use base64::Engine as _;
    use owlagent::model::{FinishReason, PartKind, PartValue};
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}/", listener.local_addr().unwrap());
    let calls = Arc::new(Mutex::new(Vec::new()));
    let router = Router::new()
        .route("/", post(app_peer))
        .with_state(calls.clone());
    let peer = tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });
    let dir = tempfile::tempdir().unwrap();
    fs::write(
        dir.path().join("owlagent.yaml"),
        json!({
            "pricing":{"auto_refresh":false},"defaults":{"mcp_servers":["fixture"]},
            "agents":{"default":{"private_network_access":"allow_local"}},
            "mcp":{"fixture":{"url":endpoint,"protocol":"2025-06-18","default_permission":"allow"}},
            "webui":{"mcp_apps":{"enabled":true,"servers":["fixture"]}},
        })
        .to_string(),
    )
    .unwrap();
    let show = || {
        super::turn(
            PartKind::FunctionCall {
                name: "fixture_show".into(),
                provider_call_id: None,
            },
            PartValue::Arguments("{}".into()),
            FinishReason::ToolRequest,
        )
    };
    let model = Arc::new(ScriptedModel::from_steps([show(), done(), show(), done()]));
    let (server, app) = Server::inspected_with(dir.path(), move |root| {
        let registry = CredentialRegistry::open(root)?;
        *registry.fixture.lock().unwrap() = Some(model);
        Ok(registry)
    })
    .await;
    let thread = data(server.post("threads", &json!({"title":"Fixture Apps"}))).await;
    let id = thread["thread_id"].as_str().unwrap();
    let base = format!("threads/{id}/apps");
    assert_eq!(data(server.get(&base)).await["apps"], json!([]));
    let mut focus = server.focus(id).await;
    data(server.post(
        &format!("threads/{id}/runs"),
        &json!({"parts":["Show the fixture"]}),
    ))
    .await;
    segment(&mut focus, "completed").await;
    let item = tokio::time::timeout(super::LIMIT, async {
        loop {
            let rows = data(server.get(&base)).await;
            if let Some(item) = rows["apps"].as_array().unwrap().first() {
                break item.clone();
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(item["tool_name"], "show");
    let path = format!("{base}/{}", item["app_id"].as_str().unwrap());
    let origin = url::Url::parse(&server.url(""))
        .unwrap()
        .origin()
        .ascii_serialization();
    let open = data(
        server
            .post(&format!("{path}/open"), &json!({}))
            .header("origin", &origin),
    )
    .await;
    assert_ne!(open["origin"], origin);
    let sandbox = reqwest::get(open["url"].as_str().unwrap()).await.unwrap();
    assert_eq!(sandbox.status(), 200);
    let page = sandbox.text().await.unwrap();
    let encoded = page
        .split_once("data-html='")
        .unwrap()
        .1
        .split_once('\'')
        .unwrap()
        .0;
    let html = base64::engine::general_purpose::STANDARD
        .decode(encoded)
        .unwrap();
    assert!(String::from_utf8(html).unwrap().contains("Fixture App"));
    let read = |uri| {
        server.post(
            &format!("{path}/rpc"),
            &json!({"method":"resources/read","params":{"uri":uri}}),
        )
    };
    for uri in ["fixture://assets/static", "fixture://assets/items/alpha"] {
        assert_eq!(
            data(read(uri)).await["contents"][0]["text"],
            "Fixture resource"
        );
    }
    assert_eq!(
        read("fixture://unadvertised/private")
            .send()
            .await
            .unwrap()
            .status(),
        403
    );
    let call = || {
        server.post(&format!("{path}/rpc"), &json!({"method":"tools/call","request_key":"call_fixture","params":{"name":"show","arguments":{}}}))
    };
    assert_eq!(data(call()).await["state"], "pending");
    let denied = data(server.post(
        &format!("{path}/requests/call_fixture"),
        &json!({"approve":false}),
    ))
    .await;
    assert_eq!(denied["state"], "denied");
    assert_eq!(denied["error"], "denied");
    assert!(denied.get("result").is_none());
    assert_eq!(data(call()).await, denied);
    assert_eq!(
        calls
            .lock()
            .unwrap()
            .iter()
            .filter(|value| *value == "call")
            .count(),
        1
    );
    let points = data(server.get(&format!("threads/{id}/branch-points"))).await;
    let rewind = data(server.post(
        &format!("threads/{id}/edit-message"),
        &json!({"head":points["head"],"turn_key":points["points"][0]["turn_key"],"parts":["Replace the first question"]}),
    )).await;
    let run = format!("runs?run_id={}", rewind["run_id"].as_str().unwrap());
    assert_eq!(
        read("fixture://assets/static")
            .send()
            .await
            .unwrap()
            .status(),
        404
    );
    let replacement = tokio::time::timeout(super::LIMIT, async {
        loop {
            let runs = data(server.get(&run)).await;
            assert_ne!(runs[0]["status"], "failed");
            let apps = data(server.get(&base)).await;
            let apps = apps["apps"].as_array().unwrap();
            assert!(apps.iter().all(|app| app["app_id"] != item["app_id"]));
            if runs[0]["status"] == "completed"
                && let Some(new) = apps.first()
            {
                assert_eq!(apps.len(), 1);
                break new["app_id"].as_str().unwrap().to_owned();
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    let head = data(server.get(&format!("threads/{id}"))).await;
    data(server.post(
        &format!("threads/{id}/clear-context"),
        &json!({
            "expected_cut_id": head["selected_cut_id"], "writer_epoch":head["writer_epoch"],
        }),
    ))
    .await;
    assert_eq!(data(server.get(&base)).await["apps"], json!([]));
    assert_eq!(
        server
            .post(
                &format!("{base}/{replacement}/rpc"),
                &json!({"method":"ui/tool-input"})
            )
            .send()
            .await
            .unwrap()
            .status(),
        404
    );
    drop(app);
    server.stop().await;
    peer.abort();
}
