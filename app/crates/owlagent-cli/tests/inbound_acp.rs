use axum::{Json, Router, routing::post};
use owlagent_client::Client;
use owlagent_protocol::{KeyInput, RuntimeFile, Shutdown};
use owlagent_server::{Options, codeact::WorkerCommand, serve};
use serde_json::{Value, json};
use std::{fs, path::Path, process::Stdio, time::Duration};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader, Lines},
    process::{Child, ChildStdin, ChildStdout, Command},
    sync::{mpsc, oneshot},
    task::JoinHandle,
    time::timeout,
};

const BIN: &str = env!("CARGO_BIN_EXE_owlagent");
const WAIT: Duration = Duration::from_secs(25);

struct Daemon {
    client: Client,
    file: RuntimeFile,
    task: JoinHandle<anyhow::Result<()>>,
}

impl Daemon {
    async fn start(dir: &Path, config: Value) -> Self {
        fs::create_dir_all(dir).unwrap();
        let config_file = dir.join("owlagent.yaml");
        let root = dir.join("data");
        fs::write(&config_file, config.to_string()).unwrap();
        let (ready, rx) = oneshot::channel();
        let task = tokio::spawn(serve(Options {
            root: root.clone(),
            config: config_file,
            child: false,
            key: Some("fixture-daemon-key".into()),
            skip_permissions: false,
            bind: "127.0.0.1:0".parse().unwrap(),
            worker: WorkerCommand {
                program: BIN.into(),
                args: vec!["__codeact-worker".into()],
            },
            ready: Some(ready),
        }));
        timeout(WAIT, rx).await.unwrap().unwrap();
        let file: RuntimeFile =
            serde_json::from_slice(&fs::read(root.join("runtime.json")).unwrap()).unwrap();
        let client = Client::remote(&file.url, file.api_key.clone())
            .await
            .unwrap();
        Self { client, file, task }
    }

    async fn stop(self) {
        let stop = reqwest::Client::new()
            .post(format!("{}/api/v1/daemon/shutdown", self.file.url))
            .bearer_auth(&self.file.api_key)
            .json(&Shutdown {
                expected_instance_id: self.file.instance_id,
                planned_restart: false,
            });
        stop.send().await.unwrap().error_for_status().unwrap();
        timeout(WAIT, self.task).await.unwrap().unwrap().unwrap();
    }
}

struct StdioAcp {
    child: Child,
    input: Option<ChildStdin>,
    frames: Lines<BufReader<ChildStdout>>,
    seen: Vec<Value>,
}

fn command(dir: &Path) -> Command {
    let mut cmd = Command::new(BIN);
    cmd.env_remove("OWLAGENT_CONFIG")
        .env_remove("OWLAGENT_DATA_ROOT")
        .env_remove("OWLAGENT_ACP_CHAIN")
        .arg("--config")
        .arg(dir.join("owlagent.yaml"))
        .arg("--state-dir")
        .arg(dir.join("state"))
        .kill_on_drop(true)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit());
    cmd
}

impl StdioAcp {
    fn spawn(dir: &Path, extra: &[&str]) -> Self {
        let mut child = command(dir).arg("acp").args(extra).spawn().unwrap();
        let input = child.stdin.take();
        let frames = BufReader::new(child.stdout.take().unwrap()).lines();
        Self {
            child,
            input,
            frames,
            seen: vec![],
        }
    }
    async fn send(&mut self, frame: Value) {
        self.input
            .as_mut()
            .unwrap()
            .write_all(format!("{frame}\n").as_bytes())
            .await
            .unwrap();
    }
    async fn request(&mut self, id: u64, method: &str, params: Value) {
        self.send(json!({"jsonrpc":"2.0", "id":id,"method":method,"params":params}))
            .await;
    }
    async fn until(&mut self, filter: impl Fn(&Value) -> bool) -> Value {
        timeout(WAIT, async {
            loop {
                let line = self
                    .frames
                    .next_line()
                    .await
                    .unwrap()
                    .unwrap_or_else(|| panic!("early stdio EOF: {:?}", self.seen));
                let value: Value = serde_json::from_str(&line)
                    .unwrap_or_else(|error| panic!("non-RPC stdout: {line}: {error}"));
                assert_eq!(value["jsonrpc"], "2.0");
                if filter(&value) {
                    break value;
                }
                self.seen.push(value);
            }
        })
        .await
        .unwrap_or_else(|_| panic!("ACP frame timed out: {:?}", self.seen))
    }
    async fn result(&mut self, id: u64) -> Value {
        let frame = self.until(|frame| frame["id"] == id).await;
        assert!(frame.get("result").is_some(), "{frame}");
        frame["result"].clone()
    }
    async fn initialize(&mut self) {
        self.request(
            1,
            "initialize",
            json!({"protocolVersion":1,"clientCapabilities":{}}),
        )
        .await;
        assert_eq!(
            self.result(1).await["agentCapabilities"]["loadSession"],
            true
        );
    }
    async fn new_session(&mut self, cwd: &Path, options: Value) -> String {
        self.request(
            2,
            "session/new",
            json!({"cwd":cwd, "mcpServers":[], "configOptions":options}),
        )
        .await;
        self.result(2).await["sessionId"]
            .as_str()
            .unwrap()
            .to_owned()
    }
    async fn prompt(&mut self, key: u64, id: &str, text: &str) {
        self.request(
            key,
            "session/prompt",
            json!({"sessionId":id,"prompt":[{"type":"text","text":text}]}),
        )
        .await;
    }
    async fn approve(&mut self, permission: &Value) {
        let option = permission["params"]["options"]
            .as_array()
            .unwrap()
            .iter()
            .find(|o| o["kind"] == "allow_once")
            .unwrap();
        self.send(json!({"jsonrpc":"2.0","id":permission["id"],"result":{"outcome":{"outcome":"selected","optionId":option["optionId"]}}})).await;
    }
    async fn finish(mut self) {
        drop(self.input.take());
        assert!(
            timeout(WAIT, self.child.wait())
                .await
                .unwrap()
                .unwrap()
                .success()
        );
    }
}

struct Provider {
    endpoint: String,
    requests: mpsc::Receiver<(Value, oneshot::Sender<Value>)>,
    task: JoinHandle<()>,
}

impl Provider {
    async fn start() -> Self {
        let (send, requests) = mpsc::channel(4);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}/v1", listener.local_addr().unwrap());
        let app = Router::new().route("/v1/chat/completions", post(move |Json(body): Json<Value>| {
            let send = send.clone();
            async move {
                let (tx, rx) = oneshot::channel();
                send.send((body, tx)).await.unwrap();
                let delta = rx.await.unwrap_or_else(|_| json!({"role":"assistant","content":"cancelled"}));
                let reason = if delta["tool_calls"].is_array() { "tool_calls" } else { "stop" };
                let frame = |delta, finish_reason| json!({"id":"fixture", "object":"chat.completion.chunk","created":1,"model":"fixture",
                    "choices":[{"index":0,"delta":delta,"finish_reason":finish_reason}]});
                ([("content-type", "text/event-stream")], format!("data: {}\n\ndata: {}\n\ndata: [DONE]\n\n", frame(delta, Value::Null), frame(json!({}), json!(reason))))
            }
        }));
        let task = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        Self {
            endpoint,
            requests,
            task,
        }
    }
    async fn next(&mut self) -> (Value, oneshot::Sender<Value>) {
        timeout(WAIT, self.requests.recv())
            .await
            .expect("native provider did not receive a request")
            .unwrap()
    }
    async fn daemon(&self, dir: &Path) -> Daemon {
        let daemon = Daemon::start(dir, json!({"pricing":{"auto_refresh":false},"defaults":{"model":"fixture/example"},
            "providers":{"fixture":{"kind":"openai_compatible","base_url":self.endpoint,"allow_loopback":true}},
            "agents":{"default":{"private_network_access":"allow_local","tool_permissions":{"tool/native/note_write":"ask"}}}})).await;
        daemon
            .client
            .set_key(
                "fixture",
                &KeyInput {
                    api_key: "provider-fixture-key".into(),
                },
            )
            .await
            .unwrap();
        daemon
    }
}

fn tool(tx: oneshot::Sender<Value>) {
    tx.send(json!({"role":"assistant","tool_calls":[{"index":0,"id":"note-call","type":"function",
        "function":{"name":"note_write","arguments":"{\"key\":\"approval-fixture\",\"value\":\"once\"}"}}]})).unwrap();
}
fn text(tx: oneshot::Sender<Value>, text: &str) {
    tx.send(json!({"role":"assistant","content":text})).unwrap();
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "one real ACP connection exercises replay and turn boundaries"
)]
async fn native_stdio_approval_replay_side_and_cancel() {
    let dir = tempfile::tempdir().unwrap();
    let mut model = Provider::start().await;
    let daemon = model.daemon(dir.path()).await;
    let mut acp = StdioAcp::spawn(dir.path(), &[]);
    acp.initialize().await;
    acp.request(10, "auth/status", json!({})).await;
    assert_eq!(acp.result(10).await["status"], "authenticated");
    let id = acp.new_session(dir.path(), json!([])).await;
    acp.prompt(3, &id, "Needs permission").await;
    tool(model.next().await.1);
    let permission = acp
        .until(|frame| frame["method"] == "session/request_permission")
        .await;
    let active = daemon.client.active_runs().await.unwrap();
    let predecessor = active[0].run_id.clone();
    acp.approve(&permission).await;
    text(model.next().await.1, "approved answer");
    assert_eq!(acp.result(3).await["stopReason"], "end_turn");
    let history = daemon.client.runs().await.unwrap();
    assert!(
        history
            .iter()
            .any(|r| r.run_id != predecessor && r.status == "completed")
    );
    assert!(
        acp.seen
            .iter()
            .any(|f| f["params"]["update"]["sessionUpdate"] == "tool_call")
    );
    assert!(
        acp.seen
            .iter()
            .any(|f| f["params"]["update"]["content"]["text"] == "approved answer")
    );
    acp.request(4, "session/close", json!({"sessionId":id}))
        .await;
    acp.result(4).await;
    acp.seen.clear();
    acp.request(
        5,
        "session/load",
        json!({"sessionId":id,"cwd":dir.path(),"mcpServers":[]}),
    )
    .await;
    acp.result(5).await;
    assert!(
        acp.seen
            .iter()
            .any(|f| f["params"]["update"]["content"]["text"] == "approved answer")
    );
    acp.request(
        6,
        "session/fork",
        json!({"sessionId":id,"cwd":dir.path(),"mcpServers":[]}),
    )
    .await;
    let fork = acp.result(6).await["sessionId"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_ne!(id, fork);
    acp.request(
        7,
        "session/set_mode",
        json!({"sessionId":id,"modeId":"goal"}),
    )
    .await;
    acp.result(7).await;
    acp.prompt(8, &id, "/btw side question").await;
    text(model.next().await.1, "side answer only");
    assert_eq!(acp.result(8).await["stopReason"], "end_turn");
    assert_eq!(daemon.client.runs().await.unwrap().len(), history.len());
    acp.prompt(9, &id, "Confirm goal").await;
    text(model.next().await.1, "[GOAL_VERIFIED]");
    assert_eq!(acp.result(9).await["stopReason"], "end_turn");
    assert!(daemon.client.thread(&id).await.unwrap().goal.is_some());
    // The daemon verifies a Goal on a fresh automatic Run, not the initial turn.
    let (_, verify) = model.next().await;
    text(verify, "[GOAL_VERIFIED]");
    assert!(
        acp.seen
            .iter()
            .any(|f| f["params"]["update"]["currentModeId"] == "normal")
    );
    acp.prompt(11, &fork, "running for steering").await;
    let (_, store) = model.next().await;
    acp.until(|frame| {
        frame["params"]["sessionId"] == fork
            && frame["params"]["update"]["sessionUpdate"] == "user_message_chunk"
    })
    .await;
    acp.request(
        12,
        "_session/steering",
        json!({"sessionId":fork,"prompt":[{"type":"text","text":"adjust"}]}),
    )
    .await;
    assert_eq!(acp.result(12).await["status"], "injected");
    // Hold the generation open until the daemon settles cancellation.
    acp.send(json!({"jsonrpc":"2.0","method":"session/cancel","params":{"sessionId":fork}}))
        .await;
    assert_eq!(acp.result(11).await["stopReason"], "cancelled");
    drop(store);
    while model.requests.try_recv().is_ok() {}
    let late_thread = acp.new_session(dir.path(), json!([])).await;
    acp.prompt(13, &late_thread, "Do not allow this tool").await;
    tool(model.next().await.1);
    let late = acp
        .until(|frame| frame["method"] == "session/request_permission")
        .await;
    acp.send(json!({"jsonrpc":"2.0","method":"session/cancel","params":{"sessionId":late_thread}}))
        .await;
    acp.approve(&late).await;
    assert_eq!(acp.result(13).await["stopReason"], "cancelled");
    assert!(
        !daemon
            .client
            .active_runs()
            .await
            .unwrap()
            .iter()
            .any(|run| run.thread_id == late_thread)
    );
    acp.finish().await;

    let mut unattended = StdioAcp::spawn(dir.path(), &["--unattended"]);
    unattended.initialize().await;
    let thread = unattended.new_session(dir.path(), json!([])).await;
    unattended
        .prompt(3, &thread, "No unattended tool effects")
        .await;
    tool(model.next().await.1);
    let error = unattended.until(|frame| frame["id"] == 3).await;
    assert!(error.get("error").is_some(), "{error}");
    assert!(
        !unattended
            .seen
            .iter()
            .any(|frame| frame["method"] == "session/request_permission")
    );
    unattended.finish().await;
    daemon.stop().await;
    model.task.abort();
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "two real daemon and stdio lifecycles share one ACP conversation"
)]
async fn nested_stdio_permission_reconnect_and_same_daemon_guard() {
    let dir = tempfile::tempdir().unwrap();
    let outer_dir = dir.path().join("outer");
    let inner_dir = dir.path().join("inner");
    let mut model = Provider::start().await;
    let inner = model.daemon(&inner_dir).await;
    let outer = Daemon::start(&outer_dir, json!({"pricing":{"auto_refresh":false},
        "agents":{"peer":{"runtime":"acp","command":BIN,"args":["acp","--config",inner_dir.join("owlagent.yaml"),"--state-dir",inner_dir.join("state")]},
            "recursive":{"runtime":"acp","command":BIN,"args":["acp","--data-root",outer_dir.join("data"),"--config",outer_dir.join("owlagent.yaml"),"--state-dir",outer_dir.join("state")]}}})).await;
    let mut acp = StdioAcp::spawn(&outer_dir, &["--agent", "peer"]);
    acp.initialize().await;
    acp.request(
        2,
        "session/new",
        json!({"cwd":dir.path(),"configOptions":[]}),
    )
    .await;
    assert_eq!(
        acp.until(|frame| frame["id"] == 2).await["error"]["code"],
        -32602
    );
    let extra = dir.path().join("extra");
    std::fs::create_dir(&extra).unwrap();
    acp.request(20, "session/new", json!({"cwd":dir.path(), "additionalDirectories":[extra, extra],
        "configOptions":[{"configId":"environment","value":"local"}],
        "systemPrompt":{"mode":"append","content":[{"type":"text","text":"nested system fixture"}]}})).await;
    let id = acp.result(20).await["sessionId"]
        .as_str()
        .unwrap()
        .to_owned();
    let saved = inner
        .client
        .thread_page(None, false, false, 20)
        .await
        .unwrap();
    assert_eq!(saved.len(), 1);
    assert_eq!(saved[0].config.workspace_roots.len(), 2);
    acp.prompt(3, &id, "nested permission").await;
    let (request, answer) = model.next().await;
    assert!(request.to_string().contains("nested system fixture"));
    tool(answer);
    let permission = acp
        .until(|frame| frame["method"] == "session/request_permission")
        .await;
    acp.approve(&permission).await;
    text(model.next().await.1, "nested answer");
    assert_eq!(acp.result(3).await["stopReason"], "end_turn");
    let mut reopened = StdioAcp::spawn(&outer_dir, &[]);
    reopened.initialize().await;
    reopened
        .request(
            4,
            "session/resume",
            json!({"sessionId":id,"cwd":dir.path(),"additionalDirectories":[]}),
        )
        .await;
    assert_eq!(reopened.result(4).await["sessionId"], id);
    reopened.prompt(5, &id, "nested reconnect").await;
    let (request, answer) = model.next().await;
    assert!(!request.to_string().contains("nested system fixture"));
    text(answer, "after reconnect");
    assert_eq!(reopened.result(5).await["stopReason"], "end_turn");
    reopened
        .request(
            22,
            "session/fork",
            json!({"sessionId":id,"cwd":dir.path(),"additionalDirectories":[]}),
        )
        .await;
    let fork = reopened.result(22).await["sessionId"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_ne!(fork, id);
    reopened.prompt(23, &fork, "fork remembers").await;
    let (request, answer) = model.next().await;
    assert!(request.to_string().contains("after reconnect"));
    text(answer, "forked answer");
    assert_eq!(reopened.result(23).await["stopReason"], "end_turn");

    let empty = reopened
        .new_session(
            dir.path(),
            json!([{"configId":"environment","value":"local"}]),
        )
        .await;
    let before = outer.client.thread(&empty).await.unwrap();
    reopened
        .request(
            24,
            "session/set_config_option",
            json!({"sessionId":empty,"configId":"agent","value":"recursive"}),
        )
        .await;
    assert!(
        reopened
            .until(|frame| frame["id"] == 24)
            .await
            .get("error")
            .is_some()
    );
    let unchanged = outer.client.thread(&empty).await.unwrap();
    assert_eq!(unchanged.config.agent_id, before.config.agent_id);
    assert_eq!(unchanged.config_version, before.config_version);
    assert!(
        outer
            .client
            .probe_agent("recursive")
            .await
            .is_ok_and(|p| !p.available)
    );
    let rec = command(&outer_dir)
        .env(
            "OWLAGENT_ACP_CHAIN",
            json!([outer.client.status.acp_instance_root]).to_string(),
        )
        .arg("acp")
        .stderr(Stdio::piped())
        .output();
    let rec = timeout(WAIT, rec).await.unwrap().unwrap();
    assert!(!rec.status.success() && rec.stdout.is_empty());
    assert!(String::from_utf8_lossy(&rec.stderr).contains("recursive"));
    reopened.finish().await;
    acp.finish().await;
    outer.stop().await;
    inner.stop().await;
    model.task.abort();
}

#[tokio::test]
async fn existing_daemons_propagate_recursive_ancestry() {
    let directory = tempfile::tempdir().unwrap();
    let a_path = directory.path().join("a");
    let b_path = directory.path().join("b");
    let config = |peer_path: &Path| {
        json!({
            "pricing":{"auto_refresh":false},
            "defaults":{"agent":"peer","environment_profile":"local"},
            "agents":{"peer":{"runtime":"acp","command":BIN,"args":["acp",
                "--config",peer_path.join("owlagent.yaml"),"--state-dir",peer_path.join("state")]}}
        })
    };
    let a = Daemon::start(&a_path, config(&b_path)).await;
    let b = Daemon::start(&b_path, config(&a_path)).await;
    let mut acp = StdioAcp::spawn(&a_path, &[]);
    acp.initialize().await;
    acp.request(2, "session/new", json!({"cwd":directory.path()}))
        .await;
    let response = acp.until(|frame| frame["id"] == 2).await;
    assert!(response.get("error").is_some(), "{response}");
    assert!(
        a.client
            .thread_page(None, false, false, 20)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        b.client
            .thread_page(None, false, false, 20)
            .await
            .unwrap()
            .is_empty()
    );
    acp.finish().await;
    a.stop().await;
    b.stop().await;
}

#[tokio::test]
async fn workspace_input_and_saved_session_status() {
    let directory = tempfile::tempdir().unwrap();
    let daemon = Daemon::start(directory.path(), json!({"pricing":{"auto_refresh":false}})).await;
    let mut acp = StdioAcp::spawn(directory.path(), &[]);
    acp.initialize().await;
    for (id, params) in [
        (20, json!({"cwd":"relative"})),
        (
            21,
            json!({"cwd":directory.path(),"additionalDirectories":vec![directory.path();65]}),
        ),
        (
            22,
            json!({"cwd":directory.path(),"systemPrompt":{"mode":"replace","content":[{"type":"text","text":"no"}]}}),
        ),
        (
            23,
            json!({"cwd":directory.path(),"configOptions":[{"configId":"unknown","value":true}]}),
        ),
    ] {
        acp.request(id, "session/new", params).await;
        assert_eq!(
            acp.until(|frame| frame["id"] == id).await["error"]["code"],
            -32602
        );
    }
    assert!(
        daemon
            .client
            .thread_page(None, false, false, 20)
            .await
            .unwrap()
            .is_empty()
    );
    let id = acp.new_session(directory.path(), json!([])).await;
    acp.request(24, "session/prompt", json!({"sessionId":id,"prompt":[{"type":"image","mimeType":"image/png","data":"invalid!"}]})).await;
    assert_eq!(
        acp.until(|frame| frame["id"] == 24).await["error"]["code"],
        -32602
    );
    assert!(daemon.client.runs().await.unwrap().is_empty());
    acp.request(25, "session/close", json!({"sessionId":id}))
        .await;
    acp.result(25).await;
    acp.request(26, "session/status", json!({"sessionId":id}))
        .await;
    assert_eq!(acp.result(26).await["status"], "saved");
    acp.request(27, "session/archive", json!({"sessionId":id}))
        .await;
    acp.result(27).await;
    acp.request(
        28,
        "session/list",
        json!({"archived":"only","cwd":directory.path()}),
    )
    .await;
    assert_eq!(acp.result(28).await["sessions"][0]["sessionId"], id);
    acp.request(29, "session/delete", json!({"sessionId":id}))
        .await;
    acp.result(29).await;
    acp.request(30, "session/status", json!({"sessionId":id}))
        .await;
    assert_eq!(
        acp.until(|frame| frame["id"] == 30).await["error"]["code"],
        -32002
    );
    acp.finish().await;
    daemon.stop().await;
}
