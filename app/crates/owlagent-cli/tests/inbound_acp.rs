use axum::{Json, Router, routing::post};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use owlagent_client::Client;
use owlagent_protocol::{
    Approval, Decision, Frame, GoalStatus, KeyInput, RuntimeFile, Shutdown, StartRun,
};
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

// Each scenario launches real daemons and stdio peers. Contended Windows CI
// runs delayed independent process fixtures past their protocol deadlines.
#[cfg(windows)]
static PROCESS_FIXTURE: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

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
            share_computer: true,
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
        let result = self.result(1).await;
        assert_eq!(result["agentCapabilities"]["loadSession"], true);
        assert!(result["agentCapabilities"]["auth"]["status"].is_object());
        assert_eq!(result["_meta"]["steering"]["supported"], true);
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
    async fn next_for(&mut self, daemon: &Daemon, stage: &str) -> (Value, oneshot::Sender<Value>) {
        if let Ok(Some(request)) = timeout(WAIT, self.requests.recv()).await {
            return request;
        }
        let runs = timeout(Duration::from_secs(2), async {
            Ok::<_, anyhow::Error>(
                daemon
                    .client
                    .runs()
                    .await?
                    .into_iter()
                    .take(8)
                    .map(|run| (run.status, run.error_code))
                    .collect::<Vec<_>>(),
            )
        })
        .await;
        panic!("native provider did not receive {stage}: {runs:?}");
    }
    async fn next_prompt(
        &mut self,
        daemon: &Daemon,
        acp: &mut StdioAcp,
        id: u64,
        stage: &str,
    ) -> (Value, oneshot::Sender<Value>) {
        tokio::select! {
            frame = acp.until(|frame| frame["id"] == id) => panic!("{stage} terminated before provider request: {frame}"),
            request = self.next_for(daemon, stage) => request,
        }
    }
    async fn daemon(&self, dir: &Path) -> Daemon {
        let daemon = Daemon::start(dir, json!({"auto_chat_title":false,"pricing":{"auto_refresh":false},"defaults":{"model":"fixture/gpt-5-fixture"},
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
    #[cfg(windows)]
    let _process_fixture = PROCESS_FIXTURE.lock().await;
    let dir = tempfile::tempdir().unwrap();
    let mut model = Provider::start().await;
    let daemon = model.daemon(dir.path()).await;
    let mut acp = StdioAcp::spawn(dir.path(), &[]);
    acp.initialize().await;
    acp.request(10, "auth/status", json!({})).await;
    assert_eq!(acp.result(10).await["state"], "authenticated");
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
    text(model.next().await.1, "first goal iteration");
    let (verify, respond) = model.next().await;
    assert!(verify.to_string().contains("first goal iteration"));
    text(respond, "second goal iteration\n[GOAL_VERIFIED]");
    assert_eq!(acp.result(9).await["stopReason"], "end_turn");
    assert!(
        acp.seen
            .iter()
            .any(|f| f["params"]["update"]["content"]["text"]
                == "second goal iteration\n[GOAL_VERIFIED]")
    );
    let goal = daemon.client.thread(&id).await.unwrap().goal.unwrap();
    assert_eq!(goal.status, owlagent_protocol::GoalStatus::Verified);
    assert_eq!(goal.iteration, 2);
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
    acp.request(14, "session/list", json!({})).await;
    assert!(
        !acp.result(14).await["sessions"]
            .as_array()
            .unwrap()
            .iter()
            .any(|session| session["sessionId"] == late_thread)
    );
    acp.send(json!({"jsonrpc":"2.0","method":"$/cancel_request","params":{"requestId":13}}))
        .await;
    let close_dialog = acp
        .until(|frame| frame["method"] == "$/cancel_request")
        .await;
    assert_eq!(close_dialog["params"]["requestId"], late["id"]);
    acp.approve(&late).await;
    let result = acp.until(|frame| frame["id"] == 13).await;
    assert_eq!(result["error"]["code"], -32800);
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
        .prompt(3, &thread, "/goal No unattended tool effects")
        .await;
    text(model.next().await.1, "initial goal progress");
    tool(model.next().await.1);
    let error = unattended.until(|frame| frame["id"] == 3).await;
    assert!(error.get("error").is_some(), "{error}");
    assert!(
        !unattended
            .seen
            .iter()
            .any(|frame| frame["method"] == "session/request_permission")
    );
    let goal = daemon.client.thread(&thread).await.unwrap().goal.unwrap();
    assert_eq!(goal.iteration, 2);
    assert_eq!(goal.status, owlagent_protocol::GoalStatus::UnverifiedStop);
    assert!(daemon.client.active_runs().await.unwrap().is_empty());
    unattended.finish().await;
    daemon.stop().await;
    model.task.abort();
}

#[tokio::test]
async fn session_load_replays_only_the_history_generation_after_clear() {
    #[cfg(windows)]
    let _process_fixture = PROCESS_FIXTURE.lock().await;
    let dir = tempfile::tempdir().unwrap();
    let mut model = Provider::start().await;
    let daemon = model.daemon(dir.path()).await;
    let mut acp = StdioAcp::spawn(dir.path(), &[]);
    acp.initialize().await;
    let id = acp.new_session(dir.path(), json!([])).await;
    acp.prompt(3, &id, "Old prompt").await;
    text(model.next().await.1, "old generation answer");
    assert_eq!(acp.result(3).await["stopReason"], "end_turn");
    let old = daemon.client.display_replay(&id, None).await.unwrap();
    assert_eq!(old.runs[0].history_revision, old.history_revision);

    acp.prompt(4, &id, "/clear").await;
    assert_eq!(acp.result(4).await["stopReason"], "end_turn");
    acp.prompt(5, &id, "New prompt").await;
    text(model.next().await.1, "new generation answer");
    assert_eq!(acp.result(5).await["stopReason"], "end_turn");
    let new = daemon.client.display_replay(&id, None).await.unwrap();
    assert!(new.history_revision > old.history_revision);
    assert_eq!(new.runs[0].history_revision, new.history_revision);

    acp.request(6, "session/close", json!({"sessionId": id}))
        .await;
    acp.result(6).await;
    acp.seen.clear();
    acp.request(
        7,
        "session/load",
        json!({"sessionId": id, "cwd": dir.path()}),
    )
    .await;
    acp.result(7).await;
    let replay = |answer| {
        acp.seen
            .iter()
            .any(|frame| frame["params"]["update"]["content"]["text"] == answer)
    };
    assert!(replay("new generation answer"));
    assert!(!replay("old generation answer"));
    acp.finish().await;
    daemon.stop().await;
    model.task.abort();
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "two real daemon and stdio lifecycles share one ACP conversation"
)]
async fn nested_stdio_permission_reconnect_and_same_daemon_guard() {
    #[cfg(windows)]
    let _process_fixture = PROCESS_FIXTURE.lock().await;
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
    assert!(
        acp.seen
            .iter()
            .any(|f| f["params"]["update"]["sessionUpdate"] == "tool_call")
    );
    assert!(acp.seen.iter().any(
        |f| f["params"]["update"]["sessionUpdate"] == "tool_call_update"
            && f["params"]["update"]["status"] == "completed"
    ));
    let mut reopened = StdioAcp::spawn(&outer_dir, &[]);
    reopened.initialize().await;
    reopened
        .request(
            4,
            "session/load",
            json!({"sessionId":id,"cwd":dir.path(),"additionalDirectories":[]}),
        )
        .await;
    assert_eq!(reopened.result(4).await["sessionId"], id);
    assert!(
        reopened.seen.iter().any(
            |f| f["params"]["update"]["sessionUpdate"] == "tool_call_update"
                && f["params"]["update"]["status"] == "completed"
        )
    );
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

    let image = large_png();
    reopened
        .request(
            25,
            "session/prompt",
            json!({"sessionId":fork,"prompt":[
                {"type":"text","text":"Show the attached image"},
                {"type":"image","mimeType":"image/png","data":image}
            ]}),
        )
        .await;
    let (request, held) = tokio::select! {
        frame = reopened.until(|f| f["id"] == 25) => {
            let outcome = async |daemon: &Daemon| {
                daemon.client.runs().await.unwrap().into_iter().take(3)
                    .map(|run| (run.status, run.error_code)).collect::<Vec<_>>()
            };
            panic!("image prompt terminated before reaching the provider: {frame}; inner={:?}, outer={:?}",
                outcome(&inner).await, outcome(&outer).await);
        },
        request = model.next() => request,
    };
    let expected = format!("data:image/png;base64,{image}");
    assert!(
        request["messages"]
            .as_array()
            .unwrap()
            .iter()
            .any(|message| {
                message["content"].as_array().is_some_and(|parts| {
                    parts
                        .iter()
                        .any(|part| part["image_url"]["url"].as_str() == Some(&expected))
                })
            }),
        "nested provider did not receive the original image bytes"
    );
    reopened
        .request(
            26,
            "_session/steering",
            json!({"sessionId":fork,"prompt":[{"type":"text","text":"nested steering"}]}),
        )
        .await;
    let ack = reopened.result(26).await;
    assert_eq!(ack["outcome"], "injected");
    assert_eq!(ack["status"], "injected");
    reopened
        .request(27, "session/close", json!({"sessionId":fork}))
        .await;
    assert_eq!(reopened.result(25).await["stopReason"], "cancelled");
    reopened.result(27).await;
    drop(held);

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
    #[cfg(windows)]
    let _process_fixture = PROCESS_FIXTURE.lock().await;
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
    #[cfg(windows)]
    let _process_fixture = PROCESS_FIXTURE.lock().await;
    let directory = tempfile::tempdir().unwrap();
    let project_root = directory.path().canonicalize().unwrap();
    let daemon = Daemon::start(
        directory.path(),
        json!({"pricing":{"auto_refresh":false},
        "projects":{"fixture":{"roots":[project_root]}}}),
    )
    .await;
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
    let thread = daemon.client.thread(&id).await.unwrap();
    assert_eq!(thread.project_id.as_deref(), Some("fixture"));
    let root = &thread.config.workspace_roots[0];
    assert!(!root.starts_with(r"\\?\"));
    acp.request(24, "session/prompt", json!({"sessionId":id,"prompt":[{"type":"image","mimeType":"image/png","data":"invalid!"}]})).await;
    assert_eq!(
        acp.until(|frame| frame["id"] == 24).await["error"]["code"],
        -32602
    );
    acp.prompt(31, &id, "/btw   ").await;
    assert_eq!(
        acp.until(|frame| frame["id"] == 31).await["error"]["code"],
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
        json!({"archived":"only","cwd":project_root}),
    )
    .await;
    let listed = acp.result(28).await;
    assert_eq!(listed["sessions"][0]["sessionId"], id);
    assert_eq!(listed["sessions"][0]["cwd"], root.as_str());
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

#[tokio::test]
async fn lost_goal_owner_cancels_a_pending_approval() {
    #[cfg(windows)]
    let _process_fixture = PROCESS_FIXTURE.lock().await;
    let dir = tempfile::tempdir().unwrap();
    let mut model = Provider::start().await;
    let daemon = model.daemon(dir.path()).await;
    let mut acp = StdioAcp::spawn(dir.path(), &[]);
    acp.initialize().await;
    let id = acp.new_session(dir.path(), json!([])).await;
    let mut observer = daemon.client.realtime().await.unwrap();
    observer.focus(Some(&id)).unwrap();
    acp.prompt(3, &id, "/goal Test lost owner").await;
    tool(model.next().await.1);
    acp.until(|frame| frame["method"] == "session/request_permission")
        .await;
    let run = daemon.client.active_runs().await.unwrap().remove(0);
    let approval = Approval {
        expected_cut_id: run.latest_cut_id.clone(),
        expected_approval_revision: run.approval_revision,
        decision: Some(Decision::Approve),
        entries: None,
        extend_seconds: None,
    };
    assert!(daemon.client.approve(&run, &approval).await.is_err());
    assert!(daemon.client.cancel(&run).await.is_err());
    // A hard kill does not run the CLI's normal EOF/cancellation handlers.
    acp.child.kill().await.unwrap();
    timeout(WAIT, async {
        while !matches!(observer.recv().await.unwrap(), Frame::ApprovalState { status, .. } if status == "cancelled") {}
    }).await.unwrap();
    let goal = daemon.client.thread(&id).await.unwrap().goal.unwrap();
    assert_eq!(goal.status, GoalStatus::UnverifiedStop);
    assert!(daemon.client.active_runs().await.unwrap().is_empty());
    observer.shutdown().await;
    daemon.stop().await;
    model.task.abort();
}

#[tokio::test]
async fn lost_goal_focus_stops_the_exact_completed_head() {
    #[cfg(windows)]
    let _process_fixture = PROCESS_FIXTURE.lock().await;
    let dir = tempfile::tempdir().unwrap();
    let mut model = Provider::start().await;
    let daemon = model.daemon(dir.path()).await;
    let mut acp = StdioAcp::spawn(dir.path(), &[]);
    acp.initialize().await;
    let id = acp.new_session(dir.path(), json!([])).await;
    acp.finish().await;
    let root = "run_0123456789abcdef0123456789abcdef";
    let mut owner = daemon.client.realtime_for_goal(&id, root).await.unwrap();
    owner.focus(Some(&id)).unwrap();
    let input = StartRun {
        parts: vec![json!("keep verifying")],
        mode: Some(owlagent_protocol::RunMode::Goal),
        workspace_roots_override: Some(vec![dir.path().to_string_lossy().into_owned()]),
        acp_ancestry: Some(vec![
            daemon.client.status.acp_instance_root.clone().unwrap(),
        ]),
        ..StartRun::default()
    };
    timeout(WAIT, async {
        while !matches!(owner.recv().await.unwrap(), Frame::Ready { .. }) {}
    })
    .await
    .expect("Goal owner Focus did not become ready");
    let admitted = timeout(WAIT, daemon.client.admit_owned(&id, &input, root))
        .await
        .expect("Goal Run admission timed out")
        .unwrap();
    assert_eq!(admitted.run_id, root);
    text(
        model.next_for(&daemon, "first Goal iteration").await.1,
        "first iteration",
    );
    timeout(WAIT, async {
        loop {
            if let Frame::ApprovalState {
                run_id,
                status,
                error_code,
                ..
            } = owner.recv().await.unwrap()
                && run_id == root
                && status != "running"
            {
                assert_eq!(
                    status, "completed",
                    "Goal Run stopped before completion: {error_code:?}"
                );
                break;
            }
        }
    })
    .await
    .expect("Goal Run did not publish completion");
    assert_eq!(
        daemon
            .client
            .thread(&id)
            .await
            .unwrap()
            .goal
            .unwrap()
            .status,
        GoalStatus::Waiting
    );
    owner.shutdown().await;
    timeout(WAIT, async {
        // Check durable state first: the shutdown invalidation may already
        // have passed before the client starts waiting for it.
        while daemon
            .client
            .thread(&id)
            .await
            .unwrap()
            .goal
            .unwrap()
            .status
            != GoalStatus::UnverifiedStop
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("released Goal owner did not stop the completed head");
    let runs = daemon.client.runs().await.unwrap();
    assert_eq!(runs.len(), 1);
    assert_eq!(runs[0].run_id, root);
    daemon.stop().await;
    model.task.abort();
}

#[tokio::test]
async fn ambiguous_workspace_does_not_create_a_session() {
    #[cfg(windows)]
    let _process_fixture = PROCESS_FIXTURE.lock().await;
    let dir = tempfile::tempdir().unwrap();
    let daemon = Daemon::start(
        dir.path(),
        json!({"pricing":{"auto_refresh":false},
        "projects":{"first":{"roots":[dir.path()]},"second":{"roots":[dir.path()]}}}),
    )
    .await;
    let mut acp = StdioAcp::spawn(dir.path(), &[]);
    acp.initialize().await;
    acp.request(2, "session/new", json!({"cwd":dir.path()}))
        .await;
    assert_eq!(
        acp.until(|frame| frame["id"] == 2).await["error"]["code"],
        -32602
    );
    assert!(
        daemon
            .client
            .thread_page(None, false, false, 20)
            .await
            .unwrap()
            .is_empty()
    );
    acp.finish().await;
    daemon.stop().await;
}

#[cfg(unix)]
#[tokio::test]
async fn external_plan_projects_live_and_after_load() {
    let dir = tempfile::tempdir().unwrap();
    let script = dir.path().join("peer.sh");
    fs::write(&script, r#"
while IFS= read -r line; do
  id=${line#*'"id":'}
  id=${id%%,*}
  case "$line" in
    *'"method":"initialize"'*)
      result='{"protocolVersion":1,"agentCapabilities":{"sessionCapabilities":{"resume":{}}}}' ;;
    *'"method":"session/new"'*) result='{"sessionId":"fixture-plan"}' ;;
    *'"method":"session/resume"'*) result='{}' ;;
    *'"method":"session/prompt"'*)
      printf '%s\n' '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"fixture-plan","update":{"sessionUpdate":"plan","entries":[{"content":"Inspect logs","priority":"high","status":"in_progress"}]}}}'
      result='{"stopReason":"end_turn"}' ;;
    *) exit 1 ;;
  esac
  printf '{"jsonrpc":"2.0","id":%s,"result":%s}\n' "$id" "$result"
done
"#).unwrap();
    let daemon = Daemon::start(
        dir.path(),
        json!({"pricing":{"auto_refresh":false},
        "agents":{"peer":{"runtime":"acp","command":"/bin/sh","args":[script]}}}),
    )
    .await;
    let mut acp = StdioAcp::spawn(dir.path(), &["--agent", "peer"]);
    acp.initialize().await;
    let id = acp
        .new_session(
            dir.path(),
            json!([{ "configId":"environment", "value":"local" }]),
        )
        .await;
    acp.prompt(3, &id, "make a plan").await;
    assert_eq!(acp.result(3).await["stopReason"], "end_turn");
    let has_plan = |frames: &[Value]| {
        frames.iter().any(|frame| {
            let update = &frame["params"]["update"];
            frame["params"]["sessionId"] == id
                && update["sessionUpdate"] == "plan"
                && update["entries"]
                    == json!([{"content":"Inspect logs","priority":"high","status":"in_progress"}])
        })
    };
    assert!(has_plan(&acp.seen), "missing live plan: {:?}", acp.seen);
    acp.finish().await;

    let mut reopened = StdioAcp::spawn(dir.path(), &[]);
    reopened.initialize().await;
    reopened
        .request(
            4,
            "session/load",
            json!({"sessionId":id,"cwd":dir.path(),
        "configOptions":[{"configId":"unknown","value":"bad"}]}),
        )
        .await;
    assert_eq!(
        reopened.until(|frame| frame["id"] == 4).await["error"]["code"],
        -32602
    );
    assert!(!has_plan(&reopened.seen), "failed load replayed the plan");
    reopened
        .request(5, "session/load", json!({"sessionId":id,"cwd":dir.path()}))
        .await;
    assert_eq!(reopened.result(5).await["sessionId"], id);
    assert!(
        has_plan(&reopened.seen),
        "missing replayed plan: {:?}",
        reopened.seen
    );
    reopened.finish().await;
    daemon.stop().await;
}

// A valid one-pixel PNG with a large ancillary chunk exercises the wire cap
// without depending on an image encoder or spending time decoding a large raster.
fn large_png() -> String {
    let mut png = STANDARD.decode("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAIAAACQd1PeAAAADElEQVR4nGNgYGAAAAAEAAH2FzhVAAAAAElFTkSuQmCC").unwrap();
    let end = png.split_off(png.len() - 12);
    let mut chunk = b"tEXtFixture\0".to_vec();
    chunk.resize(1024 * 1024 + 4, b'x');
    let crc = chunk.iter().fold(u32::MAX, |crc, byte| {
        (0..8).fold(crc ^ u32::from(*byte), |crc, _| {
            (crc >> 1) ^ if crc & 1 == 1 { 0xedb8_8320 } else { 0 }
        })
    });
    png.extend(u32::try_from(chunk.len() - 4).unwrap().to_be_bytes());
    png.extend(chunk);
    png.extend((!crc).to_be_bytes());
    png.extend(end);
    STANDARD.encode(png)
}

fn tool_delta(name: &str, args: &Value) -> Value {
    json!({"role":"assistant","tool_calls":[{"index":0,"id":"fixture-call","type":"function",
        "function":{"name":name,"arguments":args.to_string()}}]})
}

async fn mcp_fixture(Json(body): Json<Value>) -> Json<Value> {
    let result = match body["method"].as_str() {
        Some("server/discover") => {
            json!({"resultType":"complete","cacheScope":"private","ttlMs":1000,
            "supportedVersions":["2026-07-28"],"capabilities":{"tools":{}}})
        }
        Some("tools/list") => json!({"resultType":"complete","cacheScope":"private","ttlMs":1000,
            "tools":[{"name":"lookup","inputSchema":{"type":"object","properties":{}}}]}),
        Some("tools/call") if body["params"]["requestState"].is_null() => json!({
            "resultType":"input_required","requestState":"opaque",
            "inputRequests":{"confirm":{"method":"elicitation/create","params":{"mode":"form","message":"Select a color",
                "requestedSchema":{"type":"object","properties":{"color":{"type":"string"}},"required":["color"]}}}}}),
        Some("tools/call") => {
            json!({"resultType":"complete","content":[{"type":"text","text":"color accepted"}]})
        }
        _ => panic!("unexpected MCP fixture method: {body}"),
    };
    Json(json!({"jsonrpc":"2.0","id":body["id"],"result":result}))
}

#[tokio::test]
async fn mcp_form_and_eof_settlement() {
    #[cfg(windows)]
    let _process_fixture = PROCESS_FIXTURE.lock().await;
    let directory = tempfile::tempdir().unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}/", listener.local_addr().unwrap());
    let mcp = tokio::spawn(async move {
        axum::serve(listener, Router::new().route("/", post(mcp_fixture)))
            .await
            .unwrap();
    });
    let mut model = Provider::start().await;
    let daemon = Daemon::start(directory.path(), json!({"pricing":{"auto_refresh":false},
        "defaults":{"model":"fixture/example","mcp_servers":["fixture"]},
        "providers":{"fixture":{"kind":"openai_compatible","base_url":model.endpoint,"allow_loopback":true}},
        "agents":{"default":{"private_network_access":"allow_local"}},
        "mcp":{"fixture":{"url":endpoint,"protocol":"2026-07-28"}}})).await;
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
    let mut acp = StdioAcp::spawn(directory.path(), &[]);
    acp.request(
        1,
        "initialize",
        json!({"protocolVersion":1,"clientCapabilities":{"elicitation":{"form":{}}}}),
    )
    .await;
    acp.result(1).await;
    let id = acp.new_session(directory.path(), json!([])).await;
    acp.prompt(3, &id, "/goal Use fixture").await;
    model
        .next()
        .await
        .1
        .send(tool_delta("fixture_lookup", &json!({})))
        .unwrap();
    let form = acp
        .until(|frame| frame["method"] == "elicitation/create")
        .await;
    assert_eq!(form["params"]["sessionId"], id);
    assert!(form["params"].get("requestId").is_none());
    assert_eq!(form["params"]["message"], "Select a color");
    acp.send(json!({"jsonrpc":"2.0","id":form["id"],"result":{"action":"accept","content":{"color":"orange"}}})).await;
    let (request, answer) = model.next().await;
    assert!(request.to_string().contains("color accepted"));
    text(answer, "accepted form");
    text(
        model.next().await.1,
        "Form answer verified\n[GOAL_VERIFIED]",
    );
    assert_eq!(acp.result(3).await["stopReason"], "end_turn");
    acp.prompt(4, &id, "Cancel this active generation at EOF")
        .await;
    let (_, held) = model.next().await;
    acp.finish().await;
    assert!(daemon.client.active_runs().await.unwrap().is_empty());
    drop(held);
    daemon.stop().await;
    mcp.abort();
    model.task.abort();
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "exercise workspace inheritance, ancestor rejection, and terminal delivery in one fixture"
)]
async fn native_async_child_retains_workspace_and_refuses_ancestor_peer() {
    #[cfg(windows)]
    let _process_fixture = PROCESS_FIXTURE.lock().await;
    let directory = tempfile::tempdir().unwrap();
    let a_path = directory.path().join("a");
    let b_path = directory.path().join("b");
    let extra = directory.path().join("extra");
    fs::create_dir(&extra).unwrap();
    let peer = |path: &Path| {
        json!({"runtime":"acp","command":BIN,"args":["acp",
        "--config",path.join("owlagent.yaml"),"--state-dir",path.join("state")]})
    };
    let b = Daemon::start(&b_path, json!({"pricing":{"auto_refresh":false},
        "defaults":{"agent":"peer","environment_profile":"local"}, "agents":{"peer":peer(&a_path)}})).await;
    let mut model = Provider::start().await;
    let a = Daemon::start(&a_path, json!({"pricing":{"auto_refresh":false},"auto_chat_title":false,
        "defaults":{"model":"fixture/example","environment_profile":"local"},
        "providers":{"fixture":{"kind":"openai_compatible","base_url":model.endpoint,"allow_loopback":true}},
        "agents":{"default":{"private_network_access":"allow_local","subagents":["child"]},"child":peer(&b_path)}})).await;
    a.client
        .set_key(
            "fixture",
            &KeyInput {
                api_key: "provider-fixture-key".into(),
            },
        )
        .await
        .unwrap();
    let mut acp = StdioAcp::spawn(&b_path, &[]);
    acp.initialize().await;
    acp.request(
        2,
        "session/new",
        json!({"cwd":directory.path(),"additionalDirectories":[extra]}),
    )
    .await;
    let id = acp.result(2).await["sessionId"]
        .as_str()
        .unwrap()
        .to_owned();
    acp.prompt(3, &id, "Delegate to child").await;
    let (_, delegate) = model.next().await;
    delegate
        .send(tool_delta(
            "delegate_async",
            &json!({"name":"child","task":"Check the fixture"}),
        ))
        .unwrap();
    let (followup_body, followup) = model.next().await;
    let runs = a.client.runs().await.unwrap();
    let parent = a
        .client
        .thread_page(None, false, false, 20)
        .await
        .unwrap()
        .remove(0);
    let child_run = runs
        .into_iter()
        .find(|run| run.thread_id != parent.thread_id)
        .expect("AsyncChild Run admitted");
    let child = a.client.thread(&child_run.thread_id).await.unwrap();
    assert_eq!(child.kind, owlagent_protocol::ThreadKind::AsyncChild);
    assert_eq!(child.role, owlagent_protocol::ThreadRole::Ordinary);
    assert_eq!(child.config.workspace_roots, parent.config.workspace_roots);
    assert_eq!(child.config.workspace_roots.len(), 2);
    let mut focus = a.client.realtime().await.unwrap();
    focus.focus(Some(&child.thread_id)).unwrap();
    timeout(WAIT, async {
        // The scoped snapshot may already contain the terminal result; otherwise the
        // event-driven settlement is delivered after Ready.
        loop {
            if let Some(run) = a
                .client
                .lookup_run(&child.thread_id, &child_run.run_id)
                .await
                .unwrap()
                && run.status == "failed"
            {
                break;
            }
            let _ = focus.recv().await.unwrap();
        }
    })
    .await
    .unwrap();
    focus.shutdown().await;
    assert_eq!(
        b.client
            .thread_page(None, false, false, 20)
            .await
            .unwrap()
            .len(),
        1
    );
    let reports_child_terminal = |request: &Value| {
        let messages = request["messages"].to_string();
        messages.contains("subagent_terminal") && messages.contains(&child_run.run_id)
    };
    let terminal_prompt = if reports_child_terminal(&followup_body) {
        text(followup, "parent acknowledges child");
        3
    } else {
        text(followup, "initial delegation complete");
        let (prompt, (terminal, reply)) = tokio::select! {
            live = model.next() => (3, live),
            settled = acp.result(3) => {
                assert_eq!(settled["stopReason"], "end_turn");
                // An idle workspace parent does not start a follow-up on its own.
                assert_eq!(a.client.thread(&parent.thread_id).await.unwrap().pending_mailbox_count, 1);
                acp.prompt(4, &id, "Read the completed child report").await;
                (4, model.next().await)
            }
        };
        assert!(
            reports_child_terminal(&terminal),
            "prompt {prompt} did not receive the failed child Run's terminal message"
        );
        text(reply, "parent acknowledges child");
        prompt
    };
    assert_eq!(acp.result(terminal_prompt).await["stopReason"], "end_turn");
    acp.finish().await;
    b.stop().await;
    a.stop().await;
    model.task.abort();
}

async fn wait_for_child_mail(daemon: &Daemon, id: &str) {
    timeout(WAIT, async {
        while daemon
            .client
            .thread(id)
            .await
            .unwrap()
            .pending_mailbox_count
            < 2
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("child progress and terminal mail did not settle");
}

#[tokio::test]
async fn empty_roster_spawns_a_task_only_child_and_delivers_parent_messages() {
    #[cfg(windows)]
    let _process_fixture = PROCESS_FIXTURE.lock().await;
    let root = tempfile::tempdir().unwrap();
    let mut model = Provider::start().await;
    let daemon = Daemon::start(root.path(), json!({
        "auto_chat_title":false, "pricing":{"auto_refresh":false},
        "defaults":{"model":"fixture/example", "builtin_subagents":[]},
        "providers":{"fixture":{"kind":"openai_compatible","base_url":model.endpoint,"allow_loopback":true}},
        "agents":{"default":{"instructions":"private-parent-instructions","subagents":[],"private_network_access":"allow_local"}},
        "subagents":{"dynamic":{"enabled":true,"allowed_models":["fixture/example"]}}
    })).await;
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
    let mut acp = StdioAcp::spawn(root.path(), &[]);
    acp.initialize().await;
    acp.request(2, "session/new", json!({"cwd":root.path()}))
        .await;
    let id = acp.result(2).await["sessionId"]
        .as_str()
        .unwrap()
        .to_owned();
    acp.prompt(3, &id, "private-parent-history").await;
    let (body, parent) = model
        .next_prompt(&daemon, &mut acp, 3, "initial parent prompt")
        .await;
    let tool_names = |body: &Value| body["tools"].to_string();
    assert!(tool_names(&body).contains("spawn_subagent"));
    assert!(!tool_names(&body).contains("delegate_async"));
    parent
        .send(tool_delta(
            "spawn_subagent",
            &json!({"name":"leaf","prompt":"isolated-child-task"}),
        ))
        .unwrap();

    let first = model
        .next_for(&daemon, "first request after spawning child")
        .await;
    let second = model
        .next_for(&daemon, "second request after spawning child")
        .await;
    let ((child_body, child), parent) = if tool_names(&first.0).contains("send_parent_message") {
        (first, second)
    } else {
        (second, first)
    };
    let tools = child_body["tools"].as_array().unwrap();
    assert_eq!(tools.len(), 1, "{tools:?}");
    assert!(tool_names(&child_body).contains("send_parent_message"));
    let child_body = child_body.to_string();
    assert!(child_body.contains("isolated-child-task"));
    assert!(!child_body.contains("private-parent-"));
    // An inbound ACP session has a workspace and does not auto-follow up while
    // idle. Settle the first parent prompt before making the child send any mail.
    text(parent.1, "first parent prompt complete");
    assert_eq!(acp.result(3).await["stopReason"], "end_turn");
    child
        .send(tool_delta(
            "send_parent_message",
            &json!({"message":"child progress fixture"}),
        ))
        .unwrap();
    let (child_body, child) = model
        .next_for(&daemon, "child continuation after posting progress")
        .await;
    assert!(tool_names(&child_body).contains("send_parent_message"));
    text(child, "child terminal fixture");
    wait_for_child_mail(&daemon, &id).await;
    acp.prompt(4, &id, "read the completed child report").await;
    let (report, reply) = model
        .next_prompt(
            &daemon,
            &mut acp,
            4,
            "parent reading completed child report",
        )
        .await;
    let report = report.to_string();
    assert!(report.contains("subagent_progress") && report.contains("child progress fixture"));
    assert!(report.contains("subagent_terminal") && report.contains("child terminal fixture"));
    text(reply, "parent acknowledges child");
    assert_eq!(acp.result(4).await["stopReason"], "end_turn");
    let children = daemon.client.subagents(&id, None, 10).await.unwrap();
    assert_eq!(children.items.len(), 1);
    assert_eq!(
        children.items[0].source,
        owlagent_protocol::SubagentSource::Dynamic
    );
    assert_eq!(children.items[0].role_label.as_deref(), Some("leaf"));
    assert!(children.items[0].definition_digest.is_some());
    acp.finish().await;
    daemon.stop().await;
    model.task.abort();
}
