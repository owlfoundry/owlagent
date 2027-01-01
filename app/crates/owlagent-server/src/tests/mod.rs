//! Exercise the real daemon with loopback transports and controlled provider turns.
use super::{Options, RuntimeFile, WorkerCommand, credentials::CredentialRegistry};
use futures_util::{SinkExt, StreamExt};
use owlagent::model::{
    FinishReason, PartKind, PartValue, ProviderEvent,
    testing::{ScriptedModel, Step, StepBarrier},
};
use owlagent::stream_protocol::display::{ItemList, ItemPatch};
use owlagent_client::{Client as AppClient, RealtimeSession};
use owlagent_protocol::{Frame, Position};
mod automation;
mod conversation_power;
mod drafts;
mod extensions;
mod host;
mod m255c;
mod memory_ledger;
mod sharing;
use reqwest::{Client, RequestBuilder, Response};
use serde_json::{Value, json};
use std::{cell::Cell, fs, path::Path, sync::Arc, time::Duration};
use tokio::{net::TcpStream, task::JoinHandle, time::timeout};
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream, connect_async,
    tungstenite::{Message, client::IntoClientRequest},
};

type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;

#[tokio::test]
async fn openapi_route_serves_the_exported_contract() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::start(dir.path(), CredentialRegistry::open).await;
    let response = server.get("openapi.json").send().await.unwrap();
    assert_eq!(response.status(), reqwest::StatusCode::OK);
    assert_eq!(response.headers()["content-type"], "application/json");
    let generated = serde_json::to_string_pretty(&owlagent_protocol::openapi()).unwrap() + "\n";
    assert_eq!(
        response.text().await.unwrap().replace("\r\n", "\n"),
        generated
    );
    server.stop().await;
}
const LIMIT: Duration = Duration::from_secs(30);
pub(super) struct Server {
    file: RuntimeFile,
    client: Client,
    task: JoinHandle<anyhow::Result<()>>,
}
impl Server {
    async fn start(
        dir: &Path,
        open: impl FnOnce(&Path) -> anyhow::Result<CredentialRegistry> + Send + 'static,
    ) -> Self {
        Self::launch(dir, open, None, true).await
    }
    pub(super) async fn inspected(dir: &Path) -> (Self, crate::http::Shared) {
        Self::inspected_with(dir, CredentialRegistry::open).await
    }
    async fn inspected_with(
        dir: &Path,
        open: impl FnOnce(&Path) -> anyhow::Result<CredentialRegistry> + Send + 'static,
    ) -> (Self, crate::http::Shared) {
        let (tx, rx) = tokio::sync::oneshot::channel();
        let server = Self::launch(dir, open, Some(tx), true).await;
        (server, rx.await.unwrap())
    }
    async fn launch(
        dir: &Path,
        open: impl FnOnce(&Path) -> anyhow::Result<CredentialRegistry> + Send + 'static,
        inspect: Option<tokio::sync::oneshot::Sender<crate::http::Shared>>,
        share_computer: bool,
    ) -> Self {
        let (tx, rx) = tokio::sync::oneshot::channel();
        let root = dir.join("data");
        let mut task = tokio::spawn(crate::serve_inner(
            Options {
                config: dir.join("owlagent.yaml"),
                root: root.clone(),
                bind: "127.0.0.1:0".parse().unwrap(),
                child: true,
                key: Some("daemon-test-key".into()),
                skip_permissions: false,
                share_computer,
                worker: WorkerCommand {
                    program: std::env::current_exe().unwrap(),
                    args: vec![],
                },
                ready: Some(tx),
            },
            None,
            open,
            inspect,
        ));
        tokio::select! {
            result = &mut task => panic!("test daemon did not start: {result:?}"),
            result = timeout(LIMIT,rx) => { result.unwrap().unwrap(); },
        }
        Self {
            file: serde_json::from_slice(&fs::read(root.join("runtime.json")).unwrap()).unwrap(),
            client: Client::builder().no_proxy().timeout(LIMIT).build().unwrap(),
            task,
        }
    }
    fn url(&self, path: &str) -> String {
        format!("{}/api/v1/{path}", self.file.url)
    }
    pub(super) fn post(&self, path: &str, body: &Value) -> RequestBuilder {
        self.client
            .post(self.url(path))
            .bearer_auth(&self.file.api_key)
            .json(body)
    }
    pub(super) fn get(&self, path: &str) -> RequestBuilder {
        self.client
            .get(self.url(path))
            .bearer_auth(&self.file.api_key)
    }
    async fn ws(&self, path: &str) -> Socket {
        let mut request = self
            .url(path)
            .replacen("http:", "ws:", 1)
            .into_client_request()
            .unwrap();
        request.headers_mut().insert(
            "Authorization",
            format!("Bearer {}", self.file.api_key).parse().unwrap(),
        );
        connect_async(request).await.unwrap().0
    }
    pub(super) async fn stop(self) {
        self.post(
            "daemon/shutdown",
            &json!({"expected_instance_id":self.file.instance_id}),
        )
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
        timeout(LIMIT, self.task).await.unwrap().unwrap().unwrap();
    }
    async fn focus(&self, id: &str) -> Socket {
        self.focus_snapshot(id).await.0
    }
    async fn focus_snapshot(&self, id: &str) -> (Socket, Value) {
        let mut ws = self.ws("realtime/ws").await;
        send(
            &mut ws,
            json!({"op":"subscribe","stream":"summary","channel":"global"}),
        )
        .await;
        until(&mut ws, "summary.open").await;
        send(
            &mut ws,
            json!({"op":"subscribe","stream":"focus","channel":"focus","thread_id":id}),
        )
        .await;
        let head = until(&mut ws, "focus.snapshot").await;
        assert_eq!(head["thread"]["thread_id"], id);
        until(&mut ws, "focus.ready").await;
        (ws, head)
    }
}
async fn response(req: RequestBuilder) -> Response {
    req.send().await.unwrap().error_for_status().unwrap()
}
pub(super) async fn data(req: RequestBuilder) -> Value {
    response(req).await.json().await.unwrap()
}
async fn send(ws: &mut Socket, v: Value) {
    ws.send(Message::Text(v.to_string().into())).await.unwrap();
}
async fn recv(ws: &mut Socket) -> Value {
    let msg = timeout(LIMIT, ws.next()).await.unwrap().unwrap().unwrap();
    serde_json::from_str(msg.to_text().unwrap()).unwrap()
}
async fn until(ws: &mut Socket, op: &str) -> Value {
    loop {
        let v = recv(ws).await;
        if v["op"] == op {
            return v;
        }
        assert!(
            !matches!(v["op"].as_str(), Some("focus.reset" | "summary.reset")),
            "{v}"
        );
    }
}
async fn segment(ws: &mut Socket, status: &str) -> (Vec<Value>, Value) {
    let mut frames = vec![];
    loop {
        let v = recv(ws).await;
        match v["op"].as_str() {
            Some("focus.frame") => frames.push(v),
            Some("focus.approval_state")
                if matches!(v["status"].as_str(), Some("preparing" | "running")) => {}
            Some("focus.approval_state") => {
                assert_eq!(v["status"], status, "{v} {frames:?}");
                assert!(
                    frames
                        .first()
                        .is_some_and(|frame: &Value| frame["position"]["durable"] == 1)
                );
                return (frames, v);
            }
            Some("summary.invalidation") => (),
            _ => panic!("{v}"),
        }
    }
}
fn turn(kind: PartKind, value: PartValue, reason: FinishReason) -> Vec<Step> {
    vec![
        Step::Emit(ProviderEvent::PartStart { id: 0, kind }),
        Step::Emit(ProviderEvent::PartEnd {
            id: 0,
            value: Some(value),
        }),
        Step::Emit(ProviderEvent::Finished {
            reason,
            safe_detail: None,
        }),
    ]
}
fn done() -> Vec<Step> {
    turn(
        PartKind::Text,
        PartValue::Text("ready".into()),
        FinishReason::Stop,
    )
}

async fn next_non_invalidation(ws: &mut RealtimeSession) -> Frame {
    loop {
        match ws.recv().await.unwrap() {
            Frame::Invalidation { .. } => (),
            frame => return frame,
        }
    }
}
async fn attach(client: &AppClient, id: &str) -> RealtimeSession {
    let mut ws = client.realtime().await.unwrap();
    ws.focus(Some(id)).unwrap();
    assert!(matches!(
        next_non_invalidation(&mut ws).await,
        Frame::SummaryOpen { .. }
    ));
    assert!(
        matches!(next_non_invalidation(&mut ws).await, Frame::Snapshot { thread, .. } if thread.thread_id == id)
    );
    assert!(matches!(
        next_non_invalidation(&mut ws).await,
        Frame::Ready { .. }
    ));
    ws
}
async fn live_segment(
    ws: &mut RealtimeSession,
    status: &str,
    terminal: &str,
) -> (Vec<Value>, Value, Value) {
    let mut frames = vec![];
    let mut replica = ItemList::default();
    let mut cleared = false;
    loop {
        let frame = timeout(LIMIT, ws.recv())
            .await
            .unwrap_or_else(|_| {
                panic!(
                    "{terminal}: waiting for {status}; received {} durable frames",
                    frames.len()
                )
            })
            .unwrap();
        match &frame {
            Frame::Event {
                position: Position::Durable(pos),
                patch,
                ..
            } => {
                assert_eq!(*pos, frames.len() as u64 + 1);
                if let Some(patch) = patch {
                    serde_json::from_value::<ItemPatch>(patch.clone())
                        .unwrap()
                        .apply(&mut replica)
                        .unwrap();
                }
                frames.push(json!(frame));
            }
            Frame::ApprovalState {
                status,
                pending_approvals,
                ..
            } if matches!(status.as_str(), "preparing" | "running") => {
                assert!(frames.is_empty() && pending_approvals.is_empty());
                cleared = true;
            }
            Frame::ApprovalState { status: actual, .. } => {
                assert_eq!(
                    actual,
                    status,
                    "terminal frame {}; display events {frames:?}",
                    json!(frame)
                );
                assert!(cleared);
                assert_ne!(replica.items(), []);
                return (frames, json!(frame), json!(replica.items()));
            }
            Frame::Invalidation { .. }
            | Frame::Event {
                position: Position::Transient,
                ..
            } => (),
            _ => panic!("unexpected terminal frame: {}", json!(frame)),
        }
    }
}

#[tokio::test]
async fn coattached_steering_and_approval_have_one_durable_effect() {
    let stage = Cell::new("daemon startup");
    timeout(Duration::from_secs(30), Box::pin(coattached(&stage)))
        .await
        .unwrap_or_else(|_| panic!("coattached test exceeded its 30s budget: {}", stage.get()));
}
async fn steerable_server(dir: &Path) -> (Server, Arc<ScriptedModel>, StepBarrier) {
    fs::create_dir(dir.join("agents")).unwrap();
    fs::write(
        dir.join("agents/default.yaml"),
        "tool_permissions:\n  tool/native/note_write: ask\n",
    )
    .unwrap();
    let (barrier, wait) = StepBarrier::pair();
    let tool = turn(
        PartKind::FunctionCall {
            name: "note_write".into(),
            provider_call_id: None,
        },
        PartValue::Arguments(json!({"key":"color","value":"clay"}).to_string()),
        FinishReason::ToolRequest,
    );
    let mut profile = owlagent::model::testing::fixture_profile();
    profile.capabilities.media_bytes = owlagent::model::Support::Yes;
    profile.capabilities.document_mime = Some(["text/plain".to_owned()].into());
    let model = Arc::new(
        ScriptedModel::from_steps([vec![Step::Pause(wait)], tool, done(), done()])
            .with_profile(profile),
    );
    let provider = model.clone();
    let server = Server::start(dir, move |root| {
        let registry = CredentialRegistry::open(root)?;
        *registry.fixture.lock().unwrap() = Some(provider);
        Ok(registry)
    })
    .await;
    (server, model, barrier)
}
#[expect(
    clippy::too_many_lines,
    reason = "one ordered transcript verifies both clients across approval and replay"
)]
async fn coattached(stage: &Cell<&str>) {
    let dir = tempfile::tempdir().unwrap();
    let (server, model, mut barrier) = steerable_server(dir.path()).await;
    let t = data(server.post("threads", &json!({}))).await;
    let id = t["thread_id"].as_str().unwrap();
    let path = format!("threads/{id}");
    let client = AppClient::remote(&server.file.url, server.file.api_key.clone())
        .await
        .unwrap();
    stage.set("attach both clients");
    let (mut a, mut b) = tokio::join!(attach(&client, id), attach(&client, id));
    stage.set("initial Run admission");
    let prompt = "durable text ".repeat(40);
    let scope = format!("thread:{id}");
    let mut editor = drafts::Editor::open(&server, &scope).await;
    let capture = editor.append(&prompt).await;
    let run = data(server.post(
        &format!("{path}/runs"),
        &json!({"parts":[prompt],"draft":capture}),
    ))
    .await;
    assert_eq!(data(server.get("drafts")).await, json!([]));
    let run_path = format!("{path}/runs/{}", run["run_id"].as_str().unwrap());
    stage.set("provider barrier and preemption");
    timeout(LIMIT, barrier.arrived()).await.unwrap().unwrap();
    let mut editor = drafts::Editor::open(&server, &scope).await;
    assert_eq!(editor.text(), "");
    let capture = editor.append("change direction").await;
    let steer = json!({"mode":"best_effort_preempt","submission_id":"s1","input_id":"i1","parts":["change direction"],"draft":capture});
    let receipt = json!(
        client
            .steer(
                &serde_json::from_value(run.clone()).unwrap(),
                &serde_json::from_value(steer.clone()).unwrap()
            )
            .await
            .unwrap()
    );
    stage.set("both clients observe waiting approval");
    let first = live_segment(&mut a, "waiting_approval", "client A").await;
    assert_eq!(
        first,
        live_segment(&mut b, "waiting_approval", "client B").await
    );
    assert!(!barrier.release());
    assert_eq!(
        receipt,
        data(server.post(&format!("{run_path}/steer"), &steer)).await
    );
    assert_eq!(
        receipt,
        data(server.get(&format!("{run_path}/steering/s1"))).await
    );
    assert_eq!(data(server.get("drafts")).await, json!([]));
    let (frames, slot, items) = first;
    assert_eq!(
        client.display(id, None).await.unwrap().runs[0].items,
        *items.as_array().unwrap()
    );
    let mut editor = drafts::Editor::open(&server, &scope).await;
    editor.append("first").await;
    assert_eq!(slot["pending_approvals"].as_array().unwrap().len(), 1);
    stage.set("competing approval requests");
    let decision = json!({"expected_cut_id":slot["latest_cut_id"],"expected_approval_revision":slot["approval_revision"],"decision":"approve"});
    let decide = || {
        server
            .post(&format!("{run_path}/approvals"), &decision)
            .send()
    };
    let (r1, r2) = tokio::join!(decide(), decide());
    let mut codes = [r1.unwrap().status().as_u16(), r2.unwrap().status().as_u16()];
    codes.sort_unstable();
    assert_eq!(codes, [200, 409]);
    stage.set("both clients observe resumed completion");
    let second = live_segment(&mut a, "completed", "client A").await;
    assert_eq!(second, live_segment(&mut b, "completed", "client B").await);
    assert_ne!(second.1["run_id"], slot["run_id"]);
    assert_eq!(model.received().len(), 3);
    let work = data(server.get(&format!("{path}/work"))).await;
    assert!(work.to_string().contains("clay"), "{work}");
    assert_eq!(drafts::Editor::open(&server, &scope).await.text(), "first");
    assert!(client.active_runs().await.unwrap().is_empty());
    stage.set("durable replay");
    replay(&server, id, &frames, &second.0).await;
    stage.set("third turn");
    data(server.post(&format!("{path}/runs"), &json!({"parts":["next turn"]}))).await;
    let third = live_segment(&mut a, "completed", "client A").await;
    assert_eq!(third, live_segment(&mut b, "completed", "client B").await);
    a.shutdown().await;
    b.shutdown().await;
    assert_turn_history(&client, id, &prompt).await;
    assert!(
        third.0.iter().any(
            |f| f["event"]["type"] == "TEXT_MESSAGE_START" && f["event"]["role"] == "assistant"
        )
    );
    let head = data(server.get(&path)).await;
    let fence =
        json!({"expected_cut_id":head["selected_cut_id"],"writer_epoch":head["writer_epoch"]});
    let fork = data(server.post(&format!("{path}/fork"), &fence)).await;
    assert_ne!(fork["thread_id"], id);
    stage.set("daemon shutdown");
    server.stop().await;
}
async fn assert_turn_history(client: &AppClient, id: &str, prompt: &str) {
    let window = client.display(id, None).await.unwrap();
    let users: Vec<Vec<_>> = window
        .runs
        .iter()
        .rev()
        .map(|segment| {
            segment
                .items
                .iter()
                .filter(|item| item["shape"]["role"] == "user")
                .map(|item| item["data"]["content"]["value"].as_str().unwrap())
                .collect()
        })
        .collect();
    assert_eq!(
        users,
        [vec![prompt, "change direction"], vec![], vec!["next turn"]]
    );
}
async fn replay(server: &Server, id: &str, frames: &[Value], second: &[Value]) {
    let mut b = server.ws("realtime/ws").await;
    send(&mut b,json!({"op":"subscribe","stream":"focus","channel":"focus-1","thread_id":id,"after":frames[0]["resume_cursor"]})).await;
    until(&mut b, "focus.reset").await;
    send(&mut b,json!({"op":"subscribe","stream":"focus","channel":"focus-1","thread_id":id,"after":second[0]["resume_cursor"]})).await;
    for frame in &second[1..] {
        assert_eq!(&until(&mut b, "focus.frame").await, frame);
    }
    let state = recv(&mut b).await;
    assert_eq!(state["op"], "focus.approval_state");
    assert_eq!(state["run_id"], second[0]["run_id"]);
    assert_eq!(state["status"], "completed");
    assert_eq!(
        until(&mut b, "focus.ready").await["resume_cursor"],
        second.last().unwrap()["resume_cursor"]
    );
}
mod accounts;
#[cfg(unix)]
mod acp;
impl Server {
    async fn summary(&self) -> Socket {
        let mut ws = self.ws("realtime/ws").await;
        send(
            &mut ws,
            json!({"op":"subscribe","stream":"summary","channel":"s"}),
        )
        .await;
        until(&mut ws, "summary.open").await;
        ws
    }
    async fn vault(&self, key: &str, secret: &str) {
        let put = self
            .client
            .put(self.url(&format!("auth/keys/{key}")))
            .bearer_auth(&self.file.api_key)
            .json(&json!({"api_key":secret}));
        assert_eq!(response(put).await.status(), 204);
    }
}
async fn invalidation(ws: &mut Socket, kind: &str) -> Value {
    loop {
        let msg = until(ws, "summary.invalidation").await;
        if msg["kind"] == kind {
            return msg["id"].clone();
        }
    }
}
#[tokio::test]
async fn cookie_upgrade_requires_origin_and_never_accepts_query_secrets() {
    use tokio_tungstenite::tungstenite::Error;
    let dir = tempfile::tempdir().unwrap();
    let server = Server::start(dir.path(), CredentialRegistry::open).await;
    let session = || {
        server
            .client
            .post(server.url("auth/session"))
            .header("Origin", &server.file.url)
            .json(&json!({"api_key":server.file.api_key}))
    };
    assert_eq!(session().send().await.unwrap().status(), 403);
    let res = response(session().header("x-owlagent-csrf", "1")).await;
    let cookie = res.headers()["set-cookie"]
        .to_str()
        .unwrap()
        .split(';')
        .next()
        .unwrap();
    let mut request = server
        .url("realtime/ws")
        .replacen("http:", "ws:", 1)
        .into_client_request()
        .unwrap();
    let reject = async |r, code: u16| {
        let Error::Http(response) = connect_async(r).await.unwrap_err() else {
            panic!("expected handshake rejection")
        };
        assert_eq!(response.status(), code);
    };
    reject(request.clone(), 401).await;
    request
        .headers_mut()
        .insert("Cookie", cookie.parse().unwrap());
    reject(request.clone(), 403).await;
    request
        .headers_mut()
        .insert("Origin", "https://other.invalid".parse().unwrap());
    reject(request.clone(), 403).await;
    request
        .headers_mut()
        .insert("Origin", server.file.url.parse().unwrap());
    for key in ["api_key", "token"] {
        let mut r = request.clone();
        *r.uri_mut() = format!("{}?{key}=unsafe", request.uri()).parse().unwrap();
        reject(r, 400).await;
    }
    let (mut ws, _) = connect_async(request).await.unwrap();
    send(
        &mut ws,
        json!({"op":"subscribe","stream":"summary","channel":"one","after":"old:1"}),
    )
    .await;
    until(&mut ws, "summary.reset").await;
    server.stop().await;
}
mod devices;
pub(crate) mod load;
mod mcp;
mod rebind;
mod subagents;

fn approval_fixture(
    dir: &Path,
) -> impl Fn(&Path) -> anyhow::Result<CredentialRegistry> + Clone + Send + 'static {
    fs::create_dir(dir.join("agents")).unwrap();
    fs::write(
        dir.join("agents/default.yaml"),
        "tool_permissions:\n  tool/native/note_write: ask\n",
    )
    .unwrap();
    let proposal = turn(
        PartKind::FunctionCall {
            name: "note_write".into(),
            provider_call_id: None,
        },
        PartValue::Arguments(json!({"key":"denied","value":"never"}).to_string()),
        FinishReason::ToolRequest,
    );
    let model = Arc::new(ScriptedModel::from_steps([proposal, done()]));
    move |root: &Path| {
        let registry = CredentialRegistry::open(root)?;
        *registry.fixture.lock().unwrap() = Some(model.clone());
        Ok(registry)
    }
}

#[tokio::test]
async fn restart_before_claim_reopens_the_slot_and_cancel_preserves_history() {
    let dir = tempfile::tempdir().unwrap();
    let open = approval_fixture(dir.path());
    let server = Server::start(dir.path(), open.clone()).await;
    let t = data(server.post("threads", &json!({}))).await;
    let id = t["thread_id"].as_str().unwrap();
    let mut ws = server.focus(id).await;
    let path = format!("threads/{id}/runs");
    let run = data(server.post(&path, &json!({"parts":["write"]}))).await;
    segment(&mut ws, "waiting_approval").await;
    server.stop().await;
    // Simulate the durable interval after successor admission but before SDK claim.
    {
        let db = rusqlite::Connection::open(dir.path().join("data/state.db")).unwrap();
        db.execute_batch("UPDATE runs SET ended_at='reserved'; UPDATE threads SET writer_epoch=writer_epoch+1;
            INSERT INTO runs(run_id,thread_id,instance_id,writer_epoch,composition_digest,predecessor_cut_id,status,started_at)
            SELECT 'lost',thread_id,instance_id,writer_epoch+1,composition_digest,latest_cut_id,'running','reserved' FROM runs;").unwrap();
    }
    let server = Server::start(dir.path(), open).await;
    let mut ws = server.focus(id).await;
    let cancel = format!("{path}/{}/cancel", run["run_id"].as_str().unwrap());
    assert_eq!(
        response(server.post(&cancel, &json!({}))).await.status(),
        202
    );
    segment(&mut ws, "cancelled").await;
    data(server.post(&path, &json!({"parts":["next"]}))).await;
    segment(&mut ws, "completed").await;
    assert_eq!(
        data(server.get(&format!("threads/{id}/work"))).await["notes"],
        json!({})
    );
    server.stop().await;
}

#[tokio::test]
async fn config_source_queries_round_trip_an_allowed_nested_path() {
    use reqwest::Method;

    let dir = tempfile::tempdir().unwrap();
    let server = Server::start(dir.path(), CredentialRegistry::open).await;
    let key = "bot/HEARTBEAT.md";
    let endpoint = "config/sources/file";
    let source = |method| {
        server
            .client
            .request(method, server.url(endpoint))
            .bearer_auth(&server.file.api_key)
            .query(&[("path", key)])
    };
    let original = data(source(Method::PUT).json(&json!({"content":"Review the Inbox."}))).await;
    assert_eq!(data(source(Method::GET)).await, original);
    assert!(
        data(server.get("config/sources"))
            .await
            .as_array()
            .unwrap()
            .contains(&json!(key))
    );
    assert_eq!(
        data(server.get(&format!("config/sources/{key}"))).await,
        original
    );
    assert_eq!(
        source(Method::PUT)
            .json(&json!({"content":"replace", "expected_source_digest":"stale"}))
            .send()
            .await
            .unwrap()
            .status(),
        409
    );
    for path in ["bot/../owlagent.yaml", "auth/keys.json", "bot/arbitrary.md"] {
        assert_eq!(
            server
                .get(endpoint)
                .query(&[("path", path)])
                .send()
                .await
                .unwrap()
                .status(),
            400
        );
    }
    server.stop().await;
}

#[tokio::test]
async fn sidebar_filters_and_config_placement_keep_independent_fences() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("project");
    std::fs::create_dir(&root).unwrap();
    std::fs::write(
        dir.path().join("owlagent.yaml"),
        json!({"projects":{"demo":{
            "name":"Project label", "roots":[root]
        }}})
        .to_string(),
    )
    .unwrap();
    let server = Server::start(dir.path(), CredentialRegistry::open).await;
    let root = root.canonicalize().unwrap();
    let thread = data(server.post("threads", &json!({}))).await;
    let id = thread["thread_id"].as_str().unwrap();
    let patch = |section, body: Value| {
        server
            .client
            .patch(server.url(&format!("threads/{id}/{section}")))
            .bearer_auth(&server.file.api_key)
            .json(&body)
    };
    let moved = data(patch(
        "config",
        json!({"expected_config_version":1,"project_id":"demo","workspace_roots":[root]}),
    ))
    .await;
    assert_eq!(moved["project_id"], "demo");
    let expected = crate::acp_scope::strip_windows_verbatim(root.to_str().unwrap());
    assert_eq!(moved["config"]["workspace_roots"], json!([expected]));
    assert_eq!(
        patch(
            "config",
            json!({"expected_config_version":1,"clear_project":true})
        )
        .send()
        .await
        .unwrap()
        .status(),
        409
    );
    let pinned = data(patch(
        "metadata",
        json!({"expected_metadata_version":1,"pinned":true}),
    ))
    .await;
    assert!(pinned["pinned_at"].is_string());
    assert_eq!(
        data(server.get("threads?project_id=demo&pinned=true&independent_only=true")).await[0]["thread_id"],
        id
    );
    assert_eq!(data(server.get("threads?pinned=false")).await, json!([]));
    assert_eq!(
        data(server.get("threads?coordinator_thread_id=other")).await,
        json!([])
    );
    let guest = sharing::Guest::new(&server, "project", "demo", "view").await;
    assert_eq!(
        data(guest.request(&server, reqwest::Method::GET, "access")).await["title"],
        "Project label"
    );
    let cleared = data(patch(
        "config",
        json!({"expected_config_version":2,"clear_project":true,"workspace_roots":[]}),
    ))
    .await;
    assert!(cleared["project_id"].is_null());
    assert!(
        !cleared["config"]
            .as_object()
            .unwrap()
            .contains_key("workspace_roots")
    );
    server.stop().await;
}

#[tokio::test]
async fn metadata_and_config_have_independent_fences_and_attachments_are_private() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::start(dir.path(), CredentialRegistry::open).await;
    let t = data(server.post("threads", &json!({}))).await;
    let path = format!("threads/{}", t["thread_id"].as_str().unwrap());
    let update = |kind: &str, body: Value| {
        server
            .client
            .patch(server.url(&format!("{path}/{kind}")))
            .bearer_auth(&server.file.api_key)
            .json(&body)
    };
    let meta = || {
        update(
            "metadata",
            json!({"expected_metadata_version":1,"title":"updated"}),
        )
    };
    let config = || {
        update(
            "config",
            json!({"expected_config_version":1,"agent_id":"default"}),
        )
    };
    let _ = tokio::join!(data(meta()), data(config()));
    for stale in [meta(), config()] {
        assert_eq!(stale.send().await.unwrap().status(), 409);
    }
    let upload = |body: Vec<u8>| {
        server
            .client
            .post(server.url(&format!("{path}/attachments")))
            .bearer_auth(&server.file.api_key)
            .body(body)
    };
    let att = data(upload(b"private payload".to_vec())).await;
    let name = format!(
        "{path}/attachments/{}",
        att["attachment_id"].as_str().unwrap()
    );
    assert_eq!(
        server
            .client
            .get(server.url(&name))
            .send()
            .await
            .unwrap()
            .status(),
        401
    );
    let download = response(server.get(&name)).await;
    assert_eq!(download.headers()["cache-control"], "no-store");
    assert_eq!(download.text().await.unwrap(), "private payload");
    assert_eq!(
        upload(vec![0; 10 * 1024 * 1024 + 1])
            .send()
            .await
            .unwrap()
            .status(),
        413
    );
    server.stop().await;
}

#[tokio::test]
async fn local_restart_rediscovers_the_endpoint_for_ws_and_http_clones() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::start(dir.path(), CredentialRegistry::open).await;
    let local = owlagent_client::Local {
        root: dir.path().join("data"),
        config: dir.path().join("owlagent.yaml"),
        executable: std::env::current_exe().unwrap(),
        key_file: None,
    };
    let client = local.attach(false).await.unwrap();
    let http = client.clone();
    let t = data(server.post("threads", &json!({}))).await;
    let id = t["thread_id"].as_str().unwrap();
    let mut ws = attach(&client, id).await;
    let mut reconnecting = ws.reconnecting();
    server.stop().await;
    timeout(LIMIT, reconnecting.wait_for(|busy| *busy))
        .await
        .unwrap()
        .unwrap();
    let next = Server::start(dir.path(), CredentialRegistry::open).await;
    timeout(LIMIT, async {
        loop {
            if let Frame::Ready { .. } = ws.recv().await.unwrap() {
                break;
            }
        }
    })
    .await
    .unwrap();
    assert!(!*reconnecting.borrow());
    assert_eq!(http.thread(id).await.unwrap().thread_id, id);
    assert!(http.webui_url().unwrap().starts_with(&next.file.url));
    ws.shutdown().await;
    next.stop().await;
}

#[tokio::test]
async fn selectors_resolve_default_and_per_agent_models() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    fs::create_dir(root.join("agents")).unwrap();
    fs::write(root.join("owlagent.yaml"), "defaults:\n  model: main\nmodels:\n  main: {route: openai/primary-model, display_name: primary-model}\n  other: {route: openai/secondary-model, display_name: secondary-model}\n").unwrap();
    fs::write(root.join("agents/alternate.yaml"), "model: other\n").unwrap();
    let server = Server::start(root, CredentialRegistry::open).await;
    let client = AppClient::remote(&server.file.url, server.file.api_key.clone())
        .await
        .unwrap();
    let selectors = client.selectors().await.unwrap();
    assert_eq!(selectors.default_model_id.as_deref(), Some("main"));
    assert_eq!(
        selectors
            .model_presets
            .iter()
            .map(|p| p.name.as_str())
            .collect::<Vec<_>>(),
        ["primary-model", "secondary-model"]
    );
    let alternate = selectors
        .agents
        .iter()
        .find(|a| a.id == "alternate")
        .unwrap();
    assert_eq!(alternate.default_model.as_deref(), Some("other"));
    let thread = data(server.post("threads", &json!({}))).await;
    assert_eq!(
        thread["config"]["environment_profile_id"],
        json!(selectors.default_environment_profile_id)
    );
    server.stop().await;
}

#[tokio::test]
async fn daemon_shutdown_closes_an_open_focus_socket() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::start(dir.path(), CredentialRegistry::open).await;
    let thread = data(server.post("threads", &json!({}))).await;
    let mut focus = server.focus(thread["thread_id"].as_str().unwrap()).await;
    // Do not close or drain the client until the daemon has stopped.
    server.stop().await;
    let message = timeout(LIMIT, focus.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(matches!(message, Message::Close(Some(frame)) if u16::from(frame.code) == 1012));
}

#[tokio::test]
async fn async_question_can_only_be_answered_by_its_thread_after_restart() {
    let dir = tempfile::tempdir().unwrap();
    let ask = turn(
        PartKind::FunctionCall {
            name: "ask_user_question_async".into(),
            provider_call_id: None,
        },
        PartValue::Arguments(
            json!({"question":"Choose a color", "options":["Blue", "Green"]}).to_string(),
        ),
        FinishReason::ToolRequest,
    );
    let provider = Arc::new(ScriptedModel::from_steps([ask, done()]));
    let server = Server::start(dir.path(), move |root| {
        let registry = CredentialRegistry::open(root)?;
        *registry.fixture.lock().unwrap() = Some(provider);
        Ok(registry)
    })
    .await;
    let thread = data(server.post("threads", &json!({}))).await;
    let owner = thread["thread_id"].as_str().unwrap();
    let other = data(server.post("threads", &json!({}))).await;
    let other = other["thread_id"].as_str().unwrap();
    let mut focus = server.focus(owner).await;
    let receipt = data(server.post(
        &format!("threads/{owner}/runs"),
        &json!({"parts":["Ask about the color"]}),
    ))
    .await;
    let run = receipt["run_id"].as_str().unwrap();
    segment(&mut focus, "completed").await;
    let listed = data(server.get(&format!("threads/{owner}/executions"))).await;
    let execution = listed[0]["execution"].as_str().unwrap().to_owned();
    drop(focus);
    server.stop().await;
    let server = Server::start(dir.path(), CredentialRegistry::open).await;
    let inspect = || {
        automation::tool(
            &server,
            "manage_run",
            json!({"action":"inspect","run_id":run}),
        )
    };
    let info = inspect().await;
    assert_eq!(info["run"]["human_input"], true);
    let question = &info["run"]["pending_questions"][0];
    assert_eq!(question["execution_id"], execution);
    assert_eq!(question["question"], "Choose a color");
    assert_eq!(question["options"], json!(["Blue", "Green"]));
    let path = |thread: &str| format!("threads/{thread}/executions/{execution}/respond");
    for (thread, choice) in [(other, "Blue"), (owner, "Red")] {
        let response = server
            .post(&path(thread), &json!({"choices":[choice]}))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), reqwest::StatusCode::CONFLICT);
    }
    let response = data(server.post(&path(owner), &json!({"choices":[" Blue "]}))).await;
    assert_eq!(response["status"], "succeeded");
    let answered = inspect().await;
    assert_eq!(answered["run"]["pending_questions"], json!([]));
    assert_eq!(answered["run"]["human_input"], false);
    let latest = data(server.get(&format!("threads/{owner}"))).await;
    let deleted = server
        .client
        .delete(server.url(&format!(
            "threads/{owner}?expected_metadata_version={}",
            latest["metadata_version"]
        )))
        .bearer_auth(&server.file.api_key)
        .send()
        .await
        .unwrap();
    assert_eq!(deleted.status(), reqwest::StatusCode::NO_CONTENT);
    server.stop().await;
}

mod coordination;

#[tokio::test]
async fn restart_recovers_a_waiting_cut_without_its_lost_prompt_owner() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::start(dir.path(), approval_fixture(dir.path())).await;
    let thread = data(server.post("threads", &json!({}))).await;
    let id = thread["thread_id"].as_str().unwrap();
    let mut ws = server.focus(id).await;
    data(server.post(
        &format!("threads/{id}/runs"),
        &json!({"parts":["Write a note"]}),
    ))
    .await;
    let (_, waiting) = segment(&mut ws, "waiting_approval").await;
    let run = waiting["run_id"].as_str().unwrap();
    drop(ws);
    server.stop().await;

    // Replay a crash between publication of the Waiting cut and settlement of its Run.
    let db = rusqlite::Connection::open(dir.path().join("data/state.db")).unwrap();
    let mut goal = crate::goal::start(Some("Write a note".into()), None).unwrap();
    goal.prompt_run_id = Some(run.into());
    db.execute("UPDATE runs SET status='running',ended_at=NULL,pending_approvals_json=NULL,goal_json=? WHERE run_id=?",
        rusqlite::params![serde_json::to_string(&goal).unwrap(), run]).unwrap();
    let server = Server::start(dir.path(), |root| {
        let registry = CredentialRegistry::open(root)?;
        *registry.fixture.lock().unwrap() = Some(Arc::new(ScriptedModel::from_steps([done()])));
        Ok(registry)
    })
    .await;
    let api = AppClient::remote(&server.file.url, server.file.api_key.clone())
        .await
        .unwrap();
    let (mut ws, snapshot) = server.focus_snapshot(id).await;
    let recovered = &snapshot["active_run"];
    assert_eq!(recovered["run_id"], run);
    assert_eq!(recovered["status"], "waiting_approval");
    let failure: Option<String> = db
        .query_row(
            "SELECT safe_failure_json FROM runs WHERE run_id=?",
            [run],
            |row| row.get(0),
        )
        .unwrap();
    assert!(failure.is_none());
    assert_eq!(recovered["goal"]["status"], "unverified_stop");
    assert!(recovered["goal"].get("prompt_run_id").is_none());
    let approvals = snapshot["pending_approvals"].as_array().unwrap();
    assert_eq!(approvals.len(), 1);
    assert_eq!(approvals[0]["override_allowed"], false);
    let edited = server.post(&format!("threads/{id}/runs/{run}/approvals"), &json!({
        "expected_cut_id":recovered["latest_cut_id"],
        "expected_approval_revision":recovered["approval_revision"],
        "entries":[{"request_id":approvals[0]["request_id"],"decision":"approve","edited_arguments":{"key":"edit","value":"not editable"}}]
    })).send().await.unwrap();
    assert_eq!(edited.status(), 422);
    let recovered = serde_json::from_value(recovered.clone()).unwrap();
    api.cancel(&recovered).await.unwrap();
    segment(&mut ws, "cancelled").await;
    assert!(api.active_runs().await.unwrap().is_empty());
    ws.close(None).await.unwrap();
    server.stop().await;
}

#[tokio::test]
async fn restart_repoints_async_execution_to_the_recovered_approval_segment() {
    let dir = tempfile::tempdir().unwrap();
    let open = approval_fixture(dir.path());
    let server = Server::start(dir.path(), open.clone()).await;
    let parent = data(server.post("threads", &json!({}))).await;
    let parent = parent["thread_id"].as_str().unwrap();
    let child = data(server.post("threads", &json!({}))).await;
    let child = child["thread_id"].as_str().unwrap();
    let mut ws = server.focus(child).await;
    data(server.post(
        &format!("threads/{child}/runs"),
        &json!({"parts":["Write a note"]}),
    ))
    .await;
    let (_, waiting) = segment(&mut ws, "waiting_approval").await;
    let run = waiting["run_id"].as_str().unwrap();
    drop(ws);
    server.stop().await;

    // The child publishes a deferred cut before the execution's receipt follows its new segment.
    let mut db = rusqlite::Connection::open(dir.path().join("data/state.db")).unwrap();
    let tx = db.transaction().unwrap();
    tx.execute("UPDATE threads SET role='ordinary',kind='async_child',parent_thread_id=?,auto_followup=0 WHERE thread_id=?",
        [parent, child]).unwrap();
    tx.execute("INSERT INTO runs(run_id,thread_id,instance_id,writer_epoch,composition_digest,status,started_at,ended_at)
        SELECT 'earlier-child-run',thread_id,instance_id,0,composition_digest,'completed',started_at,started_at FROM runs WHERE run_id=?",
        [run]).unwrap();
    tx.execute("INSERT INTO runs(run_id,thread_id,instance_id,writer_epoch,composition_digest,status,started_at,ended_at)
        VALUES('parent-run',?,'fixture',1,'fixture','completed','0','0')", [parent]).unwrap();
    tx.execute("INSERT INTO subagent_executions(execution_id,parent_thread_id,parent_lineage_id,parent_run_id,call_key_json,operation,
        operands_digest,generation,limits_json,child_thread_id,admitted_run_id,child_run_id,agent_id,created_at)
        SELECT 'execution',thread_id,lineage_id,'parent-run','{}','delegate','{}','fixture','{}',?,'earlier-child-run','earlier-child-run','default',created_at
        FROM threads WHERE thread_id=?", [child, parent]).unwrap();
    tx.execute("UPDATE runs SET parent_execution_id='execution',status='running',ended_at=NULL,pending_approvals_json=NULL WHERE run_id=?", [run]).unwrap();
    tx.commit().unwrap();
    let server = Server::start(dir.path(), open).await;
    let (_, snapshot) = server.focus_snapshot(child).await;
    assert_eq!(snapshot["active_run"]["run_id"], run);
    assert_eq!(snapshot["active_run"]["status"], "waiting_approval");
    let linked: String = db
        .query_row("SELECT child_run_id FROM subagent_executions", [], |row| {
            row.get(0)
        })
        .unwrap();
    assert_eq!(linked, run);
    drop(db);
    server.stop().await;
}

#[tokio::test]
async fn ordinary_role_does_not_grant_root_privileges_to_other_kinds() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::start(dir.path(), CredentialRegistry::open).await;
    let root = data(server.post("threads", &json!({}))).await;
    let db = rusqlite::Connection::open(dir.path().join("data/state.db")).unwrap();
    db.busy_timeout(Duration::from_secs(5)).unwrap();
    for (kind, id) in [
        ("async_child", "test_child"),
        ("bot", "thread_bot"),
        ("computer", "thread_computer"),
    ] {
        let parent = (kind == "async_child").then(|| root["thread_id"].as_str().unwrap());
        db.execute("INSERT INTO threads(thread_id,lineage_id,kind,role,parent_thread_id,auto_followup,
            created_at,updated_at,activity_at,touched_at) VALUES(?1,?1,?2,'ordinary',?3,0,'now','now','now','now')",
            rusqlite::params![id, kind, parent]).unwrap();
        db.execute("INSERT INTO thread_configs(thread_id,agent_id,environment_profile_id) VALUES(?,'default','default')", [id]).unwrap();
        let path = format!("threads/{id}");
        let response = server.get(&path).send().await.unwrap();
        for (request, route) in [
            (server.post(&format!("{path}/runs/run/steer"), &json!({"submission_id":"steer","input_id":"input","parts":["steer"],"mode":"queued"})), "steer"),
            (server.get(&format!("{path}/acp/options")), "acp/options"),
            (server.post(&format!("{path}/mailbox/drain"), &json!({})), "mailbox/drain"),
        ] {
            assert_eq!(request.send().await.unwrap().status(), reqwest::StatusCode::CONFLICT, "{kind}: {route}");
        }
        if kind != "async_child" {
            for (op, body) in [
                ("runs/run/cancel", json!({})),
                (
                    "runs/run/approvals",
                    json!({"expected_approval_revision":1,"decision":"approve"}),
                ),
                ("interactions/request/respond", json!({"action":"cancel"})),
            ] {
                assert_eq!(
                    server
                        .post(&format!("{path}/{op}"), &body)
                        .send()
                        .await
                        .unwrap()
                        .status(),
                    reqwest::StatusCode::NOT_FOUND,
                    "{kind}: {op}"
                );
            }
        }
        if matches!(kind, "async_child" | "bot") {
            let thread: Value = response.error_for_status().unwrap().json().await.unwrap();
            assert_eq!(thread["kind"], kind);
            assert_eq!(thread["role"], "ordinary");
        } else {
            assert_eq!(response.status(), reqwest::StatusCode::NOT_FOUND);
        }
        for op in ["fork", "clear-context"] {
            let rejected = server
                .post(
                    &format!("{path}/{op}"),
                    &json!({"expected_cut_id":null,"writer_epoch":0}),
                )
                .send()
                .await
                .unwrap();
            assert!(
                rejected.status().is_client_error(),
                "{kind} was allowed to {op}"
            );
        }
        let rejected = server
            .post(
                &format!("{path}/runs"),
                &json!({"parts":["Root-only prompt"]}),
            )
            .send()
            .await
            .unwrap();
        assert!(
            rejected.status().is_client_error(),
            "{kind} admitted a human prompt"
        );
    }
    let sidebar = data(server.get("threads?limit=100")).await;
    let items = sidebar.as_array().unwrap();
    assert_eq!(items.len(), 1);
    assert_eq!(items[0]["thread_id"], root["thread_id"]);
    server.stop().await;
}

#[tokio::test]
async fn a_trailing_native_delta_flushes_while_the_provider_is_still_open() {
    use owlagent::model::PartDelta;
    let dir = tempfile::tempdir().unwrap();
    let (mut paused, wait) = StepBarrier::pair();
    let model = Arc::new(ScriptedModel::from_steps([vec![
        Step::Emit(ProviderEvent::PartStart {
            id: 0,
            kind: PartKind::Text,
        }),
        Step::Emit(ProviderEvent::PartDelta {
            id: 0,
            delta: PartDelta::Text("trailing delta".into()),
        }),
        Step::Pause(wait),
        Step::Emit(ProviderEvent::PartEnd { id: 0, value: None }),
        Step::Emit(ProviderEvent::Finished {
            reason: FinishReason::Stop,
            safe_detail: None,
        }),
    ]]));
    let server = Server::start(dir.path(), move |root| {
        let registry = CredentialRegistry::open(root)?;
        *registry.fixture.lock().unwrap() = Some(model);
        Ok(registry)
    })
    .await;
    let thread = data(server.post("threads", &json!({}))).await;
    let id = thread["thread_id"].as_str().unwrap();
    let mut ws = server.focus(id).await;
    let run = data(server.post(
        &format!("threads/{id}/runs"),
        &json!({"parts":["Wait after one delta"]}),
    ))
    .await;
    paused.arrived().await.unwrap();
    let frame = loop {
        let event = recv(&mut ws).await;
        assert_ne!(event["op"], "focus.reset", "{event}");
        if event["event"]["delta"] == "trailing delta" {
            break event;
        }
    };
    let db = rusqlite::Connection::open(dir.path().join("data/state.db")).unwrap();
    let (watermark, status): (u64, String) = db.query_row("SELECT d.watermark,r.status FROM display_runs d JOIN runs r USING(run_id) WHERE run_id=?",
        [run["run_id"].as_str().unwrap()], |r| Ok((r.get(0)?, r.get(1)?))).unwrap();
    assert_eq!(frame["position"]["durable"], watermark);
    assert_eq!(status, "running");
    assert!(paused.release());
    loop {
        let event = recv(&mut ws).await;
        assert_ne!(event["op"], "focus.reset", "{event}");
        if event["status"] == "completed" {
            break;
        }
    }
    server.stop().await;
}

#[tokio::test]
async fn deleting_a_native_thread_closes_and_removes_its_object_catalog() {
    use owlagent::storage::object::ObjectStore;

    let dir = tempfile::tempdir().unwrap();
    fs::write(
        dir.path().join("owlagent.yaml"),
        "pricing: {auto_refresh: false}\ncapabilities: {media: {enabled: true}}\n",
    )
    .unwrap();
    let server = Server::start(dir.path(), |root| {
        let registry = CredentialRegistry::open(root)?;
        *registry.fixture.lock().unwrap() = Some(Arc::new(ScriptedModel::from_steps([done()])));
        Ok(registry)
    })
    .await;
    let thread = data(server.post("threads", &json!({}))).await;
    let id = thread["thread_id"].as_str().unwrap();
    let root = dir.path().join("data");
    let catalogs = crate::native_objects::ObjectCatalogs::default();
    let catalog = catalogs.get(&root, id).await.unwrap();
    let object = catalog
        .put(
            axum::body::Bytes::from_static(b"owned by the Thread"),
            "text/plain",
            None,
        )
        .await
        .unwrap();
    catalog.store(&object.reference).await.unwrap();
    let namespace = fs::read_dir(root.join("objects"))
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    catalog.close().await;
    drop(catalogs);
    let mut focus = server.focus(id).await;
    data(server.post(
        &format!("threads/{id}/runs"),
        &json!({"parts":["Complete a Native run"]}),
    ))
    .await;
    segment(&mut focus, "completed").await;
    assert!(namespace.is_dir());
    let latest = data(server.get(&format!("threads/{id}"))).await;
    // Settlement is published before the mailbox drain releases its Thread gate.
    // A conflict is a confirmed refusal of this version-fenced delete.
    let deleted = timeout(LIMIT, async {
        loop {
            let response = server
                .client
                .delete(server.url(&format!(
                    "threads/{id}?expected_metadata_version={}",
                    latest["metadata_version"]
                )))
                .bearer_auth(&server.file.api_key)
                .send()
                .await
                .unwrap();
            if response.status() != reqwest::StatusCode::CONFLICT {
                break response;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(deleted.status(), reqwest::StatusCode::NO_CONTENT);
    assert!(!namespace.exists());
    let db = rusqlite::Connection::open(root.join("state.db")).unwrap();
    let tombstones: usize = db
        .query_row(
            "SELECT count(*) FROM thread_cleanup WHERE thread_id=?",
            [id],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(tombstones, 0);
    server.stop().await;
}

#[tokio::test]
async fn native_steering_rejection_retires_the_unadmitted_offer() {
    let dir = tempfile::tempdir().unwrap();
    let (mut barrier, wait) = StepBarrier::pair();
    let mut steps = vec![Step::Pause(wait)];
    steps.extend(done());
    let model = Arc::new(ScriptedModel::from_steps([steps]));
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
        &json!({"parts":["Initial input"]}),
    ))
    .await;
    timeout(LIMIT, barrier.arrived()).await.unwrap().unwrap();
    let run = run["run_id"].as_str().unwrap();
    let path = format!("threads/{id}/runs/{run}");
    let offer = |submission_id| {
        json!({"submission_id":submission_id,"input_id":"same-input",
        "parts":["An input already admitted"],"mode":"queued"})
    };
    let accepted = data(server.post(&format!("{path}/steer"), &offer("accepted"))).await;
    assert_eq!(
        data(server.post(&format!("{path}/steer"), &offer("accepted"))).await,
        accepted
    );
    let rejected = server
        .post(&format!("{path}/steer"), &offer("duplicate"))
        .send()
        .await
        .unwrap();
    assert_eq!(rejected.status(), reqwest::StatusCode::CONFLICT);
    let db = rusqlite::Connection::open(dir.path().join("data/state.db")).unwrap();
    assert!(
        !db.prepare(
            "SELECT 1 FROM steering_submissions WHERE run_id=? AND submission_id='duplicate'"
        )
        .unwrap()
        .exists([run])
        .unwrap()
    );
    // Hold the exact state after a different request claims this submission.
    let pending = offer("in-flight");
    let typed = serde_json::from_value::<owlagent_protocol::Steer>(pending.clone()).unwrap();
    let digest = crate::checkpoint::hash(&serde_json::to_vec(&typed).unwrap());
    db.execute(
        "INSERT INTO steering_submissions(run_id, submission_id, request_digest) VALUES(?,'in-flight',?)",
        rusqlite::params![run, digest],
    ).unwrap();
    let retry = server
        .post(&format!("{path}/steer"), &pending)
        .send()
        .await
        .unwrap();
    assert_eq!(retry.status(), reqwest::StatusCode::CONFLICT);
    assert!(db.prepare("SELECT 1 FROM steering_submissions WHERE run_id=? AND submission_id='in-flight' AND state='pending'")
        .unwrap().exists([run]).unwrap());
    assert_eq!(
        response(server.post(&format!("{path}/cancel"), &json!({})))
            .await
            .status(),
        202
    );
    segment(&mut focus, "cancelled").await;
    drop(focus);
    drop(db);
    server.stop().await;
}

#[tokio::test]
async fn terminal_rollback_releases_the_live_slot_without_replaying_the_run() {
    let dir = tempfile::tempdir().unwrap();
    let (mut barrier, wait) = StepBarrier::pair();
    let mut steps = vec![Step::Pause(wait)];
    steps.extend(done());
    let model = Arc::new(ScriptedModel::from_steps([steps]));
    let server = Server::start(dir.path(), move |root| {
        let registry = CredentialRegistry::open(root)?;
        *registry.fixture.lock().unwrap() = Some(model);
        Ok(registry)
    })
    .await;
    let thread = data(server.post("threads", &json!({}))).await;
    let id = thread["thread_id"].as_str().unwrap();
    let db = rusqlite::Connection::open(dir.path().join("data/state.db")).unwrap();
    db.busy_timeout(Duration::from_secs(5)).unwrap();
    db.execute_batch(
        "CREATE TRIGGER rollback_terminal BEFORE UPDATE OF ended_at ON runs
        WHEN OLD.ended_at IS NULL AND NEW.ended_at IS NOT NULL AND NEW.status='completed'
        BEGIN SELECT RAISE(ROLLBACK, 'injected terminal rollback'); END;",
    )
    .unwrap();
    let mut focus = server.focus(id).await;
    let run = data(server.post(
        &format!("threads/{id}/runs"),
        &json!({"parts":["Produce output"]}),
    ))
    .await;
    timeout(LIMIT, barrier.arrived()).await.unwrap().unwrap();
    assert!(barrier.release());
    let (_, settled) = segment(&mut focus, "failed").await;
    assert_eq!(settled["run_id"], run["run_id"]);
    let (code, settled, count): (String, bool, u64) = db.query_row(
        "SELECT json_extract(safe_failure_json,'$.code'),ended_at IS NOT NULL,(SELECT count(*) FROM runs)
         FROM runs WHERE run_id=?", [run["run_id"].as_str().unwrap()], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?)),
    ).unwrap();
    assert_eq!(
        (code.as_str(), settled, count),
        ("terminal_settlement_failed", true, 1)
    );
    let api = AppClient::remote(&server.file.url, server.file.api_key.clone())
        .await
        .unwrap();
    assert!(api.active_runs().await.unwrap().is_empty());
    drop(focus);
    drop(db);
    server.stop().await;
}

#[tokio::test]
async fn a_second_settlement_rollback_keeps_the_durable_fence_but_allows_shutdown() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::start(dir.path(), |root| {
        let registry = CredentialRegistry::open(root)?;
        *registry.fixture.lock().unwrap() = Some(Arc::new(ScriptedModel::from_steps([done()])));
        Ok(registry)
    })
    .await;
    let thread = data(server.post("threads", &json!({}))).await;
    let id = thread["thread_id"].as_str().unwrap();
    let db = rusqlite::Connection::open(dir.path().join("data/state.db")).unwrap();
    db.busy_timeout(Duration::from_secs(5)).unwrap();
    db.execute_batch(
        "CREATE TRIGGER rollback_every_terminal BEFORE UPDATE OF ended_at ON runs
         WHEN NEW.ended_at IS NOT NULL BEGIN SELECT RAISE(ROLLBACK, 'terminal rollback'); END;",
    )
    .unwrap();
    let mut focus = server.focus(id).await;
    let run = data(server.post(&format!("threads/{id}/runs"), &json!({"parts":["Finish"]}))).await;
    loop {
        let frame = until(&mut focus, "summary.invalidation").await;
        if frame["kind"] == "recovery_blocked" && frame["id"] == id {
            break;
        }
    }
    let run = run["run_id"].as_str().unwrap();
    assert!(
        db.prepare("SELECT 1 FROM runs WHERE run_id=? AND ended_at IS NULL")
            .unwrap()
            .exists([run])
            .unwrap()
    );
    drop(focus);
    drop(db);
    server.stop().await;
}

#[tokio::test]
async fn rollback_preserves_the_durable_native_approval_slot() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::start(dir.path(), approval_fixture(dir.path())).await;
    let thread = data(server.post("threads", &json!({}))).await;
    let id = thread["thread_id"].as_str().unwrap();
    let db = rusqlite::Connection::open(dir.path().join("data/state.db")).unwrap();
    db.busy_timeout(Duration::from_secs(5)).unwrap();
    db.execute_batch(
        "CREATE TRIGGER rollback_waiting BEFORE UPDATE OF status ON runs
        WHEN NEW.status='waiting_approval' AND NEW.usage_summary_json IS NOT NULL
        BEGIN SELECT RAISE(ROLLBACK, 'injected waiting rollback'); END;",
    )
    .unwrap();
    let mut focus = server.focus(id).await;
    let path = format!("threads/{id}/runs");
    let run = data(server.post(&path, &json!({"parts":["Write a note"]}))).await;
    let (_, waiting) = segment(&mut focus, "waiting_approval").await;
    assert_eq!(waiting["run_id"], run["run_id"]);
    assert_eq!(waiting["approval_revision"], 1);
    assert_eq!(waiting["pending_approvals"].as_array().unwrap().len(), 1);
    let run = run["run_id"].as_str().unwrap();
    data(server.post(
        &format!("{path}/{run}/approvals"),
        &json!({"expected_cut_id":waiting["latest_cut_id"],
                "expected_approval_revision":waiting["approval_revision"],"decision":"approve"}),
    ))
    .await;
    segment(&mut focus, "completed").await;
    assert_eq!(
        data(server.get(&format!("threads/{id}/work"))).await["notes"]["denied"],
        "never"
    );
    server.stop().await;
}

#[tokio::test]
async fn clear_context_retires_selected_ready_handoff_then_thread_delete_cascades() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::start(dir.path(), CredentialRegistry::open).await;
    let saved = data(server.post("threads", &json!({}))).await;
    let id = saved["thread_id"].as_str().unwrap();
    let db = rusqlite::Connection::open(dir.path().join("data/state.db")).unwrap();
    db.busy_timeout(Duration::from_secs(5)).unwrap();
    let schedule = data(server.post(
        "schedules",
        &json!({"name":"Recoverable","prompt":"Check status",
        "target":{"mode":"thread","thread_id":id},"rule":{"kind":"interval","seconds":3600}}),
    ))
    .await;
    let sid = schedule["schedule_id"].as_str().unwrap();
    let occurrence = seed_scheduled_handoff(&db, id, sid);
    data(server.post(
        &format!("threads/{id}/clear-context"),
        &json!({"expected_cut_id":"cut","writer_epoch":0}),
    ))
    .await;
    let state: String = db
        .query_row(
            "SELECT state FROM restart_handoffs WHERE run_id='old-run'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(state, "consumed");
    let released = data(server.get(&format!("schedules/{sid}/occurrences/{occurrence}"))).await;
    assert_eq!(released["status"], "interrupted");
    assert_eq!(released["outcome"], "recovery_abandoned");
    response(
        server
            .client
            .delete(server.url(&format!("threads/{id}?expected_metadata_version=1")))
            .bearer_auth(&server.file.api_key),
    )
    .await;
    assert!(
        !db.prepare("SELECT 1 FROM restart_handoffs")
            .unwrap()
            .exists([])
            .unwrap()
    );
    drop(db);
    server.stop().await;
}

fn seed_scheduled_handoff(db: &rusqlite::Connection, id: &str, sid: &str) -> &'static str {
    let occurrence = "occ_00000000000000000000000000000001";
    db.execute("INSERT INTO runs(run_id,thread_id,instance_id,writer_epoch,composition_digest,status,started_at,ended_at,latest_cut_id,schedule_id,schedule_occurrence_id,schedule_name_snapshot,schedule_authority)
        VALUES('old-run',?1,'i',1,'d','failed','now','now','cut',?2,?3,'Recoverable','scheduled')", rusqlite::params![id,sid,occurrence]).unwrap();
    db.execute("INSERT INTO schedule_runs(occurrence_id,schedule_id,trigger,scheduled_at,status,thread_id,run_id,created_at)
        VALUES(?1,?2,'manual',1,'running',?3,'old-run',1)", rusqlite::params![occurrence,sid,id]).unwrap();
    db.execute(
        "UPDATE threads SET selected_cut_id='cut' WHERE thread_id=?",
        [id],
    )
    .unwrap();
    db.execute(
        "INSERT INTO restart_handoffs VALUES('old-run','i','ready','now')",
        [],
    )
    .unwrap();
    occurrence
}

#[tokio::test]
async fn clear_context_notifies_and_reaps_a_schedule_waiting_on_an_abandoned_handoff() {
    const SCHEDULE: &str = "sch_00000000000000000000000000000001";
    const PROBE: &str = "sch_00000000000000000000000000000002";
    let dir = tempfile::tempdir().unwrap();
    let (server, app) = Server::inspected(dir.path()).await;
    let thread = data(server.post("threads", &json!({}))).await;
    let id = thread["thread_id"].as_str().unwrap().to_owned();
    let key = id.clone();
    app.db.write(move |tx| {
        tx.execute("INSERT INTO schedules(schedule_id,name,prompt,target_mode,target_thread_id,rule_kind,rule_json,
            enabled,max_lateness_seconds,created_at,updated_at,delete_requested_at) VALUES
            (?1,'Recoverable','Check status','thread',?3,'interval',?4,0,600,1,1,1),
            (?2,'Probe','Check status','new_thread',NULL,'interval',?4,0,600,1,1,1)",
            rusqlite::params![SCHEDULE, PROBE, key, json!({"kind":"interval","seconds":3600}).to_string()])?;
        seed_scheduled_handoff(tx, &key, SCHEDULE);
        Ok(())
    }).await.unwrap();
    let exists = |schedule: &'static str| {
        let app = app.clone();
        async move {
            app.db
                .read(move |db| {
                    Ok(db
                        .prepare("SELECT 1 FROM schedules WHERE schedule_id=?")?
                        .exists([schedule])?)
                })
                .await
                .unwrap()
        }
    };
    let reaped = |schedule| async move {
        timeout(LIMIT, async move {
            while exists(schedule).await {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("scheduler should reap the pending delete");
    };
    // One initial maintenance pass removes the unblocked probe but cannot reap
    // the target. No remaining timers or other API operations wake the scheduler.
    crate::schedules::changed(&app, PROBE);
    reaped(PROBE).await;
    assert!(exists(SCHEDULE).await);
    let mut events = app.hub.notifications();
    data(server.post(
        &format!("threads/{id}/clear-context"),
        &json!({"expected_cut_id":"cut","writer_epoch":0}),
    ))
    .await;
    timeout(LIMIT, async {
        loop {
            let event = events.recv().await.unwrap();
            if event["kind"] == "schedule" && event["id"] == SCHEDULE {
                break;
            }
        }
    })
    .await
    .expect("clear context should invalidate the affected schedule");
    reaped(SCHEDULE).await;
    drop(app);
    server.stop().await;
}
