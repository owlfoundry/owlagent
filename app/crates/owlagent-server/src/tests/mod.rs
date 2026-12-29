//! Exercise the real daemon with loopback transports and controlled provider turns.
use super::{Options, RuntimeFile, WorkerCommand, credentials::CredentialRegistry, serve_with};
use futures_util::{SinkExt, StreamExt};
use owlagent::model::{
    FinishReason, PartKind, PartValue, ProviderEvent,
    testing::{ScriptedModel, Step, StepBarrier},
};
use reqwest::{Client, RequestBuilder, Response};
use serde_json::{Value, json};
use std::{fs, path::Path, sync::Arc, time::Duration};
use tokio::{net::TcpStream, task::JoinHandle, time::timeout};
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream, connect_async,
    tungstenite::{Message, client::IntoClientRequest},
};

type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;
const LIMIT: Duration = Duration::from_secs(10);
struct Server {
    file: RuntimeFile,
    client: Client,
    task: JoinHandle<anyhow::Result<()>>,
}
impl Server {
    async fn start(
        dir: &Path,
        open: impl FnOnce(&Path) -> anyhow::Result<CredentialRegistry> + Send + 'static,
    ) -> Self {
        let (tx, rx) = tokio::sync::oneshot::channel();
        let root = dir.join("data");
        let task = tokio::spawn(serve_with(
            Options {
                config: dir.join("owlagent.yaml"),
                root: root.clone(),
                bind: "127.0.0.1:0".parse().unwrap(),
                child: true,
                key: Some("daemon-test-key".into()),
                skip_permissions: false,
                worker: WorkerCommand {
                    program: std::env::current_exe().unwrap(),
                    args: vec![],
                },
                ready: Some(tx),
            },
            open,
        ));
        timeout(LIMIT, rx).await.unwrap().unwrap();
        Self {
            file: serde_json::from_slice(&fs::read(root.join("runtime.json")).unwrap()).unwrap(),
            client: Client::builder().no_proxy().timeout(LIMIT).build().unwrap(),
            task,
        }
    }
    fn url(&self, path: &str) -> String {
        format!("{}/api/v1/{path}", self.file.url)
    }
    fn post(&self, path: &str, body: &Value) -> RequestBuilder {
        self.client
            .post(self.url(path))
            .bearer_auth(&self.file.api_key)
            .json(body)
    }
    fn get(&self, path: &str) -> RequestBuilder {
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
    async fn stop(self) {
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
        ws
    }
}
async fn response(req: RequestBuilder) -> Response {
    req.send().await.unwrap().error_for_status().unwrap()
}
async fn data(req: RequestBuilder) -> Value {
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
            !matches!(
                v["op"].as_str(),
                Some("focus.reset" | "summary.reset" | "draft.error")
            ),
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
            Some("focus.approval_state") => {
                assert_eq!(v["status"], status, "{v} {frames:?}");
                assert!(
                    frames
                        .first()
                        .is_some_and(|frame: &Value| frame["position"]["durable"] == 1)
                );
                return (frames, v);
            }
            Some("summary.invalidation" | "draft.changed") => (),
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

#[tokio::test]
async fn coattached_steering_and_approval_have_one_durable_effect() {
    let dir = tempfile::tempdir().unwrap();
    fs::create_dir(dir.path().join("agents")).unwrap();
    fs::write(
        dir.path().join("agents/default.yaml"),
        "tool_permissions:\n  tool/native/note_write: ask\n",
    )
    .unwrap();
    let (mut barrier, wait) = StepBarrier::pair();
    let tool = turn(
        PartKind::FunctionCall {
            name: "note_write".into(),
            provider_call_id: None,
        },
        PartValue::Arguments(json!({"key":"color","value":"clay"}).to_string()),
        FinishReason::ToolRequest,
    );
    let model = Arc::new(ScriptedModel::from_steps([
        vec![Step::Pause(wait)],
        tool,
        done(),
    ]));
    let provider = model.clone();
    let server = Server::start(dir.path(), move |root| {
        let registry = CredentialRegistry::open(root)?;
        *registry.fixture.lock().unwrap() = Some(provider);
        Ok(registry)
    })
    .await;
    let t = data(server.post("threads", &json!({}))).await;
    let id = t["thread_id"].as_str().unwrap();
    let path = format!("threads/{id}");
    let (mut a, mut b) = tokio::join!(server.focus(id), server.focus(id));
    let draft = json!({"op":"draft.update","scope_key":format!("thread:{id}"),"base_revision":0,"draft_text":"first","client_id":"A","attachment_ids":[]});
    send(&mut a, draft.clone()).await;
    assert_eq!(until(&mut b, "draft.changed").await["revision"], 1);
    send(&mut b, draft).await;
    assert_eq!(until(&mut b, "draft.error").await["status"], 409);
    let run = data(server.post(
        &format!("{path}/runs"),
        &json!({"parts":["first"],"consume_draft_revision":1}),
    ))
    .await;
    assert_eq!(data(server.get("drafts")).await, json!([]));
    assert_eq!(
        data(server.get(&format!("drafts/thread:{id}"))).await["revision"],
        2
    );
    let run_path = format!("{path}/runs/{}", run["run_id"].as_str().unwrap());
    timeout(LIMIT, barrier.arrived()).await.unwrap().unwrap();
    let steer = json!({"mode":"best_effort_preempt","submission_id":"s1","input_id":"i1","parts":["change direction"],"consume_draft_revision":2});
    let receipt = data(server.post(&format!("{run_path}/steer"), &steer)).await;
    let first = segment(&mut a, "waiting_approval").await;
    assert_eq!(first, segment(&mut b, "waiting_approval").await);
    assert!(!barrier.release());
    assert_eq!(
        receipt,
        data(server.post(&format!("{run_path}/steer"), &steer)).await
    );
    assert_eq!(
        data(server.get(&format!("drafts/thread:{id}"))).await["revision"],
        3
    );
    let (frames, slot) = first;
    assert_eq!(slot["pending_approvals"].as_array().unwrap().len(), 1);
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
    let second = segment(&mut a, "completed").await;
    assert_eq!(second, segment(&mut b, "completed").await);
    assert_ne!(second.1["run_id"], slot["run_id"]);
    assert_eq!(model.received().len(), 3);
    let work = data(server.get(&format!("{path}/work"))).await;
    assert!(work.to_string().contains("clay"), "{work}");
    send(&mut b,json!({"op":"subscribe","stream":"focus","channel":"focus","thread_id":id,"after":frames[0]["resume_cursor"]})).await;
    until(&mut b, "focus.reset").await;
    send(&mut b,json!({"op":"subscribe","stream":"focus","channel":"focus","thread_id":id,"after":second.0[0]["resume_cursor"]})).await;
    for frame in &second.0[1..] {
        assert_eq!(&until(&mut b, "focus.frame").await, frame);
    }
    assert_eq!(
        until(&mut b, "focus.ready").await["resume_cursor"],
        second.0.last().unwrap()["resume_cursor"]
    );
    let head = data(server.get(&path)).await;
    let fence =
        json!({"expected_cut_id":head["selected_cut_id"],"writer_epoch":head["writer_epoch"]});
    let fork = data(server.post(&format!("{path}/fork"), &fence)).await;
    assert_ne!(fork["thread_id"], id);
    server.stop().await;
}
mod accounts;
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

#[tokio::test]
async fn restart_before_claim_reopens_the_slot_and_cancel_preserves_history() {
    let dir = tempfile::tempdir().unwrap();
    fs::create_dir(dir.path().join("agents")).unwrap();
    fs::write(
        dir.path().join("agents/default.yaml"),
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
    let open = move |root: &Path| {
        let registry = CredentialRegistry::open(root)?;
        *registry.fixture.lock().unwrap() = Some(model.clone());
        Ok(registry)
    };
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
