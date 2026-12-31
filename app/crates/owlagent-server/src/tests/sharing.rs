use super::{LIMIT, Server, Socket, data, json, timeout, until};
use futures_util::{SinkExt, StreamExt};
use owlagent_protocol::draft;
use reqwest::{Method, RequestBuilder};
use serde_json::Value;
use tokio_tungstenite::{
    connect_async,
    tungstenite::{Message, client::IntoClientRequest},
};
use yrs::{
    Any, Doc, Map, OffsetKind, Options, Out, StateVector, Transact, Update,
    sync::{Message as Sync, SyncMessage},
    updates::{decoder::Decode, encoder::Encode},
};

pub(super) struct Guest {
    share: String,
    pub(super) cookie: String,
}

impl Guest {
    pub(super) async fn new(server: &Server, scope: &str, id: &str, permission: &str) -> Self {
        let issued = data(server.post(
            "shares",
            &json!({"scope":scope,"target_id":id,"permission":permission,"lifetime_hours":null}),
        ))
        .await;
        let share = issued["grant"]["share_id"].as_str().unwrap().to_owned();
        assert!(issued["grant"]["expires_at"].is_null());
        let key = issued["key"].as_str().unwrap();
        assert_eq!(key.len(), 43);
        let exchange = server
            .client
            .post(server.url(&format!("guest/{share}/session")))
            .header("Origin", &server.file.url)
            .header("X-OwlAgent-Csrf", "1");
        let rejected = exchange
            .try_clone()
            .unwrap()
            .json(&json!({"key":"a".repeat(43)}))
            .send()
            .await
            .unwrap();
        assert_eq!(rejected.status(), 401);
        let response = exchange.json(&json!({"key":key})).send().await.unwrap();
        assert_eq!(response.status(), 204);
        assert_eq!(response.headers()["cache-control"], "no-store");
        let cookie = response.headers()["set-cookie"].to_str().unwrap();
        assert!(
            cookie.contains("HttpOnly")
                && cookie.contains("SameSite=Strict")
                && cookie.contains(&format!("Path=/api/v1/guest/{share}"))
        );
        let list = data(server.get(&format!("shares?scope={scope}&target_id={id}"))).await;
        assert!(
            list.as_array()
                .unwrap()
                .iter()
                .any(|grant| grant["share_id"] == share)
        );
        assert!(!list.to_string().contains(key));
        Self {
            share,
            cookie: cookie.split(';').next().unwrap().into(),
        }
    }
    fn route(&self, path: &str) -> String {
        format!("guest/{}/{path}", self.share)
    }
    pub(super) fn request(&self, server: &Server, method: Method, path: &str) -> RequestBuilder {
        server
            .client
            .request(method, server.url(&self.route(path)))
            .header("Cookie", &self.cookie)
            .header("Origin", &server.file.url)
            .header("X-OwlAgent-Csrf", "1")
    }
    pub(super) async fn socket(
        &self,
        server: &Server,
        path: &str,
    ) -> Result<Socket, Box<tokio_tungstenite::tungstenite::Error>> {
        let mut request = server
            .url(&self.route(path))
            .replacen("http:", "ws:", 1)
            .into_client_request()
            .unwrap();
        request
            .headers_mut()
            .insert("Origin", server.file.url.parse().unwrap());
        request
            .headers_mut()
            .insert("Cookie", self.cookie.parse().unwrap());
        connect_async(request)
            .await
            .map(|(socket, _)| socket)
            .map_err(Box::new)
    }
    async fn permission(&self, server: &Server, permission: &str) {
        assert_eq!(
            server
                .client
                .patch(server.url(&format!("shares/{}", self.share)))
                .bearer_auth(&server.file.api_key)
                .json(&json!({"permission":permission}))
                .send()
                .await
                .unwrap()
                .status(),
            200
        );
    }
}

async fn control(socket: &mut Socket, expected: &str) -> Value {
    loop {
        if let Message::Text(text) = timeout(LIMIT, socket.next())
            .await
            .unwrap()
            .unwrap_or_else(|| panic!("socket closed before {expected}"))
            .unwrap()
        {
            let frame: Value = serde_json::from_str(&text).unwrap();
            if frame["op"] == expected {
                return frame;
            }
        }
    }
}

async fn closed(socket: &mut Socket) {
    timeout(LIMIT, async {
        loop {
            match socket.next().await {
                None | Some(Err(_) | Ok(Message::Close(_))) => break,
                Some(Ok(_)) => (),
            }
        }
    })
    .await
    .unwrap();
}

fn ws_denied(result: Result<Socket, Box<tokio_tungstenite::tungstenite::Error>>, expected: u16) {
    let Err(error) = result else {
        panic!("unexpected WebSocket admission");
    };
    let tokio_tungstenite::tungstenite::Error::Http(response) = *error else {
        panic!("{error:?}")
    };
    assert_eq!(response.status(), expected);
}

fn options_frame(seq: u32, message: SyncMessage) -> Message {
    Message::Binary(draft::pack(draft::OPTIONS, seq, &Sync::Sync(message).encode_v1()).into())
}

async fn owner_options(server: &Server, id: &str) -> (Socket, Doc) {
    let mut socket = server.ws(&format!("ws/drafts/thread:{id}")).await;
    let hello = until(&mut socket, "hello").await;
    assert_eq!(hello["docs"], json!([0, 1]));
    assert!(!hello.as_object().unwrap().contains_key("prediction"));
    socket
        .send(options_frame(
            1,
            SyncMessage::SyncStep1(StateVector::default()),
        ))
        .await
        .unwrap();
    loop {
        if let Message::Binary(bytes) = timeout(LIMIT, socket.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
            && let Some((draft::OPTIONS, 1, frame)) = draft::unpack(&bytes)
            && let Sync::Sync(SyncMessage::SyncStep2(update)) = Sync::decode_v1(frame).unwrap()
        {
            let doc = Doc::with_options(Options {
                offset_kind: OffsetKind::Utf16,
                ..Options::default()
            });
            doc.get_or_insert_map("options");
            doc.transact_mut()
                .apply_update(Update::decode_v1(&update).unwrap())
                .unwrap();
            return (socket, doc);
        }
    }
}

async fn seed_completed(app: &crate::http::Shared, id: &str, run: &str) {
    let (id, run) = (id.to_owned(), run.to_owned());
    app.db.write(move |tx| {
        tx.execute("UPDATE thread_configs SET agent_runtime='acp' WHERE thread_id=?", [&id])?;
        tx.execute("INSERT INTO runs(run_id,thread_id,instance_id,writer_epoch,composition_digest,status,started_at,ended_at)
            SELECT ?1,thread_id,'fixture',writer_epoch,'fixture','completed','2026-12-01','2026-12-01'
            FROM threads WHERE thread_id=?2", [&run, &id])?;
        tx.execute("UPDATE threads SET last_completed_run_id=? WHERE thread_id=?", [&run, &id])?;
        Ok(())
    }).await.unwrap();
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "one live session covers the permission and prediction lifecycle"
)]
async fn prompt_activation_prediction_is_host_only_and_downgrade_closes_editors() {
    let dir = tempfile::tempdir().unwrap();
    let (server, app) = Server::inspected(dir.path()).await;
    let thread = data(server.post("threads", &json!({}))).await;
    let id = thread["thread_id"].as_str().unwrap();
    let run = "run_11111111111111111111111111111111";
    seed_completed(&app, id, run).await;
    let publish = |head: Option<String>, text: &str| {
        crate::drafts::publish_prediction(&app, id.into(), run.into(), head, text.into())
    };
    assert!(publish(None, "private before grant").await.unwrap());
    let path = format!("ws/drafts/{id}");
    let view = Guest::new(&server, "thread", id, "view").await;
    ws_denied(view.socket(&server, &path).await, 403);
    let access = view.route("access");
    assert_eq!(server.get(&access).send().await.unwrap().status(), 401);
    assert_eq!(
        server
            .client
            .get(server.url("threads"))
            .header("Cookie", &view.cookie)
            .send()
            .await
            .unwrap()
            .status(),
        401
    );
    let (mut owner, doc) = owner_options(&server, id).await;
    let map = doc.get_or_insert_map("options");
    assert!(map.get(&doc.transact(), "prediction").is_some());
    let malicious_delete = {
        let mut tx = doc.transact_mut();
        map.remove(&mut tx, "prediction");
        tx.encode_update_v1()
    };
    owner
        .send(options_frame(2, SyncMessage::Update(malicious_delete)))
        .await
        .unwrap();
    assert_eq!(control(&mut owner, "reject").await["code"], "forbidden");
    let prompt = Guest::new(&server, "thread", id, "prompt").await;
    let mut editable = prompt.socket(&server, &path).await.unwrap();
    let hello = until(&mut editable, "hello").await;
    assert_eq!(hello["docs"], json!([0]));
    assert_eq!(hello.get("prediction"), Some(&Value::Null));
    for empty in [true, false] {
        let update = if empty {
            vec![0, 0]
        } else {
            malicious_options_update()
        };
        editable
            .send(options_frame(3, SyncMessage::Update(update)))
            .await
            .unwrap();
        assert_eq!(control(&mut editable, "reject").await["code"], "forbidden");
    }
    assert!(publish(None, "share-safe only").await.unwrap());
    assert!(
        !publish(Some("stale head".into()), "stale private")
            .await
            .unwrap()
    );
    let notice = control(&mut editable, "prediction.changed").await;
    assert_eq!(
        notice["prediction"],
        json!({"continuation_id":run,"text":"share-safe only"})
    );
    let mut reopened = prompt.socket(&server, &path).await.unwrap();
    assert_eq!(
        until(&mut reopened, "hello").await["prediction"],
        notice["prediction"]
    );
    let (_, options) = owner_options(&server, id).await;
    assert!(matches!(
        options
            .get_or_insert_map("options")
            .get(&options.transact(), "prediction"),
        Some(Out::Any(Any::Map(_)))
    ));
    let unrelated = data(server.post("threads", &json!({}))).await;
    let unrelated = Guest::new(
        &server,
        "thread",
        unrelated["thread_id"].as_str().unwrap(),
        "view",
    )
    .await;
    unrelated.permission(&server, "prompt").await;
    assert!(publish(None, "guest stayed connected").await.unwrap());
    assert_eq!(
        control(&mut editable, "prediction.changed").await["prediction"]["text"],
        "guest stayed connected"
    );
    view.permission(&server, "prompt").await;
    // Existing Prompt editors get the committed clear even as another grant changes.
    assert_eq!(
        control(&mut editable, "prediction.changed")
            .await
            .get("prediction"),
        Some(&Value::Null)
    );
    let mut activated = view.socket(&server, &path).await.unwrap();
    let mut after_upgrade = prompt.socket(&server, &path).await.unwrap();
    assert_eq!(
        until(&mut activated, "hello").await.get("prediction"),
        Some(&Value::Null)
    );
    assert_eq!(
        until(&mut after_upgrade, "hello").await.get("prediction"),
        Some(&Value::Null)
    );
    prompt.permission(&server, "view").await;
    closed(&mut editable).await;
    closed(&mut reopened).await;
    closed(&mut after_upgrade).await;
    ws_denied(prompt.socket(&server, &path).await, 403);
    let mut display = prompt
        .socket(&server, &format!("ws/threads/{id}"))
        .await
        .unwrap();
    assert!(
        !until(&mut display, "guest.snapshot")
            .await
            .to_string()
            .contains("prediction")
    );
    assert_eq!(
        server
            .client
            .delete(server.url(&format!("shares/{}", prompt.share)))
            .bearer_auth(&server.file.api_key)
            .send()
            .await
            .unwrap()
            .status(),
        204
    );
    closed(&mut display).await;
    assert_eq!(
        prompt
            .request(&server, Method::GET, "access")
            .send()
            .await
            .unwrap()
            .status(),
        404
    );
    drop((owner, activated));
    drop(app);
    server.stop().await;
}

#[tokio::test]
async fn project_move_clears_private_prediction_and_revokes_live_guest_draft() {
    use super::{CredentialRegistry, ScriptedModel, done, segment};
    use std::sync::Arc;

    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("owlagent.yaml"),
        json!({
            "auto_chat_title":false,"projects":{"shared":{"roots":[dir.path()]}}
        })
        .to_string(),
    )
    .unwrap();
    let (server, app) = Server::inspected_with(dir.path(), |root| {
        let registry = CredentialRegistry::open(root)?;
        *registry.fixture.lock().unwrap() = Some(Arc::new(ScriptedModel::from_steps([done()])));
        Ok(registry)
    })
    .await;
    let thread = data(server.post("threads", &json!({}))).await;
    let id = thread["thread_id"].as_str().unwrap();
    let mut focus = server.focus(id).await;
    let run = data(server.post(
        &format!("threads/{id}/runs"),
        &json!({"parts":["Private request"]}),
    ))
    .await;
    segment(&mut focus, "completed").await;
    let thread = data(server.get(&format!("threads/{id}"))).await;
    let head = thread["selected_cut_id"].as_str().unwrap().to_owned();
    assert!(
        crate::drafts::publish_prediction(
            &app,
            id.into(),
            run["run_id"].as_str().unwrap().into(),
            Some(head),
            "private prediction".into()
        )
        .await
        .unwrap()
    );
    let guest = Guest::new(&server, "project", "shared", "prompt").await;
    let path = format!("ws/drafts/{id}");
    ws_denied(guest.socket(&server, &path).await, 403);
    let update_config = |body: Value| {
        server
            .client
            .patch(server.url(&format!("threads/{id}/config")))
            .bearer_auth(&server.file.api_key)
            .json(&body)
    };
    let moved = data(update_config(
        json!({"project_id":"shared","expected_config_version":thread["config_version"]}),
    ))
    .await;
    let mut socket = guest.socket(&server, &path).await.unwrap();
    assert_eq!(until(&mut socket, "hello").await["prediction"], Value::Null);
    let authority = app.hub.guest_authority();
    data(update_config(
        json!({"clear_project":true,"expected_config_version":moved["config_version"]}),
    ))
    .await;
    assert!(authority.has_changed().unwrap());
    timeout(std::time::Duration::from_secs(2), closed(&mut socket))
        .await
        .unwrap();
    ws_denied(guest.socket(&server, &path).await, 403);
    drop((focus, app));
    server.stop().await;
}

fn malicious_options_update() -> Vec<u8> {
    let doc = Doc::with_options(Options {
        offset_kind: OffsetKind::Utf16,
        ..Options::default()
    });
    let map = doc.get_or_insert_map("options");
    let mut tx = doc.transact_mut();
    map.insert(&mut tx, "mode", "goal");
    tx.encode_update_v1()
}

#[tokio::test]
async fn worktree_draft_requires_git_and_resets_one_shot_mode_after_send() {
    use super::{CredentialRegistry, ScriptedModel, done, segment};
    use base64::{Engine as _, engine::general_purpose::STANDARD};
    use yrs::ReadTxn;

    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("source");
    std::fs::create_dir(&root).unwrap();
    let fixture = std::sync::Arc::new(ScriptedModel::from_steps([done()]));
    let model = fixture.clone();
    let server = Server::start(dir.path(), move |root| {
        let registry = CredentialRegistry::open(root)?;
        *registry.fixture.lock().unwrap() = Some(model);
        Ok(registry)
    })
    .await;
    let thread = data(server.post(
        "threads",
        &json!({"workspace":{"roots":[root],"environment_profile_id":"local"}}),
    ))
    .await;
    let id = thread["thread_id"].as_str().unwrap();
    let path = format!("threads/{id}");
    let links = || server.get(&format!("{path}/links"));
    assert_eq!(data(links()).await["worktree_mode_available"], false);
    let mut editor = super::drafts::Editor::open(&server, &format!("thread:{id}")).await;
    let mut capture = editor.append("Change this independently").await;
    let (mut options_ws, doc) = owner_options(&server, id).await;
    let map = doc.get_or_insert_map("options");
    let update = {
        let mut tx = doc.transact_mut();
        map.insert(&mut tx, "mode", "worktree");
        tx.encode_update_v1()
    };
    options_ws
        .send(options_frame(2, SyncMessage::Update(update)))
        .await
        .unwrap();
    assert_eq!(control(&mut options_ws, "ack").await["seq"], 2);
    capture.options_update_base64 = Some(
        STANDARD.encode(
            doc.transact()
                .encode_state_as_update_v1(&StateVector::default()),
        ),
    );
    let send = || {
        server.post(
            &format!("{path}/runs"),
            &json!({"parts":["Change this independently"],"mode":"worktree","draft":capture}),
        )
    };
    assert_eq!(send().send().await.unwrap().status(), 422);
    assert!(
        std::process::Command::new("git")
            .arg("init")
            .current_dir(&root)
            .output()
            .unwrap()
            .status
            .success()
    );
    assert_eq!(data(links()).await["worktree_mode_available"], true);
    let mut focus = server.focus(id).await;
    data(send()).await;
    segment(&mut focus, "completed").await;
    let (_, reset) = owner_options(&server, id).await;
    assert!(
        reset
            .get_or_insert_map("options")
            .get(&reset.transact(), "mode")
            .is_none()
    );
    let received = format!("{:?}", fixture.received()[0].0.instructions());
    assert!(
        received.contains("isolated linked Git worktree"),
        "{received}"
    );
    let display = data(server.get(&format!("{path}/display?view=conversation")))
        .await
        .to_string();
    assert!(display.contains("Change this independently"));
    assert!(!display.contains("isolated linked Git worktree"));
    drop((editor, options_ws, focus));
    server.stop().await;
}

const CANARY: &str = "fixture-private-canary-rZ7J";

fn display_fixture(
    id: &str,
    run: &str,
) -> owlagent::stream_protocol::display::PagedDisplaySnapshot {
    use owlagent::{
        harness::subagents::acp::{Observation, ObservedSession, StopReason},
        stream_protocol::{
            acp::AcpRunStream,
            display::{DisplayFold, DisplayIdentity, FrameCorrelation, FramePosition},
        },
    };
    let (mut acp, started) = AcpRunStream::start(
        id.into(),
        run.into(),
        CANARY.into(),
        "fixture".into(),
        1,
        None,
    );
    let mut fold = DisplayFold::new(DisplayIdentity {
        thread: owlagent::ThreadId::new(id),
        run: owlagent::RunId::new(run),
        producer_incarnation: "fixture".into(),
        audience: "owner".into(),
        processor_version: "1".into(),
        retention_version: "1".into(),
    });
    let mut pos = 0;
    let mut add = |value| {
        pos += 1;
        fold.apply(
            FramePosition::Durable(pos),
            serde_json::from_value(value).unwrap(),
            &FrameCorrelation::default(),
        )
        .unwrap();
    };
    add(serde_json::to_value(started).unwrap());
    for (message_id, text) in [("m1", "safe sealed message"), ("m2", "safe tail message")] {
        add(json!({"type":"TEXT_MESSAGE_START","messageId":message_id,"role":"assistant"}));
        add(json!({"type":"TEXT_MESSAGE_CONTENT","messageId":message_id,"delta":text}));
        add(json!({"type":"TEXT_MESSAGE_END","messageId":message_id}));
        let count = if message_id == "m1" { 63 } else { 1 };
        for _ in 0..count {
            add(
                json!({"type":"CUSTOM","name":"tool_execution.completion","value":{"result":CANARY,"nested":{"mount":CANARY},"acpSessionId":CANARY}}),
            );
        }
    }
    // The Native observer opens tools without a parent message; the fold omits large results.
    add(json!({"type":"TOOL_CALL_START","toolCallId":"file","toolCallName":"file_read"}));
    add(
        json!({"type":"TOOL_CALL_ARGS","toolCallId":"file","delta":json!({"path":CANARY}).to_string()}),
    );
    add(json!({"type":"TOOL_CALL_END","toolCallId":"file"}));
    add(
        json!({"type":"TOOL_CALL_RESULT","toolCallId":"file","messageId":"result-file","content":CANARY.repeat(10_000)}),
    );
    for (session_id, session, text) in [
        (CANARY, ObservedSession::Root, "safe root ACP answer"),
        (
            "peer-session",
            ObservedSession::Child {
                parent: CANARY.into(),
            },
            "excluded peer ACP answer",
        ),
    ] {
        let item = Observation {
            incarnation: "fixture".into(),
            prompt_request: 1,
            session_id: session_id.into(),
            session,
            update: json!({"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":text}}),
        };
        for frame in acp.observe(&item).unwrap() {
            add(serde_json::to_value(frame).unwrap());
        }
    }
    for frame in acp.finish(StopReason::EndTurn).unwrap() {
        add(serde_json::to_value(frame).unwrap());
    }
    fold.export_paged_snapshot()
}

async fn install_display(app: &crate::http::Shared, id: &str, run: &str) -> String {
    let cut = display_fixture(id, run);
    assert_eq!(cut.sealed_pages.len(), 1);
    let page = cut.sealed_pages[0].clone();
    let digest = page.digest_sha256.clone();
    let path = app
        .db
        .cas
        .lease(crate::cas::Kind::DisplayPage, digest.clone())
        .unwrap();
    crate::files::publish(&path.path(), &serde_json::to_vec(&page).unwrap()).unwrap();
    let (id, run) = (id.to_owned(), run.to_owned());
    let notify = id.clone();
    let hub = app.hub.clone();
    app.db.publish(move |tx| {
        let tail = serde_json::to_string(&cut.active_tail)?;
        tx.execute("INSERT INTO display_runs(run_id,thread_id,run_ordinal,producer_incarnation,watermark,sealed_page_count,active_tail_json,continuation_json,updated_at)
            VALUES(?1,?2,1,'fixture',?3,1,?4,'{}','2026-12-01')", rusqlite::params![run,id,cut.watermark,tail])?;
        tx.execute("INSERT INTO display_pages VALUES(?1,?2,?3,?4,?5)", rusqlite::params![run,page.page_index,page.first_ordinal,page.last_ordinal,page.digest_sha256])?;
        tx.execute("INSERT INTO display_journal VALUES(?1,1,?2,?3)", rusqlite::params![run,json!({"name":"tool_execution.completion","value":CANARY}).to_string(),json!({"value":CANARY}).to_string()])?;
        Ok(())
    }, move |()| hub.focus(&notify, json!({"op":"focus.frame","raw_event":CANARY}))).await.unwrap();
    digest
}

#[tokio::test]
async fn project_guest_does_not_receive_canaries_in_pages_tail_live_or_reconnect() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("owlagent.yaml"),
        serde_json::to_vec(&json!({"projects":{"fixture":{"roots":[dir.path()]}}})).unwrap(),
    )
    .unwrap();
    let (server, app) = Server::inspected(dir.path()).await;
    let guest = Guest::new(&server, "project", "fixture", "prompt").await;
    let request = || guest.request(&server, Method::POST, "threads");
    assert_eq!(
        request()
            .json(&json!({"workspace":{"roots":[CANARY]}}))
            .send()
            .await
            .unwrap()
            .status(),
        422
    );
    let root = data(request().json(&json!({"title":"Visible root"}))).await;
    assert_eq!(root["project_id"], "fixture");
    let id = root["thread_id"].as_str().unwrap();
    let run = "run_22222222222222222222222222222222";
    seed_completed(&app, id, run).await;
    let thread_ws = format!("ws/threads/{id}");
    let mut socket = guest.socket(&server, &thread_ws).await.unwrap();
    assert_eq!(
        until(&mut socket, "guest.snapshot").await["display"]["runs"],
        json!([])
    );
    let digest = install_display(&app, id, run).await;
    let check = |value: Value| {
        let body = value.to_string();
        assert!(
            body.contains("safe sealed message")
                && body.contains("safe tail message")
                && body.contains("safe root ACP answer")
                && body.contains(r#""tool":"file_read""#),
            "{value}"
        );
        for redacted in [
            CANARY,
            &digest,
            "continuation_json",
            "sealed_page_digests",
            "producer_incarnation",
            "workspace_roots",
            "tool_execution.completion",
            "excluded peer ACP answer",
            "session_id",
        ] {
            assert!(!body.contains(redacted), "leaked {redacted}");
        }
    };
    check(until(&mut socket, "guest.display").await);
    let window = format!("threads/{id}/display");
    let current = data(guest.request(&server, Method::GET, &window)).await;
    let revision = current["history_revision"].as_u64().unwrap();
    check(current);
    assert_eq!(
        guest
            .request(&server, Method::GET, &format!("{window}/pages/{digest}"))
            .send()
            .await
            .unwrap()
            .status(),
        404
    );
    let mut replay = guest
        .socket(
            &server,
            &format!("{thread_ws}?after=1&history_revision={revision}"),
        )
        .await
        .unwrap();
    check(until(&mut replay, "guest.replay").await);
    // A membership change shares the same post-commit invalidation as production Thread mutations.
    let moved = id.to_owned();
    let notify = moved.clone();
    let hub = app.hub.clone();
    app.db
        .publish(
            move |tx| {
                tx.execute(
                    "UPDATE thread_configs SET project_id=NULL WHERE thread_id=?",
                    [&moved],
                )?;
                Ok(())
            },
            move |()| hub.invalidate("thread", &notify),
        )
        .await
        .unwrap();
    closed(&mut socket).await;
    closed(&mut replay).await;
    ws_denied(guest.socket(&server, &thread_ws).await, 403);
    drop(app);
    server.stop().await;
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "verify one user message through owner and guest display and download"
)]
async fn attachment_only_message_projects_metadata_without_model_context() {
    use super::{CredentialRegistry, ScriptedModel, done, segment};
    use std::sync::Arc;

    let dir = tempfile::tempdir().unwrap();
    let mut profile = owlagent::model::testing::fixture_profile();
    profile.capabilities.media_bytes = owlagent::model::Support::Yes;
    profile.capabilities.image_mime = Some(["image/png".to_owned()].into());
    let fixture = Arc::new(ScriptedModel::from_steps([done()]).with_profile(profile));
    let model = fixture.clone();
    let server = Server::start(dir.path(), move |root| {
        let registry = CredentialRegistry::open(root)?;
        *registry.fixture.lock().unwrap() = Some(model);
        Ok(registry)
    })
    .await;
    let thread = data(server.post("threads", &json!({}))).await;
    let id = thread["thread_id"].as_str().unwrap();
    let guest = Guest::new(&server, "thread", id, "view").await;
    let path = format!("threads/{id}");
    let upload = |filename: &str, media_type: &str, bytes: Vec<u8>| {
        server
            .client
            .post(server.url(&format!("{path}/attachments")))
            .bearer_auth(&server.file.api_key)
            .query(&[("filename", filename), ("media_type", media_type)])
            .body(bytes)
    };
    let sheet = data(upload(
        "cells.xlsx",
        crate::native_documents::XLSX_MEDIA_TYPE,
        crate::native_documents::tests::sample_workbook(),
    ))
    .await;
    let png = data(upload(
        "pixel.png",
        "image/png",
        {
        use base64::{Engine as _, engine::general_purpose::STANDARD};
        STANDARD.decode("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAIAAACQd1PeAAAADElEQVR4nGNgYGAAAAAEAAH2FzhVAAAAAElFTkSuQmCC").unwrap()
    },
    ))
    .await;
    let svg = data(upload("not-a-raster.svg", "image/png", b"<svg/>".to_vec())).await;
    let mut focus = server.focus(id).await;
    let context = "context-supplied-by-the-mcp-app";
    data(server.post(
        &format!("{path}/runs"),
        &json!({"parts":[
        {"attachment_id":sheet["attachment_id"]}, {"attachment_id":png["attachment_id"]}
    ], "app_context":context}),
    ))
    .await;
    segment(&mut focus, "completed").await;
    let history = serde_json::to_string(&fixture.received()[0].0.history().messages).unwrap();
    assert!(
        history.contains("snow&ice") && history.contains(context),
        "{history}"
    );
    let view = data(server.get(&format!("{path}/display?view=conversation"))).await;
    let shared = data(guest.request(&server, Method::GET, &format!("{path}/display"))).await;
    for display in [&view, &shared] {
        let wire = display.to_string();
        assert!(
            wire.contains("cells.xlsx") && wire.contains("pixel.png"),
            "{wire}"
        );
        assert!(
            !wire.contains("snow&ice") && !wire.contains(context),
            "{wire}"
        );
    }
    let item = shared["runs"][0]["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["role"] == "user")
        .unwrap();
    assert_eq!(item["text"], "");
    let slots = item["attachments"].as_array().unwrap();
    assert_eq!(slots.len(), 2);
    for (slot, mut attachment) in slots.iter().zip([sheet, png.clone()]) {
        attachment["text_offset"] = json!(0);
        assert_eq!(*slot, attachment);
    }
    for (attachment, mime, disposition) in [
        (&png, "image/png", "inline"),
        (&svg, "application/octet-stream", "attachment"),
    ] {
        let route = format!(
            "{path}/attachments/{}",
            attachment["attachment_id"].as_str().unwrap()
        );
        for get in [
            server.get(&route),
            guest.request(&server, Method::GET, &route),
        ] {
            let result = super::response(get).await;
            assert_eq!(result.headers()["content-type"], mime);
            assert_eq!(result.headers()["content-disposition"], disposition);
            assert_eq!(result.headers()["x-content-type-options"], "nosniff");
        }
    }
    drop(focus);
    server.stop().await;
}

#[tokio::test]
async fn native_run_publishes_parentless_tool_identity_to_view_guest() {
    use super::{
        CredentialRegistry, FinishReason, PartKind, PartValue, ScriptedModel, done, segment, turn,
    };

    let dir = tempfile::tempdir().unwrap();
    let workspace = dir.path().join("workspace");
    std::fs::create_dir(&workspace).unwrap();
    std::fs::write(workspace.join(CANARY), CANARY).unwrap();
    let argument = json!({"path": CANARY}).to_string();
    let server = Server::start(dir.path(), move |root| {
        let registry = CredentialRegistry::open(root)?;
        let read = turn(
            PartKind::FunctionCall {
                name: "file_read".into(),
                provider_call_id: None,
            },
            PartValue::Arguments(argument),
            FinishReason::ToolRequest,
        );
        *registry.fixture.lock().unwrap() = Some(std::sync::Arc::new(ScriptedModel::from_steps([
            read,
            done(),
        ])));
        Ok(registry)
    })
    .await;
    let thread = data(server.post(
        "threads",
        &json!({"workspace":{"roots":[workspace],"environment_profile_id":"local"}}),
    ))
    .await;
    let id = thread["thread_id"].as_str().unwrap();
    let guest = Guest::new(&server, "thread", id, "view").await;
    let mut focus = server.focus(id).await;
    data(server.post(
        &format!("threads/{id}/runs"),
        &json!({"parts":["Read the fixture"]}),
    ))
    .await;
    segment(&mut focus, "completed").await;
    let display = data(guest.request(&server, Method::GET, &format!("threads/{id}/display"))).await;
    let tools: Vec<_> = display["runs"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|run| run["items"].as_array().unwrap())
        .filter(|item| item["kind"] == "tool")
        .collect();
    assert_eq!(tools.len(), 1, "{display}");
    assert_eq!(tools[0]["tool"], "file_read");
    assert_eq!(tools[0]["status"], "completed");
    assert!(!display.to_string().contains(CANARY));
    drop(focus);
    server.stop().await;
}

#[tokio::test]
async fn guest_credentials_cannot_access_owner_conversation_resources() {
    let dir = tempfile::tempdir().unwrap();
    let (server, app) = Server::inspected(dir.path()).await;
    drop(app);
    let thread = data(server.post("threads", &json!({}))).await;
    let guest = Guest::new(
        &server,
        "thread",
        thread["thread_id"].as_str().unwrap(),
        "prompt",
    )
    .await;
    for (method, path) in [
        (Method::GET, "usage"),
        (Method::GET, "auth/quotas"),
        (Method::POST, "auth/quotas/refresh"),
        (Method::GET, "auth/accounts/copilot/sources"),
        (Method::PUT, "auth/accounts/copilot/selection"),
        (Method::DELETE, "auth/accounts/copilot/selection"),
        (Method::POST, "auth/accounts/copilot/sign-out-shared-file"),
        (Method::POST, "subagents/import/preview"),
        (Method::POST, "subagents/import/apply"),
        (Method::GET, "content-plugins"),
        (Method::POST, "content-plugins/install"),
        (Method::DELETE, "content-plugins/fixture"),
    ] {
        let scoped = guest
            .request(&server, method.clone(), path)
            .send()
            .await
            .unwrap();
        assert_eq!(scoped.status(), 403, "guest/{path}");
        let owner = server.client.request(method, server.url(path));
        assert_eq!(
            owner.try_clone().unwrap().send().await.unwrap().status(),
            401,
            "anonymous {path}"
        );
        assert_eq!(
            owner
                .header("Cookie", &guest.cookie)
                .send()
                .await
                .unwrap()
                .status(),
            403,
            "guest on owner {path}"
        );
    }
    server.stop().await;
}
