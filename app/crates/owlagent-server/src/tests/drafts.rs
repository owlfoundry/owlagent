use super::{LIMIT, Server, Socket, data, json, timeout, until};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use futures_util::{SinkExt, StreamExt};
use owlagent_protocol::{DraftCapture, draft};
use serde_json::Value;
use tokio_tungstenite::tungstenite::Message;
use yrs::{
    Doc, GetString, Map, OffsetKind, Options, ReadTxn, StateVector, Text, Transact, Update,
    sync::{Message as Sync, SyncMessage},
    updates::{decoder::Decode, encoder::Encode},
};

pub(super) struct Editor {
    pub(super) socket: Socket,
    pub(super) id: String,
    doc: Doc,
    sequence: u32,
}

impl Editor {
    pub(super) async fn open(server: &Server, scope: &str) -> Self {
        let mut socket = server.ws(&format!("ws/drafts/{scope}")).await;
        let hello = under_test_hello(&mut socket).await;
        let doc = Doc::with_options(Options {
            offset_kind: OffsetKind::Utf16,
            ..Options::default()
        });
        doc.get_or_insert_text("text");
        socket
            .send(message(1, SyncMessage::SyncStep1(StateVector::default())))
            .await
            .unwrap();
        loop {
            let raw = timeout(LIMIT, socket.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            if let Message::Binary(bytes) = raw {
                let (doc_kind, seq, bytes) = draft::unpack(&bytes).unwrap();
                if doc_kind == draft::CONTENT && seq == 1 {
                    let Sync::Sync(SyncMessage::SyncStep2(delta)) = Sync::decode_v1(bytes).unwrap()
                    else {
                        panic!("expected Step2")
                    };
                    doc.transact_mut()
                        .apply_update(Update::decode_v1(&delta).unwrap())
                        .unwrap();
                    break;
                }
            }
        }
        Self {
            socket,
            id: hello["draft_id"].as_str().unwrap().into(),
            doc,
            sequence: 1,
        }
    }
    pub(super) fn text(&self) -> String {
        self.doc
            .get_or_insert_text("text")
            .get_string(&self.doc.transact())
    }
    pub(super) async fn append(&mut self, text: &str) -> DraftCapture {
        let body = self.doc.get_or_insert_text("text");
        let update = {
            let mut txn = self.doc.transact_mut();
            let len = body.len(&txn);
            body.insert(&mut txn, len, text);
            txn.encode_update_v1()
        };
        self.commit(update).await;
        self.capture()
    }
    async fn commit(&mut self, update: Vec<u8>) {
        self.sequence += 1;
        self.socket
            .send(message(self.sequence, SyncMessage::Update(update)))
            .await
            .unwrap();
        let ack = control(&mut self.socket, "ack").await;
        assert_eq!(ack["seq"], self.sequence);
    }
    pub(super) async fn saturated_attachment(&mut self, attachment: &str) -> DraftCapture {
        let text = self.doc.get_or_insert_text("text");
        let map = self.doc.get_or_insert_map("attachments");
        let key = |n| format!("inline-00000000-0000-0000-0000-{n:012x}");
        let token = format!("{mark}{}{mark}", key(64), mark = draft::TOKEN_MARKER);
        let update = {
            let mut tx = self.doc.transact_mut();
            for n in 0..64 {
                if map.get(&tx, &key(n)).is_none() {
                    map.insert(&mut tx, key(n), "pending");
                }
            }
            map.insert(&mut tx, key(64), attachment);
            text.insert(&mut tx, 0, &token);
            tx.encode_update_v1()
        };
        self.commit(update).await;
        self.capture()
    }
    fn registry_len(&self) -> u32 {
        self.doc
            .get_or_insert_map("attachments")
            .len(&self.doc.transact())
    }
    pub(super) fn capture(&self) -> DraftCapture {
        DraftCapture {
            draft_id: self.id.clone(),
            update_base64: STANDARD.encode(
                self.doc
                    .transact()
                    .encode_state_as_update_v1(&StateVector::default()),
            ),
            options_update_base64: None,
        }
    }
}

pub(super) fn message(seq: u32, sync: SyncMessage) -> Message {
    Message::Binary(draft::pack(draft::CONTENT, seq, &Sync::Sync(sync).encode_v1()).into())
}

async fn under_test_hello(ws: &mut Socket) -> Value {
    let hello = until(ws, "hello").await;
    assert_eq!(hello["docs"], json!([0, 1]));
    assert!(hello.get("prediction").is_none());
    hello
}

async fn control(ws: &mut Socket, op: &str) -> Value {
    loop {
        let raw = timeout(LIMIT, ws.next()).await.unwrap().unwrap().unwrap();
        if let Message::Text(text) = raw {
            let value: Value = serde_json::from_str(&text).unwrap();
            if value["op"] == op {
                return value;
            }
            assert_ne!(value["op"], "reject", "{value}");
        }
    }
}

#[tokio::test]
async fn promotion_moves_one_incarnation_and_rejects_cleanup_ids() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::start(dir.path(), crate::credentials::CredentialRegistry::open).await;
    let mut editor = Editor::open(&server, "new:").await;
    let draft = editor.append("first 🦉").await;
    let first = "thread_11111111111111111111111111111111";
    let second = "thread_22222222222222222222222222222222";
    let cleanup = "thread_33333333333333333333333333333333";
    let create = |id| {
        server.post("threads", &json!({"thread_id":id,"consume_draft_scope":{"scope_key":"new:","draft_id":draft.draft_id}}))
    };
    let db = rusqlite::Connection::open(dir.path().join("data/state.db")).unwrap();
    db.execute("INSERT INTO thread_cleanup VALUES(?)", [cleanup])
        .unwrap();
    assert_eq!(create(cleanup).send().await.unwrap().status(), 409);
    drop(db);
    let (a, b) = tokio::join!(create(first).send(), create(second).send());
    let (a, b) = (a.unwrap(), b.unwrap());
    assert_eq!((a.status().as_u16() + b.status().as_u16()), 610);
    let id = if a.status() == 201 { first } else { second };
    assert_eq!(
        control(&mut editor.socket, "promoted").await["thread_id"],
        id
    );
    let promoted = Editor::open(&server, &format!("thread:{id}")).await;
    assert_eq!(promoted.id, draft.draft_id);
    assert_eq!(promoted.text(), "first 🦉");
    let replacement = Editor::open(&server, "new:").await;
    assert_ne!(replacement.id, draft.draft_id);
    assert_eq!(replacement.text(), "");
    assert_eq!(
        data(server.get("drafts")).await[0]["scope_key"],
        format!("thread:{id}")
    );
    assert_eq!(
        server
            .post("threads", &json!({"thread_id":id}))
            .send()
            .await
            .unwrap()
            .status(),
        409
    );
    drop((promoted, replacement, editor));
    server.stop().await;
}

async fn send_fixture(editor: &mut Editor, bytes: Vec<u8>, expect: &str) {
    editor.sequence += 1;
    editor
        .socket
        .send(message(editor.sequence, SyncMessage::Update(bytes)))
        .await
        .unwrap();
    loop {
        let raw = timeout(LIMIT, editor.socket.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        if let Message::Text(text) = raw {
            let frame: Value = serde_json::from_str(&text).unwrap();
            if frame["seq"] == editor.sequence {
                assert_eq!(frame["op"], expect, "{frame}");
                return;
            }
        }
    }
}

#[tokio::test]
async fn yjs_v13_wire_rejects_unintegrated_updates_and_persists_delete_sets() {
    // Generated with Yjs 13.6.31: Y.Text("text"), insert A🦉B, delete UTF-16 [1,3),
    // insert 🥚 at index 1, and insert ! at index 3. The last insert depends on the egg.
    let fixture: Value = serde_json::from_str(include_str!("fixtures/yjs-v13.json")).unwrap();
    let bytes = |name: &str| STANDARD.decode(fixture[name].as_str().unwrap()).unwrap();
    assert_eq!(
        Update::decode_v1(&bytes("deletion"))
            .unwrap()
            .state_vector(),
        StateVector::default()
    );
    let dir = tempfile::tempdir().unwrap();
    let server = Server::start(dir.path(), crate::credentials::CredentialRegistry::open).await;
    let mut editor = Editor::open(&server, "new:").await;
    send_fixture(&mut editor, bytes("initial"), "ack").await;
    assert_eq!(Editor::open(&server, "new:").await.text(), "A🦉B");
    send_fixture(&mut editor, bytes("late"), "reject").await;
    send_fixture(&mut editor, bytes("deletion"), "ack").await;
    assert_eq!(Editor::open(&server, "new:").await.text(), "AB");
    send_fixture(&mut editor, bytes("first"), "ack").await;
    send_fixture(&mut editor, bytes("late"), "ack").await;
    let room = editor.id.clone();
    drop(editor);
    server.stop().await;
    let server = Server::start(dir.path(), crate::credentials::CredentialRegistry::open).await;
    let reset = Editor::open(&server, "new:").await;
    assert_eq!(reset.id, room);
    assert_eq!(reset.text(), fixture["final"]);
    drop(reset);
    server.stop().await;
}

#[tokio::test]
async fn rolled_back_draft_update_never_reaches_an_attached_peer_or_summary() {
    let dir = tempfile::tempdir().unwrap();
    let (server, app) = Server::inspected(dir.path()).await;
    let mut a = Editor::open(&server, "new:").await;
    let mut b = Editor::open(&server, "new:").await;
    let mut summary = server.summary().await;
    let db = rusqlite::Connection::open(dir.path().join("data/state.db")).unwrap();
    db.execute_batch(
        "CREATE TRIGGER draft_rollback BEFORE UPDATE OF content_v1 ON composer_drafts
        BEGIN SELECT RAISE(ROLLBACK, 'injected rollback'); END;",
    )
    .unwrap();
    let fixture: Value = serde_json::from_str(include_str!("fixtures/yjs-v13.json")).unwrap();
    send_fixture(
        &mut a,
        STANDARD
            .decode(fixture["initial"].as_str().unwrap())
            .unwrap(),
        "reject",
    )
    .await;
    assert_eq!(super::data(server.get("drafts")).await, json!([]));
    // After the failed transaction and its reply, put ordered tail markers on both channels.
    super::send(
        &mut a.socket,
        json!({"op":"presence","editor":{"name":"test","color":"#0000FF","typing":true}}),
    )
    .await;
    match timeout(LIMIT, b.socket.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
    {
        Message::Text(text) => assert_eq!(
            serde_json::from_str::<Value>(&text).unwrap()["op"],
            "presence"
        ),
        other => panic!("rolled back update was published: {other:?}"),
    }
    app.hub.invalidate("test", "done");
    assert_eq!(
        until(&mut summary, "summary.invalidation").await["kind"],
        "test"
    );
    drop((a, b, summary, app));
    server.stop().await;
}

#[tokio::test]
async fn captured_send_clears_only_the_frozen_text_after_restart() {
    let dir = tempfile::tempdir().unwrap();
    let start = || {
        Server::start(dir.path(), |root| {
            let registry = crate::credentials::CredentialRegistry::open(root)?;
            *registry.fixture.lock().unwrap() =
                Some(std::sync::Arc::new(super::ScriptedModel::from_steps([
                    super::done(),
                ])));
            Ok(registry)
        })
    };
    let server = start().await;
    let thread = data(server.post("threads", &json!({}))).await;
    let id = thread["thread_id"].as_str().unwrap();
    let scope = format!("thread:{id}");
    let mut editor = Editor::open(&server, &scope).await;
    let capture = editor.append("🦉 captured").await;
    let mut another = Editor::open(&server, &scope).await;
    another.append(" · concurrent 🐣").await;
    drop((editor, another));
    server.stop().await;
    let server = start().await;
    let mut focus = server.focus(id).await;
    assert_eq!(
        server
            .post(
                &format!("threads/{id}/runs"),
                &json!({"parts":["🦉 captured"],"draft":capture})
            )
            .send()
            .await
            .unwrap()
            .status(),
        202
    );
    let current = Editor::open(&server, &scope).await;
    assert_eq!(current.id, capture.draft_id);
    assert_eq!(current.text(), " · concurrent 🐣");
    super::segment(&mut focus, "completed").await;
    drop((current, focus));
    server.stop().await;
}

#[tokio::test]
async fn saturated_attachment_registry_survives_send_steer_and_checkpoint_recovery() {
    let dir = tempfile::tempdir().unwrap();
    let (server, _, mut barrier) = super::steerable_server(dir.path()).await;
    let thread = data(server.post("threads", &json!({}))).await;
    let id = thread["thread_id"].as_str().unwrap();
    let scope = format!("thread:{id}");
    let upload = data(
        server
            .post(
                &format!("threads/{id}/attachments?filename=report.txt&media_type=text%2Fplain"),
                &json!(null),
            )
            .body("fixture attachment"),
    )
    .await;
    let parts = vec![json!({"attachment_id": upload["attachment_id"]})];
    let att = upload["attachment_id"].as_str().unwrap();
    let mut focus = server.focus(id).await;
    let mut editor = Editor::open(&server, &scope).await;
    let send = editor.saturated_attachment(att).await;
    let run = data(server.post(
        &format!("threads/{id}/runs"),
        &json!({"parts":parts,"draft":send}),
    ))
    .await;
    timeout(LIMIT, barrier.arrived()).await.unwrap().unwrap();
    let mut editor = Editor::open(&server, &scope).await;
    assert_eq!(editor.text(), "");
    assert_eq!(editor.registry_len(), 64);
    let steering_upload = data(
        server
            .post(
                &format!("threads/{id}/attachments?filename=steering.txt&media_type=text%2Fplain"),
                &json!(null),
            )
            .body("steering attachment"),
    )
    .await;
    let steering_id = steering_upload["attachment_id"].as_str().unwrap();
    let parts = vec![json!({"attachment_id": steering_id})];
    let steer = editor.saturated_attachment(steering_id).await;
    let saved = STANDARD.decode(&steer.update_base64).unwrap();
    let frozen = crate::drafts::capture(steer.clone(), &parts, None, false).unwrap();
    let (draft_id, clear) = crate::drafts::steering_delta(&frozen);
    let rid = run["run_id"].as_str().unwrap();
    let run_path = format!("threads/{id}/runs/{rid}");
    let receipt = data(server.post(&format!("{run_path}/steer"), &json!({
        "mode":"best_effort_preempt","submission_id":"saturated","input_id":"saturated","parts":parts,"draft":steer
    }))).await;
    assert_eq!(receipt["submission_id"], "saturated");
    assert!(receipt["position"].is_number());
    super::segment(&mut focus, "waiting_approval").await;
    let current = Editor::open(&server, &scope).await;
    assert_eq!(current.text(), "");
    assert_eq!(current.registry_len(), 64);
    drop((current, editor, focus));
    server.stop().await;

    // Recreate the durable state from a crash after the checkpoint proved SDK
    // steering admission, but before the daemon committed the receipt and clear.
    {
        let db = rusqlite::Connection::open(dir.path().join("data/state.db")).unwrap();
        for attachment in [att, steering_id] {
            assert!(
                db.prepare("SELECT 1 FROM display_attachments WHERE run_id=? AND attachment_id=?")
                    .unwrap()
                    .exists(rusqlite::params![rid, attachment])
                    .unwrap()
            );
        }
        assert_eq!(db.execute("UPDATE steering_submissions SET state='pending', receipt_json=NULL,draft_id=?1,clear_v1=?2 WHERE run_id=?3 AND submission_id='saturated' AND state='accepted'",
            rusqlite::params![draft_id, clear, rid]).unwrap(), 1);
        assert_eq!(
            db.execute(
                "UPDATE composer_drafts SET content_v1=?1 WHERE scope_key=?2",
                rusqlite::params![saved, scope]
            )
            .unwrap(),
            1
        );
    }
    let recovered = Server::start(dir.path(), crate::credentials::CredentialRegistry::open).await;
    assert_eq!(
        data(recovered.get(&format!("{run_path}/steering/saturated"))).await,
        receipt
    );
    let editor = Editor::open(&recovered, &scope).await;
    assert_eq!(editor.text(), "");
    assert_eq!(editor.registry_len(), 64);
    drop(editor);
    recovered.stop().await;
}
