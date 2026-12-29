use super::{
    CredentialRegistry, Server, client, data, db, fs, json, response, side_answer, status,
};
use owlagent_protocol::MailboxMode;
use rusqlite::params;

// A local child speaks only the ACP messages exercised by this test. Permission
// is the barrier for a live main prompt; the test never polls or sleeps.
const PEER: &str = r#"
log=$1
session=
prompt=
inbox_call() { printf '{"jsonrpc":"2.0","id":"%s","method":"_mcp/tools/call","params":{"sessionId":"main-session","name":"post_to_inbox","arguments":{"kind":"result","title":"Fixture Inbox","message":"One durable result"}}}\n' "$1"; }
reply() { printf '{"jsonrpc":"2.0","id":%s,"result":{"stopReason":"end_turn"}}\n' "$1"; }
message() { printf '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"%s","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"%s"}}}}\n' "$session" "$1"; }
while IFS= read -r line; do
  id=${line#*'"id":'}; id=${id%%,*}
  case "$line" in
    *'"method":"initialize"'*)
      printf '{"jsonrpc":"2.0","id":%s,"result":{"protocolVersion":1,"agentCapabilities":{"sessionCapabilities":{"fork":{},"resume":{}},"mcpCapabilities":{"http":true}},"_meta":{"owlagent":{"toolsOverAcp":true}}}}\n' "$id" ;;
    *'"method":"session/new"'*'"mcpServers":[]'*)
      session=fresh-side; printf '%s\n' fresh >> "$log"
      printf '{"jsonrpc":"2.0","id":%s,"result":{"sessionId":"%s"}}\n' "$id" "$session" ;;
    *'"method":"session/new"'*)
      session=main-session; printf '%s\n' main >> "$log"
      printf '{"jsonrpc":"2.0","id":%s,"result":{"sessionId":"%s"}}\n' "$id" "$session" ;;
    *'"method":"session/resume"'*'"sessionId":"main-session"'*)
      session=main-session; printf '{"jsonrpc":"2.0","id":%s,"result":{}}\n' "$id" ;;
    *'"method":"session/fork"'*'"sessionId":"main-session"'*)
      case "$line" in *'"mcpServers":[]'*) ;; *) exit 11 ;; esac
      session=fork-side; printf '%s\n' fork >> "$log"
      printf '{"jsonrpc":"2.0","id":%s,"result":{"sessionId":"%s"}}\n' "$id" "$session" ;;
    *'"method":"session/prompt"'*'"sessionId":"fresh-side"'*)
      case "$line" in *'fixture main history'*) ;; *) exit 12 ;; esac
      message fresh-answer; reply "$id" ;;
    *'"method":"session/prompt"'*'"sessionId":"fork-side"'*)
      case "$line" in *'fixture main history'*) exit 13 ;; esac
      message fork-answer; reply "$id" ;;
    *'"method":"session/prompt"'*'hold-main'*)
      prompt=$id
      printf '%s\n' '{"jsonrpc":"2.0","id":"gate","method":"session/request_permission","params":{"sessionId":"main-session","toolCall":{"toolCallId":"fixture-gate","title":"Hold main"},"options":[{"optionId":"permit","name":"Allow once","kind":"allow_once"}]}}' ;;
    *'"method":"session/prompt"'*'queued fixture task'*)
      printf '%s\n' mailbox >> "$log"; message '[FINISH_SILENTLY]'; reply "$id" ;;
    *'"method":"session/prompt"'*) prompt=$id; inbox_call first ;;
    *'"id":"first"'*'Fixture Inbox'*) inbox_call replay ;;
    *'"id":"replay"'*'Fixture Inbox'*) message 'fixture main history'; reply "$prompt" ;;
    *'"id":"gate"'*'"optionId":"permit"'*) reply "$prompt" ;;
    *) printf '%s\n' "$line" >> "$log"; exit 14 ;;
  esac
done
"#;

#[tokio::test]
async fn acp_side_forks_idle_and_falls_back_while_mailbox_waits_for_settlement() {
    let dir = tempfile::tempdir().unwrap();
    let script = dir.path().join("peer.sh");
    let log = dir.path().join("peer.log");
    fs::write(&script, PEER).unwrap();
    fs::write(
        dir.path().join("owlagent.yaml"),
        serde_json::to_vec(&json!({
            "pricing":{"auto_refresh":false},
            "defaults":{"agent":"peer"},
            "capabilities":{"inbox":true},
            "agents":{"peer":{"runtime":"acp","command":"/bin/sh","args":[script,log]}},
        }))
        .unwrap(),
    )
    .unwrap();
    let server = Server::start(dir.path(), CredentialRegistry::open).await;
    let client = client(&server).await;
    let root = data(server.post("threads", &json!({}))).await;
    let id = root["thread_id"].as_str().unwrap();
    let route = format!("threads/{id}/runs");
    let mut focus = server.focus(id).await;
    response(server.post(&route, &json!({"parts":["initial"]}))).await;
    status(&mut focus, "completed").await;
    assert_eq!(client.inbox(None).await.unwrap().unread_count, 1);
    let store = db(dir.path());
    let version = || {
        store
            .query_row("PRAGMA data_version", [], |r| r.get::<_, i64>(0))
            .unwrap()
    };
    let before = version();
    assert_eq!(side_answer(&client, id).await, "fork-answer");
    client.delete_side(id).await.unwrap();
    assert_eq!(version(), before);
    response(server.post(&route, &json!({"parts":["hold-main"]}))).await;
    let busy = status(&mut focus, "waiting_approval").await;
    let before = version();
    assert_eq!(side_answer(&client, id).await, "fresh-answer");
    assert_eq!(version(), before);
    store.execute("INSERT INTO thread_mailbox(message_id,to_thread_id,kind,body,created_at) VALUES('queued',?,'task','queued fixture task','now')", [id]).unwrap();
    assert!(matches!(
        client.drain_mailbox(id).await.unwrap().mode,
        MailboxMode::Queued
    ));
    assert_eq!(client.thread(id).await.unwrap().pending_mailbox_count, 1);
    response(server.post(
        &format!("{route}/{busy}/approvals"),
        &json!({"expected_approval_revision":1,"decision":"approve"}),
    ))
    .await;
    assert_eq!(status(&mut focus, "completed").await, busy);
    let wake = status(&mut focus, "completed").await;
    assert_ne!(wake, busy);
    assert_eq!(client.thread(id).await.unwrap().pending_mailbox_count, 0);
    assert_eq!(
        store
            .query_row(
                "SELECT delivered_run_id FROM thread_mailbox WHERE message_id=?",
                params!["queued"],
                |r| r.get::<_, String>(0)
            )
            .unwrap(),
        wake
    );
    assert!(
        fs::read_to_string(&log)
            .unwrap()
            .contains("fork\nfresh\nmailbox\n")
    );
    assert!(
        !json!(client.display(id, None).await.unwrap().runs[0].active_tail)
            .to_string()
            .contains("FINISH_SILENTLY]")
    );
    drop(focus);
    drop(store);
    server.stop().await;
}
