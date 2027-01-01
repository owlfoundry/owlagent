use super::{CredentialRegistry, LIMIT, Server, data, recv, segment, until};
use owlagent_protocol::{AcpOptionValue, AcpOptionsUpdate};
use serde_json::json;
use std::fs;

// Real line-oriented stdio peer. It only implements the methods used by this
// test, and exits on any unexpected request, duplicate prompt, or wrong answer.
const PEER: &str = r#"
log=$1
mcp_entry=$2
prompt_id=
model=first
read_memory() {
  printf '%s\n' '{"jsonrpc":"2.0","id":"mem1","method":"_mcp/tools/call","params":{"sessionId":"durable-peer","name":"memory_file_read","arguments":{"mount":"global","path":"MEMORY.md"}}}'
}
usage() {
  printf '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"durable-peer","update":{"sessionUpdate":"usage_update","tokens":{"inputTokens":%s},"cost":{"amount":"%s","currency":"USD"}}}}\n' "$1" "$2"
}
options() {
  printf '[{"id":"peer-model","category":"model","name":"Model","type":"select","currentValue":"%s","options":[{"value":"first","name":"First"},{"value":"second","name":"Second"}]}]' "$model"
}
while IFS= read -r line; do
  id=${line#*'"id":'}
  id=${id%%,*}
  case "$line" in
    *'"method":"initialize"'*)
      printf '%s\n' initialize >> "$log"
      printf '{"jsonrpc":"2.0","id":%s,"result":{"protocolVersion":1,"agentCapabilities":{"sessionCapabilities":{"resume":{}},"mcpCapabilities":{"http":true}},"_meta":{"owlagent":{"toolsOverAcp":true}}}}\n' "$id"
      ;;
    *'"method":"session/new"'*)
      printf '%s\n' new >> "$log"
      printf '%s\n' "$line" > "$mcp_entry"
      printf '{"jsonrpc":"2.0","id":%s,"result":{"sessionId":"durable-peer","configOptions":%s}}\n' "$id" "$(options)"
      ;;
    *'"method":"session/resume"'*'"sessionId":"durable-peer"'*)
      printf '%s\n' resume >> "$log"
      printf '%s\n' "$line" > "$mcp_entry"
      printf '{"jsonrpc":"2.0","id":%s,"result":{"configOptions":%s}}\n' "$id" "$(options)"
      ;;
    *'"method":"session/set_config_option"'*'"configId":"peer-model"'*'"value":"second"'*)
      model=second
      printf '%s\n' changed >> "$log"
      printf '{"jsonrpc":"2.0","id":%s,"result":{"configOptions":%s}}\n' "$id" "$(options)"
      ;;
    *'"method":"session/prompt"'*'"text":"/compact"'*)
      printf '%s\n' compact >> "$log"
      while [ ! -f "$mcp_entry.compact-go" ]; do sleep 0.02; done
      usage 15 0.3
      usage 15 0.3
      printf '{"jsonrpc":"2.0","id":%s,"result":{"stopReason":"end_turn"}}\n' "$id"
      ;;
    *'"method":"session/prompt"'*'"sessionId":"durable-peer"'*)
      [ -z "$prompt_id" ] || exit 8
      printf '%s\n' prompt >> "$log"
      prompt_id=$id
      printf '%s\n' "$line" > "$mcp_entry.prompt"
      printf '%s\n' '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"durable-peer","update":{"sessionUpdate":"available_commands_update","availableCommands":[{"name":"compact","description":"Compact context"}]}}}'
      if [ "$model" = first ]; then usage 10 0.1; else usage 12 0.2; fi
      if [ "$(grep -c '^prompt$' "$log")" -eq 1 ]; then
        printf '%s\n' '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"durable-peer","update":{"sessionUpdate":"tool_call","toolCallId":"memory-anchor","title":"Save memory"}}}'
        printf '%s\n' '{"jsonrpc":"2.0","id":"memwrite","method":"_mcp/tools/call","params":{"sessionId":"durable-peer","name":"memory_file_create","arguments":{"mount":"global","path":"bridge.md","text":"Bridge revision"},"_meta":{"owlagent":{"toolCallId":"memory-anchor"}}}}'
      else
        read_memory
      fi
      ;;
    *'"id":"memwrite"'*'"result":'*) read_memory ;;
    *'"id":"memwrite"'*) printf '%s\n' "$line" >> "$log"; exit 9 ;;
    *'"id":"mem1"'*'bridge-fixture-note'*)
      printf '%s\n' host_tool >> "$log"
      turn=$(grep -c '^prompt$' "$log")
      while [ ! -f "$mcp_entry.go.$turn" ]; do sleep 0.02; done
      printf '%s\n' '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"durable-peer","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"Peer answer"}}}}'
      printf '%s\n' '{"jsonrpc":"2.0","id":"p1","method":"session/request_permission","params":{"sessionId":"durable-peer","toolCall":{"toolCallId":"peer-action","title":"Fixture permission"},"options":[{"optionId":"permit","name":"Allow always","kind":"allow_always"},{"optionId":"reject","name":"Reject once","kind":"reject_once"}]}}'
      ;;
    *'"id":"p1"'*'"optionId":"permit"'*)
      printf '%s\n' allowed >> "$log"
      printf '{"jsonrpc":"2.0","id":%s,"result":{"stopReason":"end_turn"}}\n' "$prompt_id"
      prompt_id=
      ;;
    *'"id":"mem1"'*) printf '%s\n' "$line" >> "$log"; exit 9 ;;
    *) printf '%s\n' unexpected >> "$log"; exit 9 ;;
  esac
done
"#;

async fn http_memory(server: &Server, offered: &std::path::Path, original_prompt: bool) {
    let offered: serde_json::Value = serde_json::from_slice(&fs::read(offered).unwrap()).unwrap();
    let carrier = &offered["params"]["mcpServers"][0];
    let call = async |body: serde_json::Value| -> serde_json::Value {
        server
            .client
            .post(carrier["url"].as_str().unwrap())
            .header(
                "Authorization",
                carrier["headers"][0]["value"].as_str().unwrap(),
            )
            .json(&body)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap()
    };
    let tools = call(json!({"jsonrpc":"2.0","id":"list","method":"tools/list"})).await;
    let names = tools["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|tool| tool["name"].as_str().unwrap())
        .collect::<Vec<_>>();
    for suffix in ["view", "grep", "create", "edit", "append", "move", "delete"] {
        assert!(
            names.contains(&format!("memory_file_{suffix}").as_str()),
            "{suffix}"
        );
    }
    let input = json!({"jsonrpc":"2.0","id":2,"method":"tools/call","params":{
        "name":"memory_file_create","arguments":{"mount":"global","path":"http.md","text":"HTTP memory"}
    }});
    let initial = call(input.clone()).await;
    if !original_prompt {
        assert_eq!(initial["error"]["code"], -32001, "{initial}");
        return;
    }
    assert!(
        initial["result"].is_object() && initial["result"]["isError"] != true,
        "{initial}"
    );
    assert_eq!(call(input).await, initial);
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "exercise both bridge carriers, approval and session reuse in one peer"
)]
async fn acp_uses_shared_display_and_approval_and_reopens_the_same_session() {
    use owlagent::storage::{
        memory::file::{
            DEFAULT_WRITE_BYTES, ExpectedFile, FileMemoryStore, FileMutation, MutationOrigin,
        },
        reference::LocalDirFileStore,
    };
    let dir = tempfile::tempdir().unwrap();
    let script = dir.path().join("peer.sh");
    let log = dir.path().join("peer.log");
    let mcp_entry = dir.path().join("mcp-entry.json");
    fs::write(&script, PEER).unwrap();
    crate::files::private_dir(&dir.path().join("data/memory/global")).unwrap();
    let memory = LocalDirFileStore::open(
        dir.path().join("data/memory/global"),
        "global",
        DEFAULT_WRITE_BYTES,
    )
    .await
    .unwrap();
    memory
        .mutate(
            MutationOrigin {
                conversation: "fixture",
                operation: "seed",
            },
            &std::collections::BTreeMap::new(),
            FileMutation::Write {
                path: "MEMORY.md".into(),
                expected: ExpectedFile::Absent,
                text: "bridge-fixture-note".into(),
            },
        )
        .await
        .unwrap();
    memory.close().await;
    fs::write(dir.path().join("owlagent.yaml"), serde_json::to_vec(&json!({
        "pricing":{"auto_refresh":false},
        "defaults":{"agent":"local-peer"},
        "agents":{"local-peer":{"runtime":"acp","preset":"custom","command":"/bin/sh","args":[script,log,mcp_entry]}},
    })).unwrap()).unwrap();
    let mut server = Server::start(dir.path(), CredentialRegistry::open).await;
    let thread = data(server.post("threads", &json!({}))).await;
    let id = thread["thread_id"].as_str().unwrap();
    let expected = thread["config_version"].as_u64().unwrap();
    let client = owlagent_client::Client::remote(&server.file.url, server.file.api_key.clone())
        .await
        .unwrap();
    assert_eq!(client.acp_presets().await.unwrap().len(), 9);
    let probe = client.probe_agent("local-peer").await.unwrap();
    assert!(probe.available);
    assert_eq!(probe.config_options[0]["id"], "peer-model");
    fs::write(&log, "").unwrap();
    let update = AcpOptionsUpdate {
        expected_config_version: expected,
        options: [("model".to_owned(), AcpOptionValue::Select("second".into()))].into(),
    };
    for run_number in 1_usize..=4 {
        if run_number == 3 {
            // A saved cursor with different (for example truncated) projection
            // evidence must not acknowledge a newly sampled full block.
            let db = rusqlite::Connection::open(dir.path().join("data/state.db")).unwrap();
            let edited = db.execute("UPDATE acp_sessions SET memory_state_json=json_set(memory_state_json,'$.global.projection','different-projection') WHERE thread_id=?", [id]).unwrap();
            assert_eq!(edited, 1);
        }
        if run_number >= 3 {
            server.stop().await;
            server = Server::start(dir.path(), CredentialRegistry::open).await;
        }
        if run_number == 2 {
            let original = client.acp_options(id).await.unwrap();
            assert_eq!(original.config_options[0]["currentValue"], "first");
            let updated = client.update_acp_options(id, &update).await.unwrap();
            assert_eq!(updated.config_version, expected + 1);
            assert_eq!(updated.config_options[0]["currentValue"], "second");
            assert!(client.update_acp_options(id, &update).await.is_err());
        }
        let mut focus = server.focus(id).await;
        let run = data(server.post(
            &format!("threads/{id}/runs"),
            &json!({"parts":["Fixture question"]}),
        ))
        .await;
        let rid = run["run_id"].as_str().unwrap();
        super::timeout(super::LIMIT, async {
            while fs::read_to_string(&log)
                .unwrap()
                .lines()
                .filter(|line| *line == "host_tool")
                .count()
                < run_number
            {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        if run_number <= 2 {
            http_memory(&server, &mcp_entry, run_number == 1).await;
        }
        fs::write(
            mcp_entry.with_extension(format!("json.go.{run_number}")),
            "continue",
        )
        .unwrap();
        let (frames, waiting) = segment(&mut focus, "waiting_approval").await;
        assert!(
            frames
                .iter()
                .any(|v| v.to_string().contains("Fixture question"))
        );
        let prompt = fs::read_to_string(mcp_entry.with_extension("json.prompt")).unwrap();
        if run_number == 1 {
            assert!(prompt.contains("<memory-context") && prompt.contains("bridge-fixture-note"));
        } else if run_number == 3 {
            assert!(
                prompt.contains("<memory-context"),
                "different evidence cannot prove full-projection delivery"
            );
        } else if run_number == 4 {
            assert!(
                !prompt.contains("<memory-context"),
                "unchanged, previously delivered memory was sent again"
            );
        }
        assert_eq!(waiting["run_id"], rid);
        assert!(waiting["latest_cut_id"].is_null());
        assert_eq!(waiting["approval_revision"], 1);
        assert_eq!(waiting["pending_approvals"][0]["kind"], "acp_permission");
        let busy = server
            .client
            .get(server.url(&format!("threads/{id}/acp/options")))
            .bearer_auth(&server.file.api_key)
            .send()
            .await
            .unwrap();
        assert_eq!(busy.status(), reqwest::StatusCode::CONFLICT);
        let offered: serde_json::Value =
            serde_json::from_slice(&fs::read(&mcp_entry).unwrap()).unwrap();
        let carrier = &offered["params"]["mcpServers"][0];
        let address = carrier["url"].as_str().unwrap();
        let bearer = carrier["headers"][0]["value"].as_str().unwrap();
        let call = json!({"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"memory_file_read","arguments":{"mount":"global","path":"MEMORY.md"}}});
        let http = || {
            server
                .client
                .post(address)
                .header("Authorization", bearer)
                .json(&call)
        };
        if run_number == 1 {
            let anonymous = server
                .client
                .post(address)
                .json(&call)
                .send()
                .await
                .unwrap();
            assert_eq!(anonymous.status(), reqwest::StatusCode::UNAUTHORIZED);
            let from_browser = http()
                .header("Origin", "http://example.invalid")
                .send()
                .await
                .unwrap();
            assert_eq!(from_browser.status(), reqwest::StatusCode::UNAUTHORIZED);
        }
        let permitted: serde_json::Value = http().send().await.unwrap().json().await.unwrap();
        assert!(
            permitted["result"]
                .to_string()
                .contains("bridge-fixture-note")
        );
        let endpoint = format!("threads/{id}/runs/{rid}/approvals");
        let rejected = server
            .post(
                &endpoint,
                &json!({"expected_approval_revision":0,"decision":"approve"}),
            )
            .send()
            .await
            .unwrap();
        assert_eq!(rejected.status(), reqwest::StatusCode::CONFLICT);
        let restored = data(server.post(
            &endpoint,
            &json!({"expected_approval_revision":1,"decision":"approve"}),
        ))
        .await;
        assert_eq!(restored["run_id"], rid);
        loop {
            let event = recv(&mut focus).await;
            assert_ne!(event["op"], "focus.reset", "{event}");
            if event["status"] == "completed" {
                break;
            }
        }
        let revoked: serde_json::Value = http().send().await.unwrap().json().await.unwrap();
        assert_eq!(revoked["error"]["code"], -32001);
        let count = fs::read_to_string(&log).unwrap();
        assert_eq!(
            count.lines().filter(|line| *line == "allowed").count(),
            run_number
        );
        assert_eq!(count.lines().filter(|line| *line == "new").count(), 1);
        assert_eq!(
            count.lines().filter(|line| *line == "changed").count(),
            run_number - 1
        );
        assert_eq!(
            count.lines().filter(|line| *line == "initialize").count(),
            (run_number - 1).max(1)
        );
        assert_eq!(
            count.lines().filter(|line| *line == "host_tool").count(),
            run_number
        );
        assert_eq!(
            count.lines().filter(|line| *line == "resume").count(),
            run_number.saturating_sub(2)
        );
    }
    let client = owlagent_client::Client::remote(&server.file.url, server.file.api_key.clone())
        .await
        .unwrap();
    let revisions = client
        .memory_revisions("global", "bridge.md", None, None)
        .await
        .unwrap();
    assert_eq!(revisions.items.len(), 1);
    assert_eq!(
        revisions.items[0].content.as_deref(),
        Some("Bridge revision")
    );
    let mut focus = server.focus(id).await;
    let compact = data(server.post(&format!("threads/{id}/compact"), &json!({}))).await;
    super::timeout(super::LIMIT, async {
        while !fs::read_to_string(&log)
            .unwrap()
            .lines()
            .any(|line| line == "compact")
        {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let db = rusqlite::Connection::open(dir.path().join("data/state.db")).unwrap();
    let context: String = db
        .query_row(
            "SELECT memory_state_json FROM acp_sessions WHERE thread_id=?",
            [id],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(context, "{}");
    fs::write(mcp_entry.with_extension("json.compact-go"), "continue").unwrap();
    loop {
        let state = until(&mut focus, "focus.approval_state").await;
        if state["run_id"] == compact["run_id"] && state["status"] != "running" {
            assert_eq!(state["status"], "completed", "{state}");
            break;
        }
    }
    let ledger = client.usage_ledger(7, None).await.unwrap();
    assert_eq!(ledger.by_kind["chat"].input_tokens, Some(12));
    assert_eq!(ledger.by_kind["compaction"].input_tokens, Some(3));
    assert_eq!(ledger.by_kind["compaction"].currency_totals["USD"], "0.1");
    assert_eq!(
        ledger
            .by_model
            .iter()
            .map(|usage| (usage.model.as_str(), usage.totals.input_tokens))
            .collect::<std::collections::BTreeMap<_, _>>(),
        [("first", Some(10)), ("second", Some(5))].into()
    );
    let http_revisions = client
        .memory_revisions("global", "http.md", None, None)
        .await
        .unwrap();
    assert_eq!(http_revisions.items.len(), 1);
    assert_eq!(
        http_revisions.items[0].content.as_deref(),
        Some("HTTP memory")
    );

    let patch = |version, field: serde_json::Value| {
        let mut body = json!({"expected_config_version":version});
        body.as_object_mut()
            .unwrap()
            .extend(field.as_object().unwrap().clone());
        server
            .client
            .patch(server.url(&format!("threads/{id}/config")))
            .bearer_auth(&server.file.api_key)
            .json(&body)
    };
    for (input, code) in [
        (json!({"agent_id":"default"}), reqwest::StatusCode::CONFLICT),
        (
            json!({"environment_profile_id":"local"}),
            reqwest::StatusCode::CONFLICT,
        ),
        (
            json!({"environment_profile_id":"envd"}),
            reqwest::StatusCode::UNPROCESSABLE_ENTITY,
        ),
    ] {
        assert_eq!(
            patch(expected + 1, input).send().await.unwrap().status(),
            code
        );
    }
    let edited = data(patch(expected + 1, json!({"mcp_servers":[]}))).await;
    assert_eq!(edited["config_version"], expected + 2);
    let before = data(server.get(&format!("threads/{id}"))).await;
    let rejected = server
        .post(
            &format!("threads/{id}/runs"),
            &json!({
                "parts":["Must not reach the peer"], "config_patch":{
                    "expected_config_version":expected + 2,"environment_profile_id":"local"
                }
            }),
        )
        .send()
        .await
        .unwrap();
    assert_eq!(rejected.status(), reqwest::StatusCode::CONFLICT);
    let after = data(server.get(&format!("threads/{id}"))).await;
    assert_eq!(after, before);
    let current = owlagent_client::Client::remote(&server.file.url, server.file.api_key.clone())
        .await
        .unwrap();
    assert!(current.acp_options(id).await.is_ok());
    server.stop().await;
}

const TEXT_ONLY_PEER: &str = r#"
log=$1
while IFS= read -r line; do
  printf '%s\n' "$line" >> "$log"
  id=${line#*'"id":'}
  id=${id%%,*}
  case "$line" in
    *'"method":"initialize"'*)
      [ -f "$log.ready" ] || continue
      printf '{"jsonrpc":"2.0","id":%s,"result":{"protocolVersion":1,"agentCapabilities":{"sessionCapabilities":{"resume":{}}}}}\n' "$id" ;;
    *'"method":"session/new"'*)
      printf '{"jsonrpc":"2.0","id":%s,"result":{"sessionId":"text-peer"}}\n' "$id" ;;
    *'"method":"session/resume"'*'"sessionId":"text-peer"'*)
      printf '{"jsonrpc":"2.0","id":%s,"result":{}}\n' "$id" ;;
    *'"method":"session/prompt"'*)
      case "$line" in
        *HOLD_MAILBOX_FIXTURE*) while [ ! -f "$log.release" ]; do sleep 0.02; done ;;
      esac
      printf '{"jsonrpc":"2.0","id":%s,"result":{"stopReason":"end_turn"}}\n' "$id" ;;
    *) exit 9 ;;
  esac
done
"#;

fn configure_text_only_peer(root: &std::path::Path) -> std::path::PathBuf {
    let script = root.join("peer.sh");
    let log = root.join("initialize.log");
    fs::write(&script, TEXT_ONLY_PEER).unwrap();
    fs::write(
        root.join("owlagent.yaml"),
        serde_json::to_vec(&json!({
                "pricing":{"auto_refresh":false},
                "defaults":{"agent":"local-peer"},
                "agents":{"local-peer":{"runtime":"acp","command":"/bin/sh","args":[script,log]}},
        }))
        .unwrap(),
    )
    .unwrap();
    log
}

#[tokio::test]
async fn cancellation_retires_a_peer_waiting_in_initialize() {
    use notify::Watcher as _;
    let dir = tempfile::tempdir().unwrap();
    let log = configure_text_only_peer(dir.path());
    let (changed, mut updates) = tokio::sync::mpsc::unbounded_channel();
    let marker = log.clone();
    let mut watcher = notify::recommended_watcher(move |result: notify::Result<notify::Event>| {
        if let Ok(event) = result
            && (event.kind.is_create() || event.kind.is_modify())
            && event.paths.contains(&marker)
        {
            let _ = changed.send(());
        }
    })
    .unwrap();
    watcher
        .watch(dir.path(), notify::RecursiveMode::NonRecursive)
        .unwrap();
    let server = Server::start(dir.path(), CredentialRegistry::open).await;
    let thread = data(server.post("threads", &json!({}))).await;
    let id = thread["thread_id"].as_str().unwrap();
    let mut focus = server.focus(id).await;
    let db = super::coordination::db(dir.path());
    crate::thread_bus::insert(&db, id, None, "task", "cancelled ACP mailbox").unwrap();
    let run = data(server.post(
        &format!("threads/{id}/runs"),
        &json!({"parts":["No prompt may start"]}),
    ))
    .await;
    tokio::time::timeout(super::LIMIT, async {
        while !fs::read_to_string(&log).is_ok_and(|wire| wire.contains("\"method\":\"initialize\""))
        {
            updates.recv().await.unwrap();
        }
    })
    .await
    .unwrap();
    let run = run["run_id"].as_str().unwrap();
    assert_eq!(
        server
            .post(&format!("threads/{id}/runs/{run}/cancel"), &json!({}))
            .send()
            .await
            .unwrap()
            .status(),
        202
    );
    segment(&mut focus, "cancelled").await;
    assert_eq!(fs::read_to_string(&log).unwrap().lines().count(), 1);
    let associations: u32 = db
        .query_row("SELECT count(*) FROM acp_sessions", [], |r| r.get(0))
        .unwrap();
    assert_eq!(associations, 0);
    assert_eq!(crate::thread_bus::pending(&db, id).unwrap().len(), 1);
    drop(db);
    fs::write(log.with_extension("log.ready"), "").unwrap();
    data(server.post(
        &format!("threads/{id}/runs"),
        &json!({"parts":["Legal followup"]}),
    ))
    .await;
    segment(&mut focus, "completed").await;
    assert!(
        fs::read_to_string(&log)
            .unwrap()
            .contains("cancelled ACP mailbox")
    );
    server.stop().await;
}

#[tokio::test]
async fn unsupported_acp_image_does_not_consume_mailbox() {
    use base64::{Engine as _, engine::general_purpose::STANDARD};
    let dir = tempfile::tempdir().unwrap();
    let log = configure_text_only_peer(dir.path());
    fs::write(log.with_extension("log.ready"), "").unwrap();
    let server = Server::start(dir.path(), CredentialRegistry::open).await;
    let thread = data(server.post("threads", &json!({}))).await;
    let id = thread["thread_id"].as_str().unwrap();
    let png = STANDARD.decode("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAIAAACQd1PeAAAADElEQVR4nGNgYGAAAAAEAAH2FzhVAAAAAElFTkSuQmCC").unwrap();
    let attachment = data(
        server
            .client
            .post(server.url(&format!("threads/{id}/attachments")))
            .bearer_auth(&server.file.api_key)
            .query(&[("filename", "pixel.png"), ("media_type", "image/png")])
            .body(png),
    )
    .await;
    let db = super::coordination::db(dir.path());
    crate::thread_bus::insert(&db, id, None, "task", "retained ACP mailbox").unwrap();
    let mut focus = server.focus(id).await;
    let route = format!("threads/{id}/runs");
    let rejected = data(server.post(
        &route,
        &json!({"parts":[{"attachment_id":attachment["attachment_id"]}]}),
    ))
    .await;
    segment(&mut focus, "failed").await;
    let dispatched: bool = db
        .query_row(
            "SELECT dispatched FROM runs WHERE run_id=?",
            [rejected["run_id"].as_str().unwrap()],
            |row| row.get(0),
        )
        .unwrap();
    assert!(!dispatched);
    assert!(!fs::read_to_string(&log).unwrap().contains("session/prompt"));
    assert_eq!(crate::thread_bus::pending(&db, id).unwrap().len(), 1);
    data(server.post(&route, &json!({"parts":["Legal followup"]}))).await;
    segment(&mut focus, "completed").await;
    assert!(
        fs::read_to_string(&log)
            .unwrap()
            .contains("retained ACP mailbox")
    );
    assert!(crate::thread_bus::pending(&db, id).unwrap().is_empty());
    server.stop().await;
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "exercise uninterrupted ACP streaming, steering and terminal replay together"
)]
async fn acp_steering_acknowledgement_replays_after_terminal_without_duplicate_display() {
    use owlagent_protocol::{Run, Steer, SteerMode, SteeringOutcome, SteeringReceipt};
    let dir = tempfile::tempdir().unwrap();
    let peer = dir.path().join("steer.sh");
    let wire = dir.path().join("steer.log");
    fs::write(&peer, r#"
[ "$FIXTURE_PATH" = "prefix:$PATH" ] || exit 8
while IFS= read -r line; do
  id=${line#*'"id":'}; id=${id%%,*}
  case "$line" in
    *'"method":"initialize"'*)
      printf '{"jsonrpc":"2.0","id":%s,"result":{"protocolVersion":1,"agentCapabilities":{},"_meta":{"owlagent":{"steering":true}}}}\n' "$id" ;;
    *'"method":"session/new"'*)
      printf '{"jsonrpc":"2.0","id":%s,"result":{"sessionId":"steering-peer"}}\n' "$id" ;;
    *'"method":"session/prompt"'*)
      prompt=$id
      printf '%s\n' '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"steering-peer","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"ready for steering"}}}}' ;;
    *'"method":"_session/steering"'*'Keep this text'*)
      printf '%s\n' rejected >> "$1"
      printf '{"jsonrpc":"2.0","id":%s,"result":{"accepted":false}}\n' "$id" ;;
    *'"method":"_session/steering"'*'Needs a prompt'*)
      printf '%s\n' prompt-required >> "$1"
      printf '{"jsonrpc":"2.0","id":%s,"result":{"outcome":"promptRequired"}}\n' "$id" ;;
    *'"method":"_session/steering"'*'No known outcome'*)
      printf '%s\n' unconfirmed >> "$1"
      printf '{"jsonrpc":"2.0","id":%s,"result":{}}\n' "$id" ;;
    *'"method":"_session/steering"'*'Narrow the topic'*)
      printf '{"jsonrpc":"2.0","id":%s,"result":{"accepted":true}}\n' "$id"
      printf '%s\n' '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"steering-peer","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"reply to narrowed topic"}}}}' ;;
    *'"method":"_session/steering"'*'Change the angle'*)
      printf '%s\n' accepted >> "$1"
      printf '{"jsonrpc":"2.0","id":%s,"result":{"stopReason":"end_turn"}}\n' "$prompt"
      printf '{"jsonrpc":"2.0","id":%s,"result":{"accepted":true}}\n' "$id" ;;
    *) exit 9 ;;
  esac
done
"#).unwrap();
    fs::write(dir.path().join("owlagent.yaml"), serde_json::to_vec(&json!({
        "pricing":{"auto_refresh":false}, "defaults":{"agent":"peer"},
        "agents":{"peer":{"command":"/bin/sh","args":[peer,wire],"env":{"FIXTURE_PATH":"prefix:${PATH}"}}},
    })).unwrap()).unwrap();
    assert!(
        crate::mcp::expand("${OWLAGENT_FORBIDDEN}")
            .unwrap_err()
            .to_string()
            .contains("Invalid")
    );
    let server = Server::start(dir.path(), CredentialRegistry::open).await;
    let client = owlagent_client::Client::remote(&server.file.url, server.file.api_key.clone())
        .await
        .unwrap();
    let thread = data(server.post("threads", &json!({}))).await;
    let id = thread["thread_id"].as_str().unwrap();
    let mut focus = server.focus(id).await;
    let run: Run = serde_json::from_value(
        data(server.post(
            &format!("threads/{id}/runs"),
            &json!({"parts":["Start the turn"]}),
        ))
        .await,
    )
    .unwrap();
    loop {
        let frame = recv(&mut focus).await;
        assert_ne!(frame["status"], "failed", "{frame}");
        if frame.to_string().contains("ready for steering") {
            break;
        }
    }
    let scope = format!("thread:{id}");
    let mut editor = super::drafts::Editor::open(&server, &scope).await;
    let capture = editor.append("Keep this text").await;
    let rejected = [
        ("reject", "Keep this text", json!({"accepted":false})),
        (
            "prompt-required",
            "Needs a prompt",
            json!({"outcome":"promptRequired"}),
        ),
    ]
    .map(|(key, text, ack)| {
        (
            Steer {
                submission_id: key.into(),
                input_id: key.into(),
                mode: SteerMode::BestEffortPreempt,
                parts: vec![json!(text)],
                draft: (text == "Keep this text").then(|| capture.clone()),
            },
            ack,
        )
    });
    let db = rusqlite::Connection::open(dir.path().join("data/state.db")).unwrap();
    let queued = Steer {
        mode: SteerMode::Queued,
        submission_id: "reject".into(),
        input_id: "reject".into(),
        parts: vec![json!("Keep this text")],
        draft: Some(capture),
    };
    assert!(client.steer(&run, &queued).await.is_err());
    assert_guest_cannot_queue_to_privileged_acp(&server, id, &run.run_id).await;
    assert!(
        !db.prepare("SELECT 1 FROM steering_submissions")
            .unwrap()
            .exists([])
            .unwrap()
    );
    for (offer, ack) in &rejected {
        let receipt = client.steer(&run, offer).await.unwrap();
        assert_eq!(receipt.outcome(), SteeringOutcome::Rejected);
        assert_eq!(
            super::drafts::Editor::open(&server, &scope).await.text(),
            "Keep this text"
        );
        let (state, raw): (String, String) = db.query_row(
            "SELECT state, receipt_json FROM steering_submissions WHERE run_id=? AND submission_id=?",
            rusqlite::params![run.run_id, offer.submission_id], |row| Ok((row.get(0)?, row.get(1)?)),
        ).unwrap();
        assert_eq!(state, "rejected");
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&raw).unwrap()["acp_acknowledgement"],
            *ack
        );
    }
    let uncertain = Steer {
        submission_id: "unconfirmed".into(),
        input_id: "uncertain-input".into(),
        parts: vec![json!("No known outcome")],
        mode: SteerMode::BestEffortPreempt,
        draft: None,
    };
    let route = format!("threads/{id}/runs/{}/steer", run.run_id);
    for _ in 0..2 {
        let response = server.post(&route, &json!(uncertain)).send().await.unwrap();
        assert_eq!(response.status(), reqwest::StatusCode::CONFLICT);
    }
    assert_eq!(
        super::drafts::Editor::open(&server, &scope).await.text(),
        "Keep this text"
    );
    let state: (String, Option<String>) = db.query_row(
        "SELECT state, receipt_json FROM steering_submissions WHERE run_id=? AND submission_id='unconfirmed'",
        [&run.run_id], |row| Ok((row.get(0)?, row.get(1)?)),
    ).unwrap();
    assert_eq!(state, ("unconfirmed".to_owned(), None));
    drop(db);
    let mid_turn = Steer {
        submission_id: "mid-turn".into(),
        input_id: "mid-turn-input".into(),
        parts: vec![json!("Narrow the topic")],
        mode: SteerMode::BestEffortPreempt,
        draft: None,
    };
    assert!(matches!(
        client.steer(&run, &mid_turn).await.unwrap(),
        SteeringReceipt::Acp { .. }
    ));
    loop {
        let frame = recv(&mut focus).await;
        if frame.to_string().contains("reply to narrowed topic") {
            break;
        }
    }
    let request = Steer {
        submission_id: "steer-once".into(),
        input_id: "steer-input".into(),
        parts: vec![json!("Change the angle")],
        mode: SteerMode::BestEffortPreempt,
        draft: None,
    };
    for replay in [false, true] {
        if replay {
            loop {
                let frame = recv(&mut focus).await;
                if frame["status"] == "completed" {
                    break;
                }
            }
        }
        let got = client.steer(&run, &request).await.unwrap();
        assert!(
            matches!(got, SteeringReceipt::Acp {submission_id, acp_acknowledgement}
            if submission_id == "steer-once" && acp_acknowledgement == json!({"accepted":true}))
        );
    }
    for (offer, _) in &rejected {
        assert_eq!(
            client.steer(&run, offer).await.unwrap().outcome(),
            SteeringOutcome::Rejected
        );
    }
    let display = client.display(id, None).await.unwrap();
    let text = display
        .runs
        .iter()
        .flat_map(|run| &run.items)
        .filter_map(|item| {
            item.pointer("/data/content/value")
                .and_then(serde_json::Value::as_str)
        })
        .collect::<Vec<_>>();
    assert_eq!(
        text,
        [
            "Start the turn",
            "ready for steering",
            "Narrow the topic",
            "reply to narrowed topic",
            "Change the angle"
        ]
    );
    assert_eq!(
        fs::read_to_string(&wire).unwrap(),
        "rejected\nprompt-required\nunconfirmed\naccepted\n"
    );
    let check_busy = |db: &rusqlite::Connection| {
        db.query_row(crate::retention::BUSY, [id], |row| row.get::<_, bool>(0))
            .unwrap()
    };
    let open_db = || rusqlite::Connection::open(dir.path().join("data/state.db")).unwrap();
    assert!(!check_busy(&open_db()));
    drop(focus);
    server.stop().await;

    // Simulate a daemon lost after the durable offer and before confirmation.
    let db = open_db();
    db.execute("UPDATE steering_submissions SET state='pending' WHERE run_id=? AND submission_id='unconfirmed'", [&run.run_id]).unwrap();
    assert!(check_busy(&db));
    drop(db);
    let server = Server::start(dir.path(), CredentialRegistry::open).await;
    assert!(!check_busy(&open_db()));
    let response = server.post(&route, &json!(uncertain)).send().await.unwrap();
    assert_eq!(response.status(), reqwest::StatusCode::CONFLICT);
    assert_eq!(
        fs::read_to_string(wire)
            .unwrap()
            .matches("unconfirmed")
            .count(),
        1
    );
    server.stop().await;
}

// Real callback requests. A second prompt reuses the process but has a new callback scope.
const FILE_PEER: &str = r#"
while IFS= read -r line; do
  id=${line#*'"id":'}
  id=${id%%,*}
  case "$line" in
    *'"method":"initialize"'*)
      case "$line" in *'"readTextFile":true'*) ;; *) exit 20 ;; esac
      case "$line" in *'"writeTextFile":true'*) ;; *) exit 20 ;; esac
      case "$line" in *'"terminal":true'*) exit 21 ;; esac
      printf '{"jsonrpc":"2.0","id":%s,"result":{"protocolVersion":1,"agentCapabilities":{"sessionCapabilities":{"additionalDirectories":{}}}}}\n' "$id"
      ;;
    *'"method":"session/new"'*)
      printf '{"jsonrpc":"2.0","id":%s,"result":{"sessionId":"files"}}\n' "$id"
      ;;
    *'"method":"session/prompt"'*)
      prompt=$id
      read_done=
      write_done=
      printf '%s\n' '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"files","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"before host approval"}}}}'
      printf '%s\n' '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"files","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":" buffered second chunk"}}}}'
      printf '{"jsonrpc":"2.0","id":"r","method":"fs/read_text_file","params":{"sessionId":"files","path":"%s/input.txt"}}\n' "$1"
      printf '%s\n' '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"files","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":" later observation"}}}}'
      printf '{"jsonrpc":"2.0","id":"w","method":"fs/write_text_file","params":{"sessionId":"files","path":"%s/output.txt","content":"workspace output"}}\n' "$3"
      ;;
    *'"id":"r"'*'"content":"workspace input"'*) read_done=yes ;;
    *'"id":"w"'*'"result":{}'*) write_done=yes ;;
    *'"id":"outside"'*'"error":'*|*'"error":'*'"id":"outside"'*)
      printf '{"jsonrpc":"2.0","id":%s,"result":{"stopReason":"end_turn"}}\n' "$prompt"
      ;;
    *) printf '%s\n' "$line" >&2; exit 22 ;;
  esac
  if [ "$read_done$write_done" = yesyes ]; then
    read_done=
    printf '{"jsonrpc":"2.0","id":"outside","method":"fs/read_text_file","params":{"sessionId":"files","path":"%s"}}\n' "$2"
  fi
done
"#;

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "exercise two real peer prompts, alias routing, approval and effect settlement"
)]
async fn standalone_acp_workspace_callbacks_flush_approve_and_settle_each_prompt() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("workspace");
    fs::create_dir(&root).unwrap();
    let alias = dir.path().join("workspace-link");
    std::os::unix::fs::symlink(&root, &alias).unwrap();
    let other = dir.path().join("other-workspace");
    fs::create_dir_all(other.join("child")).unwrap();
    let nested_link = root.join("nested-link");
    std::os::unix::fs::symlink(other.join("child"), &nested_link).unwrap();
    let other_alias = nested_link.join("..");
    fs::write(root.join("input.txt"), "workspace input").unwrap();
    let outside = dir.path().join("outside.txt");
    fs::write(&outside, "not in the workspace").unwrap();
    let script = dir.path().join("files.sh");
    fs::write(&script, FILE_PEER).unwrap();
    let config = json!({
        "pricing":{"auto_refresh":false},"defaults":{"agent":"files"},
        "agents":{"files":{"runtime":"acp","preset":"custom","command":"/bin/sh","args":[script,alias,outside,root]}},
        "projects":{"fixture":{"roots":[alias,other_alias],"environment_profile":"local"}},
    });
    fs::write(
        dir.path().join("owlagent.yaml"),
        serde_json::to_vec(&config).unwrap(),
    )
    .unwrap();
    let server = Server::start(dir.path(), CredentialRegistry::open).await;
    let thread = data(server.post("threads", &json!({"project_id":"fixture"}))).await;
    let path = format!("threads/{}/runs", thread["thread_id"].as_str().unwrap());
    let mut effects = Vec::new();
    for _ in 0..2 {
        let mut focus = server.focus(thread["thread_id"].as_str().unwrap()).await;
        let run = data(server.post(&path, &json!({"parts":["Use workspace files"]}))).await;
        let rid = run["run_id"].as_str().unwrap();
        let approval = format!("{path}/{rid}/approvals");
        let (frames, mut waiting) = segment(&mut focus, "waiting_approval").await;
        for chunk in ["before host approval", " buffered second chunk"] {
            assert!(
                frames.iter().any(|frame| frame["event"]["delta"] == chunk),
                "{chunk}: {frames:?}"
            );
        }
        let mut approved = std::collections::BTreeSet::new();
        for revision in 1..=2 {
            assert_eq!(waiting["approval_revision"], revision);
            let pending = &waiting["pending_approvals"][0];
            assert_eq!(pending["target"], "ACP workspace file");
            let title = pending["title"].as_str().unwrap().to_owned();
            assert!(title.ends_with("input.txt") || title.ends_with("output.txt"));
            if title.ends_with("output.txt") {
                assert!(!root.join("output.txt").exists());
            }
            assert!(approved.insert(title));
            effects.push(pending["request_id"].as_str().unwrap().to_owned());
            data(server.post(
                &approval,
                &json!({"expected_approval_revision":revision,"decision":"approve"}),
            ))
            .await;
            waiting = loop {
                let event = recv(&mut focus).await;
                assert_ne!(event["op"], "focus.reset", "{event}");
                if event["op"] == "focus.approval_state" && event["status"] != "running" {
                    break event;
                }
            };
        }
        assert_eq!(waiting["status"], "completed", "{waiting}");
        let output = root.join("output.txt");
        assert_eq!(fs::read_to_string(&output).unwrap(), "workspace output");
        assert!(!other.join("output.txt").exists());
        fs::remove_file(output).unwrap();
    }
    let db = rusqlite::Connection::open(dir.path().join("data/state.db")).unwrap();
    let mut stmt = db
        .prepare("SELECT operation, evidence_json FROM effects ORDER BY operation")
        .unwrap();
    let recorded = stmt
        .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    effects.sort_unstable();
    assert_eq!(effects.len(), 4);
    assert_eq!(
        recorded
            .iter()
            .map(|(operation, _)| operation)
            .collect::<Vec<_>>(),
        effects.iter().collect::<Vec<_>>()
    );
    assert!(
        recorded.iter().all(|(_, evidence)| matches!(
            serde_json::from_str::<(owlagent::core::EffectDisposition, serde_json::Value)>(
                evidence
            )
            .unwrap()
            .0,
            owlagent::core::EffectDisposition::Terminal { .. }
        )),
        "{recorded:?}"
    );
    server.stop().await;
}

#[tokio::test]
async fn probe_reports_auth_methods_when_session_open_requires_login() {
    let dir = tempfile::tempdir().unwrap();
    let script = dir.path().join("login.sh");
    fs::write(&script, r#"
while IFS= read -r line; do
  id=${line#*'"id":'}
  id=${id%%,*}
  case "$line" in
    *'"method":"initialize"'*)
      printf '{"jsonrpc":"2.0","id":%s,"result":{"protocolVersion":1,"authMethods":[{"id":"login","name":"Sign in","description":"Sign in to this peer"}]}}\n' "$id"
      ;;
    *'"method":"session/new"'*)
      printf '{"jsonrpc":"2.0","id":%s,"error":{"code":-32000,"message":"Authentication required"}}\n' "$id"
      ;;
    *) exit 9 ;;
  esac
done
"#).unwrap();
    let config = json!({"pricing":{"auto_refresh":false},
        "agents":{"login":{"runtime":"acp","preset":"custom","command":"/bin/sh","args":[script]}}});
    fs::write(
        dir.path().join("owlagent.yaml"),
        serde_json::to_vec(&config).unwrap(),
    )
    .unwrap();
    let server = Server::start(dir.path(), CredentialRegistry::open).await;
    let client = owlagent_client::Client::remote(&server.file.url, server.file.api_key.clone())
        .await
        .unwrap();
    let probe = client.probe_agent("login").await.unwrap();
    assert!(!probe.available);
    assert_eq!(probe.auth_methods.len(), 1);
    assert_eq!(probe.auth_methods[0].id, "login");
    assert_eq!(probe.auth_methods[0].name.as_deref(), Some("Sign in"));
    assert_eq!(
        probe.auth_methods[0].description.as_deref(),
        Some("Sign in to this peer")
    );
    server.stop().await;
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "exercise callback revocation and retirement across ACP transports"
)]
async fn acp_eof_revokes_an_unanswered_file_approval_or_owner_question() {
    use std::time::Duration;

    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("workspace");
    fs::create_dir(&root).unwrap();
    fs::write(root.join("input.txt"), "never read without permission").unwrap();
    let fifo = dir.path().join("exit-peer");
    assert!(
        std::process::Command::new("mkfifo")
            .arg(&fifo)
            .status()
            .unwrap()
            .success()
    );
    let script = dir.path().join("eof.sh");
    let mcp_entry = dir.path().join("loopback.json");
    let ready = dir.path().join("loopback-started");
    fs::write(&script, r#"
while IFS= read -r line; do
  id=${line#*'"id":'}
  id=${id%%,*}
  case "$line" in
    *'"method":"initialize"'*)
      printf '{"jsonrpc":"2.0","id":%s,"result":{"protocolVersion":1,"agentCapabilities":{"mcpCapabilities":{"http":true}},"_meta":{"owlagent":{"toolsOverAcp":true}}}}\n' "$id"
      ;;
    *'"method":"session/new"'*)
      printf '%s\n' "$line" > "$3"
      printf '{"jsonrpc":"2.0","id":%s,"result":{"sessionId":"waiting"}}\n' "$id"
      ;;
    *'"method":"session/prompt"'*)
      loopback=
      case "$line" in
        *'loopback question'*) loopback=yes; printf '%s\n' ready > "$4" ;;
        *'owner question'*)
          printf '%s\n' '{"jsonrpc":"2.0","id":"q","method":"_mcp/tools/call","params":{"sessionId":"waiting","name":"ask_user_question","arguments":{"question":"Continue?"}}}'
          ;;
        *)
          printf '{"jsonrpc":"2.0","id":"r","method":"fs/read_text_file","params":{"sessionId":"waiting","path":"%s/input.txt"}}\n' "$1"
          ;;
      esac
      IFS= read -r drain < "$2"
      if [ "$loopback" = yes ]; then
        printf '%s\n' '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"waiting","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"persist after EOF"}}}}'
      fi
      exit 0
      ;;
    *) exit 9 ;;
  esac
done
"#).unwrap();
    let config = json!({
        "pricing":{"auto_refresh":false},"defaults":{"agent":"fixture"},
        "capabilities":{"user_interaction":true},
        "agents":{"fixture":{"runtime":"acp","preset":"custom","command":"/bin/sh","args":[script,root,fifo,mcp_entry,ready]}},
    });
    fs::write(
        dir.path().join("owlagent.yaml"),
        serde_json::to_vec(&config).unwrap(),
    )
    .unwrap();
    let server = Server::start(dir.path(), CredentialRegistry::open).await;
    for (input, target) in [
        ("workspace read", "ACP workspace file"),
        ("owner question", "ACP owner question"),
        ("loopback question", "ACP owner question"),
    ] {
        let thread = data(server.post(
            "threads",
            &json!({"workspace":{"roots":[root],"environment_profile_id":"local"}}),
        ))
        .await;
        let id = thread["thread_id"].as_str().unwrap();
        let mut focus = server.focus(id).await;
        let run = data(server.post(&format!("threads/{id}/runs"), &json!({"parts":[input]}))).await;
        let loopback = if input == "loopback question" {
            tokio::time::timeout(Duration::from_secs(4), async {
                while !ready.exists() {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .expect("peer should enter its loopback prompt");
            let entry: serde_json::Value =
                serde_json::from_slice(&fs::read(&mcp_entry).unwrap()).unwrap();
            let carrier = &entry["params"]["mcpServers"][0];
            let http = server
                .client
                .post(carrier["url"].as_str().unwrap())
                .header(
                    "Authorization",
                    carrier["headers"][0]["value"].as_str().unwrap(),
                )
                .json(
                    &json!({"jsonrpc":"2.0","id":1,"method":"tools/call","params":{
                        "name":"ask_user_question","arguments":{"question":"Continue?"}
                    }}),
                );
            Some(tokio::spawn(async move {
                http.send()
                    .await
                    .unwrap()
                    .json::<serde_json::Value>()
                    .await
                    .unwrap()
            }))
        } else {
            None
        };
        let (_, waiting) = segment(&mut focus, "waiting_approval").await;
        assert_eq!(waiting["pending_approvals"][0]["target"], target);
        let mut db = rusqlite::Connection::open(dir.path().join("data/state.db")).unwrap();
        if input == "workspace read" {
            db.busy_timeout(Duration::from_secs(5)).unwrap();
            db.execute_batch(
                "CREATE TRIGGER rollback_acp_terminal BEFORE UPDATE OF ended_at ON runs
                WHEN OLD.status='waiting_approval' AND NEW.ended_at IS NOT NULL
                 AND json_extract(NEW.safe_failure_json,'$.code') IS NOT 'terminal_settlement_failed'
                BEGIN SELECT RAISE(ROLLBACK, 'injected live approval rollback'); END;",
            )
            .unwrap();
        }
        // For loopback, keep the last observation from committing. The HTTP scope
        // must already revoke on EOF, not wait for the display writer or terminal state.
        let writer = loopback.as_ref().map(|_| {
            db.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
                .unwrap()
        });
        let gate = fifo.clone();
        tokio::task::spawn_blocking(move || fs::write(gate, "exit\n"))
            .await
            .unwrap()
            .unwrap();
        if let Some(loopback) = loopback {
            let answer = tokio::time::timeout(Duration::from_secs(2), loopback)
                .await
                .expect("EOF must revoke loopback before display finishes")
                .unwrap();
            assert_eq!(answer["error"]["code"], -32001, "{answer}");
        }
        drop(writer);
        let failed = tokio::time::timeout(Duration::from_secs(4), async {
            loop {
                let event = super::until(&mut focus, "focus.approval_state").await;
                if event["status"] != "running" {
                    break event;
                }
            }
        })
        .await
        .expect("revocation must settle before the SDK cleanup timeout");
        assert_eq!(failed["status"], "failed", "{failed}");
        assert_eq!(failed["run_id"], run["run_id"]);
        assert_eq!(failed["pending_approvals"], json!([]));
        if input == "workspace read" {
            let code: String = db
                .query_row(
                    "SELECT json_extract(safe_failure_json,'$.code') FROM runs WHERE run_id=?",
                    [run["run_id"].as_str().unwrap()],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(code, "terminal_settlement_failed");
            db.execute_batch("DROP TRIGGER rollback_acp_terminal")
                .unwrap();
        }
        let current = data(server.get(&format!("threads/{id}"))).await;
        let delete = server
            .client
            .delete(server.url(&format!(
                "threads/{id}?expected_metadata_version={}",
                current["metadata_version"]
            )))
            .bearer_auth(&server.file.api_key);
        // Terminal observation proves settlement, not that the following
        // mailbox drain has released its admission gate.
        tokio::time::timeout(LIMIT, async {
            loop {
                let response = delete.try_clone().unwrap().send().await.unwrap();
                if response.status() == reqwest::StatusCode::NO_CONTENT {
                    break;
                }
                assert_eq!(response.status(), reqwest::StatusCode::CONFLICT);
                assert_eq!(
                    response.json::<serde_json::Value>().await.unwrap()["code"],
                    "thread_admission_busy"
                );
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("settled ACP Thread remained busy");
        let tombstones: u32 = db
            .query_row(
                "SELECT count(*) FROM thread_cleanup WHERE thread_id=?",
                [id],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(
            tombstones, 0,
            "owner cleanup must not keep the peer in retirement"
        );
    }
    server.stop().await;
}

const FRESH_CONTROLS_PEER: &str = r#"
log=$1
thinking=low
session=
options() {
  printf '[{"id":"peer-effort","category":"thinking","name":"Thinking","type":"select","currentValue":"%s","options":[{"value":"low","name":"Low"},{"value":"medium","name":"Medium"},{"value":"high","name":"High"}]}]' "$thinking"
}
while IFS= read -r line; do
  id=${line#*'"id":'}; id=${id%%,*}
  case "$line" in
    *'"method":"initialize"'*)
      printf '{"jsonrpc":"2.0","id":%s,"result":{"protocolVersion":1,"agentCapabilities":{"sessionCapabilities":{"fork":{}}}}}\n' "$id" ;;
    *'"method":"session/new"'*)
      session=first-session
      printf '{"jsonrpc":"2.0","id":%s,"result":{"sessionId":"%s","configOptions":%s}}\n' "$id" "$session" "$(options)" ;;
    *'"method":"session/set_config_option"'*'"configId":"peer-effort"'*)
      case "$line" in
        *'"value":"high"'*) thinking=high ;;
        *'"value":"medium"'*) thinking=medium ;;
        *) exit 21 ;;
      esac
      printf '%s\n' "$thinking" >> "$log"
      printf '{"jsonrpc":"2.0","id":%s,"result":{"configOptions":%s}}\n' "$id" "$(options)" ;;
    *'"method":"session/fork"'*'"sessionId":"first-session"'*)
      session=fork-session; thinking=medium
      printf '%s\n' first-fork >> "$log"
      printf '{"jsonrpc":"2.0","id":%s,"result":{"sessionId":"%s","configOptions":%s}}\n' "$id" "$session" "$(options)" ;;
    *'"method":"session/fork"'*'"sessionId":"fork-session"'*)
      session=second-fork-session; thinking=medium
      printf '%s\n' second-fork >> "$log"
      printf '{"jsonrpc":"2.0","id":%s,"result":{"sessionId":"%s","configOptions":%s}}\n' "$id" "$session" "$(options)" ;;
    *'"method":"session/prompt"'*'"sessionId":"first-session"'*)
      [ "$thinking" = high ] || exit 22
      case "$line" in *'Work in an isolated linked Git worktree.'*) ;; *) exit 24 ;; esac
      printf '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"%s","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"Applied fresh ACP controls"}}}}\n' "$session"
      printf '{"jsonrpc":"2.0","id":%s,"result":{"stopReason":"end_turn"}}\n' "$id" ;;
    *) exit 23 ;;
  esac
done
"#;

#[tokio::test]
async fn fresh_acp_controls_apply_before_prompt_and_a_projection_can_be_forked_again() {
    let dir = tempfile::tempdir().unwrap();
    let script = dir.path().join("peer.sh");
    let log = dir.path().join("peer.log");
    let workspace = dir.path().join("source");
    fs::create_dir(&workspace).unwrap();
    fs::write(&script, FRESH_CONTROLS_PEER).unwrap();
    fs::write(dir.path().join("owlagent.yaml"), serde_json::to_vec(&json!({
        "pricing":{"auto_refresh":false}, "auto_chat_title":false,
        "defaults":{"agent":"peer","model_controls":{"thinking":"low"}},
        "agents":{"peer":{"runtime":"acp","command":"/bin/sh","args":[script,log],"model_controls":{"thinking":"low"}}},
    })).unwrap()).unwrap();
    let server = Server::start(dir.path(), CredentialRegistry::open).await;
    let api = super::AppClient::remote(&server.file.url, server.file.api_key.clone())
        .await
        .unwrap();
    assert!(
        std::process::Command::new("git")
            .args(["init", "--quiet"])
            .current_dir(&workspace)
            .status()
            .unwrap()
            .success()
    );
    let invalid = server
        .post(
            "threads",
            &json!({"config_patch":{"model_controls":{"fast":"on","service_tier":"auto"}}}),
        )
        .send()
        .await
        .unwrap();
    assert_eq!(invalid.status(), 422);
    let created = data(server.post(
        "threads",
        &json!({
            "config_patch":{"model_controls":{"thinking":"medium"}},
            "workspace":{"roots":[workspace],"environment_profile_id":"local"}
        }),
    ))
    .await;
    let id = created["thread_id"].as_str().unwrap();
    assert_eq!(
        data(server.get(&format!("threads/{id}/links"))).await["worktree_mode_available"],
        true
    );
    let path = format!("threads/{id}/runs");
    let mut focus = server.focus(id).await;
    let run = data(server.post(
        &path,
        &json!({"parts":["Fork this conversation"],"mode":"worktree","model_controls":{"thinking":"high"}}),
    ))
    .await;
    let (_, terminal) = segment(&mut focus, "completed").await;
    assert_eq!(terminal["run_id"], run["run_id"]);
    assert_eq!(fs::read_to_string(&log).unwrap(), "medium\nhigh\nmedium\n");
    let rejected = server
        .post(
            &path,
            &json!({"parts":["Do not start"],"model_controls":{"thinking":"xhigh"}}),
        )
        .send()
        .await
        .unwrap();
    assert_eq!(rejected.status(), 422);

    let parent = api.thread(id).await.unwrap();
    let fork = api.fork(&parent).await.unwrap();
    let descendant = api.fork(&fork).await.unwrap();
    assert_eq!(descendant.history_revision, parent.history_revision + 2);
    let display = data(server.get(&format!(
        "threads/{}/display?view=conversation",
        descendant.thread_id
    )))
    .await;
    let display = display.to_string();
    assert!(display.contains("Applied fresh ACP controls"));
    assert!(!display.contains("Work in an isolated linked Git worktree."));
    assert!(
        fs::read_to_string(&log)
            .unwrap()
            .ends_with("first-fork\nsecond-fork\n")
    );
    drop(focus);
    server.stop().await;
}

async fn assert_guest_cannot_queue_to_privileged_acp(server: &Server, thread: &str, run: &str) {
    let guest = super::sharing::Guest::new(server, "thread", thread, "prompt").await;
    let rejected = guest.request(server, reqwest::Method::POST, &format!("threads/{thread}/runs/{run}/steer"))
        .json(&json!({"submission_id":"guest-queued","input_id":"guest-queued","mode":"queued","parts":["Rejected"]}))
        .send().await.unwrap();
    assert_eq!(rejected.status(), reqwest::StatusCode::FORBIDDEN);
    assert!(
        rejected
            .text()
            .await
            .unwrap()
            .contains("guest_cannot_steer_privileged_run")
    );
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "observe both response deliveries in the same lineage"
)]
async fn hosted_result_delivery_is_owned_by_each_response_and_keeps_lineage() {
    use owlagent::{
        ExecutionId, HistoryScope, LineageId, RunId, RunIdentity, ThreadId, ToolExecutionRuntime,
        harness::tools::ExecutionControl,
    };
    use tokio_util::sync::CancellationToken;
    let dir = tempfile::tempdir().unwrap();
    let (server, app) = super::Server::inspected(dir.path()).await;
    let root = super::data(server.post("threads", &json!({}))).await;
    let id = root["thread_id"].as_str().unwrap();
    let store = super::coordination::db(dir.path());
    store.execute("INSERT INTO runs(run_id,thread_id,instance_id,writer_epoch,composition_digest,status,started_at) SELECT 'acp-host-origin',thread_id,'test',writer_epoch,'fixture','running','now' FROM threads WHERE thread_id=?",[id]).unwrap();
    let lineage: String = store
        .query_row(
            "SELECT lineage_id FROM threads WHERE thread_id=?",
            [id],
            |row| row.get(0),
        )
        .unwrap();
    let identity = RunIdentity {
        history: HistoryScope {
            thread_id: ThreadId::new(id),
            lineage_id: LineageId::new(lineage),
        },
        run_id: RunId::new("acp-host-origin"),
        principal: "owner".into(),
    };
    let invoke = || {
        crate::executions_hosted::invoke(
            &app,
            identity.clone(),
            "run_code".to_owned(),
            CancellationToken::new(),
            Some(std::time::Duration::from_millis(1)),
            Box::new(|cancel| {
                Box::pin(async move {
                    tokio::select! {
                        () = cancel.cancelled() => Err(owlagent::harness::subagents::acp::CallbackError::Denied),
                        () = tokio::time::sleep(std::time::Duration::from_millis(100)) => Ok(json!({"value":"computed"})),
                    }
                })
            }),
        )
    };
    let lost = invoke().await.unwrap();
    let written = invoke().await.unwrap();
    let execution = |response: &owlagent::harness::subagents::acp::bridge::DispatchOutcome| {
        response.value["structuredContent"]["data"]["execution_id"]
            .as_str()
            .unwrap()
            .to_owned()
    };
    let lost_id = execution(&lost);
    let written_id = execution(&written);
    assert_ne!(lost_id, written_id);
    drop(lost);
    written.on_written.unwrap()();
    let control = ExecutionControl {
        caller: identity.clone(),
        execution: ExecutionId::new(&written_id),
    };
    let until = std::time::Instant::now() + std::time::Duration::from_secs(3);
    assert_eq!(
        app.executions.wait(&control, until).await.unwrap(),
        owlagent::harness::tools::ExecutionStatus::Succeeded
    );
    let another = ExecutionControl {
        caller: RunIdentity {
            history: HistoryScope {
                lineage_id: LineageId::new("another"),
                ..identity.history
            },
            ..identity
        },
        execution: control.execution.clone(),
    };
    assert!(app.executions.result(&another).await.is_err());
    let state = |key: &str| {
        store
            .query_row(
                "SELECT handed_off,result_delivered FROM acp_host_executions WHERE execution_id=?",
                [key],
                |row| Ok((row.get::<_, bool>(0)?, row.get::<_, bool>(1)?)),
            )
            .unwrap()
    };
    assert_eq!(state(&lost_id), (false, false));
    assert_eq!(state(&written_id), (true, false));
    let (value, ready) = crate::executions_hosted::control(
        &app,
        &control.caller,
        "tool_execution_result",
        &json!({"execution_id":written_id}),
    )
    .await
    .unwrap();
    assert!(ready);
    let outcome = crate::executions_hosted::with_result_ack(&app, written_id.clone(), value);
    assert_eq!(state(&written_id), (true, false));
    outcome.on_written.unwrap()();
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        while !state(&written_id).1 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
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

#[test]
fn large_acp_host_outputs_fit_the_carrier_with_explicit_truncation() {
    let forty = "a".repeat(40 * 1024);
    let wire = crate::acp_bridge::reply(json!({"value":forty}));
    let returned: serde_json::Value =
        serde_json::from_str(wire["content"][0]["text"].as_str().unwrap()).unwrap();
    assert_eq!(returned["value"], forty);
    let wire = crate::acp_bridge::reply(json!({"value":"\\\"🌿".repeat(40 * 1024)}));
    let returned: serde_json::Value =
        serde_json::from_str(wire["content"][0]["text"].as_str().unwrap()).unwrap();
    assert_eq!(returned["truncated"], true);
    assert!(wire.to_string().len() < 64 * 1024);
}

#[tokio::test]
async fn acp_side_clear_drops_old_head_and_goal_delivery_requires_peer_evidence() {
    use futures_util::StreamExt as _;
    use owlagent_protocol::{SideEvent, SidePrompt};
    let dir = tempfile::tempdir().unwrap();
    let script = dir.path().join("peer.sh");
    fs::write(&script, r#"
while IFS= read -r line; do
  id=${line#*'"id":'}; id=${id%%,*}
  case "$line" in
    *'"method":"initialize"'*)
      printf '{"jsonrpc":"2.0","id":%s,"result":{"protocolVersion":1,"agentCapabilities":{}}}\n' "$id" ;;
    *'"method":"session/new"'*)
      printf '{"jsonrpc":"2.0","id":%s,"result":{"sessionId":"fixture"}}\n' "$id" ;;
    *'"method":"session/prompt"'*'Reject this Goal'*)
      printf '{"jsonrpc":"2.0","id":%s,"error":{"code":-32602,"message":"Prompt rejected before execution"}}\n' "$id" ;;
    *'"method":"session/prompt"'*'Cancel this Goal at the peer'*)
      printf '{"jsonrpc":"2.0","id":%s,"result":{"stopReason":"cancelled"}}\n' "$id" ;;
    *'"method":"session/prompt"'*)
      printf '%s\n' '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"fixture","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"Old evidence"}}}}'
      printf '{"jsonrpc":"2.0","id":%s,"result":{"stopReason":"end_turn"}}\n' "$id" ;;
    *) exit 17 ;;
  esac
done
"#).unwrap();
    fs::write(dir.path().join("owlagent.yaml"), json!({
        "pricing":{"auto_refresh":false}, "auto_chat_title":false,
        "defaults":{"agent":"peer"}, "agents":{"peer":{"runtime":"acp","command":"/bin/sh","args":[script]}}
    }).to_string()).unwrap();
    let server = Server::start(dir.path(), CredentialRegistry::open).await;
    let api = super::AppClient::remote(&server.file.url, server.file.api_key.clone())
        .await
        .unwrap();
    let thread = data(server.post("threads", &json!({}))).await;
    let id = thread["thread_id"].as_str().unwrap();
    let mut focus = server.focus(id).await;
    let route = format!("threads/{id}/runs");
    let main = data(server.post(&route, &json!({"parts":["Seed evidence"]}))).await;
    segment(&mut focus, "completed").await;
    let side = async || {
        let stream = api
            .side_stream(
                id,
                SidePrompt {
                    question: String::new(),
                    side_id: None,
                    request_id: None,
                    acp_ancestry: None,
                },
            )
            .await
            .unwrap();
        tokio::pin!(stream);
        let Some(Ok(SideEvent::Admission(receipt))) = stream.next().await else {
            panic!("missing side admission")
        };
        assert!(matches!(stream.next().await, Some(Ok(SideEvent::Done))));
        receipt.forked_continuation_id
    };
    assert_eq!(side().await.as_deref(), main["run_id"].as_str());
    let before = api.thread(id).await.unwrap();
    let cleared = api.clear_context(&before).await.unwrap();
    assert_eq!(cleared.history_revision, before.history_revision + 1);
    assert!(side().await.is_none());
    data(server.post(&route, &json!({"parts":["Reject this Goal"],"mode":"goal"}))).await;
    segment(&mut focus, "failed").await;
    let goal = api.thread(id).await.unwrap().goal.unwrap();
    assert_eq!(goal.revision, 1);
    assert_eq!(goal.delivered_revision, None);
    drop(focus);

    let peer_cancelled = data(server.post("threads", &json!({}))).await;
    let id = peer_cancelled["thread_id"].as_str().unwrap();
    let mut focus = server.focus(id).await;
    data(server.post(
        &format!("threads/{id}/runs"),
        &json!({"parts":["Cancel this Goal at the peer"],"mode":"goal"}),
    ))
    .await;
    segment(&mut focus, "cancelled").await;
    let goal = api.thread(id).await.unwrap().goal.unwrap();
    assert_eq!(goal.delivered_revision, Some(1));
    drop(focus);
    server.stop().await;
}

#[tokio::test]
async fn busy_acp_skips_mailbox_reads_then_drains_fifo_batches_under_backpressure() {
    use super::automation::{call_tool, tool};
    let dir = tempfile::tempdir().unwrap();
    let log = configure_text_only_peer(dir.path());
    fs::write(log.with_extension("log.ready"), "").unwrap();
    let server = Server::start(dir.path(), CredentialRegistry::open).await;
    let thread = data(server.post("threads", &json!({}))).await;
    let id = thread["thread_id"].as_str().unwrap();
    let mut focus = server.focus(id).await;
    let route = format!("threads/{id}");
    data(server.post(
        &format!("{route}/runs"),
        &json!({"parts":["HOLD_MAILBOX_FIXTURE"]}),
    ))
    .await;
    let db = super::coordination::db(dir.path());
    let first = crate::thread_bus::insert(&db, id, None, "task", "first in mailbox").unwrap();
    db.execute(
        "UPDATE thread_mailbox SET meta_json='invalid json' WHERE message_id=?",
        [&first],
    )
    .unwrap();
    let busy = data(server.post(&format!("{route}/mailbox/drain"), &json!({}))).await;
    assert_eq!(busy["mode"], "queued");
    assert_eq!(
        server
            .post(&format!("{route}/runs"), &json!({"parts":["busy"]}))
            .send()
            .await
            .unwrap()
            .status(),
        409
    );
    db.execute(
        "UPDATE thread_mailbox SET meta_json='{}' WHERE message_id=?",
        [&first],
    )
    .unwrap();
    let suffix = "\u{1}".repeat(16_372);
    for n in 0..21 {
        let sent = tool(
            &server,
            "send_thread_message",
            json!({"thread_id":id,"message":format!("row-{n:02} {suffix}")}),
        )
        .await;
        assert_eq!(sent["mode"], "queued");
    }
    let rejected = call_tool(
        &server,
        "send_thread_message",
        json!({"thread_id":id,"message":suffix}),
    )
    .await;
    assert_eq!(rejected["error"]["code"], "mailbox_full");
    assert_eq!(data(server.get(&route)).await["pending_mailbox_count"], 22);
    fs::write(log.with_extension("log.release"), "").unwrap();
    segment(&mut focus, "completed").await;
    for _ in 0..5 {
        segment(&mut focus, "completed").await;
    }
    assert_eq!(data(server.get(&route)).await["pending_mailbox_count"], 0);
    let wire = fs::read_to_string(&log).unwrap();
    let first = wire.find("first in mailbox").unwrap();
    let last = (0..21).fold(first, |before, n| {
        let at = wire.find(&format!("row-{n:02}")).unwrap();
        assert!(at > before);
        at
    });
    assert!(last > first);
    let groups: i64 = db
        .query_row(
            "SELECT count(DISTINCT delivered_run_id) FROM thread_mailbox WHERE to_thread_id=?",
            [id],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(groups, 5);
    server.stop().await;
}
