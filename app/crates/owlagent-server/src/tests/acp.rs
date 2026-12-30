use super::{CredentialRegistry, Server, data, recv, segment};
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
    *'"method":"session/prompt"'*'"sessionId":"durable-peer"'*)
      [ -z "$prompt_id" ] || exit 8
      printf '%s\n' prompt >> "$log"
      prompt_id=$id
      printf '%s\n' '{"jsonrpc":"2.0","id":"mem1","method":"_mcp/tools/call","params":{"sessionId":"durable-peer","name":"memory_file_read","arguments":{"mount":"global","path":"MEMENTO.md"}}}'
      ;;
    *'"id":"mem1"'*'bridge-fixture-note'*)
      printf '%s\n' host_tool >> "$log"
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
                path: "MEMENTO.md".into(),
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
    for run_number in 1..=3 {
        if run_number == 3 {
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
        let (frames, waiting) = segment(&mut focus, "waiting_approval").await;
        assert!(
            frames
                .iter()
                .any(|v| v.to_string().contains("Fixture question"))
        );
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
        let call = json!({"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"memory_file_read","arguments":{"mount":"global","path":"MEMENTO.md"}}});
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
            if run_number == 3 { 2 } else { 1 }
        );
        assert_eq!(
            count.lines().filter(|line| *line == "host_tool").count(),
            run_number
        );
        assert_eq!(
            count.lines().filter(|line| *line == "resume").count(),
            usize::from(run_number == 3)
        );
    }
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

#[tokio::test]
async fn cancellation_retires_a_peer_waiting_in_initialize() {
    use notify::Watcher as _;
    let dir = tempfile::tempdir().unwrap();
    let script = dir.path().join("peer.sh");
    let log = dir.path().join("initialize.log");
    fs::write(
        &script,
        r#"
while IFS= read -r line; do
  printf '%s\n' "$line" >> "$1"
done
"#,
    )
    .unwrap();
    fs::write(
        dir.path().join("owlagent.yaml"),
        serde_json::to_vec(&json!({
            "pricing":{"auto_refresh":false},
            "defaults":{"agent":"local-peer"},
            "agents":{"local-peer":{"runtime":"acp","command":"/bin/sh","args":[script,log]}},
        }))
        .unwrap(),
    )
    .unwrap();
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
    let db = rusqlite::Connection::open(dir.path().join("data/state.db")).unwrap();
    let associations: u32 = db
        .query_row("SELECT count(*) FROM acp_sessions", [], |r| r.get(0))
        .unwrap();
    assert_eq!(associations, 0);
    server.stop().await;
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "exercise uninterrupted ACP streaming, steering and terminal replay together"
)]
async fn acp_steering_acknowledgement_replays_after_terminal_without_duplicate_display() {
    use owlagent_protocol::{Run, Steer, SteerMode, SteeringReceipt};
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
    let mid_turn = Steer {
        submission_id: "mid-turn".into(),
        input_id: "mid-turn-input".into(),
        parts: vec![json!("Narrow the topic")],
        mode: SteerMode::BestEffortPreempt,
        consume_draft_revision: None,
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
        consume_draft_revision: None,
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
    assert_eq!(fs::read_to_string(wire).unwrap(), "accepted\n");
    drop(focus);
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
      printf '{"jsonrpc":"2.0","id":%s,"result":{"protocolVersion":1}}\n' "$id"
      ;;
    *'"method":"session/new"'*)
      printf '{"jsonrpc":"2.0","id":%s,"result":{"sessionId":"files"}}\n' "$id"
      ;;
    *'"method":"session/prompt"'*)
      prompt=$id
      read_done=
      write_done=
      printf '%s\n' '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"files","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"before host approval"}}}}'
      printf '{"jsonrpc":"2.0","id":"r","method":"fs/read_text_file","params":{"sessionId":"files","path":"%s/input.txt"}}\n' "$1"
      printf '{"jsonrpc":"2.0","id":"w","method":"fs/write_text_file","params":{"sessionId":"files","path":"%s/output.txt","content":"workspace output"}}\n' "$1"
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
async fn standalone_acp_workspace_callbacks_flush_approve_and_settle_each_prompt() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("workspace");
    fs::create_dir(&root).unwrap();
    fs::write(root.join("input.txt"), "workspace input").unwrap();
    let outside = dir.path().join("outside.txt");
    fs::write(&outside, "not in the workspace").unwrap();
    let script = dir.path().join("files.sh");
    fs::write(&script, FILE_PEER).unwrap();
    let config = json!({
        "pricing":{"auto_refresh":false},"defaults":{"agent":"files"},
        "agents":{"files":{"runtime":"acp","preset":"custom","command":"/bin/sh","args":[script,root,outside]}},
    });
    fs::write(
        dir.path().join("owlagent.yaml"),
        serde_json::to_vec(&config).unwrap(),
    )
    .unwrap();
    let server = Server::start(dir.path(), CredentialRegistry::open).await;
    let thread = data(server.post(
        "threads",
        &json!({"workspace":{"roots":[root],"environment_profile_id":"local"}}),
    ))
    .await;
    let path = format!("threads/{}/runs", thread["thread_id"].as_str().unwrap());
    let mut effects = Vec::new();
    for _ in 0..2 {
        let mut focus = server.focus(thread["thread_id"].as_str().unwrap()).await;
        let run = data(server.post(&path, &json!({"parts":["Use workspace files"]}))).await;
        let rid = run["run_id"].as_str().unwrap();
        let approval = format!("{path}/{rid}/approvals");
        let (frames, mut waiting) = segment(&mut focus, "waiting_approval").await;
        assert!(
            frames
                .iter()
                .any(|frame| frame["event"]["delta"] == "before host approval")
        );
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
