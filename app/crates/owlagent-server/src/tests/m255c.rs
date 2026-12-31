use super::{
    CredentialRegistry, ScriptedModel, Server, data, done, drafts::Editor, fs, json, segment,
    sharing::Guest,
};
use reqwest::Method;
use serde_json::Value;
use std::sync::Arc;

#[tokio::test]
async fn runtime_diagnostics_are_read_only_and_owner_only() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::start(dir.path(), CredentialRegistry::open).await;
    let thread = data(server.post("threads", &json!({}))).await;
    let id = thread["thread_id"].as_str().unwrap();
    let guest = Guest::new(&server, "thread", id, "prompt").await;
    let path = "diagnostics/runtime";
    assert_eq!(
        server
            .client
            .get(server.url(path))
            .header("Cookie", &guest.cookie)
            .send()
            .await
            .unwrap()
            .status(),
        403
    );
    assert_eq!(
        guest
            .request(&server, Method::GET, path)
            .send()
            .await
            .unwrap()
            .status(),
        404
    );
    assert_eq!(
        server
            .get(path)
            .header("Origin", "https://untrusted.invalid")
            .send()
            .await
            .unwrap()
            .status(),
        403
    );
    let (socket, _) = server.focus_snapshot(id).await;
    let sample = data(server.get(path)).await;
    assert_eq!(sample["process"]["pid"], std::process::id());
    assert!(sample["sqlite"]["page_count"].as_u64().unwrap() > 0);
    assert!(sample["sqlite"]["wal_bytes"].is_number());
    assert_eq!(sample["components"]["realtime_focus_subscribers"], 1);
    assert_eq!(sample["components"]["active_runs"], 0);
    let raw = sample.to_string();
    assert!(!raw.contains(id));
    assert!(!raw.contains(&server.file.api_key));
    assert!(!raw.contains(&*dir.path().to_string_lossy()));
    drop(socket);
    server.stop().await;
}

const EXEC: &str = "run_11111111111111111111111111111111";
const SOURCE: &str = "input_11111111111111111111111111111111";

async fn seed_pending(app: &crate::http::Shared, id: &str, parts: &[&str]) {
    let payload = json!({
        "source_id":SOURCE,"parts":parts,
        "expected_indices":(0..parts.len()).collect::<Vec<_>>(),"mode":"normal",
        "max_iterations":null,"skills":[],"author":"owner","had_app_context":false,"connection_bound":false,
    });
    let id = id.to_owned();
    let instance = app.status.instance_id.clone();
    app.db.write(move |db| {
        db.execute("INSERT INTO runs(run_id,thread_id,instance_id,writer_epoch,history_revision,
            composition_digest,status,started_at,ended_at,prompt_source_id,safe_failure_json,input_json)
            SELECT ?1,thread_id,?3,writer_epoch,history_revision,'fixture','failed','2026-12-01',
            '2026-12-01',?4,'{\"code\":\"setup\"}',?5 FROM threads WHERE thread_id=?2",
            rusqlite::params![EXEC,id,instance,SOURCE,json!({"parts":payload["parts"]}).to_string()])?;
        db.execute("INSERT INTO thread_pending_prompt(thread_id,execution_id,continuation_id,payload_json)
            SELECT thread_id,?2,selected_cut_id,?3 FROM threads WHERE thread_id=?1",
            rusqlite::params![id,EXEC,payload.to_string()])?;
        Ok(())
    }).await.unwrap();
}

#[tokio::test]
async fn pending_prompt_is_scoped_and_strict_retry_consumes_only_the_saved_input() {
    let dir = tempfile::tempdir().unwrap();
    fs::write(dir.path().join("owlagent.yaml"), "auto_chat_title: false\n").unwrap();
    let (server, app) = Server::inspected_with(dir.path(), |root| {
        let registry = CredentialRegistry::open(root)?;
        *registry.fixture.lock().unwrap() = Some(Arc::new(ScriptedModel::from_steps([done()])));
        Ok(registry)
    })
    .await;
    let thread = data(server.post("threads", &json!({}))).await;
    let id = thread["thread_id"].as_str().unwrap();
    let detail = format!("threads/{id}");
    let retry = format!("{detail}/pending-prompt/retry");
    let text = "retained input beyond the excerpt ".repeat(100);
    seed_pending(&app, id, &[&text, "second authored part"]).await;
    let scope = format!("thread:{id}");
    let mut editor = Editor::open(&server, &scope).await;
    editor.append("newer unsent draft").await;
    drop(editor);
    let (mut socket, focus) = server.focus_snapshot(id).await;
    let expected = &focus["thread"]["pending_prompt"];
    assert_eq!(expected["can_retry"], true);
    assert_eq!(expected["parts"][0], text);
    let thread = data(server.get(&detail)).await;
    assert_eq!(expected, &thread["pending_prompt"]);
    assert!(thread["retryable_run_id"].is_null());
    assert_eq!(
        server
            .post(&format!("{detail}/runs/{EXEC}/retry"), &json!({}))
            .send()
            .await
            .unwrap()
            .status(),
        409
    );
    assert!(
        !data(server.get("threads"))
            .await
            .to_string()
            .contains("pending_prompt")
    );
    let view = Guest::new(&server, "thread", id, "view").await;
    let prompt = Guest::new(&server, "thread", id, "prompt").await;
    assert!(
        data(view.request(&server, Method::GET, &detail))
            .await
            .get("pending_prompt")
            .is_none()
    );
    let guest_pending = data(prompt.request(&server, Method::GET, &detail)).await;
    assert_eq!(guest_pending["pending_prompt"]["can_retry"], false);
    assert_eq!(guest_pending["pending_prompt"]["parts"], expected["parts"]);
    assert_eq!(
        server
            .post(&retry, &json!({"retry_of":"missing"}))
            .send()
            .await
            .unwrap()
            .status(),
        409
    );
    assert_eq!(
        server
            .post(&retry, &json!({"retry_of":EXEC,"parts":["replacement"]}))
            .send()
            .await
            .unwrap()
            .status(),
        422
    );
    let body = json!({"retry_of":EXEC});
    let (one, two) = tokio::join!(
        server.post(&retry, &body).send(),
        server.post(&retry, &body).send()
    );
    let (mut one, mut two) = (one.unwrap(), two.unwrap());
    if one.status() == 409 {
        std::mem::swap(&mut one, &mut two);
    }
    assert_eq!(one.status(), 202);
    assert_eq!(two.status(), 409);
    let accepted: Value = one.json().await.unwrap();
    let (_, settled) = segment(&mut socket, "completed").await;
    assert_eq!(accepted["run_id"], settled["run_id"]);
    assert_eq!(
        Editor::open(&server, &scope).await.text(),
        "newer unsent draft"
    );
    assert!(
        data(server.get(&detail))
            .await
            .get("pending_prompt")
            .is_none()
    );
    drop(socket);
    drop(app);
    server.stop().await;
}

#[tokio::test]
async fn native_pending_prompt_survives_a_failed_initial_display_projection() {
    use std::time::Duration;

    let dir = tempfile::tempdir().unwrap();
    fs::write(dir.path().join("owlagent.yaml"), "auto_chat_title: false\n").unwrap();
    let (server, app) = Server::inspected_with(dir.path(), |root| {
        let registry = CredentialRegistry::open(root)?;
        *registry.fixture.lock().unwrap() = Some(Arc::new(ScriptedModel::from_steps([done()])));
        Ok(registry)
    })
    .await;
    let thread = data(server.post("threads", &json!({}))).await;
    let id = thread["thread_id"].as_str().unwrap();
    app.db
        .write(|db| {
            db.execute_batch(
                "CREATE TRIGGER fail_display_projection BEFORE INSERT ON display_runs
            BEGIN SELECT RAISE(ABORT, 'fixture display write failure'); END;",
            )?;
            Ok(())
        })
        .await
        .unwrap();
    let mut editor = Editor::open(&server, &format!("thread:{id}")).await;
    let prompt = "an authored input still recoverable without display";
    let draft = editor.append(prompt).await;
    drop(editor);
    let detail = format!("threads/{id}");
    let run = data(server.post(
        &format!("{detail}/runs"),
        &json!({"parts":[prompt], "draft":draft}),
    ))
    .await;
    let run_id = run["run_id"].as_str().unwrap().to_owned();
    let counts = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let run_id = run_id.clone();
            let counts = app
                .db
                .read(move |db| {
                    db.query_row(
                        "SELECT status,latest_cut_id,
                    EXISTS(SELECT 1 FROM display_runs d WHERE d.run_id=r.run_id),
                    (SELECT frozen_parts FROM thread_pending_prompt p WHERE p.execution_id=r.run_id)
                    FROM runs r WHERE r.run_id=?1",
                        [&run_id],
                        |row| {
                            Ok((
                                row.get::<_, String>(0)?,
                                row.get::<_, Option<String>>(1)?,
                                row.get::<_, bool>(2)?,
                                row.get::<_, Option<u32>>(3)?,
                            ))
                        },
                    )
                    .map_err(Into::into)
                })
                .await
                .unwrap();
            if counts.0 == "completed" {
                break counts;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert!(counts.1.is_some());
    assert!(!counts.2);
    assert_eq!(counts.3, Some(1));
    let thread = data(server.get(&detail)).await;
    assert_eq!(thread["pending_prompt"]["parts"], json!([prompt]));
    assert_eq!(thread["pending_prompt"]["can_retry"], false);
    assert_eq!(
        server
            .post(
                &format!("{detail}/pending-prompt/retry"),
                &json!({"retry_of":run_id})
            )
            .send()
            .await
            .unwrap()
            .status(),
        409
    );
    drop(app);
    server.stop().await;
}

#[tokio::test]
async fn segmented_dictation_requires_codex_without_falling_through_to_combined_asr() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::start(dir.path(), CredentialRegistry::open).await;
    let thread = data(server.post("threads", &json!({}))).await;
    let id = &thread["thread_id"];
    let chunk = json!({"thread_id":id,"wav_base64":"not examined without a Codex account"});
    let finalize = json!({"thread_id":id,"transcript":"already recognized","draft_before":"previous text", "draft_after":"following text"});
    for (path, body) in [("dictation/chunk", chunk), ("dictation/finalize", finalize)] {
        let response = server.post(path, &body).send().await.unwrap();
        assert_eq!(response.status(), 503, "{}", response.text().await.unwrap());
    }
    server.stop().await;
}

#[tokio::test]
async fn oauth_callback_binds_cookie_origin_issuer_and_single_use_without_echoing_code() {
    use std::time::Duration;
    use tokio::time::Instant;
    let dir = tempfile::tempdir().unwrap();
    let (server, app) = Server::inspected(dir.path()).await;
    let origin = &server.file.url;
    let callback = format!("{origin}/oauth/mcp/callback");
    let (header, received) = crate::mcp::callback_fixture(
        &app,
        origin,
        "fixture",
        Instant::now() + Duration::from_secs(60),
    );
    let header = header.to_str().unwrap();
    assert!(header.contains("HttpOnly; SameSite=Lax"));
    assert!(header.contains("Path=/oauth/mcp/callback"));
    let cookie = header.split(';').next().unwrap();
    let code = "fixture-authorization-code";
    let send = |state: &str, issuer: &str| {
        server
            .client
            .get(&callback)
            .query(&[("state", state), ("code", code), ("iss", issuer)])
    };
    let issuer = "https://issuer.invalid/tenant";
    for invalid in [
        send("fixture", issuer),
        send("fixture", issuer).header("Cookie", "owl_mcp_fixture=wrong"),
        send("fixture", issuer)
            .header("Cookie", cookie)
            .header("Origin", "https://not-the-origin.invalid"),
        send("fixture", "https://issuer.invalid").header("Cookie", cookie),
    ] {
        assert_eq!(invalid.send().await.unwrap().status(), 400);
    }
    let request = send("fixture", issuer).header("Cookie", cookie);
    let response = request.try_clone().unwrap().send().await.unwrap();
    assert_eq!(response.status(), 200);
    assert_eq!(response.headers()["cache-control"], "no-store");
    assert!(
        response.headers()["set-cookie"]
            .to_str()
            .unwrap()
            .contains("Max-Age=0")
    );
    assert!(!response.text().await.unwrap().contains(code));
    assert_eq!(received.await.unwrap().unwrap(), code);
    assert_eq!(request.send().await.unwrap().status(), 400);

    let (expired, _) = crate::mcp::callback_fixture(&app, origin, "expired", Instant::now());
    assert_eq!(
        send("expired", issuer)
            .header(
                "Cookie",
                expired.to_str().unwrap().split(';').next().unwrap()
            )
            .send()
            .await
            .unwrap()
            .status(),
        400
    );
    drop(app);
    server.stop().await;
}

#[tokio::test]
async fn verified_browser_oauth_denial_clears_attempt_and_settles_immediately() {
    use std::time::Duration;
    use tokio::time::Instant;

    let dir = tempfile::tempdir().unwrap();
    let (server, app) = Server::inspected(dir.path()).await;
    let origin = &server.file.url;
    let callback = format!("{origin}/oauth/mcp/callback");
    let issuer = "https://issuer.invalid/tenant";
    let (denial_cookie, denial) = crate::mcp::callback_fixture(
        &app,
        origin,
        "denied",
        Instant::now() + Duration::from_secs(60),
    );
    let denial_cookie = denial_cookie.to_str().unwrap().split(';').next().unwrap();
    let rejected = server
        .client
        .get(&callback)
        .query(&[
            ("state", "denied"),
            ("error", "access_denied"),
            ("error_description", "private provider detail"),
            ("iss", issuer),
        ])
        .header("Cookie", denial_cookie);
    // A correctly-shaped rejection with the wrong issuer cannot spend the attempt.
    let forged = server
        .client
        .get(&callback)
        .query(&[
            ("state", "denied"),
            ("error", "access_denied"),
            ("iss", "https://other.invalid"),
        ])
        .header("Cookie", denial_cookie);
    assert_eq!(forged.send().await.unwrap().status(), 400);
    let response = rejected.try_clone().unwrap().send().await.unwrap();
    assert_eq!(response.status(), 200);
    assert!(
        response.headers()["set-cookie"]
            .to_str()
            .unwrap()
            .contains("Max-Age=0")
    );
    assert!(
        !response
            .text()
            .await
            .unwrap()
            .contains("private provider detail")
    );
    let error = tokio::time::timeout(Duration::from_secs(2), denial)
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();
    assert!(error.to_string().contains("access_denied"));
    assert_eq!(rejected.send().await.unwrap().status(), 400);
    drop(app);
    server.stop().await;
}

#[tokio::test]
async fn segmented_dictation_separates_asr_from_single_bounded_correction() {
    use axum::{Json, Router, body::Bytes, routing::post};
    use base64::{Engine as _, engine::general_purpose::STANDARD};
    use std::sync::atomic::{AtomicUsize, Ordering};
    const WAV: &[u8] = b"RIFF\x26\0\0\0WAVEfmt \x10\0\0\0\x01\0\x01\0\x80\x3e\0\0\0\x7d\0\0\x02\0\x10\0data\x02\0\0\0\0\0";
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let transcribe = reqwest::Url::parse(&format!(
        "http://{}/transcribe",
        listener.local_addr().unwrap()
    ))
    .unwrap();
    let uploads = Arc::new(AtomicUsize::new(0));
    let peer = tokio::spawn({
        let uploads = uploads.clone();
        async move {
            axum::serve(
                listener,
                Router::new().route(
                    "/transcribe",
                    post(move |body: Bytes| {
                        let uploads = uploads.clone();
                        async move {
                            uploads.fetch_add(1, Ordering::SeqCst);
                            assert!(body.windows(WAV.len()).any(|part| part == WAV));
                            assert!(
                                !body
                                    .windows(b"CapturedSelection".len())
                                    .any(|part| part == b"CapturedSelection")
                            );
                            Json(json!({"text":"raw recognized text"}))
                        }
                    }),
                ),
            )
            .await
            .unwrap();
        }
    });
    let dir = tempfile::tempdir().unwrap();
    fs::write(
        dir.path().join("owlagent.yaml"),
        "dictation:\n  backend: codex\n  cleanup_model: openai/gpt-5-fixture\n",
    )
    .unwrap();
    let cleanup = Arc::new(ScriptedModel::from_steps([done()]));
    let model = cleanup.clone();
    let server = Server::start(dir.path(), move |root| {
        let registry = CredentialRegistry::open(root)?;
        *registry.fixture.lock().unwrap() = Some(model);
        *registry.transcription_fixture.lock().unwrap() = Some(transcribe);
        Ok(registry)
    })
    .await;
    let thread = data(server.post("threads", &json!({}))).await;
    let id = &thread["thread_id"];
    let chunk = data(server.post(
        "dictation/chunk",
        &json!({"thread_id":id,"wav_base64":STANDARD.encode(WAV)}),
    ))
    .await;
    assert_eq!(chunk["text"], "raw recognized text");
    assert_eq!(uploads.load(Ordering::SeqCst), 1);
    assert!(cleanup.received().is_empty());
    let too_long = server
        .post(
            "dictation/finalize",
            &json!({"thread_id":id,"transcript":"word","draft_selection":"界".repeat(100_001)}),
        )
        .send()
        .await
        .unwrap();
    assert_eq!(too_long.status(), 413);
    let finalized = data(server.post("dictation/finalize",&json!({"thread_id":id,"transcript":chunk["text"],"draft_selection":"CapturedSelection","draft_before":"Earlier","draft_after":"Later"}))).await;
    assert_eq!(finalized["text"], "ready");
    assert_eq!(uploads.load(Ordering::SeqCst), 1);
    let calls = cleanup.received();
    assert_eq!(calls.len(), 1);
    let prompt = serde_json::to_string(&calls[0].0.history().messages).unwrap();
    for value in [
        "raw recognized text",
        "CapturedSelection",
        "Earlier",
        "Later",
    ] {
        assert!(prompt.contains(value));
    }
    server.stop().await;
    peer.abort();
}
