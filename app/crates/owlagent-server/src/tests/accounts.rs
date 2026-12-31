use super::{CredentialRegistry, Server, data, invalidation};
use crate::credentials::store::Account;
use axum::{
    Json, Router,
    routing::{get, post},
};
use owlagent::model::oauth::{
    AtomicRecord, AtomicStore, OAuthClient, Reservation, Resolution, SingleOwnerStore, Version,
};
use serde_json::json;
use std::fs;
use uuid::Uuid;

#[tokio::test]
async fn device_grant_discovery_and_reservation_survive_restart() {
    let dir = tempfile::tempdir().unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let provider=Router::new()
        .route("/login/device/code",post(async||Json(json!({"device_code":"secret-device","user_code":"ABC-DEF","verification_uri":"https://github.com/login/device","expires_in":300,"interval":1}))))
        .route("/login/oauth/access_token",post(async||Json(json!({"access_token":"secret-access","refresh_token":"secret-refresh","expires_in":3600,"refresh_token_expires_in":7200}))))
        .route("/user",get(async||Json(json!({"login":"alice"}))))
        .route("/models",get(async|h:axum::http::HeaderMap|{assert!(h["authorization"].to_str().unwrap().ends_with("secret-access"));Json(json!({"data":[{"id":"example","supported_endpoints":["/chat/completions"]}]}))}));
    let fixture = tokio::spawn(async move { axum::serve(listener, provider).await.unwrap() });
    let open = move |root: &std::path::Path| {
        CredentialRegistry::with_client(root, OAuthClient::loopback(addr).unwrap())
    };
    let server = Server::start(dir.path(), open).await;
    let mut ws = server.summary().await;
    server.vault("example", "secret-key").await;
    assert_eq!(
        data(server.get("auth/keys/example")).await,
        json!({"configured":true})
    );
    assert_eq!(invalidation(&mut ws, "account").await, "example");
    let challenge = data(server.post(
        "auth/login/copilot_subscription",
        &json!({"flow":"device_code"}),
    ))
    .await;
    assert_eq!(challenge["user_code"], "ABC-DEF");
    let session = invalidation(&mut ws, "account").await;
    assert_eq!(challenge["session_id"], session);
    let grant = data(server.get(&format!(
        "auth/login/sessions/{}",
        session.as_str().unwrap()
    )))
    .await;
    assert_eq!(grant["status"], "complete");
    let id = grant["account_id"].as_str().unwrap();
    let accounts = data(server.get("auth/accounts")).await;
    assert_eq!(accounts["accounts"][0]["account_id"], id);
    for reply in [&challenge, &grant, &accounts] {
        assert!(!reply.to_string().contains("secret-"));
    }
    server.stop().await;
    let server = Server::start(dir.path(), open).await;
    let catalog = data(server.post("models/discover", &json!({"provider_id":"copilot"}))).await;
    assert_eq!(catalog["models"][0]["id"], "example");
    server.stop().await;
    fixture.abort();
    let root = dir.path().join("data");
    let bytes = fs::read(root.join("state.db")).unwrap();
    assert!(!String::from_utf8_lossy(&bytes).contains("secret-"));
    let path = root.join(format!("auth/oauth/{id}.json"));
    #[cfg(unix)]
    for file in [
        path.clone(),
        root.join("auth/api_keys.json"),
        root.join("auth/oauth_accounts.json"),
    ] {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            fs::metadata(file).unwrap().permissions().mode() & 0o777,
            0o600
        );
    }
    verify_reservation(path).await;
}
async fn verify_reservation(path: std::path::PathBuf) {
    let file = Account::open(path.clone()).unwrap();
    let scope = file.scope();
    let credentials = file.load(&scope).await.unwrap();
    file.save(&credentials).await.unwrap();
    let AtomicRecord::Current { revision, .. } = file.read(&scope).await.unwrap() else {
        panic!("current grant")
    };
    let generation = credentials.generation();
    let reservation = Reservation {
        scope: scope.clone(),
        generation,
        operation: Uuid::new_v4(),
        reserved_revision: Uuid::new_v4(),
    };
    assert!(
        file.reserve(
            Version {
                generation,
                revision
            },
            &reservation
        )
        .await
        .unwrap()
    );
    drop(file);
    let file = Account::open(path).unwrap();
    assert!(file.load(&scope).await.is_err());
    assert!(
        matches!(file.read(&scope).await.unwrap(),AtomicRecord::Reserved(r) if r.operation==reservation.operation)
    );
    assert!(
        file.resolve(&reservation, Resolution::ReleaseNotDispatched)
            .await
            .unwrap()
    );
    assert!(
        !file
            .resolve(&reservation, Resolution::Retire)
            .await
            .unwrap()
    );
    assert_eq!(credentials, file.load(&scope).await.unwrap());
}

pub(super) fn chat_reply(
    delta: serde_json::Value,
    reason: &str,
) -> impl axum::response::IntoResponse {
    let chunk = |delta, finish_reason| {
        json!({
            "id":"fixture-completion", "object":"chat.completion.chunk", "created":1, "model":"example",
            "choices":[{"index":0,"delta":delta,"finish_reason":finish_reason}]
        })
    };
    (
        [("content-type", "text/event-stream")],
        format!(
            "data: {}\n\ndata: {}\n\ndata: [DONE]\n\n",
            chunk(delta, json!(null)),
            chunk(json!({}), json!(reason))
        ),
    )
}

#[tokio::test]
async fn control_preview_and_rolled_back_creation_do_not_assign_pool_accounts() {
    let dir = tempfile::tempdir().unwrap();
    let registry = CredentialRegistry::with_client(
        &dir.path().join("data"),
        OAuthClient::loopback("127.0.0.1:1".parse().unwrap()).unwrap(),
    )
    .unwrap();
    let alice = registry.fixture_copilot("alice").unwrap();
    let bob = registry.fixture_copilot("bob").unwrap();
    fs::write(dir.path().join("owlagent.yaml"), json!({
        "pricing":{"auto_refresh":false},
        "defaults":{"model":"copilot/example"},
        "providers":{"copilot":{"kind":"copilot","strategy":"round_robin","accounts":[alice,bob]}}
    }).to_string()).unwrap();
    let (server, app) = Server::inspected_with(dir.path(), move |_| Ok(registry)).await;
    let snapshot = app.config.borrow().clone();
    let bind = |id: &str| {
        app.credentials
            .model(
                &snapshot.resolved.root,
                "copilot/example",
                &owlagent::ThreadId::new(id),
            )
            .unwrap()[0]
            .adapter()
            .profile()
            .route
            .origin
            .account
            .clone()
            .unwrap()
    };
    // After each operation a fresh Thread must still get Alice, and the inspected
    // identity must get Bob, not a sticky assignment left behind by validation.
    let preview = data(server.get("models/controls")).await;
    assert_eq!(preview["controls"]["thinking"]["available"], true);
    assert_eq!(bind("first"), "alice");
    assert_eq!(bind("new"), "bob");

    let invalid = "thread_11111111111111111111111111111111";
    let rejected = server
        .post(
            "threads",
            &json!({
                "thread_id": invalid, "config_patch":{"model_controls":{"fast":"on"}}
            }),
        )
        .send()
        .await
        .unwrap();
    assert_eq!(rejected.status(), 422);
    assert_eq!(bind("second"), "alice");
    assert_eq!(bind(invalid), "bob");

    let stale = "thread_22222222222222222222222222222222";
    let conflict = server
        .post(
            "threads",
            &json!({
                "thread_id": stale, "config_patch":{"model_controls":{"thinking":"medium"}},
                "consume_draft_scope":{"scope_key":"new:","draft_id":"stale"}
            }),
        )
        .send()
        .await
        .unwrap();
    assert_eq!(conflict.status(), 409);
    assert_eq!(bind("third"), "alice");
    assert_eq!(bind(stale), "bob");
    assert_eq!(bind("first"), "alice");
    drop(app);
    server.stop().await;
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "one provider fixture verifies both approval and offline cancellation"
)]
async fn pending_approval_retains_its_cut_when_the_subscription_primary_is_paused() {
    let dir = tempfile::tempdir().unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let registry = CredentialRegistry::with_client(
        &dir.path().join("data"),
        OAuthClient::loopback(addr).unwrap(),
    )
    .unwrap();
    let alice = registry.fixture_copilot("alice").unwrap();
    let bob = registry.fixture_copilot("bob").unwrap();
    fs::write(dir.path().join("owlagent.yaml"), serde_json::to_vec(&json!({
        "pricing":{"auto_refresh":false},
        "defaults":{"model":"copilot/example"},
        "providers":{"copilot":{"kind":"copilot","accounts":[alice,bob]}},
        "agents":{"default":{"private_network_access":"allow_local","tool_permissions":{"tool/native/note_write":"ask"}}},
    })).unwrap()).unwrap();
    let (wire, mut observed) = tokio::sync::mpsc::unbounded_channel();
    let peer = Router::new().route("/chat/completions", post(async move |h:axum::http::HeaderMap, Json(body): Json<serde_json::Value>| {
        let account = h["authorization"].to_str().unwrap().to_owned();
        wire.send((account.clone(), body.clone())).unwrap();
        if account.ends_with("fixture-alice") {
            chat_reply(json!({"role":"assistant", "tool_calls":[{"index":0,"id":"write-call","type":"function",
                "function":{"name":"note_write","arguments":"{\"key\":\"approved\",\"value\":\"once\"}"}}]}), "tool_calls")
        } else {
            assert!(account.ends_with("fixture-bob"));
            chat_reply(json!({"role":"assistant","content":"fallback answer"}), "stop")
        }
    }));
    let fixture = tokio::spawn(async move { axum::serve(listener, peer).await.unwrap() });
    let server = Server::start(dir.path(), move |_| Ok(registry)).await;
    let start_waiting = async || {
        let thread = data(server.post("threads", &json!({}))).await;
        let thread = thread["thread_id"].as_str().unwrap().to_owned();
        let mut focus = server.focus(&thread).await;
        let run = data(server.post(
            &format!("threads/{thread}/runs"),
            &json!({"parts":["Request a note"]}),
        ))
        .await;
        let (_, waiting) = super::segment(&mut focus, "waiting_approval").await;
        (
            thread,
            run["run_id"].as_str().unwrap().to_owned(),
            focus,
            waiting,
        )
    };
    let (thread, run, mut focus, waiting) = start_waiting().await;
    let (other, other_run, mut other_focus, _) = start_waiting().await;
    for _ in 0..2 {
        assert!(observed.try_recv().unwrap().0.ends_with("fixture-alice"));
    }
    let pause = async |id: &str| {
        data(
            server
                .client
                .patch(server.url(&format!("auth/accounts/{id}")))
                .bearer_auth(&server.file.api_key)
                .json(&json!({"enabled":false})),
        )
        .await
    };
    assert_eq!(pause(&alice).await["enabled"], false);
    data(server.post(&format!("threads/{thread}/runs/{run}/approvals"), &json!({
        "expected_cut_id":waiting["latest_cut_id"], "expected_approval_revision":waiting["approval_revision"], "decision":"approve"
    }))).await;
    super::segment(&mut focus, "completed").await;
    let (account, request) = observed.try_recv().unwrap();
    assert!(account.ends_with("fixture-bob"));
    assert!(
        request["messages"]
            .as_array()
            .unwrap()
            .iter()
            .any(|message| message["role"] == "tool")
    );
    assert_eq!(
        data(server.get(&format!("threads/{thread}/work"))).await["notes"]["approved"],
        "once"
    );
    assert_eq!(pause(&bob).await["enabled"], false);
    assert_eq!(
        server
            .post(
                &format!("threads/{other}/runs/{other_run}/cancel"),
                &json!({})
            )
            .send()
            .await
            .unwrap()
            .status(),
        202
    );
    super::segment(&mut other_focus, "cancelled").await;
    assert!(observed.try_recv().is_err());
    assert_eq!(
        data(server.get(&format!("threads/{other}/work"))).await["notes"],
        json!({})
    );
    server.stop().await;
    fixture.abort();
}
