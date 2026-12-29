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
    fs::create_dir(dir.path().join("models")).unwrap();
    fs::write(
        dir.path().join("models/example.yaml"),
        format!("model: example\nauth:\n  kind: copilot_subscription\n  account_id: {id}\n"),
    )
    .unwrap();
    let server = Server::start(dir.path(), open).await;
    let catalog = data(server.post("models/discover", &json!({"model_id":"example"}))).await;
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
