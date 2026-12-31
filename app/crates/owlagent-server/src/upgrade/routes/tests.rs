use super::*;
use crate::{ManagedStartup, Options, WorkerCommand, serve_managed};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use owlagent_protocol::Supervisor;
use ring::{
    rand::SystemRandom,
    signature::{Ed25519KeyPair, KeyPair as _},
};
use serde_json::json;
use std::{fs, sync::Arc, time::Duration};
use tokio::{net::TcpListener, sync::Barrier, time::timeout};

const LIMIT: Duration = Duration::from_secs(15);

async fn mirror() -> (String, [u8; 32], tokio::task::JoinHandle<()>) {
    let version = "0.0.1";
    let target = env!("OWLAGENT_TARGET");
    let suffix = if cfg!(windows) { "zip" } else { "tar.gz" };
    let bytes = serde_json::to_vec(&json!({
        "schema": 1, "product": "owlagent", "tag": "app-v0.0.1", "version": version,
        "protocol_version": owlagent_protocol::VERSION, "breaking": false,
        "min_auto_upgrade_from": "0.0.0-dev",
        "targets": [{"target": target, "archive_name": format!("owlagent-{version}-{target}.{suffix}"),
                     "size": 1, "sha256": "a".repeat(64)}],
    })).unwrap();
    let key = Ed25519KeyPair::generate_pkcs8(&SystemRandom::new()).unwrap();
    let key = Ed25519KeyPair::from_pkcs8(key.as_ref()).unwrap();
    let signature = json!({ "schema": 1, "signatures": [{
        "key_id": "test", "sig_b64": STANDARD.encode(key.sign(&bytes).as_ref())
    }] });
    let both = Arc::new(Barrier::new(2));
    let routes = Router::new()
        .route(
            "/app-v0.0.1/release-manifest.json",
            get(move || {
                let both = Arc::clone(&both);
                let bytes = bytes.clone();
                async move {
                    both.wait().await;
                    bytes
                }
            }),
        )
        .route(
            "/app-v0.0.1/release-manifest.sig",
            get(move || async move { Json(signature) }),
        );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/", listener.local_addr().unwrap());
    let task = tokio::spawn(async move { axum::serve(listener, routes).await.unwrap() });
    (url, key.public_key().as_ref().try_into().unwrap(), task)
}

#[tokio::test]
async fn update_routes_authenticate_requests_and_allow_overlapping_checks() {
    let dir = tempfile::tempdir().unwrap();
    let exe = dir.path().join("owlagent");
    fs::write(&exe, b"test installation").unwrap();
    let install = Install {
        root: dir.path().join("data"),
        config: dir.path().join("owlagent.yaml"),
        state: dir.path().join("state"),
        exe,
        key_file: None,
        remote: false,
    }
    .normalize()
    .unwrap();
    let (mirror, pubkey, mirror_task) = mirror().await;
    let release = crate::upgrade::TestDistribution::new(
        &mirror,
        &mirror,
        &mirror,
        [("test".into(), pubkey)].into(),
    )
    .unwrap();
    let (ready, addr) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(serve_managed(
        Options {
            root: install.root.clone(),
            config: install.config.clone(),
            bind: "127.0.0.1:0".parse().unwrap(),
            child: true,
            key: Some("test-key".into()),
            skip_permissions: false,
            share_computer: true,
            worker: WorkerCommand {
                program: std::env::current_exe().unwrap(),
                args: vec![],
            },
            ready: Some(ready),
        },
        ManagedStartup {
            install: install.clone(),
            supervisor: Some(Supervisor::Detached),
            trial: None,
            probation_oneshot: false,
            distribution: Some(release),
        },
    ));
    let origin = format!("http://{}", timeout(LIMIT, addr).await.unwrap().unwrap());
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(LIMIT)
        .build()
        .unwrap();
    assert_rejected_update_requests(&client, &origin).await;
    let update = format!("{origin}/api/v1/update");
    let writer = install.update_lock().unwrap();
    let request = || {
        client
            .get(&update)
            .bearer_auth("test-key")
            .query(&[("version", "app-v0.0.1"), ("source", "mirror")])
            .send()
    };
    let (first, second) = tokio::join!(request(), request());
    for response in [first, second] {
        let body = response
            .unwrap()
            .error_for_status()
            .unwrap()
            .json::<UpdateCheck>()
            .await
            .unwrap();
        assert_eq!(body.version, "0.0.1");
        assert!(body.available);
    }
    drop(writer);
    let status = client
        .get(format!("{origin}/api/v1/status"))
        .bearer_auth("test-key")
        .send()
        .await
        .unwrap()
        .json::<owlagent_protocol::Status>()
        .await
        .unwrap();
    client
        .post(format!("{origin}/api/v1/daemon/shutdown"))
        .bearer_auth("test-key")
        .json(&json!({"expected_instance_id": status.instance_id}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    timeout(LIMIT, server).await.unwrap().unwrap().unwrap();
    mirror_task.abort();
}

async fn assert_rejected_update_requests(client: &reqwest::Client, origin: &str) {
    let update = format!("{origin}/api/v1/update");
    let txn = format!("{update}/{}", Uuid::new_v4());
    let input = json!({"confirm": true, "expected_instance_id": "not-this-daemon"});
    for uri in [&update, &txn] {
        assert_eq!(
            client.get(uri).send().await.unwrap().status(),
            StatusCode::UNAUTHORIZED
        );
    }
    assert_eq!(
        client
            .get(txn)
            .bearer_auth("test-key")
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        client
            .post(&update)
            .json(&input)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );
    let post = || client.post(&update).bearer_auth("test-key").json(&input);
    for request in [
        post(),
        post().header("Origin", origin),
        post()
            .header("Origin", "https://different.example")
            .header("X-OwlAgent-Csrf", "1"),
        post()
            .header("Origin", origin)
            .header("X-OwlAgent-Csrf", "1")
            .header("Forwarded", "for=127.0.0.1"),
    ] {
        assert_eq!(
            request.send().await.unwrap().status(),
            StatusCode::FORBIDDEN
        );
    }
}
