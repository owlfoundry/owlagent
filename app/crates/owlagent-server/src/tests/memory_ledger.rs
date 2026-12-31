use super::{CredentialRegistry, Server, data, json};
use reqwest::{Method, StatusCode};

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "exercise one file across its CAS, restore, and delete lifecycle"
)]
async fn memory_owner_cas_restores_and_guest_cannot_observe_hidden_threads() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::start(dir.path(), CredentialRegistry::open).await;
    let scopes = data(server.get("memory/scopes")).await;
    let id = scopes
        .as_array()
        .unwrap()
        .iter()
        .find(|scope| scope["scope"] == "global")
        .unwrap()["observation_thread_id"]
        .as_str()
        .unwrap();
    assert!(!data(server.get("threads")).await.to_string().contains(id));
    assert_eq!(
        server
            .get(&format!("threads/{id}"))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::NOT_FOUND
    );
    assert!(
        server
            .post(
                &format!("threads/{id}/runs"),
                &json!({"parts":[{"type":"text","text":"Do not run"}]})
            )
            .send()
            .await
            .unwrap()
            .status()
            .is_client_error()
    );
    let root = data(server.post("threads", &json!({"title":"Owner Thread"}))).await;
    let guest = super::sharing::Guest::new(
        &server,
        "thread",
        root["thread_id"].as_str().unwrap(),
        "view",
    )
    .await;
    let response = guest
        .request(&server, Method::GET, "memory/scopes")
        .send()
        .await
        .unwrap();
    assert!(matches!(
        response.status(),
        StatusCode::FORBIDDEN | StatusCode::NOT_FOUND
    ));
    assert_eq!(
        server
            .client
            .get(server.url("memory/scopes"))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::FORBIDDEN
    );

    let write = |expected: serde_json::Value, text| {
        server
            .client
            .put(server.url("memory/global/files"))
            .bearer_auth(&server.file.api_key)
            .json(&json!({"path":"topic.md","expected_version":expected,"text":text}))
    };
    let original = data(write(serde_json::Value::Null, "first")).await;
    let update = |text| write(original["version"].clone(), text).send();
    let (a, b) = tokio::join!(update("second"), update("other"));
    let (a, b) = (a.unwrap(), b.unwrap());
    let (winner, loser) = if a.status().is_success() {
        (a, b)
    } else {
        (b, a)
    };
    assert_eq!(loser.status(), StatusCode::CONFLICT);
    let current: serde_json::Value = winner.error_for_status().unwrap().json().await.unwrap();
    let revisions = data(server.get("memory/global/revisions?path=topic.md")).await;
    assert_eq!(revisions["items"].as_array().unwrap().len(), 2);
    assert_eq!(revisions["items"][0]["prior_version"], original["version"]);
    let old = &revisions["items"][1];
    let restored = data(server.post(
        "memory/global/restore",
        &json!({"path":"topic.md","revision":old["seq"],"expected_version":current["version"]}),
    ))
    .await;
    assert_eq!(restored["version"], original["version"]);
    assert_eq!(restored["text"], "first");
    let history = data(server.get("memory/global/history?limit=1")).await;
    assert_eq!(history["items"][0]["operation"], "owner_restore");
    assert!(history["next_cursor"].is_i64());
    let mut summary = server.summary().await;
    let remove = || {
        server
            .client
            .delete(server.url("memory/global/files"))
            .bearer_auth(&server.file.api_key)
            .query(&[("path", "topic.md")])
    };
    assert_eq!(
        remove()
            .query(&[("expected_version", current["version"].as_str().unwrap())])
            .send()
            .await
            .unwrap()
            .status(),
        409
    );
    assert_eq!(remove().send().await.unwrap().status(), 204);
    assert_eq!(super::invalidation(&mut summary, "memory").await, "global");
    let deleted = data(server.get("memory/global/revisions?path=topic.md&limit=1")).await;
    assert_eq!(deleted["items"][0]["prior_version"], original["version"]);
    assert!(deleted["items"][0]["version"].is_null());
    drop(summary);
    server.stop().await;
}

#[tokio::test]
async fn daily_usage_is_zero_filled_and_recent_keeps_its_array() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::start(dir.path(), CredentialRegistry::open).await;
    let daily = data(server.get("usage?days=7")).await;
    assert_eq!(daily["daily"].as_array().unwrap().len(), 7);
    assert!(data(server.get("usage/recent")).await.is_array());
    assert_eq!(
        server.get("usage?days=8").send().await.unwrap().status(),
        StatusCode::UNPROCESSABLE_ENTITY
    );
    server.stop().await;
}
