use super::{CredentialRegistry, Server, data, response};
use serde_json::json;
use std::fs;

#[tokio::test]
async fn owner_themes_accept_comments_and_reject_non_theme_rules() {
    let dir = tempfile::tempdir().unwrap();
    let themes = dir.path().join("themes");
    fs::create_dir(&themes).unwrap();
    fs::write(
        themes.join("night.css"),
        "/* colors */ :root { --color: /* blue */ #123; }",
    )
    .unwrap();
    fs::write(
        themes.join("external.css"),
        ":root { --color: url(https://example.invalid/image); }",
    )
    .unwrap();
    fs::write(
        themes.join("unclosed.css"),
        ":root { --color: #123; } /* unclosed",
    )
    .unwrap();
    let server = Server::start(dir.path(), CredentialRegistry::open).await;
    let list = data(server.get("themes")).await;
    let ids = list["themes"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| row["id"].as_str().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(ids, ["core:light", "core:dark", "night"]);
    let css = response(server.get("themes/night")).await;
    let tag = css.headers()["etag"].clone();
    assert_eq!(css.headers()["content-type"], "text/css; charset=utf-8");
    let css = css.text().await.unwrap();
    assert!(css.contains("#123"));
    assert!(!css.contains("/*"));
    assert_eq!(
        server
            .get("themes/night")
            .header("if-none-match", tag)
            .send()
            .await
            .unwrap()
            .status(),
        304
    );
    for name in ["external", "unclosed"] {
        assert_eq!(
            server
                .get(&format!("themes/{name}"))
                .send()
                .await
                .unwrap()
                .status(),
            422
        );
    }
    server.stop().await;
}

#[tokio::test]
async fn owner_plugins_serve_versioned_assets_and_fence_settings() {
    let dir = tempfile::tempdir().unwrap();
    let plugin = dir.path().join("plugins/fixture");
    fs::create_dir_all(&plugin).unwrap();
    fs::write(plugin.join("plugin.toml"), "name='Fixture'\nversion='1'\nentry='main.mjs'\nslots=['dock-panel']\nsettings_schema='settings.json'\n").unwrap();
    fs::write(plugin.join("main.mjs"), "export function mount() {}\n").unwrap();
    fs::write(plugin.join("settings.json"), json!({"type":"object", "properties":{"label":{"type":"string"}}, "additionalProperties":false}).to_string()).unwrap();
    let server = Server::start(dir.path(), CredentialRegistry::open).await;
    let listed = data(server.get("plugins")).await;
    let item = &listed["plugins"][0];
    assert_eq!(item["id"], "fixture");
    let entry = item["entry_url"]
        .as_str()
        .unwrap()
        .strip_prefix("/api/v1/")
        .unwrap();
    let asset = response(server.get(entry)).await;
    assert_eq!(
        asset.headers()["cache-control"],
        "private, max-age=31536000, immutable"
    );
    assert_eq!(asset.text().await.unwrap(), "export function mount() {}\n");
    assert_eq!(
        server
            .get("plugins/fixture/assets/main.mjs?v=wrong")
            .send()
            .await
            .unwrap()
            .status(),
        404
    );
    let url = "plugins/fixture/settings";
    let write = |revision, settings| {
        server
            .client
            .put(server.url(url))
            .bearer_auth(&server.file.api_key)
            .json(&json!({"expected_revision":revision,"settings":settings}))
    };
    assert_eq!(data(server.get(url)).await["revision"], 0);
    assert_eq!(
        write(0, json!({"label":42})).send().await.unwrap().status(),
        422
    );
    assert_eq!(
        data(write(0, json!({"label":"hello"}))).await["revision"],
        1
    );
    assert_eq!(
        write(0, json!({"label":"stale"}))
            .send()
            .await
            .unwrap()
            .status(),
        409
    );
    assert_eq!(
        data(server.get(url)).await["settings"],
        json!({"label":"hello"})
    );
    server.stop().await;
}
