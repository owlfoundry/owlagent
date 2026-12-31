use super::{CredentialRegistry, Server, data, json, sharing::Guest};
#[cfg(unix)]
use super::{Socket, recv, send};
use reqwest::Method;
use serde_json::Value;
use std::{fs, path::Path, process::Command};

fn workspace(dir: &Path) -> std::path::PathBuf {
    let workspace = dir.join("workspace");
    fs::create_dir(&workspace).unwrap();
    fs::write(
        dir.join("owlagent.yaml"),
        json!({"projects":{"host":{"roots":[workspace]}}}).to_string(),
    )
    .unwrap();
    workspace
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn file_fences_upload_download_headers_and_guest_authority() {
    let dir = tempfile::tempdir().unwrap();
    let workspace = workspace(dir.path());
    let file = workspace.join("note.txt");
    fs::write(&file, "initial").unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&file, fs::Permissions::from_mode(0o755)).unwrap();
    }
    let server = Server::start(dir.path(), CredentialRegistry::open).await;
    let listed = data(server.get("host/files").query(&[("path", &workspace)])).await;
    assert_eq!(listed["entries"][0]["kind"], "file");
    let current = data(server.get("host/files/content").query(&[("path", &file)])).await;
    assert_eq!(current["text"], "initial");
    let write = server
        .client
        .put(server.url("host/files/content"))
        .bearer_auth(&server.file.api_key)
        .json(&json!({"path":file,"text":"replacement","expected_revision":current["revision"]}));
    assert_eq!(
        write.try_clone().unwrap().send().await.unwrap().status(),
        200
    );
    assert_eq!(write.send().await.unwrap().status(), 409);
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            fs::metadata(&file).unwrap().permissions().mode() & 0o777,
            0o755
        );
    }
    let protected = dir.path().join("data/runtime.json");
    let escape = workspace.join("out");
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(protected, &escape).unwrap();
        assert_eq!(
            server
                .get("host/files/content")
                .query(&[("path", &escape)])
                .send()
                .await
                .unwrap()
                .status(),
            403
        );
    }
    #[cfg(windows)]
    drop((protected, escape));
    let deployed = workspace.join("preview.pdf");
    fs::write(&deployed, "%PDF-1.7\nverified bytes").unwrap();
    let offer = data(server.post("host/files/download", &json!({"path":deployed}))).await;
    let url = format!("{}{}", server.file.url, offer["url"].as_str().unwrap());
    let response = server
        .client
        .get(&url)
        .bearer_auth(&server.file.api_key)
        .header("Range", "bytes=0-3")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 206);
    assert_eq!(response.headers()["content-type"], "application/pdf");
    assert_eq!(response.headers()["content-disposition"], "inline");
    assert_eq!(response.headers()["x-frame-options"], "SAMEORIGIN");
    assert_eq!(
        response.headers()["content-security-policy"],
        "sandbox; default-src 'none'; object-src 'self'; frame-ancestors 'self'"
    );
    assert_eq!(response.bytes().await.unwrap(), "%PDF");
    let head = server
        .client
        .head(url)
        .bearer_auth(&server.file.api_key)
        .send()
        .await
        .unwrap();
    assert_eq!(head.headers()["content-length"], "23");
    assert!(head.bytes().await.unwrap().is_empty());
    for name in ["attack.svg", "attack.html", "attack.js", "not-really.pdf"] {
        let path = workspace.join(name);
        fs::write(&path, "<svg onload='alert(1)'></svg>").unwrap();
        let offer = data(server.post("host/files/download", &json!({"path":path}))).await;
        let response = server
            .client
            .get(format!(
                "{}{}",
                server.file.url,
                offer["url"].as_str().unwrap()
            ))
            .bearer_auth(&server.file.api_key)
            .send()
            .await
            .unwrap();
        assert_eq!(
            response.headers()["content-type"],
            "application/octet-stream"
        );
        assert_eq!(response.headers()["content-disposition"], "attachment");
        assert_eq!(
            response.headers()["content-security-policy"],
            "sandbox; default-src 'none'"
        );
    }
    let upload = workspace.join("upload.bin");
    let offer = data(server.post("host/files/upload", &json!({"path":upload}))).await;
    let url = format!("{}{}", server.file.url, offer["url"].as_str().unwrap());
    let req = server
        .client
        .put(&url)
        .bearer_auth(&server.file.api_key)
        .body(vec![0, 1, 2]);
    assert_eq!(req.try_clone().unwrap().send().await.unwrap().status(), 200);
    assert_eq!(req.send().await.unwrap().status(), 409);
    assert_eq!(fs::read(upload).unwrap(), [0, 1, 2]);
    let current = data(server.get("host/files/content").query(&[("path", &file)])).await;
    let offer = data(server.post(
        "host/files/upload",
        &json!({"path":file,"expected_revision":current["revision"]}),
    ))
    .await;
    let overwrite_url = format!("{}{}", server.file.url, offer["url"].as_str().unwrap());
    let uploaded = server
        .client
        .put(overwrite_url)
        .bearer_auth(&server.file.api_key)
        .body(vec![3, 4, 5])
        .send()
        .await
        .unwrap();
    assert_eq!(uploaded.status(), 200);
    assert_eq!(fs::read(&file).unwrap(), [3, 4, 5]);
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            fs::metadata(&file).unwrap().permissions().mode() & 0o777,
            0o755
        );
    }
    let guest = Guest::new(&server, "project", "host", "prompt").await;
    for (method, suffix) in [
        (Method::GET, "host/files"),
        (Method::GET, "host/git/status"),
        (Method::POST, "host/pty"),
        (Method::GET, "computer/config"),
        (Method::GET, "browsers/attach"),
        (Method::GET, "devices/ws"),
        (Method::POST, "envd/reinstall"),
    ] {
        assert_eq!(
            guest
                .request(&server, method.clone(), suffix)
                .send()
                .await
                .unwrap()
                .status(),
            403,
            "scoped {suffix}"
        );
        assert_eq!(
            server
                .client
                .request(method, server.url(suffix))
                .header("Cookie", &guest.cookie)
                .send()
                .await
                .unwrap()
                .status(),
            403,
            "owner {suffix}"
        );
    }
    assert_eq!(
        server
            .client
            .put(&url)
            .header("Cookie", &guest.cookie)
            .body("other")
            .send()
            .await
            .unwrap()
            .status(),
        403
    );
    server.stop().await;
}

#[tokio::test]
async fn disabled_host_sharing_and_explicit_envd_binary() {
    let dir = tempfile::tempdir().unwrap();
    let binary = dir.path().join("operator-runtime");
    fs::write(&binary, "do not replace").unwrap();
    fs::write(
        dir.path().join("owlagent.yaml"),
        json!({"envd":{"binary":binary}}).to_string(),
    )
    .unwrap();
    let server = Server::launch(dir.path(), CredentialRegistry::open, None, false).await;
    for (method, path) in [
        (Method::GET, "host/files"),
        (Method::GET, "host/git/status"),
        (Method::POST, "host/pty"),
        (Method::PUT, "transfer/any"),
        (Method::GET, "computer/config"),
        (Method::GET, "browsers/attach"),
        (Method::POST, "browsers/%64esktop/takeover"),
    ] {
        let result = server
            .client
            .request(method, server.url(path))
            .bearer_auth(&server.file.api_key)
            .send()
            .await
            .unwrap();
        assert_eq!(result.status(), 403, "{path}");
        assert_eq!(
            result.json::<Value>().await.unwrap()["code"],
            "computer_sharing_disabled"
        );
    }
    assert_eq!(
        server
            .post("envd/reinstall", &json!({}))
            .send()
            .await
            .unwrap()
            .status(),
        409
    );
    assert_eq!(fs::read_to_string(&binary).unwrap(), "do not replace");
    server.stop().await;
}

fn git(root: &Path, args: &[&str]) {
    let output = Command::new("git")
        .current_dir(root)
        .args(args)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[tokio::test]
async fn host_git_reports_real_index_and_committed_diff() {
    let dir = tempfile::tempdir().unwrap();
    let root = workspace(dir.path());
    git(&root, &["init", "-b", "main"]);
    git(&root, &["config", "user.email", "fixture@example.invalid"]);
    git(&root, &["config", "user.name", "Fixture"]);
    fs::write(root.join("test.txt"), "first\n").unwrap();
    git(&root, &["add", "test.txt"]);
    git(&root, &["commit", "-m", "first"]);
    fs::write(root.join("test.txt"), "second\n").unwrap();
    let server = Server::start(dir.path(), CredentialRegistry::open).await;
    let changes = || server.get("host/git/status").query(&[("root", &root)]);
    let initial = data(changes()).await;
    assert_eq!(initial["branch"], "main");
    assert_eq!(initial["changes"][0]["path"], "test.txt");
    let after = data(server.post("host/git/mutate", &json!({"action":"stage","root":root,"paths":["test.txt"],"expected_revision":initial["revision"]}))).await;
    assert_ne!(initial["revision"], after["revision"]);
    let staged = data(
        server
            .get("host/git/diff")
            .query(&[("root", root.to_str().unwrap()), ("axis", "staged")]),
    )
    .await;
    assert!(staged["text"].as_str().unwrap().contains("+second"));
    assert_eq!(server.post("host/git/mutate", &json!({"action":"commit","root":root,"message":"second","expected_revision":initial["revision"]})).send().await.unwrap().status(), 409);
    data(server.post("host/git/mutate", &json!({"action":"commit","root":root,"message":"second","expected_revision":after["revision"]}))).await;
    let diff = data(server.get("host/git/diff").query(&[
        ("root", root.to_str().unwrap()),
        ("axis", "committed"),
        ("base", "HEAD~1"),
    ]))
    .await;
    assert!(diff["text"].as_str().unwrap().contains("-first"));
    server.stop().await;
}

#[cfg(unix)]
async fn frame(socket: &mut Socket, condition: impl Fn(&Value) -> bool) -> Value {
    loop {
        let event = recv(socket).await;
        if condition(&event) {
            return event;
        }
    }
}

#[cfg(unix)]
#[tokio::test]
async fn host_pty_has_one_fenced_writer_and_retains_output_after_disconnect() {
    use base64::{Engine as _, engine::general_purpose::STANDARD};
    use tokio_tungstenite::tungstenite::client::IntoClientRequest;
    let dir = tempfile::tempdir().unwrap();
    let root = workspace(dir.path());
    let server = Server::start(dir.path(), CredentialRegistry::open).await;
    let opened = data(server.post("host/pty", &json!({"cwd":root,"rows":25,"cols":80}))).await;
    let path = format!("host/pty/{}/ws", opened["id"].as_str().unwrap());
    let mut first = server.ws(&path).await;
    let mut second = server.ws(&path).await;
    send(&mut first, json!({"type":"control"})).await;
    let epoch =
        frame(&mut first, |event| event["controlling"] == true).await["control_epoch"].clone();
    send(&mut second, json!({"type":"control"})).await;
    let next =
        frame(&mut second, |event| event["controlling"] == true).await["control_epoch"].clone();
    assert_ne!(epoch, next);
    send(
        &mut first,
        json!({"type":"input","control_epoch":epoch,"text":"false\n"}),
    )
    .await;
    assert_eq!(
        frame(&mut first, |event| event["type"] == "error").await["code"],
        "control_conflict"
    );
    send(
        &mut second,
        json!({"type":"input","control_epoch":next,"text":"printf '%s%s\\n' owl replay\n"}),
    )
    .await;
    let output = |event: &Value| {
        event["data"].as_str().is_some_and(|s| {
            STANDARD
                .decode(s)
                .is_ok_and(|b| String::from_utf8_lossy(&b).contains("owlreplay"))
        })
    };
    frame(&mut second, output).await;
    drop((first, second));
    let mut observer = server.ws(&path).await;
    frame(&mut observer, output).await;
    drop(observer);
    let pty = data(server.get("host/pty")).await;
    assert_eq!(pty[0]["id"], opened["id"]);
    let id = opened["id"].as_str().unwrap();
    assert_eq!(
        server
            .client
            .delete(server.url(&format!("host/pty/{id}")))
            .bearer_auth(&server.file.api_key)
            .send()
            .await
            .unwrap()
            .status(),
        204
    );
    assert_eq!(data(server.get("host/pty")).await, json!([]));
    let mut upgrade = server
        .url(&path)
        .replacen("http:", "ws:", 1)
        .into_client_request()
        .unwrap();
    upgrade.headers_mut().insert(
        "Authorization",
        format!("Bearer {}", server.file.api_key).parse().unwrap(),
    );
    assert!(matches!(tokio_tungstenite::connect_async(upgrade).await,
        Err(tokio_tungstenite::tungstenite::Error::Http(response)) if response.status() == 404));
    server.stop().await;
}
