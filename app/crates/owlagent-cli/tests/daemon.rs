use owlagent::harness::environment::{
    EnvironmentError, EnvironmentSource, FileOperation, FileRequest,
    direct_local::LocalEnvironmentSource,
};
use owlagent_protocol::{RuntimeFile, Status, Thread};
use owlagent_server::{Options, codeact::WorkerCommand, serve};
use reqwest::Client;
use serde_json::json;
use std::{
    fs,
    path::Path,
    process::{Command, Stdio},
    time::Duration,
};
use tokio_util::sync::CancellationToken;
const BIN: &str = env!("CARGO_BIN_EXE_owlagent");
fn cli(dir: &Path, args: &[&str]) -> Command {
    let mut c = Command::new(BIN);
    c.env_remove("OWLAGENT_API_KEY")
        .env_remove("OWLAGENT_DATA_ROOT")
        .env_remove("OWLAGENT_CONFIG")
        .arg("--config")
        .arg(dir.join("owlagent.yaml"))
        .args(args)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    c
}

fn run(dir: &Path, args: &[&str]) -> Vec<u8> {
    let out = cli(dir, args).output().unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    out.stdout
}

#[test]
fn eight_clients_share_one_instance_and_restart_keeps_threads() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let children: Vec<_> = (0..8)
        .map(|_| cli(dir, &["daemon", "status"]).spawn().unwrap())
        .collect();
    let statuses: Vec<Status> = children
        .into_iter()
        .map(|child| {
            let out = child.wait_with_output().unwrap();
            assert!(
                out.status.success(),
                "{}",
                String::from_utf8_lossy(&out.stderr)
            );
            serde_json::from_slice(&out.stdout).unwrap()
        })
        .collect();
    let file: RuntimeFile =
        serde_json::from_slice(&fs::read(dir.join("data/runtime.json")).unwrap()).unwrap();
    assert!(statuses.iter().all(|s| s.instance_id == file.instance_id));
    let thread: Thread =
        serde_json::from_slice(&run(dir, &["threads", "create", "--title", "a title"])).unwrap();
    let next: Status = serde_json::from_slice(&run(dir, &["daemon", "restart"])).unwrap();
    assert_ne!(next.instance_id, file.instance_id);
    let saved: Vec<Thread> = serde_json::from_slice(&run(dir, &["threads", "list"])).unwrap();
    run(dir, &["daemon", "stop"]);
    assert_eq!(saved.len(), 1);
    assert_eq!(saved[0].thread_id, thread.thread_id);
    assert_eq!(saved[0].title.as_deref(), Some("a title"));
    assert!(!dir.join("data/runtime.json").exists());
    assert!(dir.join("data/daemon.lock").exists());
}

#[test]
fn wildcard_needs_explicit_secret() {
    let tmp = tempfile::tempdir().unwrap();
    let out = cli(tmp.path(), &["server", "--host", "0.0.0.0", "--port", "0"])
        .output()
        .unwrap();
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("API key"));
}

async fn start(dir: &Path) -> (RuntimeFile, tokio::task::JoinHandle<anyhow::Result<()>>) {
    let root = dir.join("data");
    let file = root.join("runtime.json");
    let (tx, rx) = tokio::sync::oneshot::channel();
    let task = tokio::spawn(serve(Options {
        ready: Some(tx),
        config: dir.join("owlagent.yaml"),
        root,
        bind: "127.0.0.1:0".parse().unwrap(),
        child: false,
        key: Some("test-key".into()),
        skip_permissions: false,
        worker: WorkerCommand {
            program: BIN.into(),
            args: vec!["__codeact-worker".into()],
        },
    }));
    tokio::time::timeout(Duration::from_secs(5), rx)
        .await
        .unwrap()
        .unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(file.metadata().unwrap().permissions().mode() & 0o777, 0o600);
    }
    let discovery: RuntimeFile = serde_json::from_slice(&fs::read(file).unwrap()).unwrap();
    assert!(discovery.url.starts_with("http://127.0.0.1:"));
    (discovery, task)
}

async fn stop(runtime: &RuntimeFile, task: tokio::task::JoinHandle<anyhow::Result<()>>) {
    let endpoint = format!("{}/api/v1/daemon/shutdown", runtime.url);
    let shutdown = |id: &str| {
        Client::builder()
            .no_proxy()
            .build()
            .unwrap()
            .post(&endpoint)
            .bearer_auth(&runtime.api_key)
            .json(&json!({"expected_instance_id":id}))
            .send()
    };
    assert_eq!(shutdown("stale").await.unwrap().status(), 409);
    assert_eq!(shutdown(&runtime.instance_id).await.unwrap().status(), 202);
    tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn bearer_cookie_csrf_origin_and_host_guards() {
    let dir = tempfile::tempdir().unwrap();
    let (runtime, task) = start(dir.path()).await;
    let http = Client::builder().no_proxy().build().unwrap();
    let api = format!("{}/api/v1", runtime.url);
    let status = || http.get(format!("{api}/status"));
    assert_eq!(status().send().await.unwrap().status(), 401);
    assert_eq!(
        status().bearer_auth("wrong").send().await.unwrap().status(),
        401
    );
    assert_eq!(
        status()
            .bearer_auth("test-key")
            .header("Host", "untrusted.invalid")
            .send()
            .await
            .unwrap()
            .status(),
        403
    );
    for query in ["api_key=x", "%74oken=x"] {
        let result = http
            .get(format!("{api}/status?{query}"))
            .send()
            .await
            .unwrap();
        assert_eq!(result.status(), 400);
        assert_eq!(result.headers()["cache-control"], "no-store");
        assert!(result.headers().contains_key("content-security-policy"));
    }
    let new = || {
        http.post(format!("{api}/threads"))
            .json(&json!({"title":"Test"}))
    };
    check_thread_detail(&http, &api).await;
    let session = http
        .post(format!("{api}/auth/session"))
        .header("Origin", &runtime.url)
        .header("X-OwlAgent-Csrf", "1")
        .json(&json!({"api_key":"test-key"}))
        .send()
        .await
        .unwrap();
    assert_eq!(session.status(), 204);
    let cookie = session.headers()["set-cookie"].to_str().unwrap();
    assert!(cookie.contains("HttpOnly; SameSite=Lax; Path=/api"));
    let cookie = cookie.split(';').next().unwrap();
    let post = || new().header("Cookie", cookie);
    assert_eq!(
        post()
            .header("Origin", &runtime.url)
            .send()
            .await
            .unwrap()
            .status(),
        403
    );
    assert_eq!(
        post()
            .header("Origin", "https://other.invalid")
            .header("X-OwlAgent-Csrf", "1")
            .send()
            .await
            .unwrap()
            .status(),
        403
    );
    assert_eq!(
        post()
            .header("Origin", &runtime.url)
            .header("X-OwlAgent-Csrf", "1")
            .send()
            .await
            .unwrap()
            .status(),
        201
    );
    assert_eq!(
        http.post(format!("{api}/auth/logout"))
            .header("Cookie", cookie)
            .header("Origin", &runtime.url)
            .header("X-OwlAgent-Csrf", "1")
            .send()
            .await
            .unwrap()
            .status(),
        204
    );
    assert_eq!(
        status()
            .header("Cookie", cookie)
            .send()
            .await
            .unwrap()
            .status(),
        401
    );
    stop(&runtime, task).await;
}

#[tokio::test]
async fn daemon_guards_direct_local_reads() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("data");
    let (runtime, task) = start(dir.path()).await;
    let path = root.to_str().unwrap();
    let token = CancellationToken::new();
    let execution = LocalEnvironmentSource::new(path, path, None)
        .unwrap()
        .ensure_ready(None, token.clone())
        .await
        .unwrap()
        .open(token.clone())
        .await
        .unwrap();
    for name in ["state.db", "runtime.json", "state.db-wal"] {
        let request = FileRequest {
            path: root.join(name).to_str().unwrap().into(),
            operation: FileOperation::Read {
                offset: 0,
                limit: 32,
            },
        };
        assert!(
            matches!(
                execution.files(request, token.clone()).await,
                Err(EnvironmentError::Denied)
            ),
            "{name}"
        );
    }
    stop(&runtime, task).await;
}

async fn check_thread_detail(http: &Client, api: &str) {
    let created: Thread = http
        .post(format!("{api}/threads"))
        .json(&json!({"title":"created"}))
        .bearer_auth("test-key")
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let detail: Thread = http
        .get(format!("{api}/threads/{}", created.thread_id))
        .bearer_auth("test-key")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(detail.thread_id, created.thread_id);
}
