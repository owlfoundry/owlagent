use axum::{
    Router,
    body::Bytes,
    extract::State,
    http::{StatusCode, Uri},
    routing::get,
};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use notify::Watcher as _;
use owlagent_protocol::{RuntimeFile, Thread, UpdatePhase};
use owlagent_server::upgrade::{Install, fixtures};
use ring::{
    rand::SystemRandom,
    signature::{Ed25519KeyPair, KeyPair as _},
};
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    fs,
    path::Path,
    process::{Output, Stdio},
    sync::{Arc, Mutex, RwLock},
    time::Duration,
};
use tokio::{net::TcpListener, process::Command};

const BIN: &str = env!("CARGO_BIN_EXE_owlagent");
const TIMEOUT: Duration = Duration::from_secs(120);
// A concurrent fork can briefly inherit fs::copy's executable write handle, even with CLOEXEC.
static EXEC_IO_LOCK: RwLock<()> = RwLock::new(());
// Signed fixtures use the same account-level transaction lock even with separate data roots.
static SIGNED_UPGRADE: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

struct Installation {
    tmp: tempfile::TempDir,
    install: Install,
}

impl Installation {
    fn new() -> Self {
        Self::from_binary(Path::new(BIN))
    }

    fn from_binary(binary: &Path) -> Self {
        let tmp = tempfile::tempdir().unwrap();
        let exe = tmp.path().join(if cfg!(windows) {
            "owlagent.exe"
        } else {
            "owlagent"
        });
        {
            let _copy = EXEC_IO_LOCK.write().unwrap();
            fs::copy(binary, &exe).unwrap();
        }
        let install = Install {
            root: tmp.path().join("data"),
            config: tmp.path().join("owlagent.yaml"),
            state: tmp.path().join("state"),
            exe,
            key_file: None,
            remote: false,
        };
        fs::write(&install.config, "pricing: {auto_refresh: false}\n").unwrap();
        Self {
            tmp,
            install: install.normalize().unwrap(),
        }
    }

    fn command(&self, args: &[&str]) -> Command {
        let mut command = Command::new(&self.install.exe);
        command
            .arg("--config")
            .arg(&self.install.config)
            .arg("--data-root")
            .arg(&self.install.root)
            .arg("--state-dir")
            .arg(&self.install.state)
            .args(args)
            .env_remove("OWLAGENT_API_KEY")
            .stdin(Stdio::null())
            .kill_on_drop(true);
        command
    }

    async fn cli(&self, args: &[&str]) -> Vec<u8> {
        checked(self.command(args)).await
    }

    fn runtime(&self) -> RuntimeFile {
        serde_json::from_slice(&fs::read(self.install.root.join("runtime.json")).unwrap()).unwrap()
    }
}

async fn output(command: &mut Command) -> Output {
    command.stdout(Stdio::piped()).stderr(Stdio::piped());
    let child = {
        let _spawn = EXEC_IO_LOCK.read().unwrap();
        command.spawn().unwrap()
    };
    tokio::time::timeout(TIMEOUT, child.wait_with_output())
        .await
        .unwrap()
        .unwrap()
}

async fn checked(mut command: Command) -> Vec<u8> {
    let output = output(&mut command).await;
    assert!(
        output.status.success(),
        "{command:?}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    output.stdout
}

struct Mirror {
    task: tokio::task::JoinHandle<()>,
    url: String,
    pubkey: [u8; 32],
    consulted: Arc<Mutex<Vec<String>>>,
}

type HttpFiles = Arc<HashMap<String, Bytes>>;

fn file(State(files): State<HttpFiles>, uri: &Uri) -> (StatusCode, Bytes) {
    if let Some(body) = files.get(uri.path()) {
        (StatusCode::OK, body.clone())
    } else {
        (StatusCode::NOT_FOUND, Bytes::new())
    }
}

impl Mirror {
    async fn serve(version: &str, executable: &[u8], corrupt_mirror: bool) -> Self {
        Self::serve_archive(version, archive(executable), corrupt_mirror).await
    }

    async fn serve_archive(version: &str, archive: Vec<u8>, corrupt_mirror: bool) -> Self {
        let tag = format!("v{version}");
        let suffix = if cfg!(windows) { "zip" } else { "tar.gz" };
        let name = format!("owlagent-{version}-{}.{suffix}", fixtures::TARGET);
        let archive = Bytes::from(archive);
        let manifest = serde_json::to_vec(&serde_json::json!({
            "schema":1, "product":"owlagent", "tag":tag, "version":version,
            "protocol_version":owlagent_protocol::VERSION, "breaking":false, "min_auto_upgrade_from":"0.0.0-dev",
            "targets":[{"target":fixtures::TARGET,"archive_name":name,"size":archive.len(),"sha256":sha(&archive)}]
        })).unwrap();
        let rng = SystemRandom::new();
        let seed = Ed25519KeyPair::generate_pkcs8(&rng).unwrap();
        let key = Ed25519KeyPair::from_pkcs8(seed.as_ref()).unwrap();
        let pubkey = key.public_key().as_ref().try_into().unwrap();
        let signatures = serde_json::to_vec(&serde_json::json!({"schema":1, "signatures":[
            {"key_id":"test", "sig_b64":STANDARD.encode(key.sign(&manifest).as_ref())}
        ]}))
        .unwrap();
        let mut responses = HashMap::new();
        if !version.contains('-') {
            responses.insert(
                "/mirror/latest".into(),
                Bytes::from(format!("{tag} {}\n", sha(&manifest))),
            );
        }
        responses.insert(
            "/github/api".into(),
            Bytes::from(
                serde_json::to_vec(&serde_json::json!([
                    {"tag_name":"v0.3.0", "draft":false, "prerelease":false, "assets":[]},
                    {"tag_name":"v9.9.9", "draft":false, "prerelease":false, "assets":[]},
                    {"tag_name":tag, "draft":false, "prerelease":false,
                        "assets":[{"name":"release-manifest.json"}]}
                ]))
                .unwrap(),
            ),
        );
        for origin in ["mirror", "github"] {
            responses.insert(
                format!("/{origin}/{tag}/release-manifest.json"),
                Bytes::copy_from_slice(&manifest),
            );
            responses.insert(
                format!("/{origin}/{tag}/release-manifest.sig"),
                Bytes::copy_from_slice(&signatures),
            );
            let data = if origin == "mirror" && corrupt_mirror {
                let mut broken = archive.to_vec();
                broken[0] ^= 1;
                Bytes::from(broken)
            } else {
                archive.clone()
            };
            responses.insert(format!("/{origin}/{tag}/{name}"), data);
        }
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let files = Arc::new(responses);
        let consulted = Arc::new(Mutex::new(Vec::new()));
        let requests = consulted.clone();
        let app = Router::new()
            .fallback(get(move |state, uri: Uri| {
                requests.lock().unwrap().push(uri.path().to_owned());
                async move { file(state, &uri) }
            }))
            .with_state(files);
        let task = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        Self {
            task,
            url,
            pubkey,
            consulted,
        }
    }

    async fn apply(
        &self,
        install: &Install,
        tag: Option<String>,
    ) -> owlagent_protocol::UpdateStatus {
        let _serial = SIGNED_UPGRADE.lock().await;
        let mirror = format!("{}/mirror/", self.url);
        let github = format!("{}/github/", self.url);
        let apply = fixtures::apply(install.clone(), &mirror, &github, self.pubkey, tag);
        tokio::pin!(apply);
        // The in-process upgrade helper also spawns probation and replacement daemons.
        // Exclude fixture copies during its synchronous polls, not while it awaits I/O.
        tokio::time::timeout(
            TIMEOUT,
            std::future::poll_fn(|cx| {
                let _spawn = EXEC_IO_LOCK.read().unwrap();
                apply.as_mut().poll(cx)
            }),
        )
        .await
        .unwrap()
        .unwrap()
    }
}

impl Drop for Mirror {
    fn drop(&mut self) {
        self.task.abort();
    }
}

fn sha(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

#[cfg(unix)]
fn archive(executable: &[u8]) -> Vec<u8> {
    let encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
    let mut archive = tar::Builder::new(encoder);
    let mut header = tar::Header::new_gnu();
    header.set_size(executable.len() as u64);
    header.set_mode(0o755);
    archive
        .append_data(&mut header, "owlagent", executable)
        .unwrap();
    archive.into_inner().unwrap().finish().unwrap()
}

#[cfg(windows)]
fn archive(executable: &[u8]) -> Vec<u8> {
    use std::io::Write as _;
    let mut zip = zip::ZipWriter::new(std::io::Cursor::new(Vec::new()));
    zip.start_file(
        "owlagent.exe",
        zip::write::SimpleFileOptions::default()
            .compression_method(zip::CompressionMethod::Deflated),
    )
    .unwrap();
    zip.write_all(executable).unwrap();
    zip.finish().unwrap().into_inner()
}

async fn wait_absent(path: &Path) {
    let (send, mut changed) = tokio::sync::mpsc::channel(1);
    let mut watcher = notify::recommended_watcher(move |event: notify::Result<notify::Event>| {
        if event.is_ok_and(|e| !e.kind.is_access()) {
            let _ = send.try_send(());
        }
    })
    .unwrap();
    watcher
        .watch(path.parent().unwrap(), notify::RecursiveMode::NonRecursive)
        .unwrap();
    tokio::time::timeout(TIMEOUT, async {
        while path.exists() {
            changed.recv().await.unwrap();
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn signed_hot_upgrade_preserves_state_and_rolls_back_a_failing_candidate() {
    let fixture = Installation::new();
    fixture.cli(&["daemon", "status"]).await;
    let first = fixture.runtime();
    let http = reqwest::Client::builder().no_proxy().build().unwrap();
    let login = http
        .post(format!("{}/api/v1/auth/session", first.url))
        .header("Origin", &first.url)
        .header("X-OwlAgent-Csrf", "1")
        .json(&serde_json::json!({"api_key": first.api_key}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    let cookie = login.headers()[reqwest::header::SET_COOKIE]
        .to_str()
        .unwrap()
        .split(';')
        .next()
        .unwrap()
        .to_owned();
    let thread: Thread = serde_json::from_slice(
        &fixture
            .cli(&["threads", "create", "--title", "survives upgrade"])
            .await,
    )
    .unwrap();
    let bytes = fs::read(BIN).unwrap();
    let mirror = Mirror::serve("0.4.0", &bytes, true).await;
    let successful = mirror.apply(&fixture.install, None).await;
    assert_eq!(successful.phase, UpdatePhase::Committed, "{successful:?}");
    let created = fixture.runtime();
    assert_ne!(first.instance_id, created.instance_id);
    assert_eq!(first.url, created.url);
    assert_eq!(first.api_key, created.api_key);
    assert!(
        http.get(format!("{}/api/v1/status", created.url))
            .header(reqwest::header::COOKIE, &cookie)
            .send()
            .await
            .unwrap()
            .status()
            .is_success()
    );
    let requests = mirror.consulted.lock().unwrap().clone();
    assert!(
        requests
            .iter()
            .any(|path| path == "/github/v0.4.0/release-manifest.sig")
    );
    assert!(
        !requests
            .iter()
            .any(|path| path.starts_with("/github/v0.3.0/"))
    );
    assert!(!requests.iter().any(|path| path.ends_with("SHA256SUMS")));
    let failure = Mirror::serve("0.4.1", b"this executable cannot start", false).await;
    let rolled_back = failure.apply(&fixture.install, None).await;
    assert_eq!(
        rolled_back.phase,
        UpdatePhase::RollbackCommitted,
        "{rolled_back:?}"
    );
    let restored = fixture.runtime();
    assert_ne!(restored.instance_id, created.instance_id);
    assert_eq!(restored.url, first.url);
    assert_eq!(restored.api_key, first.api_key);
    let threads: Vec<Thread> =
        serde_json::from_slice(&fixture.cli(&["threads", "list"]).await).unwrap();
    assert!(
        threads
            .iter()
            .any(|saved| saved.thread_id == thread.thread_id)
    );
    assert_eq!(sha(&fs::read(&fixture.install.exe).unwrap()), sha(&bytes));
    fixture.cli(&["daemon", "stop"]).await;
    wait_absent(&fixture.install.root.join("runtime.json")).await;
}

#[tokio::test]
async fn signed_cold_upgrade_runs_migrations_without_a_resident_daemon() {
    let fixture = Installation::new();
    // Release jobs serve the actual archive and version as the candidate for the development install.
    let (mirror, executable, tag) =
        if let Some(archive) = std::env::var_os("OWLAGENT_SMOKE_ARCHIVE") {
            let binary = std::env::var_os("OWLAGENT_SMOKE_BINARY").expect("release binary path");
            let version = checked({
                let mut command = Command::new(&binary);
                command.arg("--version");
                command
            })
            .await;
            let version = std::str::from_utf8(&version)
                .unwrap()
                .trim()
                .strip_prefix("owlagent ")
                .unwrap();
            let mirror = Mirror::serve_archive(version, fs::read(archive).unwrap(), false).await;
            (mirror, fs::read(binary).unwrap(), format!("v{version}"))
        } else {
            let executable = fs::read(BIN).unwrap();
            // Prereleases are installable by pin but never selected by stable discovery.
            (
                Mirror::serve("0.4.0-rc.1", &executable, false).await,
                executable,
                "v0.4.0-rc.1".into(),
            )
        };
    let status = mirror.apply(&fixture.install, Some(tag)).await;
    assert_eq!(status.phase, UpdatePhase::Committed, "{status:?}");
    assert_eq!(
        sha(&fs::read(&fixture.install.exe).unwrap()),
        sha(&executable)
    );
    assert!(fixture.install.root.join("state.db").is_file());
    assert!(!fixture.install.root.join("runtime.json").exists());
    let receipt = fixture
        .install
        .root
        .join("updates")
        .join(&status.txn_id)
        .join("oneshot-passed");
    // Commit requires the successful probation receipt; cleanup then removes it.
    assert!(!receipt.exists());
    let lock = fs::OpenOptions::new()
        .write(true)
        .open(fixture.install.root.join("daemon.lock"))
        .unwrap();
    lock.try_lock().unwrap();
}

fn write_stale(path: &Path, bytes: &[u8]) {
    use std::io::Write as _;
    let mut options = fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt as _;
        options.mode(0o600);
    }
    options.open(path).unwrap().write_all(bytes).unwrap();
}

#[tokio::test]
async fn stale_foreground_discovery_does_not_own_the_service() {
    let fixture = Installation::new();
    fixture.cli(&["daemon", "status"]).await;
    let mut dead = fixture.runtime();
    fixture.cli(&["daemon", "stop"]).await;
    let path = fixture.install.root.join("runtime.json");
    wait_absent(&path).await;
    dead.launch_mode = owlagent_protocol::LaunchMode::Foreground;
    dead.supervisor = None;
    let stale = serde_json::to_vec(&dead).unwrap();
    write_stale(&path, &stale);
    // Auto-spawn must ignore the dead foreground record.
    fixture.cli(&["daemon", "status"]).await;
    assert_ne!(fixture.runtime().instance_id, dead.instance_id);
    fixture.cli(&["daemon", "stop"]).await;
    wait_absent(&path).await;

    write_stale(&path, &stale);
    fixture
        .cli(&["service", "install", "--manager", "detached"])
        .await;
    assert!(!path.exists());
    write_stale(&path, &stale);
    fixture.cli(&["service", "start"]).await;
    let started = fixture.runtime();
    assert_ne!(started.instance_id, dead.instance_id);
    fixture.cli(&["service", "restart"]).await;
    let restarted = fixture.runtime();
    assert_ne!(restarted.instance_id, started.instance_id);
    fixture.cli(&["service", "stop"]).await;
    wait_absent(&path).await;
    write_stale(&path, &stale);
    fixture.cli(&["service", "restart"]).await;
    assert_ne!(fixture.runtime().instance_id, restarted.instance_id);
    fixture.cli(&["service", "stop"]).await;
    wait_absent(&path).await;
    let database = fixture.install.root.join("state.db");
    fs::rename(&database, fixture.install.root.join("state.test-backup")).unwrap();
    fs::create_dir(database).unwrap();
    write_stale(&path, &stale);
    let failed = output(&mut fixture.command(&["service", "start"])).await;
    if failed.status.success() {
        fixture.cli(&["service", "stop"]).await;
        panic!("a stale file must not make startup succeed");
    }
    assert!(!path.exists());
    fixture.cli(&["service", "uninstall"]).await;
}

#[tokio::test]
async fn cli_recovers_committed_hot_update_with_stale_discovery_and_an_occupied_port() {
    let fixture = Installation::new();
    let home = fixture.tmp.path().join("home");
    fs::create_dir(&home).unwrap();
    let in_home = |args: &[&str]| {
        let mut command = fixture.command(args);
        command.env(if cfg!(windows) { "USERPROFILE" } else { "HOME" }, &home);
        command
    };
    checked(in_home(&["daemon", "status"])).await;
    let mut old = fixture.runtime();
    checked(in_home(&["daemon", "stop"])).await;
    let path = fixture.install.root.join("runtime.json");
    wait_absent(&path).await;
    let occupied = TcpListener::bind("127.0.0.1:0").await.unwrap();
    old.url = format!("http://{}", occupied.local_addr().unwrap());
    assert!(!old.fixed_port);
    fs::write(path, serde_json::to_vec(&old).unwrap()).unwrap();
    let txn = fixtures::interrupted_commit(&fixture.install, &home, &old).unwrap();
    checked(in_home(&["update", "--recover"])).await;
    let recovered = fixture.runtime();
    assert_ne!(recovered.instance_id, old.instance_id);
    assert_ne!(recovered.url, old.url);
    assert!(
        fixture
            .install
            .root
            .join("updates")
            .join(txn.to_string())
            .join("finished")
            .is_file()
    );
    assert!(
        !home
            .join(owlagent_protocol::UPDATE_AUTHORITY_DIR)
            .join("active.json")
            .exists()
    );
    checked(in_home(&["update", "--recover"])).await;
    checked(in_home(&["daemon", "stop"])).await;
}
