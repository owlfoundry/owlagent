//! `OWLAGENT_TEST_ENVD=/absolute/path/to/a13n-envd cargo test -p owlagent-harness --features envd --test envd_stdio -- --ignored`
#![cfg(feature = "envd")]

use std::{
    fs,
    process::Stdio,
    sync::{Arc, Mutex},
    time::Duration,
};

use owlagent_core::BoxFuture;
use owlagent_envd_client::{
    inventory::Capabilities,
    session::{Acquisition, AcquisitionStore, Cleanup, Device, Recovery, SessionPolicy},
    transport::{Config, stdio},
};
use owlagent_harness::environment::{
    Action, EnvironmentDescriptor, EnvironmentExecution, EnvironmentSource, FileKind,
    FileOperation, FileRequest, FileResponse, PathStyle, ShellRequest, TargetEvidence,
    envd::{EnvdAccess, EnvdConfig, EnvdEnvironmentSource, EnvdReferences},
};
use owlagent_model::{CancellationToken, EgressPolicy};
use serde_json::json;
use tokio::{process::Command, time::timeout};

struct Store(Mutex<Acquisition>);

impl AcquisitionStore for Store {
    fn compare_exchange(&self, previous: Acquisition, next: Acquisition) -> BoxFuture<'_, bool> {
        Box::pin(async move {
            let mut state = self.0.lock().unwrap();
            if *state != previous {
                return false;
            }
            *state = next;
            true
        })
    }
}

fn source(device: Device, backend: &'static str) -> EnvdEnvironmentSource {
    let identity = device.identity();
    assert_eq!(identity.id, "owlagent-stdio");
    let config = EnvdConfig {
        descriptor: EnvironmentDescriptor {
            target: TargetEvidence {
                namespace: "envd".into(),
                target: identity.id.clone(),
                generation: identity.generation.to_string(),
            },
            style: PathStyle::NATIVE,
            root: String::new(),
            cwd: String::new(),
            actions: [
                Action::Write,
                Action::Read,
                Action::Stat,
                Action::List,
                Action::Shell,
            ]
            .into(),
            shell_egress: EgressPolicy::Unrestricted,
            hard_deadline: true,
        },
        policy: SessionPolicy {
            path_style: String::new(),
            configuration: json!({"commands": true}),
            required_methods: [
                "file.open_writer",
                "file.open_reader",
                "file.stat",
                "file.list",
                "process.start",
            ]
            .map(String::from)
            .into(),
            check: Arc::new(move |descriptor| descriptor["boundary"]["backend"] == backend),
        },
        shell_profile: Some("default".into()),
    };
    EnvdEnvironmentSource::new(
        config,
        Arc::new(move |_, _| {
            let access = EnvdAccess {
                device: device.clone(),
                recovery: Recovery {
                    state: Acquisition::Vacant,
                    close: Cleanup::Close,
                    store: Arc::new(Store(Mutex::new(Acquisition::Vacant))),
                },
                previous_owner: None,
                references: Arc::new(|_| {
                    Ok(EnvdReferences {
                        effect_session: "interop-session".into(),
                        recovery_key: None,
                    })
                }),
            };
            Box::pin(async move { Ok(access) })
        }),
    )
    .unwrap()
}

async fn exercise(execution: &dyn EnvironmentExecution) {
    let cwd = execution.descriptor().cwd;
    let path = format!("{cwd}/message.txt");
    let file = |path: &str, operation| {
        execution.files(
            FileRequest {
                path: path.into(),
                operation,
            },
            CancellationToken::new(),
        )
    };
    let bytes = b"hello from EIP";
    let write = file(
        &path,
        FileOperation::Write {
            bytes: bytes.as_slice().into(),
            overwrite: false,
        },
    )
    .await
    .unwrap();
    assert!(
        matches!(write, FileResponse::Changed { bytes_written: Some(n) } if n == bytes.len() as u64)
    );
    let read = file(
        &path,
        FileOperation::Read {
            offset: 0,
            limit: 64,
        },
    )
    .await
    .unwrap();
    assert!(
        matches!(read, FileResponse::Bytes { data, has_more: false, .. } if data == bytes.as_slice())
    );
    let FileResponse::Stat(entry) = file(&path, FileOperation::Stat).await.unwrap() else {
        panic!("missing stat")
    };
    assert_eq!(entry.kind, FileKind::File);
    assert_eq!(entry.size, bytes.len() as u64);
    assert_eq!(entry.path, path);
    let list = file(
        &cwd,
        FileOperation::List {
            recursive: false,
            offset: 0,
            limit: 4,
        },
    )
    .await
    .unwrap();
    assert!(
        matches!(list, FileResponse::Entries { entries, has_more: false } if entries == [entry])
    );
    let result = execution
        .shell(
            ShellRequest {
                cwd,
                command: "cat message.txt".into(),
                hard_deadline: Some(Duration::from_secs(5)),
                foreground_wait: None,
            },
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert!(result.accepted && result.process.is_none());
    let observation = result.observation.unwrap();
    assert!(observation.settled && observation.exit.unwrap().success);
    let stdout = observation.stdout.unwrap();
    assert!(stdout.content_complete && stdout.eof);
    assert_eq!(stdout.text.trim_end().as_bytes(), bytes);
}

async fn interop(backend: &'static str) {
    let binary =
        std::env::var_os("OWLAGENT_TEST_ENVD").expect("set OWLAGENT_TEST_ENVD to a13n-envd");
    let root = tempfile::tempdir().unwrap();
    let workspace = root.path().join("workspace");
    fs::create_dir(&workspace).unwrap();
    let mut config = json!({"device_id": "owlagent-stdio", "default_working_directory": workspace, "full_control": true});
    if backend == "linux_landlock" {
        config["sandbox"] =
            json!({"mode":"filesystem", "grants":[{"path":workspace,"access":"read_write"}]});
    }
    let path = root.path().join("envd.json");
    fs::write(&path, serde_json::to_vec(&config).unwrap()).unwrap();
    let mut daemon = Command::new(binary);
    daemon.env_clear();
    #[cfg(windows)]
    daemon.env("SystemRoot", std::env::var_os("SystemRoot").unwrap());
    #[cfg(unix)]
    daemon.env("PATH", "/usr/bin:/bin");
    let mut child = daemon
        .arg("--config")
        .arg(path)
        .env("A13N_ENVD_RUNTIME_DIR", root.path().join("runtime"))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let client = stdio::bind(
        child.stdout.take().unwrap(),
        child.stdin.take().unwrap(),
        Config::default(),
    )
    .unwrap();
    // EIP v1 negotiates capabilities, not a version number. Exercise the binary profile via file transfers.
    let device = Device::register(client, Capabilities::all()).await.unwrap();
    let source = source(device, backend);
    let connector = source
        .ensure_ready(None, CancellationToken::new())
        .await
        .unwrap();
    let execution = connector.open(CancellationToken::new()).await.unwrap();
    assert_eq!(execution.descriptor().actions, source.descriptor().actions);
    exercise(&*execution).await;
    execution.close().await.unwrap();
    assert!(child.try_wait().unwrap().is_none());
    drop(execution);
    drop(source);
    assert!(
        timeout(Duration::from_secs(10), child.wait())
            .await
            .unwrap()
            .unwrap()
            .success()
    );
}

#[tokio::test]
#[ignore = "requires OWLAGENT_TEST_ENVD binary"]
async fn full_control_stdio() {
    interop("native").await;
}

#[cfg(target_os = "linux")]
#[tokio::test]
#[ignore = "requires OWLAGENT_TEST_ENVD binary and Linux Landlock ABI >= 3"]
async fn filesystem_sandbox_stdio() {
    interop("linux_landlock").await;
}
