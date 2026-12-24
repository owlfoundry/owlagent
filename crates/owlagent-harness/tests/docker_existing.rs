#![cfg(all(feature = "docker", unix))]

use std::{path::PathBuf, time::Duration};

use bytes::Bytes;
use owlagent_harness::environment::{
    EnvironmentError, EnvironmentExecution, EnvironmentSource, FileOperation, FileRequest,
    FileResponse, ShellRequest, TargetEvidence,
    direct_local::NativeShell,
    docker::{DockerEndpoint, DockerEnvironmentSource},
};
use owlagent_model::CancellationToken;
use serde_json::Value;

fn fixture(name: &str) -> String {
    std::env::var(format!("OWLAGENT_DOCKER_TEST_{name}"))
        .unwrap_or_else(|_| panic!("set OWLAGENT_DOCKER_TEST_{name} for the real Docker test"))
}

async fn inspect(client: &reqwest::Client, path: &str) -> Value {
    let mut response = client
        .get(format!("http://localhost/v1.47{path}"))
        .send()
        .await
        .expect("connect to the explicitly selected fixture daemon")
        .error_for_status()
        .expect("inspect the explicitly selected fixture");
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await.unwrap() {
        assert!(body.len() + chunk.len() <= 1024 * 1024);
        body.extend(chunk);
    }
    serde_json::from_slice(&body).unwrap()
}

async fn open(
    source: &DockerEnvironmentSource,
) -> Result<Box<dyn EnvironmentExecution>, EnvironmentError> {
    source
        .ensure_ready(None, CancellationToken::new())
        .await?
        .open(CancellationToken::new())
        .await
}

/// Requires Host-provisioned Linux containers under a nonprivileged user, a writable temporary
/// directory in the running container, and an explicit Python 3 path in that container.
#[tokio::test]
#[ignore = "requires an explicit daemon socket, running and stopped container fixtures, temporary root and Python 3"]
async fn existing_docker_containers() {
    let socket = PathBuf::from(fixture("SOCKET"));
    let root = fixture("ROOT");
    let python = PathBuf::from(fixture("PYTHON"));
    let running = fixture("RUNNING_ID");
    let stopped = fixture("STOPPED_ID");
    assert_ne!(running, stopped);
    for id in [&running, &stopped] {
        assert!(
            id.len() == 64
                && id
                    .bytes()
                    .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
        );
    }
    let client = reqwest::Client::builder()
        .unix_socket(socket.clone())
        .http1_only()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .retry(reqwest::retry::never())
        .timeout(Duration::from_secs(10))
        .build()
        .unwrap();
    let daemon = inspect(&client, "/info").await["ID"]
        .as_str()
        .unwrap()
        .to_owned();
    for (id, is_running) in [(stopped, false), (running, true)] {
        let details = inspect(&client, &format!("/containers/{id}/json")).await;
        assert_eq!(details["Id"], id);
        assert_eq!(details["HostConfig"]["Privileged"], false);
        assert_eq!(details["State"]["Running"], is_running);
        let user = details["Config"]["User"]
            .as_str()
            .unwrap()
            .split(':')
            .next()
            .unwrap();
        assert!(
            !user.is_empty() && user != "root" && user.parse::<u32>() != Ok(0),
            "use an explicit nonroot fixture user"
        );
        let generation = DockerEnvironmentSource::generation(
            details["State"]["StartedAt"].as_str().unwrap(),
            details["Image"].as_str().unwrap(),
        )
        .unwrap();
        let source = DockerEnvironmentSource::new(
            TargetEvidence {
                namespace: daemon.clone(),
                target: id,
                generation,
            },
            &root,
            &root,
            Some(NativeShell {
                executable: "/bin/sh".into(),
                argv: vec!["-c".into()],
            }),
            Some(python.clone()),
            DockerEndpoint::UnixSocket(socket.clone()),
        )
        .unwrap();
        if !is_running {
            assert!(matches!(
                open(&source).await,
                Err(EnvironmentError::Unavailable)
            ));
            continue;
        }
        let execution = open(&source)
            .await
            .expect("open the agreed running fixture");
        exercise_running(execution.as_ref(), &root).await;
    }
}

async fn exercise_running(execution: &dyn EnvironmentExecution, root: &str) {
    let shell = execution
        .shell(
            ShellRequest {
                cwd: root.to_owned(),
                command: "printf hello; printf world >&2; exit 7".into(),
                hard_deadline: None,
                foreground_wait: Some(Duration::from_secs(2)),
            },
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let status = shell.observation.unwrap();
    assert_eq!(status.exit.unwrap().code, Some(7));
    assert_eq!(status.stdout.unwrap().text, "hello");
    assert_eq!(status.stderr.unwrap().text, "world");
    let path = format!(
        "{}/owlagent-fixed-target-{}",
        root.trim_end_matches('/'),
        uuid::Uuid::new_v4()
    );
    let request = |operation| FileRequest {
        path: path.clone(),
        excluded: vec![],
        operation,
    };
    let data = Bytes::from((0..=255).cycle().take(200_000).collect::<Vec<_>>());
    let written = execution
        .files(
            request(FileOperation::Write {
                bytes: data.clone(),
                overwrite: false,
            }),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert!(matches!(
        written,
        FileResponse::Changed {
            bytes_written: Some(200_000)
        }
    ));
    let read = execution
        .files(
            request(FileOperation::Stream {
                offset: 0,
                limit: 300_000,
            }),
            CancellationToken::new(),
        )
        .await;
    let removed = execution
        .files(
            request(FileOperation::Remove { recursive: false }),
            CancellationToken::new(),
        )
        .await;
    assert!(matches!(
        removed.unwrap(),
        FileResponse::Changed {
            bytes_written: None
        }
    ));
    assert!(
        matches!(read.unwrap(), FileResponse::Bytes {data:bytes,has_more:false,..} if bytes == data)
    );
    execution.close().await.unwrap();
}
