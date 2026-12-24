use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::Duration,
};

use owlagent_model::CancellationToken;
use serde_json::{Value, json};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::TcpListener,
    task::JoinHandle,
};

use super::*;
use crate::environment::EnvironmentSource;
#[cfg(any(feature = "e2b", target_os = "linux"))]
use crate::environment::FileOperation;

const STARTED: &str = "2026-11-01T01:02:03.123456Z";
const OTHER_START: &str = "2026-11-01T01:02:04Z";

fn shell() -> NativeShell {
    NativeShell {
        executable: "/bin/sh".into(),
        argv: vec!["-c".into()],
    }
}

fn command() -> ShellRequest {
    ShellRequest {
        cwd: "/app".into(),
        command: "printf 'hello'".into(),
        hard_deadline: None,
        foreground_wait: Some(Duration::from_secs(2)),
    }
}

async fn open(source: &dyn EnvironmentSource) -> Result<Box<dyn EnvironmentExecution>> {
    source
        .ensure_ready(None, CancellationToken::new())
        .await?
        .open(CancellationToken::new())
        .await
}

async fn denied_open(source: &dyn EnvironmentSource) -> Error {
    match open(source).await {
        Ok(_) => panic!("expected readiness rejection"),
        Err(error) => error,
    }
}

#[test]
fn timestamp_normalization_preserves_subsecond_generation() {
    assert_eq!(
        generation(STARTED, "abc"),
        generation("2026-11-01T02:02:03.123456000+01:00", "abc")
    );
    assert_ne!(generation(STARTED, "abc"), generation(OTHER_START, "abc"));
    assert_eq!(generation("invalid", "abc"), Err(Error::InvalidCatalog));
    for invalid in [
        "http://abc@localhost",
        "http://host/x/..",
        "http://localhost/?secret",
        "https://[invalid]",
    ] {
        assert_eq!(origin(invalid), Err(Error::InvalidCatalog));
    }
}

#[derive(Clone, Debug)]
struct Request {
    method: String,
    path: String,
    headers: BTreeMap<String, String>,
    body: Vec<u8>,
}

struct Reply {
    head: String,
    chunks: Vec<Vec<u8>>,
    #[cfg(feature = "docker")]
    require_stdin: Option<Arc<Mutex<Vec<u8>>>>,
}

impl Reply {
    fn new(head: impl Into<String>, chunks: Vec<Vec<u8>>) -> Self {
        Self {
            head: head.into(),
            chunks,
            #[cfg(feature = "docker")]
            require_stdin: None,
        }
    }

    fn json(status: u16, body: &Value) -> Self {
        let body = serde_json::to_vec(body).unwrap();
        Self::new(
            format!(
                "HTTP/1.1 {status} Mock\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            ),
            vec![body],
        )
    }

    fn lost() -> Self {
        Self::new("", vec![])
    }
}

struct Mock {
    address: String,
    records: Arc<Mutex<Vec<Request>>>,
    task: JoinHandle<()>,
}

impl Mock {
    async fn tcp(handler: impl Fn(Request) -> Reply + Send + Sync + 'static) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = format!("http://{}", listener.local_addr().unwrap());
        let records = Arc::new(Mutex::new(Vec::new()));
        let task = tokio::spawn({
            let records = Arc::clone(&records);
            let handler = Arc::new(handler);
            async move {
                loop {
                    let (stream, _) = listener.accept().await.unwrap();
                    tokio::spawn(serve(stream, Arc::clone(&records), Arc::clone(&handler)));
                }
            }
        });
        Self {
            address,
            records,
            task,
        }
    }

    #[cfg(all(unix, feature = "docker"))]
    fn unix(
        path: &std::path::Path,
        handler: impl Fn(Request) -> Reply + Send + Sync + 'static,
    ) -> Self {
        let listener = tokio::net::UnixListener::bind(path).unwrap();
        let records = Arc::new(Mutex::new(Vec::new()));
        let task = tokio::spawn({
            let records = Arc::clone(&records);
            let handler = Arc::new(handler);
            async move {
                loop {
                    let (stream, _) = listener.accept().await.unwrap();
                    tokio::spawn(serve(stream, Arc::clone(&records), Arc::clone(&handler)));
                }
            }
        });
        Self {
            address: String::new(),
            records,
            task,
        }
    }

    fn take(&self) -> Vec<Request> {
        std::mem::take(&mut *self.records.lock().unwrap())
    }
}

impl Drop for Mock {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn serve(
    mut stream: impl AsyncRead + AsyncWrite + Unpin,
    records: Arc<Mutex<Vec<Request>>>,
    handler: Arc<impl Fn(Request) -> Reply>,
) {
    let mut header = vec![];
    while !header.ends_with(b"\r\n\r\n") {
        let Ok(byte) = stream.read_u8().await else {
            return;
        };
        header.push(byte);
        assert!(header.len() < 32 * 1024);
    }
    let text = std::str::from_utf8(&header).unwrap();
    let mut lines = text.lines();
    let mut first = lines.next().unwrap().split_whitespace();
    let method = first.next().unwrap().to_owned();
    let path = first.next().unwrap().to_owned();
    assert_eq!(first.next(), Some("HTTP/1.1"));
    let headers: BTreeMap<_, _> = lines
        .filter_map(|line| line.split_once(':'))
        .map(|(name, value)| (name.to_ascii_lowercase(), value.trim().to_owned()))
        .collect();
    let length = headers
        .get("content-length")
        .map_or(0, |n| n.parse::<usize>().unwrap());
    let mut body = vec![0; length];
    stream.read_exact(&mut body).await.unwrap();
    let request = Request {
        method,
        path,
        headers,
        body,
    };
    records.lock().unwrap().push(request.clone());
    let reply = handler(request);
    stream.write_all(reply.head.as_bytes()).await.unwrap();
    #[cfg(feature = "docker")]
    if let Some(input) = reply.require_stdin {
        let mut complete = vec![];
        stream.read_to_end(&mut complete).await.unwrap();
        *input.lock().unwrap() = complete;
    }
    for chunk in reply.chunks {
        stream.write_all(&chunk).await.unwrap();
        tokio::task::yield_now().await;
    }
    stream.shutdown().await.unwrap();
}

fn assert_shell(result: ProcessResult, code: i32) -> ProcessObservation {
    assert_eq!(result.process, None);
    assert!(result.accepted);
    let observation = result.observation.unwrap();
    assert!(observation.settled);
    assert!(!observation.stdin_open);
    assert!(!observation.child_reaped);
    assert_eq!(
        observation.process_tree_cleanup,
        ProcessTreeCleanup::Unverified
    );
    assert_eq!(observation.exit.as_ref().unwrap().code, Some(code));
    assert_eq!(observation.exit.as_ref().unwrap().success, code == 0);
    observation
}

#[cfg(feature = "docker")]
mod docker {
    use super::*;
    use crate::environment::{
        ProcessControl, ProcessOperation,
        docker::{DockerEndpoint, DockerEnvironmentSource},
    };
    use std::sync::atomic::{AtomicUsize, Ordering};

    const ID: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    const EXEC: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    const IMAGE: &str = "sha256:cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc";

    fn source(endpoint: DockerEndpoint, python: bool) -> DockerEnvironmentSource {
        DockerEnvironmentSource::new(
            TargetEvidence {
                namespace: "engine-test".into(),
                target: ID.into(),
                generation: DockerEnvironmentSource::generation(STARTED, IMAGE).unwrap(),
            },
            "/app",
            "/app",
            Some(shell()),
            python.then(|| "/usr/bin/python3".into()),
            endpoint,
        )
        .unwrap()
    }

    fn http(mock: &Mock) -> DockerEndpoint {
        DockerEndpoint::Http {
            origin: mock.address.clone(),
            ca: None,
            identity: None,
        }
    }

    fn inspect(mode: usize) -> Reply {
        let state = json!({"Running": mode != 1, "Paused":mode == 2,"Restarting":mode == 3,"Dead":mode == 4,
            "StartedAt":if mode == 5 { OTHER_START } else { STARTED }});
        Reply::json(
            200,
            &json!({"Id":if mode == 6 { EXEC } else { ID },"Image":IMAGE,"State":state}),
        )
    }

    fn frame(stream: u8, data: &[u8]) -> Vec<u8> {
        let mut frame = vec![stream, 0, 0, 0];
        frame.extend_from_slice(&u32::try_from(data.len()).unwrap().to_be_bytes());
        frame.extend_from_slice(data);
        frame
    }

    fn upgraded(chunks: Vec<Vec<u8>>) -> Reply {
        Reply::new(
            "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: tcp\r\n\r\n",
            chunks,
        )
    }

    fn route(request: &Request) -> &'static str {
        let path = request.path.strip_prefix("/v1.47").unwrap();
        let parts: Vec<_> = path.split('/').collect();
        match (request.method.as_str(), parts.as_slice()) {
            ("GET", ["", "info"]) => "info",
            ("GET", ["", "containers", ID, "json"]) => "container",
            ("POST", ["", "containers", ID, "exec"]) => "create",
            ("POST", ["", "exec", EXEC, "start"]) => "start",
            ("GET", ["", "exec", EXEC, "json"]) => "exit",
            _ => panic!("unexpected Engine route: {request:?}"),
        }
    }

    fn verify_request(request: &Request, op: &str, probe: bool, python: bool) {
        if op == "create" {
            let args: Value = serde_json::from_slice(&request.body).unwrap();
            assert!(args.get("User").is_none() && args.get("Env").is_none());
            assert_eq!(args["Privileged"], false);
            assert_eq!(args["Tty"], false);
            assert_eq!(args["AttachStdin"], probe && python);
            assert_eq!(args["AttachStdout"], true);
            assert_eq!(args["AttachStderr"], true);
            assert_eq!(args["WorkingDir"], "/app");
            let cmd = args["Cmd"].as_array().unwrap();
            if probe && python {
                assert_eq!(
                    cmd[..5],
                    ["/usr/bin/python3", "-I", "-S", "-B", "-c"].map(Value::from)
                );
            } else {
                assert_eq!(
                    cmd,
                    &[
                        Value::from("/bin/sh"),
                        Value::from("-c"),
                        Value::from(if probe { "pwd -P" } else { "printf 'hello'" })
                    ]
                );
            }
        } else if op == "start" {
            assert_eq!(request.headers["upgrade"], "tcp");
            assert_eq!(request.headers["connection"], "Upgrade");
            assert_eq!(
                serde_json::from_slice::<Value>(&request.body).unwrap(),
                json!({"Detach":false,"Tty":false})
            );
        }
    }

    #[tokio::test]
    async fn nonrunning_and_stale_targets_dispatch_no_exec() {
        for (mode, error) in [
            (1, Error::Unavailable),
            (2, Error::Unavailable),
            (3, Error::Unavailable),
            (4, Error::Unavailable),
            (5, Error::Stale),
            (6, Error::Stale),
            (7, Error::Unavailable),
            (8, Error::Stale),
        ] {
            let mock = Mock::tcp(move |request| match route(&request) {
                "info" => Reply::json(
                    200,
                    &json!({"ID":if mode == 8 {"different-daemon"} else {"engine-test"}}),
                ),
                "container" if mode == 7 => Reply::json(404, &json!({})),
                "container" => inspect(mode),
                _ => panic!("dispatch against an unavailable target"),
            })
            .await;
            let source = source(http(&mock), false);
            assert!(mock.take().is_empty());
            assert_eq!(denied_open(&source).await, error);
            let routes: Vec<_> = mock.take().iter().map(route).collect();
            assert_eq!(
                routes,
                if mode == 8 {
                    vec!["info"]
                } else {
                    vec!["info", "container"]
                }
            );
        }
    }

    fn docker_route(
        state: &AtomicUsize,
        phase: &AtomicUsize,
        request: &Request,
        input: Option<Arc<Mutex<Vec<u8>>>>,
    ) -> Reply {
        let op = route(request);
        let probe = phase.load(Ordering::SeqCst) == 0;
        let mode = state.load(Ordering::SeqCst);
        verify_request(request, op, probe, input.is_some());
        match op {
            "info" => Reply::json(200, &json!({"ID":"engine-test"})),
            "container" => inspect(mode.min(6) * usize::from(mode <= 6)),
            "create" => {
                if mode == 13 {
                    state.store(5, Ordering::SeqCst);
                }
                Reply::json(201, &json!({"Id":EXEC}))
            }
            "start" if probe => {
                let bytes = if input.is_some() {
                    b"\0\0\0\x0e{\"ready\":true}".as_slice()
                } else {
                    b"/app\n"
                };
                let mut response = upgraded(vec![frame(1, bytes)]);
                response.require_stdin = input;
                response
            }
            "start" if mode == 7 => Reply::lost(),
            "start" if mode == 8 => upgraded(vec![vec![1, 0, 0, 0, 255, 255, 255, 255]]),
            "start" if mode == 9 => upgraded(vec![vec![1, 0, 0, 0, 0, 0, 0, 2, b'x']]),
            "start" => {
                if mode == 12 {
                    state.store(5, Ordering::SeqCst);
                }
                let mut data = frame(1, &vec![b'o'; 70_000]);
                data.extend(frame(2, &vec![b'e'; 70_000]));
                upgraded(vec![
                    data[..3].to_vec(),
                    data[3..80].to_vec(),
                    data[80..].to_vec(),
                ])
            }
            "exit" if matches!(mode, 11 | 14) => {
                state.store(if mode == 11 { 10 } else { 0 }, Ordering::SeqCst);
                Reply::json(
                    200,
                    &json!({"ContainerID":ID,"Running":true,"ExitCode":null}),
                )
            }
            "exit" => Reply::json(
                200,
                &json!({"ContainerID":if mode==10 { EXEC } else { ID },"Running":false,"ExitCode":if probe {0} else {7}}),
            ),
            _ => unreachable!(),
        }
    }

    #[tokio::test]
    async fn fenced_exec_requires_terminal_inspection_and_never_retries() {
        let mode = Arc::new(AtomicUsize::new(0));
        let phase = Arc::new(AtomicUsize::new(0));
        let mock = Mock::tcp({
            let mode = mode.clone();
            let phase = phase.clone();
            move |req| docker_route(&mode, &phase, &req, None)
        })
        .await;
        let execution = open(&source(http(&mock), false)).await.unwrap();
        assert!(!execution.descriptor().actions.contains(&Action::Stat));
        assert_eq!(execution.descriptor().actions.len(), 1);
        assert!(execution.portable_state().unwrap().is_none());
        assert!(matches!(
            execution
                .process(
                    ProcessControl {
                        process: "x".into(),
                        operation: ProcessOperation::Inspect
                    },
                    CancellationToken::new()
                )
                .await,
            Err(Error::Unsupported)
        ));
        phase.store(1, Ordering::SeqCst);
        mock.take();
        mode.store(5, Ordering::SeqCst);
        assert!(matches!(
            execution.shell(command(), CancellationToken::new()).await,
            Err(Error::Stale)
        ));
        assert_eq!(
            mock.take().iter().map(route).collect::<Vec<_>>(),
            ["info", "container"]
        );
        mode.store(14, Ordering::SeqCst);
        let settled = assert_shell(
            execution
                .shell(command(), CancellationToken::new())
                .await
                .unwrap(),
            7,
        );
        for (stream, text) in [
            (settled.stdout.unwrap(), "o"),
            (settled.stderr.unwrap(), "e"),
        ] {
            assert_eq!(stream.text, text.repeat(PAGE_BYTES));
            assert_eq!(stream.omitted_before_bytes, 70_000 - RING_BYTES as u64);
        }
        let requests = mock.take();
        assert_eq!(requests.iter().filter(|r| route(r) == "exit").count(), 2);
        assert_eq!(requests.iter().filter(|r| route(r) == "start").count(), 1);
        for failure in 7..=12 {
            mode.store(failure, Ordering::SeqCst);
            assert!(matches!(
                execution.shell(command(), CancellationToken::new()).await,
                Err(Error::UnknownEffect)
            ));
            assert_eq!(
                mock.take().iter().filter(|r| route(r) == "start").count(),
                1
            );
        }
        mode.store(13, Ordering::SeqCst);
        assert!(matches!(
            execution.shell(command(), CancellationToken::new()).await,
            Err(Error::Stale)
        ));
        assert_eq!(
            mock.take().iter().map(route).collect::<Vec<_>>(),
            ["info", "container", "create", "info", "container"]
        );
        execution.close().await.unwrap();
        assert!(matches!(
            execution.shell(command(), CancellationToken::new()).await,
            Err(Error::Unavailable)
        ));
        assert!(mock.take().is_empty());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn unix_upgrade_writes_stdin_and_half_closes_before_reading_end() {
        let directory = tempfile::tempdir().unwrap();
        let socket = directory.path().join("docker.sock");
        let input = Arc::new(Mutex::new(Vec::new()));
        let mock = Mock::unix(&socket, {
            let input = input.clone();
            move |req| {
                docker_route(
                    &AtomicUsize::new(0),
                    &AtomicUsize::new(0),
                    &req,
                    Some(input.clone()),
                )
            }
        });
        let execution = open(&source(DockerEndpoint::UnixSocket(socket), true))
            .await
            .unwrap();
        assert!(execution.descriptor().actions.contains(&Action::Stat));
        let frame = input.lock().unwrap();
        assert_eq!(u32::from_be_bytes(frame[4..8].try_into().unwrap()), 0);
        let data: Value = serde_json::from_slice(&frame[8..]).unwrap();
        assert_eq!(data["args"]["op"], "probe");
        assert_eq!(
            mock.take().iter().filter(|r| route(r) == "start").count(),
            1
        );
    }

    #[tokio::test]
    async fn redirect_and_denial_are_safe_without_followup() {
        let mock = Mock::tcp(move |request| match route(&request) {
            "info" => Reply::new("HTTP/1.1 307 Redirect\r\nLocation: /unauthorized?opaque=secret\r\nContent-Length: 0\r\nConnection: close\r\n\r\n", vec![]),
            _ => panic!("redirect was followed"),
        }).await;
        assert_eq!(denied_open(&source(http(&mock), false)).await, Error::Io);
        assert_eq!(mock.take().len(), 1);
        let mock = Mock::tcp(|_| Reply::json(403, &json!({"message":"private diagnostic"}))).await;
        assert_eq!(
            denied_open(&source(http(&mock), false)).await,
            Error::Denied
        );
        assert_eq!(mock.take().len(), 1);
    }
}

#[cfg(feature = "e2b")]
mod e2b {
    use super::*;
    use crate::environment::e2b::{E2bEndpoint, E2bEnvironmentSource};
    use base64::{Engine as _, engine::general_purpose::STANDARD};
    use std::sync::atomic::{AtomicUsize, Ordering};

    const ID: &str = "abcd1234fixedsandbox";
    const TOKEN: &str = "private-envd-test-token";
    const KEY: &str = "private-api-test-key";

    fn source(
        control: &Mock,
        data: &Mock,
        python: bool,
        token: Option<&str>,
    ) -> E2bEnvironmentSource {
        bound_source(
            E2bEndpoint::new(&control.address, &data.address, KEY, token).unwrap(),
            python,
        )
    }

    fn bound_source(endpoint: E2bEndpoint, python: bool) -> E2bEnvironmentSource {
        E2bEnvironmentSource::new(
            TargetEvidence {
                namespace: "sandbox.example".into(),
                target: ID.into(),
                generation: E2bEnvironmentSource::generation(STARTED, "immutable-template")
                    .unwrap(),
            },
            "/app",
            "/app",
            Some(shell()),
            python.then(|| "/usr/bin/python3".into()),
            endpoint,
        )
        .unwrap()
    }

    fn control(request: &Request, mode: usize) -> Reply {
        assert_eq!(request.method, "GET");
        assert_eq!(request.path, format!("/sandboxes/{ID}"));
        assert_eq!(request.headers["x-api-key"], KEY);
        assert!(!request.headers.contains_key("x-access-token"));
        match mode {
            7 => return Reply::json(404, &json!({"error":KEY})),
            8 => return Reply::json(403, &json!({"error":KEY})),
            13 => {
                return Reply::new(
                    "HTTP/1.1 307 Redirect\r\nLocation: /untrusted?apiKey=private-api-test-key\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                    vec![],
                );
            }
            _ => (),
        }
        let mut body = json!({"sandboxID":if mode==6 {"other1234sandbox"} else {ID},
            "domain": if mode==9 {"other.example"} else {"sandbox.example"},
            "templateID":"immutable-template", "startedAt":if mode==5 {OTHER_START} else {STARTED},
            "state":if matches!(mode, 1 | 19) {"paused"} else {"running"}, "lifecycle":{"autoResume":mode==2},
            "envdAccessToken":TOKEN, "url":"http://untrusted.invalid"});
        if mode == 3 {
            body.as_object_mut().unwrap().remove("lifecycle");
        }
        if mode == 4 {
            body["lifecycle"] = json!({});
        }
        if matches!(mode, 18..=20) {
            body.as_object_mut().unwrap().remove("domain");
        }
        if mode == 20 {
            body["startedAt"] = json!(OTHER_START);
        }
        Reply::json(200, &body)
    }

    fn data(request: &Request) {
        assert_eq!(request.method, "POST");
        assert_eq!(request.headers["x-access-token"], TOKEN);
        assert_eq!(request.headers["e2b-sandbox-id"], ID);
        assert_eq!(request.headers["e2b-sandbox-port"], "49983");
        assert_eq!(request.headers["connect-protocol-version"], "1");
        assert!(!request.headers.contains_key("x-api-key"));
        assert!(!request.headers.contains_key("authorization"));
        assert!(!request.path.contains(KEY) && !request.path.contains(TOKEN));
        assert!(!request.body.windows(KEY.len()).any(|w| w == KEY.as_bytes()));
        assert!(
            !request
                .body
                .windows(TOKEN.len())
                .any(|w| w == TOKEN.as_bytes())
        );
    }

    fn start_request(request: &Request) -> Value {
        data(request);
        assert_eq!(request.path, "/process.Process/Start");
        assert_eq!(request.headers["content-type"], "application/connect+json");
        assert_eq!(request.body[0], 0);
        let body = &request.body[5..];
        assert_eq!(
            u32::from_be_bytes(request.body[1..5].try_into().unwrap()) as usize,
            body.len()
        );
        let decoded: Value = serde_json::from_slice(body).unwrap();
        assert!(decoded.get("pty").is_none());
        assert!(decoded.get("user").is_none());
        assert!(decoded["process"].get("envs").is_none());
        assert_eq!(decoded["process"]["cwd"], "/app");
        if decoded["stdin"] == true {
            assert_eq!(request.headers["connect-timeout-ms"], "30000");
        } else {
            assert!(!request.headers.contains_key("connect-timeout-ms"));
        }
        decoded
    }

    fn frame(flag: u8, payload: &Value) -> Vec<u8> {
        let body = serde_json::to_vec(payload).unwrap();
        let mut frame = vec![flag];
        frame.extend_from_slice(&u32::try_from(body.len()).unwrap().to_be_bytes());
        frame.extend(body);
        frame
    }

    fn event(payload: &Value) -> Vec<u8> {
        frame(0, &json!({"event":payload}))
    }

    fn stream(mut frames: Vec<u8>) -> Reply {
        let splits = [1.min(frames.len()), 15.min(frames.len())];
        let last = frames.split_off(splits[1]);
        let middle = frames.split_off(splits[0]);
        let mut chunks: Vec<Vec<u8>> = [frames, middle, last]
            .into_iter()
            .filter(|part| !part.is_empty())
            .map(|part| {
                let mut chunk = format!("{:x}\r\n", part.len()).into_bytes();
                chunk.extend(part);
                chunk.extend(b"\r\n");
                chunk
            })
            .collect();
        chunks.push(b"0\r\n\r\n".to_vec());
        Reply::new(
            "HTTP/1.1 200 OK\r\nContent-Type: application/connect+json\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n",
            chunks,
        )
    }

    fn start_event() -> Vec<u8> {
        event(&json!({"start":{"pid":12}}))
    }

    fn end(code: i32, terminal: bool) -> Vec<u8> {
        let mut bytes = if code == 0 {
            event(&json!({"end":{"exited":true}}))
        } else {
            event(
                &json!({"end":{"exited":true,"exitCode":code,"error":format!("exit status {code}")}}),
            )
        };
        if terminal {
            bytes.extend(frame(2, &json!({})));
        }
        bytes
    }

    #[tokio::test]
    async fn control_plane_gates_all_data_plane_access() {
        let guest = Mock::tcp(|_| panic!("data plane reached on rejection")).await;
        for (mode, error) in [
            (1, Error::Unavailable),
            (2, Error::Unavailable),
            (3, Error::Unavailable),
            (4, Error::Unavailable),
            (5, Error::Stale),
            (6, Error::Stale),
            (7, Error::Unavailable),
            (8, Error::Denied),
            (9, Error::Stale),
            (13, Error::Io),
        ] {
            let control = Mock::tcp(move |req| control(&req, mode)).await;
            let source = source(&control, &guest, false, None);
            assert!(control.take().is_empty());
            assert_eq!(denied_open(&source).await, error);
            assert_eq!(control.take().len(), 1);
            assert!(guest.take().is_empty());
            for secret in [KEY, TOKEN] {
                assert!(
                    !format!("{source:?} {:?} {error:?} {error}", source.descriptor())
                        .contains(secret)
                );
            }
        }
        let control_mock = Mock::tcp(|req| control(&req, 0)).await;
        assert_eq!(
            denied_open(&source(&control_mock, &guest, false, Some("wrong-secret"))).await,
            Error::Denied
        );
        assert!(guest.take().is_empty());
    }

    #[tokio::test]
    async fn omitted_e2b_domain_uses_only_an_explicit_control_plane_default() {
        let guest = Mock::tcp(|req| {
            assert_eq!(
                start_request(&req)["process"]["args"],
                json!(["-c", "pwd -P"])
            );
            let mut bytes = start_event();
            bytes.extend(event(
                &json!({"data":{"stdout":STANDARD.encode(b"/app\n")}}),
            ));
            bytes.extend(end(0, true));
            stream(bytes)
        })
        .await;
        for (mode, default, expected) in [
            (18, None, Some(Error::Stale)),
            (18, Some("wrong.example"), Some(Error::Stale)),
            (18, Some("SANDBOX.EXAMPLE"), None),
            (19, None, Some(Error::Unavailable)),
            (19, Some("sandbox.example"), Some(Error::Unavailable)),
            (9, Some("sandbox.example"), Some(Error::Stale)),
            (20, Some("sandbox.example"), Some(Error::Stale)),
        ] {
            let control = Mock::tcp(move |req| control(&req, mode)).await;
            let endpoint =
                E2bEndpoint::new(&control.address, &guest.address, KEY, Some(TOKEN)).unwrap();
            let endpoint = if let Some(domain) = default {
                endpoint.with_default_domain(domain).unwrap()
            } else {
                endpoint
            };
            let source = bound_source(endpoint, false);
            if let Some(error) = expected {
                assert_eq!(denied_open(&source).await, error);
                assert!(guest.take().is_empty());
            } else {
                assert!(open(&source).await.is_ok());
                assert_eq!(guest.take().len(), 1);
            }
        }
    }

    #[tokio::test]
    async fn terminal_connect_event_bounds_dual_streams_and_prevents_retry() {
        let mode = Arc::new(AtomicUsize::new(0));
        let control_mock = Mock::tcp({
            let mode = mode.clone();
            move |req| control(&req, mode.load(Ordering::SeqCst))
        })
        .await;
        let guest = Mock::tcp({ let mode = mode.clone(); move |req| {
            let input = start_request(&req);
            assert_eq!(input["stdin"], false);
            assert!(input.get("tag").is_none());
            assert_eq!(input["process"]["cmd"], "/bin/sh");
            let mut bytes = start_event();
            if input["process"]["args"] == json!(["-c","pwd -P"]) {
                bytes.extend(event(&json!({"data":{"stdout":STANDARD.encode(b"/app\n")}})));
                bytes.extend(end(0, true));
                return stream(bytes);
            }
            assert_eq!(input["process"]["args"],json!(["-c","printf 'hello'"]));
            match mode.load(Ordering::SeqCst) {
                10 => return Reply::lost(),
                11 => return stream(vec![0,255,255,255,255]),
                12 => return stream(vec![0,0,0,0,2,b'x']),
                14 => return stream(frame(2, &json!({"error":{"code":"unauthenticated","message":TOKEN}}))),
                15 => return Reply::new("HTTP/1.1 307 Redirect\r\nLocation: /unexpected\r\nContent-Length: 0\r\nConnection: close\r\n\r\n", vec![]),
                16 => mode.store(5, Ordering::SeqCst), // Drift after Start was admitted.
                _ => (),
            }
            bytes.extend(event(&json!({"keepalive":{}})));
            for (channel, byte) in [("stdout", b'o'), ("stderr", b'e')] {
                bytes.extend(event(&json!({"data":{(channel):STANDARD.encode(vec![byte; 71_000])}})));
            }
            bytes.extend(end(3, mode.load(Ordering::SeqCst) != 17));
            stream(bytes)
        } }).await;
        let execution = open(&source(&control_mock, &guest, false, Some(TOKEN)))
            .await
            .unwrap();
        guest.take();
        for (case, expected) in [(2, Error::Unavailable), (5, Error::Stale)] {
            mode.store(case, Ordering::SeqCst);
            assert!(
                matches!(execution.shell(command(),CancellationToken::new()).await, Err(error) if error==expected)
            );
            assert!(guest.take().is_empty());
        }
        mode.store(0, Ordering::SeqCst);
        let output = assert_shell(
            execution
                .shell(command(), CancellationToken::new())
                .await
                .unwrap(),
            3,
        );
        let safe = format!("{output:?}");
        assert!(!safe.contains(TOKEN) && !safe.contains(KEY));
        for (output, byte) in [(output.stdout.unwrap(), "o"), (output.stderr.unwrap(), "e")] {
            assert_eq!(output.text, byte.repeat(PAGE_BYTES));
            assert_eq!(output.omitted_before_bytes, 71_000 - RING_BYTES as u64);
        }
        assert_eq!(guest.take().len(), 1);
        for case in [10, 11, 12, 14, 15, 16, 17] {
            mode.store(case, Ordering::SeqCst);
            let result = execution.shell(command(), CancellationToken::new()).await;
            assert!(
                matches!(result, Err(ref error) if *error==if case==14 {Error::Denied} else {Error::UnknownEffect}),
                "{case}: {result:?}"
            );
            assert_eq!(guest.take().len(), 1);
        }
    }

    #[tokio::test]
    async fn cancellation_reports_dispatch_uncertainty_without_replay() {
        let cancel = CancellationToken::new();
        let control_mock = Mock::tcp(|request| control(&request, 0)).await;
        let guest = Mock::tcp({
            let cancel = cancel.clone();
            move |request| {
                let start = start_request(&request);
                if start["process"]["args"] == json!(["-c", "pwd -P"]) {
                    let mut bytes = start_event();
                    bytes.extend(event(
                        &json!({"data":{"stdout":STANDARD.encode(b"/app\n")}}),
                    ));
                    bytes.extend(end(0, true));
                    return stream(bytes);
                }
                // The mock has received the Start POST by the time this signal is observable.
                cancel.cancel();
                Reply::lost()
            }
        })
        .await;
        let execution = open(&source(&control_mock, &guest, false, None))
            .await
            .unwrap();
        guest.take();
        let already_cancelled = CancellationToken::new();
        already_cancelled.cancel();
        assert!(matches!(
            execution.shell(command(), already_cancelled).await,
            Err(Error::Cancelled)
        ));
        assert!(guest.take().is_empty());
        assert!(matches!(
            execution.shell(command(), cancel).await,
            Err(Error::UnknownEffect)
        ));
        assert_eq!(guest.take().len(), 1);
    }

    #[tokio::test]
    async fn file_worker_input_is_bounded_and_addressed_by_private_tags() {
        let control_mock = Mock::tcp(|request| control(&request, 0)).await;
        let count = Arc::new(AtomicUsize::new(0));
        let guest = Mock::tcp({
            let count = count.clone();
            move |request| {
                if request.path == "/process.Process/SendInput" {
                    data(&request);
                    assert_eq!(request.headers["content-type"], "application/json");
                    let body: Value = serde_json::from_slice(&request.body).unwrap();
                    assert!(
                        body["process"]["tag"]
                            .as_str()
                            .unwrap()
                            .starts_with("owlagent-")
                    );
                    let payload = STANDARD
                        .decode(body["input"]["stdin"].as_str().unwrap())
                        .unwrap();
                    let metadata = u32::from_be_bytes(payload[..4].try_into().unwrap()) as usize;
                    let input = u32::from_be_bytes(payload[4..8].try_into().unwrap()) as usize;
                    assert_eq!(payload.len(), 8 + metadata + input);
                    return Reply::json(200, &json!({}));
                }
                let input = start_request(&request);
                assert_eq!(input["stdin"], true);
                assert_eq!(input["process"]["cmd"], "/usr/bin/python3");
                let mut frames = start_event();
                let payload = if count.fetch_add(1, Ordering::SeqCst) == 0 {
                    b"\0\0\0\x0e{\"ready\":true}".to_vec()
                } else {
                    let body = b"{\"kind\":\"changed\",\"bytes_written\":3}";
                    let mut data = u32::try_from(body.len()).unwrap().to_be_bytes().to_vec();
                    data.extend(body);
                    data
                };
                frames.extend(event(&json!({"data":{"stdout":STANDARD.encode(payload)}})));
                frames.extend(end(0, true));
                stream(frames)
            }
        })
        .await;
        let execution = open(&source(&control_mock, &guest, true, None))
            .await
            .unwrap();
        let result = execution
            .files(
                FileRequest {
                    path: "/app/file".into(),
                    excluded: vec![],
                    operation: FileOperation::Write {
                        bytes: bytes::Bytes::from_static(b"\0\x80\xff"),
                        overwrite: false,
                    },
                },
                CancellationToken::new(),
            )
            .await
            .unwrap();
        assert!(matches!(
            result,
            FileResponse::Changed {
                bytes_written: Some(3)
            }
        ));
        let requests = guest.take();
        assert_eq!(requests.len(), 4);
        let mut tags = Vec::new();
        for [start, send] in requests.as_chunks::<2>().0 {
            let start = start_request(start);
            let send: Value = serde_json::from_slice(&send.body).unwrap();
            assert_eq!(start["tag"], send["process"]["tag"]);
            tags.push(start["tag"].clone());
        }
        assert_ne!(tags[0], tags[1]);
        let send: Value = serde_json::from_slice(&requests[3].body).unwrap();
        let raw = STANDARD
            .decode(send["input"]["stdin"].as_str().unwrap())
            .unwrap();
        assert_eq!(&raw[raw.len() - 3..], b"\0\x80\xff");
    }
}

#[cfg(target_os = "linux")]
mod helper {
    use super::*;
    use bytes::Bytes;
    use std::{
        ffi::OsString,
        fs,
        io::Write,
        os::unix::{ffi::OsStringExt, fs::symlink, process::ExitStatusExt},
        path::Path,
        process::{Command as LocalCommand, Stdio},
        sync::atomic::{AtomicUsize, Ordering},
        task::Poll,
    };

    struct Tree {
        temp: tempfile::TempDir,
        config: Config,
    }

    impl Tree {
        fn new() -> Self {
            // tmpfs preserves raw POSIX names even on Hosts whose main filesystem enforces UTF-8.
            let temp = tempfile::tempdir_in("/dev/shm").unwrap();
            let root = temp.path().to_str().unwrap();
            let config = Config::new(
                TargetEvidence {
                    namespace: "fixture".into(),
                    target: "one".into(),
                    generation: "test".into(),
                },
                root,
                root,
                None,
                Some("/usr/bin/python3".into()),
            )
            .unwrap();
            Self { temp, config }
        }

        fn child(&self, name: &str) -> String {
            self.temp.path().join(name).to_str().unwrap().into()
        }

        fn execute(
            &self,
            path: &str,
            excluded: &[&str],
            operation: FileOperation,
            prelude: &str,
        ) -> Result<FileResponse> {
            let call = files::Call::new(
                &self.config,
                &FileRequest {
                    path: self.child(path),
                    excluded: excluded.iter().map(|x| self.child(x)).collect(),
                    operation,
                },
            )?;
            let output = python(call.command, prelude);
            files::response(call.response, &output).expect("valid helper frame")
        }

        fn call(&self, path: &str, operation: FileOperation) -> Result<FileResponse> {
            self.execute(path, &[], operation, "")
        }
    }

    fn python(command: Command, prelude: &str) -> Vec<u8> {
        let mut argv = command.argv;
        if !prelude.is_empty() {
            argv[4] = format!("{prelude}\n{}", argv[4]);
        }
        let mut child = LocalCommand::new(command.executable)
            .args(argv)
            .current_dir(command.cwd)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        child
            .stdin
            .take()
            .unwrap()
            .write_all(&command.stdin.unwrap())
            .unwrap();
        let output = child.wait_with_output().unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        output.stdout
    }

    fn write(input: Vec<u8>) -> FileOperation {
        FileOperation::Write {
            bytes: Bytes::from(input),
            overwrite: false,
        }
    }

    fn list(offset: usize, limit: usize) -> FileOperation {
        FileOperation::List {
            recursive: true,
            offset,
            limit,
        }
    }

    #[test]
    fn probe_and_full_binary_reads_use_frames_not_output_rings() {
        let tree = Tree::new();
        let (command, expected) = files::probe(&tree.config).unwrap();
        assert_eq!(python(command, ""), expected);
        let payload = (0..=255).cycle().take(1024 * 1024).collect::<Vec<_>>();
        let file = "$(touch WRONG); '\"\n👋.bin";
        assert!(matches!(
            tree.call(file, write(payload.clone())).unwrap(),
            FileResponse::Changed {
                bytes_written: Some(1_048_576)
            }
        ));
        assert!(!Path::new(&tree.child("WRONG")).exists());
        assert!(
            matches!(tree.call(file, FileOperation::Stream {offset:1,limit:1024*1024}).unwrap(),
            FileResponse::Bytes {data,next_offset:1_048_576,has_more:false} if data==payload[1..])
        );
        assert!(matches!(
            tree.call(file, write(b"replacement".to_vec())),
            Err(Error::Conflict)
        ));
        assert!(
            matches!(tree.call(file,FileOperation::Stat).unwrap(),FileResponse::Stat(info) if info.kind==crate::environment::FileKind::File && info.size==1_048_576)
        );
        assert!(matches!(
            tree.call(
                file,
                FileOperation::Patch {
                    old: "a".into(),
                    new: "b".into()
                }
            ),
            Err(Error::Unrepresentable)
        ));
    }

    #[test]
    fn descriptor_paths_reject_links_fifo_invalid_names_and_prune_shadows() {
        let tree = Tree::new();
        fs::create_dir(tree.child("visible")).unwrap();
        fs::create_dir(tree.child("visible/shadow")).unwrap();
        fs::write(tree.child("visible/file"), b"ok").unwrap();
        symlink("/", tree.child("visible/shadow/link")).unwrap();
        symlink("visible", tree.child("link")).unwrap();
        assert!(
            LocalCommand::new("mkfifo")
                .arg(tree.child("fifo"))
                .status()
                .unwrap()
                .success()
        );
        for path in ["link", "link/file", "fifo"] {
            assert!(matches!(
                tree.call(
                    path,
                    FileOperation::Read {
                        offset: 0,
                        limit: 4
                    }
                ),
                Err(Error::InvalidPath)
            ));
        }
        fs::write(
            tree.temp
                .path()
                .join("visible/shadow")
                .join(OsString::from_vec(vec![0xff])),
            b"no",
        )
        .unwrap();
        let page = tree
            .execute("visible", &["visible/shadow"], list(0, 2), "")
            .unwrap();
        assert!(
            matches!(page,FileResponse::Entries {entries,has_more:false} if entries.len()==1 && entries[0].path==tree.child("visible/file"))
        );
        assert!(matches!(
            tree.call("visible", list(0, 20)),
            Err(Error::Unrepresentable)
        ));
        let operations = [
            FileOperation::Move {
                destination: tree.child("dest"),
                recursive: true,
            },
            FileOperation::Remove { recursive: true },
        ];
        for op in operations {
            assert!(matches!(
                tree.execute("visible", &["visible/shadow"], op, ""),
                Err(Error::Denied)
            ));
        }
        assert!(matches!(
            tree.call("", FileOperation::Remove { recursive: true }),
            Err(Error::InvalidPath)
        ));
        assert!(Path::new(&tree.child("visible/file")).exists());
    }

    #[test]
    fn literal_search_unique_patch_pagination_and_non_overwriting_move() {
        let tree = Tree::new();
        let file = "text";
        fs::write(tree.child(file), "aaaa\n🦉OWL\r\n🦉OWL\n").unwrap();
        let patch = |old: &str, new: &str| FileOperation::Patch {
            old: old.into(),
            new: new.into(),
        };
        assert!(matches!(
            tree.call(file, patch("aaa", "x")),
            Err(Error::Conflict)
        ));
        assert!(matches!(
            tree.call(file, patch("aaaa", "unique")),
            Ok(FileResponse::Changed {
                bytes_written: Some(_)
            })
        ));
        let search = |offset, regex| FileOperation::Search {
            literal: "OWL".into(),
            regex,
            offset,
            limit: 1,
            line_bytes: 3,
        };
        assert!(matches!(
            tree.call(file, search(0, true)),
            Err(Error::Unsupported)
        ));
        assert!(
            matches!(tree.call(file,search(0,false)).unwrap(),FileResponse::Matches {matches,has_more:true} if matches[0].line==2 && matches[0].text.is_empty() && matches[0].truncated)
        );
        assert!(
            matches!(tree.call(file,search(1,false)).unwrap(),FileResponse::Matches {matches,has_more:false} if matches[0].line==3)
        );

        fs::create_dir(tree.child("a")).unwrap();
        fs::write(tree.child("a/child"), b"new").unwrap();
        fs::create_dir(tree.child("destination")).unwrap();
        assert!(
            matches!(tree.call("",list(0,1)).unwrap(),FileResponse::Entries {entries,has_more:true} if entries[0].path==tree.child("a"))
        );
        assert!(
            matches!(tree.call("",list(1,1)).unwrap(),FileResponse::Entries {entries,has_more:true} if entries[0].path==tree.child("a/child"))
        );
        let move_to = |name, recursive| FileOperation::Move {
            destination: tree.child(name),
            recursive,
        };
        assert!(matches!(
            tree.call("a", move_to("a/sub", true)),
            Err(Error::InvalidPath)
        ));
        assert!(matches!(
            tree.call("a", move_to("destination", true)),
            Err(Error::Conflict)
        ));
        assert!(matches!(
            tree.call("a", move_to("new", false)),
            Err(Error::Unsupported)
        ));
        assert!(matches!(
            tree.call("a", move_to("new", true)),
            Ok(FileResponse::Changed {
                bytes_written: None
            })
        ));
        assert!(matches!(
            tree.call("new", FileOperation::Remove { recursive: false }),
            Err(Error::Unsupported)
        ));
        assert!(matches!(
            tree.call("new", FileOperation::Remove { recursive: true }),
            Ok(FileResponse::Changed {
                bytes_written: None
            })
        ));
        assert!(!Path::new(&tree.child("new/child")).exists());
    }

    #[test]
    fn read_and_stream_reject_offsets_past_the_open_file() {
        let tree = Tree::new();
        fs::write(tree.child("text"), "abc").unwrap();
        for offset in [3, 4, u64::MAX] {
            for operation in [
                FileOperation::Read { offset, limit: 4 },
                FileOperation::Stream { offset, limit: 4 },
            ] {
                let result = tree.call("text", operation);
                if offset == 3 {
                    assert!(
                        matches!(result.unwrap(), FileResponse::Bytes { data, next_offset:3, has_more:false } if data.is_empty())
                    );
                } else {
                    assert!(matches!(result, Err(Error::InvalidOffset)));
                }
            }
        }
    }

    #[test]
    fn directory_observations_do_not_follow_links_or_open_special_files() {
        use crate::environment::FileKind;
        let tree = Tree::new();
        fs::create_dir(tree.child("inside")).unwrap();
        fs::create_dir(tree.child("outside")).unwrap();
        fs::write(tree.child("inside/allowed"), "match here").unwrap();
        fs::write(tree.child("outside/private"), "match there").unwrap();
        symlink(tree.child("outside"), tree.child("inside/linked-directory")).unwrap();
        symlink(
            tree.child("outside/private"),
            tree.child("inside/linked-file"),
        )
        .unwrap();
        assert!(
            LocalCommand::new("mkfifo")
                .arg(tree.child("inside/pipe"))
                .status()
                .unwrap()
                .success()
        );
        let FileResponse::Entries {
            entries,
            has_more: false,
        } = tree.call("inside", list(0, 10)).unwrap()
        else {
            panic!("expected complete directory page")
        };
        assert_eq!(
            entries
                .into_iter()
                .map(|entry| (entry.path, entry.kind))
                .collect::<Vec<_>>(),
            [
                (tree.child("inside/allowed"), FileKind::File),
                (tree.child("inside/linked-directory"), FileKind::Other),
                (tree.child("inside/linked-file"), FileKind::Other),
                (tree.child("inside/pipe"), FileKind::Other)
            ]
        );
        let search = FileOperation::Search {
            literal: "match".into(),
            regex: false,
            offset: 0,
            limit: 10,
            line_bytes: 50,
        };
        assert!(
            matches!(tree.call("inside", search).unwrap(), FileResponse::Matches { matches, has_more:false }
            if matches.len()==1 && matches[0].path==tree.child("inside/allowed") && matches[0].text=="match here")
        );
        assert!(matches!(
            tree.call("inside/linked-file", FileOperation::Stat),
            Err(Error::InvalidPath)
        ));
        assert!(matches!(
            tree.call("inside", FileOperation::Remove { recursive: true }),
            Err(Error::InvalidPath)
        ));
        assert!(matches!(
            tree.call(
                "inside",
                FileOperation::Move {
                    destination: tree.child("moved"),
                    recursive: true
                }
            ),
            Err(Error::InvalidPath)
        ));
        assert!(Path::new(&tree.child("inside/allowed")).exists());
    }

    #[test]
    fn new_file_failure_after_exclusive_create_is_partial() {
        let tree = Tree::new();
        let fault = "import errno, os\ndef fail_after_open(fd):\n    raise OSError(errno.EIO, 'injected fstat error')\nos.fstat = fail_after_open";
        let request = FileOperation::Write {
            bytes: Bytes::from_static(b"new"),
            overwrite: true,
        };
        assert!(matches!(
            tree.execute("created", &[], request, fault),
            Err(Error::PartialWrite)
        ));
        assert_eq!(fs::read(tree.child("created")).unwrap(), b"");
    }

    #[test]
    fn ambiguous_mutation_io_is_unknown_effect() {
        let reply = b"{\"kind\":\"error\",\"code\":\"io\"}";
        let mut frame = u32::try_from(reply.len()).unwrap().to_be_bytes().to_vec();
        frame.extend_from_slice(reply);
        for shape in [files::Shape::Written, files::Shape::Changed] {
            assert!(matches!(
                files::response(shape, &frame),
                Some(Err(Error::UnknownEffect))
            ));
        }
        assert!(matches!(
            files::response(files::Shape::Stat, &frame),
            Some(Err(Error::Io))
        ));
    }

    #[tokio::test]
    async fn incomplete_stdin_with_open_pipe_exits_without_mutating() {
        let tree = Tree::new();
        let request = FileRequest {
            path: tree.child("incomplete"),
            excluded: vec![],
            operation: write(b"payload".to_vec()),
        };
        let Command {
            executable,
            mut argv,
            cwd,
            stdin,
        } = files::Call::new(&tree.config, &request).unwrap().command;
        let prelude = "import signal\nreal_alarm = signal.alarm\nsignal.alarm = lambda seconds: real_alarm(1 if seconds else 0)";
        argv[4] = format!("{prelude}\n{}", argv[4]);
        let mut child = tokio::process::Command::new(executable)
            .args(argv)
            .current_dir(cwd)
            .stdin(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let input = stdin.unwrap();
        let mut pipe = child.stdin.take().unwrap();
        pipe.write_all(&input[..input.len() - 1]).await.unwrap();
        let status = tokio::time::timeout(Duration::from_secs(5), child.wait())
            .await
            .expect("helper must time out with stdin still open")
            .unwrap();
        assert_eq!(status.signal(), Some(14)); // SIGALRM on Linux.
        assert!(!Path::new(&tree.child("incomplete")).exists());
        drop(pipe);
    }

    #[derive(Default)]
    struct HelperGate {
        attempts: AtomicUsize,
        first: tokio::sync::Notify,
    }

    impl Backend for Arc<HelperGate> {
        async fn run(
            &self,
            command: Command,
            output: &mut Capture,
            effectful: bool,
            dispatch: Dispatch<'_>,
        ) -> Result<i32> {
            if effectful && self.attempts.fetch_add(1, Ordering::SeqCst) == 0 {
                self.first.notified().await;
            }
            dispatch.check()?;
            let bytes = tokio::task::spawn_blocking(move || python(command, ""))
                .await
                .unwrap();
            output.push(true, &bytes)?;
            Ok(0)
        }
    }

    #[tokio::test]
    async fn concurrent_patches_serialize_and_queued_cancellation_or_revocation_never_dispatches() {
        let tree = Tree::new();
        let path = tree.child("text");
        fs::write(&path, "alpha bravo").unwrap();
        let gate = Arc::new(HelperGate::default());
        let execution =
            Execution::open(tree.config.clone(), gate.clone(), CancellationToken::new())
                .await
                .unwrap();
        let request = |operation| FileRequest {
            path: path.clone(),
            excluded: vec![],
            operation,
        };
        let change = |old: &str, new: &str| {
            request(FileOperation::Patch {
                old: old.into(),
                new: new.into(),
            })
        };
        let mut first = execution.files(change("alpha", "ALPHA"), CancellationToken::new());
        let mut second = execution.files(change("bravo", "BRAVO"), CancellationToken::new());
        let cancel = CancellationToken::new();
        let mut cancelled = execution.files(change("bravo", "cancelled"), cancel.clone());
        let allowed = std::sync::atomic::AtomicBool::new(true);
        let authorize = || allowed.load(Ordering::SeqCst);
        let operation = owlagent_core::OperationId::new("revoked-while-queued");
        let never_cancelled = CancellationToken::new();
        let mut revoked = execution.files_for(
            change("bravo", "revoked"),
            never_cancelled.clone(),
            EffectContext {
                operation: &operation,
                authorized: &authorize,
            },
        );
        // Observe the first helper and each later call waiting for the write permit.
        std::future::poll_fn(|cx| {
            assert!(first.as_mut().poll(cx).is_pending());
            assert!(second.as_mut().poll(cx).is_pending());
            assert!(cancelled.as_mut().poll(cx).is_pending());
            assert!(revoked.as_mut().poll(cx).is_pending());
            assert_eq!(gate.attempts.load(Ordering::SeqCst), 1);
            Poll::Ready(())
        })
        .await;
        cancel.cancel();
        assert!(matches!(cancelled.await, Err(Error::Cancelled)));
        assert!(matches!(
            execution
                .files(request(FileOperation::Stat), CancellationToken::new())
                .await,
            Ok(FileResponse::Stat(_))
        ));
        allowed.store(false, Ordering::SeqCst);
        gate.first.notify_one();
        let (first, second, revoked) = tokio::join!(first, second, revoked);
        assert!(first.is_ok() && second.is_ok());
        assert!(matches!(revoked, Err(Error::Denied)));
        assert!(!never_cancelled.is_cancelled());
        assert_eq!(gate.attempts.load(Ordering::SeqCst), 2);
        assert_eq!(fs::read_to_string(path).unwrap(), "ALPHA BRAVO");
    }

    #[tokio::test]
    async fn combined_probe_checks_the_host_shell_without_executing_it() {
        let mut tree = Tree::new();
        tree.config.shell = Some(shell());
        let backend = Arc::new(HelperGate::default());
        assert!(
            Execution::open(
                tree.config.clone(),
                backend.clone(),
                CancellationToken::new()
            )
            .await
            .is_ok()
        );
        let candidate = tree.child("invalid-shell");
        for exists in [false, true] {
            if exists {
                fs::write(&candidate, "#!/bin/sh\nexit 99").unwrap();
            }
            tree.config.shell.as_mut().unwrap().executable = (&candidate).into();
            assert!(matches!(
                Execution::open(
                    tree.config.clone(),
                    backend.clone(),
                    CancellationToken::new()
                )
                .await,
                Err(Error::Unavailable)
            ));
        }
    }

    #[test]
    fn real_partial_mutations_have_typed_failures() {
        let tree = Tree::new();
        let limited = "import resource, signal\nsignal.signal(signal.SIGXFSZ, signal.SIG_IGN)\nresource.setrlimit(resource.RLIMIT_FSIZE, (1, 1))";
        assert!(matches!(
            tree.execute("partial", &[], write(b"abc".to_vec()), limited),
            Err(Error::PartialWrite)
        ));
        assert_eq!(fs::read(tree.child("partial")).unwrap(), b"a");
        fs::create_dir(tree.child("tree")).unwrap();
        fs::write(tree.child("tree/a"), b"a").unwrap();
        fs::write(tree.child("tree/b"), b"b").unwrap();
        let fault = "import os, errno\noriginal_unlink = os.unlink\ndef unlink(name, *, dir_fd):\n    if name == 'b':\n        raise OSError(errno.EIO, 'deterministic second-entry failure')\n    original_unlink(name, dir_fd=dir_fd)\nos.unlink = unlink";
        assert!(matches!(
            tree.execute(
                "tree",
                &[],
                FileOperation::Remove { recursive: true },
                fault
            ),
            Err(Error::PartialRemoval)
        ));
        assert!(!Path::new(&tree.child("tree/a")).exists());
        assert!(Path::new(&tree.child("tree/b")).exists());
    }
}
