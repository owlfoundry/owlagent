use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{
        Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
};

use owlagent_core::{
    CallKey, EffectDisposition, ExecutionId, HistoryScope, LineageId, OperationId, ResponseId,
    RunId, TargetOccurrence, TerminalEffectOutcome, ThreadId,
};
use reqwest::header::{self, HeaderMap, HeaderValue};
use time::{OffsetDateTime, format_description::well_known::Rfc3339};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    sync::watch,
};

use crate::{
    checkpoint::EffectFrontier,
    run::RunLimits,
    schema::SchemaValidator,
    tools::{AdmissionKey, AdmissionRequest, EffectOwner, ExecutionLease, OrderingPolicy},
};

use super::*;

async fn request(socket: &mut TcpStream) -> Option<(BTreeMap<String, String>, Value)> {
    request_at(socket, "/mcp").await
}

async fn request_at(
    socket: &mut TcpStream,
    path: &str,
) -> Option<(BTreeMap<String, String>, Value)> {
    let mut socket = BufReader::new(socket);
    let mut line = String::new();
    if socket.read_line(&mut line).await.unwrap() == 0 {
        return None; // The old owner may close a connection before sending the request.
    }
    assert_eq!(line, format!("POST {path} HTTP/1.1\r\n"));
    let mut headers = BTreeMap::<String, String>::new();
    loop {
        line.clear();
        assert_ne!(socket.read_line(&mut line).await.unwrap(), 0);
        if line == "\r\n" {
            break;
        }
        let (name, value) = line.split_once(':').unwrap();
        headers.insert(name.to_ascii_lowercase(), value.trim().into());
    }
    let length: usize = headers["content-length"].parse().unwrap();
    let mut body = vec![0; length];
    socket.read_exact(&mut body).await.unwrap();
    let body: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(headers["mcp-protocol-version"], PROTOCOL_VERSION);
    assert_eq!(headers["mcp-method"], body["method"]);
    assert_eq!(headers["accept"], "application/json, text/event-stream");
    assert_eq!(
        body["params"]["_meta"]["io.modelcontextprotocol/protocolVersion"],
        PROTOCOL_VERSION
    );
    Some((headers, body))
}

async fn reply(socket: &mut TcpStream, media: &str, body: &str) {
    let headers = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: {media}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    socket.write_all(headers.as_bytes()).await.unwrap();
    for chunk in body.as_bytes().chunks(11) {
        socket.write_all(chunk).await.unwrap();
        tokio::task::yield_now().await;
    }
}

fn binding(endpoint: String, allow_hop: Arc<HttpHopPolicy>) -> HttpBinding {
    let mut headers = HeaderMap::new();
    headers.insert(
        header::AUTHORIZATION,
        HeaderValue::from_static("Bearer fixture"),
    );
    headers.insert(header::COOKIE, HeaderValue::from_static("session=fixture"));
    HttpBinding {
        endpoint,
        headers,
        allow_hop,
        proxies: ProxyRouting::default(),
    }
}

fn endpoint(port: &TcpListener) -> String {
    format!("http://{}/mcp", port.local_addr().unwrap())
}

#[tokio::test]
async fn http_rejections_and_invalid_replies_are_not_optional_disconnects() {
    for reply in [
        "401 Unauthorized\r\nContent-Type: text/plain",
        "403 Forbidden",
        "200 OK\r\nContent-Type: application/json",
        "302 Found\r\nLocation: https://outside.invalid/mcp",
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let http = http::Http::new(
            binding(endpoint(&listener), Arc::new(|_, _, _, _| true)),
            Some(["127.0.0.1".to_owned()].into()),
            PrivateNetworkAccess::AllowLocal,
        )
        .ok()
        .unwrap();
        let client = wire::Client::new(wire::Channel::Http(Box::new(http)), McpLimits::default());
        let mut rpc = client.message("tools/list", json!({}), json!({}));
        rpc.allow_redirects = true;
        let cancel = CancellationToken::new();
        let serve = async {
            let (mut socket, _) = listener.accept().await.unwrap();
            request(&mut socket).await.unwrap();
            let body =
                format!("HTTP/1.1 {reply}\r\nContent-Length: 1\r\nConnection: close\r\n\r\n!");
            socket.write_all(body.as_bytes()).await.unwrap();
        };
        let (result, ()) = tokio::join!(
            client.rpc(rpc, Instant::now() + Duration::from_secs(2), &cancel),
            serve
        );
        assert!(matches!(result, Err(wire::Fault::Invalid)));
    }
}

#[tokio::test]
async fn optional_http_source_rejects_interrupted_json_and_sse_frames() {
    use crate::{AgentBuilder, testing::TestHost};
    for (media, partial) in [
        ("application/json", r#"{"jsonrpc":"2.0","#),
        ("text/event-stream", "data: {"),
        ("text/event-stream", "data: {\n"),
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let server = Arc::new(TaskHost {
            endpoint: endpoint(&listener),
            offers: Mutex::new(vec![]),
            cancel: CancellationToken::new(),
            block_replace: false,
        });
        let capability = McpCapability::new("fixture", "local")
            .unwrap()
            .on_error(McpOnError::Skip);
        let host =
            TestHost::new(Arc::new(owlagent_model::testing::TestModel::new())).with_local_network();
        let bindings = host
            .bindings()
            .0
            .with_erased_capability_input(capability.id().clone(), McpRunInput(server));
        let agent = AgentBuilder::new("optional-http")
            .unpriced()
            .capability(capability)
            .build()
            .unwrap();
        let serve = async {
            let (mut socket, _) = listener.accept().await.unwrap();
            request(&mut socket).await.unwrap();
            let reply = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: {media}\r\nContent-Length: 256\r\nConnection: close\r\n\r\n{partial}"
            );
            socket.write_all(reply.as_bytes()).await.unwrap();
            socket.shutdown().await.unwrap();
        };
        let run = async { agent.run("test").host(bindings).await.unwrap() };
        let (result, ()) =
            tokio::time::timeout(Duration::from_secs(3), async { tokio::join!(run, serve) })
                .await
                .unwrap();
        assert!(
            matches!(result.outcome.disposition(), RunDisposition::Failed(error) if error.code == "mcp_binding_denied"),
            "{media}: {:?}",
            result.outcome.disposition()
        );
        assert_eq!(host.evidence().admissions.len(), 0);
    }
}

#[tokio::test]
async fn redirects_are_authorized_per_origin_and_never_replay_mutations() {
    let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let target = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let initial = endpoint(&origin);
    let destination = endpoint(&target);
    let expected = destination.clone();
    let redirects = tokio::spawn(async move {
        for method in ["tools/list", "tools/list", "tools/call"] {
            let (mut socket, _) = origin.accept().await.unwrap();
            let (headers, wire) = request(&mut socket).await.unwrap();
            assert_eq!(wire["method"], method);
            assert_eq!(headers["authorization"], "Bearer fixture");
            socket.write_all(format!("HTTP/1.1 307 Temporary Redirect\r\nLocation: {destination}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").as_bytes()).await.unwrap();
        }
    });
    for (allow, read_only) in [(false, true), (true, true), (true, false)] {
        let expected = expected.clone();
        let http = http::Http::new(
            binding(
                initial.clone(),
                Arc::new(move |url, prev, proxies, direct| {
                    assert!(proxies.is_empty() && direct);
                    prev.is_none() || allow && url.as_str() == expected
                }),
            ),
            Some(BTreeSet::from(["127.0.0.1".into()])),
            PrivateNetworkAccess::AllowLocal,
        )
        .ok()
        .unwrap();
        let client = wire::Client::new(wire::Channel::Http(Box::new(http)), McpLimits::default());
        let (method, params) = if read_only {
            ("tools/list", json!({}))
        } else {
            ("tools/call", json!({"name":"native"}))
        };
        let mut rpc = client.message(method, params, json!({}));
        rpc.allow_redirects = read_only;
        let cancel = CancellationToken::new();
        let dispatch = client.rpc(rpc, Instant::now() + Duration::from_secs(2), &cancel);
        if allow && read_only {
            let serve = async {
                let (mut socket, _) = target.accept().await.unwrap();
                let (headers, wire) = request(&mut socket).await.unwrap();
                assert!(!headers.contains_key("authorization"));
                assert!(!headers.contains_key("cookie"));
                reply(
                    &mut socket,
                    "application/json",
                    &json!({"jsonrpc":"2.0","id":wire["id"],"result":{"resultType":"complete"}})
                        .to_string(),
                )
                .await;
            };
            let (result, ()) = tokio::join!(dispatch, serve);
            assert!(result.is_ok());
        } else {
            assert!(matches!(dispatch.await, Err(wire::Fault::Invalid)));
            assert!(
                tokio::time::timeout(Duration::from_millis(25), target.accept())
                    .await
                    .is_err()
            );
        }
    }
    redirects.await.unwrap();
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "exercise both catalog methods through one HTTP binding"
)]
async fn app_resource_catalogs_follow_authorized_http_redirects() {
    struct AppHost {
        initial: String,
        destination: String,
    }

    impl McpHost for AppHost {
        fn resolve<'a>(
            &'a self,
            _: &'a RunIdentity,
            _: &'a str,
        ) -> BoxFuture<'a, Result<McpBinding, SafeFailure>> {
            Box::pin(async {
                let destination = self.destination.clone();
                Ok(McpBinding {
                    account: "account".into(),
                    revision: "revision".into(),
                    transport: McpTransport::Http(Box::new(binding(
                        self.initial.clone(),
                        Arc::new(move |url, previous, _, _| {
                            previous.is_none() || url.as_str() == destination
                        }),
                    ))),
                })
            })
        }

        fn allows(&self, _: &RunIdentity, _: &McpIdentity, _: McpUse<'_>) -> bool {
            true
        }

        fn schema_compiler(&self) -> Option<&dyn SchemaCompiler> {
            None
        }

        fn supports_mcp_apps(&self) -> bool {
            true
        }
    }

    let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let target = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let destination = endpoint(&target);
    let host = Arc::new(AppHost {
        initial: endpoint(&origin),
        destination: destination.clone(),
    });
    let remote = tokio::spawn(async move {
        let (mut socket, _) = origin.accept().await.unwrap();
        let (_, wire) = request(&mut socket).await.unwrap();
        assert_eq!(wire["method"], "server/discover");
        let result = json!({"resultType":"complete","ttlMs":0,"cacheScope":"private",
            "supportedVersions":[PROTOCOL_VERSION],"capabilities":{"resources":{}}});
        reply(
            &mut socket,
            "application/json",
            &json!({"jsonrpc":"2.0","id":wire["id"],"result":result}).to_string(),
        )
        .await;
        for (method, status, field) in [
            ("resources/list", "307 Temporary Redirect", "resources"),
            (
                "resources/templates/list",
                "308 Permanent Redirect",
                "resourceTemplates",
            ),
        ] {
            let (mut socket, _) = origin.accept().await.unwrap();
            let (_, wire) = request(&mut socket).await.unwrap();
            assert_eq!(wire["method"], method);
            socket.write_all(format!("HTTP/1.1 {status}\r\nLocation: {destination}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").as_bytes()).await.unwrap();
            let (mut socket, _) = target.accept().await.unwrap();
            let (headers, forwarded) = request(&mut socket).await.unwrap();
            assert_eq!(wire, forwarded);
            assert!(!headers.contains_key("authorization"));
            let result = json!({"resultType":"complete","ttlMs":0,"cacheScope":"private", (field):[{"name":method}]});
            reply(
                &mut socket,
                "application/json",
                &json!({"jsonrpc":"2.0","id":wire["id"],"result":result}).to_string(),
            )
            .await;
        }
    });
    let run = RunIdentity {
        history: HistoryScope {
            thread_id: ThreadId::new("thread"),
            lineage_id: LineageId::new("lineage"),
        },
        run_id: RunId::new("run"),
        principal: "principal".into(),
    };
    let cancel = CancellationToken::new();
    let app = McpAppClient::connect(
        host,
        run,
        "fixture",
        McpLimits::default(),
        None,
        PrivateNetworkAccess::AllowLocal,
        &cancel,
    )
    .await
    .unwrap();
    assert_eq!(
        app.list_resources(&cancel).await.unwrap()[0]["name"],
        "resources/list"
    );
    assert_eq!(
        app.list_resource_templates(&cancel).await.unwrap()[0]["name"],
        "resources/templates/list"
    );
    app.close().await.unwrap();
    remote.await.unwrap();
}

#[tokio::test]
async fn redirect_from_a_proxy_to_a_denied_direct_hop_keeps_prior_dispatch_evidence() {
    let target = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let destination = endpoint(&target);
    let proxy = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxy_url = format!("http://{}", proxy.local_addr().unwrap());
    let original = "http://mcp.example/mcp";
    let serve = tokio::spawn(async move {
        let (mut socket, _) = proxy.accept().await.unwrap();
        let (_, body) = request_at(&mut socket, original).await.unwrap();
        assert_eq!(body["method"], "tools/list");
        socket
            .write_all(format!("HTTP/1.1 307 Temporary Redirect\r\nLocation: {destination}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").as_bytes())
            .await
            .unwrap();
    });
    let mut bound = binding(
        original.into(),
        Arc::new(move |url, previous, proxies, direct| {
            if let Some(previous) = previous {
                assert_eq!(previous.as_str(), original);
                assert_eq!(url.host_str(), Some("127.0.0.1"));
                assert!(proxies.is_empty() && direct);
            } else {
                assert_eq!(url.as_str(), original);
                assert_eq!(proxies.len(), 1);
                assert!(!direct);
            }
            true
        }),
    );
    bound.proxies = ProxyRouting {
        http: Some(proxy_url.parse().unwrap()),
        no_proxy: Some("127.0.0.1".into()),
        ..Default::default()
    };
    let transport = http::Http::new(bound, None, PrivateNetworkAccess::Deny)
        .ok()
        .unwrap();
    let client = wire::Client::new(
        wire::Channel::Http(Box::new(transport)),
        McpLimits::default(),
    );
    let mut request = client.message("tools/list", json!({}), json!({}));
    request.allow_redirects = true;
    let result = client
        .rpc(
            request,
            Instant::now() + Duration::from_secs(2),
            &CancellationToken::new(),
        )
        .await;
    assert!(matches!(
        result,
        Err(wire::Fault::AddressDenied { dispatched: true })
    ));
    serve.await.unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(10), target.accept())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn no_proxy_selects_the_guarded_direct_route_and_proxy_failure_never_falls_through() {
    let target = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxy = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxy_url = format!("http://{}", proxy.local_addr().unwrap());
    let serve = tokio::spawn(async move {
        let (socket, _) = proxy.accept().await.unwrap();
        let mut socket = BufReader::new(socket);
        let mut first = String::new();
        socket.read_line(&mut first).await.unwrap();
        assert!(first.starts_with("POST http://127.0.0.1:"));
        // The chosen proxy closes without returning a result.
    });
    for (bypass, access) in [
        (true, PrivateNetworkAccess::Deny),
        (false, PrivateNetworkAccess::AllowLocal),
    ] {
        let mut bound = binding(
            endpoint(&target),
            Arc::new(move |_, _, proxies, direct| {
                assert_eq!(direct, bypass);
                assert_eq!(proxies.is_empty(), bypass);
                true
            }),
        );
        bound.proxies = ProxyRouting {
            http: Some(proxy_url.parse().unwrap()),
            no_proxy: bypass.then(|| "127.0.0.1".into()),
            ..Default::default()
        };
        let transport = http::Http::new(bound, None, access).ok().unwrap();
        let client = wire::Client::new(
            wire::Channel::Http(Box::new(transport)),
            McpLimits::default(),
        );
        let request = client.message("tools/list", json!({}), json!({}));
        let result = client
            .rpc(
                request,
                Instant::now() + Duration::from_secs(2),
                &CancellationToken::new(),
            )
            .await;
        if bypass {
            assert!(matches!(
                result,
                Err(wire::Fault::AddressDenied { dispatched: false })
            ));
        } else {
            assert!(matches!(result, Err(wire::Fault::Disconnected)));
        }
        assert!(
            tokio::time::timeout(Duration::from_millis(10), target.accept())
                .await
                .is_err()
        );
    }
    serve.await.unwrap();
}

#[tokio::test]
async fn cancelling_before_http_response_headers_does_not_imply_no_dispatch() {
    let port = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let http = http::Http::new(
        binding(endpoint(&port), Arc::new(|_, _, _, _| true)),
        None,
        PrivateNetworkAccess::AllowLocal,
    )
    .ok()
    .unwrap();
    let client = wire::Client::new(wire::Channel::Http(Box::new(http)), McpLimits::default());
    let cancel = CancellationToken::new();
    let dispatched = async {
        let (mut socket, _) = port.accept().await.unwrap();
        let (_, wire) = request(&mut socket).await.unwrap();
        assert_eq!(wire["method"], "tools/call");
        cancel.cancel();
        // Hold the socket open until the caller abandons the response.
        let mut byte = [0];
        assert_eq!(socket.read(&mut byte).await.unwrap(), 0);
    };
    let request = client.message("tools/call", json!({"name":"native"}), json!({}));
    let (result, ()) = tokio::time::timeout(Duration::from_secs(2), async {
        tokio::join!(
            client.rpc(request, Instant::now() + Duration::from_secs(2), &cancel),
            dispatched
        )
    })
    .await
    .unwrap();
    assert!(matches!(result, Err(wire::Fault::Cancelled)));
}

struct TaskHost {
    endpoint: String,
    offers: Mutex<Vec<Vec<String>>>,
    cancel: CancellationToken,
    block_replace: bool,
}

impl SchemaCompiler for TaskHost {
    fn compile(&self, _: &str, schema: &Value) -> Option<SchemaValidator> {
        (schema == &json!({"type":"object","properties":{}}))
            .then(|| Arc::new(Value::is_object) as SchemaValidator)
    }
}

impl McpHost for TaskHost {
    fn resolve<'a>(
        &'a self,
        _: &'a RunIdentity,
        _: &'a str,
    ) -> BoxFuture<'a, Result<McpBinding, SafeFailure>> {
        Box::pin(async move {
            Ok(McpBinding {
                account: "account".into(),
                revision: "revision".into(),
                transport: McpTransport::Http(Box::new(binding(
                    self.endpoint.clone(),
                    Arc::new(|_, previous, _, _| previous.is_none()),
                ))),
            })
        })
    }
    fn allows(&self, _: &RunIdentity, _: &McpIdentity, _: McpUse<'_>) -> bool {
        true
    }
    fn schema_compiler(&self) -> Option<&dyn SchemaCompiler> {
        Some(self)
    }
    fn interactions(&self) -> Option<&dyn InteractionHost> {
        Some(self)
    }
    #[cfg(feature = "codeact")]
    fn tool_policy(&self, binding: &McpIdentity, _: &str) -> McpToolPolicy {
        let mut policy = McpToolPolicy::default();
        if binding.source == "inline" {
            policy.codeact = crate::tools::CodeActToolPolicy::Inline;
        }
        policy
    }
}

impl InteractionHost for TaskHost {
    fn allows_prompt(&self, _: &InteractionScope, _: &Elicitation) -> bool {
        true
    }
    fn replace<'a>(
        &'a self,
        _: &'a InteractionScope,
        prompts: &'a [Elicitation],
    ) -> BoxFuture<'a, Result<(), SafeFailure>> {
        Box::pin(async move {
            let keys: Vec<_> = prompts.iter().map(|p| p.key.clone()).collect();
            let block = self.block_replace && !keys.is_empty();
            self.offers.lock().unwrap().push(keys);
            if block {
                self.cancel.cancel();
                return std::future::pending().await;
            }
            Ok(())
        })
    }
    fn answers<'a>(
        &'a self,
        _: &'a InteractionScope,
        _: &'a [&'a str],
    ) -> BoxFuture<'a, Result<Vec<Answer>, SafeFailure>> {
        Box::pin(async move {
            let key = match self.offers.lock().unwrap().last().map(Vec::as_slice) {
                Some([a, b]) if a == "a" && b == "b" => Some("a"),
                Some([c]) if c == "c" => Some("c"),
                Some([key]) if key == "update" => Some("update"),
                _ => None,
            };
            if let Some(key) = key {
                Ok(vec![Answer {
                    key: key.into(),
                    response: AnswerKind::Accept(Some(json!({}))),
                }])
            } else {
                std::future::pending().await
            }
        })
    }
    fn answer_is_current(&self, _: &InteractionScope, _: &Answer) -> bool {
        true
    }
}

struct Journal {
    association: TaskAssociation,
    // Serialize at every write so replacement cannot use the originating owner's memory.
    record: Mutex<Option<Value>>,
    terminal: Mutex<Option<bool>>,
    fail_cancel_save: AtomicBool,
    cancel_intents: AtomicUsize,
}

impl McpSupervision for Journal {
    fn save<'a>(
        &'a self,
        association: &'a TaskAssociation,
        lease: &'a ExecutionLease,
        task: &'a TaskRecord,
    ) -> BoxFuture<'a, Result<(), SafeFailure>> {
        Box::pin(async move {
            assert!(association == &self.association && lease.is_current());
            let next = serde_json::to_value(task).unwrap();
            let mut record = self.record.lock().unwrap();
            if next["cancellation"] == "sent"
                && record
                    .as_ref()
                    .is_none_or(|old| old["cancellation"].is_null())
            {
                if self.fail_cancel_save.swap(false, Ordering::SeqCst) {
                    return Err(unavailable());
                }
                self.cancel_intents.fetch_add(1, Ordering::SeqCst);
            }
            *record = Some(next);
            Ok(())
        })
    }
    fn load<'a>(
        &'a self,
        association: &'a TaskAssociation,
        lease: &'a ExecutionLease,
    ) -> BoxFuture<'a, Result<Option<TaskRecord>, SafeFailure>> {
        Box::pin(async move {
            assert!(association == &self.association && lease.is_current());
            Ok(self
                .record
                .lock()
                .unwrap()
                .clone()
                .map(|value| serde_json::from_value(value).unwrap()))
        })
    }
    fn settle<'a>(
        &'a self,
        association: &'a TaskAssociation,
        lease: &'a ExecutionLease,
        result: &'a TaskSettlement,
    ) -> BoxFuture<'a, Result<(), SafeFailure>> {
        Box::pin(async move {
            assert!(association == &self.association && lease.is_current());
            self.terminal.lock().unwrap().replace(matches!(
                result,
                TaskSettlement::Completed { is_error: true, .. }
            ));
            Ok(())
        })
    }
}

fn snapshot(start: OffsetDateTime, sequence: i64, status: &str) -> Value {
    json!({"taskId":"exact-task-id","status":status,"createdAt":start.format(&Rfc3339).unwrap(),
        "lastUpdatedAt": (start + time::Duration::milliseconds(sequence)).format(&Rfc3339).unwrap(),
        "ttlMs":null,"pollIntervalMs":80})
}

fn prompt() -> Value {
    json!({"method":"elicitation/create","params":{"mode":"form","message":"Reply","requestedSchema":{"type":"object","properties":{}}}})
}

#[expect(
    clippy::too_many_lines,
    reason = "script one task across the initial owner, subscription and polling fallback"
)]
async fn task_server(listener: TcpListener, cancel: CancellationToken) -> Vec<String> {
    let start = OffsetDateTime::now_utc();
    let mut wire = Vec::new();
    let mut stage = 0;
    let mut duplicated = false;
    let mut working_after_cancel = false;
    loop {
        let (mut socket, _) = listener.accept().await.unwrap();
        let Some((headers, req)) = request(&mut socket).await else {
            continue;
        };
        let id = &req["id"];
        let params = &req["params"];
        let method = req["method"].as_str().unwrap();
        wire.push(method.into());
        if method.starts_with("tasks/") {
            assert_eq!(params["taskId"], "exact-task-id");
            assert_eq!(headers["mcp-name"], "exact-task-id");
        }
        let mut result = match method {
            "server/discover" => {
                json!({"supportedVersions":[PROTOCOL_VERSION],"capabilities":{"tools":{},"extensions":{"io.modelcontextprotocol/tasks":{}}},"ttlMs":0,"cacheScope":"private"})
            }
            "tools/list" => {
                json!({"tools":[{"name":"native","inputSchema":{"type":"object","properties":{}}}],"ttlMs":0,"cacheScope":"private"})
            }
            "tools/call" => {
                assert_eq!(headers["mcp-name"], "native");
                assert!(
                    params["_meta"]["io.modelcontextprotocol/clientCapabilities"]["extensions"]
                        [wire::TASKS]
                        .is_object()
                );
                let mut task = snapshot(start, 0, "working");
                task["resultType"] = json!("task");
                task
            }
            "subscriptions/listen" => {
                assert_eq!(params["notifications"]["taskIds"], json!(["exact-task-id"]));
                let ack = json!({"jsonrpc":"2.0","method":"notifications/subscriptions/acknowledged","params":{"_meta":{"io.modelcontextprotocol/subscriptionId":id},"notifications":{"taskIds":["exact-task-id"]}}});
                let mut task = snapshot(start, 1, "input_required");
                task["inputRequests"] = json!({"a":prompt(),"b":prompt()});
                task["_meta"] = json!({"io.modelcontextprotocol/subscriptionId":id});
                let event = json!({"jsonrpc":"2.0","method":"notifications/tasks","params":task});
                reply(
                    &mut socket,
                    "text/event-stream",
                    &format!("data: {ack}\r\n\r\ndata: {event}\r\n\r\n"),
                )
                .await;
                continue;
            }
            "tasks/update" if stage == 0 => {
                assert_eq!(
                    params["inputResponses"],
                    json!({"a":{"action":"accept","content":{}}})
                );
                stage = 1;
                // Drop the acknowledgement. The replacement snapshot repeats both keys once.
                continue;
            }
            "tasks/update" if stage == 1 => {
                assert_eq!(
                    params["inputResponses"],
                    json!({"c":{"action":"accept","content":{}}})
                );
                stage = 2;
                cancel.cancel();
                json!({})
            }
            "tasks/cancel" if stage == 2 => {
                stage = 3;
                json!({})
            }
            "tasks/get" if stage == 0 || stage == 1 && !duplicated => {
                duplicated |= stage == 1;
                let mut task = snapshot(start, 1, "input_required");
                task["inputRequests"] = json!({"a":prompt(),"b":prompt()});
                task
            }
            "tasks/get" if stage == 1 || stage == 2 => {
                let mut task = snapshot(start, 2, "input_required");
                task["inputRequests"] = json!({"c":prompt()});
                task
            }
            "tasks/get" if !working_after_cancel => {
                working_after_cancel = true;
                snapshot(start, 3, "working")
            }
            "tasks/get" => {
                let mut task = snapshot(start, 4, "completed");
                task["result"] = json!({"isError":true,"content":[{"type":"text","text":"fixture business error".repeat(3500)}]});
                task
            }
            _ => panic!("unexpected request {method} at {stage}"),
        };
        if result.get("resultType").is_none() {
            result["resultType"] = json!("complete");
        }
        reply(
            &mut socket,
            "application/json",
            &json!({"jsonrpc":"2.0","id":id,"result":result}).to_string(),
        )
        .await;
        if result["status"] == "completed" {
            assert!(duplicated && working_after_cancel);
            return wire;
        }
    }
}

#[cfg(feature = "codeact")]
#[tokio::test]
async fn mcp_codeact_requires_explicit_inline_policy_and_no_release() {
    use crate::tools::CodeActToolPolicy::{Excluded, Inline};

    let port = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let host = Arc::new(TaskHost {
        endpoint: endpoint(&port),
        offers: Mutex::new(vec![]),
        cancel: CancellationToken::new(),
        block_replace: false,
    });
    let remote = tokio::spawn(task_server(port, host.cancel.clone()));
    let run = RunIdentity {
        history: HistoryScope {
            thread_id: ThreadId::new("thread"),
            lineage_id: LineageId::new("lineage"),
        },
        run_id: RunId::new("run"),
        principal: "principal".into(),
    };
    let cancel = CancellationToken::new();
    for (source, release, policy, eligible) in [
        ("default", None, Excluded, false),
        ("inline", None, Inline, true),
        ("inline", Some(Duration::from_secs(1)), Inline, false),
    ] {
        let server = Arc::new(
            Server::connect(
                host.clone(),
                run.clone(),
                source,
                McpLimits::default(),
                None,
                PrivateNetworkAccess::AllowLocal,
                None,
                &cancel,
                super::ClientUse::Model,
            )
            .await
            .unwrap(),
        );
        let tools = catalog::BoundedPrefixToolset {
            prefix: &catalog::ToolPrefix::new("fixture").unwrap(),
            respect: true,
            release,
            grants: &BTreeSet::new(),
            objects: false,
        }
        .discover(&server, &mut BTreeMap::new(), None, &cancel)
        .await
        .unwrap();
        let [tool] = tools.0.as_slice() else {
            panic!("expected one tool")
        };
        assert_eq!(tool.declaration.codeact, policy);
        assert_eq!(tool.codeact_eligible(), eligible);
    }
    remote.abort();
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "exercise the original admission and replacement lease in one run"
)]
async fn original_task_recovers_after_owner_loss_without_replaying_call_or_uncertain_answer() {
    let port = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let host = Arc::new(TaskHost {
        endpoint: endpoint(&port),
        offers: Mutex::new(vec![]),
        cancel: CancellationToken::new(),
        block_replace: false,
    });
    let remote = tokio::spawn(task_server(port, host.cancel.clone()));
    let run = RunIdentity {
        history: HistoryScope {
            thread_id: ThreadId::new("thread"),
            lineage_id: LineageId::new("lineage"),
        },
        run_id: RunId::new("run"),
        principal: "principal".into(),
    };
    let limits = McpLimits {
        request_timeout: Duration::from_secs(2),
        supervision_timeout: Duration::from_secs(4),
        ..Default::default()
    };
    let server = Arc::new(
        Server::connect(
            host.clone(),
            run.clone(),
            "fixture",
            limits.clone(),
            None,
            PrivateNetworkAccess::AllowLocal,
            None,
            &CancellationToken::new(),
            super::ClientUse::Model,
        )
        .await
        .unwrap(),
    );
    let tools = catalog::BoundedPrefixToolset {
        prefix: &catalog::ToolPrefix::new("fixture").unwrap(),
        respect: false,
        release: None,
        grants: &BTreeSet::new(),
        objects: false,
    }
    .discover(
        &server,
        &mut BTreeMap::new(),
        None,
        &CancellationToken::new(),
    )
    .await
    .unwrap();
    let registration = tools.0[0].mcp().unwrap();
    let call = CallKey {
        response_id: ResponseId::new("response"),
        ordinal: 0,
    };
    let execution = ExecutionId::new("execution");
    let operation = OperationId::new("operation");
    let owner = EffectOwner::Tool {
        occurrence: TargetOccurrence {
            call: call.clone(),
            path: vec![],
        },
        execution: Some(execution.clone()),
    };
    let key = AdmissionKey {
        scope: run.history.clone(),
        owner: owner.admission_owner(),
    };
    let admission = AdmissionRequest {
        key: key.clone(),
        origin: run.clone(),
        policy: OrderingPolicy::Barrier,
        effect: Arc::new(EffectFrontier {
            owner,
            target: registration.scope("fixture-native".into()),
            method: "native".into(),
            operands: Arc::new(json!({})),
            proposal: Arc::new(Value::Null),
            decision: Arc::new(Value::Null),
            operation: operation.clone(),
        }),
    };
    let association = TaskAssociation {
        admission: key,
        execution: Some(execution.clone()),
        operation,
    };
    let journal = Arc::new(Journal {
        association: association.clone(),
        record: Mutex::new(None),
        terminal: Mutex::new(None),
        fail_cancel_save: AtomicBool::new(false),
        cancel_intents: AtomicUsize::new(0),
    });
    let live = Arc::new(AtomicBool::new(true));
    let (release, mut durable) = watch::channel(false);
    {
        let old = Arc::new(ExecutionLease::new(
            execution.clone(),
            CancellationToken::new(),
            None,
            {
                let live = live.clone();
                move || live.load(Ordering::SeqCst)
            },
        ));
        let scope = CallScope {
            association,
            lease: old,
            journal: Some(journal.clone()),
            release: Some(release),
        };
        tokio::select! {
            result = registration.invoke(scope, call, json!({}), &|| true, &|_| true) => panic!("original owner settled before handoff: {:?}", result.disposition),
            result = durable.changed() => result.unwrap(),
        }
        assert!(*durable.borrow());
        live.store(false, Ordering::SeqCst);
    }
    let before = journal.record.lock().unwrap().clone().unwrap();
    assert_eq!(before["task_id"], "exact-task-id");
    assert!(before["cancellation"].is_null());
    let lease = Arc::new(ExecutionLease::new(
        execution,
        host.cancel.clone(),
        None,
        || true,
    ));
    let result = await_original_task(
        host.clone(),
        journal.as_ref(),
        &admission,
        lease,
        run,
        &RunLimits {
            private_network_access: Some(PrivateNetworkAccess::AllowLocal),
            ..RunLimits::default()
        },
        limits,
    )
    .await
    .unwrap();
    assert_eq!(
        result.disposition,
        EffectDisposition::Terminal {
            outcome: TerminalEffectOutcome::Failed
        }
    );
    assert!(
        matches!(result.reply.as_deref(), Some(owlagent_core::CallReply::Return(reply)) if matches!(&reply.content[..], [owlagent_core::Content::Text(text)] if text.len() > 64 * 1024))
    );
    assert_eq!(*journal.terminal.lock().unwrap(), Some(true));
    let stored = journal.record.lock().unwrap().clone().unwrap();
    assert_eq!(stored["cancellation"], "acknowledged");
    assert_eq!(stored["inputs"]["a"]["delivery"], "uncertain");
    assert_eq!(stored["inputs"]["b"]["outstanding"], false);
    assert_eq!(stored["inputs"]["c"]["delivery"], "acknowledged");
    assert_eq!(
        *host.offers.lock().unwrap(),
        [["a", "b"].to_vec(), vec!["b"], vec!["c"], vec![], vec![]]
    );
    let wire = remote.await.unwrap();
    assert_eq!(wire.iter().filter(|m| *m == "tools/call").count(), 1);
    assert_eq!(wire.iter().filter(|m| *m == "tasks/update").count(), 2);
    assert_eq!(wire.iter().filter(|m| *m == "tasks/cancel").count(), 1);
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum HoldAt {
    Subscribe,
    Replace,
    Update,
}

async fn cancellation_server(
    listener: TcpListener,
    host: Arc<TaskHost>,
    start: OffsetDateTime,
    hold: HoldAt,
) -> (usize, usize, usize) {
    let mut pending_sockets = Vec::new();
    let mut cancellations = 0;
    let mut polls_after_cancel = 0;
    let mut updates = 0;
    loop {
        let (mut socket, _) = listener.accept().await.unwrap();
        let (_, message) = request(&mut socket).await.unwrap();
        let result = match message["method"].as_str().unwrap() {
            "server/discover" => {
                json!({"resultType":"complete","supportedVersions":[PROTOCOL_VERSION],
                "capabilities":{"tools":{},"extensions":{"io.modelcontextprotocol/tasks":{}}},"ttlMs":0,"cacheScope":"private"})
            }
            "subscriptions/listen" => {
                // Hold the headers indefinitely. The client must poll and cancel on other requests.
                pending_sockets.push(socket);
                if hold == HoldAt::Subscribe {
                    host.cancel.cancel();
                }
                continue;
            }
            "tasks/update" => {
                assert_eq!(hold, HoldAt::Update);
                assert_eq!(message["params"]["taskId"], "exact-task-id");
                assert_eq!(
                    message["params"]["inputResponses"],
                    json!({"update":{"action":"accept","content":{}}})
                );
                updates += 1;
                // The update has reached the server, but there is no ACK before terminal evidence.
                pending_sockets.push(socket);
                host.cancel.cancel();
                continue;
            }
            "tasks/cancel" => {
                assert_eq!(message["params"]["taskId"], "exact-task-id");
                cancellations += 1;
                json!({"resultType":"complete"})
            }
            "tasks/get" => {
                assert_eq!(message["params"]["taskId"], "exact-task-id");
                let mut task = if cancellations == 0 {
                    match hold {
                        HoldAt::Subscribe => snapshot(start, 0, "working"),
                        HoldAt::Replace | HoldAt::Update => {
                            let mut task = snapshot(start, 1, "input_required");
                            let key = if hold == HoldAt::Replace {
                                "blocked"
                            } else {
                                "update"
                            };
                            task["inputRequests"] = json!({(key):prompt()});
                            task
                        }
                    }
                } else {
                    polls_after_cancel += 1;
                    if polls_after_cancel == 1 {
                        snapshot(start, 2, "working")
                    } else {
                        if hold == HoldAt::Subscribe {
                            // Verify the recovered empty snapshot cleared the old sidecar before
                            // any terminal snapshot or terminal cleanup arrived.
                            assert_eq!(
                                *host.offers.lock().unwrap(),
                                [vec!["stale".to_owned()], vec![]]
                            );
                        } else if hold == HoldAt::Update {
                            assert_eq!(
                                *host.offers.lock().unwrap(),
                                [vec!["stale".to_owned()], vec!["update".to_owned()], vec![]]
                            );
                        }
                        let mut task = snapshot(start, 3, "completed");
                        task["result"] = if polls_after_cancel == 2 {
                            json!({"isError":false}) // Malformed: no content, must not settle.
                        } else {
                            json!({"isError":true,"content":[{"type":"text","text":"terminal"}]})
                        };
                        task
                    }
                };
                // The first poll shortens the usable TTL and interval. With no subscription
                // frames, a schedule based on the recovered timing would miss the terminal.
                task["ttlMs"] = json!(2000);
                task["resultType"] = json!("complete");
                task
            }
            method => panic!("unexpected recovery request {method}"),
        };
        reply(
            &mut socket,
            "application/json",
            &json!({"jsonrpc":"2.0","id":message["id"],"result":result}).to_string(),
        )
        .await;
        if polls_after_cancel == 3 {
            return (cancellations, polls_after_cancel, updates);
        }
    }
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "exercise the same recovered admission and journal at each suspension point"
)]
async fn recovered_task_obeys_address_policy_and_can_cancel_despite_slow_sidecars() {
    use PrivateNetworkAccess::{AllowLocal, Deny};
    for (hold, access) in [
        (HoldAt::Subscribe, Deny),
        (HoldAt::Subscribe, AllowLocal),
        (HoldAt::Replace, AllowLocal),
        (HoldAt::Update, AllowLocal),
    ] {
        let port = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let host = Arc::new(TaskHost {
            endpoint: endpoint(&port),
            offers: Mutex::new(vec![vec!["stale".into()]]),
            cancel: CancellationToken::new(),
            block_replace: hold == HoldAt::Replace,
        });
        let start = OffsetDateTime::now_utc();
        let (remote, refused) = if access == Deny {
            (None, Some(port))
        } else {
            (
                Some(tokio::spawn(cancellation_server(
                    port,
                    host.clone(),
                    start,
                    hold,
                ))),
                None,
            )
        };
        let execution = ExecutionId::new("execution");
        let run = RunIdentity {
            history: HistoryScope {
                thread_id: ThreadId::new("thread"),
                lineage_id: LineageId::new("lineage"),
            },
            run_id: RunId::new("replacement"),
            principal: "principal".into(),
        };
        let owner = EffectOwner::Tool {
            occurrence: TargetOccurrence {
                call: CallKey {
                    response_id: ResponseId::new("response"),
                    ordinal: 0,
                },
                path: vec![],
            },
            execution: Some(execution.clone()),
        };
        let key = AdmissionKey {
            scope: run.history.clone(),
            owner: owner.admission_owner(),
        };
        let operation = OperationId::new("operation");
        let binding = fingerprint(&json!(["revision", ["http", host.endpoint]]));
        let admission = AdmissionRequest {
            key: key.clone(),
            origin: run.clone(),
            policy: OrderingPolicy::Barrier,
            effect: Arc::new(EffectFrontier {
                owner,
                method: "native".into(),
                operation: operation.clone(),
                target: crate::tools::EffectTarget {
                    surface: "fixture-native".into(),
                    provider: Some("mcp".into()),
                    device: Some(fingerprint(&json!(["fixture", "account"]))),
                    generation: Some(binding.clone()),
                    session: Some("schema".into()),
                },
                operands: Arc::new(json!({})),
                proposal: Arc::new(Value::Null),
                decision: Arc::new(Value::Null),
            }),
        };
        let journal = Journal {
            association: TaskAssociation {
                admission: key,
                execution: Some(execution.clone()),
                operation,
            },
            record: Mutex::new(Some(json!({
                "binding":{"source":"fixture","account":"account","binding":binding},
                "tool":"native","schema":"schema","task_id":"exact-task-id",
                "deadline":start + time::Duration::seconds(10),
                "created_at":start,"last_updated_at":start,
                "ttl_ms":null,"poll_interval_ms":3_600_000,"status":"working","cancellation":null,"inputs":{}
            }))),
            terminal: Mutex::new(None),
            fail_cancel_save: AtomicBool::new(true),
            cancel_intents: AtomicUsize::new(0),
        };
        let lease = Arc::new(ExecutionLease::new(
            execution,
            host.cancel.clone(),
            None,
            || true,
        ));
        let result = await_original_task(
            host,
            &journal,
            &admission,
            lease,
            run,
            &RunLimits {
                private_network_access: Some(access),
                ..RunLimits::default()
            },
            McpLimits::default(),
        )
        .await
        .unwrap();
        if let Some(port) = refused {
            assert_eq!(result.disposition, EffectDisposition::UnknownEffect);
            let Some(owlagent_core::CallReply::Return(reply)) = result.reply.as_deref() else {
                panic!("address refusal must retain safe evidence for the original task");
            };
            assert!(
                matches!(&reply.disposition, owlagent_core::CallDisposition::Failed(error) if error.code == "address_denied")
            );
            assert_eq!(journal.cancel_intents.load(Ordering::SeqCst), 0);
            assert!(
                tokio::time::timeout(Duration::from_millis(10), port.accept())
                    .await
                    .is_err()
            );
            continue;
        }
        assert_eq!(
            result.disposition,
            EffectDisposition::Terminal {
                outcome: TerminalEffectOutcome::Failed
            },
            "hold at {hold:?}"
        );
        assert_eq!(journal.cancel_intents.load(Ordering::SeqCst), 1);
        assert_eq!(*journal.terminal.lock().unwrap(), Some(true));
        assert_eq!(
            remote.unwrap().await.unwrap(),
            (1, 3, usize::from(hold == HoldAt::Update))
        );
    }
}
