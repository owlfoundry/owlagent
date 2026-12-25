use std::{
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};

use owlagent::{
    core::{CallDisposition, Content, SafeFailure},
    harness::{
        Agent, HarnessBuilder,
        capability::{
            Capability,
            codeact::{
                CodeActCapability, CodeActFault, CodeActLimits, CodeActRequest, CodeActRunner,
                CodeActRuntime, CodeActSession,
            },
        },
        composition::ModelCostPolicy,
        mcp::{
            ContextualMcp, HttpBinding, McpBinding, McpHost, McpIdentity, McpRunInput,
            McpTransport, McpUse, PROTOCOL_VERSION, ProxyRouting,
        },
        run::{RunDisposition, RunIdentity, RunOverrides},
        schema::{SchemaCompiler, SchemaValidator},
        tools::{CodeActToolPolicy, Tool, ToolDeclaration},
    },
    model::{ModelFuture, testing::ScriptedModel},
};
use serde_json::{Value, json};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
};

use super::{execution_host, input, replies, text_turn, tool_turn};

fn empty_object() -> Value {
    json!({"type":"object","properties":{},"additionalProperties":false})
}

struct LoopbackHost(SocketAddr);

impl SchemaCompiler for LoopbackHost {
    fn compile(&self, _: &str, schema: &Value) -> Option<SchemaValidator> {
        (*schema == empty_object()).then(|| {
            Arc::new(|value: &Value| value.as_object().is_some_and(serde_json::Map::is_empty))
                as SchemaValidator
        })
    }
}

impl McpHost for LoopbackHost {
    fn resolve<'a>(
        &'a self,
        _: &'a RunIdentity,
        source: &'a str,
    ) -> ModelFuture<'a, Result<McpBinding, SafeFailure>> {
        Box::pin(async move {
            assert_eq!(source, "loopback");
            let endpoint = format!("http://{}/mcp", self.0);
            let allowed = endpoint.clone();
            Ok(McpBinding {
                account: "fixture".into(),
                revision: "loopback-v1".into(),
                transport: McpTransport::Http(Box::new(HttpBinding {
                    endpoint,
                    #[expect(
                        clippy::default_trait_access,
                        reason = "construct the empty map without linking an HTTP client in the fixture"
                    )]
                    headers: Default::default(),
                    proxies: ProxyRouting::default(),
                    allow_hop: Arc::new(move |url, previous, proxies, direct| {
                        url.as_str() == allowed
                            && previous.is_none()
                            && proxies.is_empty()
                            && direct
                    }),
                })),
            })
        })
    }

    fn allows(&self, _: &RunIdentity, binding: &McpIdentity, use_: McpUse<'_>) -> bool {
        binding.source == "loopback"
            && binding.account == "fixture"
            && matches!(
                use_,
                McpUse::Connect | McpUse::Discover | McpUse::Call("ping")
            )
    }

    fn schema_compiler(&self) -> Option<&dyn SchemaCompiler> {
        Some(self)
    }
}

async fn rpc(socket: &mut TcpStream) -> Value {
    let mut wire = BufReader::new(socket);
    let mut line = String::new();
    wire.read_line(&mut line).await.unwrap();
    assert_eq!(line, "POST /mcp HTTP/1.1\r\n");
    let mut length = None;
    loop {
        line.clear();
        assert_ne!(wire.read_line(&mut line).await.unwrap(), 0);
        if line == "\r\n" {
            break;
        }
        let (key, value) = line.split_once(':').unwrap();
        if key.eq_ignore_ascii_case("content-length") {
            length = Some(value.trim().parse().unwrap());
        }
    }
    let mut content = vec![0; length.expect("JSON body length")];
    wire.read_exact(&mut content).await.unwrap();
    serde_json::from_slice(&content).unwrap()
}

async fn mcp_server(listener: TcpListener, calls: Arc<AtomicUsize>) {
    loop {
        let (mut socket, _) = listener.accept().await.unwrap();
        let request = rpc(&mut socket).await;
        let result = match request["method"].as_str().unwrap() {
            "server/discover" => {
                json!({"resultType":"complete","supportedVersions":[PROTOCOL_VERSION],"capabilities":{"tools":{}},"ttlMs":0,"cacheScope":"private"})
            }
            "tools/list" => {
                json!({"resultType":"complete","tools":[{"name":"ping","inputSchema":empty_object()}],"ttlMs":0,"cacheScope":"private"})
            }
            "tools/call" => {
                assert_eq!(request["params"]["name"], "ping");
                assert_eq!(request["params"]["arguments"], json!({}));
                calls.fetch_add(1, Ordering::Relaxed);
                json!({"resultType":"complete","content":[{"type":"text","text":"loopback pong"}]})
            }
            method => panic!("unexpected MCP method: {method}"),
        };
        let body = json!({"jsonrpc":"2.0","id":request["id"],"result":result}).to_string();
        let reply = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        socket.write_all(reply.as_bytes()).await.unwrap();
        socket.shutdown().await.unwrap();
    }
}

#[derive(Default)]
struct SingleCallback(Arc<AtomicUsize>);

impl CodeActRuntime for SingleCallback {
    fn supports(&self, _: CodeActLimits) -> bool {
        true
    }

    fn open(&self, _: CodeActLimits) -> Result<Arc<dyn CodeActSession>, CodeActFault> {
        Ok(Arc::new(Self(self.0.clone())))
    }
}

impl CodeActSession for SingleCallback {
    fn evaluate(
        &self,
        request: CodeActRequest,
    ) -> ModelFuture<'static, Result<Value, CodeActFault>> {
        self.0.fetch_add(1, Ordering::Relaxed);
        Box::pin(async move {
            assert_eq!(request.source, "one-approved-callback");
            let catalog = request
                .callbacks
                .catalog()
                .map_err(|_| CodeActFault::Script)?;
            assert_eq!(
                catalog["direct"]
                    .as_object()
                    .unwrap()
                    .keys()
                    .collect::<Vec<_>>(),
                ["local_echo"]
            );
            assert_eq!(catalog["controls"], json!([]));
            request
                .callbacks
                .call("local_echo".into(), json!({}))
                .await
                .map_err(|_| CodeActFault::Script)?;
            Ok(json!("callback complete"))
        })
    }

    fn close(&self) -> ModelFuture<'static, ()> {
        Box::pin(async {})
    }
}

#[tokio::test]
async fn full_host_dispatches_mcp_and_codeact_as_separate_tools() {
    let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
        .await
        .unwrap();
    let address = listener.local_addr().unwrap();
    let mcp_calls = Arc::new(AtomicUsize::new(0));
    let server = tokio::spawn(mcp_server(listener, mcp_calls.clone()));
    let mcp = Arc::new(ContextualMcp::new("loopback", "fixture").unwrap());
    let runtime = Arc::new(SingleCallback::default());
    let callback_calls = Arc::new(AtomicUsize::new(0));
    let mut declaration = ToolDeclaration::new("local_echo", empty_object());
    declaration.codeact = CodeActToolPolicy::Inline;
    let callback = Tool::standalone(
        declaration,
        Ok::<Value, SafeFailure>,
        None,
        {
            let calls = callback_calls.clone();
            move |arguments, _| {
                assert_eq!(arguments, json!({}));
                calls.fetch_add(1, Ordering::Relaxed);
                Box::pin(async { Ok(()) })
            }
        },
        |()| Ok(vec![Content::Text("local response".into())]),
    );
    let agent: Agent<(), String> = HarnessBuilder::new("connector-host")
        .cost_policy(ModelCostPolicy::Disabled)
        .tool(callback)
        .capability(mcp.clone())
        .capability(Arc::new(CodeActCapability::new([CodeActRunner::Inline])))
        .build()
        .unwrap();
    let model = Arc::new(ScriptedModel::from_steps([
        tool_turn("fixture_ping", &json!({})),
        tool_turn("run_code", &json!({"code":"one-approved-callback"})),
        text_turn("Both independent tools settled"),
    ]));
    let (host, _) = execution_host(model.clone());
    let bindings = host
        .checkpoint_bindings()
        .0
        .with_input(
            mcp.id().clone(),
            McpRunInput(Arc::new(LoopbackHost(address))),
        )
        .with_codeact_runtime(runtime.clone())
        .with_host_configuration(owlagent::harness::run::HostConfiguration {
            limits: owlagent::harness::run::RunLimits {
                private_network_access: Some(owlagent::core::PrivateNetworkAccess::AllowLocal),
                ..Default::default()
            },
            ..Default::default()
        });
    let result = agent
        .run((), input(), bindings, RunOverrides::default())
        .await
        .unwrap();
    server.abort();
    assert!(
        server.await.unwrap_err().is_cancelled(),
        "the loopback fixture must not panic"
    );
    assert_eq!(result.outcome.disposition(), &RunDisposition::Completed);
    assert_eq!(
        result.output.as_deref(),
        Some("Both independent tools settled")
    );
    assert_eq!(model.received().len(), 3);
    assert_eq!(mcp_calls.load(Ordering::Relaxed), 1);
    assert_eq!(runtime.0.load(Ordering::Relaxed), 1);
    assert_eq!(callback_calls.load(Ordering::Relaxed), 1);
    let received = model.received();
    let cut = host.checkpoints().head(&result.history.scope).unwrap();
    let replies = replies(&cut.state().history)
        .filter(|reply| {
            received[..2]
                .iter()
                .any(|(_, turn)| turn.response_id == reply.call.response_id)
        })
        .collect::<Vec<_>>();
    let [mcp_reply, code_reply] = replies.as_slice() else {
        panic!("expected exactly two root replies, got {replies:?}");
    };
    assert_eq!(mcp_reply.disposition, CallDisposition::Returned);
    assert_eq!(code_reply.disposition, CallDisposition::Returned);
    assert!(
        serde_json::to_string(&mcp_reply.content)
            .unwrap()
            .contains("loopback pong")
    );
    assert!(
        serde_json::to_string(&code_reply.content)
            .unwrap()
            .contains("callback complete")
    );
}
