use std::{
    collections::BTreeMap,
    fs,
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
};

use futures_util::StreamExt;
use owlagent_core::BoxFuture;
use owlagent_core::SafeFailure;
use owlagent_harness::{
    capability::Capability,
    mcp::{
        Answer, AnswerKind, Elicitation, InteractionHost, InteractionScope, McpBinding,
        McpCapability, McpHost, McpIdentity, McpRunInput, McpToolPolicy, McpTransport, McpUse,
        StdioBinding,
    },
    run::{ContextRetention, RequestContext, RunIdentity, SkillRef, SkillRevision, SkillSelection},
    schema::{SchemaCompiler, SchemaValidator},
};
use sha2::{Digest, Sha256};

use super::{
    PermissionMode, RunDisposition, Strictness, TestHost, Value, argument_turn, builder, input,
    json, model, text,
};

const URI: &str = "file:///skills/fixture/SKILL.md";
const SKILL: &str = "---\nname: fixture\ndescription: Fixture skill\n---\nRead only this fixture.";
const FIXTURE: &str = include_str!("mcp_stdio.py");

fn digest(value: impl AsRef<[u8]>) -> String {
    hex::encode(Sha256::digest(value))
}

fn frontmatter() -> Value {
    json!({"name":"fixture","description":"Fixture skill"})
}

struct Host {
    python: PathBuf,
    directory: PathBuf,
    tampered: bool,
    mode: &'static str,
    first_revoked: AtomicBool,
    offered: Mutex<Vec<Vec<String>>>,
    app_captures: Mutex<Vec<Value>>,
}

impl Host {
    fn selection(&self) -> SkillSelection {
        let binding = digest(json!(["revision", ["stdio", self.python]]).to_string());
        let source = digest(json!(["fixture", "account", binding]).to_string());
        let manifest =
            json!([{"uri": URI,"size": SKILL.len(),"digest": format!("sha256:{}", digest(SKILL))}]);
        let revision = digest(json!([URI, frontmatter(), manifest]).to_string());
        SkillSelection {
            reference: SkillRef {
                source: format!("mcp/{source}"),
                id: URI.into(),
                revision: SkillRevision::Revision(revision),
            },
            retention: ContextRetention::Required,
        }
    }
}

impl SchemaCompiler for Host {
    fn compile(&self, _: &str, schema: &Value) -> Option<SchemaValidator> {
        // A fixture compiler accepts exactly the known empty object schema.
        (schema == &json!({"type":"object","properties":{},"additionalProperties":false})).then(
            || {
                Arc::new(|value: &Value| value.as_object().is_some_and(serde_json::Map::is_empty))
                    as SchemaValidator
            },
        )
    }
}

impl McpHost for Host {
    fn supports_mcp_apps(&self) -> bool {
        matches!(self.mode, "apps" | "apps_invalid_media")
    }

    fn on_app_tool_result(&self, capture: owlagent_harness::mcp::McpAppToolCapture<'_>) {
        self.app_captures.lock().unwrap().push(json!({
            "name": capture.descriptor["name"], "uri": capture.resource_uri,
            "arguments": capture.arguments, "result": capture.result,
        }));
    }

    fn protocol(&self, _: &str) -> owlagent_harness::mcp::McpProtocol {
        use owlagent_harness::mcp::McpProtocol;
        if self.mode.starts_with("legacy") {
            McpProtocol::LegacyInitialize {
                version: "2025-11-25".into(),
            }
        } else {
            McpProtocol::Current
        }
    }

    fn resolve<'a>(
        &'a self,
        _: &'a RunIdentity,
        _: &'a str,
    ) -> BoxFuture<'a, Result<McpBinding, SafeFailure>> {
        Box::pin(async move {
            Ok(McpBinding {
                account: "account".into(),
                revision: "revision".into(),
                transport: McpTransport::Stdio(StdioBinding {
                    executable: self.python.clone(),
                    arguments: vec![
                        "-u".into(),
                        "-c".into(),
                        FIXTURE.into(),
                        URI.into(),
                        SKILL.into(),
                        u8::from(self.tampered).to_string(),
                        self.mode.into(),
                    ],
                    environment: BTreeMap::new(),
                    working_directory: Some(self.directory.clone()),
                }),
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

    fn parse_skill(&self, raw: &str) -> Option<(Value, String)> {
        (raw == SKILL).then(|| (frontmatter(), "Read only this fixture.".into()))
    }

    fn tool_policy(&self, _: &McpIdentity, _: &str) -> McpToolPolicy {
        McpToolPolicy {
            permission: PermissionMode::Allow,
            ..Default::default()
        }
    }
}

impl InteractionHost for Host {
    fn allows_prompt(&self, scope: &InteractionScope, prompt: &Elicitation) -> bool {
        scope.round == Some(0)
            && scope.task.is_none()
            && matches!(prompt.key.as_str(), "confirm" | "second")
    }

    fn replace<'a>(
        &'a self,
        _: &'a InteractionScope,
        prompts: &'a [Elicitation],
    ) -> BoxFuture<'a, Result<(), SafeFailure>> {
        Box::pin(async move {
            self.offered
                .lock()
                .unwrap()
                .push(prompts.iter().map(|prompt| prompt.key.clone()).collect());
            Ok(())
        })
    }

    fn answers<'a>(
        &'a self,
        _: &'a InteractionScope,
        keys: &'a [&'a str],
    ) -> BoxFuture<'a, Result<Vec<Answer>, SafeFailure>> {
        Box::pin(async move {
            let key = match keys {
                ["confirm", "second"] => "confirm",
                ["second"] => {
                    if self.mode == "revoke" {
                        self.first_revoked.store(true, Ordering::SeqCst);
                    }
                    "second"
                }
                _ => panic!("unexpected pending keys: {keys:?}"),
            };
            Ok(vec![Answer {
                key: key.into(),
                response: AnswerKind::Accept(Some(json!({}))),
            }])
        })
    }

    fn answer_is_current(&self, _: &InteractionScope, answer: &Answer) -> bool {
        self.offered
            .lock()
            .unwrap()
            .last()
            .is_some_and(|keys| keys.contains(&answer.key))
            && !(answer.key == "confirm" && self.first_revoked.load(Ordering::SeqCst))
    }
}

fn fixture_python() -> PathBuf {
    std::env::split_paths(&std::env::var_os("PATH").expect("PATH"))
        .filter(|path| path.is_absolute())
        .map(|path| path.join("python3"))
        .find(|path| path.is_file())
        .expect("python3 is required for the stdio fixture")
}

fn subprocess_host(
    python: PathBuf,
    directory: &std::path::Path,
    tampered: bool,
    mode: &'static str,
) -> Arc<Host> {
    Arc::new(Host {
        python,
        directory: directory.into(),
        tampered,
        mode,
        first_revoked: AtomicBool::new(false),
        offered: Mutex::new(Vec::new()),
        app_captures: Mutex::new(Vec::new()),
    })
}

#[tokio::test]
async fn app_client_and_capture_preserve_host_only_payloads() {
    use owlagent_core::PrivateNetworkAccess;
    use owlagent_harness::mcp::{McpAppClient, McpLimits};
    use owlagent_model::CancellationToken;

    let directory = tempfile::tempdir().unwrap();
    let server = subprocess_host(fixture_python(), directory.path(), false, "apps");
    let scripted = model([argument_turn("local_native_tool", &json!({})), text("done")]);
    let host = TestHost::new(scripted.clone())
        .with_execution(Arc::new(super::TestExecution::default()), false);
    let cap = Arc::new(McpCapability::new("fixture", "local").unwrap());
    let agent = builder().capability_arc(cap.clone()).build().unwrap();
    let bindings = host.bindings().0;
    let identity = bindings.identity().clone();
    let result = agent
        .run(input())
        .host(bindings.with_erased_capability_input(cap.id().clone(), McpRunInput(server.clone())))
        .await
        .unwrap();
    assert_eq!(result.outcome.disposition(), &RunDisposition::Completed);
    let history = serde_json::to_string(scripted.received()[1].0.history()).unwrap();
    assert!(history.contains("public-app-result") && !history.contains("private-app-result"));
    {
        let capture = server.app_captures.lock().unwrap();
        assert_eq!(capture.len(), 1);
        assert_eq!(capture[0]["name"], "native_tool");
        assert_eq!(capture[0]["uri"], "ui://fixture/view.html");
        assert_eq!(capture[0]["arguments"], json!({}));
        assert_eq!(
            capture[0]["result"]["content"][1]["text"],
            "private-app-result"
        );
    }
    let cancel = CancellationToken::new();
    let apps = McpAppClient::connect(
        server,
        identity,
        "fixture",
        McpLimits::default(),
        None,
        PrivateNetworkAccess::Deny,
        &cancel,
    )
    .await
    .unwrap();
    let tools = apps.list_tools(&cancel).await.unwrap();
    assert_eq!(
        tools
            .iter()
            .map(|tool| tool["name"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["native_tool", "hidden"]
    );
    assert!(
        apps.call_tool("hidden", json!({"invalid":true}), &cancel)
            .await
            .is_err()
    );
    let result = apps.call_tool("hidden", json!({}), &cancel).await.unwrap();
    assert_eq!(result["content"][1]["text"], "private-app-result");
    assert_eq!(apps.list_resources(&cancel).await.unwrap().len(), 1);
    assert_eq!(
        apps.list_resource_templates(&cancel).await.unwrap().len(),
        1
    );
    assert_eq!(
        apps.read_resource("ui://fixture/view.html", &cancel)
            .await
            .unwrap()["contents"][0]["text"],
        "<p>Fixture</p>"
    );
    apps.close().await.unwrap();
    let trace = fs::read_to_string(directory.path().join("wire.ndjson")).unwrap();
    let discover = trace
        .lines()
        .rev()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .find(|entry| entry["method"] == "server/discover")
        .unwrap();
    let capabilities = &discover["params"]["_meta"]["io.modelcontextprotocol/clientCapabilities"];
    assert!(capabilities.get("elicitation").is_none());
}

#[tokio::test]
async fn malformed_app_media_is_neither_projected_nor_captured() {
    let directory = tempfile::tempdir().unwrap();
    let server = subprocess_host(
        fixture_python(),
        directory.path(),
        false,
        "apps_invalid_media",
    );
    let scripted = model([argument_turn("local_native_tool", &json!({})), text("done")]);
    let host = TestHost::new(scripted.clone())
        .with_execution(Arc::new(super::TestExecution::default()), false);
    let cap = Arc::new(McpCapability::new("fixture", "local").unwrap());
    let agent = builder().capability_arc(cap.clone()).build().unwrap();
    let result = agent
        .run(input())
        .host(
            host.bindings()
                .0
                .with_erased_capability_input(cap.id().clone(), McpRunInput(server.clone())),
        )
        .await
        .unwrap();
    assert_eq!(result.outcome.disposition(), &RunDisposition::Completed);
    assert!(server.app_captures.lock().unwrap().is_empty());
    let history = serde_json::to_string(scripted.received()[1].0.history()).unwrap();
    assert!(history.contains("mcp_result_unavailable"));
    assert!(!history.contains("invalid-base64!"));
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "exercise the combined subprocess boundary under the distinct fixture outcomes"
)]
async fn stdio_preserves_native_call_and_mrtr_and_loads_only_selected_intact_skills() {
    let executable = fixture_python();
    let capability = Arc::new(McpCapability::new("fixture", "local").unwrap());
    let agent = builder()
        .capability_arc(capability.clone())
        .build()
        .unwrap();

    for (selected, tampered, mode) in [
        (true, false, "normal"),
        (true, true, "normal"),
        (false, false, "revoke"),
        (false, false, "malformed"),
    ] {
        let directory = tempfile::tempdir().unwrap();
        let server = subprocess_host(executable.clone(), directory.path(), tampered, mode);
        let model = model([argument_turn("local_native_tool", &json!({})), text("done")]);
        let host = TestHost::new(model.clone())
            .with_execution(Arc::new(super::TestExecution::default()), false);
        let bindings = host
            .bindings()
            .0
            .with_erased_capability_input(capability.id().clone(), McpRunInput(server.clone()))
            .with_request_context(RequestContext {
                selected_skills: selected.then(|| vec![server.selection()]),
                ..Default::default()
            });
        let result = Box::pin(agent.run(input()).host(bindings)).await.unwrap();
        let wire: Vec<Value> = fs::read_to_string(directory.path().join("wire.ndjson"))
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert_eq!(wire[0]["method"], "server/discover");
        assert!(wire.iter().all(
            |request| request["params"]["_meta"]["io.modelcontextprotocol/protocolVersion"]
                == "2026-07-28"
        ));
        let methods: Vec<_> = wire
            .iter()
            .filter_map(|request| request["method"].as_str())
            .collect();
        assert_eq!(methods.contains(&"skills/get"), selected);
        assert_eq!(methods.contains(&"resources/read"), selected);
        assert!(
            methods.contains(&"skills/list"),
            "{methods:?}: {:?}",
            result.outcome.disposition()
        );
        assert!(directory.path().join("descendant-stopped").is_file());
        if tampered {
            assert_ne!(result.outcome.disposition(), &RunDisposition::Completed);
            assert!(model.received().is_empty());
            assert!(!methods.contains(&"tools/call"));
            continue;
        }
        let calls: Vec<_> = wire
            .iter()
            .filter(|frame| frame["method"] == "tools/call")
            .collect();
        if mode != "normal" {
            assert_eq!(calls.len(), 1, "no continuation is valid in {mode}");
            assert!(
                matches!(result.outcome.disposition(), RunDisposition::Failed(error)
                if error.code == "tool_effect_unresolved")
            );
            assert!(matches!(
                result.execution_obligations.as_slice(),
                [owlagent_harness::tools::ExecutionObligation::UnownedUnknown(_)]
            ));
            if mode == "revoke" {
                assert!(server.first_revoked.load(Ordering::SeqCst));
                assert_eq!(
                    *server.offered.lock().unwrap(),
                    [vec!["confirm", "second"], vec![]]
                );
            }
            continue;
        }
        assert_eq!(result.outcome.disposition(), &RunDisposition::Completed);
        assert_eq!(calls.len(), 2);
        assert!(
            calls
                .iter()
                .all(|frame| frame["params"]["name"] == "native_tool")
        );
        assert_ne!(calls[0]["id"], calls[1]["id"]);
        assert_eq!(
            calls[1]["params"]["arguments"],
            calls[0]["params"]["arguments"]
        );
        assert_eq!(calls[1]["params"]["requestState"], "opaque fixture state");
        assert_eq!(
            calls[1]["params"]["inputResponses"],
            json!({"confirm":{"action":"accept","content":{}},"second":{"action":"accept","content":{}}})
        );
        assert_eq!(
            *server.offered.lock().unwrap(),
            [vec!["confirm", "second"], vec![]]
        );
        let received = model.received();
        let tool = received[0]
            .0
            .tools()
            .iter()
            .find(|tool| tool.name() == "local_native_tool")
            .unwrap();
        assert!(matches!(
            tool,
            owlagent_model::ToolDefinition::Function {
                strict: Strictness::Off,
                ..
            }
        ));
        assert_eq!(
            *tool.input_schema().unwrap(),
            json!({"type":"object","properties":{},"additionalProperties":false})
        );
    }
}

#[tokio::test]
async fn stdio_discloses_only_assistant_content_before_history_and_model_projection() {
    use owlagent_core::{CallDisposition, Content, RequestPart};

    let python = fixture_python();
    let capability = Arc::new(McpCapability::new("fixture", "local").unwrap());
    #[cfg(feature = "otel")]
    let (_provider, spans, config) = super::trace_fixture();
    let agent = builder().capability_arc(capability.clone());
    #[cfg(feature = "otel")]
    let agent = agent.otel(config());
    let agent = agent.build().unwrap();
    for mode in ["audience", "hidden", "tool_error", "rpc_error"] {
        let directory = tempfile::tempdir().unwrap();
        let server = subprocess_host(python.clone(), directory.path(), false, mode);
        let model = model([argument_turn("local_native_tool", &json!({})), text("done")]);
        let host = TestHost::new(model.clone())
            .with_execution(Arc::new(super::TestExecution::default()), false);
        let bindings = host
            .bindings()
            .0
            .with_erased_capability_input(capability.id().clone(), McpRunInput(server));
        let mut stream = agent.run(input()).host(bindings).stream();
        let result = loop {
            match stream.next().await.expect("terminal public event") {
                owlagent_harness::run::RunEvent::Observation { observation, .. } => {
                    assert!(!format!("{observation:?}").contains("hidden-"));
                }
                owlagent_harness::run::RunEvent::Result(event) => break event.result,
            }
        };
        #[cfg(feature = "otel")]
        assert!(!format!("{:?}", spans.get_finished_spans().unwrap()).contains("hidden-"));
        assert_eq!(result.outcome.disposition(), &RunDisposition::Completed);
        let saved = super::reply_group(&result, 0);
        let [RequestPart::ToolReturn(reply)] = saved.as_slice() else {
            panic!("expected one reply");
        };
        assert_eq!(reply.annotations.len(), 0);
        let observed = serde_json::to_string(model.received()[1].0.history()).unwrap();
        let persisted = serde_json::to_string(&saved).unwrap();
        for projection in [&observed, &persisted] {
            assert!(!projection.contains("hidden-"));
            assert!(!projection.contains("resultType"));
            assert_eq!(
                projection.contains("business-meta"),
                matches!(mode, "audience" | "tool_error")
            );
        }
        if mode == "rpc_error" {
            assert_eq!(reply.content.len(), 0);
            assert!(
                matches!(&reply.disposition, CallDisposition::Failed(error) if error.code == "mcp_rpc_error")
            );
            continue;
        }
        let [Content::Text(content)] = reply.content.as_slice() else {
            panic!("expected projected data");
        };
        let projected: Value = serde_json::from_str(content).unwrap();
        let expected = if mode == "hidden" {
            json!({"content":[], "isError":false})
        } else {
            json!({"content":[
                {"type":"text", "text":"public-first"},
                {"type":"text", "text":"public-assistant"},
                {"type":"resource", "resource":{"uri":URI, "text":"public-resource"}}
            ], "isError":mode == "tool_error", "structuredContent":{"_meta":"business-meta", "uri":"file:///business"}})
        };
        assert_eq!(projected["data"], expected);
        assert_eq!(
            matches!(reply.disposition, CallDisposition::Returned),
            mode != "tool_error"
        );
        let wire = fs::read_to_string(directory.path().join("wire.ndjson")).unwrap();
        assert_eq!(wire.matches("\"method\":\"tools/call\"").count(), 1);
    }
}

#[cfg(feature = "codeact")]
#[tokio::test]
async fn codeact_keeps_mcp_on_the_model_surface_and_calls_only_the_local_child() {
    use owlagent_harness::capability::codeact::{
        CodeActCapability, CodeActRunner, CodeActToolPolicy,
    };

    use super::{
        AtomicUsize, CallDisposition, FinishReason, ToolDeclaration, call, close, codeact::Runtime,
        counting_tool, disposition, finish, reply_group,
    };

    let directory = tempfile::tempdir().unwrap();
    let server = subprocess_host(fixture_python(), directory.path(), false, "normal");
    let instructions = json!([
        {"op":"call","name":"local_native_tool","denied":true},
        {"op":"call","name":"local_child"}
    ]);
    let model = model([
        vec![
            call(0, "run_code", false),
            close(0, &json!({"code":instructions.to_string()})),
            call(1, "local_native_tool", false),
            close(1, &json!({})),
            finish(FinishReason::ToolRequest),
        ],
        text("done"),
    ]);
    let calls = Arc::new(AtomicUsize::new(0));
    let mut child = ToolDeclaration::new("local_child", json!({"type":"object"}));
    child.codeact = CodeActToolPolicy::Inline;
    let capability = Arc::new(McpCapability::new("fixture", "local").unwrap());
    let agent = builder()
        .capability_arc(capability.clone())
        .capability_arc(Arc::new(CodeActCapability::new([CodeActRunner::Inline])))
        .tool(counting_tool(child, &calls, true))
        .build()
        .unwrap();
    let host = TestHost::new(model.clone())
        .with_execution(Arc::new(super::TestExecution::default()), false);
    let bindings = host
        .bindings()
        .0
        .with_erased_capability_input(capability.id().clone(), McpRunInput(server))
        .with_codeact_runtime(Arc::new(Runtime::default()));
    let result = Box::pin(agent.run(input()).host(bindings)).await.unwrap();
    assert_eq!(result.output.as_deref(), Some("done"));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let replies = reply_group(&result, 0);
    assert_eq!(replies.len(), 2);
    assert!(
        replies
            .iter()
            .all(|reply| disposition(reply) == &CallDisposition::Returned)
    );
    assert!(model.received()[0].0.tools().iter().any(|tool| {
        tool.name() == "local_native_tool"
            && matches!(
                tool,
                owlagent_model::ToolDefinition::Function {
                    strict: Strictness::Off,
                    ..
                }
            )
    }));
    let wire = fs::read_to_string(directory.path().join("wire.ndjson")).unwrap();
    // The sole top-level MCP call and its elicitation continuation reach the server.
    assert_eq!(
        wire.lines()
            .map(|line| serde_json::from_str::<Value>(line).unwrap())
            .filter(|frame| frame["method"] == "tools/call")
            .count(),
        2
    );
}

#[tokio::test]
async fn legacy_initialization_is_explicit_and_optional_sources_only_skip_disconnects() {
    use owlagent_harness::mcp::McpOnError;
    for mode in ["legacy", "invalid", "bad_json", "oversize", "offline"] {
        let directory = tempfile::tempdir().unwrap();
        let server = subprocess_host(fixture_python(), directory.path(), false, mode);
        let capability = McpCapability::new("fixture", "local")
            .unwrap()
            .on_error(McpOnError::Skip);
        let owner = capability.id().clone();
        let agent = builder().capability(capability).build().unwrap();
        let provider = if mode == "legacy" {
            model([argument_turn("local_native_tool", &json!({})), text("done")])
        } else {
            model([text("done")])
        };
        let host = TestHost::new(provider.clone())
            .with_execution(Arc::new(super::TestExecution::default()), false);
        let result = agent
            .run(input())
            .host(
                host.bindings()
                    .0
                    .with_erased_capability_input(owner, McpRunInput(server)),
            )
            .await
            .unwrap();
        let wire = fs::read_to_string(directory.path().join("wire.ndjson")).unwrap();
        let methods = wire
            .lines()
            .map(|line| {
                serde_json::from_str::<Value>(line).unwrap()["method"]
                    .as_str()
                    .unwrap()
                    .to_owned()
            })
            .collect::<Vec<_>>();
        if matches!(mode, "invalid" | "bad_json" | "oversize") {
            assert!(matches!(
                result.outcome.disposition(),
                RunDisposition::Failed(_)
            ));
            assert!(provider.received().is_empty());
            assert_eq!(methods, ["server/discover"]);
        } else {
            assert_eq!(
                result.outcome.disposition(),
                &RunDisposition::Completed,
                "{mode}"
            );
            if mode == "legacy" {
                assert_eq!(
                    &methods[..4],
                    &[
                        "initialize",
                        "notifications/initialized",
                        "tools/list",
                        "tools/call"
                    ]
                );
                assert_eq!(provider.received()[0].0.tools().len(), 1);
            } else {
                assert_eq!(methods, ["server/discover"]);
                assert_eq!(provider.received()[0].0.tools().len(), 0);
            }
        }
    }
}

#[tokio::test]
async fn legacy_profile_rejects_modern_elicitation_without_continuing() {
    use super::{CallDisposition, disposition, reply_group};
    let directory = tempfile::tempdir().unwrap();
    let server = subprocess_host(
        fixture_python(),
        directory.path(),
        false,
        "legacy_elicitation",
    );
    let capability = McpCapability::new("fixture", "local").unwrap();
    let owner = capability.id().clone();
    let agent = builder().capability(capability).build().unwrap();
    let provider = model([argument_turn("local_native_tool", &json!({})), text("done")]);
    let host =
        TestHost::new(provider).with_execution(Arc::new(super::TestExecution::default()), false);
    let result = agent
        .run(input())
        .host(
            host.bindings()
                .0
                .with_erased_capability_input(owner, McpRunInput(server.clone())),
        )
        .await
        .unwrap();
    assert!(server.offered.lock().unwrap().is_empty());
    let wire = fs::read_to_string(directory.path().join("wire.ndjson")).unwrap();
    assert_eq!(wire.matches("tools/call").count(), 1);
    assert!(!wire.contains("requestState"));
    assert!(
        matches!(disposition(&reply_group(&result, 0)[0]), CallDisposition::Failed(error) if error.code == "mcp_result_invalid")
    );
}

#[tokio::test]
async fn screenshot_capture_is_visible_to_the_model_and_exports_original_bytes_to_a_tool() {
    use base64::Engine;
    use owlagent_core::{BytesValue, Content, MediaSource, Message, RequestPart};
    use owlagent_harness::{
        capability::ObjectStoreCapability,
        tools::{ObjectExport, Tool, ToolDeclaration},
    };
    use owlagent_model::{
        Support,
        testing::{FunctionModel, fixture_profile},
    };
    use owlagent_storage::{
        object::{ObjectLimits, ObjectStoreConfig},
        reference::InMemoryObjectStore,
    };
    use std::{collections::BTreeSet, time::SystemTime};
    #[derive(serde::Serialize, serde::Deserialize)]
    struct Image {
        image: String,
    }
    let expected = Arc::new(Mutex::new(String::new()));
    let exported = expected.clone();
    let directory = tempfile::tempdir().unwrap();
    let server = subprocess_host(fixture_python(), directory.path(), false, "screenshot");
    let capability = McpCapability::new("fixture", "local").unwrap();
    let owner = capability.id().clone();
    let store = InMemoryObjectStore::new(ObjectStoreConfig {
        scope: "screens".into(),
        catalog_id: "screenshots".into(),
        authorize: Arc::new(|_, _, _| true),
        clock: Arc::new(SystemTime::now),
        limits: ObjectLimits::default(),
    })
    .unwrap();
    let mut export = ObjectExport::direct(Arc::new(store));
    export.max_dispatch_bytes = 128 * 1024;
    let mut objects = ObjectStoreCapability::default();
    objects.capture_media = true;
    let mut declaration = ToolDeclaration::new("inspect", json!({"type":"object"}));
    declaration.supports_object_refs = true;
    let invoked = Arc::new(AtomicBool::new(false));
    let dispatched = invoked.clone();
    let tool = Tool::raw_standalone(
        declaration,
        |value| serde_json::from_value(value).map_err(|_| super::failure("invalid_image")),
        Some(|args: &mut Image, visit| visit(&mut args.image)),
        move |args, _| {
            assert_eq!(args.image, *exported.lock().unwrap());
            dispatched.store(true, Ordering::SeqCst);
            Box::pin(async { Ok(()) })
        },
        |()| Ok(vec![Content::Text("inspected".into())]),
    );
    let agent = builder()
        .capability(objects)
        .capability(capability)
        .tool(tool)
        .build()
        .unwrap();
    let mut profile = fixture_profile();
    profile.capabilities.media_bytes = Support::Yes;
    profile.capabilities.image_mime = Some(BTreeSet::from(["image/png".into()]));
    let model = FunctionModel::from_steps(move |request, info| match info.turn {
        0 => argument_turn("local_native_tool", &json!({})),
        1 => {
            let Some(Message::Request(last)) = request.history().messages.last() else {
                panic!("missing reply")
            };
            let RequestPart::ToolReturn(reply) = &last.parts[0] else {
                panic!("expected screenshot")
            };
            let [
                Content::Text(data),
                Content::Image {
                    source: MediaSource::Bytes(BytesValue::Inline(bytes)),
                    ..
                },
                Content::Structured { value, .. },
            ] = reply.content.as_slice()
            else {
                panic!("unexpected screenshot: {reply:?}")
            };
            assert!(!data.contains("private!") && !data.contains("iVBORw0K"));
            assert!(bytes.len() > 64 * 1024 && bytes.starts_with(b"\x89PNG"));
            *expected.lock().unwrap() = base64::engine::general_purpose::STANDARD.encode(bytes);
            argument_turn("inspect", &json!({"image":value["ref"]}))
        }
        _ => text("done"),
    })
    .with_profile(profile);
    let host = TestHost::new(Arc::new(model))
        .with_execution(Arc::new(super::TestExecution::default()), false);
    let bindings = host
        .bindings()
        .0
        .with_object_store_export(export.clone())
        .with_tool_object_export(export)
        .with_erased_capability_input(owner, McpRunInput(server));
    let result = agent.run(input()).host(bindings).await.unwrap();
    assert_eq!(result.outcome.disposition(), &RunDisposition::Completed);
    assert!(invoked.load(Ordering::SeqCst));
}

struct DirectoryLayer {
    id: owlagent_harness::capability::CapabilityId,
    sources: Vec<Arc<dyn owlagent_harness::tools::BoundToolset>>,
    layers: Vec<Arc<dyn owlagent_harness::tools::ToolsetLayer>>,
}
impl Capability for DirectoryLayer {
    fn id(&self) -> &owlagent_harness::capability::CapabilityId {
        &self.id
    }
    fn bind(
        self: Arc<Self>,
        _: owlagent_harness::run::BindContext<'_>,
    ) -> Result<owlagent_harness::capability::Binding, SafeFailure> {
        Ok(owlagent_harness::capability::Binding::default().with_hooks(self))
    }
}
impl owlagent_harness::capability::BoundCapability for DirectoryLayer {
    fn toolsets(self: Arc<Self>) -> Vec<Arc<dyn owlagent_harness::tools::BoundToolset>> {
        self.sources.clone()
    }
    fn tool_layers(&self) -> &[Arc<dyn owlagent_harness::tools::ToolsetLayer>] {
        &self.layers
    }
}
struct Dynamic(Arc<std::sync::atomic::AtomicUsize>);
impl owlagent_harness::tools::BoundToolset for Dynamic {
    fn id(&self) -> &'static str {
        "dynamic-source"
    }
    fn prepare<'a>(
        &'a self,
        _: owlagent_harness::capability::RunView<'a>,
    ) -> owlagent_harness::capability::HookFuture<'a, owlagent_harness::tools::Toolset> {
        let mut declaration = super::ToolDeclaration::new("dynamic", json!({"type":"object"}));
        declaration.version = "v1".into();
        let tool = super::counting_tool(declaration, &self.0, true);
        Box::pin(std::future::ready(Ok(
            owlagent_harness::tools::Toolset::new().tool(tool),
        )))
    }
}
struct Prefix(&'static str);
impl owlagent_harness::tools::ToolsetLayer for Prefix {
    fn apply<'a>(
        &'a self,
        _: owlagent_harness::capability::RunView<'a>,
        inventory: &'a mut owlagent_harness::tools::Inventory,
    ) -> owlagent_harness::capability::HookFuture<'a, ()> {
        Box::pin(async move {
            inventory.retain(|_, declaration| declaration.name != "filtered");
            let handles = inventory
                .iter()
                .map(|(handle, _, _)| handle)
                .collect::<Vec<_>>();
            for handle in handles {
                inventory.prefix(handle, self.0)?;
                inventory.require_approval(handle)?;
            }
            Ok(())
        })
    }
}

#[tokio::test]
async fn one_inventory_layers_static_dynamic_and_mcp_targets_and_resumes_original_handlers() {
    use super::deferred::{approving, fresh, head, overrides, request, successor};
    use owlagent_harness::capability::CapabilityId;
    use std::sync::atomic::AtomicUsize;
    let directory = tempfile::tempdir().unwrap();
    let server = subprocess_host(fixture_python(), directory.path(), false, "layer");
    let capability = Arc::new(McpCapability::new("fixture", "local").unwrap());
    let calls = Arc::new(AtomicUsize::new(0));
    let build = |prefix| {
        let mut d = super::ToolDeclaration::new("static", json!({"type":"object"}));
        d.version = "v1".into();
        builder()
            .tool(super::counting_tool(d, &calls, true))
            .tool(super::counting_tool(
                super::ToolDeclaration::new("filtered", json!({"type":"object"})),
                &calls,
                true,
            ))
            .capability(DirectoryLayer {
                id: CapabilityId::new("directory"),
                sources: vec![Arc::new(Dynamic(calls.clone()))],
                layers: vec![Arc::new(Prefix(prefix))],
            })
            .capability_arc(capability.clone())
            .build()
            .unwrap()
    };
    let agent = build("scoped_");
    let names = [
        "scoped_static",
        "scoped_dynamic",
        "scoped_local_native_tool",
    ];
    let mut batch = Vec::new();
    for (id, name) in (0..).zip(names) {
        batch.extend([super::call(id, name, false), super::close(id, &json!({}))]);
    }
    batch.push(super::finish(super::FinishReason::ToolRequest));
    let provider = model([batch, text("done")]);
    let host = TestHost::new(provider.clone())
        .with_execution(Arc::new(super::TestExecution::default()), false);
    let bind = |bindings: owlagent_harness::run::RunBindings<'static>| {
        bindings.with_erased_capability_input(capability.id().clone(), McpRunInput(server.clone()))
    };
    let issued = agent
        .run(input())
        .overrides(overrides())
        .host(bind(fresh(&host)))
        .await
        .unwrap();
    assert_eq!(issued.outcome.disposition(), &RunDisposition::Suspended);
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    let sent = provider.received();
    let tools = sent[0].0.tools();
    assert_eq!(
        tools
            .iter()
            .map(owlagent_model::ToolDefinition::name)
            .collect::<Vec<_>>(),
        names
    );
    assert!(
        matches!(&tools[2], owlagent_model::ToolDefinition::Function { description: Some(text), .. } if text == "Fixture screenshot")
    );
    let cut = head(&host, &issued);
    assert_eq!(cut.state().deferred.as_ref().unwrap().targets.len(), 3);
    let stale = build("changed_")
        .resume(request(&cut, |_| approving()))
        .overrides(overrides())
        .host(bind(successor(&host, &cut)))
        .await
        .unwrap();
    assert!(
        matches!(stale.outcome.disposition(), RunDisposition::Failed(error) if error.code == "deferred_target_changed")
    );
    let result = agent
        .resume(request(&cut, |_| approving()))
        .overrides(overrides())
        .host(bind(successor(&host, &cut)))
        .await
        .unwrap();
    assert_eq!(result.outcome.disposition(), &RunDisposition::Completed);
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    let wire = fs::read_to_string(directory.path().join("wire.ndjson")).unwrap();
    assert_eq!(wire.matches("tools/call").count(), 1);
    assert!(wire.contains("native_tool") && !wire.contains("scoped_local_native_tool"));
}
