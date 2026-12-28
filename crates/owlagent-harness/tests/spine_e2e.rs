#![cfg(feature = "testing")]

#[path = "common/http.rs"]
mod http;
#[path = "common/feedback.rs"]
mod reverse;

use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    future::ready,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant, SystemTime},
};

use bytes::Bytes;
use futures_util::StreamExt;
use owlagent_core::BoxFuture;
use owlagent_core::{
    BytesValue, CallDisposition, CanonicalHistory, Content, CurrencyCode, CutId, ErrorKind,
    HistoryScope, InputId, InputKey, InputSource, LineageId, Message, ModelCostQuote, ModelRequest,
    ModelUsageSource::{self, Compaction, Primary, Review},
    PricingProvenance, RequestPart, RetryHint, RunId, SafeFailure, SubmissionId, ThreadId, UsageId,
    UsageSnapshot,
};
use owlagent_harness::{
    Agent, AgentBuilder, RunEvent, RunInput,
    checkpoint::{
        BoundaryKind, BoundarySink, CheckpointCandidate, CheckpointCompatibility, ForkStores,
        ForkTarget, Frontier, HarnessState, NextModel, PassiveChild, PortableState, Publication,
        RestoreRequest,
    },
    composition::{ModelCostPolicy, OutputCandidate, OutputContract, OutputSchema},
    run::{
        BudgetUsage, CompactionBinding, ContextBudget, ContextContribution, ContextRetention,
        HostConfiguration, InstructionBlock, InstructionPlacement, PatchStatus, RequestContext,
        RunBindings, RunDisposition, RunIdentity, RunObservation, RunOverrides, SkillContent,
        SkillLimits, SkillMetadata, SkillRef, SkillRevision, SkillSelection, SkillSource,
    },
    steering::{DeliveryEvidence, HandoffAction, HandoffMode, SteeringAdmission, SteeringOptions},
    testing::{CutFault, ExecutionEvent, TestExecution, TestHost},
    tools::{
        ApprovalDecision, ClientTool, ClientToolsCapability, DeferredFeedback, DeferredToolResume,
        ExecutionControl, ExecutionOwner, ExecutionState, ExecutionStatus, ExternalContract,
        ExternalDelivery, ExternalResult, ModelToolReviewer, ObjectExport, OrderingPolicy,
        PermissionMode, Tool, ToolDeclaration, ToolExecutionRuntime, ToolGroup, ToolPermissions,
        UserInteractionCapability,
    },
    usage::PendingUsage,
};
use owlagent_model::{
    BudgetDisposition, CacheTtl, DispatchEvidence, InstructionStability, Model,
    NewGenerationReason, PromptCacheConfig, Support, ToolDefinition,
    adapters::{
        EndpointPolicy, StaticApiKey, TransportLimits,
        anthropic::{AnthropicMessages, MessagesOptions},
        openai::{OpenAiResponses, ResponsesOptions},
    },
    testing::fixture_profile,
};
use owlagent_storage::{
    StoreError,
    object::{ObjectLimits, ObjectStore, ObjectStoreConfig, ObjectUri},
    reference::InMemoryObjectStore,
    state::{PinId, StateBlobStore},
};
use serde_json::{Value, json};
use tokio::{
    io::{AsyncWriteExt, BufReader},
    net::TcpListener,
    sync::{Notify, oneshot},
    task::JoinHandle,
    time::timeout,
};

const DEADLINE: Duration = Duration::from_secs(10);
const PRIVATE_BYTES: &str = "private spine payload";
const ENCODED: &str = "cHJpdmF0ZSBzcGluZSBwYXlsb2Fk";

struct Reply {
    prefix: String,
    suffix: String,
    release: Option<oneshot::Receiver<()>>,
}

impl Reply {
    fn text(text: &str, tokens: u64) -> Self {
        Self::message(text, &[], tokens)
    }

    fn tools(calls: &[(&str, Value)], tokens: u64) -> Self {
        Self::message("", calls, tokens)
    }

    fn message(text: &str, calls: &[(&str, Value)], tokens: u64) -> Self {
        let mut prefix = frame(&json!({"type":"message_start","message":{
            "id":format!("message_{tokens}"),"role":"assistant","content":[],
            "usage":{"input_tokens":tokens,"output_tokens":0}
        }}));
        let mut suffix = String::new();
        let start = usize::from(!text.is_empty());
        if start != 0 {
            prefix += &frame(
                &json!({"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}),
            );
            prefix += &frame(
                &json!({"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":text}}),
            );
            suffix += &frame(&json!({"type":"content_block_stop","index":0}));
        }
        for (index, (name, args)) in (start..).zip(calls) {
            suffix += &frame(
                &json!({"type":"content_block_start","index":index,"content_block":{
                    "type":"tool_use","id":format!("toolu_{tokens}_{index}"),"name":name,"input":{}
                }}),
            );
            suffix += &frame(&json!({"type":"content_block_delta","index":index,"delta":{
                "type":"input_json_delta","partial_json":args.to_string()
            }}));
            suffix += &frame(&json!({"type":"content_block_stop","index":index}));
        }
        let stop = if calls.is_empty() {
            "end_turn"
        } else {
            "tool_use"
        };
        suffix += &frame(
            &json!({"type":"message_delta","delta":{"stop_reason":stop},"usage":{"output_tokens":2}}),
        );
        suffix += &frame(&json!({"type":"message_stop"}));
        Self {
            prefix,
            suffix,
            release: None,
        }
    }

    fn held(mut self) -> (Self, oneshot::Sender<()>) {
        let (release, wait) = oneshot::channel();
        self.release = Some(wait);
        (self, release)
    }
}

fn frame(value: &Value) -> String {
    format!(
        "event: {}\ndata: {value}\n\n",
        value["type"].as_str().unwrap()
    )
}

async fn serve_sse(
    listener: TcpListener,
    request_line: &'static str,
    replies: Vec<Reply>,
) -> Vec<Value> {
    let mut requests = Vec::new();
    for reply in replies {
        let (socket, _) = listener.accept().await.unwrap();
        let mut socket = BufReader::new(socket);
        requests.push(http::request_body(&mut socket, Some(request_line)).await);
        let socket = socket.get_mut();
        let headers = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\nContent-Length: {}\r\n\r\n",
            reply.prefix.len() + reply.suffix.len()
        );
        socket.write_all(headers.as_bytes()).await.unwrap();
        socket.write_all(reply.prefix.as_bytes()).await.unwrap();
        if let Some(release) = reply.release
            && release.await.is_err()
        {
            // A strict handoff drops this body without a terminal event.
            continue;
        }
        socket.write_all(reply.suffix.as_bytes()).await.unwrap();
    }
    requests
}

async fn loopback(replies: Vec<Reply>) -> (Arc<AnthropicMessages>, JoinHandle<Vec<Value>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(serve_sse(
        listener,
        "POST /v1/messages HTTP/1.1\r\n",
        replies,
    ));
    let mut profile = fixture_profile();
    profile.route.origin.account = Some("spine".into());
    profile.capabilities.http = Support::Yes;
    profile.capabilities.cache_breakpoints = Support::Yes;
    profile.capabilities.output_limit = Some(256);
    let model = AnthropicMessages::bind(
        profile,
        Some(&base),
        MessagesOptions::default(),
        &EndpointPolicy {
            allow_loopback_cleartext: true,
            private_network_access: owlagent_core::PrivateNetworkAccess::AllowLocal,
            ..Default::default()
        },
        TransportLimits::default(),
        Arc::new(
            StaticApiKey::header("x-api-key", "fixture-key")
                .unwrap()
                .with_account("spine"),
        ),
    )
    .unwrap();
    (Arc::new(model), server)
}

impl Reply {
    fn responses_json(
        value: &Value,
        reasoning: Option<&str>,
        input_tokens: u64,
        output_tokens: u64,
    ) -> Self {
        Self::responses_text(&value.to_string(), reasoning, input_tokens, output_tokens)
    }

    fn responses_text(
        text: &str,
        reasoning: Option<&str>,
        input_tokens: u64,
        output_tokens: u64,
    ) -> Self {
        let mut output = Vec::new();
        if let Some(encrypted) = reasoning {
            output.push(json!({
                "id": format!("rs_{input_tokens}"),
                "type": "reasoning",
                "summary": [],
                "encrypted_content": encrypted
            }));
        }
        output.push(json!({
            "id": format!("msg_{input_tokens}"),
            "type": "message",
            "role": "assistant",
            "status": "completed",
            "content": [{"type": "output_text", "text": text, "annotations": []}]
        }));
        Self::responses_done(&output, input_tokens, output_tokens)
    }

    fn responses_tool(
        name: &str,
        args: &Value,
        reasoning: &str,
        input_tokens: u64,
        output_tokens: u64,
    ) -> Self {
        Self::responses_done(
            &[
                json!({
                    "id": format!("rs_{input_tokens}"),
                    "type": "reasoning",
                    "summary": [],
                    "encrypted_content": reasoning
                }),
                json!({
                    "id": format!("fc_{input_tokens}"),
                    "type": "function_call",
                    "call_id": format!("call_{input_tokens}"),
                    "name": name,
                    "arguments": args.to_string(),
                    "status": "completed"
                }),
            ],
            input_tokens,
            output_tokens,
        )
    }

    fn responses_context_exhausted(input_tokens: u64) -> Self {
        let id = format!("resp_{input_tokens}");
        Self {
            prefix: frame(&json!({
                "type": "response.created",
                "response": {"id": id, "status": "in_progress", "output": []}
            })),
            suffix: frame(&json!({
                "type": "response.incomplete",
                "response": {
                    "id": id,
                    "status": "incomplete",
                    "incomplete_details": {"reason": "max_output_tokens"},
                    "error": {"code": "context_length_exceeded"},
                    "output": [],
                    "usage": {"input_tokens": input_tokens, "output_tokens": 0}
                }
            })),
            release: None,
        }
    }

    fn responses_done(output: &[Value], input_tokens: u64, output_tokens: u64) -> Self {
        let id = format!("resp_{input_tokens}");
        Self {
            prefix: frame(&json!({
                "type": "response.created",
                "response": {"id": id, "status": "in_progress", "output": []}
            })),
            suffix: frame(&json!({
                "type": "response.completed",
                "response": {
                    "id": id,
                    "status": "completed",
                    "output": output,
                    "usage": {"input_tokens": input_tokens, "output_tokens": output_tokens}
                }
            })),
            release: None,
        }
    }
}

async fn responses_loopback(replies: Vec<Reply>) -> (Arc<OpenAiResponses>, JoinHandle<Vec<Value>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}/v1/responses", listener.local_addr().unwrap());
    let server = tokio::spawn(serve_sse(
        listener,
        "POST /v1/responses HTTP/1.1\r\n",
        replies,
    ));
    let mut profile = fixture_profile();
    profile.route.dialect = "openai".into();
    profile.route.origin.adapter = "openai".into();
    profile.route.origin.api_family = "responses".into();
    profile.route.origin.account = Some("spine".into());
    profile.capabilities.http = Support::Yes;
    profile.capabilities.function_tools = Support::Yes;
    profile.capabilities.parallel_tools = Support::Yes;
    profile.capabilities.reasoning_replay = Support::Yes;
    profile.capabilities.native_json_object = Support::Yes;
    profile.capabilities.native_json_schema = Support::Yes;
    profile.capabilities.request_local_instructions = Support::Yes;
    let model = OpenAiResponses::bind(
        profile,
        &endpoint,
        ResponsesOptions::default(),
        &EndpointPolicy {
            allow_loopback_cleartext: true,
            private_network_access: owlagent_core::PrivateNetworkAccess::AllowLocal,
            ..Default::default()
        },
        TransportLimits::default(),
        Arc::new(
            StaticApiKey::new("responses-fixture-key")
                .unwrap()
                .with_account("spine"),
        ),
    )
    .unwrap();
    (Arc::new(model), server)
}

fn input(id: &str) -> RunInput {
    RunInput {
        key: InputKey {
            source: InputSource::new("spine"),
            input_id: InputId::new(id),
        },
        content: vec![Content::Text(id.into())],
    }
}

fn failure(code: &str) -> SafeFailure {
    SafeFailure {
        kind: ErrorKind::OutputOrLimit,
        code: code.into(),
        message: "Fixture validation failed".into(),
        correlation: None,
        retry_hint: Some(RetryHint::Retry),
        effect: None,
    }
}

fn output() -> OutputContract<String> {
    OutputContract::new(
        OutputSchema::Tools {
            declarations: vec![ToolDefinition::Function {
                name: "answer".into(),
                input_schema: json!({"type":"object","properties":{"answer":{"type":"string"}},"required":["answer"]}),
                description: None,
                strict: owlagent_model::Strictness::Auto,
                defer_loading: false,
            }],
            forced_choice: None,
        },
        |candidate| match candidate {
            OutputCandidate::Tool { arguments, .. } => arguments["answer"]
                .as_str()
                .map(str::to_owned)
                .ok_or_else(|| failure("answer_required")),
            _ => panic!("expected an output tool"),
        },
        |value| {
            if value == "confirmed" {
                Ok(())
            } else {
                Err(failure("answer_not_confirmed"))
            }
        },
        |_| None,
    )
}

struct FixtureSkill;

impl FixtureSkill {
    fn reference() -> SkillRef {
        SkillRef {
            source: "fixture".into(),
            id: "skill".into(),
            revision: SkillRevision::Revision("current".into()),
        }
    }
}

impl SkillSource for FixtureSkill {
    fn source(&self) -> &'static str {
        "fixture"
    }

    fn catalog<'a>(
        &'a self,
        _: &'a RunIdentity,
        _: SkillLimits,
        _: Instant,
    ) -> BoxFuture<'a, Result<Vec<SkillMetadata>, SafeFailure>> {
        Box::pin(ready(Ok(vec![SkillMetadata {
            location: None,
            reference: Self::reference(),
            name: "Fixture skill".into(),
            description: "Fixture skill metadata".into(),
        }])))
    }

    fn read<'a>(
        &'a self,
        _: &'a RunIdentity,
        selected: &'a SkillRef,
        _: SkillLimits,
        _: Instant,
    ) -> BoxFuture<'a, Result<SkillContent, SafeFailure>> {
        assert_eq!(*selected, Self::reference());
        Box::pin(ready(Ok(SkillContent {
            reference: selected.clone(),
            text: "Selected fixture skill contents".into(),
        })))
    }
}

#[tokio::test]
async fn anthropic_cache_anchors_on_tool_results_before_runtime_context() {
    let (model, server) = loopback(vec![
        Reply::tools(&[("lookup", json!({}))], 10),
        Reply::text("done", 15),
    ])
    .await;
    let host = TestHost::new(model)
        .with_local_network()
        .with_execution(Arc::new(TestExecution::default()), false);
    let agent = AgentBuilder::new("cache")
        .unpriced()
        .capability(owlagent_harness::capability::builtin::RuntimeContextCapability::default())
        .tool_no_args("lookup", "Look up a value", || async { "stable reply" })
        .build()
        .unwrap();
    let bindings = host.bindings().0.with_request_context(RequestContext {
        anthropic_cache: Some(PromptCacheConfig::all(CacheTtl::FiveMinutes)),
        ..Default::default()
    });
    let result = Box::pin(agent.run(input("cache")).host(bindings))
        .await
        .unwrap();
    assert_eq!(result.output.as_deref(), Some("done"));
    let wire = server.await.unwrap();
    let tail = wire[1]["messages"].as_array().unwrap().last().unwrap()["content"]
        .as_array()
        .unwrap();
    assert_eq!(tail[0]["type"], "tool_result");
    assert_eq!(tail[0]["cache_control"]["type"], "ephemeral");
    assert!(tail[1]["text"].as_str().unwrap().contains("Elapsed:"));
    assert!(tail[1].get("cache_control").is_none());
}

fn context() -> RequestContext {
    RequestContext {
        capture: Some(Arc::new(|_, _| {
            Ok(ContextContribution {
                instructions: [
                    ("stable instruction", InstructionStability::Static),
                    ("dynamic instruction", InstructionStability::Dynamic),
                ]
                .into_iter()
                .enumerate()
                .map(|(position, (text, stability))| InstructionBlock {
                    stable_id: text.into(),
                    text: text.into(),
                    placement: InstructionPlacement {
                        position: i32::try_from(position).unwrap(),
                        exclusive: false,
                    },
                    role: None,
                    stability,
                    retention: ContextRetention::Required,
                })
                .collect(),
                ..Default::default()
            })
        })),
        skill_sources: vec![Arc::new(FixtureSkill)],
        selected_skills: Some(vec![SkillSelection {
            reference: FixtureSkill::reference(),
            retention: ContextRetention::Required,
        }]),
        anthropic_cache: Some(PromptCacheConfig::all(CacheTtl::FiveMinutes)),
        budget: Some(ContextBudget::Tokens {
            limit: Some(1024),
            reserve_output: 256,
            estimate: Arc::new(|request| {
                assert_ne!(request.instructions(), []);
                Ok(55)
            }),
        }),
        ..Default::default()
    }
}

#[derive(serde::Deserialize, serde::Serialize)]
struct Attachment {
    field: String,
}

async fn object_export() -> (ObjectExport, String) {
    let store = Arc::new(
        InMemoryObjectStore::new(ObjectStoreConfig {
            scope: "spine".into(),
            catalog_id: "attachments".into(),
            authorize: Arc::new(|_, _, _| true),
            clock: Arc::new(SystemTime::now),
            limits: ObjectLimits::default(),
        })
        .unwrap(),
    );
    let stored = store
        .put(
            Bytes::from_static(PRIVATE_BYTES.as_bytes()),
            "application/octet-stream",
            None,
        )
        .await
        .unwrap();
    let uri = ObjectUri::from_reference(&stored.reference).unwrap();
    let export = ObjectExport::from_references(
        store,
        HashMap::from([(uri.clone(), stored.reference)]),
        1024,
        Arc::new(|_, target, _| target == "tool/native/store"),
    );
    (export, uri.to_string())
}

fn tool_agent(writes: Arc<AtomicUsize>) -> Agent<(), String> {
    let mut store = ToolDeclaration::new(
        "store",
        json!({"type":"object","properties":{"field":{"type":"string"}}}),
    );
    store.presentation.group = Some(ToolGroup {
        name: "files_".into(),
        description: "Attachment operations".into(),
    });
    store.supports_object_refs = true;
    let store = Tool::raw_standalone(
        store,
        |value| {
            serde_json::from_value::<Attachment>(value).map_err(|_| failure("invalid_attachment"))
        },
        Some(|args: &mut Attachment, visit| visit(&mut args.field)),
        |args, _| {
            assert_eq!(args.field, ENCODED);
            Box::pin(ready(Ok(())))
        },
        |()| Ok(vec![Content::Text("attachment-stored".into())]),
    );
    let mut write = ToolDeclaration::new("write", json!({"type":"object"}));
    write.version = "fixture".into();
    let write = Tool::raw_standalone(
        write,
        Ok,
        None,
        move |_: Value, _| {
            writes.fetch_add(1, Ordering::SeqCst);
            Box::pin(ready(Ok(())))
        },
        |()| Ok(vec![Content::Text("approved-write-settled".into())]),
    );
    let client = ClientToolsCapability::new(
        vec![ClientTool {
            source: "fixture".into(),
            name: "client_receipt".into(),
            description: "Return a client receipt".into(),
            schema: json!({"type":"object"}),
            delivery: ExternalDelivery::Blocking,
            metadata: BTreeMap::default(),
        }],
        true,
        |_| {
            Some(ExternalContract::new(
                "fixture",
                json!({"type":"object"}),
                Ok,
                |_, result| match result {
                    ExternalResult::Success { value, .. }
                        if value["receipt"] == "client-settled" =>
                    {
                        Ok(value.clone())
                    }
                    _ => Err(failure("invalid_client_receipt")),
                },
            ))
        },
    );
    AgentBuilder::new("spine")
        .instructions("authored instruction")
        .output(output())
        .max_output_retries(1)
        .unpriced()
        .tool(store)
        .tool(write)
        .capability_arc(Arc::new(UserInteractionCapability::new()))
        .capability_arc(Arc::new(client))
        .tool_permissions(ToolPermissions {
            rules: [
                ("tool/native/store".into(), PermissionMode::Review),
                ("tool/native/write".into(), PermissionMode::Ask),
            ]
            .into_iter()
            .collect(),
            ..Default::default()
        })
        .build()
        .unwrap()
}

fn configure_tools(bindings: RunBindings<'static>, export: ObjectExport) -> RunBindings<'static> {
    bindings
        .replace_host_configuration(HostConfiguration {
            limits: owlagent_harness::run::RunLimits {
                private_network_access: Some(owlagent_core::PrivateNetworkAccess::AllowLocal),
                ..Default::default()
            },
            deferred_tools_supported: true,
            required_boundaries: [BoundaryKind::Waiting, BoundaryKind::BeforeEffect]
                .into_iter()
                .collect(),
            ..Default::default()
        })
        .with_request_context(context())
        .with_tool_object_export(export)
        .with_model_reviewer(ModelToolReviewer::default())
}

fn feedback(cut: &CheckpointCandidate) -> DeferredToolResume {
    let batch = cut.state().deferred.as_ref().unwrap();
    assert_eq!(batch.targets.len(), 3);
    reverse::reverse_feedback(cut, |target| match target.rsplit('/').next().unwrap() {
        "write" => DeferredFeedback::Approval(ApprovalDecision::Approve {
            authorized_override: None,
            decision_ref: "fixture-consent".into(),
        }),
        "ask_user_question" => {
            DeferredFeedback::External(ExternalResult::Answer(json!({"choices":["One"]})))
        }
        "client_receipt" => DeferredFeedback::External(ExternalResult::Success {
            value: json!({"receipt":"client-settled"}),
            attachments: vec![],
        }),
        name => panic!("unexpected continuation: {name}"),
    })
}

#[derive(Clone, Copy)]
enum Valuation {
    NotReached,
    Disabled,
    Priced,
}

struct ExpectedCall<'a> {
    reason: NewGenerationReason,
    source: ModelUsageSource,
    tool: Option<&'a [&'a str]>,
    input_tokens: u64,
    output_tokens: u64,
    valuation: Valuation,
    reconciled: bool,
}

struct ExpectedRun<'a> {
    writer: &'a RunId,
    lineage: &'a LineageId,
    usage: &'a BudgetUsage,
    snapshot: &'a UsageSnapshot,
    pending: &'a PendingUsage,
    resumed_from: usize,
    calls: &'a [ExpectedCall<'a>],
}

fn expected_quote(call: &ExpectedCall<'_>) -> ModelCostQuote {
    match call.valuation {
        Valuation::NotReached => ModelCostQuote::NotReached,
        Valuation::Disabled => ModelCostQuote::Disabled,
        Valuation::Priced => ModelCostQuote::Applied {
            amount: (call.input_tokens + call.output_tokens)
                .to_string()
                .parse()
                .unwrap(),
            currency: CurrencyCode::USD,
            provenance: PricingProvenance::Policy {
                id: "spine-tariff".into(),
            },
            matched_rule_id: "per-token".into(),
        },
    }
}

fn assert_accounting(host: &TestHost, runs: &[ExpectedRun<'_>]) {
    let evidence = host.evidence();
    assert_eq!(evidence.abandoned, []);
    let mut keys = BTreeSet::new();
    let mut ids = BTreeSet::new();
    let mut call_cursor = 0;
    let mut scopes = BTreeMap::new();

    for run in runs {
        assert_eq!(
            run.pending.acknowledged_through,
            run.snapshot.scope.sequence
        );
        assert!(run.pending.unconfirmed.is_none());
        assert_eq!(run.pending.holds, []);
        assert_eq!(run.pending.unfenced, []);
        assert!(run.pending.accounting_gap.is_none());
        assert!(run.pending.provisional.is_none());

        let expected_input: u64 = run.calls.iter().map(|call| call.input_tokens).sum();
        let expected_output: u64 = run.calls.iter().map(|call| call.output_tokens).sum();
        assert_eq!(run.usage.requests, run.calls.len() as u64);
        if !run.calls.is_empty() {
            assert_eq!(run.usage.tokens.input_tokens, Some(expected_input));
            assert_eq!(run.usage.tokens.output_tokens, Some(expected_output));
        }

        assert_eq!(
            run.snapshot.records.len(),
            run.resumed_from + run.calls.len()
        );
        for (record, expected) in run.snapshot.records[run.resumed_from..]
            .iter()
            .zip(run.calls)
        {
            let admission = &evidence.admissions[call_cursor];
            let (settled_id, settlement) = &evidence.settlements[call_cursor];
            call_cursor += 1;

            assert_eq!(&admission.binding.run, run.writer);
            assert_eq!(admission.reason, expected.reason);
            assert_eq!(admission.binding.contribution, record.key);
            assert_eq!(record.call_id.as_str(), record.key.record_id.as_str());
            assert_eq!(&record.lineage_id, run.lineage);
            assert_eq!(record.source, expected.source);
            assert_eq!(
                record.tool.as_ref().map(|occurrence| {
                    occurrence
                        .path
                        .iter()
                        .map(owlagent_core::OccurrenceId::as_str)
                        .collect::<Vec<_>>()
                }),
                expected.tool.map(<[&str]>::to_vec)
            );
            assert_eq!(
                record.usage.counts.input_tokens,
                Some(expected.input_tokens)
            );
            assert_eq!(
                record.usage.counts.output_tokens,
                Some(expected.output_tokens)
            );
            assert_eq!(record.valuation, expected_quote(expected));
            assert!(record.context.is_some());
            assert!(ids.insert(record.call_id.clone()));
            assert!(keys.insert(record.key.clone()));

            assert_eq!(settled_id, &record.call_id);
            assert_eq!(evidence.holds.get(&record.call_id), Some(settlement));
            let ((false, BudgetDisposition::Settle(settled))
            | (true, BudgetDisposition::Reconcile(settled))) = (expected.reconciled, settlement)
            else {
                panic!("unexpected generation budget disposition: {settlement:?}");
            };
            assert_eq!(settled.call_id, record.call_id);
            assert_eq!(settled.binding, admission.binding);
            assert_eq!(settled.dispatch, DispatchEvidence::Dispatched);
            assert_eq!(settled.usage.usage, record.usage);
        }

        let entry = scopes
            .entry(run.snapshot.scope.usage_id.clone())
            .or_insert_with(|| (Vec::new(), run.snapshot));
        if entry.0.last() != Some(&run.writer) {
            entry.0.push(run.writer);
        }
        entry.1 = run.snapshot;
    }

    assert_eq!(evidence.admissions.len(), call_cursor);
    assert_eq!(evidence.settlements.len(), call_cursor);
    assert_eq!(evidence.holds.len(), call_cursor);
    assert_delta_scopes(&evidence, scopes);
}

fn assert_delta_scopes(
    evidence: &owlagent_harness::testing::TestHostEvidence,
    scopes: BTreeMap<UsageId, (Vec<&RunId>, &UsageSnapshot)>,
) {
    assert_eq!(evidence.snapshots.len(), scopes.len());
    for (usage_id, (writers, final_snapshot)) in scopes {
        assert_eq!(evidence.snapshots.get(&usage_id), Some(final_snapshot));
        assert_eq!(evidence.writers.get(&usage_id), writers.last().copied());
        let offers: Vec<_> = evidence
            .offers
            .iter()
            .filter(|ack| ack.scope.usage_id == usage_id)
            .collect();
        assert_ne!(offers.len(), 0);
        let mut sequence = 0;
        let mut writer_index = 0;
        for offer in offers {
            assert_eq!(offer.after_sequence, sequence);
            assert!(offer.scope.sequence > sequence);
            while writer_index + 1 < writers.len() && &offer.writer != writers[writer_index] {
                writer_index += 1;
            }
            assert_eq!(&offer.writer, writers[writer_index]);
            sequence = offer.scope.sequence;
        }
        assert_eq!(sequence, final_snapshot.scope.sequence);
    }
}

#[tokio::test]
async fn steered_provider_tools_settle_after_a_cold_waiting_claim() {
    timeout(DEADLINE, Box::pin(deferred_spine())).await.unwrap();
}

#[expect(
    clippy::too_many_lines,
    reason = "one transcript crosses the live stream and cold-resume boundary"
)]
async fn deferred_spine() {
    let (interrupted, abort) = Reply::text("prefix to interrupt", 11).held();
    let (deferred, release) = Reply::message("waiting prefix", &[
        ("write", json!({})),
        ("ask_user_question", json!({"question":"Pick one","options":["One","Two"],"min_selections":1,"max_selections":1})),
        ("client_receipt", json!({})),
    ], 51).held();
    let (export, uri) = object_export().await;
    let (model, server) = loopback(vec![
        interrupted,
        Reply::tools(&[("discover_tools", json!({"query":"store"}))], 21),
        Reply::tools(
            &[(
                "call_tool",
                json!({"group":"files_","name":"store","arguments":{"field":uri}}),
            )],
            31,
        ),
        Reply::text(r#"{"risk":"low","reason":"private review rationale"}"#, 41),
        deferred,
        Reply::tools(&[("answer", json!({"answer":"not confirmed"}))], 61),
        Reply::tools(&[("answer", json!({"answer":"confirmed"}))], 71),
    ])
    .await;
    let execution = Arc::new(TestExecution::default());
    let host = TestHost::new(model)
        .with_local_network()
        .with_execution(execution.clone(), true);
    let writes = Arc::new(AtomicUsize::new(0));
    let agent = tool_agent(writes.clone());
    let checkpoints = host.checkpoints();
    checkpoints.fault_next(BoundaryKind::Terminal, CutFault::Reject);
    let bindings = configure_tools(host.checkpoint_bindings().0, export.clone());
    let initial_identity = bindings.identity().clone();
    let overrides = RunOverrides {
        deferred_tools: Some(true),
        ..Default::default()
    };
    let mut stream = agent
        .run(input("initial-request"))
        .overrides(overrides.clone())
        .host(bindings)
        .stream();
    let steering = stream.steering();
    let mut receipts = Vec::new();
    let mut abort = Some(abort);
    let mut release = Some(release);
    let suspended = loop {
        match stream.next().await.unwrap() {
            RunEvent::Observation {
                observation: RunObservation::ModelTextDelta { text, .. },
                ..
            } => {
                let (mode, key, action) = match text.as_str() {
                    "prefix to interrupt" => (
                        HandoffMode::StrictPreempt,
                        "strict-input",
                        HandoffAction::CancelAttempt,
                    ),
                    "waiting prefix" => (HandoffMode::Queued, "queued-input", HandoffAction::Queue),
                    _ => panic!("unexpected provider text: {text}"),
                };
                let offer = SteeringAdmission {
                    input: input(key),
                    submission_id: SubmissionId::new(key),
                    mode,
                };
                let receipt = steering
                    .submit(offer, SteeringOptions::default(), |record| {
                        checkpoints.accept_steering(&initial_identity, record)
                    })
                    .await
                    .unwrap();
                assert_eq!(receipt.action, action);
                if mode == HandoffMode::StrictPreempt {
                    drop(abort.take().unwrap());
                } else {
                    release.take().unwrap().send(()).unwrap();
                }
                receipts.push(receipt);
            }
            RunEvent::Result(event) => break event.result,
            RunEvent::Observation { .. } => (),
        }
    };
    assert_eq!(suspended.outcome.disposition(), &RunDisposition::Suspended);
    assert_eq!(writes.load(Ordering::SeqCst), 0);
    let [strict, queued] = receipts.as_slice() else {
        panic!("both handoffs reach the live stream")
    };
    assert_eq!(
        steering.delivery(&strict.input.source, &strict.submission_id),
        DeliveryEvidence::Incorporated(strict.clone())
    );
    assert_eq!(
        steering.delivery(&queued.input.source, &queued.submission_id),
        DeliveryEvidence::Pending(queued.clone())
    );
    let open = checkpoints.head(&initial_identity.history).unwrap();
    assert_eq!(open.kind(), BoundaryKind::Waiting);
    let cold: Arc<CheckpointCandidate> =
        Arc::new(serde_json::from_slice(&serde_json::to_vec(&*open).unwrap()).unwrap());
    let resume = RestoreRequest {
        deferred: Some(feedback(&cold)),
        ..RestoreRequest::new(cold.clone())
    };
    assert!(open.state().deferred.as_ref().unwrap().accepted.is_none());
    checkpoints.fault_next(BoundaryKind::Waiting, CutFault::LoseAck);
    let resumed = agent
        .resume(resume.clone())
        .overrides(overrides.clone())
        .host(configure_tools(
            host.successor_bindings(&cold).unwrap().0,
            export.clone(),
        ))
        .stream();
    let steer_after_restore = resumed.steering();
    let result = resumed.collect().await.unwrap();
    assert_eq!(
        result.outcome.disposition(),
        &RunDisposition::Completed,
        "{:?}",
        execution.events()
    );
    assert_eq!(result.output.as_deref(), Some("confirmed"));
    assert_ne!(result.outcome.identity().run_id, initial_identity.run_id);
    assert_eq!(
        steer_after_restore.delivery(&queued.input.source, &queued.submission_id),
        DeliveryEvidence::Incorporated(queued.clone())
    );
    let accepted = checkpoints
        .retained()
        .into_iter()
        .find(|cut| {
            cut.kind() == BoundaryKind::Waiting && cut.run_id() == &result.outcome.identity().run_id
        })
        .unwrap();
    assert_eq!(accepted.predecessor_cut_id(), Some(open.cut_id()));
    assert_eq!(
        accepted
            .state()
            .deferred
            .as_ref()
            .unwrap()
            .accepted
            .as_ref()
            .unwrap()
            .len(),
        3
    );
    let duplicate = agent
        .resume(resume)
        .overrides(overrides)
        .host(configure_tools(
            host.successor_bindings(&cold).unwrap().0,
            export,
        ))
        .await
        .unwrap();
    assert!(
        matches!(duplicate.outcome.disposition(), RunDisposition::Failed(error) if error.code == "deferred_claim_observed"),
        "{:?}",
        duplicate.outcome.disposition()
    );
    assert_eq!(checkpoints.deferred_claims(), 1);
    assert_eq!(writes.load(Ordering::SeqCst), 1);
    let events = execution.events();
    let operations: Vec<_> = events
        .iter()
        .filter_map(|event| match event {
            ExecutionEvent::Gate(operation) => Some(operation.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(operations.len(), 2);
    assert_eq!(
        events
            .iter()
            .filter_map(|event| match event {
                ExecutionEvent::Record(operation) => Some(operation.clone()),
                _ => None,
            })
            .collect::<Vec<_>>(),
        operations
    );
    let resumed_id = &result.outcome.identity().run_id;
    let lineage = &initial_identity.history.lineage_id;
    assert_accounting(
        &host,
        &[
            ExpectedRun {
                writer: &initial_identity.run_id,
                lineage,
                usage: &suspended.usage,
                snapshot: &suspended.usage_snapshot,
                pending: &suspended.pending_usage,
                resumed_from: 0,
                calls: &[
                    ExpectedCall {
                        reason: NewGenerationReason::Primary,
                        source: Primary,
                        tool: None,
                        input_tokens: 11,
                        output_tokens: 0,
                        valuation: Valuation::NotReached,
                        reconciled: true,
                    },
                    ExpectedCall {
                        reason: NewGenerationReason::Primary,
                        source: Primary,
                        tool: None,
                        input_tokens: 21,
                        output_tokens: 2,
                        valuation: Valuation::Disabled,
                        reconciled: false,
                    },
                    ExpectedCall {
                        reason: NewGenerationReason::Primary,
                        source: Primary,
                        tool: None,
                        input_tokens: 31,
                        output_tokens: 2,
                        valuation: Valuation::Disabled,
                        reconciled: false,
                    },
                    ExpectedCall {
                        reason: NewGenerationReason::Review,
                        source: Review,
                        tool: Some(&["call-0", "forwarded-target"]),
                        input_tokens: 41,
                        output_tokens: 2,
                        valuation: Valuation::Disabled,
                        reconciled: false,
                    },
                    ExpectedCall {
                        reason: NewGenerationReason::Primary,
                        source: Primary,
                        tool: None,
                        input_tokens: 51,
                        output_tokens: 2,
                        valuation: Valuation::Disabled,
                        reconciled: false,
                    },
                ],
            },
            ExpectedRun {
                writer: resumed_id,
                lineage,
                usage: &result.usage,
                snapshot: &result.usage_snapshot,
                pending: &result.pending_usage,
                resumed_from: 0,
                calls: &[
                    ExpectedCall {
                        reason: NewGenerationReason::Primary,
                        source: Primary,
                        tool: None,
                        input_tokens: 61,
                        output_tokens: 2,
                        valuation: Valuation::Disabled,
                        reconciled: false,
                    },
                    ExpectedCall {
                        reason: NewGenerationReason::OutputRetry,
                        source: Primary,
                        tool: None,
                        input_tokens: 71,
                        output_tokens: 2,
                        valuation: Valuation::Disabled,
                        reconciled: false,
                    },
                ],
            },
        ],
    );
    let wire = server.await.unwrap();
    let [
        first,
        replacement,
        discovered,
        review,
        after_store,
        after_feedback,
        retry,
    ] = &wire[..]
    else {
        panic!("exactly seven wire requests")
    };
    let system = first["system"].to_string();
    assert!(system.contains("stable instruction") && system.contains("dynamic instruction"));
    assert!(system.contains("cache_control"));
    assert!(
        first["messages"]
            .to_string()
            .contains("Selected fixture skill contents")
    );
    assert!(
        first["tools"]
            .as_array()
            .unwrap()
            .iter()
            .any(|tool| tool["name"] == "discover_tools")
    );
    assert!(replacement["messages"].to_string().contains("strict-input"));
    assert!(
        discovered["messages"]
            .to_string()
            .contains("files_u__store")
    );
    assert!(review["tools"].is_null());
    assert!(
        after_store["messages"]
            .to_string()
            .contains("attachment-stored")
    );
    let continuation = after_feedback["messages"].to_string();
    assert_eq!(continuation.matches("queued-input").count(), 1);
    assert!(
        continuation.find("approved-write-settled").unwrap()
            < continuation.find("queued-input").unwrap()
    );
    assert!(continuation.contains("client-settled"));
    assert!(retry["messages"].to_string().contains("not confirmed"));
    let wire = serde_json::to_string(&wire).unwrap();
    assert!(!wire.contains(ENCODED) && !wire.contains("private review rationale"));
}

#[derive(Debug, Eq, PartialEq, serde::Deserialize, serde::Serialize)]
struct SpineVerdict {
    summary: String,
    approved: bool,
}

fn responses_agent(jobs: Arc<Mutex<Vec<Arc<Notify>>>>) -> Agent<(), SpineVerdict> {
    let mut audit = ToolDeclaration::new("audit_job", json!({"type":"object"}));
    audit.ordering = OrderingPolicy::Independent;
    audit.transferable = true;
    audit.release_after = Some(Duration::ZERO);
    let audit = Tool::raw_standalone(
        audit,
        Ok::<Value, _>,
        None,
        move |_, _| {
            let release = Arc::new(Notify::new());
            jobs.lock().unwrap().push(release.clone());
            Box::pin(async move {
                release.notified().await;
                Ok(())
            })
        },
        |()| Ok(vec![Content::Text("background-audit-complete".into())]),
    );
    let contract = OutputContract::new(
        OutputSchema::Json(json!({
            "type": "object",
            "properties": {
                "summary": {"type": "string"},
                "approved": {"type": "boolean"}
            },
            "required": ["summary", "approved"],
            "additionalProperties": false
        })),
        |candidate| match candidate {
            OutputCandidate::Json(value) => serde_json::from_value::<SpineVerdict>(value)
                .map_err(|_| failure("invalid_verdict_json")),
            _ => panic!("expected native JSON output"),
        },
        |verdict| {
            if verdict.approved && !verdict.summary.is_empty() {
                Ok(())
            } else {
                Err(failure("verdict_not_approved"))
            }
        },
        |verdict| Some(serde_json::to_value(verdict).unwrap()),
    );
    let pricing = ModelCostPolicy::VersionedCustom {
        revision: "spine-tariff".into(),
        evaluate: Arc::new(|input| ModelCostQuote::Applied {
            amount: input
                .usage
                .input_tokens
                .unwrap_or_default()
                .saturating_add(input.usage.output_tokens.unwrap_or_default())
                .to_string()
                .parse()
                .unwrap(),
            currency: CurrencyCode::USD,
            provenance: PricingProvenance::Policy {
                id: "spine-tariff".into(),
            },
            matched_rule_id: "per-token".into(),
        }),
    };
    AgentBuilder::new("responses-spine")
        .instructions("authored responses spine instruction")
        .output(contract)
        .max_output_retries(1)
        .pricing(pricing)
        .tool(audit)
        .build()
        .unwrap()
}

fn retained_execution_id(messages: &[Message]) -> owlagent_core::ExecutionId {
    messages
        .iter()
        .filter_map(|message| match message {
            Message::Request(request) => Some(&request.parts),
            Message::Response(_) => None,
        })
        .flatten()
        .find_map(|part| match part {
            RequestPart::ToolReturn(reply) => match &reply.disposition {
                CallDisposition::Retained { execution_id } => Some(execution_id.clone()),
                _ => None,
            },
            _ => None,
        })
        .expect("retained execution receipt in history")
}

async fn decode_passive_child(store: &dyn StateBlobStore, entry: &PortableState) -> PassiveChild {
    let payload = match &entry.payload {
        BytesValue::Inline(bytes) => bytes.clone(),
        BytesValue::Ref(reference) => store.load(reference).await.unwrap(),
    };
    serde_json::from_slice(&payload).unwrap()
}

async fn seed_parent_with_child(
    host: &TestHost,
    profile: owlagent_model::ModelProfile,
    child_cut: &CheckpointCandidate,
    verbose_prefix: &str,
) -> (Arc<CheckpointCandidate>, PinId) {
    let store = host.checkpoints().blobs();
    let seed_pin = PinId::new("owlagent.checkpoint:parent-seed");
    let mut encoded_child = PassiveChild {
        state: child_cut.state().clone(),
        incorporated_inputs: child_cut.incorporated_inputs().to_vec(),
    }
    .encode()
    .unwrap();
    let BytesValue::Inline(child_bytes) = encoded_child.payload else {
        panic!("inline passive child codec");
    };
    encoded_child.payload = BytesValue::Ref(store.put(&seed_pin, child_bytes).await.unwrap());

    let seed_input = RunInput {
        key: InputKey {
            source: InputSource::new("spine"),
            input_id: InputId::new("parent-seed"),
        },
        content: vec![Content::Text(verbose_prefix.into())],
    };
    let scope = HistoryScope {
        thread_id: ThreadId::new("parent-spine-thread"),
        lineage_id: LineageId::new("parent-spine-lineage"),
    };
    let history = CanonicalHistory {
        scope: scope.clone(),
        messages: vec![Message::Request(ModelRequest {
            parts: vec![RequestPart::UserInput {
                input: seed_input.key.clone(),
                content: seed_input.content,
                annotations: BTreeMap::new(),
            }],
            annotations: BTreeMap::new(),
        })],
    };
    let mut state = HarnessState::new(
        history,
        profile,
        Frontier::ReadyForModel {
            reason: NextModel::Primary,
        },
    );
    state.compatibility = Some(CheckpointCompatibility {
        definition: "fixture-definition".into(),
        output: "fixture-output".into(),
    });
    state.children.push(encoded_child);

    let selection = host.initial_checkpoint_selection(&scope).unwrap();
    let cut = Arc::new(
        CheckpointCandidate::new(
            CutId::new("parent-seed"),
            &selection,
            1,
            0,
            state,
            vec![seed_input.key],
        )
        .unwrap(),
    );
    store.pin(&seed_pin, cut.refs()).await.unwrap();
    assert!(matches!(
        host.publish(cut.clone()).await,
        Publication::Committed(_)
    ));
    (cut, seed_pin)
}

#[tokio::test]
async fn compacted_responses_lineage_sweeps_blobs_and_forks_settled_passive_children() {
    timeout(DEADLINE, Box::pin(compaction_and_fork_spine()))
        .await
        .unwrap();
}

#[expect(
    clippy::too_many_lines,
    reason = "one end-to-end spine crosses background runner fencing, compaction, blob sweep, and cross-store fork"
)]
async fn compaction_and_fork_spine() {
    let verbose_prefix = "Historical architectural decision record. ".repeat(24);
    let summary_text = "Condensed historical decision record.";
    let (model, server) = responses_loopback(vec![
        Reply::responses_tool("audit_job", &json!({}), "secret-child-reasoning", 12, 3),
        Reply::responses_json(
            &json!({"summary":"child-running","approved":true}),
            None,
            14,
            4,
        ),
        Reply::responses_json(
            &json!({"summary":"child-settled","approved":true}),
            None,
            16,
            4,
        ),
        Reply::responses_tool(
            "audit_job",
            &json!({}),
            "secret-retired-prefix-reasoning",
            22,
            5,
        ),
        Reply::responses_json(&json!({"summary":"phase-one","approved":true}), None, 24, 5),
        Reply::responses_context_exhausted(32),
        Reply::responses_context_exhausted(36),
        Reply::responses_text(summary_text, None, 42, 6),
        Reply::responses_json(
            &json!({"summary":"unapproved-draft","approved":false}),
            None,
            26,
            5,
        ),
        Reply::responses_json(
            &json!({"summary":"spine-compacted","approved":true}),
            Some("secret-active-parent-reasoning"),
            28,
            5,
        ),
        Reply::responses_json(
            &json!({"summary":"fork-confirmed","approved":true}),
            None,
            30,
            5,
        ),
    ])
    .await;

    let execution = Arc::new(TestExecution::default());
    let source_host = TestHost::new(model.clone())
        .with_local_network()
        .with_execution(execution.clone(), true);
    let source_store = source_host.checkpoints().blobs();
    let jobs = Arc::new(Mutex::new(Vec::<Arc<Notify>>::new()));
    let agent = responses_agent(jobs.clone());

    // 1. Produce a real passive child continuation with an externalized blob and a settled retained receipt.
    let child_run_1 = agent
        .run(input("child-start"))
        .host(source_host.checkpoint_bindings().0)
        .await
        .unwrap();
    assert_eq!(
        child_run_1.outcome.disposition(),
        &RunDisposition::Completed
    );
    let child_open_cut = child_run_1.checkpoint.latest_candidate().unwrap();
    assert_eq!(
        child_open_cut.state().execution.entries[0].owner,
        ExecutionOwner::Runtime
    );
    let child_exec = retained_execution_id(&child_open_cut.state().history.messages);

    let premature_target = ForkTarget::allocate();
    let premature_selection = source_host
        .initial_checkpoint_selection(&premature_target.scope)
        .unwrap();
    let premature_fork = child_open_cut
        .fork(
            &premature_target,
            &premature_selection,
            ForkStores {
                source: Some(source_store.as_ref()),
                target: Some(source_store.as_ref()),
                rebind_namespace: None,
                verify_external_settlement: None,
            },
            Instant::now() + DEADLINE,
        )
        .await;
    assert_eq!(
        premature_fork.err().unwrap().code,
        "checkpoint_fork_invalid"
    );

    jobs.lock().unwrap()[0].notify_one();
    let child_control = ExecutionControl {
        caller: child_run_1.outcome.identity().clone(),
        execution: child_exec.clone(),
    };
    assert_eq!(
        execution
            .wait(&child_control, Instant::now() + DEADLINE)
            .await
            .unwrap(),
        ExecutionStatus::Succeeded
    );

    let child_run_2 = agent
        .resume(RestoreRequest {
            resume_usage: true,
            input: Some(input("child-settle")),
            ..RestoreRequest::new(child_open_cut.clone())
        })
        .host(source_host.successor_bindings(&child_open_cut).unwrap().0)
        .await
        .unwrap();
    assert_eq!(
        child_run_2.outcome.disposition(),
        &RunDisposition::Completed
    );
    let child_settled_cut = child_run_2.checkpoint.latest_candidate().unwrap();
    assert_eq!(
        child_settled_cut.state().execution.entries[0].owner,
        ExecutionOwner::Settled
    );

    // 2. Seed parent lineage with the settled passive child, then generate a prefix with its own blob & active runner.
    let (parent_seed, seed_pin) = seed_parent_with_child(
        &source_host,
        model.profile().clone(),
        &child_settled_cut,
        &verbose_prefix,
    )
    .await;

    let parent_run_1 = agent
        .resume(RestoreRequest::new(parent_seed.clone()))
        .host(source_host.successor_bindings(&parent_seed).unwrap().0)
        .await
        .unwrap();
    assert_eq!(
        parent_run_1.outcome.disposition(),
        &RunDisposition::Completed
    );
    let parent_cut_1 = parent_run_1.checkpoint.latest_candidate().unwrap();
    let parent_exec = retained_execution_id(&parent_cut_1.state().history.messages);
    let retired_prefix_blob = parent_cut_1
        .state()
        .history
        .messages
        .iter()
        .filter_map(|message| match message {
            Message::Response(response) => Some(&response.parts),
            Message::Request(_) => None,
        })
        .flatten()
        .find_map(|part| match part {
            owlagent_core::ResponsePart::PrivateReasoning(reasoning) => match &reasoning.payload {
                BytesValue::Ref(reference) => Some(reference.clone()),
                BytesValue::Inline(_) => None,
            },
            _ => None,
        })
        .expect("externalized private reasoning blob in parent prefix");
    assert!(
        std::str::from_utf8(&source_store.load(&retired_prefix_blob).await.unwrap())
            .unwrap()
            .contains("secret-retired-prefix-reasoning")
    );

    // 3. Active runner fence blocks compaction while the background runner covering the prefix is still active.
    let compaction = CompactionBinding {
        summary_timeout: Some(DEADLINE),
        ..Default::default()
    };
    let parent_run_2 = agent
        .resume(RestoreRequest {
            resume_usage: true,
            input: Some(input("parent-overflow")),
            ..RestoreRequest::new(parent_cut_1.clone())
        })
        .host(
            source_host
                .successor_bindings(&parent_cut_1)
                .unwrap()
                .0
                .with_compaction(compaction.clone()),
        )
        .await
        .unwrap();
    assert!(
        matches!(
            parent_run_2.outcome.disposition(),
            RunDisposition::Failed(error) if error.code == "context_compaction_runner_busy"
        ),
        "{:?}",
        parent_run_2.outcome.disposition()
    );
    let parent_fenced_cut = parent_run_2.checkpoint.latest_candidate().unwrap();
    assert_eq!(parent_fenced_cut.state().retired, []);

    // Settle the parent runner, then verify atomic provider compaction, output retry, and final contract acceptance.
    jobs.lock().unwrap()[1].notify_one();
    let parent_control = ExecutionControl {
        caller: parent_run_1.outcome.identity().clone(),
        execution: parent_exec,
    };
    assert_eq!(
        execution
            .wait(&parent_control, Instant::now() + DEADLINE)
            .await
            .unwrap(),
        ExecutionStatus::Succeeded
    );

    let mut stream = agent
        .resume(RestoreRequest {
            resume_usage: true,
            input: Some(input("parent-compact-now")),
            ..RestoreRequest::new(parent_fenced_cut.clone())
        })
        .host(
            source_host
                .successor_bindings(&parent_fenced_cut)
                .unwrap()
                .0
                .with_compaction(compaction),
        )
        .stream();
    let mut saw_summary = false;
    let mut patch_dispositions = Vec::new();
    let mut parent_run_3 = None;
    while let Some(event) = stream.next().await {
        match event {
            RunEvent::Observation {
                observation: RunObservation::SummaryCompleted,
                ..
            } => saw_summary = true,
            RunEvent::Observation {
                observation: RunObservation::PatchDisposition { disposition, .. },
                ..
            } => patch_dispositions.push(disposition),
            RunEvent::Observation {
                observation: RunObservation::UsageReport(report),
                ..
            } => assert!(report.gap.is_none()),
            RunEvent::Result(event) => parent_run_3 = Some(event.result),
            RunEvent::Observation { .. } => (),
        }
    }
    let parent_run_3 = parent_run_3.unwrap();
    assert!(saw_summary);
    assert_eq!(patch_dispositions, [PatchStatus::Applied]);
    assert_eq!(
        parent_run_3.outcome.disposition(),
        &RunDisposition::Completed
    );
    assert_eq!(
        parent_run_3.output,
        Some(SpineVerdict {
            summary: "spine-compacted".into(),
            approved: true,
        })
    );
    assert_eq!(
        parent_run_3.public_view,
        Some(json!({"summary":"spine-compacted","approved":true}))
    );

    let parent_final_cut = parent_run_3.checkpoint.latest_candidate().unwrap();
    assert_eq!(parent_final_cut.state().retired.len(), 2);
    assert_eq!(
        parent_final_cut
            .state()
            .context
            .as_ref()
            .unwrap()
            .receipts
            .len(),
        1
    );

    // 4. Verify blob closure & sweep: retiring superseded cuts sweeps the compacted prefix blob while keeping active parent + child blobs.
    assert!(!parent_final_cut.refs().contains(&retired_prefix_blob));
    source_store.release_pin(&seed_pin).await.unwrap();
    for retained in source_host.checkpoints().retained() {
        if retained.cut_id() != parent_final_cut.cut_id() {
            let pin = PinId::new(format!(
                "owlagent.checkpoint:{}",
                retained.cut_id().as_str()
            ));
            source_store.release_pin(&pin).await.unwrap();
        }
    }
    assert!(source_store.sweep_unreferenced().await.unwrap() >= 1);
    assert_eq!(
        source_store.load(&retired_prefix_blob).await,
        Err(StoreError::Unavailable)
    );
    for active_ref in parent_final_cut.refs() {
        assert!(source_store.load(active_ref).await.is_ok());
    }

    // 5. Fork across isolated stores: verify settled passive-child receipt validation, cross-scope blob reauthorization, and target execution.
    let target_host = TestHost::new(model)
        .with_local_network()
        .with_execution(Arc::new(TestExecution::default()), true);
    let target_store = target_host.checkpoints().blobs();
    let fork_target = ForkTarget::allocate();
    let fork_writer = target_host
        .initial_checkpoint_selection(&fork_target.scope)
        .unwrap();
    let forked_cut = Arc::new(
        parent_final_cut
            .fork(
                &fork_target,
                &fork_writer,
                ForkStores {
                    source: Some(source_store.as_ref()),
                    target: Some(target_store.as_ref()),
                    rebind_namespace: None,
                    verify_external_settlement: None,
                },
                Instant::now() + DEADLINE,
            )
            .await
            .unwrap(),
    );
    assert_eq!(forked_cut.state().history.scope, fork_target.scope);
    assert_eq!(forked_cut.state().execution, ExecutionState::default());
    assert_eq!(forked_cut.state().retired, parent_final_cut.state().retired);
    assert_eq!(forked_cut.refs().len(), parent_final_cut.refs().len());
    for old_ref in parent_final_cut.refs() {
        assert_eq!(
            target_store.load(old_ref).await,
            Err(StoreError::InvalidRef)
        );
    }
    for new_ref in forked_cut.refs() {
        assert!(target_store.load(new_ref).await.is_ok());
        assert_eq!(
            source_store.load(new_ref).await,
            Err(StoreError::InvalidRef)
        );
    }

    let forked_child =
        decode_passive_child(target_store.as_ref(), &forked_cut.state().children[0]).await;
    assert_ne!(
        forked_child.state.history.scope,
        child_settled_cut.state().history.scope
    );
    assert_ne!(forked_child.state.history.scope, fork_target.scope);
    assert_eq!(forked_child.state.execution, ExecutionState::default());
    assert_eq!(
        retained_execution_id(&forked_child.state.history.messages),
        child_exec
    );
    assert_eq!(forked_cut.state().children[0].refs.len(), 1);
    assert!(
        std::str::from_utf8(
            &target_store
                .load(&forked_cut.state().children[0].refs[0])
                .await
                .unwrap()
        )
        .unwrap()
        .contains("secret-child-reasoning")
    );

    assert!(matches!(
        target_host.publish(forked_cut.clone()).await,
        Publication::Committed(_)
    ));
    let forked_run = agent
        .resume(RestoreRequest {
            input: Some(input("forked-followup")),
            ..RestoreRequest::new(forked_cut.clone())
        })
        .host(target_host.successor_bindings(&forked_cut).unwrap().0)
        .await
        .unwrap();
    assert_eq!(forked_run.outcome.disposition(), &RunDisposition::Completed);
    assert_eq!(
        forked_run.output,
        Some(SpineVerdict {
            summary: "fork-confirmed".into(),
            approved: true,
        })
    );

    // 6. Reconcile per-call accounting across primary, compaction summary, recovery, output retry, and cross-run usage handoffs.
    let child_lineage = &child_run_1.outcome.identity().history.lineage_id;
    let parent_lineage = &parent_seed.state().history.scope.lineage_id;
    assert_accounting(
        &source_host,
        &[
            ExpectedRun {
                writer: &child_run_1.outcome.identity().run_id,
                lineage: child_lineage,
                usage: &child_run_1.usage,
                snapshot: &child_run_1.usage_snapshot,
                pending: &child_run_1.pending_usage,
                resumed_from: 0,
                calls: &[
                    ExpectedCall {
                        reason: NewGenerationReason::Primary,
                        source: Primary,
                        tool: None,
                        input_tokens: 12,
                        output_tokens: 3,
                        valuation: Valuation::Priced,
                        reconciled: false,
                    },
                    ExpectedCall {
                        reason: NewGenerationReason::Primary,
                        source: Primary,
                        tool: None,
                        input_tokens: 14,
                        output_tokens: 4,
                        valuation: Valuation::Priced,
                        reconciled: false,
                    },
                ],
            },
            ExpectedRun {
                writer: &child_run_2.outcome.identity().run_id,
                lineage: child_lineage,
                usage: &child_run_2.usage,
                snapshot: &child_run_2.usage_snapshot,
                pending: &child_run_2.pending_usage,
                resumed_from: 2,
                calls: &[ExpectedCall {
                    reason: NewGenerationReason::Primary,
                    source: Primary,
                    tool: None,
                    input_tokens: 16,
                    output_tokens: 4,
                    valuation: Valuation::Priced,
                    reconciled: false,
                }],
            },
            ExpectedRun {
                writer: &parent_run_1.outcome.identity().run_id,
                lineage: parent_lineage,
                usage: &parent_run_1.usage,
                snapshot: &parent_run_1.usage_snapshot,
                pending: &parent_run_1.pending_usage,
                resumed_from: 0,
                calls: &[
                    ExpectedCall {
                        reason: NewGenerationReason::Primary,
                        source: Primary,
                        tool: None,
                        input_tokens: 22,
                        output_tokens: 5,
                        valuation: Valuation::Priced,
                        reconciled: false,
                    },
                    ExpectedCall {
                        reason: NewGenerationReason::Primary,
                        source: Primary,
                        tool: None,
                        input_tokens: 24,
                        output_tokens: 5,
                        valuation: Valuation::Priced,
                        reconciled: false,
                    },
                ],
            },
            ExpectedRun {
                writer: &parent_run_2.outcome.identity().run_id,
                lineage: parent_lineage,
                usage: &parent_run_2.usage,
                snapshot: &parent_run_2.usage_snapshot,
                pending: &parent_run_2.pending_usage,
                resumed_from: 2,
                calls: &[ExpectedCall {
                    reason: NewGenerationReason::Primary,
                    source: Primary,
                    tool: None,
                    input_tokens: 32,
                    output_tokens: 0,
                    valuation: Valuation::NotReached,
                    reconciled: false,
                }],
            },
            ExpectedRun {
                writer: &parent_run_3.outcome.identity().run_id,
                lineage: parent_lineage,
                usage: &parent_run_3.usage,
                snapshot: &parent_run_3.usage_snapshot,
                pending: &parent_run_3.pending_usage,
                resumed_from: 3,
                calls: &[
                    ExpectedCall {
                        reason: NewGenerationReason::Primary,
                        source: Primary,
                        tool: None,
                        input_tokens: 36,
                        output_tokens: 0,
                        valuation: Valuation::NotReached,
                        reconciled: false,
                    },
                    ExpectedCall {
                        reason: NewGenerationReason::Compaction,
                        source: Compaction,
                        tool: None,
                        input_tokens: 42,
                        output_tokens: 6,
                        valuation: Valuation::Priced,
                        reconciled: false,
                    },
                    ExpectedCall {
                        reason: NewGenerationReason::Recovery,
                        source: Primary,
                        tool: None,
                        input_tokens: 26,
                        output_tokens: 5,
                        valuation: Valuation::Priced,
                        reconciled: false,
                    },
                    ExpectedCall {
                        reason: NewGenerationReason::OutputRetry,
                        source: Primary,
                        tool: None,
                        input_tokens: 28,
                        output_tokens: 5,
                        valuation: Valuation::Priced,
                        reconciled: false,
                    },
                ],
            },
        ],
    );
    assert_accounting(
        &target_host,
        &[ExpectedRun {
            writer: &forked_run.outcome.identity().run_id,
            lineage: &fork_target.scope.lineage_id,
            usage: &forked_run.usage,
            snapshot: &forked_run.usage_snapshot,
            pending: &forked_run.pending_usage,
            resumed_from: 0,
            calls: &[ExpectedCall {
                reason: NewGenerationReason::Primary,
                source: Primary,
                tool: None,
                input_tokens: 30,
                output_tokens: 5,
                valuation: Valuation::Priced,
                reconciled: false,
            }],
        }],
    );

    let wire = server.await.unwrap();
    assert_eq!(wire.len(), 11);
    let summary_req = &wire[7];
    assert!(summary_req["tools"].is_null());
    let summary_input = summary_req["input"].to_string();
    assert!(summary_input.contains("Historical architectural decision record."));
    assert!(!summary_input.contains("parent-compact-now"));
    for post_compaction in &wire[8..] {
        assert_eq!(post_compaction["text"]["format"]["type"], "json_schema");
        let serialized = post_compaction["input"].to_string();
        assert!(serialized.contains(summary_text));
        assert!(!serialized.contains("Historical architectural decision record."));
        assert!(!serialized.contains("secret-retired-prefix-reasoning"));
        assert!(!serialized.contains("secret-child-reasoning"));
    }
    assert!(wire[10]["previous_response_id"].is_null());
    assert!(wire[10]["input"].to_string().contains("forked-followup"));
}
