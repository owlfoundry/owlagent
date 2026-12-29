//! Black-box coverage for opt-in capabilities, using only the embedding API.
use bytes::Bytes;
use owlagent_core::{
    BoxFuture, BytesValue, CallDisposition, Content, ErrorKind, MediaSource, Message, RequestPart,
    RequestUsage, SafeFailure, Usage, UsageUpdate, UsageUpdateMode,
};
use owlagent_harness::{
    Agent, AgentBuilder, RunInput, RunResult,
    capability::{
        Capability, CapabilityMessage, DriverAction,
        builtin::*,
        media::{ContentFilter, FileUnderstandingPolicy, MediaProjection},
    },
    checkpoint::RestoreRequest,
    composition::{OutputCandidate, OutputContract, OutputSchema},
    environment::EnvironmentFileRef,
    run::{
        RequestContext, RunBindings, RunDisposition, RunIdentity, RunOverrides, SkillContent,
        SkillLimits, SkillMetadata, SkillRef, SkillRevision, SkillSource,
    },
    testing::{TestExecution, TestHost},
    tools::{ObjectExport, PermissionMode, ReviewRequest, Risk, Tool, ToolGroup, ToolReviewer},
    web::{SearchHit, WebProvider, WebRequest},
};
use owlagent_model::{
    CancellationToken, FinishReason, PartKind, PartValue, ProviderEvent, Strictness, Support,
    ToolChoice, ToolDefinition,
    testing::{ScriptedModel, Step, fixture_profile},
};
use owlagent_storage::{
    object::{ObjectLimits, ObjectStore, ObjectStoreConfig, ObjectUri},
    reference::InMemoryObjectStore,
};
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Instant, SystemTime},
};

fn builder() -> AgentBuilder<(), String> {
    AgentBuilder::new("catalog")
        .default_dependencies(|| ())
        .unpriced()
}
fn turn(kind: PartKind, value: PartValue, reason: FinishReason) -> Vec<Step> {
    vec![
        Step::Emit(ProviderEvent::PartStart { id: 0, kind }),
        Step::Emit(ProviderEvent::PartEnd {
            id: 0,
            value: Some(value),
        }),
        Step::Emit(ProviderEvent::Usage(UsageUpdate {
            position: 1,
            mode: UsageUpdateMode::Cumulative,
            usage: RequestUsage {
                counts: Usage {
                    input_tokens: Some(60),
                    output_tokens: Some(2),
                    ..Default::default()
                },
                issues: vec![],
            },
        })),
        Step::Emit(ProviderEvent::Finished {
            reason,
            safe_detail: None,
        }),
    ]
}
fn tool(name: &str, args: &Value) -> Vec<Step> {
    turn(
        PartKind::FunctionCall {
            name: name.into(),
            provider_call_id: None,
        },
        PartValue::Arguments(args.to_string()),
        FinishReason::ToolRequest,
    )
}
fn done() -> Vec<Step> {
    turn(
        PartKind::Text,
        PartValue::Text("ok".into()),
        FinishReason::Stop,
    )
}
fn script(turns: impl IntoIterator<Item = Vec<Step>>) -> Arc<ScriptedModel> {
    Arc::new(ScriptedModel::from_steps(turns))
}
fn host(model: &Arc<ScriptedModel>) -> TestHost {
    TestHost::new(model.clone()).with_execution(Arc::new(TestExecution::default()), false)
}
async fn run(agent: &Agent<(), String>, bindings: RunBindings<'_>) -> RunResult<String> {
    let result = Box::pin(agent.run("start").host(bindings)).await.unwrap();
    assert_eq!(result.outcome.disposition(), &RunDisposition::Completed);
    result
}
fn context(model: &ScriptedModel, index: usize) -> String {
    let requests = model.received();
    let Some(Message::Request(req)) = requests[index].0.history().messages.last() else {
        panic!("missing request")
    };
    req.parts
        .iter()
        .filter_map(|p| match p {
            RequestPart::Continuation {
                reason, context, ..
            } if reason == "request_context" => match &context[..] {
                [Content::Text(s)] => Some(s.as_str()),
                _ => None,
            },
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("\n")
}
fn state(result: &RunResult<String>, c: &dyn Capability) -> Value {
    let ns = result.outcome.state().get(c.id()).unwrap();
    let BytesValue::Inline(bytes) = &ns.payload else {
        panic!("inline state")
    };
    serde_json::from_slice(bytes).unwrap()
}
fn failure() -> SafeFailure {
    SafeFailure::new(ErrorKind::ToolOrExecution, "fixture_error", "Unavailable")
}

#[tokio::test]
async fn loops_fail_before_repeat_dispatch_or_nudge_on_repeated_errors() {
    let count = Arc::new(AtomicUsize::new(0));
    let dispatch = count.clone();
    let agent = builder()
        .capability(DetectLoopsCapability {
            threshold: 2,
            action: LoopAction::Fail,
        })
        .tool_no_args("again", "Repeat", move || {
            dispatch.fetch_add(1, Ordering::SeqCst);
            async { "ok" }
        })
        .build()
        .unwrap();
    let model = script([tool("again", &json!({})), tool("again", &json!({}))]);
    let result = Box::pin(agent.run("start").host(host(&model).bindings().0))
        .await
        .unwrap();
    assert!(
        matches!(result.outcome.disposition(),RunDisposition::Failed(e) if e.code=="tool_loop_detected")
    );
    assert_eq!(count.load(Ordering::SeqCst), 1);
    let model = script([
        tool("note_read", &json!({"key":"x"})),
        tool("note_read", &json!({"key":"y"})),
        done(),
    ]);
    let proposals = Arc::new(AtomicUsize::new(0));
    let seen = proposals.clone();
    let agent = builder()
        .capability(WorkingStateCapability)
        .capability(DetectLoopsCapability {
            threshold: 2,
            action: LoopAction::Nudge,
        })
        .build()
        .unwrap();
    run(
        &agent,
        host(&model)
            .bindings()
            .0
            .with_capability_sink(Arc::new(move |_, m| {
                if matches!(m, CapabilityMessage::Proposal(DriverAction::Nudge(_))) {
                    seen.fetch_add(1, Ordering::SeqCst);
                }
            })),
    )
    .await;
    assert_eq!(proposals.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn working_state_rejects_cycles_suppresses_fresh_reminders_and_restores_only_its_namespace() {
    let agent = builder()
        .capability(WorkingStateCapability)
        .capability(ToolDiscoveryCapability {
            max_entries: 2,
            ..Default::default()
        })
        .build()
        .unwrap();
    let model = script([
        tool("task_create", &json!({"subject":"first"})),
        tool(
            "task_create",
            &json!({"subject":"second","blocked_by":["task-1"]}),
        ),
        tool(
            "task_update",
            &json!({"task_id":"task-1","blocked_by":["task-2"]}),
        ),
        tool(
            "task_update",
            &json!({"task_id":"task-1","status":"completed"}),
        ),
        tool("task_list", &json!({})),
        tool("task_delete", &json!({"task_id":"task-1"})),
        tool("note_write", &json!({"key":"color","value":"clay"})),
        tool("note_read", &json!({"key":"color"})),
        done(),
        done(),
        done(),
    ]);
    let h = host(&model);
    let result = run(&agent, h.checkpoint_bindings().0).await;
    let working = state(&result, &WorkingStateCapability);
    assert_eq!(working["tasks"]["task-2"]["blocked_by"], json!([]));
    assert!(working["tasks"].get("task-1").is_none());
    assert_eq!(working["notes"]["color"], "clay");
    assert_eq!(
        state(&result, &ToolDiscoveryCapability::default())
            .as_array()
            .unwrap()
            .len(),
        2
    );
    assert!(!context(&model, 1).contains("first"));
    assert!(context(&model, 3).contains("first"));
    assert!(context(&model, 7).contains("second"));
    assert!(!context(&model, 8).contains("clay"));
    let cut = result.checkpoint.latest_candidate().unwrap();
    let mut request = RestoreRequest::new(cut.clone());
    request.input = Some(RunInput::text("resume"));
    let next = Box::pin(
        agent
            .resume(request)
            .host(h.successor_bindings(&cut).unwrap().0),
    )
    .await
    .unwrap();
    assert_eq!(next.output.as_deref(), Some("ok"));
    assert!(context(&model, 9).contains("clay"));
    let fresh = run(&agent, h.bindings().0).await;
    assert_eq!(state(&fresh, &WorkingStateCapability)["notes"], json!({}));
    assert!(!context(&model, 10).contains("clay"));
}

#[tokio::test]
async fn handoff_folds_a_settled_prefix_and_reprojects_only_invoked_group_members() {
    let mut profile = fixture_profile();
    profile.capabilities.context_limit = Some(100);
    let model = Arc::new(
        ScriptedModel::from_steps([
            tool("list_tools", &json!({"group":"project"})),
            tool(
                "call_tool",
                &json!({"group":"project","name":"work","arguments":{}}),
            ),
            tool(
                "handoff",
                &json!({"summary":"work is settled","next_steps":["verify"]}),
            ),
            done(),
        ])
        .with_profile(profile),
    );
    let group = ToolGroup {
        name: "project".into(),
        description: "Project actions".into(),
    };
    let discovery = ToolDiscoveryCapability {
        groups: [("work".into(), group.clone()), ("unused".into(), group)].into(),
        ..Default::default()
    };
    let agent = builder()
        .capability(discovery)
        .capability(HandoffCapability::default())
        .tool_no_args("work", "Perform work", || async { "worked" })
        .tool_no_args("unused", "Unused operation", || async { "unused" })
        .build()
        .unwrap();
    let result = run(&agent, host(&model).checkpoint_bindings().0).await;
    assert!(!context(&model, 0).contains("handoff-reminder"));
    assert!(context(&model, 1).contains("handoff-reminder"));
    assert!(!context(&model, 2).contains("Previously invoked"));
    let projected = context(&model, 3);
    assert!(projected.contains("Perform work"), "{projected}");
    assert!(!projected.contains("Unused operation"));
    let state = state(&result, &ToolDiscoveryCapability::default());
    assert_eq!(state.as_array().unwrap().len(), 2);
    let cut = result.checkpoint.latest_candidate().unwrap();
    assert_eq!(cut.state().retired.len(), 2);
    let history = serde_json::to_string(&cut.state().history).unwrap();
    assert!(history.contains("work is settled"));
    assert!(!history.contains("worked"));
}

#[tokio::test]
async fn file_context_skips_guidance_already_delivered_by_file_read() {
    let root = tempfile::tempdir().unwrap();
    let guidance = "Run the tests.\nInclude examples.\n";
    std::fs::write(root.path().join("AGENTS.md"), guidance).unwrap();
    for native in [false, true] {
        let agent = builder().capability(FileContextCapability::default());
        let (agent, args) = if native {
            (
                agent.capability(owlagent_harness::environment::EnvironmentCapability::default()),
                json!({"path":"AGENTS.md"}),
            )
        } else {
            (
                agent.tool_no_args(
                    "file_read",
                    "Read guidance",
                    move || async move { guidance },
                ),
                json!({}),
            )
        };
        let model = script([tool("file_read", &args), done()]);
        let h = host(&model);
        run(
            &agent.build().unwrap(),
            h.bindings().0.with_workspace(root.path()).unwrap(),
        )
        .await;
        assert!(context(&model, 0).contains(guidance));
        assert!(!context(&model, 1).contains(guidance), "native={native}");
    }
}

#[tokio::test]
async fn context_order_byte_caps_and_file_versions_are_run_local() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    std::fs::create_dir(root.join("code")).unwrap();
    std::fs::write(root.join("code/entry.rs"), "private payload").unwrap();
    std::fs::write(root.join("AGENTS.md"), "first guidance").unwrap();
    std::fs::write(root.join("policy"), "project policy").unwrap();
    std::fs::write(root.join("large"), "x".repeat(128)).unwrap();
    let path = root.join("AGENTS.md");
    let child = root.join("later");
    let clock = Arc::new(AtomicUsize::new(0));
    let runtime = RuntimeContextCapability {
        clock: Arc::new(move || {
            time::OffsetDateTime::UNIX_EPOCH
                + time::Duration::seconds(
                    i64::try_from(clock.fetch_add(1, Ordering::SeqCst)).unwrap(),
                )
        }),
        metadata_keys: ["branch".into()].into(),
        max_bytes: 150,
        ..Default::default()
    };
    let metadata = RuntimeMetadata::from([
        ("branch".into(), "main".into()),
        ("private".into(), "hidden".into()),
    ]);
    let files = FileContextCapability {
        paths: ["policy", "large"]
            .map(|p| EnvironmentFileRef {
                alias: "workspace".into(),
                path: p.into(),
            })
            .into(),
        max_file_bytes: 32,
        ..Default::default()
    };
    let agent = builder()
        .capability(runtime.clone())
        .capability(files)
        .capability(WorkspaceOutlineCapability {
            max_depth: 2,
            max_provider_calls: 2,
            ..Default::default()
        })
        .tool_no_args("change", "Mutate test fixture", move || {
            std::fs::write(&path, "second guidance").unwrap();
            std::fs::write(&child, "new").unwrap();
            async { "changed" }
        })
        .build()
        .unwrap();
    let model = script([tool("change", &json!({})), done(), done()]);
    let h = host(&model);
    for _ in 0..2 {
        run(
            &agent,
            h.bindings()
                .0
                .with_workspace(root)
                .unwrap()
                .with_capability_input(&runtime, metadata.clone()),
        )
        .await;
    }
    let first = context(&model, 0);
    let second = context(&model, 1);
    let fresh = context(&model, 2);
    assert!(
        first.contains("1970-01-01T00:00:01Z")
            && first.contains("main")
            && !first.contains("hidden"),
        "{first}"
    );
    assert!(
        first.contains("project policy")
            && !first.contains("xxxxxxxx")
            && !first.contains("private payload")
    );
    assert!(first.find("Elapsed").unwrap() < first.find("first guidance").unwrap());
    assert!(first.find("first guidance").unwrap() < first.find("entry.rs").unwrap());
    assert!(second.contains("first guidance") && !second.contains("later"));
    assert!(fresh.contains("second guidance") && fresh.contains("later"));
}

struct FixtureSkills(Arc<AtomicUsize>);
impl SkillSource for FixtureSkills {
    fn source(&self) -> &'static str {
        "host"
    }
    fn catalog<'a>(
        &'a self,
        _: &'a RunIdentity,
        _: SkillLimits,
        _: Instant,
    ) -> BoxFuture<'a, Result<Vec<SkillMetadata>, SafeFailure>> {
        Box::pin(async {
            Ok(vec![SkillMetadata {
                reference: SkillRef {
                    source: "host".into(),
                    id: "skill-id".into(),
                    revision: SkillRevision::Revision("v1".into()),
                },
                name: "policy".into(),
                description: "How to edit".into(),
                location: None,
            }])
        })
    }
    fn read<'a>(
        &'a self,
        _: &'a RunIdentity,
        reference: &'a SkillRef,
        _: SkillLimits,
        _: Instant,
    ) -> BoxFuture<'a, Result<SkillContent, SafeFailure>> {
        Box::pin(async move {
            assert_eq!(reference.id, "skill-id");
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(SkillContent {
                reference: reference.clone(),
                text: "Review the proposed edits".into(),
            })
        })
    }
}
struct Reviewer(Arc<Mutex<Vec<String>>>);
impl ToolReviewer for Reviewer {
    fn revision(&self) -> &'static str {
        "test-review-v1"
    }
    fn review<'a>(
        &'a self,
        request: &'a ReviewRequest,
    ) -> BoxFuture<'a, Result<Risk, SafeFailure>> {
        Box::pin(async move {
            assert_eq!(request.target, "tool/native/edit");
            self.0.lock().unwrap().push("review".into());
            Ok(Risk::Low)
        })
    }
}
#[tokio::test]
async fn skill_checkpoint_requires_exact_read_before_an_external_reviewer_and_execution() {
    let events = Arc::new(Mutex::new(vec![]));
    let executed = events.clone();
    let reads = Arc::new(AtomicUsize::new(0));
    let agent = builder()
        .capability(SkillsCapability {
            rules: vec![SkillRule {
                trigger: SkillTrigger::Group("files".into()),
                skill: "policy".into(),
            }],
        })
        .capability(ToolDiscoveryCapability {
            groups: [(
                "edit".into(),
                ToolGroup {
                    name: "files".into(),
                    description: "File edits".into(),
                },
            )]
            .into(),
            ..Default::default()
        })
        .tool(
            Tool::no_args("edit", "Execute an edit", move || {
                executed.lock().unwrap().push("dispatch".into());
                async { "edited" }
            })
            .permission_mode(PermissionMode::Review),
        )
        .build()
        .unwrap();
    let edit = json!({"group":"files","name":"edit","arguments":{}});
    let model = script([
        tool("call_tool", &edit),
        tool("read_skill", &json!({"name":"policy"})),
        tool("call_tool", &edit),
        done(),
    ]);
    let bindings = host(&model)
        .bindings()
        .0
        .with_tool_reviewer(Arc::new(Reviewer(events.clone())))
        .with_request_context(RequestContext {
            skill_sources: vec![Arc::new(FixtureSkills(reads.clone()))],
            ..Default::default()
        });
    let result = run(&agent, bindings).await;
    assert!(returns(&result)[0].1.contains("before retrying"));
    assert_eq!(reads.load(Ordering::SeqCst), 1);
    assert_eq!(events.lock().unwrap().as_slice(), ["review", "dispatch"]);
}

#[tokio::test]
async fn local_skills_reject_non_catalog_paths_and_stale_bytes() {
    use owlagent_harness::run::EnvironmentSkillSource;
    use sha2::{Digest, Sha256};
    let root = tempfile::tempdir().unwrap();
    let dir = root.path().join(".agents/skills/build");
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("SKILL.md");
    std::fs::write(&path, "Build carefully").unwrap();
    let source = EnvironmentSkillSource::new("local", vec![]).with_content_digest(
        EnvironmentFileRef {
            alias: "workspace".into(),
            // The inventory key must match the mount's slash-rendered address, even on Windows.
            path: path
                .to_str()
                .unwrap()
                .replace(std::path::MAIN_SEPARATOR, "/"),
        },
        Sha256::digest("Build carefully").into(),
    );
    let model = script([
        tool("read_skill", &json!({"name":"../build"})),
        tool("read_skill", &json!({"name":"build"})),
        tool("change", &json!({})),
        tool("read_skill", &json!({"name":"build"})),
        done(),
    ]);
    let agent = builder()
        .capability(SkillsCapability::default())
        .tool_no_args("change", "Change the file", move || {
            std::fs::write(&path, "changed payload").unwrap();
            async { "changed" }
        })
        .build()
        .unwrap();
    let bindings = host(&model)
        .bindings()
        .0
        .with_workspace(root.path())
        .unwrap()
        .with_request_context(RequestContext {
            environment_skills: vec![Arc::new(source)],
            ..Default::default()
        });
    let result = run(&agent, bindings).await;
    let replies = returns(&result);
    assert!(matches!(replies[0].0, CallDisposition::Failed(_)));
    assert_eq!(replies[1].0, CallDisposition::Returned);
    assert!(replies[1].1.contains("Build carefully"));
    assert!(matches!(replies[3].0, CallDisposition::Failed(_)));
    assert!(!replies[3].1.contains("changed payload"));
}
fn returns(result: &RunResult<String>) -> Vec<(CallDisposition, String)> {
    let cut = result.checkpoint.latest_candidate().unwrap();
    cut.state()
        .history
        .messages
        .iter()
        .filter_map(|m| match m {
            Message::Request(r) => Some(&r.parts),
            Message::Response(_) => None,
        })
        .flatten()
        .filter_map(|p| match p {
            RequestPart::ToolReturn(t) => Some((
                t.disposition.clone(),
                serde_json::to_string(&t.content).unwrap(),
            )),
            _ => None,
        })
        .collect()
}

struct LocalWeb(Arc<AtomicUsize>);
impl WebProvider for LocalWeb {
    fn source(&self) -> &'static str {
        "test-web"
    }
    fn search_endpoint(&self) -> Option<&str> {
        Some("https://search.example/")
    }
    fn allows(&self, url: &url::Url) -> bool {
        url.host_str() == Some("search.example")
    }
    fn search<'a>(
        &'a self,
        q: &'a str,
        _: &'a WebRequest<'_>,
    ) -> BoxFuture<'a, Result<Vec<SearchHit>, SafeFailure>> {
        Box::pin(async move {
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(vec![SearchHit {
                title: q.into(),
                url: "https://example.org/".into(),
                snippet: "result".into(),
            }])
        })
    }
}
#[tokio::test]
async fn native_web_and_images_are_gated_by_host_and_route_with_local_search_fallback() {
    let local = Arc::new(AtomicUsize::new(0));
    let provider: Arc<dyn WebProvider> = Arc::new(LocalWeb(local.clone()));
    let agent = builder()
        .capability(WebCapability)
        .capability(NativeImageGenerationCapability)
        .build()
        .unwrap();
    let mut profile = fixture_profile();
    profile.capabilities.native_tools = Support::Yes;
    profile.capabilities.native_tool_kinds = Some(
        [
            "google_search".into(),
            "url_context".into(),
            "image_generation".into(),
        ]
        .into(),
    );
    let model = Arc::new(
        ScriptedModel::from_steps([
            done(),
            tool("web_search", &json!({"query":"sample"})),
            done(),
            done(),
        ])
        .with_profile(profile),
    );
    let h = host(&model);
    let base = || {
        h.bindings()
            .0
            .with_capability_input(&WebCapability, provider.clone())
            .allow_native_tool("image_generation")
    };
    let native = || {
        base()
            .allow_native_tool("google_search")
            .allow_native_tool("url_context")
    };
    run(&agent, native()).await;
    let fallback = run(&agent, base()).await;
    assert_eq!(local.load(Ordering::SeqCst), 1);
    assert!(returns(&fallback)[0].1.contains("test-web"));
    let mut overrides = RunOverrides::default();
    overrides.limits.allowed_hosts = Some(std::collections::BTreeSet::new());
    let restricted = Box::pin(agent.run("restricted").overrides(overrides).host(native()))
        .await
        .unwrap();
    assert_eq!(restricted.output.as_deref(), Some("ok"));
    let requests = model.received();
    let tools = |index: usize| {
        requests[index]
            .0
            .tools()
            .iter()
            .map(ToolDefinition::name)
            .collect::<Vec<_>>()
    };
    assert_eq!(
        tools(0),
        ["image_generation", "google_search", "url_context"]
    );
    assert!(context(&model, 0).contains("confirmed saved"));
    assert_eq!(tools(1), ["web_search", "image_generation"]);
    assert_eq!(tools(3), ["image_generation"]);
}

#[tokio::test]
async fn native_web_selection_tracks_the_serving_route_after_rejection() {
    use owlagent_harness::run::{EgressPolicy, ModelBinding, ModelRequirements};
    use owlagent_model::{DispatchDisposition, DispatchError, Rejection, testing::Turn};

    let mut primary = fixture_profile();
    primary.capabilities.native_tools = Support::Yes;
    primary.capabilities.native_tool_kinds = Some(["web_search".into()].into());
    let mut backup = primary.clone();
    backup.route.model_id = "backup".into();
    backup.route.origin.model = Some("backup".into());
    backup.capabilities.native_tool_kinds = Some(["google_search".into()].into());
    let first = Arc::new(
        ScriptedModel::new([Turn::Reject(DispatchError::new(
            SafeFailure::new(ErrorKind::ModelOrTransport, "unavailable", "Rejected"),
            DispatchDisposition::Rejected(Rejection::Availability),
        ))])
        .with_profile(primary),
    );
    let serving = Arc::new(ScriptedModel::from_steps([done()]).with_profile(backup));
    let fallback = ModelBinding::new(serving.clone(), EgressPolicy::LocalOnly);
    let agent = builder()
        .model_requirements(ModelRequirements {
            allowed_overrides: [fallback.default_selector()].into(),
            ..Default::default()
        })
        .capability(WebCapability)
        .build()
        .unwrap();
    run(
        &agent,
        host(&first)
            .bindings()
            .0
            .with_fallback_model(fallback)
            .allow_native_tool("web_search")
            .allow_native_tool("google_search"),
    )
    .await;
    for (model, expected) in [(first, "web_search"), (serving, "google_search")] {
        let requests = model.received();
        assert_eq!(requests.len(), 1);
        assert!(
            matches!(requests[0].0.tools(), [ToolDefinition::Native { kind, .. }] if kind == expected)
        );
    }
}

#[tokio::test]
async fn subscription_fallback_uses_the_next_account_only_before_dispatch() {
    use owlagent_harness::run::{EgressPolicy, ModelBinding, ModelRequirements};
    use owlagent_model::{
        DispatchDisposition, DispatchError, PrimaryFailureCause, PrimaryFailureKind, testing::Turn,
    };

    for (family, cause, dispatch, eligible) in [
        (
            "codex",
            PrimaryFailureCause::http(401, PrimaryFailureKind::Auth),
            DispatchDisposition::NeverStarted,
            true,
        ),
        (
            "codex",
            PrimaryFailureCause::http(429, PrimaryFailureKind::Quota),
            DispatchDisposition::NeverStarted,
            true,
        ),
        (
            "codex",
            PrimaryFailureCause::http(429, PrimaryFailureKind::Quota),
            DispatchDisposition::Uncertain,
            false,
        ),
        (
            "vertex-ai",
            PrimaryFailureCause::http(401, PrimaryFailureKind::Auth),
            DispatchDisposition::NeverStarted,
            false,
        ),
    ] {
        let mut primary = fixture_profile();
        primary.route.origin.api_family = family.into();
        primary.route.origin.account = Some("primary".into());
        let mut backup = primary.clone();
        backup.route.origin.account = Some("backup".into());
        let first = Arc::new(
            ScriptedModel::new([Turn::Reject(
                DispatchError::new(
                    SafeFailure::new(
                        ErrorKind::ModelOrTransport,
                        "account_refused",
                        "Account refused",
                    ),
                    dispatch,
                )
                .with_cause(cause),
            )])
            .with_profile(primary),
        );
        let serving = Arc::new(ScriptedModel::from_steps([done()]).with_profile(backup));
        let fallback = ModelBinding::new(serving.clone(), EgressPolicy::LocalOnly);
        let agent = builder()
            .model_requirements(ModelRequirements {
                allowed_overrides: [fallback.default_selector()].into(),
                ..Default::default()
            })
            .build()
            .unwrap();
        let bindings = host(&first).bindings().0.with_fallback_model(fallback);
        let result = Box::pin(agent.run("start").host(bindings)).await.unwrap();
        assert_eq!(
            result.outcome.disposition() == &RunDisposition::Completed,
            eligible
        );
        assert_eq!(first.received().len(), 1);
        assert_eq!(serving.received().len(), usize::from(eligible));
    }
}

#[tokio::test]
async fn web_name_collision_is_rejected_before_generation() {
    let agent = builder()
        .capability(WebCapability)
        .tool_no_args("web_search", "duplicate", || async { "no" })
        .build()
        .unwrap();
    let provider: Arc<dyn WebProvider> = Arc::new(LocalWeb(Arc::default()));
    let model = script([done()]);
    let result = Box::pin(
        agent.run("start").host(
            host(&model)
                .bindings()
                .0
                .with_capability_input(&WebCapability, provider),
        ),
    )
    .await
    .unwrap();
    assert!(matches!(
        result.outcome.disposition(),
        RunDisposition::Failed(_)
    ));
    assert!(model.received().is_empty());
}

#[tokio::test]
async fn only_unforced_tool_output_gets_auto_and_run_choice_wins() {
    for (forced, choice, expected) in [
        (false, None, Some(ToolChoice::Auto)),
        (true, None, None),
        (false, Some(ToolChoice::None), Some(ToolChoice::None)),
    ] {
        let schema = OutputSchema::Tools {
            declarations: vec![ToolDefinition::Function {
                name: "answer".into(),
                description: None,
                input_schema: json!({"type":"object","properties":{"value":{"type":"string"}},"required":["value"]}),
                strict: Strictness::Auto,
                defer_loading: false,
            }],
            forced_choice: forced.then(|| "answer".into()),
        };
        let output = OutputContract::new(
            schema,
            |c| match c {
                OutputCandidate::Tool { arguments, .. } => arguments["value"]
                    .as_str()
                    .map(str::to_owned)
                    .ok_or_else(failure),
                _ => Err(failure()),
            },
            |_| Ok(()),
            |_| None,
        );
        let agent = builder()
            .capability(StructuredOutputAutoToolChoiceCapability)
            .output(output)
            .build()
            .unwrap();
        let model = script([turn(
            PartKind::OutputCall {
                name: "answer".into(),
                provider_call_id: None,
            },
            PartValue::Arguments(json!({"value":"answer"}).to_string()),
            FinishReason::ToolRequest,
        )]);
        let mut overrides = RunOverrides::default();
        overrides.settings.tool_choice = choice;
        let result = Box::pin(
            agent
                .run("structured")
                .overrides(overrides)
                .host(host(&model).bindings().0),
        )
        .await
        .unwrap();
        assert_eq!(
            result.output.as_deref(),
            Some("answer"),
            "{:?}",
            result.outcome.disposition()
        );
        assert_eq!(model.received()[0].0.settings().tool_choice, expected);
    }
    let agent = builder()
        .capability(StructuredOutputAutoToolChoiceCapability)
        .build()
        .unwrap();
    let model = script([done()]);
    run(&agent, host(&model).bindings().0).await;
    assert_eq!(model.received()[0].0.settings().tool_choice, None);
}

#[tokio::test]
async fn file_understanding_caps_reverse_selection_and_unicode_output() {
    let mut profile = fixture_profile();
    profile.capabilities.media_bytes = Support::No;
    let model = Arc::new(ScriptedModel::from_steps([done()]).with_profile(profile));
    let agent = builder().build().unwrap();
    let mut input = RunInput::text("start");
    for text in ["skipped", "éçøñ"] {
        input.content.push(Content::Document {
            media_type: "text/plain".into(),
            source: MediaSource::Bytes(BytesValue::Inline(Bytes::copy_from_slice(text.as_bytes()))),
            display_name: None,
        });
    }
    let projection = MediaProjection {
        file_understanding: Some(FileUnderstandingPolicy {
            max_files_per_request: 1,
            max_output_chars: 2,
            ..Default::default()
        }),
        content: ContentFilter {
            lossy: true,
            ..Default::default()
        },
        ..Default::default()
    };
    let result = Box::pin(
        agent
            .run(input)
            .host(host(&model).bindings().0.with_media_projection(projection)),
    )
    .await
    .unwrap();
    assert_eq!(result.output.as_deref(), Some("ok"));
    let history = serde_json::to_string(model.received()[0].0.history()).unwrap();
    assert!(history.contains("éç") && !history.contains("øñ"));
    assert_eq!(history.matches("owlagent.file_understanding").count(), 1);
}

struct Converter(Arc<Mutex<Vec<DocumentFormat>>>);
impl DocumentConverter for Converter {
    fn convert(
        &self,
        f: DocumentFormat,
        data: Bytes,
        _: usize,
        _: CancellationToken,
    ) -> BoxFuture<'_, Result<String, SafeFailure>> {
        Box::pin(async move {
            self.0.lock().unwrap().push(f);
            String::from_utf8(data.to_vec()).map_err(|_| failure())
        })
    }
}
#[tokio::test]
async fn document_tools_receive_only_authorized_bytes_and_bound_the_result() {
    let root = tempfile::tempdir().unwrap();
    std::fs::write(root.path().join("file.pdf"), "pdf").unwrap();
    std::fs::write(root.path().join("big.pdf"), "long result").unwrap();
    let store = Arc::new(
        InMemoryObjectStore::new(ObjectStoreConfig {
            scope: "run".into(),
            catalog_id: "docs".into(),
            authorize: Arc::new(|_, _, _| true),
            clock: Arc::new(SystemTime::now),
            limits: ObjectLimits::default(),
        })
        .unwrap(),
    );
    let reference = store
        .put(
            Bytes::from_static(b"office"),
            "application/octet-stream",
            None,
        )
        .await
        .unwrap()
        .reference;
    let uri = ObjectUri::from_reference(&reference).unwrap();
    let export = ObjectExport::from_references(
        store,
        HashMap::from([(uri.clone(), reference)]),
        8192,
        Arc::new(|_, id, _| id == "tool/native/office_to_markdown"),
    );
    let model = script([
        tool("pdf_convert", &json!({"path":"file.pdf"})),
        tool("office_to_markdown", &json!({"object":uri})),
        tool("pdf_convert", &json!({"path":"../outside"})),
        tool("pdf_convert", &json!({"object":uri})),
        tool("pdf_convert", &json!({"path":"big.pdf"})),
        done(),
    ]);
    let calls = Arc::new(Mutex::new(vec![]));
    let converter: Arc<dyn DocumentConverter> = Arc::new(Converter(calls.clone()));
    let docs = DocumentsCapability {
        max_output_bytes: 6,
        ..Default::default()
    };
    let agent = builder().capability(docs).build().unwrap();
    let bindings = host(&model)
        .bindings()
        .0
        .with_workspace(root.path())
        .unwrap()
        .with_owner_object_export(docs.id().clone(), export)
        .with_capability_input(&docs, converter);
    let result = run(&agent, bindings).await;
    let replies = returns(&result);
    assert!(replies[0].1.contains("pdf"));
    assert!(replies[1].1.contains("office"), "{replies:?}");
    assert!(replies[2..].iter().all(|(d, _)| matches!(
        d,
        CallDisposition::Failed(_) | CallDisposition::Denied { .. }
    )));
    assert!(!replies[4].1.contains("long result"));
    assert_eq!(
        calls.lock().unwrap().as_slice(),
        [
            DocumentFormat::Pdf,
            DocumentFormat::Office,
            DocumentFormat::Pdf
        ]
    );
}

#[cfg(unix)]
#[tokio::test]
async fn host_mount_confines_automatic_context_but_allows_an_explicit_document() {
    use owlagent_harness::environment::{
        EnvironmentBinding, EnvironmentMount, EnvironmentSource, FilesystemScope, MountCatalog,
        direct_local::LocalEnvironmentSource,
    };
    use std::{fs, os::unix::fs::symlink};

    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("workspace");
    let outside = temp.path().join("outside");
    fs::create_dir(&root).unwrap();
    fs::create_dir(&outside).unwrap();
    fs::write(root.join("AGENTS.md"), "in-root guidance").unwrap();
    fs::write(root.join("parent-segments.pdf"), "parent-segment content").unwrap();
    fs::write(outside.join("private.pdf"), "outside document").unwrap();
    symlink(&outside, root.join("linked")).unwrap();
    let root = root.to_str().unwrap();
    let source = LocalEnvironmentSource::new(root, root, None)
        .unwrap()
        .with_filesystem_scope(FilesystemScope::Host);
    let descriptor = source.descriptor();
    let catalog = MountCatalog::new(
        [EnvironmentMount {
            alias: "workspace".into(),
            source: Arc::new(source),
            ceiling: descriptor.actions,
            working_directory: None,
            binding: EnvironmentBinding {
                target: descriptor.target,
                configuration_revision: "fixture".into(),
                authority_revision: "fixture".into(),
                authority: Arc::new(|_| true),
            },
        }],
        None,
    )
    .unwrap();
    let documents = DocumentsCapability::default();
    let agent = builder()
        .capability(FileContextCapability {
            paths: [
                "../outside/private.pdf",
                "linked/private.pdf",
                "../workspace/parent-segments.pdf",
            ]
            .map(|path| EnvironmentFileRef {
                alias: "workspace".into(),
                path: path.into(),
            })
            .into(),
            ..Default::default()
        })
        .capability(WorkspaceOutlineCapability {
            max_depth: 2,
            ..Default::default()
        })
        .capability(documents)
        .build()
        .unwrap();
    let model = script([
        tool("pdf_convert", &json!({"path":"linked/private.pdf"})),
        done(),
    ]);
    let converter: Arc<dyn DocumentConverter> = Arc::new(Converter(Arc::default()));
    let result = run(
        &agent,
        host(&model)
            .bindings()
            .0
            .with_mounts(catalog)
            .with_capability_input(&documents, converter),
    )
    .await;
    let automatic = context(&model, 0);
    assert!(automatic.contains("in-root guidance"), "{automatic}");
    assert!(automatic.contains("/AGENTS.md"), "{automatic}");
    assert!(!automatic.contains("private.pdf"), "{automatic}");
    assert!(!automatic.contains("outside document"), "{automatic}");
    assert!(!automatic.contains("parent-segment content"), "{automatic}");
    assert!(returns(&result)[0].1.contains("outside document"));
}

#[path = "common/feedback.rs"]
mod feedback;

fn batch(calls: &[(&str, Value)]) -> Vec<Step> {
    let mut steps = vec![];
    for (id, (name, args)) in (0..).zip(calls) {
        steps.push(Step::Emit(ProviderEvent::PartStart {
            id,
            kind: PartKind::FunctionCall {
                name: (*name).into(),
                provider_call_id: None,
            },
        }));
        steps.push(Step::Emit(ProviderEvent::PartEnd {
            id,
            value: Some(PartValue::Arguments(args.to_string())),
        }));
    }
    steps.push(Step::Emit(ProviderEvent::Finished {
        reason: FinishReason::ToolRequest,
        safe_detail: None,
    }));
    steps
}

#[tokio::test]
async fn approval_resume_preserves_prior_dispatch_and_queued_handoff_without_replay() {
    use owlagent_harness::{
        run::HostConfiguration,
        tools::{ApprovalDecision, DeferredFeedback, ThreadOrdering, ToolPermissions},
    };
    let calls = Arc::new(AtomicUsize::new(0));
    let invoked = calls.clone();
    let agent = builder()
        .capability(ToolDiscoveryCapability::default())
        .capability(HandoffCapability::default())
        .capability(WorkingStateCapability)
        .tool_no_args("work", "Settle work", move || {
            invoked.fetch_add(1, Ordering::SeqCst);
            async { "settled" }
        })
        .tool_permissions(ToolPermissions {
            rules: [("tool/native/note_write".into(), PermissionMode::Ask)].into(),
            ..Default::default()
        })
        .build()
        .unwrap();
    let model = script([
        tool("task_list", &json!({})),
        batch(&[
            ("work", json!({})),
            ("handoff", json!({"summary":"deferred summary"})),
            ("note_write", json!({"key":"x","value":"approved"})),
        ]),
        done(),
    ]);
    let h = host(&model);
    let config = || HostConfiguration {
        deferred_tools_supported: true,
        ..Default::default()
    };
    let overrides = || RunOverrides {
        deferred_tools: Some(true),
        ..Default::default()
    };
    let first = Box::pin(
        agent.run("start").overrides(overrides()).host(
            h.checkpoint_bindings()
                .0
                .replace_host_configuration(config()),
        ),
    )
    .await
    .unwrap();
    assert_eq!(first.outcome.disposition(), &RunDisposition::Suspended);
    let cut = h
        .checkpoints()
        .head(&first.outcome.identity().history)
        .unwrap();
    let mut restore = RestoreRequest::new(cut.clone());
    restore.deferred = Some(feedback::reverse_feedback(&cut, |_| {
        DeferredFeedback::Approval(ApprovalDecision::Approve {
            authorized_override: None,
            decision_ref: "decision-1".into(),
        })
    }));
    let b = h
        .successor_bindings(&cut)
        .unwrap()
        .0
        .replace_host_configuration(config())
        .with_thread_ordering(Arc::new(ThreadOrdering::new(
            cut.state().history.scope.thread_id.clone(),
            Arc::new(|_, _| true),
        )));
    let result = Box::pin(agent.resume(restore).overrides(overrides()).host(b))
        .await
        .unwrap();
    assert_eq!(result.outcome.disposition(), &RunDisposition::Completed);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        state(&result, &WorkingStateCapability)["notes"]["x"],
        "approved"
    );
    assert!(
        state(&result, &ToolDiscoveryCapability::default())
            .as_array()
            .unwrap()
            .iter()
            .any(|entry| entry["identity"] == "tool/native/work" && entry.get("pending").is_none())
    );
    assert_eq!(
        result
            .checkpoint
            .latest_candidate()
            .unwrap()
            .state()
            .retired
            .len(),
        1
    );
    assert!(context(&model, 2).contains("Previously invoked"));
}

#[tokio::test]
async fn repeated_skill_checkpoints_do_not_consume_corrections_or_dispatch() {
    let events = Arc::new(AtomicUsize::new(0));
    let count = events.clone();
    let agent = builder()
        .capability(SkillsCapability {
            rules: vec![SkillRule {
                trigger: SkillTrigger::Tool("process".into()),
                skill: "policy".into(),
            }],
        })
        .tool_no_args("process", "Run a job", move || {
            count.fetch_add(1, Ordering::SeqCst);
            async { "job" }
        })
        .build()
        .unwrap();
    let model = script([batch(&vec![("process", json!({})); 4]), done()]);
    let result = run(
        &agent,
        host(&model)
            .bindings()
            .0
            .with_request_context(RequestContext {
                skill_sources: vec![Arc::new(FixtureSkills(Arc::default()))],
                ..Default::default()
            }),
    )
    .await;
    assert_eq!(events.load(Ordering::SeqCst), 0);
    let replies = returns(&result);
    assert_eq!(replies.len(), 4);
    for (outcome, body) in replies {
        assert!(matches!(outcome, CallDisposition::Skipped { .. }));
        assert!(body.contains("policy"));
    }
    assert!(
        result
            .checkpoint
            .latest_candidate()
            .unwrap()
            .state()
            .tool_corrections
            .is_empty()
    );
}

#[tokio::test]
async fn fallback_rebuilds_local_and_native_web_tools_in_both_directions() {
    for native_primary in [true, false] {
        use owlagent_harness::run::{EgressPolicy, ModelBinding, ModelRequirements};
        use owlagent_model::{DispatchDisposition, DispatchError, Rejection, testing::Turn};

        let mut primary = fixture_profile();
        primary.capabilities.native_tools = Support::Yes;
        primary.capabilities.native_tool_kinds = Some(["web_search".into()].into());
        let mut backup = primary.clone();
        backup.route.model_id = "backup".into();
        backup.route.origin.model = Some("backup".into());
        let local = if native_primary {
            &mut backup
        } else {
            &mut primary
        };
        local.capabilities.native_tool_kinds = None;
        local.capabilities.native_tools = Support::No;
        let provider: Arc<dyn WebProvider> = Arc::new(LocalWeb(Arc::default()));
        let first = Arc::new(
            ScriptedModel::new([Turn::Reject(DispatchError::new(
                SafeFailure::new(ErrorKind::ModelOrTransport, "unavailable", "Rejected"),
                DispatchDisposition::Rejected(Rejection::Availability),
            ))])
            .with_profile(primary),
        );
        let serving = Arc::new(ScriptedModel::from_steps([done()]).with_profile(backup));
        let fallback = ModelBinding::new(serving.clone(), EgressPolicy::LocalOnly);
        let agent = builder()
            .model_requirements(ModelRequirements {
                allowed_overrides: [fallback.default_selector()].into(),
                ..Default::default()
            })
            .capability(WebCapability)
            .build()
            .unwrap();
        run(
            &agent,
            host(&first)
                .bindings()
                .0
                .with_fallback_model(fallback)
                .allow_native_tool("web_search")
                .with_capability_input(&WebCapability, provider),
        )
        .await;
        for (model, native) in [(first, native_primary), (serving, !native_primary)] {
            let requests = model.received();
            let tools: Vec<_> = requests[0]
                .0
                .tools()
                .iter()
                .filter(|t| t.name() == "web_search")
                .collect();
            assert_eq!(tools.len(), 1);
            assert_eq!(matches!(tools[0], ToolDefinition::Native { .. }), native);
        }
    }
}
#[tokio::test]
async fn handoff_after_loop_nudge_preserves_call_reply_and_consumes_installed_summary() {
    let model = script([
        tool("note_read", &json!({"key":"x"})),
        tool("note_read", &json!({"key":"y"})),
        tool("handoff", &json!({"summary":"switch approach"})),
        done(),
    ]);
    let agent = builder()
        .capability(WorkingStateCapability)
        .capability(DetectLoopsCapability {
            threshold: 2,
            action: LoopAction::Nudge,
        })
        .capability(HandoffCapability::default())
        .build()
        .unwrap();
    let result = run(&agent, host(&model).checkpoint_bindings().0).await;
    let cut = result.checkpoint.latest_candidate().unwrap();
    let history = serde_json::to_string(&cut.state().history).unwrap();
    assert!(history.contains("switch approach") && history.contains("Change approach"));
    assert!(state(&result, &HandoffCapability::default()).is_null());
    assert_eq!(cut.state().retired.len(), 1);
}

#[tokio::test]
async fn anthropic_unreplayable_search_never_suppresses_the_local_provider() {
    let hits = Arc::new(AtomicUsize::new(0));
    let provider: Arc<dyn WebProvider> = Arc::new(LocalWeb(hits.clone()));
    let mut profile = fixture_profile();
    profile.route.origin.api_family = "anthropic-messages".into();
    profile.capabilities.native_tools = Support::Yes;
    profile.capabilities.native_tool_kinds = Some(["web_search".into()].into());
    let model = Arc::new(
        ScriptedModel::from_steps([tool("web_search", &json!({"query":"sample"})), done()])
            .with_profile(profile),
    );
    let agent = builder().capability(WebCapability).build().unwrap();
    run(
        &agent,
        host(&model)
            .bindings()
            .0
            .with_capability_input(&WebCapability, provider)
            .allow_native_tool("web_search"),
    )
    .await;
    assert_eq!(hits.load(Ordering::SeqCst), 1);
    assert!(
        matches!(model.received()[0].0.tools(),[ToolDefinition::Function {name,..}] if name=="web_search")
    );
}
