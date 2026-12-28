mod schema;

use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

use futures_util::StreamExt;
use owlagent_core::BoxFuture;
use owlagent_core::{
    Content, ExecutionId, InputId, InputKey, InputSource, ModelAttemptId, RequestUsage, ResponseId,
    SafeFailure, SubmissionId, Usage, UsageUpdate, UsageUpdateMode,
};
use owlagent_harness::{
    Agent, AgentBuilder, RunEvent, RunInput, RunStream,
    checkpoint::{CheckpointCompatibility, RestoreRequest},
    run::{
        EgressPolicy, EventHeader, ModelBinding, ModelPartKey, PublicPartKind, RunBindings,
        RunObservation,
    },
    steering::{HandoffAction, HandoffMode, SteeringAdmission, SteeringOptions, SteeringReceipt},
    subagents::{
        AdmissionOutcome, CancelAck, ChildEdge, Delegate, ExecutionInfo, Info, InlineHost,
        InlineInvocation, ParentCall, Query, Receipt, Resume, Steering, SubagentOperator,
    },
    testing::{TestExecution, TestHost, TestReporting},
    tools::{ThreadOrdering, Tool, ToolDeclaration},
    usage::UsageDisplay,
};
use owlagent_model::{
    CancellationToken, FinishReason, PartKind, PartValue, ProviderEvent,
    testing::{ScriptedModel, Step, StepBarrier},
};
use owlagent_stream_protocol::{AguiEventProcessor, AguiObserver, processor::Entity, wire::Event};
use serde_json::{Value, json};

fn step(event: ProviderEvent) -> Step {
    Step::Emit(event)
}

fn call(name: &str, args: &Value) -> Vec<Step> {
    vec![
        step(ProviderEvent::PartStart {
            id: 0,
            kind: PartKind::FunctionCall {
                name: name.into(),
                provider_call_id: Some("same-native-label".into()),
            },
        }),
        step(ProviderEvent::PartEnd {
            id: 0,
            value: Some(PartValue::Arguments(args.to_string())),
        }),
        usage(1, 1, Some(2)),
        step(ProviderEvent::Finished {
            reason: FinishReason::ToolRequest,
            safe_detail: None,
        }),
    ]
}

fn usage(position: u64, input: u64, output: Option<u64>) -> Step {
    step(ProviderEvent::Usage(UsageUpdate {
        position,
        mode: UsageUpdateMode::Cumulative,
        usage: RequestUsage {
            counts: Usage {
                input_tokens: Some(input),
                output_tokens: output,
                ..Usage::default()
            },
            issues: Vec::new(),
        },
    }))
}

fn text(value: &str, input: u64, output: Option<u64>) -> Vec<Step> {
    vec![
        step(ProviderEvent::PartStart {
            id: 0,
            kind: PartKind::Text,
        }),
        step(ProviderEvent::PartEnd {
            id: 0,
            value: Some(PartValue::Text(value.into())),
        }),
        usage(1, input, output),
        step(ProviderEvent::Finished {
            reason: FinishReason::Stop,
            safe_detail: None,
        }),
    ]
}

struct Inline(Arc<ScriptedModel>);

impl InlineHost for Inline {
    fn principal(&self, _: &ParentCall, _: &ChildEdge) -> Result<String, SafeFailure> {
        Ok("child-principal".into())
    }
    fn claim(&self, _: &InlineInvocation) -> BoxFuture<'_, Result<(), SafeFailure>> {
        Box::pin(async { Ok(()) })
    }
    fn bind(&self, invocation: &InlineInvocation) -> Result<RunBindings<'static>, SafeFailure> {
        Ok(RunBindings::new(
            invocation.child.clone(),
            ModelBinding::new(self.0.clone(), EgressPolicy::LocalOnly),
            Arc::new(|_, _| true),
            CancellationToken::new(),
        )
        .with_dependencies(())
        .with_thread_ordering(Arc::new(ThreadOrdering::new(
            invocation.child.history.thread_id.clone(),
            Arc::new(|_, _| true),
        ))))
    }
}

fn input(id: &str) -> RunInput {
    RunInput {
        key: InputKey {
            source: InputSource::new("test"),
            input_id: InputId::new(id),
        },
        content: vec![Content::Text(id.into())],
    }
}

struct Detached {
    child: Agent<(), String>,
    host: TestHost,
    ran: Arc<AtomicBool>,
}

impl SubagentOperator for Detached {
    fn delegate(&self, request: Delegate) -> BoxFuture<'_, AdmissionOutcome> {
        assert_eq!(request.plan.name, "child");
        let run = self
            .child
            .run(input("detached"))
            .host(self.host.bindings().0);
        Box::pin(async move {
            let result = run.await.unwrap();
            assert_eq!(result.output.as_deref(), Some("detached result"));
            assert_eq!(result.usage.tokens.input_tokens, Some(2000));
            assert!(!self.ran.swap(true, Ordering::SeqCst));
            let identity = result.outcome.identity();
            AdmissionOutcome::Accepted(Receipt {
                execution: ExecutionId::new("detached"),
                thread: identity.history.thread_id.clone(),
                run: identity.run_id.clone(),
                resumed_from: None,
            })
        })
    }

    fn info(&self, _: ParentCall, _: Query) -> BoxFuture<'_, Result<Info, SafeFailure>> {
        unreachable!()
    }
    fn wait(
        &self,
        _: ParentCall,
        _: owlagent_harness::subagents::WaitRequest,
    ) -> BoxFuture<'_, Result<Vec<ExecutionInfo>, SafeFailure>> {
        unreachable!()
    }
    fn steer(
        &self,
        _: ParentCall,
        _: Steering,
    ) -> BoxFuture<'_, Result<SteeringReceipt, SafeFailure>> {
        unreachable!()
    }
    fn cancel(
        &self,
        _: ParentCall,
        _: ExecutionId,
    ) -> BoxFuture<'_, Result<CancelAck, SafeFailure>> {
        unreachable!()
    }
    fn resume(&self, _: Resume) -> BoxFuture<'_, AdmissionOutcome> {
        unreachable!()
    }
}

async fn delegated_run() -> (AguiObserver, RunStream<String>, Arc<AtomicBool>) {
    let child = AgentBuilder::new("child")
        .default_dependencies(|| ())
        .unpriced()
        .tool(Tool::raw_standalone(
            ToolDeclaration::new("echo", json!({"type":"object"})),
            Ok::<Value, SafeFailure>,
            None,
            |_: Value, _| Box::pin(async { Ok(()) }),
            |()| Ok(vec![Content::Text("public echo".into())]),
        ))
        .build()
        .unwrap();
    let agent = AgentBuilder::new("parent")
        .unpriced()
        .subagent_edge(ChildEdge::new(
            "child",
            child.definition().clone(),
            CheckpointCompatibility {
                definition: "fixture".into(),
                output: "text".into(),
            },
            "child fixture",
        ))
        .build()
        .unwrap();
    let host = TestHost::new(Arc::new(ScriptedModel::from_steps([
        text("predecessor result", 1000, Some(100)),
        call("delegate", &json!({"name":"child","task":"execute first"})),
        call("delegate", &json!({"name":"child","task":"execute second"})),
        call(
            "delegate_async",
            &json!({"name":"child","task":"run independently"}),
        ),
        text("parent result", 110, Some(5)),
    ])))
    .with_execution(Arc::new(TestExecution::default()), true)
    .with_reporting(TestReporting::Both);
    let predecessor = agent
        .run(input("predecessor"))
        .host(host.checkpoint_bindings().0)
        .await
        .unwrap();
    assert_eq!(predecessor.usage.tokens.input_tokens, Some(1000));
    let cut = predecessor.checkpoint.latest_candidate().unwrap();
    let bindings = host.successor_bindings(&cut).unwrap().0;
    let observer = AguiObserver::run_tree(
        bindings.identity().history.thread_id.clone(),
        bindings.identity().run_id.clone(),
    );
    let detached_ran = Arc::new(AtomicBool::new(false));
    let detached = Detached {
        child,
        host: host.with_model(Arc::new(ScriptedModel::from_steps([text(
            "detached result",
            2000,
            Some(200),
        )]))),
        ran: detached_ran.clone(),
    };
    let stream = agent
        .resume(RestoreRequest {
            input: Some(input("run children")),
            resume_usage: true,
            ..RestoreRequest::new(cut)
        })
        .host(
            bindings
                .with_subagent_operator(Arc::new(detached))
                .with_inline_host(Arc::new(Inline(Arc::new(ScriptedModel::from_steps([
                    call("echo", &json!({})),
                    text("first child result", 7, Some(3)),
                    call("echo", &json!({})),
                    text("second child result", 13, None),
                ]))))),
        )
        .stream();
    (observer, stream, detached_ran)
}

fn observe_partial_revision(observer: &mut AguiObserver, item: &mut RunEvent<String>) -> bool {
    let RunEvent::Observation {
        header,
        observation,
    } = item
    else {
        if let RunEvent::Result(event) = item {
            event.header.sequence *= 2;
        }
        return false;
    };
    header.sequence *= 2;
    let RunObservation::UsageReport(report) = observation else {
        return false;
    };
    let Some(entry) = report
        .records
        .iter_mut()
        .find(|entry| entry.record.usage.counts.input_tokens == Some(110))
    else {
        return false;
    };
    // Insert an ordinary earlier revision of the same contribution.
    let mut earlier = entry.clone();
    earlier.record.usage.counts.input_tokens = Some(80);
    entry.record.revision += 1;
    let prior_report = UsageDisplay {
        scope: report.scope.clone(),
        records: vec![earlier],
        gap: None,
    };
    let prior: RunEvent<()> = RunEvent::Observation {
        header: EventHeader {
            sequence: header.sequence - 1,
            ..header.clone()
        },
        observation: RunObservation::UsageReport(prior_report),
    };
    for event in observer.observe(&prior).unwrap().durable {
        schema::assert_event(&event);
    }
    true
}

#[tokio::test]
async fn real_inline_calls_keep_separate_ids_and_roll_up_only_current_run_usage() {
    let (mut observer, mut stream, detached_ran) = delegated_run().await;
    let mut events = Vec::new();
    let mut associations = Vec::new();
    let mut revised = false;
    while let Some(mut item) = stream.next().await {
        if observe_partial_revision(&mut observer, &mut item) {
            assert!(!revised);
            revised = true;
        }
        let batch = observer.observe(&item).unwrap_or_else(|err| match &item {
            RunEvent::Observation {
                header,
                observation,
            } => panic!("{err}: {header:?} {observation:?}"),
            RunEvent::Result(e) => panic!("{err}: {:?}", e.result.outcome.disposition()),
        });
        for event in &batch.durable {
            schema::assert_event(event);
        }
        events.extend(batch.durable);
        associations.extend(batch.associations);
    }
    observer.finish().unwrap();
    assert_eq!(associations.len(), 5);
    assert_eq!(
        associations
            .iter()
            .map(|a| &a.source.run)
            .collect::<std::collections::BTreeSet<_>>()
            .len(),
        3
    );
    assert_eq!(
        associations
            .iter()
            .map(|a| &a.tool_call_id)
            .collect::<std::collections::BTreeSet<_>>()
            .len(),
        5
    );
    assert!(revised);
    assert!(detached_ran.load(Ordering::SeqCst));
    for association in &associations {
        assert_eq!(
            observer.source_call(&association.tool_call_id),
            Some(&association.source)
        );
        assert_eq!(
            observer.projected_call(&association.source),
            Some(association.tool_call_id.as_str())
        );
    }
    for (kind, count) in [
        ("RUN_STARTED", 1),
        ("SUBAGENT_STARTED", 2),
        ("SUBAGENT_FINISHED", 2),
    ] {
        assert_eq!(
            events.iter().filter(|event| event.kind() == kind).count(),
            count,
            "{kind}"
        );
    }
    let Some(Event::RunFinished {
        usage: Some(usage), ..
    }) = events.last()
    else {
        panic!("missing terminal usage: {:?}", events.last());
    };
    let [totals] = usage.as_slice() else {
        panic!("one provider/model group: {usage:?}")
    };
    assert_eq!(totals.input_tokens, Some(135_u64.try_into().unwrap()));
    assert_eq!(totals.output_tokens, None);
    assert_eq!(totals.total_tokens, None);
}

#[tokio::test]
async fn terminal_usage_includes_interrupted_and_replacement_attempts() {
    let (mut pause, waiter) = StepBarrier::pair();
    let mut interrupted = text("interrupted", 7, Some(2));
    interrupted.insert(interrupted.len() - 1, Step::Pause(waiter));
    let model = Arc::new(ScriptedModel::from_steps([
        interrupted,
        text("replacement", 3, Some(1)),
    ]));
    let host = TestHost::new(model.clone())
        .with_execution(Arc::new(TestExecution::default()), true)
        .with_reporting(TestReporting::Both);
    let agent = AgentBuilder::new("preempted").unpriced().build().unwrap();
    let bindings = host.bindings().0;
    let mut observer = AguiObserver::run_tree(
        bindings.identity().history.thread_id.clone(),
        bindings.identity().run_id.clone(),
    );
    let mut stream = agent.run(input("initial")).host(bindings).stream();
    let steering = stream.steering();
    let preempt = async {
        pause.arrived().await.unwrap();
        let receipt = steering
            .submit(
                SteeringAdmission {
                    input: input("preempt"),
                    submission_id: SubmissionId::new("preempt"),
                    mode: HandoffMode::StrictPreempt,
                },
                SteeringOptions::default(),
                |_| Ok(()),
            )
            .await
            .unwrap();
        assert_eq!(receipt.action, HandoffAction::CancelAttempt);
    };
    let observe = async {
        let mut reports = Vec::new();
        let mut events = Vec::new();
        while let Some(item) = stream.next().await {
            let batch = observer.observe(&item).unwrap();
            for event in &batch.durable {
                schema::assert_event(event);
            }
            events.extend(batch.durable);
            match item {
                RunEvent::Observation {
                    observation: RunObservation::UsageReport(report),
                    ..
                } => {
                    assert!(report.gap.is_none());
                    reports.extend(report.records.into_iter().map(|entry| entry.record));
                }
                RunEvent::Result(event) => {
                    assert_eq!(event.result.output.as_deref(), Some("replacement"));
                }
                RunEvent::Observation { .. } => {}
            }
        }
        observer.finish().unwrap();
        let [interrupted, replacement] = reports.as_slice() else {
            panic!("expected one display record from each attempt: {reports:?}");
        };
        assert_ne!(interrupted.key, replacement.key);
        assert_eq!(interrupted.usage.counts.input_tokens, Some(7));
        assert_eq!(replacement.usage.counts.input_tokens, Some(3));
        let Some(Event::RunFinished {
            usage: Some(usage), ..
        }) = events.last()
        else {
            panic!("missing terminal usage: {:?}", events.last());
        };
        let [totals] = usage.as_slice() else {
            panic!("one provider/model group: {usage:?}")
        };
        assert_eq!(totals.input_tokens, Some(10_u64.try_into().unwrap()));
        assert_eq!(totals.output_tokens, Some(3_u64.try_into().unwrap()));
    };
    tokio::join!(observe, preempt);
    assert_eq!(model.received().len(), 2);
}

struct RejectFirst(AtomicBool);

impl AguiEventProcessor for RejectFirst {
    fn visible(&self, _: Entity<'_>, _: &Event) -> Result<bool, String> {
        if self.0.swap(false, Ordering::SeqCst) {
            Err("policy unavailable".into())
        } else {
            Ok(true)
        }
    }
}

fn observation(sequence: u64, observation: RunObservation) -> RunEvent<()> {
    RunEvent::Observation {
        header: EventHeader {
            thread_id: owlagent_core::ThreadId::new("thread"),
            run_id: owlagent_core::RunId::new("run"),
            sequence,
            occurred_at: time::OffsetDateTime::UNIX_EPOCH,
        },
        observation,
    }
}

fn started_observer() -> AguiObserver {
    let mut observer = AguiObserver::run_tree(
        owlagent_core::ThreadId::new("thread"),
        owlagent_core::RunId::new("run"),
    );
    observer
        .observe(&observation(1, RunObservation::RunStarted))
        .unwrap();
    observer
}

#[test]
fn failed_projection_does_not_advance_sequence_or_allocate_an_id() {
    let mut observer = AguiObserver::run_tree(
        owlagent_core::ThreadId::new("thread"),
        owlagent_core::RunId::new("run"),
    )
    .with_processor(RejectFirst(AtomicBool::new(true)));
    observer
        .observe(&observation(1, RunObservation::RunStarted))
        .unwrap();
    let open = observation(
        2,
        RunObservation::ModelPartStarted {
            key: ModelPartKey {
                attempt: ModelAttemptId::new("attempt"),
                response: ResponseId::new("response"),
                part: 0,
            },
            kind: PublicPartKind::Text,
        },
    );
    assert!(observer.observe(&open).is_err());
    let batch = observer.observe(&open).unwrap();
    assert!(
        matches!(&batch.durable[..], [Event::TextMessageStart { message_id, .. }] if message_id == "3:run:message:1")
    );
    assert_eq!(batch.watermark, Some(2));
}

#[cfg(feature = "realtime")]
#[test]
fn final_realtime_transcript_replaces_accumulated_delta() {
    use owlagent_harness::realtime::LiveOutput;
    use owlagent_model::realtime::OutputPart;
    let mut observer = started_observer();
    let part = OutputPart {
        response: ResponseId::new("response"),
        item_id: "speech".into(),
        content_index: 0,
    };
    let first = observer
        .observe(&observation(
            2,
            RunObservation::LiveOutput(LiveOutput::Transcript {
                part: part.clone(),
                text: "draft".into(),
            }),
        ))
        .unwrap();
    let second = observer
        .observe(&observation(
            3,
            RunObservation::LiveOutput(LiveOutput::TranscriptFinal {
                part,
                text: "corrected".into(),
            }),
        ))
        .unwrap();
    for event in first.durable.iter().chain(&second.durable) {
        schema::assert_event(event);
    }
    let [Event::Custom { value: first, .. }] = &first.durable[..] else {
        panic!("missing draft")
    };
    let [
        Event::Custom {
            name,
            value: second,
            ..
        },
    ] = &second.durable[..]
    else {
        panic!("missing final")
    };
    assert_eq!(name, "owlagent.realtime.transcript");
    assert_eq!(first["message_id"], second["message_id"]);
    assert_eq!(second["text"], "corrected");
    assert_eq!(second["final"], true);
}

#[cfg(feature = "acp")]
#[test]
fn acp_hidden_echo_is_omitted_and_stop_reason_is_preserved() {
    use owlagent_harness::subagents::acp::{Observation, ObservedSession, StopReason};
    use owlagent_stream_protocol::acp::AcpRunStream;
    let (mut acp, start) = AcpRunStream::start(
        "thread".into(),
        "run".into(),
        "session".into(),
        "incarnation".into(),
        4,
        None,
    );
    assert!(matches!(start, Event::RunStarted { .. }));
    schema::assert_event(&start);
    let hidden = Observation {
        incarnation: "incarnation".into(),
        prompt_request: 4,
        session_id: "session".into(),
        session: ObservedSession::Root,
        update: json!({"sessionUpdate":"user_message_chunk","display":false}),
    };
    assert_eq!(acp.observe(&hidden).unwrap(), []);
    let visible = Observation {
        update: json!({"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"visible"}}),
        ..hidden
    };
    let content = acp.observe(&visible).unwrap();
    assert!(matches!(
        content.as_slice(),
        [
            Event::TextMessageStart { .. },
            Event::TextMessageContent { .. }
        ]
    ));
    let terminal = acp.finish(StopReason::MaxTokens).unwrap();
    for event in content.iter().chain(&terminal) {
        schema::assert_event(event);
    }
    let wire = serde_json::to_value(terminal.last().unwrap()).unwrap();
    assert_eq!(
        wire.pointer("/metadata/owlagent.acp/stop_reason"),
        Some(&json!("max_tokens"))
    );
}

#[test]
fn oversized_browser_notice_does_not_become_durable_or_advance_watermark() {
    use owlagent_core::CallKey;
    use owlagent_harness::run::{BrowserHumanControlPhase, PublicCall, PublicCallRoute};
    use owlagent_stream_protocol::fragment::FRAME_BYTES;
    let mut observer = started_observer();
    let response = ResponseId::new("response");
    let call = CallKey {
        response_id: response.clone(),
        ordinal: 0,
    };
    observer
        .observe(&observation(
            2,
            RunObservation::CallsAccepted {
                response,
                calls: vec![PublicCall {
                    key: call.clone(),
                    name: "browser_act".into(),
                    route: PublicCallRoute::Harness,
                    arguments: None,
                }],
            },
        ))
        .unwrap();
    let notice = |sequence, browser_key| {
        observation(
            sequence,
            RunObservation::BrowserHumanControl {
                browser_key,
                call: call.clone(),
                phase: BrowserHumanControlPhase::Waiting,
            },
        )
    };
    let oversized = observer
        .observe(&notice(3, "x".repeat(FRAME_BYTES)))
        .unwrap();
    assert!(oversized.transient.is_empty() && oversized.durable.is_empty());
    assert_eq!(oversized.watermark, None);
    let small = observer.observe(&notice(4, "small".into())).unwrap();
    assert_eq!(small.transient.len(), 1);
    assert_eq!(small.durable, []);
    assert_eq!(small.watermark, None);
}

#[test]
fn real_orphan_part_end_still_fails_without_advancing_source() {
    let mut observer = started_observer();
    let key = ModelPartKey {
        attempt: ModelAttemptId::new("attempt"),
        response: ResponseId::new("response"),
        part: 0,
    };
    assert!(
        observer
            .observe(&observation(
                2,
                RunObservation::ModelPartFinished { key: key.clone() }
            ))
            .is_err()
    );
    observer
        .observe(&observation(
            2,
            RunObservation::ModelPartStarted {
                key: key.clone(),
                kind: PublicPartKind::Text,
            },
        ))
        .unwrap();
    observer
        .observe(&observation(3, RunObservation::ModelPartFinished { key }))
        .unwrap();
}

#[cfg(feature = "realtime")]
#[test]
fn non_prefix_realtime_final_is_atomically_rejected() {
    use owlagent_harness::realtime::LiveOutput;
    use owlagent_model::realtime::OutputPart;
    let mut observer = started_observer();
    let part = OutputPart {
        response: ResponseId::new("response"),
        item_id: "text".into(),
        content_index: 0,
    };
    let first = observer
        .observe(&observation(
            2,
            RunObservation::LiveOutput(LiveOutput::Text {
                part: part.clone(),
                text: "cat".into(),
            }),
        ))
        .unwrap();
    let final_text = |text: &str| {
        observation(
            3,
            RunObservation::LiveOutput(LiveOutput::TextFinal {
                part: part.clone(),
                text: text.into(),
            }),
        )
    };
    assert!(observer.observe(&final_text("car")).is_err());
    let second = observer.observe(&final_text("catch")).unwrap();
    assert_eq!(second.watermark, Some(3));
    assert!(
        matches!(&first.durable[..], [Event::TextMessageStart { message_id: start, .. }, Event::TextMessageContent { delta, .. }] if start == "3:run:message:1" && delta == "cat")
    );
    assert!(
        matches!(&second.durable[..], [Event::TextMessageContent { delta, .. }, Event::TextMessageEnd { message_id: end, .. }] if end == "3:run:message:1" && delta == "ch")
    );
}

#[test]
fn tool_results_keep_mixed_media_in_order_and_only_supplement_images() {
    use owlagent_core::{
        CallDisposition, CallKey, CallReply, MediaSource, ObjectRef, ToolReturnPart,
    };
    use owlagent_harness::run::{PublicCall, PublicCallRoute, PublicReply};

    let mut observer = started_observer();
    let response = ResponseId::new("media-response");
    let call = CallKey {
        response_id: response.clone(),
        ordinal: 0,
    };
    observer
        .observe(&observation(
            2,
            RunObservation::CallsAccepted {
                response,
                calls: vec![PublicCall {
                    key: call.clone(),
                    name: "mixed_media".into(),
                    route: PublicCallRoute::Harness,
                    arguments: None,
                }],
            },
        ))
        .unwrap();
    let object = |id: &str, mime: &str, name: &str| Content::Object {
        reference: ObjectRef {
            catalog_id: "private-catalog".into(),
            object_id: id.into(),
        },
        media_type: Some(mime.into()),
        display_name: Some(name.into()),
    };
    let canonical = CallReply::Return(ToolReturnPart {
        call,
        disposition: CallDisposition::Returned,
        content: vec![
            Content::Text("before".into()),
            object("obj_pdf", " Application/PDF ; charset=utf-8", "report.pdf"),
            object("obj_image", "IMAGE/PNG", "chart.png"),
            Content::Audio {
                media_type: "audio/wav".into(),
                source: MediaSource::Url("https://private.test/recording".into()),
                format: None,
                channels: None,
            },
            Content::Image {
                media_type: "image/jpeg".into(),
                source: MediaSource::Url("https://private.test/photo".into()),
                detail: None,
            },
            Content::Text("after".into()),
        ],
        annotations: std::collections::BTreeMap::new(),
    });
    let projected = observer
        .observe(&observation(
            3,
            RunObservation::CallReplied(Box::new(PublicReply::from(&canonical))),
        ))
        .unwrap();
    let [
        result @ Event::ToolCallResult { tool_call_id, .. },
        supplement @ Event::Custom { name, value, .. },
    ] = projected.durable.as_slice()
    else {
        panic!(
            "expected result and image supplement: {:?}",
            projected.durable
        );
    };
    schema::assert_event(result);
    schema::assert_event(supplement);
    let wire = serde_json::to_value(result).unwrap();
    let parts = wire["content"].as_array().unwrap();
    let pdf = json!({"object_ref":"owlagent-object://obj_pdf", "kind":"document", "media_type":" Application/PDF ; charset=utf-8", "display_name":"report.pdf"});
    let image = json!({"object_ref":"owlagent-object://obj_image", "kind":"image", "media_type":"IMAGE/PNG", "display_name":"chart.png"});
    assert_eq!(parts.len(), 6);
    assert_eq!(parts[0]["text"], "before");
    assert_eq!(parts[1]["metadata"]["owlagent.object_ref"], pdf);
    assert_eq!(parts[2]["metadata"]["owlagent.object_ref"], image);
    assert_eq!(
        parts[3]["metadata"]["owlagent.media_omitted"],
        json!({"kind":"audio", "media_type":"audio/wav", "display_name":null})
    );
    assert_eq!(
        parts[4]["metadata"]["owlagent.media_omitted"]["kind"],
        "image"
    );
    assert_eq!(parts[5]["text"], "after");
    assert_eq!(name, "owlagent.tool_images");
    assert_eq!(
        value,
        &json!({"tool_call_id":tool_call_id, "images":[image], "unavailable":1})
    );
    assert!(!wire.to_string().contains("private"));
}

#[cfg(feature = "acp")]
#[test]
fn acp_host_envelopes_keep_one_row_through_status_only_updates() {
    use owlagent_harness::subagents::acp::{Observation, ObservedSession};
    use owlagent_stream_protocol::acp::AcpRunStream;

    let (mut acp, _) = AcpRunStream::start(
        "thread".into(),
        "run".into(),
        "root".into(),
        "inc".into(),
        4,
        Some("owl-host".into()),
    );
    let mut project = |session_id: &str, update: Value| {
        let frames = acp
            .observe(&Observation {
                incarnation: "inc".into(),
                prompt_request: 4,
                session_id: session_id.into(),
                session: if session_id == "root" {
                    ObservedSession::Root
                } else {
                    ObservedSession::Child {
                        parent: "root".into(),
                    }
                },
                update,
            })
            .unwrap();
        let [frame @ Event::Custom { name, value, .. }] = frames.as_slice() else {
            panic!("missing ACP tool update")
        };
        assert_eq!(name, "owlagent.acp.tool");
        schema::assert_event(frame);
        value.clone()
    };
    let envelope = |id: &str, server: &str| json!({"sessionUpdate":"tool_call", "toolCallId":id, "name":"call_mcp_tool", "rawInput":{"ServerName":server,"ToolName":"mcp__owl-host__read_file","Arguments":{"path":"note.txt"}}});
    let opener = project("root", envelope("one", "owl-host"));
    assert_eq!(opener["name"], "read_file");
    assert_eq!(opener["hostTool"], true);
    assert_eq!(opener["rawInput"], json!({"path":"note.txt"}));
    let update =
        json!({"sessionUpdate":"tool_call_update", "toolCallId":"one", "status":"in_progress"});
    assert_eq!(project("child", update.clone()).get("name"), None);
    assert_eq!(project("root", update)["name"], "read_file");
    let complete = project(
        "root",
        json!({"sessionUpdate":"tool_call_update", "toolCallId":"one", "status":"completed", "name":"call_mcp_tool"}),
    );
    assert_eq!(complete["toolCallId"], opener["toolCallId"]);
    assert_eq!(complete["name"], opener["name"]);
    assert_eq!(complete.get("rawInput"), None);

    let third_party = project("root", envelope("two", "third-party"));
    assert_eq!(third_party["name"], "call_mcp_tool");
    assert_eq!(third_party.get("rawInput"), None);
    assert_eq!(
        project(
            "root",
            json!({"sessionUpdate":"tool_call_update", "toolCallId":"two", "status":"completed"})
        )
        .get("hostTool"),
        None
    );
    let direct = project(
        "root",
        json!({"sessionUpdate":"tool_call", "toolCallId":"direct", "name":"mcp__third__read_file", "rawInput":{"ServerName":"owl-host", "ToolName":"read_file"}}),
    );
    assert_eq!(direct["name"], "mcp__third__read_file");
    assert_eq!(direct.get("hostTool"), None);
    assert_eq!(direct.get("rawInput"), None);
    for (id, name) in [
        ("native", "mcp__owl-host__read_file"),
        ("slash", "owl-host/read_file"),
    ] {
        let direct = project(
            "root",
            json!({"sessionUpdate":"tool_call", "toolCallId":id, "name":name, "rawInput":{"private":true}}),
        );
        assert_eq!(direct["name"], "read_file");
        assert_eq!(direct["hostTool"], true);
        assert_eq!(direct.get("rawInput"), None);
    }

    let late = project(
        "root",
        json!({"sessionUpdate":"tool_call", "toolCallId":"late", "name":"call_mcp_tool"}),
    );
    assert_eq!(late.get("hostTool"), None);
    let late = project(
        "root",
        json!({"sessionUpdate":"tool_call_update", "toolCallId":"late", "rawInput":{"ServerName":"owl-host", "ToolName":"read_file", "Arguments":{"path":"late.txt"}}}),
    );
    assert_eq!(late["name"], "read_file");
    assert_eq!(late["rawInput"], json!({"path":"late.txt"}));
}
