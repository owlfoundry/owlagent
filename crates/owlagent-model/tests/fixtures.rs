mod common;

use std::{num::NonZeroUsize, pin::pin, sync::Mutex};

use futures_util::{StreamExt, poll};
use owlagent_core::{
    Annotations, CallArguments, CallDisposition, Content, Message, ModelRequest, ModelResponse,
    RequestPart, ResponsePart, ResponseStatus, RetryPromptSource, ToolReturnPart,
};
use owlagent_model::{
    CancellationToken, FinishReason, Model, ModelStreamEvent, OutputRequirement, PartDelta,
    PartKind, ProjectionOptions, ProviderEvent, ResponseCandidate, StreamDisposition,
    ToolDefinition,
    testing::{
        CallTools, FunctionModel, SchemaFixtureError, ScriptedModel, Step, StepBarrier, TestFault,
        TestModel, generate_schema_value,
    },
};
use serde_json::{Value, json};

use common::{Admission, failure, history, options, request, request_with};

fn tool(name: &str, schema: Value) -> ToolDefinition {
    ToolDefinition::Function {
        name: name.into(),
        input_schema: schema,
        description: None,
        strict: owlagent_model::Strictness::Auto,
        defer_loading: false,
    }
}

fn nested() -> Value {
    json!({"type": "object", "required": ["nested", "items"], "additionalProperties": false,
        "$defs": {"leaf": {"type": "object", "required": ["tag"], "properties": {"tag": {"enum": ["red", "green", "blue"]}}}},
        "properties": {"nested": {"$ref": "#/$defs/leaf"}, "items": {"type": "array", "minItems": 2, "maxItems": 2,
            "items": {"anyOf": [{"type": "integer", "minimum": 4, "exclusiveMaximum": 7}, {"type": "null"}]}}}})
}

#[test]
fn schema_fixtures_are_deterministic_valid_and_bounded() {
    let schema = nested();
    let generated = generate_schema_value(&schema, 9).unwrap();
    assert_eq!(generate_schema_value(&schema, 9).unwrap(), generated);
    assert!(generated["nested"]["tag"].is_string());
    let items = generated["items"].as_array().unwrap();
    assert_eq!(items.len(), 2);
    assert!(
        items
            .iter()
            .all(|v| v.is_null() || v.as_i64().is_some_and(|n| (4..7).contains(&n)))
    );
    let alternatives = json!({"type": "string", "minLength": 2, "maxLength": 4, "oneOf": [{"const": "é光"}, {"type": "string", "minLength": 3}]});
    let a = generate_schema_value(&alternatives, 7).unwrap();
    let a = a.as_str().unwrap();
    assert!(a == "é光" || (3..=4).contains(&a.chars().count()));
    assert!(generate_schema_value(&json!({"type": ["string", "null"], "maxLength": 0}), 0).is_ok());
    assert_eq!(
        generate_schema_value(&json!({"$ref": "https://example.test/schema"}), 0),
        Err(SchemaFixtureError::Reference)
    );
    assert_eq!(
        generate_schema_value(&json!({"$defs": {"cycle": {"$ref": "#/$defs/cycle"}}}), 0),
        Err(SchemaFixtureError::Cycle)
    );
    assert!(
        matches!(generate_schema_value(&json!({"type": "string", "pattern": "x"}), 0), Err(SchemaFixtureError::Unsupported(key)) if key == "pattern")
    );
    assert_eq!(
        generate_schema_value(
            &json!({"type": "string", "minLength": 9, "maxLength": 1}),
            0
        ),
        Err(SchemaFixtureError::NoFixture)
    );
    assert_eq!(
        generate_schema_value(&json!({"oneOf":[{"const":2},{"const":2.0}]}), 0),
        Err(SchemaFixtureError::NoFixture)
    );
    let exact = json!({"minimum": 0.1_f64.next_up(), "const": 0.1});
    assert_eq!(
        generate_schema_value(&exact, 0),
        Err(SchemaFixtureError::NoFixture)
    );
    assert_eq!(
        generate_schema_value(&json!({"type": "array", "minItems": 100_000}), 0),
        Err(SchemaFixtureError::Bound)
    );
}

fn candidate(outcome: owlagent_model::ModelStreamOutcome) -> Box<ResponseCandidate> {
    let StreamDisposition::Completed(candidate) = outcome.disposition else {
        panic!("expected answer: {outcome:?}");
    };
    candidate
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "one sequential model and canonical history fixture"
)]
async fn test_model_calls_selected_tools_then_emits_the_configured_output() {
    let admission = Admission::default();
    let model = TestModel::new()
        .seed(4)
        .call_tools(CallTools::Selected(vec!["b".into()]));
    let a = tool("a", json!({"const":1}));
    let b = tool("b", nested());
    let config = ProjectionOptions {
        tools: vec![a, b.clone()],
        ..options()
    };
    let mut history = history();
    let first = candidate(
        model
            .stream(
                request_with(model.profile(), 0, &history, config.clone()),
                &admission,
                CancellationToken::new(),
            )
            .await
            .unwrap()
            .collect()
            .await,
    );
    assert_eq!(first.finish_reason, FinishReason::ToolRequest);
    assert_eq!(first.usage.counts.output_tokens, None);
    let [ResponsePart::ToolCall(call)] = first.parts.as_slice() else {
        panic!("expected one tool call");
    };
    let key = call.key.clone();
    assert_eq!(call.tool_name, "b");
    assert_eq!(
        call.arguments,
        Some(CallArguments::Json(
            generate_schema_value(b.input_schema().unwrap(), 4).unwrap()
        ))
    );
    history.messages.push(Message::Response(ModelResponse {
        id: first.id,
        provider_response_id: None,
        status: ResponseStatus::Accepted,
        parts: first.parts,
        annotations: Annotations::new(),
    }));
    let response = |part| {
        Message::Request(ModelRequest {
            parts: vec![part],
            annotations: Annotations::new(),
        })
    };
    history
        .messages
        .push(response(RequestPart::ToolReturn(ToolReturnPart {
            call: key.clone(),
            disposition: CallDisposition::Returned,
            content: vec![Content::Text("done".into())],
            annotations: Annotations::new(),
        })));
    let answer = candidate(
        model
            .stream(
                request_with(model.profile(), 1, &history, config.clone()),
                &admission,
                CancellationToken::new(),
            )
            .await
            .unwrap()
            .collect()
            .await,
    );
    assert_eq!(
        answer.parts,
        [ResponsePart::Content(Content::Text(
            "Test response 4".into()
        ))]
    );
    history.messages[1] = response(RequestPart::RetryPrompt {
        call: Some(key),
        source: RetryPromptSource::Validator,
        content: vec![],
        annotations: Annotations::new(),
    });
    let retried = candidate(
        model
            .stream(
                request_with(model.profile(), 2, &history, config),
                &admission,
                CancellationToken::new(),
            )
            .await
            .unwrap()
            .collect()
            .await,
    );
    assert!(
        matches!(retried.parts.as_slice(), [ResponsePart::ToolCall(tool)] if tool.tool_name == "b")
    );
    let refused = model
        .stream(
            request(model.profile(), 3),
            &admission,
            CancellationToken::new(),
        )
        .await
        .unwrap_err();
    assert_eq!(refused.failure.code, "unknown_or_hidden_fixture_tool");
}

#[tokio::test]
async fn fixture_output_modes_and_unicode_follow_the_real_stream() {
    let admission = Admission::default();
    let text = TestModel::new()
        .custom_output(json!("你🙂好λ🦉"))
        .chunk_chars(NonZeroUsize::new(2).unwrap());
    let mut stream = text
        .stream(
            request(text.profile(), 0),
            &admission,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let mut pieces = Vec::new();
    while let Some(event) = stream.next().await {
        if let ModelStreamEvent::PartDelta {
            delta: PartDelta::Text(text),
            ..
        } = event
        {
            pieces.push(text);
        }
    }
    assert_eq!(pieces, ["你🙂", "好λ", "🦉"]);
    let model = TestModel::new().seed(42);
    let schema = nested();
    let expected = generate_schema_value(&schema, 42).unwrap();
    for output in [
        OutputRequirement::Prompted {
            schema: schema.clone(),
        },
        OutputRequirement::Native {
            schema: Some(schema.clone()),
        },
        OutputRequirement::OutputTool {
            declarations: vec![
                tool("first", json!({"const":0})),
                tool("chosen", schema.clone()),
            ],
            forced_choice: Some("chosen".into()),
        },
    ] {
        let result = candidate(
            model
                .stream(
                    request_with(
                        model.profile(),
                        0,
                        &history(),
                        ProjectionOptions {
                            output: output.clone(),
                            ..options()
                        },
                    ),
                    &admission,
                    CancellationToken::new(),
                )
                .await
                .unwrap()
                .collect()
                .await,
        );
        let [part] = result.parts.as_slice() else {
            panic!("expected one output part");
        };
        match (output, part) {
            (OutputRequirement::Prompted { .. }, ResponsePart::Content(Content::Text(json))) => {
                assert_eq!(serde_json::from_str::<Value>(json).unwrap(), expected);
            }
            (
                OutputRequirement::Native { .. },
                ResponsePart::Content(Content::Structured { value, .. }),
            ) => assert_eq!(value, &expected),
            (OutputRequirement::OutputTool { .. }, ResponsePart::OutputCall(call)) => {
                assert_eq!(call.output_name, "chosen");
                assert_eq!(call.arguments, Some(CallArguments::Json(expected.clone())));
            }
            _ => panic!("unexpected fixture output"),
        }
    }
}

#[tokio::test]
async fn fixture_faults_use_establishment_suspension_and_interruption() {
    let admission = Admission::default();
    let model = TestModel::new();
    let refusing = model
        .clone()
        .fault_at(TestFault::Refuse(failure("fixture_refusal")));
    assert_eq!(
        refusing
            .stream(
                request(refusing.profile(), 0),
                &admission,
                CancellationToken::new()
            )
            .await
            .unwrap_err()
            .failure
            .code,
        "fixture_refusal"
    );
    let interrupted = model.clone().fault_at(TestFault::Interrupt {
        after_events: 2,
        failure: failure("midstream"),
    });
    let result = interrupted
        .stream(
            request(interrupted.profile(), 0),
            &admission,
            CancellationToken::new(),
        )
        .await
        .unwrap()
        .collect()
        .await;
    assert!(
        matches!(result.disposition, StreamDisposition::Interrupted { failure, prefix, .. } if failure.code == "midstream" && !prefix.is_empty())
    );
    let truncating = model
        .clone()
        .fault_at(TestFault::Truncate { after_events: 1 });
    let result = truncating
        .stream(
            request(truncating.profile(), 0),
            &admission,
            CancellationToken::new(),
        )
        .await
        .unwrap()
        .collect()
        .await;
    assert!(
        matches!(result.disposition, StreamDisposition::Interrupted { failure, .. } if failure.code == "missing_terminal_frame")
    );
    let suspending = model.fault_at(TestFault::Suspend {
        after_events: 1,
        requirements: owlagent_model::SuspensionRequirements {
            predecessor: "actual".into(),
            continuation: "retained".into(),
        },
    });
    let result = suspending
        .stream(
            request(suspending.profile(), 0),
            &admission,
            CancellationToken::new(),
        )
        .await
        .unwrap()
        .collect()
        .await;
    assert!(matches!(
        result.disposition,
        StreamDisposition::Suspended(_)
    ));
}

fn text_start() -> Step {
    Step::Emit(ProviderEvent::PartStart {
        id: 5,
        kind: PartKind::Text,
    })
}
fn text_delta() -> Step {
    Step::Emit(ProviderEvent::PartDelta {
        id: 5,
        delta: PartDelta::Text("visible".into()),
    })
}
fn text_end() -> Step {
    Step::Emit(ProviderEvent::PartEnd { id: 5, value: None })
}
fn finished() -> Step {
    Step::Emit(ProviderEvent::Finished {
        reason: FinishReason::Stop,
        safe_detail: None,
    })
}

#[tokio::test]
async fn script_pause_never_prefetches_and_cancellation_wins_over_release() {
    let (mut barrier, waiter) = StepBarrier::pair();
    let model = ScriptedModel::from_steps([vec![
        text_start(),
        text_delta(),
        Step::Pause(waiter),
        text_end(),
        finished(),
    ]]);
    let admission = Admission::default();
    let cancel = CancellationToken::new();
    let mut exposed = model
        .stream(request(model.profile(), 0), &admission, cancel.clone())
        .await
        .unwrap();
    assert!(poll!(pin!(barrier.arrived())).is_pending());
    assert!(matches!(
        exposed.next().await,
        Some(ModelStreamEvent::PartStart { .. })
    ));
    assert!(matches!(
        exposed.next().await,
        Some(ModelStreamEvent::PartDelta { .. })
    ));
    assert!(poll!(pin!(barrier.arrived())).is_pending());
    let mut next = pin!(exposed.next());
    assert!(poll!(next.as_mut()).is_pending());
    barrier.arrived().await.unwrap();
    assert!(barrier.release());
    cancel.cancel();
    assert!(
        matches!(next.await, Some(ModelStreamEvent::Interrupted(failure)) if failure.code == "model_cancelled")
    );
    assert!(exposed.next().await.is_none());
    assert!(
        matches!(&exposed.outcome().unwrap().disposition, StreamDisposition::Interrupted { prefix, .. } if prefix == &[ResponsePart::Content(Content::Text("visible".into()))])
    );
}

#[tokio::test]
async fn function_pause_at_finish_is_pull_driven_and_both_sides_can_drop() {
    let (mut barrier, waiter) = StepBarrier::pair();
    let waiter = Mutex::new(Some(waiter));
    let model = FunctionModel::from_steps(move |_, info| {
        assert_eq!(info.turn, 0);
        vec![
            text_start(),
            text_delta(),
            text_end(),
            Step::Pause(waiter.lock().unwrap().take().unwrap()),
            finished(),
        ]
    });
    let admission = Admission::default();
    let mut exposed = model
        .stream(
            request(model.profile(), 0),
            &admission,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    for _ in 0..3 {
        assert!(exposed.next().await.is_some());
    }
    assert!(poll!(pin!(barrier.arrived())).is_pending());
    {
        let mut next = pin!(exposed.next());
        assert!(poll!(next.as_mut()).is_pending());
    }
    barrier.arrived().await.unwrap();
    drop(exposed);
    assert!(!barrier.release());
    assert!(matches!(
        admission.log().as_slice(),
        [common::BudgetLog::Abandoned(_)]
    ));

    let (barrier, waiter) = StepBarrier::pair();
    let fixture = ScriptedModel::from_steps([vec![Step::Pause(waiter), finished()]]);
    let exposed = fixture
        .stream(
            request(fixture.profile(), 0),
            &Admission::default(),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    drop(barrier);
    assert!(
        matches!(exposed.collect().await.disposition, StreamDisposition::Interrupted { failure, .. } if failure.code == "fixture_pause_abandoned")
    );
}

#[tokio::test]
async fn collecting_and_observing_the_same_pull_path_are_equivalent() {
    let model =
        FunctionModel::from_steps(|_, _| vec![text_start(), text_delta(), text_end(), finished()]);
    let first = model
        .stream(
            request(model.profile(), 0),
            &Admission::default(),
            CancellationToken::new(),
        )
        .await
        .unwrap()
        .collect()
        .await;
    let mut second = model
        .stream(
            request(model.profile(), 0),
            &Admission::default(),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let mut events = Vec::new();
    while let Some(event) = second.next().await {
        events.push(event);
    }
    assert_eq!(second.outcome(), Some(&first));
    assert!(matches!(
        events.as_slice(),
        [
            ModelStreamEvent::PartStart { .. },
            ModelStreamEvent::PartDelta { .. },
            ModelStreamEvent::PartEnd { .. },
            ModelStreamEvent::Finished { .. }
        ]
    ));
}
