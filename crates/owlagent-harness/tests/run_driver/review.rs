use std::{collections::BTreeSet, future::ready, sync::OnceLock};

use owlagent_core::{
    CallKey, DimensionTariff, ModelCostQuote, PricingBand, PricingCatalog, PricingDecline,
    PricingMatcher, PricingRuleFamily, PricingTier, ServiceTier, UsageCounter, validate_history,
};
use owlagent_harness::composition::CatalogModelCostCapability;
use owlagent_model::{
    BudgetDisposition, CancellationToken, DispatchObservation, DispatchRequest, DispatchStream,
    EstablishError, GenerationAdmission, Metadata, Model, ModelProfile, ModelStream,
    ModelStreamRequest, NativeEffectEvidence, PartDelta, ProviderEvent, ReplayBytes, establish,
    recovery::{GenerationProjector, ModelFallback, SelfHealingModel},
    testing::fixture_profile,
};
use time::OffsetDateTime;
use tokio::sync::Notify;

use super::*;

// Unlike FunctionModel, this fixture has no implicit served ID at establishment.
struct DirectModel<F> {
    profile: ModelProfile,
    dispatch: F,
}

impl<F> DirectModel<F> {
    fn new(dispatch: F) -> Self {
        Self {
            profile: fixture_profile(),
            dispatch,
        }
    }
}

impl<F> Model for DirectModel<F>
where
    F: Fn(DispatchRequest) -> Result<DispatchStream, DispatchError> + Send + Sync,
{
    fn profile(&self) -> &ModelProfile {
        &self.profile
    }

    fn stream<'a>(
        &'a self,
        request: ModelStreamRequest,
        admission: &'a dyn GenerationAdmission,
        cancel: CancellationToken,
    ) -> ModelFuture<'a, Result<ModelStream, EstablishError>> {
        Box::pin(establish(
            &self.profile,
            request,
            admission,
            cancel,
            Transport::InMemory,
            |request| ready((self.dispatch)(request)),
        ))
    }
}

fn text_frames(value: &str) -> [ProviderEvent; 2] {
    [
        ProviderEvent::PartStart {
            id: 1,
            kind: PartKind::Text,
        },
        ProviderEvent::PartEnd {
            id: 1,
            value: Some(PartValue::Text(value.into())),
        },
    ]
}

fn stop() -> ProviderEvent {
    ProviderEvent::Finished {
        reason: FinishReason::Stop,
        safe_detail: None,
    }
}

fn priced_agent(served: &str) -> Agent<(), String> {
    use DimensionTariff::Included;
    use UsageCounter::{
        CacheRead, CacheWrite, Input, InputAudio, InputOther, Output, OutputAudio, OutputOther,
        Reasoning,
    };
    let band = |rule: &str| PricingBand {
        rule_id: rule.into(),
        max_input_tokens: None,
        unit_divisor: std::num::NonZeroU64::MIN,
        currency: owlagent_core::CurrencyCode::default(),
        rounding: None,
        tariffs: [Input, Output]
            .into_iter()
            .map(|counter| (counter, DimensionTariff::Rate("1".parse().unwrap())))
            .chain(
                [
                    CacheRead,
                    CacheWrite,
                    Reasoning,
                    InputAudio,
                    InputOther,
                    OutputAudio,
                    OutputOther,
                ]
                .into_iter()
                .map(|counter| (counter, Included)),
            )
            .collect(),
    };
    let catalog = PricingCatalog::new(
        "observed".into(),
        vec![PricingRuleFamily {
            matcher: PricingMatcher {
                provider: Some("openai".into()),
                model: Some(served.into()),
                route: None,
            },
            effective_from: OffsetDateTime::UNIX_EPOCH,
            effective_until: None,
            tiers: vec![
                PricingTier {
                    service_tier: None,
                    bands: vec![band("default")],
                },
                PricingTier {
                    service_tier: Some(ServiceTier::new("priority")),
                    bands: vec![band("priority")],
                },
            ],
        }],
    );
    HarnessBuilder::new("observed-pricing")
        .output(OutputContract::text())
        .capability(Arc::new(CatalogModelCostCapability::new(Arc::new(catalog))))
        .build()
        .unwrap()
}

#[tokio::test]
async fn late_served_id_and_tier_finalize_one_immutable_reported_record() {
    for (served, tier) in [("x".repeat(513), "fast"), (r#"\""#.repeat(512), "unknown")] {
        let late_id = served.clone();
        let mut model = DirectModel::new(move |_: DispatchRequest| {
            let first = stream::iter([ProviderEvent::Usage(usage(1, Some(5), Some(2)))]);
            let mut later = usage(2, Some(4), Some(3));
            later.mode = UsageUpdateMode::Incremental;
            let frame = ProviderEvent::Metadata {
                update: Metadata {
                    served_id: Some(late_id.clone()),
                    price_context: owlagent_core::PriceContext::from_service_tier(
                        ServiceTier::new(tier),
                    )
                    .unwrap(),
                    ..Metadata::default()
                },
                usage: Some(Box::new(later)),
                native_effects: Vec::new(),
            };
            let last = stream::iter(
                [frame]
                    .into_iter()
                    .chain(text_frames("done"))
                    .chain([stop()]),
            );
            Ok(DispatchStream::new(first.chain(last), Transport::InMemory))
        });
        model.profile.route.origin.adapter = "openai".into();
        let host = TestHost::new(Arc::new(model));
        let (_, result) = drain(priced_agent(&served).stream(
            (),
            input(),
            host.bindings().0,
            RunOverrides::default(),
        ))
        .await;
        assert_eq!(result.outcome.disposition(), &RunDisposition::Completed);
        assert_eq!(result.usage.tokens.input_tokens, Some(9));
        assert_eq!(result.usage.tokens.output_tokens, Some(5));
        let record = &result.usage_snapshot.records[0];
        assert_eq!(&record.model, &served);
        assert_eq!(record.revision, 1);
        match tier {
            "fast" => assert!(
                matches!(&record.valuation, ModelCostQuote::Applied { matched_rule_id, amount, .. } if matched_rule_id == "priority" && amount.to_string() == "14"),
                "observed quote: {:?}",
                record.valuation
            ),
            _ => assert!(matches!(
                &record.valuation,
                ModelCostQuote::Declined {
                    reason: PricingDecline::UnknownTier,
                    ..
                }
            )),
        }
        assert!(result.pending.accounting_gap.is_none());
        let host = host.evidence();
        assert_eq!(host.offers.len(), 1);
        assert_eq!(host.snapshots[&record.key.usage_id], result.usage_snapshot);
    }
}

#[tokio::test]
async fn open_generation_exposes_samples_without_committing_provisional_attribution() {
    let (mut pause, waiter) = StepBarrier::pair();
    let initial = Metadata {
        served_id: Some("provisional".into()),
        ..Metadata::default()
    };
    let final_id = Metadata {
        served_id: Some("final".into()),
        ..Metadata::default()
    };
    let fixture = ScriptedModel::from_steps([vec![
        Step::Emit(ProviderEvent::Metadata {
            update: initial,
            usage: Some(Box::new(usage(1, Some(5), Some(7)))),
            native_effects: Vec::new(),
        }),
        Step::Pause(waiter),
        Step::Emit(ProviderEvent::Metadata {
            update: final_id,
            usage: None,
            native_effects: Vec::new(),
        }),
        Step::Emit(ProviderEvent::PartStart {
            id: 1,
            kind: PartKind::Text,
        }),
        Step::Emit(ProviderEvent::PartEnd {
            id: 1,
            value: Some(PartValue::Text("done".into())),
        }),
        Step::Emit(stop()),
    ]]);
    let host = TestHost::new(Arc::new(fixture));
    let stream = text_agent().stream((), input(), host.bindings().0, RunOverrides::default());
    let handle = stream.usage_recovery();
    let task = tokio::spawn(drain(stream));
    pause.arrived().await.unwrap();
    let (snapshot, pending) = handle.read();
    assert_eq!(snapshot.records.len(), 0);
    let provisional = pending.provisional.unwrap();
    assert_eq!(provisional.served_id.as_deref(), Some("provisional"));
    assert_eq!(provisional.usage.usage.counts.input_tokens, Some(5));
    assert!(pause.release());
    let (_, result) = task.await.unwrap();
    assert_eq!(result.usage_snapshot.records[0].model, "final");
    assert!(result.pending.provisional.is_none());
}

#[tokio::test]
async fn cancelled_metadata_frame_and_uncertain_dispatch_preserve_observed_attribution() {
    let token = Arc::new(OnceLock::<CancellationToken>::new());
    let gate = token.clone();
    let meta = Metadata {
        served_id: Some("m".repeat(1024)),
        price_context: owlagent_core::PriceContext::from_service_tier(ServiceTier::new("priority"))
            .unwrap(),
        ..Metadata::default()
    };
    let update = usage(1, Some(17), Some(6));
    let model = FunctionModel::new({
        let meta = meta.clone();
        let update = update.clone();
        move |_, _| {
            let gate = gate.clone();
            stream::iter([ProviderEvent::Metadata {
                update: meta.clone(),
                usage: Some(Box::new(update.clone())),
                native_effects: Vec::new(),
            }])
            .inspect(move |_| gate.get().expect("Host token").cancel())
        }
    });
    let host = TestHost::new(Arc::new(model));
    let (bindings, cancellation) = host.bindings();
    token.set(cancellation).unwrap();
    let result = text_agent()
        .run((), input(), bindings, RunOverrides::default())
        .await
        .unwrap();
    assert_eq!(result.outcome.disposition(), &RunDisposition::Cancelled);
    assert_eq!(result.usage.tokens.input_tokens, Some(17));
    assert_eq!(
        Some(&result.usage_snapshot.records[0].model),
        meta.served_id.as_ref()
    );
    assert!(host.evidence().holds.values().any(|hold| matches!(hold, BudgetDisposition::Reconcile(evidence) if evidence.price_context == meta.price_context)));

    let observed = DispatchObservation {
        metadata: meta.clone(),
        usage: Some(update),
        native_effects: Vec::new(),
    };
    let fixture = ScriptedModel::new([Turn::Reject(DispatchError {
        cause: None,
        failure: Box::new(error("uncertain", ErrorKind::ModelOrTransport)),
        disposition: DispatchFailure::UncertainObserved(Box::new(observed)),
    })]);
    let host = TestHost::new(Arc::new(fixture));
    let result = text_agent()
        .run((), input(), host.bindings().0, RunOverrides::default())
        .await
        .unwrap();
    assert_eq!(failed(&result).code, "uncertain");
    assert_eq!(result.usage.requests, 1);
    assert_eq!(result.usage.tokens.input_tokens, Some(17));
    assert_eq!(
        Some(&result.usage_snapshot.records[0].model),
        meta.served_id.as_ref()
    );
    assert_eq!(
        host.evidence().snapshots[&result.usage_snapshot.scope.usage_id],
        result.usage_snapshot
    );
}

fn native(response: owlagent_core::ResponseId) -> NativeEffectEvidence {
    NativeEffectEvidence {
        key: CallKey {
            response_id: response,
            ordinal: 0,
        },
        kind: "search".into(),
        provider_call_id: "native-call".into(),
        result_observed: false,
    }
}

#[tokio::test]
async fn metadata_only_and_initial_native_effects_close_the_tool_surface() {
    let late = FunctionModel::new(|_, info| {
        stream::iter(
            [ProviderEvent::Metadata {
                update: Metadata::default(),
                usage: None,
                native_effects: vec![native(info.response_id)],
            }]
            .into_iter()
            .chain(text_frames("with native activity"))
            .chain([stop()]),
        )
    });
    let initial = DirectModel::new(|request: DispatchRequest| {
        let mut opened = DispatchStream::new(
            stream::iter(
                text_frames("with native activity")
                    .into_iter()
                    .chain([stop()]),
            ),
            Transport::InMemory,
        );
        opened
            .initial_native_effects
            .push(native(request.binding.response));
        Ok(opened)
    });
    for model in [Arc::new(late) as Arc<dyn Model>, Arc::new(initial)] {
        let invocations = Arc::new(AtomicUsize::new(0));
        let count = invocations.clone();
        let agent = HarnessBuilder::new("closed")
            .cost_policy(ModelCostPolicy::Disabled)
            .max_output_retries(2)
            .output(OutputContract::new(
                OutputSchema::Text,
                |_| Ok(()),
                move |()| {
                    count.fetch_add(1, Ordering::SeqCst);
                    Err(error("business", ErrorKind::OutputOrLimit))
                },
                |()| None,
            ))
            .build()
            .unwrap();
        let host = TestHost::new(model);
        let result = agent
            .run((), input(), host.bindings().0, RunOverrides::default())
            .await
            .unwrap();
        assert_eq!(failed(&result).code, "unsupported_tool_surface");
        assert_ne!(
            failed(&result).effect,
            Some(EffectDisposition::NotDispatched)
        );
        assert_eq!(invocations.load(Ordering::SeqCst), 0);
        assert_eq!(host.evidence().admissions.len(), 1);
        assert_eq!(result.pending.native_effects.len(), 1);
        assert!(!result.pending.native_effects[0].result_observed);
    }
}

#[tokio::test]
async fn cooperative_attempt_entry_cancellation_cannot_deliver_post_run_work() {
    struct Cooperative {
        id: CapabilityId,
        started: Arc<Notify>,
    }
    impl Capability for Cooperative {
        fn id(&self) -> &CapabilityId {
            &self.id
        }
        fn on_attempt_enter<'a>(
            &'a self,
            cx: AgentContext<'a>,
            _: &'a AttemptFacts,
        ) -> ModelFuture<'a, Result<(), SafeFailure>> {
            Box::pin(async move {
                self.started.notify_one();
                cx.cancellation().cancelled().await;
                Err(error("cooperative_hook", ErrorKind::CapabilityOrLifecycle))
            })
        }
    }
    let (builder, _) = owners(None, true);
    let started = Arc::new(Notify::new());
    let agent = builder
        .capability(Arc::new(Cooperative {
            id: CapabilityId::new("cooperate"),
            started: started.clone(),
        }))
        .build()
        .unwrap();
    let host = TestHost::new(Arc::new(TestModel::new()));
    let (bindings, token) = host.bindings();
    let task = tokio::spawn(agent.run((), input(), bindings, RunOverrides::default()));
    started.notified().await;
    token.cancel();
    let result = task.await.unwrap().unwrap();
    assert_eq!(result.outcome.disposition(), &RunDisposition::Cancelled);
    assert_eq!(
        result.outcome.cancelled_entry_failure().unwrap().code,
        "cooperative_hook"
    );
    assert!(result.post_run.is_none());
    assert_eq!(host.evidence().admissions.len(), 0);
}

#[tokio::test]
async fn nonpublic_interrupted_prefix_never_creates_an_invalid_public_response() {
    let model = FunctionModel::new(|_, _| {
        stream::iter([
            ProviderEvent::PartStart {
                id: 2,
                kind: PartKind::ReasoningSummary {
                    provenance: "fixture".into(),
                    item: None,
                    summary_index: None,
                },
            },
            ProviderEvent::PartEnd {
                id: 2,
                value: Some(PartValue::Text("not an answer".into())),
            },
            ProviderEvent::PartStart {
                id: 3,
                kind: PartKind::PrivateReasoning,
            },
            ProviderEvent::PartEnd {
                id: 3,
                value: Some(PartValue::Private(ReplayBytes::new("private".into()))),
            },
        ])
    });
    let host = TestHost::new(Arc::new(model));
    let (_, result) =
        drain(text_agent().stream((), input(), host.bindings().0, RunOverrides::default())).await;
    assert_eq!(failed(&result).kind, ErrorKind::ModelOrTransport);
    assert_eq!(result.history.messages.len(), 1);
    assert!(
        validate_history(
            &result.history.scope,
            &result.history,
            &BTreeSet::new(),
            None
        )
        .is_ok()
    );
}

#[tokio::test]
async fn publishes_atomic_and_chunked_text_once_without_nonpublic_parts() {
    for chunked in [false, true] {
        let model = FunctionModel::new(move |_, _| {
            let mut events = vec![
                ProviderEvent::PartStart {
                    id: 2,
                    kind: PartKind::ReasoningSummary {
                        provenance: "fixture".into(),
                        item: None,
                        summary_index: None,
                    },
                },
                ProviderEvent::PartDelta {
                    id: 2,
                    delta: PartDelta::Text("hidden summary".into()),
                },
                ProviderEvent::PartEnd { id: 2, value: None },
                ProviderEvent::PartStart {
                    id: 3,
                    kind: PartKind::PrivateReasoning,
                },
                ProviderEvent::PartDelta {
                    id: 3,
                    delta: PartDelta::Private(ReplayBytes::new("hidden".into())),
                },
                ProviderEvent::PartEnd { id: 3, value: None },
                ProviderEvent::PartStart {
                    id: 1,
                    kind: PartKind::Text,
                },
            ];
            if chunked {
                events.extend(["one", " two"].map(|text| ProviderEvent::PartDelta {
                    id: 1,
                    delta: PartDelta::Text(text.into()),
                }));
            }
            events.extend([
                ProviderEvent::PartEnd {
                    id: 1,
                    value: Some(PartValue::Text("one two".into())),
                },
                stop(),
            ]);
            stream::iter(events)
        });
        let host = TestHost::new(Arc::new(model));
        let (events, result) =
            drain(text_agent().stream((), input(), host.bindings().0, RunOverrides::default()))
                .await;
        assert_eq!(result.output.as_deref(), Some("one two"));
        let deltas: Vec<_> = events
            .iter()
            .filter_map(|event| match event {
                HarnessObservation::ModelTextDelta { part, text, .. } => {
                    Some((*part, text.as_str()))
                }
                _ => None,
            })
            .collect();
        if chunked {
            assert_eq!(deltas, [(1, "one"), (1, " two")]);
        } else {
            assert_eq!(deltas, [(1, "one two")]);
        }
    }
}

#[tokio::test]
async fn model_recovery_wrappers_are_rejected_before_dispatch_or_started() {
    let model: Arc<dyn Model> =
        Arc::new(FunctionModel::new(|_, _| -> stream::Empty<ProviderEvent> {
            panic!("wrapper must not dispatch")
        }));
    let projector: Arc<dyn GenerationProjector> =
        Arc::new(|_: &_, _: &_, _| panic!("wrapper must not project"));
    let fallback = ModelFallback::new(model.clone(), [], &projector).unwrap();
    let healing = SelfHealingModel::new(model, &projector);
    for wrapper in [Arc::new(fallback) as Arc<dyn Model>, Arc::new(healing)] {
        let host = TestHost::new(wrapper);
        let (events, result) =
            drain(text_agent().stream((), input(), host.bindings().0, RunOverrides::default()))
                .await;
        assert_eq!(failed(&result).code, "model_recovery_unsupported");
        assert_eq!(events.len(), 0);
        assert_eq!(host.evidence().admissions.len(), 0);
        assert_eq!(result.pending.holds.len(), 0);
        assert_eq!(result.pending.unfenced.len(), 0);
    }
}

#[tokio::test]
async fn prompted_numbers_match_native_json() {
    fn agent(projection: JsonProjection) -> Agent<(), Value> {
        HarnessBuilder::new("numbers")
            .cost_policy(ModelCostPolicy::Disabled)
            .output(
                OutputContract::new(
                    OutputSchema::Json(Value::Bool(true)),
                    |candidate| {
                        let OutputCandidate::Json(value) = candidate else {
                            panic!("expected structured output")
                        };
                        Ok(value)
                    },
                    |_| Ok(()),
                    |value| Some(value.clone()),
                )
                .json_projection(projection),
            )
            .build()
            .unwrap()
    }
    let literal = r#"{"nested":[{"price":1.25},1e3,-0,18446744073709551615]}"#;
    let expected: Value = serde_json::from_str(literal).unwrap();
    let body = expected.clone();
    let native = FunctionModel::new(move |_, _| {
        stream::iter([
            ProviderEvent::PartStart {
                id: 1,
                kind: PartKind::Structured {
                    role: "output".into(),
                },
            },
            ProviderEvent::PartEnd {
                id: 1,
                value: Some(PartValue::Json(body.clone())),
            },
            stop(),
        ])
    });
    let prompted = FunctionModel::new(move |_, _| {
        stream::iter(text_frames(literal).into_iter().chain([stop()]))
    });
    for (projection, model) in [
        (
            JsonProjection::NativeSchema,
            Arc::new(native) as Arc<dyn Model>,
        ),
        (JsonProjection::Prompted, Arc::new(prompted)),
    ] {
        let host = TestHost::new(model);
        let result = agent(projection)
            .run((), input(), host.bindings().0, RunOverrides::default())
            .await
            .unwrap();
        let value = result.output.unwrap();
        assert_eq!(value, expected);
        assert!(value["nested"][0]["price"].is_number());
        for number in &value["nested"].as_array().unwrap()[1..] {
            assert!(number.is_number());
        }
    }
}

#[tokio::test]
async fn ordinary_structured_input_and_answer_count_once_as_conversation_not_tool_results() {
    let reply = json!({"total":"文"});
    let host = TestHost::new(Arc::new(TestModel::new().custom_output(reply.clone())));
    let validator_calls = AtomicUsize::new(0);
    let agent = HarnessBuilder::new("measure")
        .max_output_retries(1)
        .cost_policy(ModelCostPolicy::Disabled)
        .output(OutputContract::new(
            OutputSchema::Json(Value::Bool(true)),
            Ok,
            move |_| {
                if validator_calls.fetch_add(1, Ordering::SeqCst) == 0 {
                    Err(error("business", ErrorKind::OutputOrLimit))
                } else {
                    Ok(())
                }
            },
            |_| None,
        ))
        .build()
        .unwrap();
    let mut input = input();
    let data = json!({"request":"🦉", "price":1.25});
    input.content = vec![Content::Structured {
        role: "input".into(),
        value: data.clone(),
    }];
    let result = agent
        .run((), input, host.bindings().0, RunOverrides::default())
        .await
        .unwrap();
    assert_eq!(result.usage_snapshot.records.len(), 2);
    let context = |index: usize| {
        result.usage_snapshot.records[index]
            .context
            .as_ref()
            .unwrap()
    };
    assert_eq!(context(0).conversation.occurrences, 1);
    assert_eq!(
        context(0).conversation.characters,
        data.to_string().chars().count() as u64
    );
    let Message::Request(retry) = &result.history.messages[2] else {
        panic!("missing retry")
    };
    let RequestPart::RetryPrompt { content, .. } = &retry.parts[0] else {
        panic!("missing retry part")
    };
    let Content::Text(prompt) = &content[0] else {
        panic!("missing retry message")
    };
    assert_eq!(
        context(1).conversation.characters,
        context(0).conversation.characters
            + (reply.to_string().chars().count() + prompt.chars().count()) as u64
    );
    assert_eq!(context(1).conversation.occurrences, 3);
    assert_eq!([context(0).results, context(1).results], [0, 0]);
}

#[tokio::test]
async fn open_generation_usage_recovery_includes_initial_usage_from_stream_establishment() {
    let arrived = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let arrived_tx = arrived.clone();
    let release_rx = release.clone();
    let model = DirectModel::new(move |_| {
        let arrived = arrived_tx.clone();
        let release = release_rx.clone();
        let events = stream::unfold(0_u8, move |step| {
            let arrived = arrived.clone();
            let release = release.clone();
            async move {
                match step {
                    0 => Some((
                        ProviderEvent::Usage(UsageUpdate {
                            position: 2,
                            mode: UsageUpdateMode::Incremental,
                            usage: RequestUsage {
                                counts: Usage {
                                    input_tokens: Some(7),
                                    ..Usage::default()
                                },
                                ..RequestUsage::default()
                            },
                        }),
                        1,
                    )),
                    1 => {
                        arrived.notify_one();
                        release.notified().await;
                        Some((
                            ProviderEvent::PartStart {
                                id: 1,
                                kind: PartKind::Text,
                            },
                            2,
                        ))
                    }
                    2 => Some((
                        ProviderEvent::PartEnd {
                            id: 1,
                            value: Some(PartValue::Text("done".into())),
                        },
                        3,
                    )),
                    3 => Some((stop(), 4)),
                    _ => None,
                }
            }
        });
        let mut opened = DispatchStream::new(events, Transport::InMemory);
        opened.initial_usage = Some(UsageUpdate {
            position: 1,
            mode: UsageUpdateMode::Incremental,
            usage: RequestUsage {
                counts: Usage {
                    input_tokens: Some(5),
                    ..Usage::default()
                },
                ..RequestUsage::default()
            },
        });
        Ok(opened)
    });
    let host = TestHost::new(Arc::new(model));
    let stream = text_agent().stream((), input(), host.bindings().0, RunOverrides::default());
    let handle = stream.usage_recovery();
    let task = tokio::spawn(drain(stream));
    arrived.notified().await;
    let (_, pending) = handle.read();
    let provisional = pending.provisional.expect("open provisional usage");
    assert_eq!(provisional.usage.usage.counts.input_tokens, Some(12));
    release.notify_one();
    let (_, result) = task.await.unwrap();
    assert_eq!(
        result.usage_snapshot.records[0].usage.counts.input_tokens,
        Some(12)
    );
    assert!(result.pending.provisional.is_none());
}
