use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering::SeqCst},
};

use owlagent_core::{
    Content, InputId, InputKey, InputSource, ModelCostInput, ModelCostQuote, PricingCatalog,
    evaluate_cost,
};
use owlagent_harness::{
    Agent, HarnessBuilder, RunInput,
    capability::{CapabilityId, CapabilityState, ResourceRequirement},
    composition::{
        BuildError, MODEL_COST_CAPABILITY_ID, ModelCostCapability, ModelCostPolicy,
        OutputCandidate, OutputContract, OutputSchema,
    },
    run::{RunDisposition, RunOverrides},
    testing::TestRunContext,
};
use owlagent_model::{Model, testing::TestModel};
use serde_json::{Value, json};

use crate::common::{Events, TestCapability, bindings, failure, text_builder};

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "one definition checks typed and erased decoder, validator and dependency parity"
)]
async fn typed_and_erased_share_the_contract_and_dependency_boundary() {
    struct Business(u64); // No Serialize or Clone.
    struct Deps(u64);
    let decodes = Arc::new(AtomicUsize::new(0));
    let validations = Arc::new(AtomicUsize::new(0));
    let contract = OutputContract::with_async_validator(
        OutputSchema::Json(json!({"type": ["null", "integer"], "minimum": 1})),
        {
            let decodes = decodes.clone();
            move |candidate| {
                decodes.fetch_add(1, SeqCst);
                match candidate {
                    OutputCandidate::Json(Value::Null) => Ok(None),
                    OutputCandidate::Json(value) => value
                        .as_u64()
                        .map(Business)
                        .map(Some)
                        .ok_or_else(|| failure("decode_failed")),
                    OutputCandidate::Text(_) => unreachable!(),
                }
            }
        },
        {
            let validations = validations.clone();
            move |value: &Option<Business>| {
                let validations = validations.clone();
                Box::pin(async move {
                    tokio::task::yield_now().await;
                    validations.fetch_add(1, SeqCst);
                    if value.as_ref().is_some_and(|value| value.0 == 0) {
                        Err(failure("invalid_business"))
                    } else {
                        Ok(())
                    }
                })
            }
        },
        |value| value.is_none().then_some(Value::Null),
    );
    let events = Events::default();
    let mut owner = TestCapability::new("reader", &events);
    owner.requirements.dependencies = true;
    owner.enter = Some(Box::new(|cx| {
        Box::pin(async move {
            assert_eq!(cx.deps::<Deps>().unwrap().0, 9);
            assert!(cx.deps::<u64>().is_none());
            Ok(())
        })
    }));
    let agent = HarnessBuilder::<Deps, Option<Business>>::new("business")
        .capability(Arc::new(owner))
        .output(contract)
        .cost_policy(ModelCostPolicy::Disabled)
        .build()
        .unwrap();
    let erased = agent.clone().definition().clone();
    let state = CapabilityState::default();
    let wrong = TestRunContext::bind(
        &erased,
        bindings("wrong").with_erased_dependencies(Arc::new(9_u64)),
        RunOverrides::default(),
        &state,
    );
    assert_eq!(wrong.err().unwrap().code, "run_dependencies_mismatch");
    assert_eq!(
        TestRunContext::bind(
            &erased,
            bindings("missing"),
            RunOverrides::default(),
            &state
        )
        .err()
        .unwrap()
        .code,
        "run_dependencies_missing"
    );
    assert_eq!(events.get(), [] as [std::string::String; 0]);
    let typed = TestRunContext::bind_typed(
        &agent,
        Deps(9),
        bindings("typed"),
        RunOverrides::default(),
        &state,
    )
    .unwrap()
    .enter()
    .await
    .unwrap();
    typed.exit(RunDisposition::Completed).await;
    let dynamic = TestRunContext::bind(
        &erased,
        bindings("erased").with_erased_dependencies(Arc::new(Deps(9))),
        RunOverrides::default(),
        &state,
    )
    .unwrap()
    .enter()
    .await
    .unwrap();
    dynamic.exit(RunDisposition::Completed).await;
    assert_eq!(
        events.get(),
        [
            "bind:reader",
            "enter:reader",
            "exit:reader",
            "bind:reader",
            "enter:reader",
            "exit:reader"
        ]
    );

    let json_output = |value| Some(OutputCandidate::Json(value));
    let result = agent.validate_output(json_output(json!(7))).await.unwrap();
    assert_eq!(result.unwrap().0, 7);
    let result = erased.validate_output(json_output(json!(7))).await.unwrap();
    assert!(result.get::<String>().is_none());
    assert!(result.public_view().is_none());
    let mut result = result.into_typed::<String>().err().unwrap();
    assert_eq!(
        result
            .get::<Option<Business>>()
            .unwrap()
            .as_ref()
            .unwrap()
            .0,
        7
    );
    assert_eq!(validations.load(SeqCst), 2);
    assert_eq!(decodes.load(SeqCst), 2);

    assert_eq!(
        erased.validate_output(None).await.err().unwrap().code,
        "output_missing"
    );
    assert_eq!(
        erased
            .validate_output(Some(OutputCandidate::Text("7".into())))
            .await
            .err()
            .unwrap()
            .code,
        "output_representation_mismatch"
    );
    assert_eq!(
        erased
            .replace_output(&mut result, OutputCandidate::Json(json!(0)))
            .await
            .unwrap_err()
            .code,
        "invalid_business"
    );
    assert_eq!(
        result
            .get::<Option<Business>>()
            .unwrap()
            .as_ref()
            .unwrap()
            .0,
        7
    );
    erased
        .replace_output(&mut result, OutputCandidate::Json(Value::Null))
        .await
        .unwrap();
    assert_eq!(result.public_view(), Some(&Value::Null));
    assert!(
        result
            .into_typed::<Option<Business>>()
            .ok()
            .unwrap()
            .is_none()
    );
    assert_eq!(decodes.load(SeqCst), 4);
    assert_eq!(validations.load(SeqCst), 4);
}

#[tokio::test]
async fn string_output_defaults_to_text_and_runs() {
    let agent = Agent::<(), String>::builder("default-text")
        .cost_policy(ModelCostPolicy::Disabled)
        .build()
        .unwrap();
    assert_eq!(agent.definition().output_schema(), &OutputSchema::Text);
    let input = RunInput {
        key: InputKey {
            source: InputSource::new("test"),
            input_id: InputId::new("input"),
        },
        content: vec![Content::Text("hello".into())],
    };
    let result = agent
        .run((), input, bindings("default-text"), RunOverrides::default())
        .await
        .unwrap();
    assert_eq!(result.outcome.disposition(), &RunDisposition::Completed);
    assert!(result.output.is_some());
}

#[test]
fn cost_and_output_slots_reject_absence_and_conflicts() {
    let builder = || HarnessBuilder::<(), String>::new("slot-test");
    let policy = || ModelCostPolicy::Disabled;
    assert_eq!(
        HarnessBuilder::<(), Value>::new("slot-test")
            .cost_policy(policy())
            .build()
            .err(),
        Some(BuildError::OutputContracts(0))
    );
    assert_eq!(
        builder()
            .text_output()
            .text_output()
            .cost_policy(policy())
            .build()
            .err(),
        Some(BuildError::OutputContracts(2))
    );
    assert_eq!(
        builder().text_output().build().err(),
        Some(BuildError::CostPolicies(0))
    );
    assert_eq!(
        builder()
            .text_output()
            .cost_policy(policy())
            .cost_policy(policy())
            .build()
            .err(),
        Some(BuildError::CostPolicies(2))
    );
    assert_eq!(
        builder()
            .text_output()
            .cost_policy(policy())
            .capability(Arc::new(ModelCostCapability::new(policy())))
            .build()
            .err(),
        Some(BuildError::CostPolicies(2))
    );
    let input: ModelCostInput = serde_json::from_value(json!({
        "selected_model_id": "alias", "provider": "provider", "model": "model", "origin": TestModel::new().profile().route.origin,
        "request_start": "2000-01-01T00:00:00Z", "response_at": "2000-01-01T00:00:01Z",
        "usage": {}, "service_tier": null
    })).unwrap();
    let catalog = Arc::new(PricingCatalog::new("pinned".into(), vec![]));
    let agent = builder()
        .text_output()
        .capability(Arc::new(ModelCostCapability::new(
            ModelCostPolicy::Catalog(catalog.clone()),
        )))
        .build()
        .unwrap();
    assert_eq!(
        agent.definition().evaluate_cost(&input),
        evaluate_cost(&catalog, &input)
    );
    assert_eq!(
        text_builder()
            .build()
            .unwrap()
            .definition()
            .evaluate_cost(&input),
        ModelCostQuote::Disabled
    );
    let custom = builder()
        .text_output()
        .cost_policy(ModelCostPolicy::Custom(Arc::new(|input| {
            assert_eq!(input.selected_model_id.as_deref(), Some("alias"));
            ModelCostQuote::Disabled
        })))
        .build()
        .unwrap();
    assert_eq!(
        custom.definition().evaluate_cost(&input),
        ModelCostQuote::Disabled
    );
}

#[tokio::test]
async fn stable_topology_always_uses_the_earliest_ready_declaration() {
    let events = Events::default();
    let mut a = TestCapability::new("A", &events);
    a.dependencies = vec![CapabilityId::new("B")];
    let agent = text_builder()
        .capability(Arc::new(a))
        .capability(Arc::new(TestCapability::new("B", &events)))
        .capability(Arc::new(TestCapability::new("C", &events)))
        .build()
        .unwrap();
    assert_eq!(
        agent
            .definition()
            .capability_ids()
            .map(CapabilityId::as_str)
            .collect::<Vec<_>>(),
        ["B", "A", "C"]
    );
    let entered = TestRunContext::bind(
        agent.definition(),
        bindings("ordered"),
        RunOverrides::default(),
        &CapabilityState::default(),
    )
    .unwrap()
    .enter()
    .await
    .unwrap();
    entered.exit(RunDisposition::Completed).await;
    assert_eq!(
        events.get(),
        [
            "bind:B", "bind:A", "bind:C", "enter:B", "enter:A", "enter:C", "exit:C", "exit:A",
            "exit:B"
        ]
    );
}

#[test]
fn invalid_graphs_and_skipped_predecessors_fail_before_binding_owners() {
    let events = Events::default();
    let cap = |id: &str, reqs: &[&str]| {
        let mut cap = TestCapability::new(id, &events);
        cap.dependencies = reqs.iter().map(|id| CapabilityId::new(*id)).collect();
        Arc::new(cap)
    };
    let id = CapabilityId::new;
    assert_eq!(
        text_builder().capability(cap("A", &["B"])).build().err(),
        Some(BuildError::MissingDependency {
            owner: id("A"),
            dependency: id("B")
        })
    );
    assert_eq!(
        text_builder().capability(cap("A", &["A"])).build().err(),
        Some(BuildError::SelfDependency(id("A")))
    );
    assert_eq!(
        text_builder()
            .capability(cap("A", &["B"]))
            .capability(cap("B", &["A"]))
            .build()
            .err(),
        Some(BuildError::DependencyCycle)
    );
    assert_eq!(
        text_builder()
            .capability(cap("A", &[]))
            .capability(cap("A", &[]))
            .build()
            .err(),
        Some(BuildError::DuplicateCapability(id("A")))
    );
    assert_eq!(
        text_builder()
            .capability(cap(MODEL_COST_CAPABILITY_ID, &[]))
            .build()
            .err(),
        Some(BuildError::ReservedCapability(id(MODEL_COST_CAPABILITY_ID)))
    );

    let mut optional = TestCapability::new("optional", &events);
    optional.requirements.host_input = ResourceRequirement::SkipIfMissing;
    let agent = text_builder()
        .capability(cap("unrelated", &[]))
        .capability(cap("consumer", &["optional"]))
        .capability(Arc::new(optional))
        .build()
        .unwrap();
    let result = TestRunContext::bind(
        agent.definition(),
        bindings("skipped"),
        RunOverrides::default(),
        &CapabilityState::default(),
    );
    assert_eq!(result.err().unwrap().code, "capability_dependency_unbound");
    assert_eq!(events.get(), [] as [std::string::String; 0]);
}
