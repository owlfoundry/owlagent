use std::{
    cell::Cell,
    collections::BTreeSet,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst},
    },
    time::{Duration, Instant},
};

use owlagent_core::BoxFuture;
use owlagent_core::{
    ContributionKey, ModelAttemptId, ModelCallId, ResponseId, SafeFailure, UsageId, UsageRecordId,
};
use owlagent_harness::{
    capability::{Binding, CapabilityState, ResourceRequirement},
    run::{
        BudgetLimits, BudgetUsage, EgressPolicy, HostConfiguration, ModelBinding,
        ModelRequirements, RunBindings, RunDisposition, RunLimits, RunMode, RunOverrides, RunUse,
    },
    testing::{TestHost, TestRunContext},
};
use owlagent_model::{
    AdmittedGeneration, CancellationToken, GenerationAdmission, GenerationAdmissionRequest,
    GenerationBinding, GenerationLimits, Model, ModelProfileOverride, ModelRoute, ModelSelector,
    NewGenerationReason, ProviderCatalog, Support, testing::TestModel,
};
use owlagent_storage::{
    StoreError,
    reference::InMemoryStateBlobStore,
    state::{PinId, StateBlobStore, StateStoreConfig},
};

use crate::common::{Events, TestCapability, bindings, identity, text_builder};

fn set<const N: usize>(entries: [&str; N]) -> BTreeSet<String> {
    entries.into_iter().map(str::to_owned).collect()
}

fn selector(id: &str) -> ModelSelector {
    let route = TestModel::new().profile().route.clone();
    ModelSelector {
        scope: route.scope,
        dialect: route.dialect,
        id: id.to_owned(),
    }
}

fn with_model<'a>(run: &str, model: ModelBinding<'a>) -> RunBindings<'a> {
    RunBindings::new(
        identity(run),
        model,
        Arc::new(|_, _| true),
        CancellationToken::new(),
    )
}

#[test]
#[expect(
    clippy::too_many_lines,
    reason = "one admission compares definition, Host, parent and Run restrictions"
)]
fn effective_limits_inherit_intersect_and_enforce_explicit_denial() {
    let now = Instant::now();
    let parent = text_builder()
        .limits(RunLimits {
            budget: BudgetLimits {
                requests: Some(6),
                input_tokens: Some(20),
                ..Default::default()
            },
            deadline: Some(now + Duration::from_secs(60)),
            grants: Some(set(["x", "y"])),
            allowed_hosts: Some(set(["b", "c"])),
            ..Default::default()
        })
        .build()
        .unwrap();
    let child = text_builder()
        .limits(RunLimits {
            budget: BudgetLimits {
                requests: Some(8),
                total_tokens: Some(70),
                ..Default::default()
            },
            deadline: Some(now + Duration::from_secs(120)),
            grants: Some(set(["w", "x", "y"])),
            allowed_hosts: Some(set(["a", "b", "c"])),
            private_network_access: Some(owlagent_core::PrivateNetworkAccess::AllowLocal),
        })
        .build()
        .unwrap();
    let state = CapabilityState::default();
    let parent = TestRunContext::bind(
        parent.definition(),
        bindings("parent"),
        RunOverrides::default(),
        &state,
    )
    .unwrap();
    let host = HostConfiguration {
        limits: RunLimits {
            budget: BudgetLimits {
                requests: Some(7),
                output_tokens: Some(13),
                ..Default::default()
            },
            grants: Some(set(["x", "y", "z"])),
            allowed_hosts: Some(set(["a", "b"])),
            deadline: Some(now + Duration::from_secs(90)),
            private_network_access: Some(owlagent_core::PrivateNetworkAccess::AllowLocal),
        },
        mode: RunMode::InlineChild,
        deferred_tools_supported: true,
        ..Default::default()
    };
    let bind_child = |overrides| {
        TestRunContext::bind(
            child.definition(),
            bindings("child")
                .replace_host_configuration(host.clone())
                .with_parent_configuration(parent.configuration()),
            overrides,
            &state,
        )
    };
    let inherited = bind_child(RunOverrides::default()).unwrap();
    let config = inherited.configuration();
    assert!(!config.deferred_tools());
    assert_eq!(config.mode(), RunMode::InlineChild);
    assert_eq!(
        config.limits(),
        &RunLimits {
            budget: BudgetLimits {
                tool_calls: None,
                requests: Some(6),
                input_tokens: Some(20),
                output_tokens: Some(13),
                total_tokens: Some(70)
            },
            deadline: Some(now + Duration::from_secs(60)),
            grants: Some(set(["x", "y"])),
            allowed_hosts: Some(set(["b"])),
            private_network_access: Some(owlagent_core::PrivateNetworkAccess::Deny),
        }
    );
    let restricted = bind_child(RunOverrides {
        limits: RunLimits {
            budget: BudgetLimits {
                requests: Some(100),
                input_tokens: Some(4),
                total_tokens: Some(10),
                ..Default::default()
            },
            deadline: Some(now + Duration::from_secs(30)),
            grants: Some(set([])),
            allowed_hosts: Some(set([])),
            ..Default::default()
        },
        ..Default::default()
    })
    .unwrap();
    let limits = restricted.configuration().limits();
    assert_eq!(
        limits.budget,
        BudgetLimits {
            tool_calls: None,
            requests: Some(6),
            input_tokens: Some(4),
            output_tokens: Some(13),
            total_tokens: Some(10)
        }
    );
    assert_eq!(limits.deadline, Some(now + Duration::from_secs(30)));
    assert_eq!(limits.grants, Some(set([])));
    assert_eq!(limits.allowed_hosts, Some(set([])));
    assert_eq!(
        bind_child(RunOverrides {
            deferred_tools: Some(true),
            ..Default::default()
        })
        .err()
        .unwrap()
        .code,
        "deferred_tools_unsupported"
    );
    let deferred = RunOverrides {
        deferred_tools: Some(true),
        ..Default::default()
    };
    assert_eq!(
        TestRunContext::bind(
            child.definition(),
            bindings("no-deferred"),
            deferred.clone(),
            &state
        )
        .err()
        .unwrap()
        .code,
        "deferred_tools_unsupported"
    );
    let supported = HostConfiguration {
        deferred_tools_supported: true,
        ..Default::default()
    };
    assert_eq!(
        TestRunContext::bind(
            child.definition(),
            bindings("no-sink").replace_host_configuration(supported.clone()),
            deferred.clone(),
            &state,
        )
        .err()
        .unwrap()
        .code,
        "checkpoint_sink_required"
    );
    let bound = TestRunContext::bind(
        child.definition(),
        TestHost::new(Arc::new(TestModel::new()))
            .checkpoint_bindings()
            .0
            .replace_host_configuration(supported),
        deferred,
        &state,
    )
    .unwrap();
    assert!(bound.configuration().deferred_tools());
    let model = ModelBinding::new(Arc::new(TestModel::new()), EgressPolicy::Unrestricted);
    let rejected = TestRunContext::bind(
        child.definition(),
        with_model("unrestricted", model),
        RunOverrides::default(),
        &state,
    );
    assert_eq!(rejected.err().unwrap().code, "model_egress_unenforceable");

    let mut owner = TestCapability::new("network", &Events::default());
    owner.requirements.egress = EgressPolicy::AllowedHosts(set(["outside"]));
    let restricted = text_builder()
        .capability_arc(Arc::new(owner))
        .limits(parent.configuration().limits().clone())
        .build()
        .unwrap();
    assert_eq!(
        TestRunContext::bind(
            restricted.definition(),
            bindings("egress"),
            RunOverrides::default(),
            &state
        )
        .err()
        .unwrap()
        .code,
        "capability_egress_unenforceable"
    );
}

#[test]
fn selected_routes_must_resolve_and_match_the_concrete_adapter_on_each_bind() {
    let preferred = selector("default-alias");
    let requested = selector("custom-alias");
    let agent = text_builder()
        .model_requirements(ModelRequirements {
            default: Some(preferred.clone()),
            allowed_overrides: BTreeSet::from([requested.clone(), selector("unknown-alias")]),
            ..Default::default()
        })
        .build()
        .unwrap();
    let state = CapabilityState::default();
    let model = Arc::new(TestModel::new());
    let mut catalog = ProviderCatalog::default();
    catalog
        .insert(
            model.profile(),
            [preferred.id.clone(), requested.id.clone()],
        )
        .unwrap();
    let catalog_bind = |model_selection| {
        TestRunContext::bind(
            agent.definition(),
            with_model(
                "catalog",
                ModelBinding::new(model.clone(), EgressPolicy::LocalOnly)
                    .with_provider_catalog(&catalog),
            ),
            RunOverrides {
                model: model_selection,
                ..Default::default()
            },
            &state,
        )
    };
    let first = catalog_bind(None).unwrap();
    assert_eq!(first.configuration().model(), &preferred);
    let second = catalog_bind(Some(requested.clone())).unwrap();
    assert_eq!(second.configuration().model(), &requested);
    assert_eq!(second.model_profile().route, model.profile().route);
    assert_eq!(
        catalog_bind(Some(selector("unauthorized-alias")))
            .err()
            .unwrap()
            .code,
        "model_override_denied"
    );
    assert_eq!(
        catalog_bind(Some(selector("unknown-alias")))
            .err()
            .unwrap()
            .code,
        "unknown_model"
    );
    assert_eq!(
        TestRunContext::bind(
            text_builder().build().unwrap().definition(),
            with_model(
                "exact-only",
                ModelBinding::new(model.clone(), EgressPolicy::LocalOnly)
            ),
            RunOverrides {
                model: None,
                ..Default::default()
            },
            &state
        )
        .unwrap()
        .configuration()
        .model(),
        &selector("test-model")
    );

    let resolutions = Cell::new(0);
    let resolver = |selection: &ModelSelector| {
        assert_eq!(selection, &preferred);
        resolutions.set(resolutions.get() + 1);
        let mut profile = model.profile().clone();
        profile.route.origin.endpoint_or_deployment = "unauthorized-deployment".into();
        Ok(profile)
    };
    let mismatch = TestRunContext::bind(
        agent.definition(),
        with_model(
            "mismatch",
            ModelBinding::new(model.clone(), EgressPolicy::LocalOnly).with_resolver(&resolver),
        ),
        RunOverrides::default(),
        &state,
    );
    assert_eq!(mismatch.err().unwrap().code, "model_adapter_route_mismatch");
    assert_eq!(resolutions.get(), 1);
    assert_eq!(first.configuration().model(), &preferred);
}

#[test]
fn resolved_profile_cannot_expand_the_concrete_adapter() {
    let definition = text_builder().build().unwrap();
    let state = CapabilityState::default();
    let model = Arc::new(TestModel::new().profile_override(&ModelProfileOverride {
        media_bytes: Some(Support::Unknown),
        context_limit: Some(400),
        ..ModelProfileOverride::default()
    }));
    let model_binding = || ModelBinding::new(model.clone(), EgressPolicy::LocalOnly);
    let bind = |model| {
        TestRunContext::bind(
            definition.definition(),
            with_model("profile", model),
            RunOverrides::default(),
            &state,
        )
    };

    let widened_resolver = |_: &ModelSelector| {
        let mut profile = model.profile().clone();
        profile.capabilities.media_bytes = Support::Yes;
        Ok(profile)
    };
    let widened = bind(model_binding().with_resolver(&widened_resolver));
    assert_eq!(
        widened.err().unwrap().code,
        "model_adapter_profile_mismatch"
    );

    let mut oversized = model.profile().clone();
    oversized.capabilities.context_limit = Some(401);
    let mut catalog = ProviderCatalog::default();
    catalog.insert(&oversized, []).unwrap();
    let widened = bind(model_binding().with_provider_catalog(&catalog));
    assert_eq!(
        widened.err().unwrap().code,
        "model_adapter_profile_mismatch"
    );

    let narrower = model.profile().clone().narrowed(&ModelProfileOverride {
        media_bytes: Some(Support::No),
        context_limit: Some(200),
        ..ModelProfileOverride::default()
    });
    let resolver = |_: &ModelSelector| Ok(narrower.clone());
    let bound = bind(model_binding().with_resolver(&resolver)).unwrap();
    assert_eq!(bound.model_profile(), &narrower);
}

#[tokio::test]
async fn scoped_resources_check_current_authority_even_with_an_earlier_binding() {
    let events = Events::default();
    let current = Arc::new(AtomicBool::new(true));
    let store = Arc::new(InMemoryStateBlobStore::new(StateStoreConfig {
        scope: "state-for-owner".into(),
        authorize: Arc::new({
            let current = current.clone();
            move |_, _| current.load(SeqCst)
        }),
    }));
    let reference = store
        .put(&PinId::new("pin"), "portable".into())
        .await
        .unwrap();
    let mut caller = TestCapability::new("owner", &events);
    caller.requirements.state_store = ResourceRequirement::Required;
    caller.requirements.host_input = ResourceRequirement::Required;
    caller.requirements.object_store = ResourceRequirement::Optional;
    caller.requirements.grants = set(["read"]);
    let owner = caller.id.clone();
    caller.bind = Some(Box::new(|cx| {
        assert_eq!(cx.input::<u32>(), Some(&17));
        assert!(cx.has_state_store());
        assert!(!cx.has_object_store());
        assert!(cx.deps::<()>().is_none());
        Ok(Binding::default())
    }));
    caller.enter = Some(Box::new({
        let current = current.clone();
        move |cx| {
            let (current, reference) = (current.clone(), reference.clone());
            Box::pin(async move {
                assert!(cx.check_grant("read"));
                assert!(!cx.check_grant("undeclared"));
                let store = cx.state_store().unwrap();
                assert_eq!(store.load(&reference).await.unwrap(), &b"portable"[..]);
                current.store(false, SeqCst);
                assert!(!cx.check_grant("read"));
                assert_eq!(store.load(&reference).await, Err(StoreError::Denied));
                Ok(())
            })
        }
    }));
    let mut sibling = TestCapability::new("sibling", &events);
    sibling.enter = Some(Box::new(|cx| {
        Box::pin(async move {
            assert!(cx.state_store().is_none()); // Host input alone does not declare permission.
            assert!(cx.input::<u32>().is_none());
            assert!(!cx.check_grant("read"));
            Ok(())
        })
    }));
    let sibling_id = sibling.id.clone();
    let agent = text_builder()
        .capability_arc(Arc::new(caller))
        .capability_arc(Arc::new(sibling))
        .build()
        .unwrap();
    let missing = TestRunContext::bind(
        agent.definition(),
        bindings("mandatory"),
        RunOverrides::default(),
        &CapabilityState::default(),
    );
    assert_eq!(missing.err().unwrap().code, "capability_input_missing");
    let run_bindings = RunBindings::new(
        identity("scoped"),
        ModelBinding::new(Arc::new(TestModel::new()), EgressPolicy::LocalOnly),
        Arc::new(move |_, use_| match use_ {
            RunUse::Grant { .. } => current.load(SeqCst),
            _ => true,
        }),
        CancellationToken::new(),
    )
    .with_state_store(owner.clone(), store.clone())
    .with_state_store(sibling_id.clone(), store)
    .with_erased_capability_input(owner, 17_u32)
    .with_erased_capability_input(sibling_id, 22_u32);
    let entered = TestRunContext::bind(
        agent.definition(),
        run_bindings,
        RunOverrides::default(),
        &CapabilityState::default(),
    )
    .unwrap()
    .enter()
    .await
    .unwrap();
    assert_eq!(
        entered
            .exit(RunDisposition::Completed)
            .await
            .outcome()
            .disposition(),
        &RunDisposition::Completed
    );
}

struct RotatingCheck {
    calls: AtomicUsize,
    route_authorized: Arc<AtomicBool>,
    abandonments: Arc<AtomicUsize>,
}

impl GenerationAdmission for RotatingCheck {
    fn admit(
        &self,
        request: GenerationAdmissionRequest,
    ) -> BoxFuture<'_, Result<AdmittedGeneration, SafeFailure>> {
        Box::pin(async move {
            if self.calls.fetch_add(1, SeqCst) > 0 {
                self.route_authorized.store(false, SeqCst);
            }
            let abandonments = self.abandonments.clone();
            Ok(AdmittedGeneration::new(
                request.binding,
                ModelCallId::new("host-permit").unwrap(),
                None,
                move |_| {
                    abandonments.fetch_add(1, SeqCst);
                },
            ))
        })
    }
}

fn request(run: &str, route: &ModelRoute) -> GenerationAdmissionRequest {
    GenerationAdmissionRequest {
        binding: GenerationBinding {
            run: identity(run).run_id,
            attempt: ModelAttemptId::new("attempt"),
            response: ResponseId::new("response"),
            route: route.clone(),
            contribution: ContributionKey {
                usage_id: UsageId::new("ledger"),
                record_id: UsageRecordId::new("record"),
                response_ordinal: 0,
            },
        },
        requested_model_id: route.model_id.clone(),
        reason: NewGenerationReason::Primary,
        limits: GenerationLimits::default(),
    }
}

#[tokio::test]
async fn generation_checks_requiredness_local_limits_and_live_route_even_after_admission() {
    let budget = RunLimits {
        budget: BudgetLimits {
            requests: Some(2),
            ..Default::default()
        },
        ..Default::default()
    };
    let agent = text_builder()
        .limits(budget.clone())
        .model_requirements(ModelRequirements {
            require_generation_admission: true,
            ..Default::default()
        })
        .build()
        .unwrap();
    assert_eq!(
        TestRunContext::bind(
            agent.definition(),
            bindings("required"),
            RunOverrides::default(),
            &CapabilityState::default()
        )
        .err()
        .unwrap()
        .code,
        "model_call_check_missing"
    );
    let route_authorized = Arc::new(AtomicBool::new(true));
    let check = Arc::new(RotatingCheck {
        calls: AtomicUsize::new(0),
        route_authorized: route_authorized.clone(),
        abandonments: Arc::new(AtomicUsize::new(0)),
    });
    let model = Arc::new(TestModel::new());
    let route = model.profile().route.clone();
    let bound = RunBindings::new(
        identity("required"),
        ModelBinding::new(model, EgressPolicy::LocalOnly),
        Arc::new(move |_, use_| !matches!(use_, RunUse::Model(_)) || route_authorized.load(SeqCst)),
        CancellationToken::new(),
    )
    .with_generation_admission(check.clone());
    let entered = TestRunContext::bind(
        agent.definition(),
        bound,
        RunOverrides::default(),
        &CapabilityState::default(),
    )
    .unwrap()
    .enter()
    .await
    .unwrap();
    assert_eq!(
        entered
            .attempt()
            .admit_generation(
                request("required", &route),
                BudgetUsage {
                    requests: 2,
                    ..Default::default()
                }
            )
            .await
            .unwrap_err()
            .code,
        "usage_limit_exceeded"
    );
    assert_eq!(check.calls.load(SeqCst), 0);
    let permitted = entered
        .attempt()
        .admit_generation(request("required", &route), BudgetUsage::default())
        .await
        .unwrap();
    assert_eq!(permitted.call_id().as_str(), "host-permit");
    assert_eq!(
        entered
            .attempt()
            .admit_generation(request("required", &route), BudgetUsage::default())
            .await
            .unwrap_err()
            .code,
        "generation_permit_denied"
    );
    assert_eq!(check.abandonments.load(SeqCst), 1);
    assert_eq!(
        entered
            .attempt()
            .admit_generation(request("required", &route), BudgetUsage::default())
            .await
            .unwrap_err()
            .code,
        "generation_route_denied"
    );
    assert_eq!(check.calls.load(SeqCst), 2);
    entered.exit(RunDisposition::Completed).await;
}

#[tokio::test]
async fn local_model_admission_enforces_limits_without_a_host_check() {
    let budget = RunLimits {
        budget: BudgetLimits {
            requests: Some(2),
            ..Default::default()
        },
        ..Default::default()
    };
    let route = TestModel::new().profile().route.clone();
    let optional = text_builder().limits(budget).build().unwrap();
    let entered = TestRunContext::bind(
        optional.definition(),
        bindings("local"),
        RunOverrides::default(),
        &CapabilityState::default(),
    )
    .unwrap()
    .enter()
    .await
    .unwrap();
    assert_eq!(
        entered
            .attempt()
            .admit_generation(request("local", &route), BudgetUsage::default())
            .await
            .unwrap()
            .call_id()
            .as_str(),
        "record"
    );
    assert_eq!(
        entered
            .attempt()
            .admit_generation(
                request("local", &route),
                BudgetUsage {
                    requests: 2,
                    ..Default::default()
                }
            )
            .await
            .unwrap_err()
            .code,
        "usage_limit_exceeded"
    );
    let mut unavailable_capacity = request("local", &route);
    unavailable_capacity.limits.capacity_exhausted = true;
    assert_eq!(
        entered
            .attempt()
            .admit_generation(unavailable_capacity, BudgetUsage::default())
            .await
            .unwrap_err()
            .code,
        "usage_capacity_exceeded"
    );
    entered.exit(RunDisposition::Completed).await;
}
