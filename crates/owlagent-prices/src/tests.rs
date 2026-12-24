use owlagent_core::{
    ModelCostInput, ModelCostQuote, NonNegativeDecimal, PricingDecline, Usage, evaluate_cost,
};
use time::format_description::well_known::Rfc3339;

use crate::*;

pub(crate) fn served(provider: &str, model: &str) -> ModelCostInput {
    let request_start = OffsetDateTime::parse("2026-12-01T00:00:00Z", &Rfc3339).unwrap();
    ModelCostInput {
        selected_model_id: None,
        provider: provider.to_owned(),
        model: model.to_owned(),
        origin: ProviderOrigin {
            adapter: "adapter".into(),
            api_family: "api".into(),
            endpoint_or_deployment: "endpoint".into(),
            account: None,
            model: None,
            session: None,
        },
        request_start,
        response_at: request_start,
        usage: Usage {
            input_tokens: Some(1_000_000),
            output_tokens: Some(0),
            cache_read_tokens: Some(0),
            cache_write_tokens: Some(0),
            ..Usage::default()
        },
        service_tier: None,
    }
}

pub(crate) fn amount(catalog: &PricingCatalog, input: &ModelCostInput) -> NonNegativeDecimal {
    match evaluate_cost(catalog, input) {
        ModelCostQuote::Applied { amount, .. } => amount,
        quote => panic!("expected applied quote, received {quote:?}"),
    }
}

pub(crate) fn feed(provider: &str, model: &str, prices: &str, variants: &str) -> String {
    let variants = if variants.is_empty() {
        String::new()
    } else {
        format!(r#", "price_variants": {variants}"#)
    };
    format!(
        r#"[{{"id":"{provider}","models":[{{"id":"{model}","match":{{"equals":"{model}"}},"prices":{prices}{variants}}}]}}]"#
    )
}

fn v2(input: &str) -> Arc<PricingCatalog> {
    compile(input.as_bytes(), DataFormat::V2, &CompileOptions::default())
        .unwrap()
        .catalog
}

#[test]
fn bundled_is_a_shared_offline_core_catalog() {
    let catalog = bundled();
    assert!(Arc::ptr_eq(&catalog, &bundled()));
    assert_eq!(
        amount(&catalog, &served("openai", "gpt-5.3")),
        "1.75".parse().unwrap()
    );
    assert!(
        catalog
            .rules()
            .iter()
            .any(|family| family.matcher.provider.as_deref() == Some("anthropic"))
    );
    assert!(
        catalog
            .rules()
            .iter()
            .any(|family| family.matcher.provider.as_deref() == Some("google"))
    );
    assert!(
        catalog
            .rules()
            .iter()
            .any(|family| family.matcher.provider.as_deref() == Some("deepseek"))
    );
}

#[test]
fn bands_union_breakpoints_and_switch_the_whole_rate_after_the_inclusive_ceiling() {
    let catalog = v2(&feed(
        "example",
        "model",
        r#"{
      "input_mtok":{"base":1,"tiers":[{"start":272000,"price":2}]},
      "output_mtok":{"base":3,"tiers":[{"start":270000,"price":4}]}
    }"#,
        "",
    ));
    let mut request = served("example", "model");
    request.usage.output_tokens = Some(1_000_000);
    assert_eq!(
        catalog.rules()[0].tiers[0]
            .bands
            .iter()
            .map(|band| band.max_input_tokens)
            .collect::<Vec<_>>(),
        [Some(270_000), Some(272_000), None]
    );
    request.usage.input_tokens = Some(272_000);
    assert_eq!(amount(&catalog, &request), "4.272".parse().unwrap());
    request.usage.input_tokens = Some(272_001);
    assert_eq!(amount(&catalog, &request), "4.544002".parse().unwrap());
}

#[test]
fn dated_v1_uses_request_utc_and_reverse_source_precedence() {
    let input = feed(
        "example",
        "model",
        r#"[
      {"constraint":{"start_date":"2026-10-01"},"prices":{"input_mtok":1,"output_mtok":0}},
      {"constraint":{"start_date":"2026-11-01"},"prices":{"input_mtok":2,"output_mtok":0}},
      {"constraint":{"start_date":"2026-10-15"},"prices":{"input_mtok":3,"output_mtok":0}}
    ]"#,
        "",
    );
    let compiled = compile(input.as_bytes(), DataFormat::V1, &CompileOptions::default()).unwrap();
    let mut request = served("example", "model");
    for (start, expected) in [
        ("2026-01-01T00:00:00Z", "1"),
        ("2026-10-15T00:59:59+01:00", "1"),
        ("2026-10-15T01:00:00+01:00", "3"),
        ("2026-11-01T00:00:00Z", "3"),
    ] {
        request.request_start = OffsetDateTime::parse(start, &Rfc3339).unwrap();
        assert_eq!(
            amount(&compiled.catalog, &request),
            expected.parse().unwrap()
        );
    }
}

#[test]
fn variant_overrides_are_first_per_key_and_fast_must_match_priority() {
    let variants = r#"[
      {"when":{"service_tier":"priority"},"prices":{"input_mtok":2},"constraint":{"start_date":"2026-11-01"}},
      {"when":{"service_tier":"priority"},"prices":{"input_mtok":3,"output_mtok":4}},
      {"when":{"service_tier":"fast"},"prices":{"input_mtok":2.0},"constraint":{"start_date":"2026-11-01"}},
      {"when":{"service_tier":"fast"},"prices":{"input_mtok":3,"output_mtok":4}},
      {"when":{"processing":"batch"},"prices":{"input_mtok":0}}
    ]"#;
    let input = feed(
        "openai",
        "new",
        r#"{"input_mtok":1,"output_mtok":10}"#,
        variants,
    );
    let catalog = v2(&input);
    let mut request = served("openai", "new");
    request.usage.output_tokens = Some(1_000_000);
    for label in ["priority", "fast", "standard"] {
        request.service_tier = Some(owlagent_core::ServiceTier::new(label));
        assert_eq!(
            amount(&catalog, &request),
            if label == "standard" { "11" } else { "6" }
                .parse()
                .unwrap()
        );
    }
    request.service_tier = Some(owlagent_core::ServiceTier::new("unserved"));
    assert!(matches!(
        evaluate_cost(&catalog, &request),
        ModelCostQuote::Declined {
            reason: PricingDecline::UnknownTier,
            ..
        }
    ));
    assert!(matches!(
        compile(input.as_bytes(), DataFormat::V1, &CompileOptions::default()),
        Err(CompileError::Malformed(_))
    ));
    let different = input.replace("2.0", "2.1");
    assert!(matches!(
        compile(
            different.as_bytes(),
            DataFormat::V2,
            &CompileOptions::default()
        ),
        Err(CompileError::ConflictingOpenAiTiers)
    ));
}

#[test]
fn openai_tier_equivalences_survive_explicit_served_bindings() {
    let tiers = r#"[
        {"when":{"service_tier":"priority"},"prices":{"input_mtok":2}},
        {"when":{"service_tier":"fast"},"prices":{"input_mtok":2}}
    ]"#;
    let base = r#"{"input_mtok":1,"output_mtok":0}"#;
    let opts = |source, served| CompileOptions {
        bindings: vec![ServedBinding {
            source: PriceKey::new(source, "m"),
            served: PriceKey::new(served, "m"),
            route: None,
        }],
        ..CompileOptions::default()
    };
    let input = feed("openai", "m", base, tiers);
    let compiled = compile(input.as_bytes(), DataFormat::V2, &opts("openai", "mirror")).unwrap();
    let mut request = served("mirror", "m");
    request.service_tier = Some(owlagent_core::ServiceTier::new("fast"));
    assert_eq!(amount(&compiled.catalog, &request), "2".parse().unwrap());

    let differing = tiers.replace(
        r#""fast"},"prices":{"input_mtok":2"#,
        r#""fast"},"prices":{"input_mtok":10"#,
    );
    let input = feed("mirror", "m", base, &differing);
    assert!(matches!(
        compile(input.as_bytes(), DataFormat::V2, &opts("mirror", "openai")),
        Err(CompileError::ConflictingOpenAiTiers)
    ));
}

#[test]
fn decimal_lexemes_are_exact_and_bad_amounts_fail_the_whole_source() {
    let catalog = v2(&feed(
        "example",
        "model",
        r#"{"input_mtok":1.234567890123456789e-2,"output_mtok":0e10}"#,
        "",
    ));
    assert_eq!(
        amount(&catalog, &served("example", "model")),
        "0.01234567890123456789".parse().unwrap()
    );
    for number in [
        "-0",
        "-0.01",
        "1e9000",
        "1e-29",
        "79228162514264337593543950336",
        "\"1.2\"",
    ] {
        let input = feed(
            "example",
            "model",
            &format!(r#"{{"input_mtok":{number},"output_mtok":0}}"#),
            "",
        );
        assert!(
            compile(input.as_bytes(), DataFormat::V2, &CompileOptions::default()).is_err(),
            "{number}"
        );
    }
}

#[test]
fn aliases_are_finite_and_a_binding_preserves_the_host_spelling_and_route() {
    let input = r#"[{"id":"direct","provider_match":{"equals":"direct-alias"},"models":[
      {"id":"one","match":{"or":[{"equals":"one-a"},{"equals":"one-b"}]},"prices":{"input_mtok":1,"output_mtok":0}},
      {"id":"two","match":{"or":[{"equals":"two-a"},{"regex":"^two-.*$"}]},"prices":{"input_mtok":2,"output_mtok":0}}
    ]}]"#;
    let mut request = served("Mirror", "Two-A");
    let mut options = CompileOptions::default();
    options.bindings.push(ServedBinding {
        source: PriceKey::new("direct", "two"),
        served: PriceKey::new("Mirror", "Two-A"),
        route: Some(request.origin.clone()),
    });
    let result = compile(input.as_bytes(), DataFormat::V2, &options).unwrap();
    assert_eq!(amount(&result.catalog, &request), "2".parse().unwrap());
    assert_eq!(
        amount(&result.catalog, &served("direct-alias", "one-b")),
        "1".parse().unwrap()
    );
    request.origin.endpoint_or_deployment = "other".into();
    for req in [
        request,
        served("direct", "two-a"),
        served("Mirror", "two-a"),
        served("unknown", "one"),
    ] {
        assert!(matches!(
            evaluate_cost(&result.catalog, &req),
            ModelCostQuote::Declined {
                reason: PricingDecline::NoRuleFamily,
                ..
            }
        ));
    }
    let ambiguous = input.replace("one-b", "two");
    assert!(matches!(
        compile(ambiguous.as_bytes(), DataFormat::V2, &options),
        Err(CompileError::AmbiguousIdentity)
    ));
}

#[test]
fn unrepresentable_dimensions_and_daily_constraints_isolate_only_affected_cards() {
    let input = br#"[{"id":"example","models":[
      {"id":"web","match":{"equals":"web"},"prices":[
       {"prices":{"input_mtok":1,"output_mtok":0}},
       {"constraint":{"start_date":"2026-11-01"},"prices":{"input_mtok":2,"output_mtok":0,"web_searches_kcount":5}}]},
      {"id":"ttl","match":{"equals":"ttl"},"prices":{"input_mtok":1,"output_mtok":0,"cache_write_mtok":2,"cache_write_1h_mtok":3}},
      {"id":"routed","match":{"equals":"routed"},"prices":{"input_mtok":1,"output_mtok":0},"price_variants":[
        {"when":{"route":"premium"},"constraint":{"start_date":"2026-11-01"},"prices":{"input_mtok":2}}]},
      {"id":"daily","match":{"equals":"daily"},"prices":[
        {"prices":{"input_mtok":1,"output_mtok":0}},
        {"constraint":{"start_time":"00:30:00Z","end_time":"16:30:00Z"},"prices":{"input_mtok":2,"output_mtok":0}}]}
    ]}]"#;
    let strict = compile(input, DataFormat::V2, &CompileOptions::default()).unwrap();
    for model in ["web", "daily", "routed"] {
        assert!(matches!(
            evaluate_cost(&strict.catalog, &served("example", model)),
            ModelCostQuote::Declined {
                reason: PricingDecline::NoRuleFamily,
                ..
            }
        ));
    }
    assert!(strict.diagnostics.iter().any(|diagnostic| matches!(&diagnostic.reason, DiagnosticReason::UnsupportedDimension(key) if key == "web_searches_kcount") && diagnostic.effective_from.month() == time::Month::November));
    assert!(
        strict
            .diagnostics
            .iter()
            .any(|diagnostic| diagnostic.reason == DiagnosticReason::DailyConstraint)
    );
    let token_only = compile(
        input,
        DataFormat::V2,
        &CompileOptions {
            unsupported: UnsupportedPolicy::TokenOnly,
            ..CompileOptions::default()
        },
    )
    .unwrap();
    assert_eq!(
        amount(&token_only.catalog, &served("example", "web")),
        "2".parse().unwrap()
    );
    let mut routed = served("example", "routed");
    assert!(matches!(
        evaluate_cost(&token_only.catalog, &routed),
        ModelCostQuote::Declined {
            reason: PricingDecline::NoRuleFamily,
            ..
        }
    ));
    routed.request_start = OffsetDateTime::parse("2026-10-31T23:59:59Z", &Rfc3339).unwrap();
    assert_eq!(amount(&token_only.catalog, &routed), "1".parse().unwrap());
    let mut request = served("example", "ttl");
    assert_eq!(amount(&strict.catalog, &request), "1".parse().unwrap());
    request.usage.cache_write_tokens = Some(1);
    assert!(matches!(
        evaluate_cost(&strict.catalog, &request),
        ModelCostQuote::Declined {
            reason: PricingDecline::UnpricedUsage,
            ..
        }
    ));
    request.usage.cache_write_tokens = None;
    assert!(matches!(
        evaluate_cost(&strict.catalog, &request),
        ModelCostQuote::Declined {
            reason: PricingDecline::UnknownCount,
            ..
        }
    ));
}

// Both predicates are finite; the potential catalog size is quadratic in the wire size.
pub(crate) fn expanding_aliases(count: usize) -> String {
    let names = |prefix| {
        (0..count)
            .map(|n| serde_json::json!({"equals": format!("{prefix}-{n}")}))
            .collect::<Vec<_>>()
    };
    serde_json::json!([{
        "id": "provider", "provider_match": { "or": names("p") },
        "models": [{ "id": "model", "match": { "or": names("m") },
            "prices": { "input_mtok": 1, "output_mtok": 0 } }]
    }])
    .to_string()
}

#[test]
fn one_budget_caps_alias_expansion_and_rule_materialization() {
    use crate::budget::Budget;
    let input = expanding_aliases(4);
    let options = CompileOptions::default();
    let mut budget = Budget::with_limit(100);
    assert!(matches!(
        compile::source(input.as_bytes(), DataFormat::V2, &options, &mut budget),
        Err(CompileError::ExpansionLimit)
    ));

    let mut budget = Budget::with_limit(300);
    let compiled =
        compile::source(input.as_bytes(), DataFormat::V2, &options, &mut budget).unwrap();
    assert!(matches!(
        compiled.entries.rules(&mut budget, |_| true),
        Err(CompileError::ExpansionLimit)
    ));
    assert_eq!(v2(&input).rules().len(), 25);

    let long_key = feed("provider", &"m".repeat(513), r#"{"input_mtok":1}"#, "");
    assert!(matches!(
        compile(long_key.as_bytes(), DataFormat::V2, &options),
        Err(CompileError::ExpansionLimit)
    ));
    assert!(matches!(
        Budget::with_limit(300).charge(usize::MAX, 2),
        Err(CompileError::ExpansionLimit)
    ));
}

#[test]
fn batch_variants_do_not_split_generation_windows() {
    let prices = r#"{"input_mtok":1,"output_mtok":0,"cache_write_1h_mtok":2}"#;
    let input = feed(
        "provider",
        "model",
        prices,
        r#"[
        {"when":{"processing":"batch"},"constraint":{"start_date":"2026-02-01"},"prices":{"input_mtok":0}},
        {"when":{"processing":"batch"},"constraint":{"start_date":"2026-03-01"},"prices":{"input_mtok":0}}
    ]"#,
    );
    let report = compile(input.as_bytes(), DataFormat::V2, &CompileOptions::default()).unwrap();
    let base = v2(&feed("provider", "model", prices, ""));
    assert_eq!(report.catalog, base);
    assert_eq!(report.diagnostics.len(), 1);
    assert_eq!(report.diagnostics[0].effective_until, None);
}
