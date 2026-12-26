use owlagent_core::{
    DimensionTariff, ModalityUsage, PricingMatcher, PricingRuleFamily, ProviderOrigin,
    UsageCounter, UsageIntersections,
};
use serde_json::{Value, json};
use time::macros::datetime;

use crate::*;

pub(crate) fn served(provider: &str, model: &str) -> ModelCostInput {
    let request_start = datetime!(2026-11-15 0:00 UTC);
    ModelCostInput {
        selected_model_id: None,
        provider: provider.into(),
        model: model.into(),
        origin: ProviderOrigin {
            adapter: provider.into(),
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
            ..Usage::default()
        },
        price_context: PriceContext::default(),
    }
}

pub(super) fn estimate(catalog: &dyn CostCatalog, input: &ModelCostInput) -> NonNegativeDecimal {
    match catalog.evaluate(input) {
        ModelCostQuote::Estimated {
            amount,
            currency: CurrencyCode::USD,
            provenance: PricingProvenance::Catalog { revision },
            ..
        } => {
            assert_eq!(revision, catalog.revision());
            amount
        }
        quote => panic!(
            "expected estimate for {}/{}: {quote:?}",
            input.provider, input.model
        ),
    }
}

pub(super) fn feed(rate: u32) -> Value {
    json!([{
        "id": "fixture", "name": "Fixture", "api_pattern": "^https://fixture[.]invalid/",
        "models": [{"id": "model", "match": {"equals": "model"}, "prices": {"input_mtok": rate, "output_mtok": 1}}]
    }])
}

pub(super) fn v3_feed(rate: u32) -> String {
    json!({
        "units": {
            "input_tokens": {"per": 1_000_000, "price_key": "input_mtok", "dimensions": {"family":"tokens", "direction":"input"}},
            "output_tokens": {"per": 1_000_000, "price_key": "output_mtok", "dimensions": {"family":"tokens", "direction":"output"}}
        },
        "providers": feed(rate),
    }).to_string()
}

#[test]
fn complete_v3_units_and_v2_feed_both_load() {
    let request = served("fixture", "model");
    let v2 = from_json(feed(2).to_string().as_bytes()).unwrap();
    assert_eq!(estimate(v2.as_ref(), &request), "2".parse().unwrap());
    let mut v3: Value = serde_json::from_str(&v3_feed(2)).unwrap();
    // A granular rate introduced by the v3 registry is only effective when units reach upstream.
    v3["units"]["input_audio_tokens"] = json!({"per": 1000, "price_key": "input_audio_ktok", "dimensions":{"family":"tokens","direction":"input","modality":"audio"}});
    v3["providers"][0]["models"][0]["prices"]["input_audio_ktok"] = json!(3);
    let v3 = from_json(v3.to_string().as_bytes()).unwrap();
    let mut audio = request;
    audio.usage.input_modalities.audio_tokens = Some(1000);
    assert_eq!(estimate(v3.as_ref(), &audio), "4.998".parse().unwrap());
    assert_ne!(v2.revision(), v3.revision());
    assert!(matches!(from_json(b"[]"), Err(PriceError::EmptyCatalog)));
    assert!(from_json(b"{").is_err());
}

#[test]
fn openai_served_tiers_price_inclusive_cache_and_reasoning_once() {
    let catalog = bundled();
    assert!(Arc::ptr_eq(&catalog, &bundled()));
    assert!(catalog.revision().contains("genai-prices-rust/0.4.1"));
    assert!(catalog.revision().contains(":bundled:"));
    let mut request = served("openai", "gpt-5");
    request.usage = Usage {
        input_tokens: Some(1_000_000),
        output_tokens: Some(100_000),
        cache_read_tokens: Some(200_000),
        reasoning_tokens: Some(40_000),
        ..Usage::default()
    };
    for (key, label, expected) in [
        ("service_tier", "default", "2.025"),
        ("service_tier", "priority", "4.05"),
        ("service_tier", "fast", "4.05"),
        ("service_tier", "flex", "1.0125"),
        ("processing", "batch", "1.0125"),
    ] {
        request.price_context = PriceContext::default().with_entry(key, label).unwrap();
        let quote = catalog.evaluate(&request);
        assert!(
            matches!(&quote, ModelCostQuote::Estimated { matched_provider, matched_model, .. } if matched_provider == "openai" && matched_model == "gpt-5")
        );
        assert_eq!(
            estimate(catalog.as_ref(), &request),
            expected.parse().unwrap(),
            "{label}"
        );
        assert_eq!(
            serde_json::from_value::<ModelCostQuote>(serde_json::to_value(quote.clone()).unwrap())
                .unwrap(),
            quote
        );
    }
}

#[test]
fn anthropic_cache_write_ttls_and_fast_speed() {
    let catalog = bundled();
    let mut request = served("anthropic", "claude-sonnet-4-6");
    request.usage = Usage {
        input_tokens: Some(123),
        output_tokens: Some(7),
        cache_read_tokens: Some(100),
        cache_write_tokens: Some(20),
        cache_write_5m_tokens: Some(16),
        cache_write_1h_tokens: Some(4),
        ..Usage::default()
    };
    assert_eq!(
        estimate(catalog.as_ref(), &request),
        "0.000228".parse().unwrap()
    );
    request.model = "claude-opus-5-6".into();
    assert_eq!(
        estimate(catalog.as_ref(), &request),
        "0.000284".parse().unwrap()
    );
    request.price_context = PriceContext::default().with_speed("fast").unwrap();
    assert_eq!(
        estimate(catalog.as_ref(), &request),
        "0.000568".parse().unwrap()
    );
}

#[test]
fn gemini_breakpoint_audio_intersection_and_served_provider_mapping() {
    let catalog = bundled();
    let mut pro = served("google-gla", "gemini-2.5-pro");
    pro.usage.output_tokens = Some(10_000);
    pro.usage.input_tokens = Some(200_000);
    assert_eq!(estimate(catalog.as_ref(), &pro), "0.35".parse().unwrap());
    pro.usage.input_tokens = Some(220_000);
    assert_eq!(estimate(catalog.as_ref(), &pro), "0.7".parse().unwrap());
    pro.provider = "google-vertex".into();
    pro.price_context
        .insert("service_tier", "on_demand")
        .unwrap();
    assert_eq!(estimate(catalog.as_ref(), &pro), "0.7".parse().unwrap());
    pro.price_context
        .insert("service_tier", "priority")
        .unwrap();
    assert_decline(&catalog, &pro, PricingDecline::UnknownTier);

    let mut flash = served("google-gla", "gemini-2.5-flash");
    flash.usage = Usage {
        input_tokens: Some(1_000_000),
        output_tokens: Some(100_000),
        cache_read_tokens: Some(120_000),
        input_modalities: ModalityUsage {
            audio_tokens: Some(300_000),
            other_tokens: None,
        },
        intersections: UsageIntersections {
            cache_read_audio: Some(100_000),
            ..UsageIntersections::default()
        },
        ..Usage::default()
    };
    assert_eq!(
        estimate(catalog.as_ref(), &flash),
        "0.6646".parse().unwrap()
    );
    flash.usage.intersections.cache_read_audio = None;
    assert_decline(&catalog, &flash, PricingDecline::ConflictingUsage);
}

#[test]
fn google_served_provider_preserves_developer_and_vertex_tier_boundaries() {
    let catalog = bundled();
    let mut input = served("google", "gemini-2.5-pro");
    input.origin.api_family = "google-gla".into();
    let mut vertex = input.clone();
    vertex.origin.api_family = "google-vertex".into();
    for label in ["priority", "flex", "provisioned_throughput"] {
        input
            .price_context
            .insert(PriceContext::SERVICE_TIER, label)
            .unwrap();
        vertex.price_context = input.price_context.clone();
        let _ = estimate(catalog.as_ref(), &input);
        assert_decline(&catalog, &vertex, PricingDecline::UnknownTier);
    }
    input.price_context = PriceContext::default();
    vertex.price_context = PriceContext::default()
        .with_entry(PriceContext::SERVICE_TIER, "on_demand")
        .unwrap();
    assert_eq!(
        estimate(catalog.as_ref(), &vertex),
        estimate(catalog.as_ref(), &input)
    );
}

#[test]
fn all_bundled_gemini_models_evaluate_in_2026() {
    let catalog = bundled();
    let google = Calculator::bundled()
        .providers()
        .find(|provider| provider.id() == "google")
        .unwrap();
    let mut tested = 0;
    for model in google
        .models()
        .filter(|model| model.id().starts_with("gemini"))
    {
        let mut input = served("google-gla", model.id());
        input.request_start = datetime!(2026-12-26 0:00 UTC);
        input.response_at = input.request_start;
        input.usage.input_tokens = Some(100);
        input.usage.output_tokens = Some(1);
        let _ = estimate(catalog.as_ref(), &input);
        tested += 1;
    }
    assert!(tested >= 20);
}

#[test]
fn deepseek_daily_window_uses_request_instant() {
    let catalog = bundled();
    let mut request = served("deepseek", "deepseek-chat");
    request.usage.output_tokens = Some(100_000);
    request.usage.cache_read_tokens = Some(200_000);
    request.response_at = datetime!(2026-11-15 20:00 UTC);
    request.request_start = datetime!(2026-11-15 9:30 +08:00);
    assert_eq!(
        estimate(catalog.as_ref(), &request),
        "0.34".parse().unwrap()
    );
    request.request_start = datetime!(2026-11-15 18:00 UTC);
    assert_eq!(
        estimate(catalog.as_ref(), &request),
        "0.17".parse().unwrap()
    );
}

fn assert_decline(catalog: &GenAiPricesCatalog, input: &ModelCostInput, expected: PricingDecline) {
    assert!(
        matches!(catalog.evaluate(input), ModelCostQuote::Declined { reason, .. } if reason == expected)
    );
}

#[test]
fn fail_closed_and_round_half_even() {
    let catalog = bundled();
    let mut request = served("openai", "gpt-5");
    let known = request.usage;
    request.usage.input_tokens = None;
    assert_decline(&catalog, &request, PricingDecline::UnknownCount);
    request.usage = known;
    request.usage.output_tokens = None;
    assert_decline(&catalog, &request, PricingDecline::UnknownCount);
    request.usage = known;
    request.usage.cache_write_tokens = Some(10);
    request.usage.cache_write_5m_tokens = Some(8);
    request.usage.cache_write_1h_tokens = Some(8);
    assert_decline(&catalog, &request, PricingDecline::ConflictingUsage);
    request.usage = known;
    request.model = "a-deliberately-unknown-model".into();
    assert_decline(&catalog, &request, PricingDecline::NoRuleFamily);
    assert_eq!(quantize(5e-13).unwrap().to_string(), "0");
    assert_eq!(quantize(1.5e-12).unwrap().to_string(), "0.000000000002");
    for unrepresentable in [f64::NAN, f64::INFINITY, -1.0, f64::MAX] {
        assert!(quantize(unrepresentable).is_none());
    }
}

fn exact_override(key: &PriceKey) -> PricingRuleFamily {
    serde_json::from_value(json!({
        "matcher": PricingMatcher { provider: Some(key.provider.clone()), model: Some(key.model.clone()), route: None },
        "effective_from": "2025-01-01T00:00:00Z",
        "tiers": [{"service_tier": null, "bands": [{
            "rule_id": "contract", "max_input_tokens": null, "unit_divisor": 1_000_000,
            "tariffs": {"input": {"rate": "2.34567890123456"}, "output": "included", "cache_read": "included", "cache_write": "included",
                "input_audio": "included", "input_other": "included", "reasoning": "included", "output_audio": "included", "output_other": "included"}
        }]}]
    })).unwrap()
}

#[test]
fn overlay_rejects_cache_write_retention_tariffs_without_replacing_the_key() {
    let key = PriceKey::new("openai", "gpt-5");
    let mut overlay = PriceOverlay::default();
    let rule = exact_override(&key);
    overlay.set(key.clone(), vec![rule.clone()]).unwrap();
    let prior_revision = overlay.revision();
    for counter in [UsageCounter::CacheWrite5m, UsageCounter::CacheWrite1h] {
        for tariff in [
            DimensionTariff::Rate("3".parse().unwrap()),
            DimensionTariff::Unpriced,
        ] {
            let mut invalid = rule.clone();
            invalid.tiers[0].bands[0].tariffs.insert(counter, tariff);
            assert!(matches!(
                overlay.set(key.clone(), vec![invalid]),
                Err(PriceError::InvalidOverlay(
                    "cache-write retention tariffs are unsupported"
                ))
            ));
            assert_eq!(overlay.revision(), prior_revision);
        }
    }
}

#[test]
fn exact_overlay_replaces_whole_key_and_never_falls_through() {
    let request = served("openai", "gpt-5");
    let key = PriceKey::new(&request.provider, &request.model);
    let catalog = bundled();
    let mut overlay = PriceOverlay::default();
    overlay
        .set(key.clone(), vec![exact_override(&key)])
        .unwrap();
    let contract = catalog.with_overlay(overlay.clone());
    assert!(
        matches!(contract.evaluate(&request), ModelCostQuote::Applied { amount, matched_rule_id, provenance: PricingProvenance::Catalog { revision }, .. }
        if matched_rule_id == "contract" && amount.to_string() == "2.34567890123456" && revision == contract.revision())
    );
    overlay.set(key.clone(), vec![]).unwrap();
    let masked = catalog.with_overlay(overlay.clone());
    assert_decline(&masked, &request, PricingDecline::NoRuleFamily);
    assert_ne!(contract.revision(), masked.revision());
    overlay.clear(&key);
    assert_eq!(catalog.revision(), catalog.with_overlay(overlay).revision());
}
