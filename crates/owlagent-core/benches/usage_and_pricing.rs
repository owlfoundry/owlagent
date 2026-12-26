#![allow(
    clippy::cast_precision_loss,
    reason = "benchmark reporting uses floating-point rates"
)]

use std::{hint::black_box, time::Instant};

fn measure<T>(
    name: &str,
    scale: usize,
    bytes: usize,
    iterations: u32,
    baseline: f64,
    mut op: impl FnMut() -> T,
) -> f64 {
    drop(black_box(op()));
    let start = Instant::now();
    for _ in 0..iterations {
        drop(black_box(op()));
    }
    let ns = start.elapsed().as_secs_f64() * 1e9 / f64::from(iterations);
    let mib_per_sec = bytes as f64 * 1e9 / (ns * 1_048_576.0);
    let ratio = if scale == 1 { 1.0 } else { ns / baseline };
    println!(
        "bench={name} scale={scale} ns_per_op={ns:.2} mib_per_sec={mib_per_sec:.2} ratio_4x={ratio:.3}"
    );
    ns
}

use owlagent_core::{
    ContextBreakdown, ContextGroup, ContextOccurrence, ContextTextKind, CurrencyCode,
    DimensionTariff, HostTariffCatalog, ModalityUsage, ModelCostInput, ModelCostQuote, PricingBand,
    PricingMatcher, PricingRuleFamily, PricingTier, ProviderOrigin, RawUsageReport,
    SubsetInclusion, Usage,
    UsageCounter::{self, CacheRead, CacheWrite, InputAudio, InputOther},
    UsageIntersections, evaluate_cost,
};
use serde_json::json;
use std::{collections::BTreeMap, num::NonZeroU64};
use time::OffsetDateTime;

fn main() {
    let mut baseline = 0.0;
    for scale in [1, 4] {
        let value = json!({"argument": "ab\n🚀中é".repeat(4096 * scale)});
        let occurrences = [
            ContextTextKind::Arguments(&value),
            ContextTextKind::Result(&value),
        ]
        .map(|text| ContextOccurrence {
            group: ContextGroup::ToolCalls,
            version: None,
            text,
        });
        baseline = measure(
            "context_breakdown",
            scale,
            value.to_string().len() * 2,
            120,
            baseline,
            || ContextBreakdown::measure(black_box(occurrences), 1, []).unwrap(),
        );
    }
    measure_accounting();
}

fn measure_accounting() {
    let raw = RawUsageReport {
        counts: Usage {
            input_tokens: Some(500),
            output_tokens: Some(80),
            cache_read_tokens: Some(100),
            cache_write_tokens: Some(40),
            input_modalities: ModalityUsage {
                audio_tokens: Some(50),
                other_tokens: Some(30),
            },
            intersections: UsageIntersections {
                cache_read_audio: Some(4),
                cache_read_other: Some(3),
                cache_write_audio: Some(2),
                cache_write_other: Some(1),
                ..UsageIntersections::default()
            },
            ..Usage::default()
        },
        inclusion: [CacheRead, CacheWrite, InputAudio, InputOther]
            .map(|counter| (counter, SubsetInclusion::Excluded))
            .into(),
    };
    assert_eq!(raw.normalize().issues, []);
    measure("usage_normalize_2x2", 1, 0, 40_000, 0.0, || {
        black_box(&raw).normalize()
    });
    let rate = DimensionTariff::Rate("0.05".parse().unwrap());
    let included = DimensionTariff::Included;
    let catalog = HostTariffCatalog::new(
        "bench".into(),
        vec![PricingRuleFamily {
            matcher: PricingMatcher {
                provider: Some("bench".into()),
                model: None,
                route: None,
            },
            effective_from: OffsetDateTime::UNIX_EPOCH,
            effective_until: None,
            tiers: vec![PricingTier {
                service_tier: None,
                bands: vec![PricingBand {
                    rule_id: "standard".into(),
                    max_input_tokens: None,
                    unit_divisor: NonZeroU64::MIN,
                    currency: CurrencyCode::default(),
                    rounding: None,
                    tariffs: BTreeMap::from([
                        (UsageCounter::Input, rate),
                        (UsageCounter::Output, rate),
                        (CacheRead, rate),
                        (CacheWrite, included),
                        (InputAudio, included),
                        (InputOther, included),
                        (UsageCounter::Reasoning, included),
                        (UsageCounter::OutputAudio, included),
                        (UsageCounter::OutputOther, included),
                    ]),
                }],
            }],
        }],
    );
    let input = ModelCostInput {
        selected_model_id: None,
        provider: "bench".into(),
        model: "bench".into(),
        origin: ProviderOrigin {
            adapter: "bench".into(),
            api_family: "bench".into(),
            endpoint_or_deployment: "bench".into(),
            account: None,
            model: None,
            session: None,
        },
        request_start: OffsetDateTime::UNIX_EPOCH,
        response_at: OffsetDateTime::UNIX_EPOCH,
        usage: raw.normalize().counts,
        price_context: owlagent_core::PriceContext::default(),
    };
    assert!(matches!(
        evaluate_cost(&catalog, &input),
        ModelCostQuote::Applied { .. }
    ));
    measure("pricing_catalog", 1, 0, 20_000, 0.0, || {
        evaluate_cost(black_box(&catalog), black_box(&input))
    });
}
