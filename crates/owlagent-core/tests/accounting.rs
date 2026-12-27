use std::{collections::BTreeMap, num::NonZeroU64};

use owlagent_core::*;
use pretty_assertions::assert_eq;
use serde_json::json;
use time::{Duration, OffsetDateTime};

fn counts(input: u64, output: u64) -> Usage {
    Usage {
        input_tokens: Some(input),
        output_tokens: Some(output),
        ..Usage::default()
    }
}

fn update(position: u64, mode: UsageUpdateMode, counts: &Usage) -> UsageUpdate {
    UsageUpdate {
        position,
        mode,
        usage: RequestUsage {
            counts: *counts,
            issues: vec![],
        },
    }
}

#[test]
fn normalization_adds_only_excluded_subsets_and_preserves_unknown_and_zero() {
    use SubsetInclusion::{Excluded, Inclusive, Unknown};
    use UsageCounter::{CacheRead, CacheWrite, InputAudio, Reasoning};
    let mut raw = RawUsageReport {
        counts: Usage {
            cache_read_tokens: Some(20),
            cache_write_tokens: Some(5),
            reasoning_tokens: Some(0),
            input_modalities: ModalityUsage {
                audio_tokens: Some(15),
                other_tokens: None,
            },
            ..counts(80, 20)
        },
        inclusion: BTreeMap::from([
            (CacheRead, Inclusive),
            (CacheWrite, Excluded),
            (InputAudio, Inclusive),
            (Reasoning, Unknown),
        ]),
    };
    let request = raw.normalize();
    assert_eq!(request.counts.input_tokens, Some(85));
    assert_eq!(request.counts.total_tokens(), Some(105));
    assert_eq!(request.counts.reasoning_tokens, Some(0));
    assert_eq!(request.counts.input_modalities.other_tokens, None);
    assert_eq!(request.issues, []);
    raw.inclusion.remove(&CacheWrite);
    let request = raw.normalize();
    assert_eq!(request.counts.total_tokens(), None);
    assert_eq!(
        request.issues,
        [UsageIssue {
            counter: UsageCounter::Input,
            kind: UsageIssueKind::UnknownInclusion,
            evidence: Some(raw.clone()),
        }]
    );
    assert_eq!(counts(u64::MAX, 1).total_tokens(), None);
}

#[test]
fn normalization_detects_disjoint_overflow_inconsistent_reasoning_and_overlap() {
    use SubsetInclusion::{Excluded, Inclusive};
    use UsageCounter::{CacheRead, CacheWrite, Input, InputAudio, Output, Reasoning};
    let raw = RawUsageReport {
        counts: Usage {
            cache_read_tokens: Some(u64::MAX),
            cache_write_tokens: Some(1),
            reasoning_tokens: Some(21),
            ..counts(u64::MAX, 20)
        },
        inclusion: BTreeMap::from([
            (CacheRead, Inclusive),
            (CacheWrite, Inclusive),
            (Reasoning, Inclusive),
        ]),
    };
    let request = raw.normalize();
    assert_eq!(request.counts.input_tokens, None);
    assert_eq!(request.counts.output_tokens, None);
    assert_eq!(
        request.issues,
        [
            UsageIssue {
                counter: Input,
                kind: UsageIssueKind::Overflow,
                evidence: Some(raw.clone()),
            },
            UsageIssue {
                counter: Output,
                kind: UsageIssueKind::ConflictingCounts,
                evidence: Some(raw.clone()),
            }
        ]
    );
    let mut raw = RawUsageReport {
        counts: Usage {
            cache_read_tokens: Some(20),
            input_modalities: ModalityUsage {
                audio_tokens: Some(10),
                other_tokens: None,
            },
            ..counts(80, 0)
        },
        inclusion: BTreeMap::from([(CacheRead, Excluded), (InputAudio, Excluded)]),
    };
    assert_eq!(
        raw.normalize().issues,
        [UsageIssue {
            counter: Input,
            kind: UsageIssueKind::MissingIntersection,
            evidence: Some(raw.clone()),
        }]
    );
    raw.counts.intersections.cache_read_audio = Some(5);
    assert_eq!(raw.normalize().counts.input_tokens, Some(105));
    raw.inclusion.insert(InputAudio, Inclusive);
    assert_eq!(
        raw.normalize().issues,
        [UsageIssue {
            counter: Input,
            kind: UsageIssueKind::ConflictingCounts,
            evidence: Some(raw.clone()),
        }]
    );
}

#[test]
fn positioned_updates_merge_once_and_continuation_reports_only_delta() {
    use UsageUpdateMode::{Cumulative, Incremental, Unknown};
    let mut accumulator = UsageAccumulator::default();
    let first = update(1, Incremental, &counts(50, 0));
    assert_eq!(accumulator.apply(first.clone()), Ok(true));
    assert_eq!(accumulator.apply(first), Ok(false));
    assert_eq!(
        accumulator.apply(update(1, Incremental, &counts(51, 0))),
        Err(UsageMergeError::ConflictingPosition)
    );
    assert_eq!(
        accumulator.apply(update(2, Incremental, &counts(30, 10))),
        Ok(true)
    );
    let baseline = accumulator.usage().counts;
    assert_eq!(baseline, counts(80, 10));
    let final_total = Usage {
        cache_read_tokens: Some(20),
        cache_write_tokens: Some(10),
        ..counts(110, 16)
    };
    assert_eq!(
        accumulator.apply(update(4, Cumulative, &final_total)),
        Ok(true)
    );
    assert_eq!(
        accumulator.apply(update(3, Incremental, &counts(80, 8))),
        Ok(false)
    );
    assert_eq!(accumulator.position(), Some(4));
    assert_eq!(accumulator.usage().counts, final_total);
    assert_eq!(accumulator.usage().counts.since(&baseline), counts(30, 6));
    assert_eq!(baseline.since(&final_total), Usage::default());
    assert_eq!(
        accumulator.apply(update(5, Unknown, &counts(100, 20))),
        Ok(true)
    );
    assert_eq!(accumulator.usage().counts.total_tokens(), None);
    assert!(
        accumulator
            .usage()
            .issues
            .iter()
            .any(|evidence| evidence.kind == UsageIssueKind::UnknownUpdateMode)
    );
    assert_eq!(
        accumulator.apply(update(6, Cumulative, &final_total)),
        Ok(true)
    );
    assert_eq!(accumulator.usage().counts, final_total);
    assert_eq!(accumulator.usage().issues, []);
}

#[test]
fn usage_revisions_and_capacity_preserve_previous_scope_sequence_on_failure() {
    let usage_id = UsageId::new("ledger");
    let mut snapshot = UsageSnapshot {
        scope: UsageScope {
            usage_id: usage_id.clone(),
            sequence: 0,
        },
        records: vec![],
    };
    let mut record = ModelUsageRecord {
        key: ContributionKey {
            usage_id,
            record_id: UsageRecordId::new("generation"),
            response_ordinal: 0,
        },
        call_id: ModelCallId::new("original-call").unwrap(),
        revision: 0,
        provider: "provider".into(),
        model: "served".into(),
        selected_model_id: None,
        lineage_id: LineageId::new("lineage"),
        source: ModelUsageSource::Primary,
        tool: None,
        usage: RequestUsage {
            counts: counts(80, 0),
            issues: vec![],
        },
        price_context: owlagent_core::PriceContext::default(),
        valuation: ModelCostQuote::NotReached,
        context: None,
    };
    assert_eq!(snapshot.merge_record(record.clone()), Ok(true));
    assert_eq!(snapshot.merge_record(record.clone()), Ok(false));
    let old = record.clone();
    record.usage.counts.input_tokens = Some(110);
    assert_eq!(
        snapshot.merge_record(record.clone()),
        Err(UsageMergeError::ConflictingRevision)
    );
    assert_eq!(snapshot.scope.sequence, 1);
    record.revision = 1;
    assert_eq!(snapshot.merge_record(record.clone()), Ok(true));
    assert_eq!(snapshot.merge_record(old), Ok(false));
    assert_eq!(snapshot.scope.sequence, 2);
    assert_eq!(snapshot.records, [record.clone()]);
    assert_eq!(snapshot.validate(), Ok(()));
    let mut foreign = record.clone();
    foreign.key.usage_id = UsageId::new("fork");
    assert_eq!(
        snapshot.merge_record(foreign),
        Err(UsageMergeError::ScopeMismatch)
    );
    let before = snapshot.clone();
    for reassigned in [
        ModelUsageRecord {
            call_id: ModelCallId::new("other-call").unwrap(),
            revision: 2,
            ..record.clone()
        },
        ModelUsageRecord {
            lineage_id: LineageId::new("other-lineage"),
            revision: 2,
            ..record.clone()
        },
        ModelUsageRecord {
            source: ModelUsageSource::Compaction,
            revision: 2,
            ..record.clone()
        },
        ModelUsageRecord {
            model: "other-served".to_owned(),
            revision: 2,
            ..record.clone()
        },
    ] {
        assert_eq!(
            snapshot.merge_record(reassigned),
            Err(UsageMergeError::ConflictingAttribution)
        );
        assert_eq!(snapshot, before);
    }
    let mut oversized = record.clone();
    oversized.key.record_id = UsageRecordId::new("oversized");
    oversized.model = "x".repeat(MAX_USAGE_SNAPSHOT_BYTES);
    assert_eq!(
        snapshot.merge_record(oversized),
        Err(UsageMergeError::CapacityExceeded)
    );
    assert_eq!(snapshot, before);
    let oversized = UsageSnapshot {
        scope: snapshot.scope.clone(),
        records: vec![record; MAX_USAGE_RECORDS + 1],
    };
    assert_eq!(oversized.validate(), Err(UsageMergeError::CapacityExceeded));
}

fn tier(bands: Vec<PricingBand>) -> PricingTier {
    PricingTier {
        service_tier: None,
        bands,
    }
}

fn family(tiers: Vec<PricingTier>) -> PricingRuleFamily {
    PricingRuleFamily {
        matcher: PricingMatcher {
            provider: Some("openai".into()),
            model: Some("served".into()),
            route: None,
        },
        effective_from: OffsetDateTime::UNIX_EPOCH,
        effective_until: Some(OffsetDateTime::UNIX_EPOCH + Duration::days(1)),
        tiers,
    }
}

fn origin(account: &str) -> ProviderOrigin {
    ProviderOrigin {
        adapter: "openai".into(),
        api_family: "responses".into(),
        endpoint_or_deployment: "production".into(),
        account: Some(account.into()),
        model: Some("served".into()),
        session: None,
    }
}

fn cost_input(usage: &Usage) -> ModelCostInput {
    ModelCostInput {
        selected_model_id: Some("selected".into()),
        provider: "openai".into(),
        model: "served".into(),
        origin: origin("primary"),
        request_start: OffsetDateTime::UNIX_EPOCH,
        response_at: OffsetDateTime::UNIX_EPOCH + Duration::days(1),
        usage: *usage,
        price_context: owlagent_core::PriceContext::default(),
    }
}

fn rate(value: &str) -> DimensionTariff {
    DimensionTariff::Rate(value.parse().unwrap())
}

fn band(rate_input: &str, rate_output: &str) -> PricingBand {
    use DimensionTariff::Included;
    use UsageCounter::{
        CacheRead, CacheWrite, Input, InputAudio, InputOther, Output, OutputAudio, OutputOther,
        Reasoning,
    };
    PricingBand {
        rule_id: "standard".into(),
        max_input_tokens: Some(100),
        unit_divisor: NonZeroU64::MIN,
        currency: CurrencyCode::default(),
        rounding: None,
        tariffs: BTreeMap::from([
            (Input, rate(rate_input)),
            (Output, rate(rate_output)),
            (CacheRead, Included),
            (CacheWrite, Included),
            (Reasoning, Included),
            (InputAudio, Included),
            (InputOther, Included),
            (OutputAudio, Included),
            (OutputOther, Included),
        ]),
    }
}

fn catalog(band: PricingBand) -> HostTariffCatalog {
    HostTariffCatalog::new("revision-01".into(), vec![family(vec![tier(vec![band])])])
}

fn applied(quote: ModelCostQuote) -> (String, CurrencyCode, String) {
    match quote {
        ModelCostQuote::Applied {
            amount,
            currency,
            matched_rule_id,
            ..
        } => (amount.to_string(), currency, matched_rule_id),
        other => panic!("expected applied quote, got {other:?}"),
    }
}

fn declined(quote: ModelCostQuote) -> PricingDecline {
    match quote {
        ModelCostQuote::Declined { reason, .. } => reason,
        other => panic!("expected declined quote, got {other:?}"),
    }
}

#[test]
fn catalog_compares_utc_half_open_windows_and_requires_one_matching_family() {
    let tariff = band("1", "0");
    let mut rule = family(vec![tier(vec![tariff])]);
    rule.matcher.route = Some(origin("primary"));
    let base = HostTariffCatalog::new("revision-01".into(), vec![rule.clone()]);
    let mut input = cost_input(&counts(1, 0));
    assert_eq!(applied(evaluate_cost(&base, &input)).0, "1"); // Response timestamp is outside the window.
    input.request_start -= Duration::nanoseconds(1);
    assert_eq!(
        declined(evaluate_cost(&base, &input)),
        PricingDecline::NoRuleFamily
    );
    input.request_start += Duration::days(1);
    assert_eq!(applied(evaluate_cost(&base, &input)).0, "1");
    input.request_start += Duration::nanoseconds(1);
    assert_eq!(
        declined(evaluate_cost(&base, &input)),
        PricingDecline::NoRuleFamily
    );
    input.request_start = OffsetDateTime::UNIX_EPOCH;
    input.origin = origin("different account");
    assert_eq!(
        declined(evaluate_cost(&base, &input)),
        PricingDecline::NoRuleFamily
    );
    input.origin = origin("primary");
    let mut wide = rule.clone();
    wide.matcher.route = None;
    assert_eq!(
        declined(evaluate_cost(
            &HostTariffCatalog::new("rev".into(), vec![rule.clone(), wide]),
            &input
        )),
        PricingDecline::AmbiguousRuleFamily
    );
    let preserved: HostTariffCatalog =
        serde_json::from_value(serde_json::to_value(&base).unwrap()).unwrap();
    assert_eq!(preserved, base);
}

#[test]
fn exact_catalog_declines_explicit_cache_write_retention_tariffs() {
    let input = cost_input(&Usage {
        cache_write_tokens: Some(10),
        cache_write_5m_tokens: Some(4),
        cache_write_1h_tokens: Some(6),
        ..counts(20, 0)
    });
    let mut aggregate = band("1", "0");
    aggregate
        .tariffs
        .insert(UsageCounter::CacheWrite, rate("2"));
    assert_eq!(
        applied(evaluate_cost(&catalog(aggregate.clone()), &input)).0,
        "30"
    );
    for counter in [UsageCounter::CacheWrite5m, UsageCounter::CacheWrite1h] {
        for tariff in [rate("3"), DimensionTariff::Unpriced] {
            let mut retention = aggregate.clone();
            retention.tariffs.insert(counter, tariff);
            assert_eq!(
                declined(evaluate_cost(&catalog(retention), &input)),
                PricingDecline::UnpricedUsage
            );
        }
    }
}

#[test]
fn tier_selection_uses_exact_served_label_then_limited_fallback() {
    let mut priority = band("2", "0");
    priority.rule_id = "priority".into();
    priority.max_input_tokens = Some(20);
    let mut standard = band("3", "0");
    standard.rule_id = "explicit-standard".into();
    let tiers = vec![
        tier(vec![band("1", "0")]),
        PricingTier {
            service_tier: Some(ServiceTier::new("priority")),
            bands: vec![priority],
        },
        PricingTier {
            service_tier: Some(ServiceTier::new("standard")),
            bands: vec![standard],
        },
    ];
    let catalog = HostTariffCatalog::new("rev".into(), vec![family(tiers)]);
    let mut input = cost_input(&counts(20, 0));
    for (label, chosen) in [
        (None, "standard"),
        (Some("default"), "standard"),
        (Some("on_demand"), "standard"),
        (Some("standard"), "explicit-standard"),
        (Some("fast"), "priority"),
    ] {
        input.price_context = label.map_or_else(owlagent_core::PriceContext::default, |tier| {
            owlagent_core::PriceContext::from_service_tier(ServiceTier::new(tier)).unwrap()
        });
        assert_eq!(applied(evaluate_cost(&catalog, &input)).2, chosen);
    }
    input.usage.input_tokens = Some(21);
    assert_eq!(
        declined(evaluate_cost(&catalog, &input)),
        PricingDecline::NoBand
    );
    input
        .price_context
        .insert("service_tier", "mystery")
        .unwrap();
    assert_eq!(
        declined(evaluate_cost(&catalog, &input)),
        PricingDecline::UnknownTier
    );
}

#[test]
fn inclusive_bands_choose_smallest_finite_ceiling_reject_ties_and_need_input() {
    let mut upper = band("2", "0");
    upper.rule_id = "finite-max".into();
    upper.max_input_tokens = Some(u64::MAX);
    let mut unbounded = band("3", "0");
    unbounded.rule_id = "unbounded".into();
    unbounded.max_input_tokens = None;
    let base = band("1", "0");
    let make = |bands| HostTariffCatalog::new("rev".into(), vec![family(vec![tier(bands)])]);
    let catalog = make(vec![unbounded, upper, base.clone()]);
    let mut input = cost_input(&counts(100, 0));
    assert_eq!(applied(evaluate_cost(&catalog, &input)).0, "100");
    input.usage.input_tokens = Some(u64::MAX);
    assert_eq!(applied(evaluate_cost(&catalog, &input)).2, "finite-max");
    input.usage.input_tokens = None;
    assert_eq!(
        declined(evaluate_cost(&catalog, &input)),
        PricingDecline::UnknownCount
    );
    input.usage.input_tokens = Some(100);
    assert_eq!(
        declined(evaluate_cost(&make(vec![base.clone(), base]), &input)),
        PricingDecline::AmbiguousBand
    );
}

#[test]
fn overlapping_tariffs_subtract_intersection_once_and_decline_conflicts() {
    use UsageCounter::{CacheRead, CacheReadAudio, InputAudio};
    let mut band = band("1", "0");
    band.tariffs
        .extend([(CacheRead, rate("2")), (InputAudio, rate("3"))]);
    let mut usage = Usage {
        cache_read_tokens: Some(20),
        input_modalities: ModalityUsage {
            audio_tokens: Some(10),
            other_tokens: None,
        },
        ..counts(100, 0)
    };
    assert_eq!(
        declined(evaluate_cost(&catalog(band.clone()), &cost_input(&usage))),
        PricingDecline::MissingIntersection
    );
    usage.intersections.cache_read_audio = Some(5);
    assert_eq!(
        declined(evaluate_cost(&catalog(band.clone()), &cost_input(&usage))),
        PricingDecline::AmbiguousOverlap
    );
    band.tariffs.insert(CacheReadAudio, rate("4"));
    let input = cost_input(&usage);
    assert_eq!(
        applied(evaluate_cost(&catalog(band.clone()), &input)).0,
        "140"
    ); // 75 + 15*2 + 5*3 + 5*4
    assert_eq!(input.usage, usage);
    usage.intersections.cache_read_audio = Some(11);
    assert_eq!(
        declined(evaluate_cost(&catalog(band.clone()), &cost_input(&usage))),
        PricingDecline::ConflictingUsage
    );
    usage.intersections.cache_read_audio = Some(5);
    band.tariffs
        .insert(CacheReadAudio, DimensionTariff::Included);
    assert_eq!(
        applied(evaluate_cost(&catalog(band), &cost_input(&usage))).0,
        "125"
    ); // overlap billed once at input rate
}

#[test]
fn absent_tariff_and_zero_have_distinct_results() {
    let mut band = band("0.5", "0.5");
    band.tariffs.remove(&UsageCounter::CacheRead);
    let mut usage = counts(0, 0);
    assert_eq!(
        declined(evaluate_cost(&catalog(band.clone()), &cost_input(&usage))),
        PricingDecline::UnknownCount
    );
    usage.cache_read_tokens = Some(0);
    assert_eq!(
        applied(evaluate_cost(&catalog(band.clone()), &cost_input(&usage))).0,
        "0"
    );
    usage = Usage {
        cache_read_tokens: Some(1),
        ..counts(1, 0)
    };
    assert_eq!(
        declined(evaluate_cost(&catalog(band), &cost_input(&usage))),
        PricingDecline::UnpricedUsage
    );
}

#[test]
fn exact_valuation_handles_fractional_divisors_rounding_and_large_intermediates() {
    let mut tariff = band("1", "1");
    tariff.unit_divisor = NonZeroU64::new(3).unwrap();
    assert_eq!(
        declined(evaluate_cost(
            &catalog(tariff.clone()),
            &cost_input(&counts(1, 0))
        )),
        PricingDecline::UnrepresentableAmount
    );
    assert_eq!(
        applied(evaluate_cost(
            &catalog(tariff.clone()),
            &cost_input(&counts(1, 2))
        ))
        .0,
        "1"
    );
    tariff.rounding =
        Some(RoundingPolicy::new(RoundingStage::Total, 0, RoundingMode::HalfUp).unwrap());
    assert_eq!(
        applied(evaluate_cost(
            &catalog(tariff.clone()),
            &cost_input(&counts(1, 2))
        ))
        .0,
        "1"
    );
    assert_eq!(
        applied(evaluate_cost(
            &catalog(tariff.clone()),
            &cost_input(&counts(1, 1))
        ))
        .0,
        "1"
    );
    tariff.rounding =
        Some(RoundingPolicy::new(RoundingStage::PerItem, 0, RoundingMode::HalfUp).unwrap());
    assert_eq!(
        applied(evaluate_cost(&catalog(tariff), &cost_input(&counts(1, 1)))).0,
        "0"
    );

    let largest = "79228162514264337593543950335";
    let mut huge = band(largest, "0");
    huge.unit_divisor = NonZeroU64::new(u64::MAX).unwrap();
    huge.max_input_tokens = None;
    assert_eq!(
        applied(evaluate_cost(
            &catalog(huge.clone()),
            &cost_input(&counts(u64::MAX, 0))
        ))
        .0,
        largest
    );
    huge.unit_divisor = NonZeroU64::MIN;
    assert_eq!(
        declined(evaluate_cost(
            &catalog(huge),
            &cost_input(&counts(u64::MAX, 0))
        )),
        PricingDecline::UnrepresentableAmount
    );
}

#[test]
fn exact_wire_amounts_and_currency_can_only_appear_in_applied_quotes() {
    let mut tariff = band("1", "0");
    let usd = evaluate_cost(&catalog(tariff.clone()), &cost_input(&counts(2, 0)));
    tariff.currency = "EUR".parse().unwrap();
    let eur = evaluate_cost(&catalog(tariff.clone()), &cost_input(&counts(2, 0)));
    assert_ne!(usd, eur);
    let wire = serde_json::to_value(&eur).unwrap();
    assert_eq!(wire["applied"]["amount"], "2");
    assert_eq!(wire["applied"]["currency"], "EUR");
    assert_eq!(serde_json::from_value::<ModelCostQuote>(wire).unwrap(), eur);
    for invalid in [
        json!(0.1),
        json!(1),
        json!("-0"),
        json!("-1"),
        json!("NaN"),
        json!("1_2"),
        json!("1e-2"),
        json!("0.00000000000000000000000000001"),
    ] {
        assert!(serde_json::from_value::<NonNegativeDecimal>(invalid).is_err());
    }
    for invalid in ["eur", "ZZZ", "USD "] {
        assert!(invalid.parse::<CurrencyCode>().is_err());
    }
    assert!(RoundingPolicy::new(RoundingStage::Total, 29, RoundingMode::Down).is_err());
    assert!(
        serde_json::from_value::<RoundingPolicy>(
            json!({"stage":"total", "digits":29, "mode":"down"})
        )
        .is_err()
    );
    let declined = evaluate_cost(&catalog(tariff), &cost_input(&Usage::default()));
    let mut injected = serde_json::to_value(declined).unwrap();
    injected["declined"]["amount"] = json!("0");
    assert!(serde_json::from_value::<ModelCostQuote>(injected).is_err());
    for kind in ["disabled", "not_reached"] {
        let injected = serde_json::Value::Object(serde_json::Map::from_iter([(
            kind.into(),
            json!({"amount": "0"}),
        )]));
        assert!(serde_json::from_value::<ModelCostQuote>(injected).is_err());
    }
}

#[test]
fn context_breakdown_measures_occurrences_and_distinct_versions_without_content() {
    let argument = json!({"argument": "é"});
    let occurrences = [
        ContextOccurrence {
            group: ContextGroup::Memory,
            version: Some("private/version"),
            text: ContextTextKind::Text("𐐷e\u{301}  "),
        },
        ContextOccurrence {
            group: ContextGroup::Memory,
            version: Some("private/version"),
            text: ContextTextKind::Text("𐐷e\u{301}  "),
        },
        ContextOccurrence {
            group: ContextGroup::ToolCalls,
            version: None,
            text: ContextTextKind::Arguments(&argument),
        },
        ContextOccurrence {
            group: ContextGroup::ToolCalls,
            version: None,
            text: ContextTextKind::Result(&json!(null)),
        },
    ];
    let context = ContextBreakdown::measure(
        occurrences,
        1,
        [
            UnmeasuredMedia::Audio,
            UnmeasuredMedia::Audio,
            UnmeasuredMedia::Image,
        ],
    )
    .unwrap();
    let wire = serde_json::to_value(&context).unwrap();
    assert_eq!(
        wire,
        json!({
            "method": "text_characters_v1",
            "counted_input_characters": 30,
            "groups": {
                "memory": {"characters": 10, "items": {"total": {
                    "characters": 10, "occurrences": 2, "distinct_versions": 1
                }}},
                "tool_calls": {"characters": 20, "items": {"total": {
                    "characters": 20, "occurrences": 2, "calls": 1,
                    "argument_characters": 16, "result_characters": 4
                }}}
            },
            "unmeasured_content": ["audio", "image"]
        })
    );
    assert_eq!(
        serde_json::from_value::<ContextBreakdown>(wire).unwrap(),
        context
    );
    assert!(
        serde_json::from_value::<ContextBreakdown>(json!({
            "method": "text_characters_v1",
            "counted_input_characters": 0,
            "groups": {},
            "unmeasured_audio": 1
        }))
        .is_err()
    );
}

#[test]
fn unbounded_bands_are_explicit_and_half_even_rounds_at_the_selected_scale() {
    let mut band = band("1", "0");
    let mut wire = serde_json::to_value(&band).unwrap();
    wire.as_object_mut().unwrap().remove("max_input_tokens");
    assert!(serde_json::from_value::<PricingBand>(wire.clone()).is_err());
    wire["max_input_tokens"] = serde_json::Value::Null;
    assert_eq!(
        serde_json::from_value::<PricingBand>(wire)
            .unwrap()
            .max_input_tokens,
        None
    );

    band.rounding =
        Some(RoundingPolicy::new(RoundingStage::Total, 0, RoundingMode::HalfEven).unwrap());
    band.unit_divisor = NonZeroU64::new(2).unwrap();
    let catalog = catalog(band);
    assert_eq!(
        applied(evaluate_cost(&catalog, &cost_input(&counts(5, 0)))).0,
        "2"
    );
    assert_eq!(
        applied(evaluate_cost(&catalog, &cost_input(&counts(7, 0)))).0,
        "4"
    );
}

#[test]
fn normalization_and_pricing_reject_impossible_joint_marginals() {
    use SubsetInclusion::Inclusive;
    use UsageCounter::{CacheRead, CacheWrite, Input, InputAudio};
    let mut raw = RawUsageReport {
        counts: Usage {
            cache_read_tokens: Some(4),
            cache_write_tokens: Some(4),
            input_modalities: ModalityUsage {
                audio_tokens: Some(6),
                other_tokens: None,
            },
            intersections: UsageIntersections {
                cache_read_audio: Some(0),
                cache_write_audio: Some(0),
                ..UsageIntersections::default()
            },
            ..counts(10, 0)
        },
        inclusion: BTreeMap::from([
            (CacheRead, Inclusive),
            (CacheWrite, Inclusive),
            (InputAudio, Inclusive),
        ]),
    };
    let catalog = catalog(band("1", "0"));
    let normalized = raw.normalize();
    assert_eq!(normalized.counts.input_tokens, None);
    assert_eq!(
        normalized.issues,
        [UsageIssue {
            counter: Input,
            kind: UsageIssueKind::ConflictingCounts,
            evidence: Some(raw.clone())
        }]
    );
    assert_eq!(
        declined(evaluate_cost(&catalog, &cost_input(&raw.counts))),
        PricingDecline::ConflictingUsage
    );
    raw.counts.input_tokens = Some(14);
    assert_eq!(raw.normalize().counts.input_tokens, Some(14));
    assert_eq!(raw.normalize().issues, []);
    assert_eq!(
        applied(evaluate_cost(&catalog, &cost_input(&raw.counts))).0,
        "14"
    );
    raw.counts.input_tokens = Some(10);
    raw.counts.intersections.cache_write_audio = None;
    assert_eq!(raw.normalize().counts.input_tokens, Some(10)); // The unknown intersection is not zero.
}

#[test]
fn inclusive_subset_must_fit_the_raw_total_before_adding_exclusions() {
    use SubsetInclusion::{Excluded, Inclusive};
    use UsageCounter::{CacheRead, Input, InputAudio};
    let raw = RawUsageReport {
        counts: Usage {
            cache_read_tokens: Some(10),
            input_modalities: ModalityUsage {
                audio_tokens: Some(15),
                other_tokens: None,
            },
            intersections: UsageIntersections {
                cache_read_audio: Some(0),
                ..UsageIntersections::default()
            },
            ..counts(10, 0)
        },
        inclusion: BTreeMap::from([(CacheRead, Excluded), (InputAudio, Inclusive)]),
    };
    let result = raw.normalize();
    assert_eq!(result.counts.input_tokens, None);
    assert_eq!(
        result.issues,
        [UsageIssue {
            counter: Input,
            kind: UsageIssueKind::ConflictingCounts,
            evidence: Some(raw)
        }]
    );
}

#[test]
fn detached_accumulator_preserves_normalization_evidence_and_replays_only_the_cursor() {
    use UsageCounter::Reasoning;
    use UsageUpdateMode::{Cumulative, Incremental};
    let raw_baseline = RawUsageReport {
        counts: Usage {
            reasoning_tokens: Some(21),
            ..counts(80, 20)
        },
        inclusion: BTreeMap::from([(Reasoning, SubsetInclusion::Inclusive)]),
    };
    let baseline = UsageUpdate {
        position: 7,
        mode: Cumulative,
        usage: raw_baseline.normalize(),
    };
    let mut accumulator = UsageAccumulator::default();
    assert_eq!(accumulator.apply(baseline.clone()), Ok(true));
    assert_eq!(accumulator.usage(), &baseline.usage);
    let exported = accumulator.export_state();
    let detached =
        serde_json::from_str::<UsageAccumulatorState>(&serde_json::to_string(&exported).unwrap())
            .unwrap();
    let mut restored = UsageAccumulator::from_state(detached).unwrap();
    assert_eq!(restored.apply(baseline.clone()), Ok(false));
    assert_eq!(
        restored.usage().issues[0].evidence.as_ref(),
        Some(&raw_baseline)
    );

    let increment = UsageUpdate {
        position: 8,
        mode: Incremental,
        usage: RawUsageReport {
            counts: Usage {
                reasoning_tokens: Some(1),
                ..counts(30, 2)
            },
            inclusion: BTreeMap::from([(Reasoning, SubsetInclusion::Unknown)]),
        }
        .normalize(),
    };
    assert_eq!(restored.apply(increment.clone()), Ok(true));
    assert_eq!(restored.position(), Some(8));
    assert_eq!(restored.usage().counts.input_tokens, Some(110));
    assert_eq!(
        restored
            .usage()
            .counts
            .since(&baseline.usage.counts)
            .input_tokens,
        Some(30)
    );
    assert_eq!(
        restored.usage().issues,
        [
            baseline.usage.issues[0].clone(),
            increment.usage.issues[0].clone()
        ]
    );
    let mut restored = UsageAccumulator::from_state(restored.export_state()).unwrap();
    assert_eq!(restored.apply(increment.clone()), Ok(false));
    assert_eq!(restored.usage().counts.input_tokens, Some(110));
    let mut conflicting = increment;
    conflicting.usage.issues.clear();
    assert_eq!(
        restored.apply(conflicting),
        Err(UsageMergeError::ConflictingPosition)
    );
    assert_eq!(
        restored.apply(update(7, Incremental, &counts(95, 20))),
        Ok(false)
    );
    let mut invalid = restored.export_state();
    invalid.last_position = Some(9);
    assert_eq!(
        UsageAccumulator::from_state(invalid),
        Err(UsageMergeError::InvalidAccumulatorState)
    );
}

#[test]
fn accumulator_rejects_an_inconsistent_cumulative_baseline_and_duplicate_issue_keys() {
    use UsageUpdateMode::Cumulative;
    let mut accumulator = UsageAccumulator::default();
    assert_eq!(
        accumulator.apply(update(1, Cumulative, &counts(80, 0))),
        Ok(true)
    );
    let mut inconsistent = accumulator.export_state();
    inconsistent.usage.counts.input_tokens = Some(81);
    assert_eq!(
        UsageAccumulator::from_state(inconsistent),
        Err(UsageMergeError::InvalidAccumulatorState)
    );
    let issue = UsageIssue {
        counter: UsageCounter::Input,
        kind: UsageIssueKind::Overflow,
        evidence: None,
    };
    let mut duplicate = update(2, Cumulative, &Usage::default());
    duplicate.usage.issues = vec![issue.clone(), issue];
    assert_eq!(
        accumulator.apply(duplicate),
        Err(UsageMergeError::DuplicateUsageIssue)
    );
    assert_eq!(accumulator.position(), Some(1));
}

fn raw_input_with_excluded_audio(cache_write: u64) -> RawUsageReport {
    use SubsetInclusion::{Excluded, Inclusive};
    use UsageCounter::{CacheRead, CacheWrite, InputAudio};
    RawUsageReport {
        counts: Usage {
            cache_read_tokens: Some(6),
            cache_write_tokens: Some(cache_write),
            input_modalities: ModalityUsage {
                audio_tokens: Some(4),
                other_tokens: None,
            },
            ..counts(10, 0)
        },
        inclusion: BTreeMap::from([
            (CacheRead, Inclusive),
            (CacheWrite, Inclusive),
            (InputAudio, Excluded),
        ]),
    }
}

#[test]
fn excluded_audio_cannot_mask_inclusive_cache_counts_beyond_the_raw_total() {
    let raw = raw_input_with_excluded_audio(6);
    let normalized = raw.normalize();
    assert_eq!(normalized.counts.input_tokens, None);
    assert_eq!(
        normalized.issues,
        [UsageIssue {
            counter: UsageCounter::Input,
            kind: UsageIssueKind::ConflictingCounts,
            evidence: Some(raw)
        }]
    );
    assert_eq!(
        declined(evaluate_cost(
            &catalog(band("1", "0")),
            &cost_input(&normalized.counts)
        )),
        PricingDecline::UnknownCount
    );
}

#[test]
fn inclusive_cache_counts_can_fill_the_raw_total_before_adding_excluded_audio() {
    let normalized = raw_input_with_excluded_audio(4).normalize();
    assert_eq!(normalized.counts.input_tokens, Some(14));
    assert_eq!(normalized.issues, []);
    assert_eq!(
        applied(evaluate_cost(
            &catalog(band("1", "0")),
            &cost_input(&normalized.counts)
        ))
        .0,
        "14"
    );
}

#[test]
fn restored_incremental_baseline_must_cover_its_last_increment() {
    let mut accumulator = UsageAccumulator::default();
    assert_eq!(
        accumulator.apply(update(1, UsageUpdateMode::Incremental, &counts(30, 0))),
        Ok(true)
    );
    let state = accumulator.export_state();
    assert_eq!(UsageAccumulator::from_state(state.clone()), Ok(accumulator));
    let mut smaller = state.clone();
    smaller.usage.counts.input_tokens = Some(1);
    assert_eq!(
        UsageAccumulator::from_state(smaller),
        Err(UsageMergeError::InvalidAccumulatorState)
    );
    let mut unreported = state;
    unreported.usage.counts.intersections.reasoning_audio = Some(0);
    assert_eq!(
        UsageAccumulator::from_state(unreported),
        Err(UsageMergeError::InvalidAccumulatorState)
    );
}

#[test]
fn restored_unknown_update_cannot_have_known_baseline_counts() {
    let mut accumulator = UsageAccumulator::default();
    assert_eq!(
        accumulator.apply(update(1, UsageUpdateMode::Unknown, &counts(30, 0))),
        Ok(true)
    );
    let mut state = accumulator.export_state();
    assert_eq!(UsageAccumulator::from_state(state.clone()), Ok(accumulator));
    state.usage.counts.input_tokens = Some(30);
    assert_eq!(
        UsageAccumulator::from_state(state),
        Err(UsageMergeError::InvalidAccumulatorState)
    );
}

#[test]
fn known_intersection_outside_the_selected_rectangle_contributes_to_the_union() {
    use UsageCounter::{
        CacheRead, CacheReadAudio, CacheWrite, CacheWriteOther, InputAudio, InputOther,
    };
    let mut raw = RawUsageReport {
        counts: Usage {
            cache_read_tokens: Some(8),
            cache_write_tokens: Some(1),
            input_modalities: ModalityUsage {
                audio_tokens: Some(8),
                other_tokens: Some(1),
            },
            intersections: owlagent_core::UsageIntersections {
                cache_read_audio: Some(6),
                cache_write_other: Some(1),
                ..Default::default()
            },
            ..counts(10, 0)
        },
        inclusion: [
            CacheRead,
            CacheWrite,
            InputAudio,
            InputOther,
            CacheReadAudio,
            CacheWriteOther,
        ]
        .into_iter()
        .map(|counter| (counter, SubsetInclusion::Inclusive))
        .collect(),
    };
    let rejected = raw.normalize();
    assert_eq!(rejected.counts.input_tokens, None);
    assert_eq!(rejected.issues[0].kind, UsageIssueKind::ConflictingCounts);
    assert_eq!(
        declined(evaluate_cost(
            &catalog(band("1", "0")),
            &cost_input(&rejected.counts)
        )),
        PricingDecline::UnknownCount
    );
    raw.counts.input_tokens = Some(11);
    let accepted = raw.normalize();
    assert_eq!(accepted.counts.input_tokens, Some(11));
    assert_eq!(accepted.issues, []);
}

#[test]
fn retention_subsets_normalize_and_replay_as_independent_counters() {
    let raw = RawUsageReport {
        counts: Usage {
            input_tokens: Some(3),
            output_tokens: Some(7),
            cache_read_tokens: Some(100),
            cache_write_5m_tokens: Some(16),
            cache_write_1h_tokens: Some(4),
            ..Usage::default()
        },
        inclusion: [UsageCounter::CacheRead, UsageCounter::CacheWrite]
            .into_iter()
            .map(|counter| (counter, SubsetInclusion::Excluded))
            .collect(),
    };
    let first = raw.normalize();
    assert_eq!(first.counts.input_tokens, Some(123));
    assert_eq!(first.counts.cache_write_tokens, Some(20));
    assert_eq!(first.issues, []);

    let mut conflict = raw.clone();
    conflict.counts.cache_write_tokens = Some(19);
    let invalid = conflict.normalize();
    assert!(
        matches!(invalid.issues.as_slice(), [issue] if issue.kind == UsageIssueKind::ConflictingCounts && issue.evidence.as_ref() == Some(&conflict))
    );
    conflict.counts.cache_write_1h_tokens = None;
    conflict.counts.cache_write_tokens = Some(15);
    assert!(
        conflict
            .normalize()
            .issues
            .iter()
            .any(|issue| issue.kind == UsageIssueKind::ConflictingCounts)
    );

    let mut accumulator = UsageAccumulator::default();
    accumulator
        .apply(UsageUpdate {
            position: 1,
            mode: UsageUpdateMode::Cumulative,
            usage: first.clone(),
        })
        .unwrap();
    let state = serde_json::to_vec(&accumulator.export_state()).unwrap();
    let mut restored =
        UsageAccumulator::from_state(serde_json::from_slice(&state).unwrap()).unwrap();
    restored
        .apply(UsageUpdate {
            position: 2,
            mode: UsageUpdateMode::Incremental,
            usage: first.clone(),
        })
        .unwrap();
    let total = restored.usage().counts;
    assert_eq!(total.cache_write_tokens, Some(40));
    assert_eq!(total.cache_write_5m_tokens, Some(32));
    assert_eq!(total.cache_write_1h_tokens, Some(8));
    assert_eq!(total.since(&first.counts), first.counts);
    assert!(
        serde_json::to_value(Usage::default())
            .unwrap()
            .get("cache_write_5m_tokens")
            .is_none()
    );
}

#[test]
fn price_context_is_bounded_and_provider_observations_win_over_defaults() {
    use owlagent_core::PriceContext;
    let mut observed = PriceContext::default().with_speed("fast").unwrap();
    let defaults = PriceContext::default()
        .with_speed("normal")
        .unwrap()
        .with_processing("batch")
        .unwrap();
    observed.merge_host_defaults(&defaults);
    assert_eq!(observed.get("speed"), Some("fast"));
    assert_eq!(observed.get("processing"), Some("batch"));
    observed.merge_observed(PriceContext::default().with_speed("standard").unwrap());
    assert_eq!(observed.get("speed"), Some("standard"));
    assert_eq!(observed.get("processing"), Some("batch"));
    assert_eq!(
        serde_json::from_value::<PriceContext>(serde_json::to_value(&observed).unwrap()).unwrap(),
        observed
    );
    assert!(observed.insert("speed", "a\nb").is_err());
    assert!(observed.insert("speed", &"a".repeat(65)).is_err());
    assert!(
        serde_json::from_str::<PriceContext>(
            r#"{"a":"x","b":"x","c":"x","d":"x","e":"x","f":"x","g":"x","h":"x","i":"x"}"#
        )
        .is_err()
    );
    assert!(serde_json::from_str::<PriceContext>(r#"{"SPEED":"fast"}"#).is_err());
}
