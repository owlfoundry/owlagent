use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroU64,
    sync::Arc,
};

use owlagent_core::{CurrencyCode, DimensionTariff, PricingBand, ProviderOrigin, UsageCounter};
use time::OffsetDateTime;

use crate::{
    CompileError, CompileOptions, DataFormat, Diagnostic, DiagnosticReason, PriceKey,
    ServedBinding, UnsupportedPolicy,
    budget::Budget,
    catalog::{BEGINNING, Card, Entries, Entry, TierCards, Window, is_base_label},
    valid_label,
    wire::{Clause, Conditional, Constraint, Model, Provider, Rate, Variant},
};

type Prices<'a> = BTreeMap<&'a str, &'a Rate>;

pub(crate) struct Compiled {
    pub entries: Entries,
    pub diagnostics: Vec<Diagnostic>,
}

pub(crate) fn source(
    input: &[u8],
    format: DataFormat,
    options: &CompileOptions,
    budget: &mut Budget,
) -> Result<Compiled, CompileError> {
    budget.charge(input.len().div_ceil(16), 1)?;
    let providers: Vec<Provider> = serde_json::from_slice(input)?;
    let mut provider_claims = BTreeSet::new();
    let mut canonical = BTreeMap::new();
    let mut aliases = BTreeMap::new();
    let mut diagnostics = Vec::new();
    let mut has_rate = false;
    for provider in providers {
        let names = exact_names(&provider.id, provider.predicate.as_ref(), budget)?;
        if !names
            .iter()
            .all(|name| provider_claims.insert((*name).to_owned()))
        {
            return Err(CompileError::AmbiguousIdentity);
        }
        for model in provider.models {
            let models = exact_names(&model.id, Some(&model.predicate), budget)?;
            budget.charge(names.len(), models.len())?;
            let key = PriceKey::new(&provider.id, &model.id);
            let windows = compile_model(
                &model,
                &key,
                format,
                options.unsupported,
                &mut diagnostics,
                budget,
            )?;
            has_rate |= windows
                .iter()
                .any(|window| window.cards.values().any(|card| card.bands().is_some()));
            let windows = Arc::<[Window]>::from(windows);
            if canonical
                .insert(key.clone(), Arc::clone(&windows))
                .is_some()
            {
                return Err(CompileError::AmbiguousIdentity);
            }
            for &provider in &names {
                for model in &models {
                    insert_alias(
                        &mut aliases,
                        PriceKey::new(provider, *model),
                        &key,
                        None,
                        &windows,
                        budget,
                    )?;
                }
            }
        }
    }
    let mut bindings = BTreeMap::new();
    for ServedBinding {
        source,
        served,
        route,
    } in &options.bindings
    {
        validate_binding(source, served, route.as_ref(), budget)?;
        let claim = (source, route.as_ref());
        if bindings
            .insert(served, claim)
            .is_some_and(|previous| previous != claim)
        {
            return Err(CompileError::AmbiguousIdentity);
        }
        if let Some(windows) = canonical.get(source) {
            insert_alias(
                &mut aliases,
                served.clone(),
                source,
                route.as_ref(),
                windows,
                budget,
            )?;
        } else if aliases.contains_key(served) {
            // A binding reserves this served identity even if its target is absent in this feed.
            return Err(CompileError::AmbiguousIdentity);
        }
    }
    if !has_rate {
        return Err(CompileError::EmptyCatalog);
    }
    Ok(Compiled {
        entries: Entries(aliases),
        diagnostics,
    })
}

fn validate_binding(
    source: &PriceKey,
    served: &PriceKey,
    route: Option<&ProviderOrigin>,
    budget: &mut Budget,
) -> Result<(), CompileError> {
    if !source.valid()
        || !served.valid()
        || route.is_some_and(|route| !route.is_compatible_with(route))
    {
        return Err(CompileError::Malformed("invalid served binding"));
    }
    budget.key(source)?;
    budget.key(served)?;
    if let Some(route) = route {
        for label in Budget::route_labels(route) {
            budget.label(label)?;
        }
    }
    Ok(())
}

fn exact_names<'a>(
    canonical: &'a str,
    clause: Option<&'a Clause>,
    budget: &mut Budget,
) -> Result<BTreeSet<&'a str>, CompileError> {
    let mut names = BTreeSet::from([canonical]);
    if let Some(clause) = clause {
        if !clause.valid() {
            return Err(CompileError::Malformed(
                "invalid model or provider predicate",
            ));
        }
        let mut exact = Vec::new();
        if clause.collect_exact(&mut exact) {
            names.extend(exact);
        }
    }
    if !names.iter().all(|name| valid_label(name)) {
        return Err(CompileError::Malformed(
            "invalid model or provider identifier",
        ));
    }
    for name in &names {
        budget.label(name)?;
    }
    Ok(names)
}

fn insert_alias(
    aliases: &mut BTreeMap<PriceKey, Entry>,
    served: PriceKey,
    source: &PriceKey,
    route: Option<&ProviderOrigin>,
    windows: &Arc<[Window]>,
    budget: &mut Budget,
) -> Result<(), CompileError> {
    use std::collections::btree_map::Entry as Claim;
    budget.key(&served)?;
    let normalize = served.provider == "openai" && source.provider != "openai";
    match aliases.entry(served) {
        Claim::Vacant(claim) => {
            budget.key(source)?;
            claim.insert(Entry {
                canonical: source.clone(),
                route: route.cloned(),
                windows: if normalize {
                    normalize_served_openai(windows, budget)?
                } else {
                    Arc::clone(windows)
                },
            });
        }
        Claim::Occupied(claim)
            if &claim.get().canonical == source && claim.get().route.as_ref() == route => {}
        Claim::Occupied(_) => return Err(CompileError::AmbiguousIdentity),
    }
    Ok(())
}

fn add_openai_labels(cards: &mut TierCards, budget: &mut Budget) -> Result<(), CompileError> {
    let fast = Some("fast".to_owned());
    let priority = Some("priority".to_owned());
    let (label, card) = match (cards.get(&fast), cards.get(&priority)) {
        (Some(a), Some(b)) if a != b => return Err(CompileError::ConflictingOpenAiTiers),
        (None, Some(card)) => (fast, card),
        (Some(card), None) => (priority, card),
        _ => return Ok(()),
    };
    card.charge_clone(label.as_deref(), budget)?;
    cards.insert(label, card.clone());
    Ok(())
}

fn normalize_served_openai(
    windows: &[Window],
    budget: &mut Budget,
) -> Result<Arc<[Window]>, CompileError> {
    budget.charge(windows.len(), 1)?;
    let mut normalized = Vec::with_capacity(windows.len());
    for window in windows {
        window.charge_clone(budget)?;
        let mut window = window.clone();
        add_openai_labels(&mut window.cards, budget)?;
        window.append(&mut normalized);
    }
    Ok(normalized.into())
}

fn compile_model(
    model: &Model,
    key: &PriceKey,
    format: DataFormat,
    policy: UnsupportedPolicy,
    diagnostics: &mut Vec<Diagnostic>,
    budget: &mut Budget,
) -> Result<Vec<Window>, CompileError> {
    let input = model.prices.get();
    let base: Vec<Conditional> = if input.starts_with('[') {
        serde_json::from_str(input)?
    } else {
        vec![Conditional {
            constraint: Constraint::Always,
            prices: serde_json::from_str(input)?,
        }]
    };
    let first = base
        .first()
        .ok_or(CompileError::Malformed("empty conditional price list"))?;
    let variants = model.price_variants.as_deref().unwrap_or_default();
    if format == DataFormat::V1 && model.price_variants.is_some() {
        return Err(CompileError::Malformed(
            "v1 does not support price_variants",
        ));
    }

    let (starts, groups, unscoped) = pricing_windows(&base, variants, budget)?;
    let base_daily = base
        .iter()
        .any(|price| matches!(price.constraint, Constraint::Daily));
    let mut starts = starts.into_iter().peekable();
    let mut windows = Vec::new();
    while let Some(from) = starts.next() {
        budget.charge(base.len(), 1)?;
        let chosen = base
            .iter()
            .rev()
            .find(|price| price.constraint.active(from))
            .unwrap_or(first);
        for name in chosen.prices.0.keys() {
            budget.label(name)?;
        }
        let prices = chosen
            .prices
            .0
            .iter()
            .map(|(key, price)| (key.as_str(), price))
            .collect();
        let context_blocked = unscoped.is_some_and(|start| start <= from);
        WindowCompiler {
            key,
            from,
            until: starts.peek().copied(),
            policy,
            diagnostics,
            budget,
        }
        .window(&prices, &groups, base_daily, context_blocked)?
        .append(&mut windows);
    }
    Ok(windows)
}

type VariantGroups<'a> = BTreeMap<&'a str, Vec<&'a Variant>>;

fn pricing_windows<'a>(
    base: &[Conditional],
    variants: &'a [Variant],
    budget: &mut Budget,
) -> Result<
    (
        BTreeSet<OffsetDateTime>,
        VariantGroups<'a>,
        Option<OffsetDateTime>,
    ),
    CompileError,
> {
    let mut starts = BTreeSet::from([BEGINNING]);
    let mut groups = BTreeMap::<&str, Vec<_>>::new();
    let mut unscoped = None;
    for price in base {
        if let Some(start) = constraint_start(price.constraint)? {
            starts.insert(start);
        }
    }
    for variant in variants {
        budget.charge(variant.when.0.len(), 1)?;
        if variant.when.0.is_empty()
            || variant
                .when
                .0
                .iter()
                .any(|(key, value)| !valid_label(key) || !valid_label(value))
        {
            return Err(CompileError::Malformed("invalid variant context"));
        }
        let start = constraint_start(variant.constraint)?;
        // Batch rates never participate in ordinary generation, including in its timeline.
        if variant
            .when
            .0
            .get("processing")
            .is_some_and(|value| value == "batch")
        {
            continue;
        }
        if let Some(tier) = variant.when.0.get("service_tier") {
            budget.label(tier)?;
            if let Some(start) = start {
                starts.insert(start);
            }
            groups.entry(tier).or_default().push(variant);
        } else {
            // Missing context blocks every later window once the first such variant could apply.
            let start = start.unwrap_or(BEGINNING);
            unscoped = Some(unscoped.map_or(start, |old: OffsetDateTime| old.min(start)));
        }
    }
    if let Some(start) = unscoped {
        starts.insert(start);
    }
    Ok((starts, groups, unscoped))
}

fn constraint_start(constraint: Constraint) -> Result<Option<OffsetDateTime>, CompileError> {
    match constraint {
        Constraint::From(start) if !valid_date(start) => Err(CompileError::Malformed(
            "price date is outside the RFC 3339 range",
        )),
        Constraint::From(start) => Ok(Some(start)),
        Constraint::Always | Constraint::Daily => Ok(None),
    }
}

pub(crate) fn valid_date(instant: OffsetDateTime) -> bool {
    (0..=9999).contains(&instant.year())
}

enum VariantPrice<'a> {
    Absent,
    Blocked(DiagnosticReason),
    Rates { rates: Prices<'a>, overridden: bool },
}

impl VariantPrice<'_> {
    fn merge_openai(self, other: Self, budget: &mut Budget) -> Result<Self, CompileError> {
        match (self, other) {
            (Self::Absent, value) | (value, Self::Absent) => Ok(value),
            (Self::Blocked(reason), _) | (_, Self::Blocked(reason)) => Ok(Self::Blocked(reason)),
            (Self::Rates { rates, overridden }, Self::Rates { rates: fast, .. }) => {
                // Even if the window cannot be quoted, comparing tiers traverses their steps.
                for (key, rate) in rates.iter().chain(&fast) {
                    budget.label(key)?;
                    budget.charge(rate.steps.len(), 1)?;
                }
                if rates != fast {
                    return Err(CompileError::ConflictingOpenAiTiers);
                }
                Ok(Self::Rates { rates, overridden })
            }
        }
    }
}

fn variant_prices<'a>(
    variants: &[&'a Variant],
    at: OffsetDateTime,
    standard: &Prices<'a>,
    budget: &mut Budget,
) -> Result<VariantPrice<'a>, CompileError> {
    budget.charge(variants.len(), 1)?;
    let mut overrides = BTreeMap::new();
    let mut active = false;
    for variant in variants {
        if matches!(variant.constraint, Constraint::Daily) {
            return Ok(VariantPrice::Blocked(DiagnosticReason::DailyConstraint));
        }
        if !variant.constraint.active(at) {
            continue;
        }
        if variant.when.0.len() != 1 {
            return Ok(VariantPrice::Blocked(
                DiagnosticReason::UnsupportedVariantContext,
            ));
        }
        active = true;
        for (key, rate) in &variant.prices.0 {
            budget.label(key)?;
            overrides.entry(key.as_str()).or_insert(rate);
        }
    }
    if !active {
        return Ok(VariantPrice::Absent);
    }
    let overridden = !overrides.is_empty();
    budget.charge(standard.len(), 1)?;
    for (&key, &price) in standard {
        overrides.entry(key).or_insert(price);
    }
    Ok(VariantPrice::Rates {
        rates: overrides,
        overridden,
    })
}

struct WindowCompiler<'a> {
    key: &'a PriceKey,
    from: OffsetDateTime,
    until: Option<OffsetDateTime>,
    policy: UnsupportedPolicy,
    diagnostics: &'a mut Vec<Diagnostic>,
    budget: &'a mut Budget,
}

impl WindowCompiler<'_> {
    fn window(
        &mut self,
        prices: &Prices<'_>,
        groups: &VariantGroups<'_>,
        base_daily: bool,
        context_blocked: bool,
    ) -> Result<Window, CompileError> {
        let from = self.from;
        self.budget.charge(1, 2)?;
        self.budget.charge(groups.len(), 1)?;
        let mut cards = BTreeMap::new();
        let standard = if base_daily {
            self.report(None, DiagnosticReason::DailyConstraint)?;
            Card::Masked
        } else if context_blocked {
            self.report(None, DiagnosticReason::UnsupportedVariantContext)?;
            Card::Masked
        } else {
            self.card(None, prices)?
        };
        let blocked = matches!(standard, Card::Masked);
        cards.insert(None, standard);
        for (&tier, group) in groups {
            if self.key.provider == "openai" && tier == "fast" && groups.contains_key("priority") {
                continue;
            }
            let variant = variant_prices(group, from, prices, self.budget)?;
            let (label, variant) =
                if self.key.provider == "openai" && matches!(tier, "fast" | "priority") {
                    let fast = if tier == "priority"
                        && let Some(group) = groups.get("fast")
                    {
                        variant_prices(group, from, prices, self.budget)?
                    } else {
                        VariantPrice::Absent
                    };
                    ("priority", variant.merge_openai(fast, self.budget)?)
                } else {
                    (tier, variant)
                };
            let card = match variant {
                VariantPrice::Absent => continue,
                VariantPrice::Blocked(reason) => {
                    self.report(Some(label), reason)?;
                    Card::Masked
                }
                VariantPrice::Rates { .. } if base_daily || context_blocked => Card::Masked,
                VariantPrice::Rates {
                    overridden: false, ..
                } if is_base_label(label) => Card::BaseAlias,
                VariantPrice::Rates { rates, .. } => self.card(Some(label), &rates)?,
            };
            self.budget.label(label)?;
            cards.insert(Some(label.to_owned()), card);
        }
        if self.key.provider == "openai" {
            add_openai_labels(&mut cards, self.budget)?;
        }
        Ok(Window {
            from,
            blocked,
            cards,
        })
    }

    fn report(&mut self, tier: Option<&str>, reason: DiagnosticReason) -> Result<(), CompileError> {
        self.budget.charge(1, 8)?;
        self.budget.key(self.key)?;
        if let Some(tier) = tier {
            self.budget.label(tier)?;
        }
        self.diagnostics.push(Diagnostic {
            key: self.key.clone(),
            effective_from: self.from,
            effective_until: self.until,
            service_tier: tier.map(str::to_owned),
            reason,
        });
        Ok(())
    }

    fn card(&mut self, tier: Option<&str>, prices: &Prices<'_>) -> Result<Card, CompileError> {
        use UsageCounter::{CacheWrite, CacheWriteAudio};
        let mut rates = BTreeMap::new();
        let mut ttl = false;
        let mut unsupported = false;
        for (&key, &rate) in prices {
            if let Some(counter) = counter(key) {
                rates.insert(counter, rate);
            } else if key.starts_with("cache_")
                && (key.ends_with("_write_1h_mtok") || key.ends_with("_write_5m_mtok"))
            {
                ttl = true;
            } else if self.policy == UnsupportedPolicy::TokenOnly && non_token_fee(key) {
                self.budget.label(key)?;
                self.report(tier, DiagnosticReason::IgnoredNonTokenFee(key.to_owned()))?;
            } else {
                self.budget.label(key)?;
                self.report(tier, DiagnosticReason::UnsupportedDimension(key.to_owned()))?;
                unsupported = true;
            }
        }
        if ttl {
            self.report(tier, DiagnosticReason::UnpricedCacheWrite)?;
            rates.remove(&CacheWrite);
            rates.remove(&CacheWriteAudio);
        }
        if unsupported {
            return Ok(Card::Masked);
        }
        if rates.is_empty() {
            self.report(tier, DiagnosticReason::NoTokenRates)?;
            return Ok(Card::Masked);
        }
        Ok(Card::Rates(bands(&rates, ttl, self.budget)?))
    }
}

fn bands(
    rates: &BTreeMap<UsageCounter, &Rate>,
    ttl: bool,
    budget: &mut Budget,
) -> Result<Vec<PricingBand>, CompileError> {
    use DimensionTariff::{Included, Unpriced};
    use UsageCounter::{
        CacheRead, CacheWrite, Input, InputAudio, InputOther, Output, OutputAudio, OutputOther,
        Reasoning,
    };
    for rate in rates.values() {
        budget.charge(rate.steps.len(), 1)?;
    }
    let starts: BTreeSet<_> = rates
        .values()
        .flat_map(|rate| rate.steps.iter().map(|step| step.0))
        .collect();
    let band_count = starts
        .len()
        .checked_add(1)
        .ok_or(CompileError::ExpansionLimit)?;
    budget.charge(band_count, Budget::BAND)?;
    let mut bands = Vec::with_capacity(band_count);
    let mut amounts: BTreeMap<_, _> = rates
        .iter()
        .map(|(&counter, rate)| (counter, rate.base))
        .collect();
    let mut positions: Vec<_> = rates
        .values()
        .map(|rate| rate.steps.iter().peekable())
        .collect();
    for ceiling in starts.into_iter().map(Some).chain([None]) {
        let mut tariffs = BTreeMap::from([(Input, Unpriced), (Output, Unpriced)]);
        // An omitted marginal rate leaves the subset with its inclusive parent. An omitted
        // intersection is resolved by Core from its marginals (two detached marginals require
        // evidence of a zero intersection or a separately priced cell).
        tariffs.extend(
            [
                CacheRead,
                CacheWrite,
                InputAudio,
                InputOther,
                OutputAudio,
                OutputOther,
                Reasoning,
            ]
            .map(|counter| (counter, Included)),
        );
        tariffs.extend(
            amounts
                .iter()
                .map(|(&counter, &amount)| (counter, DimensionTariff::Rate(amount))),
        );
        if ttl {
            tariffs.insert(CacheWrite, Unpriced);
        }
        bands.push(PricingBand {
            rule_id: String::new(),
            max_input_tokens: ceiling,
            unit_divisor: NonZeroU64::new(1_000_000).expect("positive divisor"),
            currency: CurrencyCode::USD,
            rounding: None,
            tariffs,
        });
        for (&counter, steps) in rates.keys().zip(&mut positions) {
            if let Some(&(_, rate)) = steps.next_if(|&&(start, _)| Some(start) == ceiling) {
                amounts.insert(counter, rate);
            }
        }
    }
    Ok(bands)
}

fn counter(key: &str) -> Option<UsageCounter> {
    use UsageCounter::{
        CacheRead, CacheReadAudio, CacheWrite, CacheWriteAudio, Input, InputAudio, Output,
        OutputAudio, Reasoning, ReasoningAudio,
    };
    Some(match key {
        "input_mtok" => Input,
        "output_mtok" => Output,
        "cache_read_mtok" => CacheRead,
        "cache_write_mtok" => CacheWrite,
        "input_audio_mtok" => InputAudio,
        "output_audio_mtok" => OutputAudio,
        "cache_audio_read_mtok" => CacheReadAudio,
        "cache_audio_write_mtok" => CacheWriteAudio,
        "output_reasoning_mtok" => Reasoning,
        "output_audio_reasoning_mtok" => ReasoningAudio,
        _ => return None,
    })
}

fn non_token_fee(key: &str) -> bool {
    matches!(
        key,
        "requests_kcount"
            | "web_searches_kcount"
            | "storage_searches_kcount"
            | "audio_hours"
            | "input_audio_hours"
            | "input_mchars"
            | "input_document_kpages"
            | "input_annotated_document_kpages"
            | "input_text_messages_kcount"
    )
}

#[cfg(test)]
#[test]
fn openai_tier_comparison_counts_step_work_before_bands_exist() {
    let rate = Rate {
        base: "1".parse().unwrap(),
        steps: (1..=40).map(|n| (n, "2".parse().unwrap())).collect(),
    };
    let variant = || VariantPrice::Rates {
        rates: BTreeMap::from([("input_mtok", &rate)]),
        overridden: true,
    };
    assert!(matches!(
        variant().merge_openai(variant(), &mut Budget::with_limit(20)),
        Err(CompileError::ExpansionLimit)
    ));
}
