mod http;

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

use arc_swap::ArcSwap;
use owlagent_core::{
    DimensionTariff, NonNegativeDecimal, PricingCatalog, PricingRuleFamily, PricingTier,
    ServiceTier,
};
use owlagent_core::{ProviderOrigin, UsageCounter};
use time::UtcOffset;

use crate::{
    BUNDLED, CompileError, CompileOptions, DataFormat, Diagnostic, PriceKey,
    budget::Budget,
    catalog::{self, Card, Entries, Entry, is_base_label},
    compile::{self, Compiled, valid_date},
    valid_label,
};

use http::{Fetch, Validator};
pub use http::{HttpPriceSource, RefreshError};

/// An immutable catalog and the content revisions of its contributing layers.
#[derive(Debug)]
pub struct PricingSnapshot {
    pub catalog: Arc<PricingCatalog>,
    pub revision: String,
    pub source_revision: Option<String>,
    pub overlay_revision: String,
}

/// Cloneable, read-only access to the most recently published snapshot.
#[derive(Clone)]
pub struct PriceHandle(Arc<ArcSwap<PricingSnapshot>>);

impl PriceHandle {
    /// Read one coherent snapshot without locks or IO.
    #[must_use]
    pub fn snapshot(&self) -> Arc<PricingSnapshot> {
        self.0.load_full()
    }
}

/// Host-authored replacement cards keyed by exact served provider/model.
#[derive(Clone, Debug, Default)]
pub struct PriceOverlay(BTreeMap<PriceKey, Vec<PricingRuleFamily>>);

impl PriceOverlay {
    /// Replace the whole key, across all routes, windows and tiers. An empty replacement masks
    /// the key entirely; an omitted tier does not inherit lower-priority rates.
    ///
    /// # Errors
    /// Rejects invalid matchers, time windows, and ambiguous tiers or bands.
    pub fn set(
        &mut self,
        key: PriceKey,
        mut rules: Vec<PricingRuleFamily>,
    ) -> Result<(), CompileError> {
        if !key.valid() {
            return Err(CompileError::Malformed("invalid overlay key"));
        }
        for rule in &mut rules {
            normalize_rule(&key, rule)?;
        }
        rules.sort_by(|a, b| {
            a.effective_from.cmp(&b.effective_from).then_with(|| {
                a.matcher
                    .route
                    .as_ref()
                    .map(route_order)
                    .cmp(&b.matcher.route.as_ref().map(route_order))
            })
        });
        for (index, earlier) in rules.iter().enumerate() {
            for later in rules[index + 1..].iter().take_while(|later| {
                earlier
                    .effective_until
                    .is_none_or(|end| later.effective_from < end)
            }) {
                let (a, b) = (&earlier.matcher.route, &later.matcher.route);
                if a.is_none() || b.is_none() || a == b {
                    return Err(CompileError::Malformed(
                        "overlapping overlay windows on the same route",
                    ));
                }
            }
        }
        self.0.insert(key, rules);
        Ok(())
    }

    /// Remove the override so the lower-priority layers can supply this key again.
    pub fn clear(&mut self, key: &PriceKey) {
        self.0.remove(key);
    }
}

fn route_order(route: &ProviderOrigin) -> [Option<&str>; 6] {
    [
        Some(&route.adapter),
        Some(&route.api_family),
        Some(&route.endpoint_or_deployment),
        route.account.as_deref(),
        route.model.as_deref(),
        route.session.as_deref(),
    ]
}

fn normalize_rule(key: &PriceKey, rule: &mut PricingRuleFamily) -> Result<(), CompileError> {
    if rule.matcher.provider.as_ref() != Some(&key.provider)
        || rule.matcher.model.as_ref() != Some(&key.model)
        || rule
            .matcher
            .route
            .as_ref()
            .is_some_and(|route| !route.is_compatible_with(route))
    {
        return Err(CompileError::Malformed(
            "overlay rule must match its exact key and a valid route",
        ));
    }
    let utc = |instant: time::OffsetDateTime| {
        instant
            .checked_to_offset(UtcOffset::UTC)
            .ok_or(CompileError::Malformed("invalid overlay interval"))
    };
    rule.effective_from = utc(rule.effective_from)?;
    rule.effective_until = rule.effective_until.map(utc).transpose()?;
    if !valid_date(rule.effective_from)
        || rule
            .effective_until
            .is_some_and(|end| !valid_date(end) || end <= rule.effective_from)
    {
        return Err(CompileError::Malformed("invalid overlay interval"));
    }
    let mut seen: BTreeMap<_, PricingTier> = BTreeMap::new();
    let mut spellings = BTreeSet::new();
    for mut tier in std::mem::take(&mut rule.tiers) {
        let served = tier.service_tier.as_ref().map(ServiceTier::as_str);
        if served.is_some_and(|label| !valid_label(label)) {
            return Err(CompileError::Malformed("invalid overlay tier"));
        }
        if !spellings.insert(served.map(str::to_owned)) {
            return Err(CompileError::Malformed("ambiguous overlay tier"));
        }
        let canonical = match (key.provider.as_str(), served) {
            ("openai", Some("fast")) => Some("priority"),
            _ => served,
        }
        .map(str::to_owned);
        tier.service_tier = canonical.as_ref().map(ServiceTier::new);
        tier.bands
            .sort_by_key(|band| (band.max_input_tokens.is_none(), band.max_input_tokens));
        if tier
            .bands
            .windows(2)
            .any(|pair| pair[0].max_input_tokens == pair[1].max_input_tokens)
        {
            return Err(CompileError::Malformed("ambiguous overlay band ceiling"));
        }
        for band in &mut tier.bands {
            if !valid_label(&band.rule_id) {
                return Err(CompileError::Malformed("invalid overlay rule ID"));
            }
            for tariff in band.tariffs.values_mut() {
                if let DimensionTariff::Rate(amount) = tariff {
                    *amount = NonNegativeDecimal::new(amount.as_decimal().normalize())
                        .expect("normalizing preserves nonnegative rates");
                }
            }
        }
        match seen.entry(canonical) {
            std::collections::btree_map::Entry::Vacant(slot) => {
                slot.insert(tier);
            }
            std::collections::btree_map::Entry::Occupied(slot) if slot.get() == &tier => (),
            std::collections::btree_map::Entry::Occupied(_) => {
                return Err(CompileError::ConflictingOpenAiTiers);
            }
        }
    }
    rule.tiers = seen.into_values().collect();
    Ok(())
}

/// Single-writer pricing state. The Host decides when to refresh and when to use the new catalog.
pub struct PriceUpdater {
    options: CompileOptions,
    bundled: Compiled,
    live: Option<Compiled>,
    overlay: PriceOverlay,
    validator: Option<Validator>,
    handle: PriceHandle,
}

impl PriceUpdater {
    /// Start from the offline snapshot, with no tasks or network requests.
    ///
    /// # Errors
    /// Rejects invalid or ambiguous served bindings, or bindings that exceed the catalog budget.
    pub fn new(options: CompileOptions) -> Result<Self, CompileError> {
        let mut budget = Budget::default();
        let bundled = compile::source(BUNDLED, DataFormat::V2, &options, &mut budget)?;
        let overlay = PriceOverlay::default();
        let snapshot = snapshot(&bundled.entries, None, &overlay, None, &mut budget)?;
        Ok(Self {
            options,
            bundled,
            live: None,
            overlay,
            validator: None,
            handle: PriceHandle(Arc::new(ArcSwap::from_pointee(snapshot))),
        })
    }

    #[must_use]
    pub fn handle(&self) -> PriceHandle {
        self.handle.clone()
    }

    #[must_use]
    pub fn snapshot(&self) -> Arc<PricingSnapshot> {
        self.handle.snapshot()
    }

    /// Diagnostics for the last accepted source, or the bundled feed before the first update.
    #[must_use]
    pub fn source_diagnostics(&self) -> &[Diagnostic] {
        &self.live.as_ref().unwrap_or(&self.bundled).diagnostics
    }

    /// Replace the Host overlay and publish the resulting snapshot without IO.
    pub fn set_overlay(&mut self, overlay: PriceOverlay) -> Arc<PricingSnapshot> {
        let current = self.snapshot();
        let next = self.snapshot_with_overlay(&overlay, &current);
        self.overlay = overlay;
        self.publish(current, next)
    }

    /// Install supplied source bytes without HTTP. A successful manual install clears the HTTP
    /// validator because the representation no longer corresponds to that response.
    ///
    /// # Errors
    /// Invalid input leaves both the previous snapshot and validator untouched.
    pub fn apply_source(
        &mut self,
        bytes: &[u8],
        format: DataFormat,
    ) -> Result<Arc<PricingSnapshot>, CompileError> {
        self.install(bytes, format, None)
    }

    /// Request an update using the last successful validator for this URL and format.
    /// Dropping a pending future leaves the previous snapshot and validator in place.
    ///
    /// # Errors
    /// Transport failures, unsupported responses and invalid input preserve the prior state.
    pub async fn refresh(
        &mut self,
        source: &HttpPriceSource,
    ) -> Result<Arc<PricingSnapshot>, RefreshError> {
        match source.fetch(self.validator.as_ref()).await? {
            Fetch::Unchanged => Ok(self.snapshot()),
            Fetch::Body { bytes, validator } => {
                Ok(self.install(&bytes, source.format(), validator)?)
            }
        }
    }

    fn install(
        &mut self,
        bytes: &[u8],
        format: DataFormat,
        validator: Option<Validator>,
    ) -> Result<Arc<PricingSnapshot>, CompileError> {
        let mut budget = Budget::default();
        let live = compile::source(bytes, format, &self.options, &mut budget)?;
        let current = self.snapshot();
        let next = snapshot(
            &self.bundled.entries,
            Some(&live.entries),
            &self.overlay,
            Some(&current),
            &mut budget,
        )?;
        self.live = Some(live);
        self.validator = validator;
        Ok(self.publish(current, next))
    }

    fn snapshot_with_overlay(
        &self,
        overlay: &PriceOverlay,
        current: &PricingSnapshot,
    ) -> PricingSnapshot {
        snapshot(
            &self.bundled.entries,
            self.live.as_ref().map(|source| &source.entries),
            overlay,
            Some(current),
            &mut Budget::default(),
        )
        .expect("accepted imports fit the catalog budget with or without Host overrides")
    }

    fn publish(
        &self,
        current: Arc<PricingSnapshot>,
        next: PricingSnapshot,
    ) -> Arc<PricingSnapshot> {
        if current.revision == next.revision
            && current.source_revision == next.source_revision
            && current.overlay_revision == next.overlay_revision
        {
            return current;
        }
        let snapshot = Arc::new(next);
        self.handle.0.store(Arc::clone(&snapshot));
        snapshot
    }
}

fn snapshot(
    bundled: &Entries,
    live: Option<&Entries>,
    overlay: &PriceOverlay,
    previous: Option<&PricingSnapshot>,
    budget: &mut Budget,
) -> Result<PricingSnapshot, CompileError> {
    for (key, entry) in &bundled.0 {
        entry.charge_identity(key, budget)?;
    }
    let mut merged = Entries(bundled.0.clone());
    if let Some(live) = live {
        for (key, entry) in &live.0 {
            entry.charge_identity(key, budget)?;
            let updated =
                if let Some(prior) = bundled.0.get(key).filter(|prior| {
                    prior.canonical == entry.canonical && prior.route == entry.route
                }) {
                    merge_entry(prior, entry, budget)?
                } else {
                    entry.clone()
                };
            merged.0.insert(key.clone(), updated);
        }
        for (key, prior) in &bundled.0 {
            // Preserve a missing alias's identity, but use the current canonical rates and masks
            // if that same upstream model still exists. Never graft rates across reassigned IDs.
            if !live.0.contains_key(key)
                && let Some(entry) = live.0.get(&prior.canonical)
                && prior.canonical == entry.canonical
                && prior.route == entry.route
            {
                budget.key(key)?;
                merged
                    .0
                    .insert(key.clone(), merge_entry(prior, entry, budget)?);
            }
        }
    }
    let mut rules = merged.rules(budget, |key| !overlay.0.contains_key(key))?;
    rules.extend(overlay.0.values().flatten().cloned());
    let catalog = catalog::catalog(rules);
    let revision = catalog.revision().to_owned();
    let catalog = if let Some(current) = previous.filter(|current| current.revision == revision) {
        Arc::clone(&current.catalog)
    } else {
        Arc::new(catalog)
    };
    Ok(PricingSnapshot {
        catalog,
        revision,
        source_revision: live.map(Entries::revision),
        overlay_revision: catalog::revision(&overlay.0.iter().collect::<Vec<_>>()),
    })
}

fn merge_entry(bundled: &Entry, live: &Entry, budget: &mut Budget) -> Result<Entry, CompileError> {
    budget.charge(bundled.windows.len(), 1)?;
    budget.charge(live.windows.len(), 1)?;
    let starts: BTreeSet<_> = bundled
        .windows
        .iter()
        .chain(&*live.windows)
        .map(|window| window.from)
        .collect();
    let mut windows = Vec::new();
    let (mut prior, mut current) = (0, 0);
    for from in starts {
        while bundled
            .windows
            .get(prior + 1)
            .is_some_and(|next| next.from <= from)
        {
            prior += 1;
        }
        while live
            .windows
            .get(current + 1)
            .is_some_and(|next| next.from <= from)
        {
            current += 1;
        }
        live.windows[current].charge_clone(budget)?;
        let mut window = live.windows[current].clone();
        window.from = from;
        if !window.blocked {
            let masks_cache_write = window
                .cards
                .get(&None)
                .and_then(Card::bands)
                .and_then(|bands| bands.first())
                .is_some_and(|band| {
                    band.tariffs.get(&UsageCounter::CacheWrite) == Some(&DimensionTariff::Unpriced)
                });
            for (tier, card) in &bundled.windows[prior].cards {
                if window.cards.contains_key(tier)
                    || (tier.as_deref().is_some_and(is_base_label)
                        && !matches!(card, Card::Rates(_)))
                {
                    continue;
                }
                // A bundled standard alias or mask says nothing about the new base. Keep
                // independent rates, and let an explicit live alias/mask take precedence.
                card.charge_clone(tier.as_deref(), budget)?;
                let mut inherited = card.clone();
                if masks_cache_write && let Card::Rates(bands) = &mut inherited {
                    for band in bands {
                        band.tariffs.remove(&UsageCounter::CacheWriteAudio);
                        band.tariffs
                            .insert(UsageCounter::CacheWrite, DimensionTariff::Unpriced);
                    }
                }
                window.cards.insert(tier.clone(), inherited);
            }
        }
        window.append(&mut windows);
    }
    Ok(Entry {
        canonical: live.canonical.clone(),
        route: live.route.clone(),
        windows: windows.into(),
    })
}

#[cfg(test)]
mod tests;
