use std::collections::{BTreeMap, BTreeSet};

use owlagent_core::{
    DimensionTariff, NonNegativeDecimal, PricingRuleFamily, PricingTier, ProviderOrigin,
    ServiceTier,
};
use time::UtcOffset;

use crate::{PriceError, PriceKey, valid_label};

/// Host-authored replacement cards keyed by exact served provider/model.
#[derive(Clone, Debug, Default)]
pub struct PriceOverlay(BTreeMap<String, BTreeMap<String, Vec<PricingRuleFamily>>>);

impl PriceOverlay {
    /// Replace the whole key, across all routes, windows and tiers. An empty replacement masks
    /// the key entirely; an omitted tier does not inherit lower-priority rates.
    ///
    /// # Errors
    /// Rejects invalid matchers, time windows, ambiguous tiers or bands, and per-retention
    /// cache-write tariffs.
    pub fn set(
        &mut self,
        key: PriceKey,
        mut rules: Vec<PricingRuleFamily>,
    ) -> Result<(), PriceError> {
        if !key.valid() {
            return Err(PriceError::InvalidOverlay("invalid overlay key"));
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
                    return Err(PriceError::InvalidOverlay(
                        "overlapping overlay windows on the same route",
                    ));
                }
            }
        }
        // Verify the normalized rules can be serialized for revision identity.
        serde_json::to_vec(&rules)
            .map_err(|_| PriceError::InvalidOverlay("unrepresentable rule"))?;
        self.0
            .entry(key.provider)
            .or_default()
            .insert(key.model, rules);
        Ok(())
    }

    /// Remove the override so the lower-priority layers can supply this key again.
    pub fn clear(&mut self, key: &PriceKey) {
        if let Some(models) = self.0.get_mut(&key.provider) {
            models.remove(&key.model);
            if models.is_empty() {
                self.0.remove(&key.provider);
            }
        }
    }

    pub(crate) fn rules(&self, provider: &str, model: &str) -> Option<&[PricingRuleFamily]> {
        self.0.get(provider)?.get(model).map(Vec::as_slice)
    }

    pub(crate) fn revision(&self) -> String {
        // Rule timestamps and decimal rates were normalized and validated at insertion.
        super::digest(&serde_json::to_vec(&self.0).expect("validated pricing overlay"))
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

fn normalize_rule(key: &PriceKey, rule: &mut PricingRuleFamily) -> Result<(), PriceError> {
    if rule.matcher.provider.as_ref() != Some(&key.provider)
        || rule.matcher.model.as_ref() != Some(&key.model)
        || rule
            .matcher
            .route
            .as_ref()
            .is_some_and(|route| !route.is_compatible_with(route))
    {
        return Err(PriceError::InvalidOverlay(
            "overlay rule must match its exact key and a valid route",
        ));
    }
    let utc = |instant: time::OffsetDateTime| {
        instant
            .checked_to_offset(UtcOffset::UTC)
            .ok_or(PriceError::InvalidOverlay("invalid overlay interval"))
    };
    rule.effective_from = utc(rule.effective_from)?;
    rule.effective_until = rule.effective_until.map(utc).transpose()?;
    if rule
        .effective_until
        .is_some_and(|end| end <= rule.effective_from)
    {
        return Err(PriceError::InvalidOverlay("invalid overlay interval"));
    }
    let mut seen: BTreeMap<_, PricingTier> = BTreeMap::new();
    let mut spellings = BTreeSet::new();
    for mut tier in std::mem::take(&mut rule.tiers) {
        let served = tier.service_tier.as_ref().map(ServiceTier::as_str);
        if served.is_some_and(|label| !valid_label(label)) {
            return Err(PriceError::InvalidOverlay("invalid overlay tier"));
        }
        if !spellings.insert(served.map(str::to_owned)) {
            return Err(PriceError::InvalidOverlay("ambiguous overlay tier"));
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
            return Err(PriceError::InvalidOverlay("ambiguous overlay band ceiling"));
        }
        for band in &mut tier.bands {
            if !valid_label(&band.rule_id) {
                return Err(PriceError::InvalidOverlay("invalid overlay rule ID"));
            }
            if band.has_cache_write_retention_tariffs() {
                return Err(PriceError::InvalidOverlay(
                    "cache-write retention tariffs are unsupported",
                ));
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
                return Err(PriceError::InvalidOverlay(
                    "OpenAI fast and priority rules differ",
                ));
            }
        }
    }
    rule.tiers = seen.into_values().collect();
    Ok(())
}
