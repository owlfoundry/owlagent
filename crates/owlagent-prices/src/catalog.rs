use std::{collections::BTreeMap, sync::Arc};

use owlagent_core::{
    PricingBand, PricingCatalog, PricingMatcher, PricingRuleFamily, PricingTier, ProviderOrigin,
    ServiceTier,
};
use serde::Serialize;
use sha2::{Digest, Sha256};
use time::OffsetDateTime;

use crate::{CompileError, PriceKey, budget::Budget};

// RFC 3339's earliest year; all entries cover the rest of the UTC timeline.
pub(crate) const BEGINNING: OffsetDateTime =
    match time::Date::from_calendar_date(0, time::Month::January, 1) {
        Ok(date) => date.midnight().assume_utc(),
        Err(_) => panic!("invalid start of the pricing timeline"),
    };

pub(crate) type TierCards = BTreeMap<Option<String>, Card>;

/// Labels Core can resolve against the base card if there is no separate tier card.
pub(crate) fn is_base_label(label: &str) -> bool {
    matches!(label, "default" | "standard" | "on_demand")
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub(crate) enum Card {
    Rates(Vec<PricingBand>),
    // An explicit alias to the current base, not a copy of the source's base rates.
    BaseAlias,
    Masked,
}

impl Card {
    pub fn bands(&self) -> Option<&[PricingBand]> {
        match self {
            Self::Rates(bands) => Some(bands),
            Self::BaseAlias | Self::Masked => None,
        }
    }

    pub fn charge_clone(
        &self,
        label: Option<&str>,
        budget: &mut Budget,
    ) -> Result<(), CompileError> {
        budget.charge(1, label.map_or(1, Budget::text_units))?;
        budget.charge(self.bands().map_or(0, <[PricingBand]>::len), Budget::BAND)
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub(crate) struct Window {
    pub from: OffsetDateTime,
    // An unsupported base card masks the whole window, including absent bundled tiers.
    pub blocked: bool,
    // A masked card blocks fallback; only a missing tier can inherit a bundled rate.
    #[serde(serialize_with = "serialize_cards")]
    pub cards: TierCards,
}

fn serialize_cards<S: serde::Serializer>(
    cards: &TierCards,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    serializer.collect_seq(cards)
}

impl Window {
    pub fn charge_clone(&self, budget: &mut Budget) -> Result<(), CompileError> {
        budget.charge(1, 1)?;
        for (label, card) in &self.cards {
            card.charge_clone(label.as_deref(), budget)?;
        }
        Ok(())
    }

    pub fn append(self, windows: &mut Vec<Self>) {
        if windows
            .last()
            .is_none_or(|previous| previous.blocked != self.blocked || previous.cards != self.cards)
        {
            windows.push(self);
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct Entry {
    pub canonical: PriceKey,
    pub route: Option<ProviderOrigin>,
    pub windows: Arc<[Window]>,
}

#[cfg(feature = "refresh")]
impl Entry {
    pub fn charge_identity(
        &self,
        served: &PriceKey,
        budget: &mut Budget,
    ) -> Result<(), CompileError> {
        budget.key(served)?;
        budget.key(&self.canonical)?;
        if let Some(route) = &self.route {
            for label in Budget::route_labels(route) {
                budget.label(label)?;
            }
        }
        Ok(())
    }
}

#[derive(Debug, Default)]
pub(crate) struct Entries(pub BTreeMap<PriceKey, Entry>);

impl Entries {
    pub fn rules(
        &self,
        budget: &mut Budget,
        include: impl Fn(&PriceKey) -> bool,
    ) -> Result<Vec<PricingRuleFamily>, CompileError> {
        // Admit the full imported output before deep-copying any bands. Charge even for
        // Host-overridden keys so removing an overlay can never invalidate an accepted source.
        for (key, entry) in &self.0 {
            let identity_units = Budget::text_units(&key.provider) + Budget::text_units(&key.model);
            let route_units = entry
                .route
                .as_ref()
                .into_iter()
                .flat_map(Budget::route_labels)
                .map(Budget::text_units)
                .sum::<usize>();
            for window in &*entry.windows {
                budget.charge(1, identity_units + route_units)?;
                window.charge_clone(budget)?;
                for (label, card) in &window.cards {
                    if let Some(bands) = card.bands() {
                        let rule_id_units =
                            2 + identity_units + label.as_deref().map_or(0, Budget::text_units);
                        budget.charge(bands.len(), rule_id_units)?;
                    }
                }
            }
        }

        let mut rules = Vec::new();
        for (key, entry) in &self.0 {
            if !include(key) {
                continue;
            }
            for (index, window) in entry.windows.iter().enumerate() {
                let tiers = window
                    .cards
                    .iter()
                    .filter_map(|(name, card)| {
                        if key.provider == "openai" && name.as_deref() == Some("fast") {
                            return None;
                        }
                        // Core falls back for standard labels. An explicit zero-band tier prevents
                        // an unsupported named standard variant from silently pricing at baseline.
                        let bands = match card {
                            Card::Rates(bands) => bands.clone(),
                            Card::Masked if name.as_deref().is_some_and(is_base_label) => {
                                Vec::new()
                            }
                            Card::Masked | Card::BaseAlias => return None,
                        };
                        let bands = bands
                            .into_iter()
                            .map(|mut band| {
                                band.rule_id = format!(
                                    "genai:{:?}:{:?}:{}:{name:?}:{:?}",
                                    key.provider,
                                    key.model,
                                    window.from.date(),
                                    band.max_input_tokens
                                );
                                band
                            })
                            .collect();
                        Some(PricingTier {
                            service_tier: name.as_ref().map(ServiceTier::new),
                            bands,
                        })
                    })
                    .collect::<Vec<_>>();
                if tiers.iter().any(|tier| !tier.bands.is_empty()) {
                    rules.push(PricingRuleFamily {
                        matcher: PricingMatcher {
                            provider: Some(key.provider.clone()),
                            model: Some(key.model.clone()),
                            route: entry.route.clone(),
                        },
                        effective_from: window.from,
                        effective_until: entry.windows.get(index + 1).map(|next| next.from),
                        tiers,
                    });
                }
            }
        }
        Ok(rules)
    }

    #[cfg(feature = "refresh")]
    pub fn revision(&self) -> String {
        revision(
            &self
                .0
                .iter()
                .map(|(key, entry)| (key, &entry.canonical, &entry.route, &*entry.windows))
                .collect::<Vec<_>>(),
        )
    }
}

pub(crate) fn catalog(rules: Vec<PricingRuleFamily>) -> PricingCatalog {
    PricingCatalog::new(revision(&rules), rules)
}

pub(crate) fn revision(content: &impl Serialize) -> String {
    struct HashWriter(Sha256);
    impl std::io::Write for HashWriter {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.update(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    let mut digest = std::io::BufWriter::new(HashWriter(Sha256::new()));
    serde_json::to_writer(&mut digest, content).expect("normalized pricing DTOs serialize");
    hex::encode(
        digest
            .into_inner()
            .unwrap_or_else(|_| unreachable!("hash writer is infallible"))
            .0
            .finalize(),
    )
}
