use std::{collections::BTreeMap, fmt, num::NonZeroU64, str::FromStr};

use iso_currency::Currency;
use rust_decimal::Decimal;
use serde::{Deserialize, Deserializer, Serialize, Serializer, de};
use time::OffsetDateTime;

use crate::{
    ProviderOrigin, Usage, UsageCounter,
    usage::{DIRECTIONS, Direction},
};

/// A nonnegative decimal with string-only, exact serde.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct NonNegativeDecimal(Decimal);

#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
#[error("expected a nonnegative, exactly representable decimal")]
pub struct DecimalValueError;

impl NonNegativeDecimal {
    /// # Errors
    /// Rejects negative values, including a signed negative zero.
    pub fn new(value: Decimal) -> Result<Self, DecimalValueError> {
        if value.is_sign_negative() {
            return Err(DecimalValueError);
        }
        Ok(Self(value))
    }

    #[must_use]
    pub fn as_decimal(self) -> Decimal {
        self.0
    }
}

impl FromStr for NonNegativeDecimal {
    type Err = DecimalValueError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let digits =
            |value: &str| !value.is_empty() && value.bytes().all(|byte| byte.is_ascii_digit());
        let valid = value.split_once('.').map_or_else(
            || digits(value),
            |(whole, fraction)| digits(whole) && digits(fraction),
        );
        if !valid {
            return Err(DecimalValueError);
        }
        Self::new(Decimal::from_str_exact(value).map_err(|_| DecimalValueError)?)
    }
}

impl fmt::Display for NonNegativeDecimal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl Serialize for NonNegativeDecimal {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

impl<'de> Deserialize<'de> for NonNegativeDecimal {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        String::deserialize(deserializer)?
            .parse()
            .map_err(de::Error::custom)
    }
}

/// An uppercase ISO 4217 code validated against the currency registry.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct CurrencyCode(Currency);

#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
#[error("expected an uppercase ISO 4217 currency code")]
pub struct CurrencyCodeError;

impl CurrencyCode {
    pub const USD: Self = Self(Currency::USD);

    #[must_use]
    pub fn as_str(self) -> &'static str {
        self.0.code()
    }
}

impl Default for CurrencyCode {
    fn default() -> Self {
        Self::USD
    }
}

impl FromStr for CurrencyCode {
    type Err = CurrencyCodeError;
    fn from_str(code: &str) -> Result<Self, Self::Err> {
        Currency::from_code(code)
            .filter(|currency| currency.code() == code)
            .map(Self)
            .ok_or(CurrencyCodeError)
    }
}

impl Serialize for CurrencyCode {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self.as_str())
    }
}

impl<'de> Deserialize<'de> for CurrencyCode {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        String::deserialize(deserializer)?
            .parse()
            .map_err(de::Error::custom)
    }
}

/// Served tier label before adapter-specific exact matching.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ServiceTier(String);

impl ServiceTier {
    pub fn new(value: impl Into<String>) -> Self {
        Self(value.into())
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// Bounded, content-free observations used to select provider pricing variants.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "BTreeMap<String, String>")]
pub struct PriceContext(BTreeMap<String, String>);

#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
#[error("invalid or oversized pricing context")]
pub struct PriceContextError;

impl TryFrom<BTreeMap<String, String>> for PriceContext {
    type Error = PriceContextError;

    fn try_from(entries: BTreeMap<String, String>) -> Result<Self, Self::Error> {
        if entries.len() > Self::MAX_ENTRIES
            || !entries.iter().all(|(key, value)| Self::valid(key, value))
        {
            return Err(PriceContextError);
        }
        Ok(Self(entries))
    }
}

impl PriceContext {
    pub const MAX_ENTRIES: usize = 8;
    pub const SERVICE_TIER: &str = "service_tier";
    pub const SPEED: &str = "speed";
    pub const PROCESSING: &str = "processing";

    fn valid(key: &str, value: &str) -> bool {
        !key.is_empty()
            && key.len() <= 32
            && key
                .bytes()
                .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_')
            && !value.trim().is_empty()
            && value.len() <= 64
            && !value.chars().any(char::is_control)
    }

    /// # Errors
    /// Rejects an invalid label or an entry beyond the context limit.
    pub fn insert(&mut self, key: &str, value: &str) -> Result<(), PriceContextError> {
        if !Self::valid(key, value)
            || (self.0.len() == Self::MAX_ENTRIES && !self.0.contains_key(key))
        {
            return Err(PriceContextError);
        }
        self.0.insert(key.to_owned(), value.to_owned());
        Ok(())
    }

    /// # Errors
    /// Rejects an invalid or oversized entry.
    pub fn with_entry(mut self, key: &str, value: &str) -> Result<Self, PriceContextError> {
        self.insert(key, value)?;
        Ok(self)
    }

    /// # Errors
    /// Rejects an invalid served tier label.
    pub fn from_service_tier(tier: ServiceTier) -> Result<Self, PriceContextError> {
        Self::try_from(BTreeMap::from([(Self::SERVICE_TIER.to_owned(), tier.0)]))
    }

    /// # Errors
    /// Rejects an invalid or oversized speed entry.
    pub fn with_speed(self, value: &str) -> Result<Self, PriceContextError> {
        self.with_entry(Self::SPEED, value)
    }

    /// # Errors
    /// Rejects an invalid or oversized processing entry.
    pub fn with_processing(self, value: &str) -> Result<Self, PriceContextError> {
        self.with_entry(Self::PROCESSING, value)
    }

    #[must_use]
    pub fn get(&self, key: &str) -> Option<&str> {
        self.0.get(key).map(String::as_str)
    }

    #[must_use]
    pub fn service_tier(&self) -> Option<&str> {
        self.get(Self::SERVICE_TIER)
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn iter(&self) -> impl Iterator<Item = (&str, &str)> {
        self.0
            .iter()
            .map(|(key, value)| (key.as_str(), value.as_str()))
    }

    /// Incorporates newer observations while preserving previously observed fields they omit.
    pub fn merge_observed(&mut self, mut latest: Self) {
        latest.merge_host_defaults(self);
        *self = latest;
    }

    /// The observed context wins on duplicate keys and takes priority at capacity.
    pub fn merge_host_defaults(&mut self, defaults: &Self) {
        for (key, value) in defaults.iter() {
            if self.get(key).is_none() && self.0.len() < Self::MAX_ENTRIES {
                self.0.insert(key.to_owned(), value.to_owned());
            }
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum DimensionTariff {
    Rate(NonNegativeDecimal),
    /// Already accounted for by the inclusive parent (or not charged for a base dimension).
    Included,
    Unpriced,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RoundingStage {
    PerItem,
    Total,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RoundingMode {
    Down,
    Up,
    HalfUp,
    HalfEven,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RoundingPolicy {
    pub stage: RoundingStage,
    #[serde(deserialize_with = "deserialize_digits")]
    digits: u32,
    pub mode: RoundingMode,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
#[error("rounding precision exceeds 28 decimal places")]
pub struct RoundingPrecisionError;

impl RoundingPolicy {
    /// # Errors
    /// Rejects a scale beyond the exact decimal representation.
    pub fn new(
        stage: RoundingStage,
        digits: u32,
        mode: RoundingMode,
    ) -> Result<Self, RoundingPrecisionError> {
        Ok(Self {
            stage,
            digits: valid_digits(digits)?,
            mode,
        })
    }

    #[must_use]
    pub fn digits(self) -> u32 {
        self.digits
    }
}

fn valid_digits(digits: u32) -> Result<u32, RoundingPrecisionError> {
    (digits <= Decimal::MAX_SCALE)
        .then_some(digits)
        .ok_or(RoundingPrecisionError)
}

fn deserialize_digits<'de, D: Deserializer<'de>>(deserializer: D) -> Result<u32, D::Error> {
    valid_digits(u32::deserialize(deserializer)?).map_err(de::Error::custom)
}

/// Exact served-route matchers. An absent matcher is unrestricted, not a specificity fallback.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PricingMatcher {
    pub provider: Option<String>,
    pub model: Option<String>,
    pub route: Option<ProviderOrigin>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PricingRuleFamily {
    pub matcher: PricingMatcher,
    #[serde(with = "time::serde::rfc3339")]
    pub effective_from: OffsetDateTime,
    #[serde(default, with = "time::serde::rfc3339::option")]
    pub effective_until: Option<OffsetDateTime>,
    pub tiers: Vec<PricingTier>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PricingTier {
    pub service_tier: Option<ServiceTier>,
    pub bands: Vec<PricingBand>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PricingBand {
    pub rule_id: String,
    /// Inclusive input ceiling. `None` is an explicit unbounded band.
    #[serde(deserialize_with = "deserialize_ceiling")]
    pub max_input_tokens: Option<u64>,
    pub unit_divisor: NonZeroU64,
    #[serde(default)]
    pub currency: CurrencyCode,
    pub rounding: Option<RoundingPolicy>,
    /// Absent base and subset tariffs are unpriced. An intersection tariff specifies the
    /// treatment of that exact cell once, independent of its two marginal tariffs.
    /// Cache-write retention buckets are usage evidence, not supported exact tariff keys.
    pub tariffs: BTreeMap<UsageCounter, DimensionTariff>,
}

fn deserialize_ceiling<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<u64>, D::Error> {
    Option::deserialize(deserializer)
}

/// Immutable revision and exact Host rules.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HostTariffCatalog {
    revision: String,
    rules: Vec<PricingRuleFamily>,
}

impl HostTariffCatalog {
    #[must_use]
    pub fn new(revision: String, rules: Vec<PricingRuleFamily>) -> Self {
        Self { revision, rules }
    }
    #[must_use]
    pub fn revision(&self) -> &str {
        &self.revision
    }
    #[must_use]
    pub fn rules(&self) -> &[PricingRuleFamily] {
        &self.rules
    }
}

/// Content-free pricing input. Rule times are compared as UTC instants at request start.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ModelCostInput {
    pub selected_model_id: Option<String>,
    pub provider: String,
    pub model: String,
    pub origin: ProviderOrigin,
    #[serde(with = "time::serde::rfc3339")]
    pub request_start: OffsetDateTime,
    #[serde(with = "time::serde::rfc3339")]
    pub response_at: OffsetDateTime,
    pub usage: Usage,
    #[serde(default, skip_serializing_if = "PriceContext::is_empty")]
    pub price_context: PriceContext,
}

impl ModelCostInput {
    #[must_use]
    pub fn service_tier(&self) -> Option<&str> {
        self.price_context.service_tier()
    }
}

/// One immutable, synchronously evaluable pricing snapshot.
pub trait CostCatalog: Send + Sync + fmt::Debug {
    fn revision(&self) -> &str;
    fn evaluate(&self, input: &ModelCostInput) -> ModelCostQuote;
}

/// Supplies the current immutable catalog for Run admission without performing I/O.
pub trait CostCatalogSource: Send + Sync + fmt::Debug {
    fn current_catalog(&self) -> std::sync::Arc<dyn CostCatalog>;
}

impl CostCatalog for HostTariffCatalog {
    fn revision(&self) -> &str {
        self.revision()
    }

    fn evaluate(&self, input: &ModelCostInput) -> ModelCostQuote {
        evaluate_cost(self, input)
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum PricingProvenance {
    Catalog { revision: String },
    Policy { id: String },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PricingDecline {
    NoRuleFamily,
    AmbiguousRuleFamily,
    UnknownTier,
    NoBand,
    AmbiguousBand,
    UnknownCount,
    ConflictingUsage,
    MissingIntersection,
    AmbiguousOverlap,
    UnpricedUsage,
    UnrepresentableAmount,
}

/// Exact Host valuations and imported estimates both carry money, with distinct provenance.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum ModelCostQuote {
    Applied {
        amount: NonNegativeDecimal,
        currency: CurrencyCode,
        provenance: PricingProvenance,
        matched_rule_id: String,
    },
    Estimated {
        amount: NonNegativeDecimal,
        currency: CurrencyCode,
        matched_provider: String,
        matched_model: String,
        provenance: PricingProvenance,
        warnings: Vec<String>,
    },
    Declined {
        reason: PricingDecline,
        provenance: PricingProvenance,
        matched_rule_id: Option<String>,
    },
    Failed {
        failure: crate::SafeFailure,
        provenance: PricingProvenance,
        matched_rule_id: Option<String>,
    },
    Disabled,
    NotReached,
}

/// Selects one tariff and partitions normalized usage once, without changing accounting evidence.
#[must_use]
pub fn evaluate_cost(catalog: &HostTariffCatalog, input: &ModelCostInput) -> ModelCostQuote {
    evaluate_cost_rules(catalog.rules(), catalog.revision(), input)
}

/// Evaluate borrowed exact Host rules under the revision of their containing catalog.
#[must_use]
pub fn evaluate_cost_rules(
    rules: &[PricingRuleFamily],
    revision: &str,
    input: &ModelCostInput,
) -> ModelCostQuote {
    let provenance = PricingProvenance::Catalog {
        revision: revision.to_owned(),
    };
    let band = match select_band(rules, input) {
        Ok(band) => band,
        Err(reason) => {
            return ModelCostQuote::Declined {
                reason,
                provenance,
                matched_rule_id: None,
            };
        }
    };
    match price(band, &input.usage) {
        Ok(amount) => ModelCostQuote::Applied {
            amount,
            currency: band.currency,
            provenance,
            matched_rule_id: band.rule_id.clone(),
        },
        Err(reason) => ModelCostQuote::Declined {
            reason,
            provenance,
            matched_rule_id: Some(band.rule_id.clone()),
        },
    }
}

fn select_band<'a>(
    rules: &'a [PricingRuleFamily],
    input: &ModelCostInput,
) -> Result<&'a PricingBand, PricingDecline> {
    use PricingDecline as Decline;
    let mut rules = rules.iter().filter(|family| {
        let matcher = &family.matcher;
        family.effective_from <= input.request_start
            && family
                .effective_until
                .is_none_or(|end| input.request_start < end)
            && matcher
                .provider
                .as_ref()
                .is_none_or(|provider| provider == &input.provider)
            && matcher
                .model
                .as_ref()
                .is_none_or(|model| model == &input.model)
            && matcher
                .route
                .as_ref()
                .is_none_or(|route| route.is_compatible_with(&input.origin))
    });
    let family = rules.next().ok_or(Decline::NoRuleFamily)?;
    if rules.next().is_some() {
        return Err(Decline::AmbiguousRuleFamily);
    }

    let served_tier = input.service_tier();
    let served_tier = match (input.provider.as_str(), served_tier) {
        ("openai", Some("fast")) => Some("priority"),
        _ => served_tier,
    };
    let exact =
        |tier: &PricingTier| tier.service_tier.as_ref().map(ServiceTier::as_str) == served_tier;
    let use_exact = family.tiers.iter().any(exact);
    if !use_exact
        && !matches!(
            served_tier,
            None | Some("default" | "standard" | "on_demand")
        )
    {
        return Err(Decline::UnknownTier);
    }
    let tokens = input.usage.input_tokens.ok_or(Decline::UnknownCount)?;
    let mut eligible = family
        .tiers
        .iter()
        .filter(|tier| {
            if use_exact {
                exact(tier)
            } else {
                tier.service_tier.is_none()
            }
        })
        .flat_map(|tier| &tier.bands)
        .filter(|band| {
            band.max_input_tokens
                .is_none_or(|ceiling| tokens <= ceiling)
        });

    // `u64::MAX` is still a finite band and wins over an unbounded one.
    let rank = |band: &PricingBand| {
        band.max_input_tokens
            .map_or((true, 0), |ceiling| (false, ceiling))
    };
    let mut winner = eligible.next().ok_or(Decline::NoBand)?;
    let mut tied = false;
    for band in eligible {
        match rank(band).cmp(&rank(winner)) {
            std::cmp::Ordering::Less => {
                winner = band;
                tied = false;
            }
            std::cmp::Ordering::Equal => tied = true,
            std::cmp::Ordering::Greater => (),
        }
    }
    if tied {
        return Err(Decline::AmbiguousBand);
    }
    Ok(winner)
}

fn price(band: &PricingBand, usage: &Usage) -> Result<NonNegativeDecimal, PricingDecline> {
    if band.has_cache_write_retention_tariffs() {
        return Err(PricingDecline::UnpricedUsage);
    }
    let mut items = Vec::new();
    usage
        .validate_counts()
        .map_err(|_| PricingDecline::ConflictingUsage)?;
    for direction in DIRECTIONS {
        partition(band, usage, direction, &mut items)?;
    }
    if items.is_empty() {
        return Err(PricingDecline::UnpricedUsage);
    }
    exact::amount(band, &items).ok_or(PricingDecline::UnrepresentableAmount)
}

impl PricingBand {
    /// Whether this band specifies an unsupported per-retention cache-write tariff.
    #[must_use]
    pub fn has_cache_write_retention_tariffs(&self) -> bool {
        self.tariffs.contains_key(&UsageCounter::CacheWrite5m)
            || self.tariffs.contains_key(&UsageCounter::CacheWrite1h)
    }

    fn tariff(&self, counter: UsageCounter) -> DimensionTariff {
        self.tariffs
            .get(&counter)
            .copied()
            .unwrap_or(DimensionTariff::Unpriced)
    }
}

type PriceItem = (NonNegativeDecimal, u64);

fn partition(
    band: &PricingBand,
    usage: &Usage,
    direction: Direction,
    items: &mut Vec<PriceItem>,
) -> Result<(), PricingDecline> {
    use DimensionTariff::{Included, Unpriced};
    use PricingDecline as Decline;
    let detached = |counter| {
        if band.tariff(counter) == Included {
            Ok(None)
        } else {
            usage.count(counter).map(Some).ok_or(Decline::UnknownCount)
        }
    };
    let mut rows = [None; 2];
    let mut columns = [None; 2];
    for (slot, &counter) in rows[..direction.rows.len()].iter_mut().zip(direction.rows) {
        *slot = detached(counter)?;
    }
    for (slot, &counter) in columns[..direction.columns.len()]
        .iter_mut()
        .zip(direction.columns)
    {
        *slot = detached(counter)?;
    }
    let mut removed = 0_u128;
    for (row, cells) in direction.intersections.iter().enumerate() {
        for (col, cell) in cells.iter().enumerate() {
            let explicit = band.tariffs.get(cell).copied();
            let both_detached = rows[row].is_some() && columns[col].is_some();
            if !both_detached
                && (explicit.is_none()
                    || (explicit == Some(Included)
                        && rows[row].is_none()
                        && columns[col].is_none()))
            {
                continue;
            }
            let overlap = direction
                .overlap(usage, row, col)
                .ok_or(Decline::MissingIntersection)?;
            if overlap != 0 && explicit.is_none() {
                return Err(Decline::AmbiguousOverlap);
            }
            for units in [&mut rows[row], &mut columns[col]].into_iter().flatten() {
                *units = units
                    .checked_sub(overlap)
                    .ok_or(Decline::ConflictingUsage)?;
            }
            let tariff = explicit.unwrap_or(Unpriced);
            if tariff != Included {
                removed += u128::from(overlap);
            }
            add_item(items, tariff, Some(overlap))?;
        }
    }
    for (&counter, units) in direction
        .rows
        .iter()
        .zip(rows)
        .chain(direction.columns.iter().zip(columns))
    {
        if let Some(units) = units {
            removed += u128::from(units);
            add_item(items, band.tariff(counter), Some(units))?;
        }
    }
    let base_units = usage
        .count(direction.total)
        .map(|total| {
            u64::try_from(removed)
                .ok()
                .and_then(|removed| total.checked_sub(removed))
                .ok_or(Decline::ConflictingUsage)
        })
        .transpose()?;
    add_item(items, band.tariff(direction.total), base_units)
}

fn add_item(
    items: &mut Vec<PriceItem>,
    tariff: DimensionTariff,
    units: Option<u64>,
) -> Result<(), PricingDecline> {
    match (tariff, units) {
        (DimensionTariff::Included, _) | (DimensionTariff::Unpriced, Some(0)) => Ok(()),
        (DimensionTariff::Rate(rate), Some(units)) => {
            items.push((rate, units));
            Ok(())
        }
        (DimensionTariff::Unpriced, Some(_)) => Err(PricingDecline::UnpricedUsage),
        (_, None) => Err(PricingDecline::UnknownCount),
    }
}

mod exact {
    use num_bigint::BigUint;

    use super::{Decimal, NonNegativeDecimal, PriceItem, PricingBand, RoundingMode, RoundingStage};

    pub(super) fn amount(band: &PricingBand, items: &[PriceItem]) -> Option<NonNegativeDecimal> {
        let ten = BigUint::from(10_u8);
        let numerators = items.iter().map(|(rate, units)| {
            let rate = rate.as_decimal();
            BigUint::from(rate.mantissa().unsigned_abs())
                * *units
                * ten.pow(Decimal::MAX_SCALE - rate.scale())
        });
        let mut divisor = BigUint::from(band.unit_divisor.get());
        let (mut value, mut scale) = if let Some(rounding) = band.rounding {
            divisor *= ten.pow(Decimal::MAX_SCALE - rounding.digits);
            let value = match rounding.stage {
                RoundingStage::PerItem => numerators
                    .map(|item| round(&item, &divisor, rounding.mode))
                    .sum(),
                RoundingStage::Total => round(&numerators.sum(), &divisor, rounding.mode),
            };
            (value, rounding.digits)
        } else {
            let numerator: BigUint = numerators.sum();
            if &numerator % &divisor != BigUint::ZERO {
                return None;
            }
            (numerator / &divisor, Decimal::MAX_SCALE)
        };
        while scale > 0 && &value % 10_u8 == BigUint::ZERO {
            value /= 10_u8;
            scale -= 1;
        }
        Decimal::try_from_i128_with_scale(i128::try_from(value).ok()?, scale)
            .ok()
            .map(NonNegativeDecimal)
    }

    fn round(numerator: &BigUint, divisor: &BigUint, mode: RoundingMode) -> BigUint {
        let mut quotient = numerator / divisor;
        let remainder = numerator % divisor;
        let increment = match mode {
            RoundingMode::Down => false,
            RoundingMode::Up => remainder != BigUint::ZERO,
            RoundingMode::HalfUp => &(remainder * 2_u8) >= divisor,
            RoundingMode::HalfEven => {
                let twice = remainder * 2_u8;
                &twice > divisor || (&twice == divisor && quotient.bit(0))
            }
        };
        if increment {
            quotient += 1_u8;
        }
        quotient
    }
}
