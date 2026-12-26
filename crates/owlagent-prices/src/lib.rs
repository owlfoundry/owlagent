//! Offline model price estimates, exact Host overrides, and optional snapshot refresh.

mod overlay;
#[cfg(feature = "refresh")]
mod refresh;

use std::{
    sync::{Arc, OnceLock},
    time::SystemTime,
};

use genai_prices::{Calculator, ErrorKind, PriceRequest, UsageKey as Key};
use owlagent_core::{
    CostCatalog, CurrencyCode, ModelCostInput, ModelCostQuote, NonNegativeDecimal, PriceContext,
    PricingDecline, PricingProvenance, Usage,
};
use rust_decimal::{Decimal, RoundingStrategy};
use sha2::{Digest, Sha256};

pub use overlay::PriceOverlay;
#[cfg(feature = "refresh")]
pub use refresh::{
    DEFAULT_ERROR_BACKOFF, DEFAULT_REFRESH_TTL, HttpPriceSource, PriceCache, PriceCacheBuilder,
    PriceHandle, PriceSourceKind, PricingSnapshot, RefreshError,
};

/// Live data and unit registry published by pydantic/genai-prices.
pub const DEFAULT_SOURCE_URL: &str = "https://raw.githubusercontent.com/pydantic/genai-prices/refs/heads/main/prices/new_data/v3/data.json";

const ADAPTER_REVISION: &str = concat!("owlagent-prices/", env!("CARGO_PKG_VERSION"), "/1");

/// The exact served identity for a Host override, before provider alias normalization.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PriceKey {
    pub provider: String,
    pub model: String,
}

impl PriceKey {
    #[must_use]
    pub fn new(provider: impl Into<String>, model: impl Into<String>) -> Self {
        Self {
            provider: provider.into(),
            model: model.into(),
        }
    }

    fn valid(&self) -> bool {
        valid_label(&self.provider) && valid_label(&self.model)
    }
}

fn valid_label(label: &str) -> bool {
    !label.trim().is_empty() && !label.chars().any(char::is_control)
}

#[derive(Clone, Debug, thiserror::Error)]
pub enum PriceError {
    #[error("invalid genai-prices data")]
    InvalidData(#[from] genai_prices::Error),
    #[error("pricing data contains no models")]
    EmptyCatalog,
    #[error("invalid pricing overlay: {0}")]
    InvalidOverlay(&'static str),
}

/// An immutable genai-prices calculator and its whole-key Host overrides.
#[derive(Debug)]
pub struct GenAiPricesCatalog {
    calculator: CalculatorSnapshot,
    source_revision: Arc<str>,
    overlay: Arc<VersionedOverlay>,
    revision: String,
}

#[derive(Clone, Debug)]
enum CalculatorSnapshot {
    Bundled(&'static Calculator),
    Loaded(Arc<Calculator>),
}

impl CalculatorSnapshot {
    fn calculator(&self) -> &Calculator {
        match self {
            Self::Bundled(calculator) => calculator,
            Self::Loaded(calculator) => calculator,
        }
    }
}

#[derive(Debug)]
struct VersionedOverlay {
    rules: PriceOverlay,
    revision: String,
}

impl VersionedOverlay {
    fn new(rules: PriceOverlay) -> Arc<Self> {
        Arc::new(Self {
            revision: rules.revision(),
            rules,
        })
    }
}

impl GenAiPricesCatalog {
    fn new(
        calculator: CalculatorSnapshot,
        source_revision: Arc<str>,
        overlay: Arc<VersionedOverlay>,
    ) -> Self {
        let revision = format!(
            "{}:{ADAPTER_REVISION}:{source_revision}:{}",
            genai_prices::USER_AGENT,
            overlay.revision
        );
        Self {
            calculator,
            source_revision,
            overlay,
            revision,
        }
    }

    fn replace_overlay(&self, overlay: Arc<VersionedOverlay>) -> Arc<Self> {
        Arc::new(Self::new(
            self.calculator.clone(),
            Arc::clone(&self.source_revision),
            overlay,
        ))
    }

    #[must_use]
    pub fn with_overlay(&self, overlay: PriceOverlay) -> Arc<Self> {
        self.replace_overlay(VersionedOverlay::new(overlay))
    }

    #[must_use]
    pub fn revision(&self) -> &str {
        &self.revision
    }

    fn estimate(&self, input: &ModelCostInput) -> Result<ModelCostQuote, PricingDecline> {
        use PricingDecline as Decline;
        input
            .usage
            .validate_counts()
            .map_err(|_| Decline::ConflictingUsage)?;
        if input.usage.input_tokens.is_none() || input.usage.output_tokens.is_none() {
            return Err(Decline::UnknownCount);
        }
        let served_provider = input.provider.as_str();
        let vertex = matches!(
            (served_provider, input.origin.api_family.as_str()),
            ("google-vertex", _) | ("google", "google-vertex")
        );
        // Vertex traffic tiers are distinct from Gemini Developer API tariffs.
        if vertex
            && !matches!(
                input.service_tier(),
                None | Some("default" | "standard" | "on_demand")
            )
        {
            return Err(Decline::UnknownTier);
        }
        let provider = match served_provider {
            "google-gla" | "google-vertex" => "google",
            provider => provider,
        };
        let usage = upstream_usage(&input.usage);
        let mut request = PriceRequest::new(&input.model, &usage)
            .with_provider_id(provider)
            .with_timestamp(SystemTime::from(input.request_start));
        for (key, value) in input.price_context.iter() {
            let value = match (served_provider, key, value) {
                ("openai", PriceContext::SERVICE_TIER, "fast") => "priority",
                (_, PriceContext::SERVICE_TIER, _) if vertex => continue,
                _ => value,
            };
            request = request.with_price_context(key, value);
        }
        let calc = self
            .calculator
            .calculator()
            .calculate(&request)
            .map_err(|error| match error.kind() {
                ErrorKind::InvalidUsage => Decline::ConflictingUsage,
                ErrorKind::InvalidData => Decline::UnpricedUsage,
                _ => Decline::NoRuleFamily,
            })?;
        let amount = quantize(calc.total_price).ok_or(Decline::UnrepresentableAmount)?;
        Ok(ModelCostQuote::Estimated {
            amount,
            currency: CurrencyCode::USD,
            matched_provider: calc.provider_id,
            matched_model: calc.model_id,
            provenance: self.provenance(),
            warnings: calc.warnings,
        })
    }

    fn provenance(&self) -> PricingProvenance {
        PricingProvenance::Catalog {
            revision: self.revision.clone(),
        }
    }
}

impl CostCatalog for GenAiPricesCatalog {
    fn revision(&self) -> &str {
        self.revision()
    }

    fn evaluate(&self, input: &ModelCostInput) -> ModelCostQuote {
        if let Some(rules) = self.overlay.rules.rules(&input.provider, &input.model) {
            return owlagent_core::evaluate_cost_rules(rules, self.revision(), input);
        }
        self.estimate(input)
            .unwrap_or_else(|reason| ModelCostQuote::Declined {
                reason,
                provenance: self.provenance(),
                matched_rule_id: None,
            })
    }
}

fn quantize(value: f64) -> Option<NonNegativeDecimal> {
    if !value.is_finite() || value < 0.0 {
        return None;
    }
    let value = Decimal::try_from(value)
        .ok()?
        .round_dp_with_strategy(12, RoundingStrategy::MidpointNearestEven)
        .normalize();
    NonNegativeDecimal::new(value).ok()
}

#[allow(
    clippy::cast_precision_loss,
    reason = "upstream calculator intentionally estimates in f64"
)]
fn upstream_usage(usage: &Usage) -> genai_prices::Usage {
    let mut values = genai_prices::Usage::new();
    for (key, count) in [
        (Key::INPUT_TOKENS, usage.input_tokens),
        (Key::OUTPUT_TOKENS, usage.output_tokens),
        (Key::CACHE_READ_TOKENS, usage.cache_read_tokens),
        (Key::CACHE_WRITE_TOKENS, usage.cache_write_tokens),
        (Key::CACHE_WRITE_5M_TOKENS, usage.cache_write_5m_tokens),
        (Key::CACHE_WRITE_1H_TOKENS, usage.cache_write_1h_tokens),
        (Key::OUTPUT_REASONING_TOKENS, usage.reasoning_tokens),
        (Key::INPUT_AUDIO_TOKENS, usage.input_modalities.audio_tokens),
        (
            Key::OUTPUT_AUDIO_TOKENS,
            usage.output_modalities.audio_tokens,
        ),
        (
            Key::CACHE_AUDIO_READ_TOKENS,
            usage.intersections.cache_read_audio,
        ),
        (
            Key::CACHE_AUDIO_WRITE_TOKENS,
            usage.intersections.cache_write_audio,
        ),
        (
            Key::OUTPUT_AUDIO_REASONING_TOKENS,
            usage.intersections.reasoning_audio,
        ),
        // `other` aggregates heterogeneous modalities. Preserve the unknown dimension as an
        // upstream warning rather than guessing image/video or double-counting the tokens.
        (
            Key::from_static("input_other_tokens"),
            usage.input_modalities.other_tokens.filter(|n| *n != 0),
        ),
        (
            Key::from_static("output_other_tokens"),
            usage.output_modalities.other_tokens.filter(|n| *n != 0),
        ),
        (
            Key::from_static("cache_read_other_tokens"),
            usage.intersections.cache_read_other.filter(|n| *n != 0),
        ),
        (
            Key::from_static("cache_write_other_tokens"),
            usage.intersections.cache_write_other.filter(|n| *n != 0),
        ),
        (
            Key::from_static("output_reasoning_other_tokens"),
            usage.intersections.reasoning_other.filter(|n| *n != 0),
        ),
    ] {
        if let Some(count) = count {
            values.insert(key, count as f64);
        }
    }
    values
}

fn digest(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

/// Return the shared offline estimate catalog for genai-prices' bundled release data.
#[must_use]
pub fn bundled() -> Arc<GenAiPricesCatalog> {
    static BUNDLE: OnceLock<Arc<GenAiPricesCatalog>> = OnceLock::new();
    Arc::clone(BUNDLE.get_or_init(|| {
        Arc::new(GenAiPricesCatalog::new(
            CalculatorSnapshot::Bundled(Calculator::bundled()),
            "bundled".into(),
            VersionedOverlay::new(PriceOverlay::default()),
        ))
    }))
}

/// Load a v2 provider array or a complete v3 `{units, providers}` artifact.
///
/// # Errors
/// Rejects invalid upstream pricing data or a catalog without any models.
pub fn from_json(bytes: &[u8]) -> Result<Arc<GenAiPricesCatalog>, PriceError> {
    let calculator = Calculator::from_json(bytes)?;
    if !calculator
        .providers()
        .any(|provider| provider.models().next().is_some())
    {
        return Err(PriceError::EmptyCatalog);
    }
    Ok(Arc::new(GenAiPricesCatalog::new(
        CalculatorSnapshot::Loaded(Arc::new(calculator)),
        digest(bytes).into(),
        VersionedOverlay::new(PriceOverlay::default()),
    )))
}

#[cfg(test)]
mod tests;
