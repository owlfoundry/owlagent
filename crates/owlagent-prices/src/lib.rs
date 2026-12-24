//! Offline and Host-refreshed pricing catalogs for OwlAgent's exact cost evaluator.

mod budget;
mod catalog;
mod compile;
#[cfg(feature = "refresh")]
mod refresh;
mod wire;

use std::sync::{Arc, OnceLock};

use owlagent_core::{PricingCatalog, ProviderOrigin};
use serde::Serialize;
use time::OffsetDateTime;

#[cfg(feature = "refresh")]
pub use refresh::{
    HttpPriceSource, PriceHandle, PriceOverlay, PriceUpdater, PricingSnapshot, RefreshError,
};

/// Live v2 artifact published by pydantic/genai-prices.
pub const DEFAULT_SOURCE_URL: &str = "https://raw.githubusercontent.com/pydantic/genai-prices/refs/heads/main/prices/new_data/v2/data.json";

const BUNDLED: &[u8] = include_bytes!("../data/prices.json");

/// Select the upstream wire contract explicitly. V1 is the frozen compatibility feed.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum DataFormat {
    V1,
    #[default]
    V2,
}

/// Treatment of rates that `owlagent-core` cannot represent.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum UnsupportedPolicy {
    /// Isolate affected rate cards. Cache TTL rates isolate positive/unknown cache writes.
    #[default]
    Strict,
    /// The Host guarantees no separately billed non-token usage. Unrepresentable token rates
    /// still isolate the affected card or counter.
    TokenOnly,
}

/// A pair of exact provider/model identifiers, preserving their original spelling.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize)]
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

/// Materialize one Host-selected served identity from a canonical upstream identity.
/// This is an explicit equivalence assertion; no pattern matching or cross-provider search runs.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ServedBinding {
    pub source: PriceKey,
    pub served: PriceKey,
    pub route: Option<ProviderOrigin>,
}

#[derive(Clone, Debug, Default)]
pub struct CompileOptions {
    pub unsupported: UnsupportedPolicy,
    pub bindings: Vec<ServedBinding>,
}

/// Explains a scoped gap or deliberate exclusion in the imported source.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Diagnostic {
    pub key: PriceKey,
    pub effective_from: OffsetDateTime,
    pub effective_until: Option<OffsetDateTime>,
    pub service_tier: Option<String>,
    pub reason: DiagnosticReason,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum DiagnosticReason {
    NoTokenRates,
    DailyConstraint,
    UnsupportedVariantContext,
    UnsupportedDimension(String),
    IgnoredNonTokenFee(String),
    UnpricedCacheWrite,
}

#[derive(Debug, thiserror::Error)]
pub enum CompileError {
    #[error("invalid pricing JSON at line {line}, column {column}")]
    Json { line: usize, column: usize },
    #[error("malformed pricing data: {0}")]
    Malformed(&'static str),
    #[error("ambiguous exact pricing identity")]
    AmbiguousIdentity,
    #[error("OpenAI fast and priority rates differ for the same window")]
    ConflictingOpenAiTiers,
    #[error("pricing source has no usable token rates")]
    EmptyCatalog,
    #[error("pricing source exceeds the compiled catalog budget")]
    ExpansionLimit,
}

impl From<serde_json::Error> for CompileError {
    fn from(error: serde_json::Error) -> Self {
        Self::Json {
            line: error.line(),
            column: error.column(),
        }
    }
}

#[derive(Debug)]
pub struct CompiledPrices {
    pub catalog: Arc<PricingCatalog>,
    pub diagnostics: Vec<Diagnostic>,
}

/// Compile an upstream artifact with explicit format and policy selection.
///
/// # Errors
/// Rejects malformed, ambiguous, oversized or unusable pricing sources.
pub fn compile(
    input: &[u8],
    format: DataFormat,
    options: &CompileOptions,
) -> Result<CompiledPrices, CompileError> {
    let mut budget = budget::Budget::default();
    let compiled = compile::source(input, format, options, &mut budget)?;
    let rules = compiled.entries.rules(&mut budget, |_| true)?;
    Ok(CompiledPrices {
        catalog: Arc::new(catalog::catalog(rules)),
        diagnostics: compiled.diagnostics,
    })
}

/// Return the strict offline catalog shared by callers in this process.
///
/// # Panics
/// Panics only if the packaged pricing data fails compiler validation.
#[must_use]
pub fn bundled() -> Arc<PricingCatalog> {
    static CATALOG: OnceLock<Arc<PricingCatalog>> = OnceLock::new();
    Arc::clone(CATALOG.get_or_init(|| {
        compile(BUNDLED, DataFormat::V2, &CompileOptions::default())
            .expect("packaged pricing snapshot must compile")
            .catalog
    }))
}

#[cfg(test)]
mod tests;
