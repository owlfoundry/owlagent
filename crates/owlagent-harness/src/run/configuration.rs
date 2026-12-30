use std::{collections::BTreeSet, time::Instant};

use owlagent_core::{
    ErrorKind, ModelCostInput, ModelCostQuote, PrivateNetworkAccess, SafeFailure, Usage,
};
use owlagent_model::{ModelProfileOverride, ModelSelector};

use crate::{checkpoint::BoundaryKind, composition::ModelCostPolicy, failure};

/// Limits are independent ceilings. `None` inherits; a zero budget denies the corresponding use.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct BudgetLimits {
    pub tool_calls: Option<u64>,
    pub requests: Option<u64>,
    pub input_tokens: Option<u64>,
    pub output_tokens: Option<u64>,
    pub total_tokens: Option<u64>,
}

impl BudgetLimits {
    fn intersect(&mut self, other: &Self) {
        self.requests = earlier(self.requests, other.requests);
        self.tool_calls = earlier(self.tool_calls, other.tool_calls);
        self.input_tokens = earlier(self.input_tokens, other.input_tokens);
        self.output_tokens = earlier(self.output_tokens, other.output_tokens);
        self.total_tokens = earlier(self.total_tokens, other.total_tokens);
    }

    pub(crate) fn exhausted(&self, usage: &BudgetUsage) -> bool {
        fn exhausted(limit: Option<u64>, used: Option<u64>) -> bool {
            limit.is_some_and(|limit| used.is_none_or(|used| used >= limit))
        }
        let input = usage.tokens.input_tokens;
        let output = usage.tokens.output_tokens;
        let total = input
            .zip(output)
            .map(|(input, output)| input.saturating_add(output));
        exhausted(self.requests, Some(usage.requests))
            || exhausted(self.input_tokens, input)
            || exhausted(self.output_tokens, output)
            || exhausted(self.total_tokens, total)
    }

    pub(crate) fn exceeded(&self, usage: &BudgetUsage) -> bool {
        fn exceeded(limit: Option<u64>, used: Option<u64>) -> bool {
            limit.is_some_and(|limit| used.is_none_or(|used| used > limit))
        }
        exceeded(self.requests, Some(usage.requests))
            || exceeded(self.input_tokens, usage.tokens.input_tokens)
            || exceeded(self.output_tokens, usage.tokens.output_tokens)
            || exceeded(self.total_tokens, usage.tokens.total_tokens())
    }
}

/// The Run driver's current accounting frontier for a new generation. Unknown counts
/// cannot prove remaining capacity under a finite token ceiling. The default
/// represents a fresh Run that has not dispatched a generation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct BudgetUsage {
    pub requests: u64,
    pub tokens: Usage,
}

impl Default for BudgetUsage {
    fn default() -> Self {
        Self {
            requests: 0,
            tokens: Usage {
                input_tokens: Some(0),
                output_tokens: Some(0),
                ..Usage::default()
            },
        }
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct RunLimits {
    pub budget: BudgetLimits,
    pub deadline: Option<Instant>,
    pub grants: Option<BTreeSet<String>>,
    pub allowed_hosts: Option<BTreeSet<String>>,
    pub private_network_access: Option<PrivateNetworkAccess>,
}

impl RunLimits {
    pub(crate) fn intersect(&mut self, other: &Self) {
        self.budget.intersect(&other.budget);
        self.deadline = earlier(self.deadline, other.deadline);
        restrict_set(&mut self.grants, other.grants.as_ref());
        restrict_set(&mut self.allowed_hosts, other.allowed_hosts.as_ref());
        self.private_network_access =
            earlier(self.private_network_access, other.private_network_access);
    }
}

fn earlier<T: Ord>(left: Option<T>, right: Option<T>) -> Option<T> {
    match (left, right) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (a, b) => a.or(b),
    }
}

fn restrict_set(set: &mut Option<BTreeSet<String>>, restriction: Option<&BTreeSet<String>>) {
    if let Some(restriction) = restriction {
        match set {
            Some(set) => set.retain(|entry| restriction.contains(entry)),
            None => *set = Some(restriction.clone()),
        }
    }
}

pub use owlagent_model::EgressPolicy;

/// Immutable model-selection rules of a definition. A Host may provide a concrete default
/// when no definition default is declared. Explicit selection still requires permission here.
#[derive(Clone, Debug, Default)]
pub struct ModelRequirements {
    pub default: Option<ModelSelector>,
    pub allowed_overrides: BTreeSet<ModelSelector>,
    pub profile_limits: ModelProfileOverride,
    pub require_generation_admission: bool,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum RunMode {
    #[default]
    Standalone,
    InlineChild,
}

/// Host policy for private binary checkpoint values.
#[derive(Clone, Copy, Debug, Default, Eq, Ord, PartialEq, PartialOrd)]
pub enum CheckpointBlobs {
    #[default]
    InlineAllowed,
    RequireStore,
}

#[derive(Clone, Debug, Default)]
pub struct HostConfiguration {
    pub limits: RunLimits,
    pub mode: RunMode,
    pub deferred_tools_supported: bool,
    pub require_generation_admission: bool,
    pub require_usage_reporting: bool,
    pub required_boundaries: BTreeSet<BoundaryKind>,
    pub checkpoint_blobs: CheckpointBlobs,
}

/// Settings that may be supplied by an Agent or an active capability. Transport,
/// replay, credentials, model identity and provider-file access remain Host-owned.
#[derive(Clone, Default, Debug, Eq, PartialEq)]
pub struct ModelSettingsPatch {
    pub reasoning: Option<String>,
    pub reasoning_mode: Option<owlagent_model::ReasoningMode>,
    pub thinking: Option<String>,
    pub parallel_tools: Option<bool>,
    pub tool_choice: Option<owlagent_model::ToolChoice>,
    pub deferral: Option<owlagent_model::Deferral>,
    /// Sampling temperature for Gemini Live (0 through 2).
    pub temperature: Option<serde_json::Number>,
    pub max_output_tokens: Option<u64>,
    /// Provider-specific tier; the model adapter validates route and value.
    pub service_tier: Option<String>,
}
impl ModelSettingsPatch {
    pub(crate) fn apply(self, to: &mut owlagent_model::RequestSettings) {
        if let Some(v) = self.reasoning {
            to.reasoning = Some(v);
        }
        if let Some(v) = self.reasoning_mode {
            to.reasoning_mode = Some(v);
        }
        if let Some(v) = self.thinking {
            to.thinking = Some(v);
        }
        if let Some(v) = self.parallel_tools {
            to.parallel_tools = Some(v);
        }
        if let Some(v) = self.tool_choice {
            to.tool_choice = Some(v);
        }
        if let Some(v) = self.deferral {
            to.deferral = Some(v);
        }
        if let Some(v) = self.temperature {
            to.temperature = Some(v);
        }
        if let Some(v) = self.max_output_tokens {
            to.max_output_tokens = Some(v);
        }
        if let Some(v) = self.service_tier {
            to.service_tier = Some(v);
        }
    }
}
/// Sparse input. Use `Some(empty_set)` for a deny-all set.
#[derive(Clone, Debug, Default)]
pub struct RunOverrides {
    pub settings: ModelSettingsPatch,
    pub model: Option<ModelSelector>,
    pub limits: RunLimits,
    pub deferred_tools: Option<bool>,
}

/// Read-only effective configuration captured at admission. It is a ceiling, not live authority.
#[derive(Clone, Debug)]
pub struct RunConfiguration {
    pub(super) model: ModelSelector,
    limits: RunLimits,
    mode: RunMode,
    deferred_tools: bool,
    require_generation_admission: bool,
    require_usage_reporting: bool,
    required_boundaries: BTreeSet<BoundaryKind>,
    pub(crate) checkpoint_blobs: CheckpointBlobs,
    cost: ModelCostPolicy,
}

impl RunConfiguration {
    #[cfg(feature = "codeact")]
    pub(super) fn narrow_deadline(&mut self, deadline: Instant) {
        self.limits.deadline = Some(
            self.limits
                .deadline
                .map_or(deadline, |outer| outer.min(deadline)),
        );
    }

    #[must_use]
    pub fn model(&self) -> &ModelSelector {
        &self.model
    }

    #[must_use]
    pub fn limits(&self) -> &RunLimits {
        &self.limits
    }

    #[must_use]
    pub fn private_network_access(&self) -> PrivateNetworkAccess {
        self.limits.private_network_access.unwrap_or_default()
    }

    #[must_use]
    pub fn mode(&self) -> RunMode {
        self.mode
    }

    #[must_use]
    pub fn deferred_tools(&self) -> bool {
        self.deferred_tools
    }

    #[must_use]
    pub fn requires_generation_admission(&self) -> bool {
        self.require_generation_admission
    }

    #[must_use]
    pub fn requires_usage_reporting(&self) -> bool {
        self.require_usage_reporting
    }

    #[must_use]
    pub fn requires_boundary(&self, kind: BoundaryKind) -> bool {
        self.required_boundaries.contains(&kind)
    }

    pub(crate) fn has_required_boundaries(&self) -> bool {
        !self.required_boundaries.is_empty()
    }

    pub(crate) fn checkpoint_pricing(&self) -> Option<crate::usage::PricingBasis> {
        self.cost.checkpoint_basis()
    }

    /// Valuation uses the root's frozen policy for an inline child.
    #[must_use]
    pub fn evaluate_cost(&self, input: &ModelCostInput) -> ModelCostQuote {
        self.cost.evaluate(input)
    }

    pub(crate) fn resolve(
        definition: &RunLimits,
        models: &ModelRequirements,
        host: &HostConfiguration,
        parent: Option<&Self>,
        overrides: RunOverrides,
        bound_default: ModelSelector,
        cost: &ModelCostPolicy,
    ) -> Result<Self, SafeFailure> {
        let model = match overrides.model {
            Some(choice)
                if models.default.as_ref() == Some(&choice)
                    || models.allowed_overrides.contains(&choice) =>
            {
                choice
            }
            Some(_) => {
                return Err(binding_failure(
                    "model_override_denied",
                    "This definition does not allow the selected model override.",
                ));
            }
            None => models.default.clone().unwrap_or(bound_default),
        };
        if !valid_selector(&model) {
            return Err(binding_failure(
                "invalid_model_selector",
                "A model selector must name a scope, dialect and model.",
            ));
        }
        let mut limits = definition.clone();
        limits.private_network_access = earlier(
            limits.private_network_access,
            Some(host.limits.private_network_access.unwrap_or_else(|| {
                parent.map_or(PrivateNetworkAccess::Deny, Self::private_network_access)
            })),
        );
        limits.intersect(&host.limits);
        if let Some(parent) = parent {
            limits.intersect(&parent.limits);
        }
        limits.intersect(&overrides.limits);
        let deferred_tools = overrides.deferred_tools.unwrap_or(false);
        if deferred_tools && (!host.deferred_tools_supported || host.mode == RunMode::InlineChild) {
            return Err(binding_failure(
                "deferred_tools_unsupported",
                "Deferred work requires both Host and Run mode support.",
            ));
        }
        let cost = if host.mode == RunMode::InlineChild {
            parent
                .ok_or_else(|| {
                    binding_failure(
                        "parent_configuration_missing",
                        "An inline child must inherit its parent configuration.",
                    )
                })?
                .cost
                .clone()
        } else {
            cost.freeze()
        };
        Ok(Self {
            model,
            require_usage_reporting: host.require_usage_reporting
                || parent.is_some_and(Self::requires_usage_reporting),
            required_boundaries: host
                .required_boundaries
                .iter()
                .copied()
                .chain(
                    parent
                        .into_iter()
                        .flat_map(|parent| parent.required_boundaries.iter().copied()),
                )
                .collect(),
            checkpoint_blobs: parent.map_or(host.checkpoint_blobs, |parent| {
                parent.checkpoint_blobs.max(host.checkpoint_blobs)
            }),
            cost,
            limits,
            mode: host.mode,
            deferred_tools,
            require_generation_admission: models.require_generation_admission
                || host.require_generation_admission
                || parent.is_some_and(Self::requires_generation_admission),
        })
    }
}

pub(crate) fn valid_selector(model: &ModelSelector) -> bool {
    !model.scope.is_empty() && !model.dialect.is_empty() && !model.id.is_empty()
}

pub(crate) fn binding_failure(code: &str, message: &str) -> SafeFailure {
    failure(ErrorKind::InputOrBinding, code, message)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn service_tier_patch_overrides_a_value_and_inherits_when_omitted() {
        let mut settings = owlagent_model::RequestSettings::default();
        for tier in ["auto", "priority"] {
            ModelSettingsPatch {
                service_tier: Some(tier.into()),
                ..ModelSettingsPatch::default()
            }
            .apply(&mut settings);
            assert_eq!(settings.service_tier.as_deref(), Some(tier));
        }
        ModelSettingsPatch::default().apply(&mut settings);
        assert_eq!(settings.service_tier.as_deref(), Some("priority"));
        assert_eq!(settings.openai_service_tier, None);
    }
}
