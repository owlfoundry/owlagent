use std::{collections::BTreeSet, sync::Arc};

use owlagent_core::{ErrorKind, PrivateNetworkAccess, SafeFailure};

use crate::{
    Model, ModelProfile, ModelProfileOverride, ModelSelector, ProviderCatalog, RunModelResolver,
};

/// The egress an owner can actually enforce, not a request to grant additional egress.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub enum EgressPolicy {
    #[default]
    LocalOnly,
    Unrestricted,
    AllowedHosts(BTreeSet<String>),
}

impl EgressPolicy {
    #[must_use]
    pub fn enforces(&self, ceiling: Option<&BTreeSet<String>>) -> bool {
        ceiling.is_none_or(|ceiling| match self {
            Self::LocalOnly => true,
            Self::Unrestricted => false,
            Self::AllowedHosts(hosts) => hosts.is_subset(ceiling),
        })
    }
}

/// A concrete, scoped Model adapter with optional borrowed profile-resolution inputs.
/// An adapter's egress declaration describes the policy its owner actually enforces.
#[derive(Clone)]
pub struct ModelBinding<'a> {
    model: Arc<dyn Model>,
    egress: EgressPolicy,
    catalog: Option<&'a ProviderCatalog>,
    resolver: Option<&'a RunModelResolver<'a>>,
}

impl<'a> ModelBinding<'a> {
    pub fn new(model: Arc<dyn Model>, egress: EgressPolicy) -> Self {
        Self {
            model,
            egress,
            catalog: None,
            resolver: None,
        }
    }

    #[must_use]
    pub fn with_provider_catalog(mut self, catalog: &'a ProviderCatalog) -> Self {
        self.catalog = Some(catalog);
        self
    }

    #[must_use]
    pub fn with_resolver(mut self, resolver: &'a RunModelResolver<'a>) -> Self {
        self.resolver = Some(resolver);
        self
    }

    #[must_use]
    pub fn default_selector(&self) -> ModelSelector {
        let route = &self.model.profile().route;
        ModelSelector {
            scope: route.scope.clone(),
            dialect: route.dialect.clone(),
            id: route.model_id.clone(),
        }
    }

    #[must_use]
    pub fn egress(&self) -> &EgressPolicy {
        &self.egress
    }

    /// # Errors
    /// Rejects unauthorized routes, incompatible profiles, and transports wider than the ceilings.
    pub fn resolve(
        self,
        selector: &ModelSelector,
        allowed_hosts: Option<&BTreeSet<String>>,
        private_network_access: PrivateNetworkAccess,
        authorize: impl Fn(&ModelProfile) -> bool,
        profile_limits: &ModelProfileOverride,
    ) -> Result<(Arc<dyn Model>, ModelProfile), SafeFailure> {
        if !self.egress.enforces(allowed_hosts)
            || self
                .model
                .private_network_access()
                .is_some_and(|access| access > private_network_access)
        {
            return Err(input_failure(
                "model_egress_unenforceable",
                "The model adapter cannot enforce the effective egress limit.",
            ));
        }
        let concrete = self.model.profile();
        let default_catalog = ProviderCatalog::default();
        let profile = self.catalog.unwrap_or(&default_catalog).resolve(
            selector,
            // With no resolver or catalog, an adapter is selectable by exact identity only.
            (self.catalog.is_none()
                && self.resolver.is_none()
                && *selector == self.default_selector())
            .then_some(concrete),
            self.resolver,
            &authorize,
        )?;
        if profile.route != concrete.route {
            return Err(input_failure(
                "model_adapter_route_mismatch",
                "The bound model adapter does not serve the selected route.",
            ));
        }
        let profile = profile.narrowed(profile_limits);
        if !profile
            .capabilities
            .is_narrower_than(&concrete.capabilities)
        {
            return Err(input_failure(
                "model_adapter_profile_mismatch",
                "The selected profile exceeds the bound model adapter's capabilities.",
            ));
        }
        Ok((self.model, profile))
    }
}

fn input_failure(code: &str, message: &str) -> SafeFailure {
    SafeFailure::new(ErrorKind::InputOrBinding, code, message)
}
