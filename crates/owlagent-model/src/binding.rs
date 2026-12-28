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

/// Transport selected by a resolved model binding.
#[derive(Clone)]
pub enum ModelAdapter {
    Unary(Arc<dyn Model>),
    #[cfg(feature = "realtime")]
    Realtime(Arc<dyn crate::realtime::RealtimeModel>),
}

impl ModelAdapter {
    #[must_use]
    pub fn profile(&self) -> &ModelProfile {
        match self {
            Self::Unary(model) => model.profile(),
            #[cfg(feature = "realtime")]
            Self::Realtime(model) => model.profile(),
        }
    }

    /// # Errors
    /// A realtime-only transport cannot service a unary request.
    pub fn unary(&self) -> Result<&dyn Model, SafeFailure> {
        match self {
            Self::Unary(model) => Ok(model.as_ref()),
            #[cfg(feature = "realtime")]
            Self::Realtime(_) => Err(input_failure(
                "realtime_binding_requires_live",
                "Use Agent::live or Agent::resume_live with a realtime-only model binding.",
            )),
        }
    }
}

/// A concrete, scoped Model adapter with optional borrowed profile-resolution inputs.
/// An adapter's egress declaration describes the policy its owner actually enforces.
#[derive(Clone)]
pub struct ModelBinding<'a> {
    model: ModelAdapter,
    egress: EgressPolicy,
    catalog: Option<&'a ProviderCatalog>,
    resolver: Option<&'a RunModelResolver<'a>>,
}

impl<'a> ModelBinding<'a> {
    pub fn new(model: Arc<dyn Model>, egress: EgressPolicy) -> Self {
        Self {
            model: ModelAdapter::Unary(model),
            egress,
            catalog: None,
            resolver: None,
        }
    }

    /// Bind the socket owner and use its destination and credential policy at resolution.
    #[cfg(feature = "realtime")]
    #[must_use]
    pub fn from_realtime(model: Arc<dyn crate::realtime::RealtimeModel>) -> Self {
        Self {
            model: ModelAdapter::Realtime(model),
            egress: EgressPolicy::Unrestricted,
            catalog: None,
            resolver: None,
        }
    }

    #[must_use]
    pub fn adapter(&self) -> &ModelAdapter {
        &self.model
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
    ) -> Result<(ModelAdapter, ModelProfile), SafeFailure> {
        let permitted = match &self.model {
            ModelAdapter::Unary(model) => {
                self.egress.enforces(allowed_hosts)
                    && model
                        .private_network_access()
                        .is_none_or(|access| access <= private_network_access)
            }
            #[cfg(feature = "realtime")]
            ModelAdapter::Realtime(model) => {
                model.private_network_access() <= private_network_access
                    && allowed_hosts.is_none_or(|hosts| {
                        model.permits_egress(&hosts.iter().map(String::as_str).collect::<Vec<_>>())
                    })
            }
        };
        if !permitted {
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
