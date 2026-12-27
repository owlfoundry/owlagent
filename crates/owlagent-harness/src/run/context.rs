use std::{any::Any, time::Instant};

use owlagent_core::{ErrorKind, SafeFailure};
use owlagent_model::CancellationToken;
use owlagent_storage::{object::ObjectStore, state::StateBlobStore};

use super::{
    RunConfiguration, RunIdentity,
    bindings::{LiveRun, OwnerResources, check_running},
};
use crate::{
    capability::{CapabilityId, CapabilityState, FrozenCapability, Namespace},
    failure,
};

/// Pure binding-time view. Live stores cannot be used before entry; their availability
/// lets an optional capability choose its local path.
pub struct BindContext<'a> {
    pub(super) owner: &'a FrozenCapability,
    pub(super) live: &'a LiveRun,
    pub(super) resources: &'a OwnerResources,
    pub(super) state: &'a CapabilityState,
}

impl BindContext<'_> {
    #[must_use]
    pub fn owner(&self) -> &CapabilityId {
        &self.owner.id
    }
    #[must_use]
    pub fn identity(&self) -> &RunIdentity {
        &self.live.identity
    }
    #[must_use]
    pub fn configuration(&self) -> &RunConfiguration {
        &self.live.configuration
    }
    #[must_use]
    pub fn cancellation(&self) -> &CancellationToken {
        &self.live.cancellation
    }

    #[must_use]
    pub fn deps<D: Any>(&self) -> Option<&D> {
        self.owner
            .requirements
            .agent_deps
            .then(|| self.live.dependencies.downcast_ref())
            .flatten()
    }

    #[cfg(feature = "browser")]
    pub(crate) fn browser_catalog(&self) -> Option<std::sync::Arc<crate::browser::BrowserCatalog>> {
        (self.owner.requirements.browsers == crate::capability::BrowserRequirement::Required)
            .then(|| self.live.browsers.clone())
            .flatten()
    }

    #[must_use]
    pub fn has_input(&self) -> bool {
        self.resources.input.is_some()
    }

    #[must_use]
    pub fn input<T: Any>(&self) -> Option<&T> {
        self.resources.input.as_deref()?.downcast_ref()
    }

    #[must_use]
    pub fn state(&self) -> Option<&Namespace> {
        self.owner.codec.as_ref()?;
        self.state.get(self.owner())
    }

    #[must_use]
    pub fn has_object_store(&self) -> bool {
        self.resources.object_store.is_some()
    }
    pub(crate) fn media_url_fetcher(&self) -> Option<crate::capability::media::UrlFetchBinding> {
        Some(crate::capability::media::UrlFetchBinding {
            fetcher: self.live.media_url_fetcher.clone()?,
            allowed_hosts: self.configuration().limits().allowed_hosts.clone(),
            private_network_access: self.configuration().private_network_access(),
        })
    }

    pub(crate) fn object_catalog(&self) -> Option<super::bindings::ObjectCatalog> {
        Some(super::bindings::ObjectCatalog {
            store: self.resources.object_store.clone()?,
            export: self.live.object_exports.get(self.owner()).cloned(),
        })
    }

    #[must_use]
    pub fn has_state_store(&self) -> bool {
        self.resources.state_store.is_some()
    }
}

/// Only the current owner's declared inputs, scratch, state and scoped services.
/// Each resource owner still enforces current authority when an operation is attempted.
pub struct AgentContext<'a> {
    pub(super) owner: &'a FrozenCapability,
    pub(super) live: &'a LiveRun,
    pub(super) resources: &'a OwnerResources,
    pub(super) state: &'a mut CapabilityState,
    pub(super) scratch: &'a mut (dyn Any + Send),
    pub(super) cancellation: &'a CancellationToken,
    pub(super) deadline: Option<Instant>,
}

impl AgentContext<'_> {
    #[must_use]
    pub fn subagent_support(&self) -> (bool, bool) {
        (
            self.live.inline_host.is_some(),
            self.live.subagent_operator.is_some(),
        )
    }

    #[cfg(feature = "mcp")]
    pub(crate) fn mcp_supervision(&self) -> Option<std::sync::Arc<dyn crate::mcp::McpSupervision>> {
        self.live.execution.runtime.as_ref()?.mcp_supervision()
    }

    /// Only owners declaring Environment access receive their scoped view.
    #[must_use]
    pub fn environment(&self) -> Option<&crate::environment::Environment> {
        self.resources.environment.as_ref()
    }

    #[must_use]
    pub fn owner(&self) -> &CapabilityId {
        &self.owner.id
    }
    #[must_use]
    pub fn identity(&self) -> &RunIdentity {
        &self.live.identity
    }
    #[must_use]
    pub fn configuration(&self) -> &RunConfiguration {
        &self.live.configuration
    }
    #[must_use]
    pub fn cancellation(&self) -> &CancellationToken {
        self.cancellation
    }
    #[must_use]
    pub fn deadline(&self) -> Option<Instant> {
        self.deadline
    }

    #[must_use]
    pub fn deps<D: Any>(&self) -> Option<&D> {
        self.owner
            .requirements
            .agent_deps
            .then(|| self.live.dependencies.downcast_ref())
            .flatten()
    }

    #[must_use]
    pub fn input<T: Any>(&self) -> Option<&T> {
        self.resources.input.as_deref()?.downcast_ref()
    }

    pub fn scratch<T: Any>(&mut self) -> Option<&mut T> {
        self.scratch.downcast_mut()
    }

    #[must_use]
    pub fn check_grant(&self, grant: &str) -> bool {
        check_running(self.cancellation, self.deadline).is_ok()
            && self.owner.requirements.grants.contains(grant)
            && self.live.check_grant(self.owner(), grant)
    }

    #[must_use]
    pub fn object_store(&self) -> Option<&dyn ObjectStore> {
        self.resources.object_store.as_deref()
    }
    #[must_use]
    pub fn state_store(&self) -> Option<&dyn StateBlobStore> {
        self.resources.state_store.as_deref()
    }

    #[must_use]
    pub fn state(&self) -> Option<&Namespace> {
        self.owner.codec.as_ref()?;
        self.state.get(self.owner())
    }

    /// Fence the previous writer for the same history and owner. Keep a strong reference
    /// to the writer for the lifetime of the binding.
    /// # Errors
    /// Requires a Host ordering authority for this Thread.
    pub fn claim_writer(
        &self,
        writer: &std::sync::Arc<dyn crate::capability::WriterFence>,
    ) -> Result<(), SafeFailure> {
        let ordering = self.live.execution.ordering.as_ref().ok_or_else(|| {
            failure(
                ErrorKind::InputOrBinding,
                "writer_ordering_required",
                "The owner requires Thread ordering.",
            )
        })?;
        ordering.claim_writer(&self.live.identity.history, self.owner(), writer);
        Ok(())
    }

    /// # Errors
    /// Rejects writes on an interrupted scope or data outside the owner’s state contract.
    pub fn write_state(&mut self, value: Namespace) -> Result<(), SafeFailure> {
        let codec = self.owner.codec.as_ref().ok_or_else(|| {
            failure(
                ErrorKind::StateOrIntegrity,
                "state_codec_missing",
                "This capability has no portable state codec.",
            )
        })?;
        check_running(self.cancellation, self.deadline)?;
        self.state.write_checked(&self.owner.id, codec, value, || {
            check_running(self.cancellation, self.deadline)
        })
    }
}
