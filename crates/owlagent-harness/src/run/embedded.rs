use std::{
    collections::{HashMap, HashSet, hash_map::Entry},
    path::Path,
    sync::{Arc, Mutex},
    time::Duration,
};

use owlagent_core::{
    BoxFuture, CostCatalog, EffectDisposition, HistoryScope, LineageId, OperationId,
    PrivateNetworkAccess, RunId, SafeFailure, ThreadId,
};
use owlagent_model::CancellationToken;
use uuid::Uuid;

use super::{
    ModelBinding, RunAuthority, RunBindings, RunIdentity, RunLimits, RunUse,
    configuration::binding_failure,
};
use crate::{
    AgentDefinition,
    environment::{self, MountCatalog, direct_local::LocalEnvironmentSource},
    tools::{
        EffectEvidence, EffectGate, EffectIntent, EffectOwner, EffectPermit, GateDecision,
        ThreadOrdering, surface,
    },
};

/// A fresh, single-process Host for a bound model and the Agent's statically registered local tools.
/// Its execution evidence lasts for this Run only. Use application-owned bindings for recovery,
/// dynamic tools, provider proxies, or external authority.
#[must_use]
pub struct EmbeddedHost<'a> {
    model: ModelBinding<'a>,
    workspace: Option<MountCatalog>,
    pricing: Option<Arc<dyn CostCatalog>>,
    cancellation: CancellationToken,
}

impl<'a> EmbeddedHost<'a> {
    pub fn new(model: ModelBinding<'a>) -> Self {
        Self {
            model,
            workspace: None,
            pricing: None,
            cancellation: CancellationToken::new(),
        }
    }

    /// Provide an explicitly chosen, file-only workspace to capabilities that declare an Environment.
    /// # Errors
    /// Rejects invalid paths and paths that do not identify a directory.
    pub fn with_workspace(mut self, path: impl AsRef<Path>) -> environment::Result<Self> {
        self.workspace = Some(LocalEnvironmentSource::workspace(path)?);
        Ok(self)
    }

    pub fn with_cost_catalog(mut self, catalog: Arc<dyn CostCatalog>) -> Self {
        self.pricing = Some(catalog);
        self
    }

    pub fn with_cancellation(mut self, cancellation: CancellationToken) -> Self {
        self.cancellation = cancellation;
        self
    }

    pub(super) fn bind(self, definition: &AgentDefinition) -> RunBindings<'a> {
        let id = Uuid::new_v4().to_string();
        let identity = RunIdentity {
            history: HistoryScope {
                thread_id: ThreadId::new(&id),
                lineage_id: LineageId::new(&id),
            },
            run_id: RunId::new(&id),
            principal: "embedded".into(),
        };
        let local_tools: HashSet<_> = definition
            .0
            .tools
            .iter()
            .filter(|tool| tool.is_embedded_local())
            .filter_map(|tool| {
                let d = &tool.declaration;
                surface::identity(&d.source, &d.name, d.managed_id.as_deref())
                    .ok()
                    .map(|surface| (surface, d.name.clone()))
            })
            .collect();
        let scope = identity.clone();
        let authority: Arc<RunAuthority> = Arc::new(move |caller, use_| {
            caller == &scope
                && match use_ {
                    RunUse::EnterRun | RunUse::Model(_) | RunUse::RequestContext => true,
                    RunUse::Effect {
                        target,
                        method,
                        execution: None,
                    } => {
                        target.provider.is_none()
                            && target.device.is_none()
                            && target.generation.is_none()
                            && target.session.is_none()
                            && local_tools
                                .iter()
                                .any(|(surface, name)| surface == &target.surface && name == method)
                    }
                    _ => false,
                }
        });
        let ordering = ThreadOrdering::new(identity.history.thread_id.clone(), authority.clone());
        let gate = LocalGate {
            authority: authority.clone(),
            claims: Arc::default(),
        };
        let mut bindings = RunBindings::new(identity, self.model, authority, self.cancellation)
            .with_execution_guards(Arc::new(ordering), Arc::new(gate))
            .restrict_host_limits(&RunLimits {
                private_network_access: Some(PrivateNetworkAccess::Deny),
                ..RunLimits::default()
            });
        bindings.execution.static_local_only = true;
        if let Some(workspace) = self.workspace {
            bindings = bindings.with_mounts(workspace);
        }
        if let Some(pricing) = self.pricing {
            bindings = bindings.with_cost_catalog(pricing);
        }
        bindings
    }
}

impl<'a> From<ModelBinding<'a>> for EmbeddedHost<'a> {
    fn from(model: ModelBinding<'a>) -> Self {
        Self::new(model)
    }
}

struct Claim {
    intent: EffectIntent,
    evidence: Option<EffectEvidence>,
}

type Claims = Mutex<HashMap<OperationId, Claim>>;

struct LocalGate {
    authority: Arc<RunAuthority>,
    claims: Arc<Claims>,
}

impl EffectGate for LocalGate {
    fn before_effect<'a>(
        &'a self,
        intent: &'a EffectIntent,
    ) -> BoxFuture<'a, Result<GateDecision, SafeFailure>> {
        Box::pin(async move {
            if !matches!(
                intent.effect.owner,
                EffectOwner::Tool {
                    execution: None,
                    ..
                }
            ) || intent.effect.decision["owner"].as_str() != Some(surface::NATIVE_OWNER)
                || !(self.authority)(&intent.run, intent.effect.as_run_use())
            {
                return Ok(GateDecision::Refused);
            }
            let operation = intent.effect.operation.clone();
            let mut claims = self.claims.lock().expect("local effect ledger");
            match claims.entry(operation.clone()) {
                Entry::Occupied(entry) if entry.get().intent != *intent => Err(conflict()),
                Entry::Occupied(entry) => Ok(entry
                    .get()
                    .evidence
                    .clone()
                    .map_or(GateDecision::Unknown, GateDecision::Existing)),
                Entry::Vacant(entry) => {
                    entry.insert(Claim {
                        intent: intent.clone(),
                        evidence: None,
                    });
                    let claims = Arc::clone(&self.claims);
                    Ok(GateDecision::Permit(EffectPermit::issue(
                        intent.clone(),
                        tokio::time::Instant::now().into_std() + Duration::from_secs(30),
                        move || {
                            claims
                                .lock()
                                .expect("local effect ledger")
                                .get(&operation)
                                .is_some_and(|claim| claim.evidence.is_none())
                        },
                    )))
                }
            }
        })
    }

    fn record<'a>(
        &'a self,
        intent: &'a EffectIntent,
        evidence: EffectEvidence,
    ) -> BoxFuture<'a, Result<(), SafeFailure>> {
        Box::pin(async move {
            let mut claims = self.claims.lock().expect("local effect ledger");
            let claim = claims
                .get_mut(&intent.effect.operation)
                .filter(|claim| claim.intent == *intent)
                .ok_or_else(conflict)?;
            if let Some(previous) = &claim.evidence
                && previous != &evidence
                && !matches!(
                    previous.disposition,
                    EffectDisposition::UnknownEffect | EffectDisposition::Dispatched
                )
            {
                return Err(conflict());
            }
            claim.evidence = Some(evidence);
            Ok(())
        })
    }

    fn reconcile<'a>(
        &'a self,
        _: &'a RunIdentity,
        _: &'a EffectIntent,
    ) -> BoxFuture<'a, Result<EffectEvidence, SafeFailure>> {
        Box::pin(std::future::ready(Ok(EffectEvidence::operation(
            EffectDisposition::UnknownEffect,
        ))))
    }
}

fn conflict() -> SafeFailure {
    binding_failure(
        "local_effect_claim_conflict",
        "The operation does not match its local effect claim.",
    )
}
