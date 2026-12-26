use std::{sync::Arc, time::Duration};

use owlagent_core::{CutId, FrontierEvidence, InputKey, SafeFailure};
use owlagent_storage::state::StateBlobStore;
use tokio::time::{Instant, timeout_at};

use super::{
    CleanupIssue, RunConfiguration, RunIdentity, bindings::LiveRun, configuration::binding_failure,
};
use crate::{
    capability::CapabilityId,
    checkpoint::{
        BoundarySink, CheckpointCandidate, CheckpointCompatibility, CheckpointHandle,
        CheckpointStatus, DeferredClaim, HarnessState, Publication, PublicationReceipt,
        PublicationSelection, RestoreAuthority,
        blobs::{self, SealError},
        state_failure,
    },
};

const BOUNDARY_BUDGET: Duration = Duration::from_secs(5);

fn has_child_blobs(state: &HarnessState) -> bool {
    state.children.iter().any(|child| {
        !child.refs.is_empty() || matches!(child.payload, owlagent_core::BytesValue::Ref(_))
    })
}

/// Host-owned publication components for one Run. Restore authority is supplied separately.
pub struct CheckpointBinding {
    pub(crate) selection: PublicationSelection,
    pub(crate) compatibility: CheckpointCompatibility,
    pub(crate) sink: Arc<dyn BoundarySink>,
    pub(crate) store: Arc<dyn StateBlobStore>,
}

impl CheckpointBinding {
    #[must_use]
    pub fn new(
        selection: PublicationSelection,
        compatibility: CheckpointCompatibility,
        sink: Arc<dyn BoundarySink>,
        store: Arc<dyn StateBlobStore>,
    ) -> Self {
        Self {
            selection,
            compatibility,
            sink,
            store,
        }
    }
}

#[derive(Clone, Default)]
pub(crate) struct BoundaryBindings {
    pub(crate) sink: Option<Arc<dyn BoundarySink>>,
    pub(crate) store: Option<Arc<dyn StateBlobStore>>,
    pub(crate) selection: Option<PublicationSelection>,
    pub(crate) compatibility: Option<CheckpointCompatibility>,
    pub(crate) restore: Option<Arc<dyn RestoreAuthority>>,
    pub(crate) active_codecs: Arc<[CapabilityId]>,
}

impl BoundaryBindings {
    pub(crate) fn preflight(
        &self,
        identity: &RunIdentity,
        config: &RunConfiguration,
    ) -> Result<(), SafeFailure> {
        if (config.has_required_boundaries() || config.deferred_tools()) && self.sink.is_none() {
            return Err(binding_failure(
                "checkpoint_sink_required",
                "Required checkpoint publication has no Host sink.",
            ));
        }
        if self
            .selection
            .as_ref()
            .map_or(self.sink.is_some(), |selection| {
                selection.scope != identity.history
                    || selection.writer_run != identity.run_id
                    || selection.writer_epoch == 0
                    || (selection.base_revision == 0) != selection.predecessor_cut_id.is_none()
                    || selection
                        .predecessor_cut_id
                        .as_ref()
                        .is_some_and(|id| id.as_str().is_empty())
            })
        {
            return Err(binding_failure(
                "checkpoint_selection_invalid",
                "Checkpoint publication requires a valid Host writer selection.",
            ));
        }
        if self
            .compatibility
            .as_ref()
            .map_or(self.sink.is_some(), |key| !key.valid())
        {
            return Err(binding_failure(
                "checkpoint_compatibility_invalid",
                "Checkpoint revisions must identify the definition and output contract.",
            ));
        }
        Ok(())
    }
}

pub(super) struct BoundaryDelivery {
    pub(super) handle: CheckpointHandle,
    sequence: u64,
    pub(super) blocked: bool,
}

impl BoundaryDelivery {
    pub(super) fn new(handle: CheckpointHandle) -> Self {
        Self {
            handle,
            sequence: 0,
            blocked: false,
        }
    }

    /// Sealing and Host publication never wait on a stream consumer.
    pub(super) async fn deliver(
        &mut self,
        run: &LiveRun,
        state: Box<HarnessState>,
        incorporated: Vec<InputKey>,
        observation_through: u64,
        claim: Option<DeferredClaim>,
    ) -> Result<Option<PublicationReceipt>, Box<CleanupIssue>> {
        let required = run.configuration.requires_boundary(state.frontier.kind())
            || claim.is_some()
            || (run.checkpoint.sink.is_some()
                && state.frontier.kind() == crate::checkpoint::BoundaryKind::ReadyForModel
                && state
                    .context
                    .as_ref()
                    .and_then(|context| context.recovery.as_ref())
                    .is_some_and(|scope| scope.lossy_consumed))
            || (state.deferred.is_some()
                && matches!(
                    state.frontier,
                    crate::checkpoint::Frontier::Waiting
                        | crate::checkpoint::Frontier::BeforeEffect { .. }
                ));
        self.sequence += 1;
        let result = Box::pin(self.offer(
            run,
            state,
            incorporated,
            observation_through,
            required,
            claim,
        ))
        .await;
        match result {
            Publication::Committed(receipt) => Ok(Some(receipt)),
            Publication::Unknown(failure) => {
                self.blocked |= required;
                Err(Box::new(issue(required, failure)))
            }
            Publication::Rejected(failure) => Err(Box::new(issue(required, failure))),
            Publication::Observed(_) => Err(Box::new(issue(
                true,
                state_failure("deferred_claim_observed"),
            ))),
            Publication::Declined if run.checkpoint.sink.is_none() && !required => Ok(None),
            Publication::Declined => Err(Box::new(issue(
                required,
                state_failure("checkpoint_declined"),
            ))),
        }
    }

    async fn offer(
        &self,
        run: &LiveRun,
        mut state: Box<HarnessState>,
        incorporated: Vec<InputKey>,
        observation_through: u64,
        required: bool,
        claim: Option<DeferredClaim>,
    ) -> Publication {
        let cut_id = CutId::new(uuid::Uuid::new_v4().to_string());
        let pin = blobs::pin_id(&cut_id);
        let bindings = &run.checkpoint;
        if bindings.sink.is_some()
            && matches!(
                state.history_evidence,
                Some(FrontierEvidence::ProviderSuspended { .. })
            )
            && state.usage.pricing_basis().is_none()
        {
            let result =
                Publication::Rejected(state_failure("checkpoint_pricing_revision_required"));
            self.handle
                .update(cut_id, CheckpointStatus::Settled(result.clone()));
            return result;
        }
        let store = bindings.store.as_deref();
        let local;
        let selection = if let Some(selection) = &bindings.selection {
            selection
        } else {
            local = PublicationSelection {
                scope: run.identity.history.clone(),
                writer_run: run.identity.run_id.clone(),
                predecessor_cut_id: None,
                base_revision: 0,
                writer_epoch: 1,
            };
            &local
        };
        let local_external =
            run.configuration.checkpoint_blobs == super::CheckpointBlobs::RequireStore;
        let externalize = bindings.sink.is_some() || local_external || has_child_blobs(&state);
        let deadline = Instant::now() + BOUNDARY_BUDGET;
        let seal = async {
            let refs = blobs::seal(
                &mut state,
                &pin,
                store,
                &bindings.active_codecs,
                externalize,
                local_external,
            )
            .await?;
            CheckpointCandidate::sealed(
                cut_id.clone(),
                selection,
                self.sequence,
                observation_through,
                *state,
                incorporated,
                refs,
            )
            .map(Arc::new)
            .map_err(SealError::Definite)
        };
        let cut = match timeout_at(deadline, seal).await {
            Ok(Ok(cut)) => cut,
            Ok(Err(SealError::Definite(failure))) => {
                let publication = Publication::Rejected(failure);
                self.handle
                    .update(cut_id, CheckpointStatus::Settled(publication.clone()));
                if externalize {
                    retire(store, &pin).await;
                }
                return publication;
            }
            Ok(Err(SealError::Unknown(failure))) => return self.unknown(cut_id, None, failure),
            Err(_) => {
                return self.unknown(
                    cut_id,
                    None,
                    state_failure("checkpoint_blob_outcome_unknown"),
                );
            }
        };
        let local_store = if bindings.sink.is_none() && externalize && !cut.refs().is_empty() {
            bindings.store.clone()
        } else {
            None
        };
        if let Some(previous) = self
            .handle
            .offered(&cut, bindings.sink.is_some(), local_store)
        {
            let _ = timeout_at(
                Instant::now() + BOUNDARY_BUDGET,
                self.handle.retire_local(&previous),
            )
            .await;
        }
        let Some(sink) = &bindings.sink else {
            // Local diagnostics are never represented as a Host receipt.
            return Publication::Declined;
        };
        self.publish(sink.as_ref(), cut, store, required, claim)
            .await
    }

    async fn publish(
        &self,
        sink: &dyn BoundarySink,
        cut: Arc<CheckpointCandidate>,
        store: Option<&dyn StateBlobStore>,
        required: bool,
        claim: Option<DeferredClaim>,
    ) -> Publication {
        let cut_id = cut.cut_id().clone();
        let publish = match claim {
            Some(claim) => sink.claim_deferred(cut.clone(), claim),
            None => sink.publish(cut.clone()),
        };
        let mut result = normalize(
            timeout_at(Instant::now() + BOUNDARY_BUDGET, publish)
                .await
                .ok(),
            &cut,
        );
        if required && matches!(result, Publication::Unknown(_)) {
            result = normalize(
                timeout_at(
                    Instant::now() + BOUNDARY_BUDGET,
                    sink.reconcile(cut.clone()),
                )
                .await
                .ok(),
                &cut,
            );
        }
        if let Publication::Unknown(failure) = result {
            return self.unknown(cut_id, Some(cut), failure);
        }
        if matches!(
            result,
            Publication::Declined | Publication::Rejected(_) | Publication::Observed(_)
        ) {
            retire(store, &blobs::pin_id(&cut_id)).await;
        }
        self.handle
            .update(cut_id, CheckpointStatus::Settled(result.clone()));
        result
    }

    fn unknown(
        &self,
        cut_id: CutId,
        cut: Option<Arc<CheckpointCandidate>>,
        failure: SafeFailure,
    ) -> Publication {
        self.handle.update(
            cut_id,
            CheckpointStatus::Uncertain {
                cut,
                failure: failure.clone(),
            },
        );
        Publication::Unknown(failure)
    }
}

fn issue(required: bool, failure: SafeFailure) -> CleanupIssue {
    CleanupIssue {
        owner: CapabilityId::new("owlagent.checkpoint"),
        required,
        failure,
    }
}

fn normalize(publication: Option<Publication>, cut: &CheckpointCandidate) -> Publication {
    match publication {
        Some(Publication::Committed(receipt)) if receipt.matches(cut) => {
            Publication::Committed(receipt)
        }
        Some(Publication::Declined) => Publication::Declined,
        Some(Publication::Observed(receipt)) => Publication::Observed(receipt),
        Some(Publication::Rejected(_)) => {
            Publication::Rejected(state_failure("checkpoint_rejected"))
        }
        _ => Publication::Unknown(state_failure("checkpoint_publication_unknown")),
    }
}

async fn retire(store: Option<&dyn StateBlobStore>, pin: &owlagent_storage::state::PinId) {
    if let Some(store) = store {
        let _ = timeout_at(Instant::now() + BOUNDARY_BUDGET, store.release_pin(pin)).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        AgentBuilder,
        checkpoint::{BoundaryKind, EffectFrontier, Frontier},
        composition::{ModelCostPolicy, OutputContract},
        run::{BindPlan, HostConfiguration, RunOverrides},
        testing::TestHost,
        tools::{
            AdmissionKey, EffectOwner, EffectTarget, ExecutionEntry, OperationEvidence,
            OrderingPolicy, ordering::ExecutionOwner,
        },
    };
    use owlagent_core::{
        CallKey, CanonicalHistory, FrontierEvidence, Message, ModelResponse, OccurrenceId,
        OperationId, ResponseId, ResponsePart, ResponseStatus, TargetOccurrence, ToolCallPart,
        UnansweredCall,
    };
    use owlagent_model::testing::TestModel;

    #[tokio::test]
    #[expect(
        clippy::too_many_lines,
        reason = "the single cut fixture spells out its complete history and ordering evidence"
    )]
    async fn effect_fixture_seals_exact_tool_occurrence_without_enabling_dispatch() {
        let host = TestHost::new(Arc::new(TestModel::new()));
        let definition = AgentBuilder::new("fixture")
            .output(OutputContract::text())
            .cost_policy(ModelCostPolicy::Disabled)
            .build()
            .unwrap();
        let bindings = host
            .checkpoint_bindings()
            .0
            .replace_host_configuration(HostConfiguration {
                required_boundaries: [BoundaryKind::BeforeEffect].into_iter().collect(),
                ..HostConfiguration::default()
            })
            .with_dependencies(());
        let plan = BindPlan::resolve(
            definition.definition().clone(),
            bindings,
            RunOverrides::default(),
        )
        .unwrap();
        let response_id = ResponseId::new("response");
        let key = CallKey {
            response_id: response_id.clone(),
            ordinal: 0,
        };
        let scope = plan.live.identity.history.clone();
        let history = CanonicalHistory {
            scope: scope.clone(),
            messages: vec![Message::Response(ModelResponse {
                status: ResponseStatus::Accepted,
                id: response_id.clone(),
                provider_response_id: None,
                parts: vec![ResponsePart::ToolCall(ToolCallPart {
                    key: key.clone(),
                    provider_call_id: None,
                    tool_name: "fixture".into(),
                    arguments: Some(owlagent_core::CallArguments::Json(serde_json::json!({}))),
                    annotations: std::collections::BTreeMap::new(),
                })],
                annotations: std::collections::BTreeMap::new(),
            })],
        };
        let owner = EffectOwner::Tool {
            occurrence: TargetOccurrence {
                call: key.clone(),
                path: vec![OccurrenceId::new("leaf")],
            },
            execution: None,
        };
        let target = EffectTarget {
            surface: "fixture".into(),
            provider: None,
            device: None,
            generation: None,
            session: None,
        };
        let operation = OperationId::new("operation");
        let mut state = HarnessState::new(
            history,
            plan.live.model.profile.clone(),
            Frontier::BeforeEffect {
                effect: Box::new(EffectFrontier {
                    owner: owner.clone(),
                    target: target.clone(),
                    method: "operate".into(),
                    operands: serde_json::json!({"operand": 1}).into(),
                    proposal: serde_json::json!("run").into(),
                    decision: serde_json::json!("allow").into(),
                    operation: operation.clone(),
                }),
            },
        );
        state.execution.high_water = 1;
        state.execution.entries.push(ExecutionEntry {
            admission: AdmissionKey {
                scope: scope.clone(),
                owner,
            },
            position: 1,
            producing_run: plan.live.identity.run_id.clone(),
            principal: plan.live.identity.principal.clone(),
            policy: OrderingPolicy::Independent,
            predecessors: Vec::new(),
            parent: None,
            execution: None,
            owner: ExecutionOwner::Foreground,
            foreground_done: false,
            receipt: None,
            operations: vec![OperationEvidence {
                target,
                operation: operation.clone(),
                disposition: None,
            }],
            resolution: None,
        });
        state.history_evidence = Some(FrontierEvidence::Interrupted {
            scope,
            response_id,
            completed_replies: Vec::new(),
            unanswered: vec![UnansweredCall {
                key,
                effect: None,
                operations: vec![operation],
            }],
        });
        let mut malformed = state.clone();
        let Frontier::BeforeEffect { effect } = &mut malformed.frontier else {
            unreachable!()
        };
        let EffectOwner::Tool { occurrence, .. } = &mut effect.owner else {
            unreachable!()
        };
        occurrence.call.ordinal = 1;
        assert!(malformed.validate(&[]).is_err());
        let mut delivery = BoundaryDelivery::new(CheckpointHandle::default());
        assert!(
            delivery
                .deliver(&plan.live, Box::new(state), Vec::new(), 8, None)
                .await
                .unwrap()
                .is_some()
        );
        let cut = delivery.handle.latest_candidate().unwrap();
        assert_eq!(cut.kind(), BoundaryKind::BeforeEffect);
        assert_eq!(cut.observation_through(), 8);
        assert_eq!(host.evidence().admissions.as_slice(), []);
    }
}
