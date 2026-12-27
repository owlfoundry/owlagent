use std::{
    collections::BTreeSet,
    sync::{Arc, Mutex},
    time::Duration,
};

use futures_util::StreamExt;
use owlagent_core::BoxFuture;
use owlagent_core::{
    CutId, EffectDisposition, ErrorKind, HistoryScope, InputId, InputKey, InputSource, LineageId,
    RunId, SafeFailure, ThreadId,
};
use owlagent_model::CancellationToken;
use owlagent_storage::state::StateBlobStore;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::mpsc;

use crate::{
    RunEvent,
    checkpoint::{
        CheckpointCandidate, CheckpointHandle, CheckpointStatus, PassiveChild, PortableState,
        Publication, PublicationSelection, RestoreRequest,
    },
    environment::{Action, MountId},
    failure,
    run::{
        EventHeader, RunBindings, RunDisposition, RunIdentity, RunMode, RunObservation,
        RunOverrides,
    },
};

use super::{AppliedContext, ChildEdge, DefinitionIdentity, ParentCall};

const EXTENSION: &str = "owlagent.inline_child";
const MAX_CHILDREN: usize = 128;
const CLEANUP: Duration = Duration::from_secs(5);

#[derive(Clone)]
pub struct BorrowEnvironment {
    pub mounts: BTreeSet<MountId>,
    pub default: Option<MountId>,
    pub actions: BTreeSet<Action>,
}

#[cfg(feature = "browser")]
#[derive(Clone)]
pub struct BorrowBrowser {
    pub key: String,
    pub targets: BTreeSet<String>,
    pub tools: BTreeSet<crate::browser::BrowserTool>,
}

#[derive(Default)]
#[non_exhaustive]
pub struct InlineResources {
    pub environment: Option<BorrowEnvironment>,
    #[cfg(feature = "browser")]
    pub browsers: Vec<BorrowBrowser>,
}

/// A trusted synchronous-in-the-turn approval. The decision's authority can
/// be checked again immediately before dispatch.
pub struct InlineApproval {
    pub decision_ref: String,
    pub current: Arc<dyn Fn() -> bool + Send + Sync>,
}

pub struct InlineApprovalRequest {
    pub identity: RunIdentity,
    pub occurrence: owlagent_core::TargetOccurrence,
    pub proposal: crate::tools::ApprovalProposal,
}

pub type InlineApprover =
    dyn Fn(InlineApprovalRequest) -> BoxFuture<'static, Option<InlineApproval>> + Send + Sync;

pub struct InlineInvocation {
    pub parent: ParentCall,
    pub edge: String,
    pub definition: DefinitionIdentity,
    pub authority: String,
    pub child: RunIdentity,
    pub previous: Option<Arc<CheckpointCandidate>>,
    pub previous_ref: Option<String>,
    pub previous_origin: Option<ParentCall>,
}

/// Supplies fresh child bindings. The harness replaces identity, mode, parent
/// configuration, cancellation and borrowed surfaces with its narrowed values.
/// `claim` must reconcile escaped effects before dispatch when resuming an older
/// cut, using the original invocation and its `CallKey`, effect target and operation.
/// An unresolved prior effect must keep the same frontier fenced.
pub trait InlineHost: Send + Sync {
    /// # Errors
    /// Rejects a child whose authored identity is not currently authorized.
    fn principal(&self, parent: &ParentCall, edge: &ChildEdge) -> Result<String, SafeFailure>;
    fn resources(&self, _invocation: &InlineInvocation) -> InlineResources {
        InlineResources::default()
    }
    fn claim(&self, invocation: &InlineInvocation) -> BoxFuture<'_, Result<(), SafeFailure>>;
    /// # Errors
    /// Rejects a child whose required resources cannot be bound.
    fn bind(&self, invocation: &InlineInvocation) -> Result<RunBindings<'static>, SafeFailure>;
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Stored {
    version: u32,
    edge: String,
    definition: DefinitionIdentity,
    reference: String,
    cut_id: CutId,
    run_id: RunId,
    predecessor: Option<CutId>,
    base_revision: u64,
    epoch: u64,
    sequence: u64,
    observations: u64,
    origin: ParentCall,
}

impl Stored {
    fn get(child: &PassiveChild) -> Option<Self> {
        serde_json::from_value::<Self>(child.state.extensions.get(EXTENSION)?.clone())
            .ok()
            .filter(|stored| stored.version == 1)
    }

    fn restore(&self, mut child: PassiveChild) -> Result<CheckpointCandidate, SafeFailure> {
        child.state.extensions.remove(EXTENSION);
        CheckpointCandidate::new(
            self.cut_id.clone(),
            &PublicationSelection {
                scope: child.state.history.scope.clone(),
                writer_run: self.run_id.clone(),
                predecessor_cut_id: self.predecessor.clone(),
                base_revision: self.base_revision,
                writer_epoch: self.epoch,
            },
            self.sequence,
            self.observations,
            child.state,
            child.incorporated_inputs,
        )
    }
}

#[derive(Default)]
struct Registry {
    children: Vec<PortableState>,
    claimed: BTreeSet<String>,
    pending_new: usize,
    pins: Vec<CutId>,
}

#[derive(Clone, Default)]
pub(crate) struct Children(Arc<Mutex<Registry>>);

impl Children {
    pub(crate) fn replace(&self, children: Vec<PortableState>) {
        self.lock().children = children;
    }
    pub(crate) fn snapshot(&self) -> Vec<PortableState> {
        self.lock().children.clone()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Registry> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn claim(&self, reference: Option<String>) -> Result<Claim, SafeFailure> {
        let mut registry = self.lock();
        if let Some(reference) = &reference {
            if !registry.claimed.insert(reference.clone()) {
                return Err(child_error("child_frontier_claimed"));
            }
        } else if registry.children.len() + registry.pending_new < MAX_CHILDREN {
            registry.pending_new += 1;
        } else {
            return Err(child_error("child_capacity"));
        }
        Ok(Claim {
            registry: self.clone(),
            reference,
        })
    }

    pub(crate) async fn release_pins(&self, parent: &CheckpointHandle) -> bool {
        if parent.latest_candidate().is_none_or(|cut| {
            if cut.kind() != crate::checkpoint::BoundaryKind::Terminal {
                return true;
            }
            !matches!(
                parent.status(cut.cut_id()),
                Some(
                    CheckpointStatus::Local | CheckpointStatus::Settled(Publication::Committed(_))
                )
            )
        }) {
            return self.lock().pins.is_empty();
        }
        let pins = std::mem::take(&mut self.lock().pins);
        let mut outstanding = Vec::new();
        for cut in pins {
            if parent.retire_local(&cut).await.is_err() {
                outstanding.push(cut);
            }
        }
        let settled = outstanding.is_empty();
        self.lock().pins = outstanding;
        settled
    }
}

struct Claim {
    registry: Children,
    reference: Option<String>,
}

impl Drop for Claim {
    fn drop(&mut self) {
        let mut registry = self.registry.lock();
        if let Some(reference) = &self.reference {
            registry.claimed.remove(reference);
        } else {
            registry.pending_new -= 1;
        }
    }
}

pub(crate) struct ChildEvent {
    pub(crate) header: EventHeader,
    pub(crate) observation: RunObservation,
}

pub(crate) struct InlineRun {
    pub(crate) host: Arc<dyn InlineHost>,
    pub(crate) children: Children,
    pub(crate) checkpoint: CheckpointHandle,
    pub(crate) events: mpsc::Sender<ChildEvent>,
    pub(crate) live: super::surface::InlineParent,
    #[cfg(feature = "otel")]
    pub(crate) otel: Option<InlineTrace>,
}

#[cfg(feature = "otel")]
pub(crate) struct InlineTrace {
    pub(crate) parent: Option<opentelemetry::trace::SpanContext>,
    pub(crate) ceiling: crate::otel::TraceContent,
    pub(crate) session_id: Option<Arc<str>>,
    pub(crate) user_id: Option<Arc<str>>,
}

impl InlineRun {
    async fn predecessor(
        &self,
        edge: &ChildEdge,
        reference: &str,
        store: Option<&dyn StateBlobStore>,
    ) -> Result<(usize, Stored, Arc<CheckpointCandidate>), SafeFailure> {
        for (index, value) in self.children.snapshot().iter().enumerate() {
            let child = PassiveChild::decode(value, store).await?;
            if let Some(stored) = Stored::get(&child).filter(|stored| stored.reference == reference)
            {
                if stored.edge != edge.name || stored.definition != edge.definition_identity() {
                    return Err(child_error("child_definition_mismatch"));
                }
                let cut = Arc::new(stored.restore(child)?);
                return Ok((index, stored, cut));
            }
        }
        Err(child_error("child_reference_stale"))
    }

    #[expect(
        clippy::too_many_lines,
        reason = "bind, drive and capture a single admitted inline child"
    )]
    pub(crate) async fn run(
        self,
        parent: ParentCall,
        edge: ChildEdge,
        context: AppliedContext,
        reference: Option<String>,
        cancel: CancellationToken,
    ) -> Result<Value, SafeFailure> {
        let _claim = self.children.claim(reference.clone())?;
        let store = self.live.checkpoint_store.as_deref();
        let previous = if let Some(reference) = &reference {
            Some(self.predecessor(&edge, reference, store).await?)
        } else {
            None
        };
        let scope = previous.as_ref().map_or_else(
            || HistoryScope {
                thread_id: ThreadId::new(fresh()),
                lineage_id: LineageId::new(fresh()),
            },
            |(_, _, cut)| cut.state().history.scope.clone(),
        );
        let child = RunIdentity {
            history: scope,
            run_id: RunId::new(fresh()),
            principal: self.host.principal(&parent, &edge)?,
        };
        let invocation = InlineInvocation {
            parent,
            edge: edge.name.clone(),
            definition: edge.definition_identity(),
            authority: edge.authority.clone(),
            child,
            previous: previous.as_ref().map(|(_, _, cut)| cut.clone()),
            previous_ref: reference,
            previous_origin: previous
                .as_ref()
                .map(|(_, stored, _)| stored.origin.clone()),
        };
        self.host.claim(&invocation).await?;
        if cancel.is_cancelled() {
            return Err(child_error("child_cancelled"));
        }
        let mut stream = self.stream(&invocation, &edge, context, &cancel)?;
        let mut drain = None;
        let mut started = false;
        let terminal = loop {
            let event = if let Some(deadline) = drain {
                tokio::time::timeout_at(deadline, stream.next())
                    .await
                    .map_err(|_| unknown_child_effect("child_drain_unknown"))?
            } else {
                tokio::select! {
                    biased;
                    () = cancel.cancelled() => {
                        drain = Some(tokio::time::Instant::now() + CLEANUP);
                        continue;
                    }
                    event = stream.next() => event,
                }
            };
            match event.ok_or_else(|| unknown_child_effect("child_stream_truncated"))? {
                RunEvent::Observation {
                    header,
                    observation,
                } => {
                    self.send(
                        ChildEvent {
                            header,
                            observation: if matches!(observation, RunObservation::RunStarted) {
                                started = true;
                                RunObservation::ChildStarted {
                                    name: edge.name.clone(),
                                }
                            } else {
                                observation
                            },
                        },
                        &cancel,
                        &mut drain,
                    )
                    .await?;
                }
                RunEvent::Result(event) => break event,
            }
        };
        let result = terminal.result;
        // Failed children can still own pins from an earlier complete local cut.
        self.children
            .lock()
            .pins
            .extend(self.checkpoint.adopt_local_pins(&result.checkpoint));
        self.send(
            ChildEvent {
                header: terminal.header,
                observation: if started {
                    RunObservation::ChildFinished {
                        disposition: result.outcome.disposition().clone(),
                        execution_obligations: result.execution_obligations.clone(),
                    }
                } else {
                    RunObservation::ChildPrestartFailed {
                        name: edge.name.clone(),
                        disposition: Box::new(result.outcome.disposition().clone()),
                        execution_obligations: result.execution_obligations.clone(),
                    }
                },
            },
            &cancel,
            &mut drain,
        )
        .await?;
        if let RunDisposition::Failed(error) = result.outcome.disposition()
            && error.effect == Some(EffectDisposition::UnknownEffect)
        {
            return Err(error.clone());
        }
        if !result.execution_obligations.is_empty() {
            return Err(unknown_child_effect("child_effect_unresolved"));
        }
        if !matches!(result.outcome.disposition(), RunDisposition::Completed)
            || result.deferred.is_some()
            || !result.outcome.cleanup_issues().is_empty()
            || result.unresolved_primary.is_some()
            || cancel.is_cancelled()
        {
            return Err(child_error("child_not_completed"));
        }
        let (cut, mut child) = result.checkpoint.capture_child(store).await?;
        let reference = fresh();
        let stored = Stored {
            version: 1,
            edge: edge.name,
            definition: invocation.definition,
            reference: reference.clone(),
            cut_id: cut.cut_id().clone(),
            run_id: cut.run_id().clone(),
            predecessor: cut.predecessor_cut_id().cloned(),
            base_revision: cut.base_revision(),
            epoch: cut.writer_epoch(),
            sequence: cut.boundary_seq(),
            observations: cut.observation_through(),
            origin: invocation.parent,
        };
        child.state.extensions.insert(
            EXTENSION.into(),
            serde_json::to_value(stored).map_err(|_| child_error("child_state_invalid"))?,
        );
        let child = child.encode()?;
        let mut registry = self.children.lock();
        if let Some((index, _, _)) = previous {
            registry.children[index] = child;
        } else {
            registry.children.push(child);
        }
        let output = result
            .public_view
            .filter(|value| crate::json_size::compact_bytes(value, 16 * 1024).is_some());
        Ok(json!({"inline_ref":reference,"output":output}))
    }

    #[cfg(feature = "otel")]
    fn inherit_trace(&self, bindings: &mut crate::run::RunBindings) {
        let config = &mut bindings.otel;
        config.lineage = crate::otel::Lineage::Inline(None);
        config.session_id = None;
        config.user_id = None;
        config.root_attributes.clear();
        if let Some(trace) = &self.otel {
            config.ceiling = Some(
                config
                    .ceiling
                    .map_or(trace.ceiling, |limit| limit.min(trace.ceiling)),
            );
            config.lineage = crate::otel::Lineage::Inline(trace.parent.clone());
            config.session_id.clone_from(&trace.session_id);
            config.user_id.clone_from(&trace.user_id);
        }
    }

    fn stream(
        &self,
        invocation: &InlineInvocation,
        edge: &ChildEdge,
        context: AppliedContext,
        cancel: &CancellationToken,
    ) -> Result<crate::RunStream<crate::composition::AcceptedOutput>, SafeFailure> {
        let resources = self.host.resources(invocation);
        let mut bindings = self.host.bind(invocation)?;
        #[cfg(feature = "otel")]
        self.inherit_trace(&mut bindings);
        bindings.identity = invocation.child.clone();
        bindings.cancellation = cancel.child_token();
        bindings.host.mode = RunMode::InlineChild;
        bindings.host.deferred_tools_supported = false;
        bindings.host.limits.intersect(&edge.limits);
        bindings.reporters = self.live.reporters.clone();
        match (&bindings.generation_admission, &self.live.generation) {
            // Distinct admission gates allocate distinct single-owner generation permits.
            // Neither may be silently dropped or asked to allocate an unused permit.
            (Some(child), Some(parent)) if !Arc::ptr_eq(child, parent) => {
                return Err(child_error("child_generation_admission_conflict"));
            }
            (None, parent) => bindings.generation_admission.clone_from(parent),
            _ => (),
        }
        bindings.execution.gate.clone_from(&self.live.effect_gate);
        bindings.execution.runtime = None;
        bindings
            .checkpoint
            .store
            .clone_from(&self.live.checkpoint_store);
        bindings.checkpoint.compatibility = Some(edge.compatibility.clone());
        bindings.environment = None;
        bindings.borrowed_environment = None;
        if let Some(grant) = resources.environment {
            let view = self
                .live
                .environment
                .as_ref()
                .ok_or_else(|| child_error("child_environment_unbound"))?
                .borrow(grant.mounts, grant.default, grant.actions)
                .map_err(|error| error.safe())?;
            bindings = bindings.with_borrowed_environment(view)?;
        }
        #[cfg(feature = "browser")]
        {
            bindings.browsers = None;
            if !resources.browsers.is_empty() {
                let catalog = self
                    .live
                    .browsers
                    .as_ref()
                    .ok_or_else(|| child_error("child_browser_unbound"))?;
                let mut narrowed = Vec::new();
                for grant in resources.browsers {
                    let parent = catalog
                        .select(Some(&grant.key))
                        .map_err(|_| child_error("child_browser_unbound"))?;
                    let mut binding = crate::browser::BrowserBinding::new(
                        grant.key,
                        parent.scope.delegate(grant.targets),
                    );
                    binding.supported_tools = Some(
                        grant
                            .tools
                            .into_iter()
                            .filter(|tool| parent.supports(*tool, false))
                            .collect(),
                    );
                    binding.human_control = parent.human_control.clone();
                    narrowed.push(binding);
                }
                bindings = bindings.with_browsers(
                    crate::browser::BrowserCatalog::new(narrowed, None)
                        .map_err(|_| child_error("child_browser_unbound"))?,
                );
            }
        }
        let bindings: RunBindings<'_> = bindings;
        let bindings = bindings.with_parent_configuration(&self.live.configuration);
        let overrides = RunOverrides {
            deferred_tools: Some(false),
            ..RunOverrides::default()
        };
        let input = context.into_input(InputKey {
            source: InputSource::new("owlagent.subagent"),
            input_id: InputId::new(fresh()),
        });
        let stream = if let Some(cut) = &invocation.previous {
            let mut restore = RestoreRequest::new(cut.clone());
            restore.input = Some(input);
            edge.definition
                .stream_erased_from(restore, bindings, overrides)
        } else {
            edge.definition.stream_erased(input, bindings, overrides)
        };
        Ok(stream)
    }

    async fn send(
        &self,
        event: ChildEvent,
        cancel: &CancellationToken,
        drain: &mut Option<tokio::time::Instant>,
    ) -> Result<(), SafeFailure> {
        let send = self.events.send(event);
        tokio::pin!(send);
        let deadline = if let Some(deadline) = *drain {
            deadline
        } else {
            tokio::select! {
                result = &mut send => {
                    return result.map_err(|_| unknown_child_effect("child_observation_unavailable"));
                }
                () = cancel.cancelled() => (),
            }
            *drain.insert(tokio::time::Instant::now() + CLEANUP)
        };
        tokio::time::timeout_at(deadline, send)
            .await
            .map_err(|_| unknown_child_effect("child_drain_unknown"))?
            .map_err(|_| unknown_child_effect("child_observation_unavailable"))
    }
}

pub(crate) fn child_error(code: &str) -> SafeFailure {
    failure(
        ErrorKind::ToolOrExecution,
        code,
        "The requested subagent operation did not complete.",
    )
}

pub(crate) fn unknown_child_effect(code: &str) -> SafeFailure {
    let mut failure = child_error(code);
    failure.effect = Some(EffectDisposition::UnknownEffect);
    failure
}

fn fresh() -> String {
    uuid::Uuid::new_v4().to_string()
}
