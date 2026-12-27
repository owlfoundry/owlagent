use std::{
    collections::{BTreeMap, BTreeSet, HashMap, HashSet},
    future::Future,
    sync::{Arc, Mutex, MutexGuard},
};

use owlagent_core::{
    CallDisposition, CallKey, CallReply, EffectDisposition, ErrorKind, ExecutionId, HistoryScope,
    OperationId, ResponseId, RunId, SafeFailure, TerminalEffectOutcome, ThreadId,
};
use serde::{Deserialize, Serialize};
use tokio::sync::watch;

use super::{
    AdmissionRequest, EffectEvidence, EffectOwner, EffectTarget, ExecutionStatus, Foreground,
    ReleaseReceipt,
};
use crate::{
    failure,
    run::{RunAuthority, RunIdentity, RunUse},
};

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AdmissionKey {
    pub scope: HistoryScope,
    /// Carries the original occurrence or native correlation, without a runtime-issued ID.
    pub owner: EffectOwner,
}

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct CatalogBlocker {
    pub(crate) admission: AdmissionKey,
    // A direct call can be reserved before the runtime assigns an execution ID.
    pub(crate) execution: Option<ExecutionId>,
    pub(crate) response: ResponseId,
}

/// A live runner's explicit dependency on a historical tool catalog occurrence.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct CatalogDependency {
    pub admission: AdmissionKey,
    pub execution: ExecutionId,
    pub response: ResponseId,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OrderingPolicy {
    Independent,
    BatchSequential,
    Barrier,
    Control,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum DependencyDecision {
    Resolve(EffectDisposition),
    ReleaseDependency { decision: String },
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OperationEvidence {
    pub target: EffectTarget,
    pub operation: OperationId,
    pub disposition: Option<EffectDisposition>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum ExecutionOwner {
    Foreground,
    Admitting,
    Runtime,
    AdmissionUnknown,
    Unowned,
    Settled,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExecutionEntry {
    pub admission: AdmissionKey,
    pub position: u64,
    pub producing_run: RunId,
    pub principal: String,
    pub policy: OrderingPolicy,
    pub predecessors: Vec<u64>,
    pub parent: Option<u64>,
    pub execution: Option<ExecutionId>,
    pub owner: ExecutionOwner,
    pub foreground_done: bool,
    pub receipt: Option<ReleaseReceipt>,
    pub operations: Vec<OperationEvidence>,
    pub resolution: Option<DependencyDecision>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExecutionState {
    pub high_water: u64,
    pub entries: Vec<ExecutionEntry>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ExecutionObligation {
    RetainedPending {
        admission: AdmissionKey,
        execution: ExecutionId,
    },
    AdmissionUnknown(AdmissionKey),
    UnownedUnknown(AdmissionKey),
}

#[derive(Clone, Copy)]
pub(crate) enum Reservation {
    New(u64),
    Existing(u64),
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub(crate) enum ObservedOwner {
    Pending,
    Done,
}

#[derive(Default)]
struct Ledger {
    revision: u64,
    state: ExecutionState,
    catalog: BTreeSet<CatalogDependency>,
    admissions: BTreeMap<AdmissionKey, AdmissionRequest>,
    replies: BTreeMap<u64, Arc<CallReply>>,
    // Cold-rebound owners publish completion into their original ledger, not this one.
    rebound: BTreeSet<u64>,
}

impl Ledger {
    fn advance_revision(&mut self) {
        self.revision = self
            .revision
            .checked_add(1)
            .expect("ordering revision exhausted");
    }
}

/// One ordering authority lives with the Host's Thread, not with an individual Run or writer.
/// No mutation of its admission graph or release facts holds a lock across I/O.
pub struct ThreadOrdering {
    thread: ThreadId,
    authority: Arc<RunAuthority>,
    ledger: Mutex<Ledger>,
    changed: watch::Sender<()>,
    writers: Mutex<WriterRegistry>,
}

type WriterRegistry = HashMap<
    (HistoryScope, crate::capability::CapabilityId),
    std::sync::Weak<dyn crate::capability::WriterFence>,
>;
impl ThreadOrdering {
    #[must_use]
    pub fn new(thread: ThreadId, authority: Arc<RunAuthority>) -> Self {
        Self {
            thread,
            authority,
            ledger: Mutex::default(),
            changed: watch::channel(()).0,
            writers: Mutex::default(),
        }
    }

    pub(crate) fn claim_writer(
        &self,
        scope: &HistoryScope,
        owner: &crate::capability::CapabilityId,
        writer: &Arc<dyn crate::capability::WriterFence>,
    ) {
        let mut writers = self.writers.lock().expect("writer registry");
        writers.retain(|_, old| old.strong_count() != 0);
        let previous = writers.insert((scope.clone(), owner.clone()), Arc::downgrade(writer));
        drop(writers);
        if let Some(old) = previous.and_then(|old| old.upgrade()) {
            old.fence_writer();
        }
    }

    pub(crate) fn thread(&self) -> &ThreadId {
        &self.thread
    }

    /// # Panics
    /// If a prior panic poisoned the Thread ordering state.
    #[must_use]
    pub fn snapshot(&self) -> ExecutionState {
        self.ledger.lock().expect("ordering lock").state.clone()
    }

    /// # Panics
    /// If a prior panic poisoned the Thread ordering state.
    #[must_use]
    pub fn catalog_dependencies(&self) -> Vec<CatalogDependency> {
        self.ledger
            .lock()
            .expect("ordering lock")
            .catalog
            .iter()
            .cloned()
            .collect()
    }

    /// Register a live runner's catalog dependency under the Thread ordering revision fence.
    ///
    /// # Panics
    /// If a prior panic poisoned the Thread ordering state.
    pub fn register_catalog_dependency(&self, dependency: CatalogDependency) -> bool {
        let mut ledger = self.write_ledger();
        let inserted = ledger.catalog.insert(dependency);
        drop(ledger);
        self.changed.send_replace(());
        inserted
    }

    /// Remove a live runner's catalog dependency under the Thread ordering revision fence.
    ///
    /// # Panics
    /// If a prior panic poisoned the Thread ordering state.
    pub fn remove_catalog_dependency(&self, dependency: &CatalogDependency) -> bool {
        let mut ledger = self.write_ledger();
        let removed = ledger.catalog.remove(dependency);
        drop(ledger);
        self.changed.send_replace(());
        removed
    }

    pub(crate) fn versioned_snapshot(&self) -> (u64, ExecutionState, Vec<CatalogDependency>) {
        let ledger = self.ledger.lock().expect("ordering lock");
        (
            ledger.revision,
            ledger.state.clone(),
            ledger.catalog.iter().cloned().collect(),
        )
    }

    pub(crate) fn if_revision<T>(&self, revision: u64, commit: impl FnOnce() -> T) -> Option<T> {
        let ledger = self.ledger.lock().expect("ordering lock");
        (ledger.revision == revision).then(commit)
    }

    fn write_ledger(&self) -> MutexGuard<'_, Ledger> {
        let mut ledger = self.ledger.lock().expect("ordering lock");
        ledger.advance_revision();
        ledger
    }

    /// Merge a validated checkpoint into Host state. Never replace newer observations or
    /// reconstruct a live owner from a serialized receipt.
    ///
    /// # Errors
    /// Returns an error if the cut has invalid or conflicting ordering references.
    ///
    /// # Panics
    /// If a prior panic poisoned the Thread ordering state.
    pub fn merge(&self, saved: ExecutionState) -> Result<(), SafeFailure> {
        if !saved.valid(&self.thread) {
            return Err(conflict());
        }
        let mut ledger = self.ledger.lock().expect("ordering lock");
        let new = ledger.state.validate_merge(&saved)?;
        ledger.advance_revision();
        let Ledger { state, rebound, .. } = &mut *ledger;
        if new == 0 {
            // A dominated cut can fill a missing receipt without replacing the live vector.
            let mut current = state.entries.iter_mut().peekable();
            for entry in saved.entries {
                while current
                    .peek()
                    .is_some_and(|known| known.position < entry.position)
                {
                    current.next();
                }
                current
                    .next()
                    .expect("validated overlapping entry")
                    .merge_receipt(entry);
            }
        } else {
            let mut merged = Vec::with_capacity(state.entries.len() + new);
            let mut current = std::mem::take(&mut state.entries).into_iter().peekable();
            for mut entry in saved.entries {
                while let Some(known) = current.next_if(|known| known.position < entry.position) {
                    merged.push(known);
                }
                if let Some(mut known) = current.next_if(|known| known.position == entry.position) {
                    known.merge_receipt(entry);
                    merged.push(known);
                    continue;
                }
                entry.owner = match entry.owner {
                    ExecutionOwner::Admitting
                    | ExecutionOwner::Runtime
                    | ExecutionOwner::AdmissionUnknown => ExecutionOwner::AdmissionUnknown,
                    ExecutionOwner::Foreground => ExecutionOwner::Unowned,
                    owner => owner,
                };
                for operation in &mut entry.operations {
                    if matches!(
                        operation.disposition,
                        None | Some(EffectDisposition::Dispatched)
                    ) {
                        operation.disposition = Some(EffectDisposition::UnknownEffect);
                    }
                }
                if entry.owner == ExecutionOwner::AdmissionUnknown && entry.runtime_root() {
                    rebound.insert(entry.position);
                }
                merged.push(entry);
            }
            merged.extend(current);
            state.entries = merged;
        }
        state.high_water = state.high_water.max(saved.high_water);
        drop(ledger);
        self.changed.send_replace(());
        Ok(())
    }

    /// Authoritatively resolve an operation, or explicitly release its dependency without
    /// changing effect evidence. This never makes an admission key eligible for replay.
    ///
    /// # Errors
    /// Rejects unauthorized, conflicting, or unsupported decisions.
    ///
    /// # Panics
    /// If a prior panic poisoned the Thread ordering state.
    pub fn decide(
        &self,
        caller: &RunIdentity,
        admission: &AdmissionKey,
        operation: &OperationId,
        decision: DependencyDecision,
    ) -> Result<(), SafeFailure> {
        if caller.history != admission.scope
            || caller.history.thread_id != self.thread
            || !(self.authority)(
                caller,
                RunUse::Reconcile {
                    admission,
                    operation,
                },
            )
        {
            return Err(conflict());
        }
        let mut ledger = self.write_ledger();
        let entry = ledger
            .state
            .entries
            .iter_mut()
            .find(|entry| &entry.admission == admission)
            .ok_or_else(conflict)?;
        let evidence = entry
            .operations
            .iter_mut()
            .find(|record| &record.operation == operation)
            .ok_or_else(conflict)?;
        match &decision {
            DependencyDecision::Resolve(proof) if settled(*proof) => {
                if evidence
                    .disposition
                    .is_some_and(|known| settled(known) && known != *proof)
                {
                    return Err(conflict());
                }
                evidence.disposition = Some(*proof);
                if matches!(entry.owner, ExecutionOwner::Unowned)
                    && entry
                        .operations
                        .iter()
                        .all(|operation| operation.disposition.is_some_and(settled))
                {
                    entry.owner = ExecutionOwner::Settled;
                    entry.foreground_done = true;
                }
                if entry.resolution.is_none() {
                    entry.resolution = Some(decision);
                }
            }
            DependencyDecision::ReleaseDependency { decision: reason }
                if !reason.is_empty()
                    && evidence.disposition == Some(EffectDisposition::UnknownEffect)
                    && entry
                        .resolution
                        .as_ref()
                        .is_none_or(|prior| prior == &decision) =>
            {
                entry.resolution.get_or_insert(decision);
            }
            _ => return Err(conflict()),
        }
        drop(ledger);
        self.changed.send_replace(());
        Ok(())
    }

    pub(crate) fn reserve(&self, admission: &AdmissionRequest) -> Result<Reservation, SafeFailure> {
        self.reserve_with_parent(admission, None)
    }

    pub(crate) fn reserve_with_parent(
        &self,
        admission: &AdmissionRequest,
        parent: Option<u64>,
    ) -> Result<Reservation, SafeFailure> {
        let key = &admission.key;
        if key.scope.thread_id != self.thread || !admission.effect.valid() {
            return Err(conflict());
        }
        let mut ledger = self.write_ledger();
        if let Some(entry) = ledger
            .state
            .entries
            .iter()
            .find(|entry| &entry.admission == key)
        {
            return Ok(Reservation::Existing(entry.position));
        }
        if ledger
            .state
            .entries
            .iter()
            .flat_map(|entry| &entry.operations)
            .any(|record| {
                record.target == admission.effect.target
                    && record.operation == admission.effect.operation
            })
        {
            return Err(conflict());
        }
        let position = ledger
            .state
            .high_water
            .checked_add(1)
            .ok_or_else(conflict)?;
        let execution = admission.effect.owner.execution().cloned();
        let parent = if let Some(position) = parent {
            Some(
                ledger
                    .state
                    .entry(position)
                    .filter(|entry| {
                        entry.parent.is_none()
                            && entry.execution == execution
                            && matches!(
                                entry.owner,
                                ExecutionOwner::Foreground | ExecutionOwner::Runtime
                            )
                            && entry.admission.scope == admission.key.scope
                            && entry.producing_run == admission.origin.run_id
                            && entry.principal == admission.origin.principal
                            && nested_under(key, &entry.admission)
                            && (admission.policy != OrderingPolicy::Barrier
                                || entry.policy == OrderingPolicy::Barrier)
                    })
                    .ok_or_else(conflict)?,
            )
        } else if let Some(execution) = &execution {
            Some(
                ledger
                    .state
                    .entries
                    .iter()
                    .find(|entry| {
                        entry.parent.is_none()
                            && entry.execution.as_ref() == Some(execution)
                            && entry.owner == ExecutionOwner::Runtime
                            && nested_under(key, &entry.admission)
                    })
                    .ok_or_else(conflict)?,
            )
        } else {
            None
        };
        let predecessors = if let Some(parent) = parent {
            // The parent already holds its place in the barrier graph. Waiting behind a
            // barrier that waits for the parent would deadlock the nested operation.
            parent.predecessors.clone()
        } else {
            ledger.state.predecessors(admission)
        };
        let parent = parent.map(|parent| parent.position);
        ledger.state.high_water = position;
        ledger.state.entries.push(ExecutionEntry {
            admission: key.clone(),
            position,
            producing_run: admission.origin.run_id.clone(),
            principal: admission.origin.principal.clone(),
            policy: admission.policy,
            predecessors,
            parent,
            execution,
            owner: ExecutionOwner::Foreground,
            foreground_done: false,
            receipt: None,
            operations: vec![OperationEvidence {
                target: admission.effect.target.clone(),
                operation: admission.effect.operation.clone(),
                disposition: None,
            }],
            resolution: None,
        });
        ledger.admissions.insert(key.clone(), admission.clone());
        Ok(Reservation::New(position))
    }

    /// Bind a live foreground browser reservation to its authorized target before the cut.
    #[cfg(feature = "browser")]
    pub(crate) fn bind_browser_intent(
        &self,
        position: u64,
        provisional: &super::effect::EffectFrontier,
        exact: &Arc<super::effect::EffectFrontier>,
    ) -> Result<(), SafeFailure> {
        if !exact.valid()
            || provisional.owner != exact.owner
            || provisional.operation != exact.operation
            || provisional.target.surface != exact.target.surface
            || provisional.method != exact.method
        {
            return Err(conflict());
        }
        let mut ledger = self.write_ledger();
        let entry = ledger.state.entry_mut(position).ok_or_else(conflict)?;
        if entry.owner != ExecutionOwner::Foreground
            || entry.foreground_done
            || entry.operations.len() != 1
            || entry.operations[0].disposition.is_some()
        {
            return Err(conflict());
        }
        let key = entry.admission.clone();
        let admission = ledger.admissions.get_mut(&key).ok_or_else(conflict)?;
        if admission.effect.as_ref() != provisional {
            return Err(conflict());
        }
        admission.effect = exact.clone();
        let entry = ledger
            .state
            .entry_mut(position)
            .expect("reserved browser entry");
        entry.operations[0].target = exact.target.clone();
        Ok(())
    }

    /// Called only after authorizing access to the original admission's immutable operands.
    pub(crate) fn verify_original(&self, admission: &AdmissionRequest) -> Result<(), SafeFailure> {
        let ledger = self.ledger.lock().expect("ordering lock");
        let original = ledger.admissions.get(&admission.key).ok_or_else(|| {
            failure(
                ErrorKind::ToolOrExecution,
                "execution_admission_unavailable",
                "The original immutable admission could not be verified.",
            )
        })?;
        if original.effect != admission.effect || original.policy != admission.policy {
            return Err(conflict());
        }
        Ok(())
    }

    pub(crate) async fn ready<F: Future<Output = ()>>(
        &self,
        position: u64,
        observe: impl Fn(ExecutionEntry) -> F,
    ) {
        tokio::select! {
            biased;
            () = self.wait_for_dependencies(position) => (),
            () = self.observe_rebound(position, observe) => unreachable!("observe until ready"),
        }
    }

    async fn wait_for_dependencies(&self, position: u64) {
        let mut changed = self.changed.subscribe();
        loop {
            let ready = {
                let ledger = self.ledger.lock().expect("ordering lock");
                let state = &ledger.state;
                let entry = state.entry(position).expect("reserved entry");
                entry.predecessors.is_empty()
                    || state.predecessors_done(entry, &state.dependencies())
            };
            if ready {
                return;
            }
            let _ = changed.changed().await;
        }
    }

    async fn observe_rebound<F: Future<Output = ()>>(
        &self,
        position: u64,
        observe: impl Fn(ExecutionEntry) -> F,
    ) {
        let mut changed = self.changed.subscribe();
        loop {
            let rebound = {
                let ledger = self.ledger.lock().expect("ordering lock");
                let state = &ledger.state;
                let waiting = state.entry(position).expect("reserved entry");
                ledger
                    .rebound
                    .range(..position)
                    .filter_map(|position| state.entry(*position))
                    .filter(|owner| {
                        owner.admission.scope == waiting.admission.scope && !owner.released()
                    })
                    .cloned()
                    .collect::<Vec<_>>()
            };
            if rebound.is_empty() {
                let _ = changed.changed().await;
            } else {
                // A completion can wake the dependency check while this observer is still
                // awaiting its operation evidence. Keep observing until the barrier can proceed.
                futures_util::future::join_all(rebound.into_iter().map(&observe)).await;
            }
        }
    }

    pub(crate) fn owner(&self, position: u64, owner: ExecutionOwner) {
        self.update(position, |entry| entry.owner = owner);
    }

    pub(crate) fn accept(&self, position: u64, execution: ExecutionId) {
        self.update(position, |entry| {
            entry.execution = Some(execution);
            entry.owner = ExecutionOwner::Runtime;
        });
    }

    /// Attach the verified, immutable Host admission to its restored ordering position.
    /// This does not restore a scope or authorize dispatch.
    ///
    /// # Errors
    /// Rejects an admission that conflicts with the restored record or its original operands.
    ///
    /// # Panics
    /// If a prior panic poisoned the Thread ordering state.
    pub fn restore_admission(&self, admission: AdmissionRequest) -> Result<(), SafeFailure> {
        let mut ledger = self.write_ledger();
        let entry = ledger
            .state
            .entries
            .iter()
            .find(|entry| entry.admission == admission.key)
            .ok_or_else(conflict)?;
        if !admission.effect.valid()
            || entry.policy != admission.policy
            || entry.producing_run != admission.origin.run_id
            || entry.principal != admission.origin.principal
            || entry.admission.scope != admission.origin.history
            || entry.admission.owner != admission.effect.owner.admission_owner()
            || !entry.operations.iter().any(|record| {
                record.operation == admission.effect.operation
                    && record.target == admission.effect.target
            })
        {
            return Err(conflict());
        }
        if let Some(original) = ledger.admissions.get(&admission.key) {
            if original != &admission {
                return Err(conflict());
            }
        } else {
            ledger.admissions.insert(admission.key.clone(), admission);
        }
        Ok(())
    }

    pub(crate) fn original(&self, key: &AdmissionKey) -> Option<AdmissionRequest> {
        self.ledger
            .lock()
            .expect("ordering lock")
            .admissions
            .get(key)
            .cloned()
    }

    pub(crate) fn lost_owner(&self, position: u64) {
        self.update(position, |entry| {
            for operation in &mut entry.operations {
                if !operation.disposition.is_some_and(settled) {
                    operation.disposition = Some(EffectDisposition::UnknownEffect);
                }
            }
            entry.foreground_done = true;
            entry.owner = if entry
                .operations
                .iter()
                .all(|operation| operation.disposition.is_some_and(settled))
            {
                ExecutionOwner::Settled
            } else {
                ExecutionOwner::Unowned
            };
        });
    }

    /// The runtime's foreground decision is independent of its eventual effect evidence.
    pub(crate) fn remember_foreground(
        &self,
        position: u64,
        execution: &ExecutionId,
        decision: Foreground,
    ) {
        let mut ledger = self.write_ledger();
        let Ledger { state, replies, .. } = &mut *ledger;
        let entry = state.entry_mut(position).expect("reserved entry");
        if !entry.runtime_root()
            || entry.execution.as_ref() != Some(execution)
            || entry.receipt.is_some()
            || replies.contains_key(&position)
        {
            return;
        }
        match decision {
            Foreground::Released(receipt) if &receipt.execution == execution => {
                entry.receipt = Some(receipt);
                entry.foreground_done = true;
                drop(ledger);
                self.changed.send_replace(());
            }
            Foreground::Ready(reply) if entry.admission.owner.call() == Some(reply.call()) => {
                replies.insert(position, reply);
            }
            _ => (),
        }
    }

    pub(crate) fn record(
        &self,
        position: u64,
        operation: &OperationId,
        evidence: &EffectEvidence,
        live_owner: bool,
    ) {
        let mut ledger = self.write_ledger();
        let entry = ledger.state.entry_mut(position).expect("reserved entry");
        let record = entry
            .operations
            .iter_mut()
            .find(|record| &record.operation == operation)
            .expect("reserved operation");
        if record
            .disposition
            .is_some_and(|known| settled(known) && known != evidence.disposition)
        {
            return;
        }
        record.disposition = Some(evidence.disposition);
        entry.remember_external_acceptance(evidence);
        if !live_owner {
            entry.foreground_done = true;
        }
        if !live_owner && !matches!(entry.owner, ExecutionOwner::AdmissionUnknown) {
            entry.owner = if settled(evidence.disposition) {
                ExecutionOwner::Settled
            } else {
                ExecutionOwner::Unowned
            };
        }
        // A transferred task reports effect evidence, not its record's foreground decision.
        if let Some(reply) = &evidence.reply
            && !entry.runtime_root()
        {
            ledger
                .replies
                .entry(position)
                .or_insert_with(|| reply.clone());
        }
        drop(ledger);
        self.changed.send_replace(());
    }

    /// Remember a positively reconciled admission without inferring liveness or completion.
    pub(crate) fn rebind(&self, position: u64, execution: ExecutionId) -> Option<ExecutionEntry> {
        let mut ledger = self.write_ledger();
        let entry = ledger.state.entry_mut(position).expect("merged entry");
        if entry.execution.as_ref() == Some(&execution) {
            return Some(entry.clone());
        }
        if entry.owner != ExecutionOwner::AdmissionUnknown
            || entry.execution.is_some()
            || entry.parent.is_some()
        {
            return None;
        }
        entry.execution = Some(execution);
        let entry = entry.clone();
        ledger.rebound.insert(position);
        drop(ledger);
        self.changed.send_replace(());
        Some(entry)
    }

    /// Commit an asynchronous observation only while it still addresses the same owner.
    pub(crate) fn recover(
        &self,
        expected: &ExecutionEntry,
        owner: ObservedOwner,
        evidence: Option<(EffectTarget, OperationId, EffectEvidence)>,
    ) -> Option<ExecutionEntry> {
        let mut ledger = self.write_ledger();
        let Ledger {
            state,
            replies,
            rebound,
            ..
        } = &mut *ledger;
        let entry = state.entry_mut(expected.position).expect("merged entry");
        if entry.owner != expected.owner
            || entry.execution != expected.execution
            || matches!(
                entry.owner,
                ExecutionOwner::Foreground | ExecutionOwner::Admitting
            )
        {
            return None;
        }
        let mut changed = false;
        if let Some((target, operation, evidence)) = evidence
            && let Some(record) = entry
                .operations
                .iter_mut()
                .find(|record| record.target == target && record.operation == operation)
            && record
                .disposition
                .is_none_or(|known| !settled(known) || known == evidence.disposition)
        {
            changed |= record.disposition != Some(evidence.disposition);
            record.disposition = Some(evidence.disposition);
            changed |= entry.remember_external_acceptance(&evidence);
            if !entry.runtime_root()
                && let Some(reply) = evidence.reply
                && let std::collections::btree_map::Entry::Vacant(slot) =
                    replies.entry(entry.position)
            {
                slot.insert(reply);
                changed = true;
            }
        }
        match owner {
            ObservedOwner::Pending if entry.owner == ExecutionOwner::AdmissionUnknown => {
                entry.owner = ExecutionOwner::Runtime;
                changed = true;
            }
            ObservedOwner::Done => {
                rebound.remove(&entry.position);
                let owner = if entry
                    .operations
                    .iter()
                    .all(|record| record.disposition.is_some_and(settled))
                {
                    ExecutionOwner::Settled
                } else {
                    ExecutionOwner::Unowned
                };
                changed |= !entry.foreground_done || entry.owner != owner;
                entry.foreground_done = true;
                entry.owner = owner;
            }
            ObservedOwner::Pending => (),
        }
        let entry = entry.clone();
        drop(ledger);
        if changed {
            self.changed.send_replace(());
        }
        Some(entry)
    }

    pub(crate) fn entries_for_call(
        &self,
        scope: &HistoryScope,
        call: &CallKey,
    ) -> Vec<ExecutionEntry> {
        self.ledger
            .lock()
            .expect("ordering lock")
            .state
            .entries
            .iter()
            .filter(|entry| {
                &entry.admission.scope == scope && entry.admission.owner.call() == Some(call)
            })
            .cloned()
            .collect()
    }

    pub(crate) fn entry(&self, position: u64) -> ExecutionEntry {
        self.ledger
            .lock()
            .expect("ordering lock")
            .state
            .entry(position)
            .expect("reserved entry")
            .clone()
    }

    pub(crate) fn foreground_decision(
        &self,
        position: u64,
    ) -> (Option<ReleaseReceipt>, Option<Arc<CallReply>>) {
        let ledger = self.ledger.lock().expect("ordering lock");
        let receipt = ledger
            .state
            .entry(position)
            .expect("reserved entry")
            .receipt
            .clone();
        (receipt, ledger.replies.get(&position).cloned())
    }

    pub(crate) fn obligations(&self) -> Vec<ExecutionObligation> {
        self.ledger
            .lock()
            .expect("ordering lock")
            .state
            .obligations()
    }

    fn update(&self, position: u64, update: impl FnOnce(&mut ExecutionEntry)) {
        let mut ledger = self.write_ledger();
        update(ledger.state.entry_mut(position).expect("reserved entry"));
        drop(ledger);
        self.changed.send_replace(());
    }
}

impl ExecutionState {
    pub(crate) fn catalog_blockers(
        &self,
        scope: &HistoryScope,
        responses: &BTreeSet<ResponseId>,
        dependencies: &[CatalogDependency],
    ) -> BTreeSet<CatalogBlocker> {
        let mut blockers = BTreeSet::new();
        for entry in self.entries.iter().filter(|entry| {
            entry.admission.scope == *scope && entry.owner != ExecutionOwner::Settled
        }) {
            let own = entry.admission.owner.call().map(|call| &call.response_id);
            let reported = dependencies.iter().filter_map(|dependency| {
                (dependency.admission == entry.admission
                    && entry.execution.as_ref() == Some(&dependency.execution))
                .then_some(&dependency.response)
            });
            blockers.extend(
                own.into_iter()
                    .chain(reported)
                    .filter(|response| responses.contains(*response))
                    .map(|response| CatalogBlocker {
                        admission: entry.admission.clone(),
                        execution: entry.execution.clone(),
                        response: response.clone(),
                    }),
            );
        }
        blockers
    }

    pub(crate) fn settled_catalog_blocker(&self, blocker: &CatalogBlocker) -> bool {
        self.entries.iter().any(|entry| {
            entry.admission == blocker.admission
                && blocker
                    .execution
                    .as_ref()
                    .is_none_or(|execution| entry.execution.as_ref() == Some(execution))
                && entry.owner == ExecutionOwner::Settled
        })
    }

    pub(crate) fn complete_for_fork(&self) -> bool {
        self.entries
            .iter()
            .all(|entry| entry.owner == ExecutionOwner::Settled)
            && self.dependencies().values().all(|complete| *complete)
    }

    fn position_index(&self, position: u64) -> Option<usize> {
        self.entries
            .binary_search_by_key(&position, |entry| entry.position)
            .ok()
    }

    pub(crate) fn entry(&self, position: u64) -> Option<&ExecutionEntry> {
        self.position_index(position)
            .map(|index| &self.entries[index])
    }

    fn entry_mut(&mut self, position: u64) -> Option<&mut ExecutionEntry> {
        self.position_index(position)
            .map(|index| &mut self.entries[index])
    }

    fn validate_merge(&self, saved: &Self) -> Result<usize, SafeFailure> {
        let keys: HashSet<_> = self.entries.iter().map(|entry| &entry.admission).collect();
        let operations: HashMap<_, _> = self
            .entries
            .iter()
            .flat_map(|entry| {
                entry
                    .operations
                    .iter()
                    .map(move |record| ((&record.target, &record.operation), entry.position))
            })
            .collect();
        let mut current = self.entries.iter().peekable();
        let mut new = 0;
        for entry in &saved.entries {
            while current
                .next_if(|known| known.position < entry.position)
                .is_some()
            {}
            if let Some(known) = current.next_if(|known| known.position == entry.position) {
                if known.admission != entry.admission
                    || known.producing_run != entry.producing_run
                    || known.principal != entry.principal
                    || known.policy != entry.policy
                    || known.parent != entry.parent
                    || (entry.execution.is_some() && known.execution != entry.execution)
                    || known.predecessors != entry.predecessors
                    || (known.receipt.is_some()
                        && entry.receipt.is_some()
                        && known.receipt != entry.receipt)
                    || entry.operations.iter().any(|record| {
                        operations.get(&(&record.target, &record.operation))
                            != Some(&entry.position)
                    })
                {
                    return Err(conflict());
                }
            } else {
                if keys.contains(&entry.admission)
                    || entry
                        .operations
                        .iter()
                        .any(|record| operations.contains_key(&(&record.target, &record.operation)))
                {
                    return Err(conflict());
                }
                new += 1;
            }
        }
        Ok(new)
    }

    pub(crate) fn valid(&self, thread: &ThreadId) -> bool {
        let mut keys = BTreeSet::new();
        let mut prior = BTreeSet::new();
        let mut operations = BTreeSet::new();
        self.entries.iter().all(|entry| {
            entry.position != 0
                && entry.position <= self.high_water
                && prior.last().is_none_or(|last| *last < entry.position)
                && entry.admission.scope.thread_id == *thread
                && !entry.admission.scope.lineage_id.as_str().is_empty()
                && entry.admission.owner.valid()
                && entry.admission.owner.execution().is_none()
                && !entry.producing_run.as_str().is_empty()
                && !entry.principal.is_empty()
                && keys.insert(&entry.admission)
                && entry.predecessors.windows(2).all(|pair| pair[0] < pair[1])
                && entry
                    .predecessors
                    .iter()
                    .all(|position| prior.contains(position))
                && entry.parent.is_none_or(|position| {
                    prior.contains(&position)
                        && self.entry(position).is_some_and(|parent| {
                            parent.parent.is_none()
                                && entry.execution == parent.execution
                                && (entry.execution.is_some()
                                    || (entry.producing_run == parent.producing_run
                                        && entry.principal == parent.principal
                                        && (entry.policy != OrderingPolicy::Barrier
                                            || parent.policy == OrderingPolicy::Barrier)))
                                && nested_under(&entry.admission, &parent.admission)
                                && entry.predecessors == parent.predecessors
                        })
                })
                && prior.insert(entry.position)
                && entry
                    .execution
                    .as_ref()
                    .is_none_or(|id| !id.as_str().is_empty())
                && (entry.owner != ExecutionOwner::Runtime || entry.execution.is_some())
                && !entry.operations.is_empty()
                && entry.operations.iter().all(|record| {
                    !record.operation.as_str().is_empty()
                        && !record.target.surface.is_empty()
                        && operations.insert((&record.target, &record.operation))
                })
                && entry.receipt.as_ref().is_none_or(|receipt| {
                    entry.foreground_done
                        && entry.parent.is_none()
                        && entry.execution.as_ref() == Some(&receipt.execution)
                        && matches!(
                            receipt.status_at_release,
                            ExecutionStatus::Queued | ExecutionStatus::Running
                        )
                })
                && (entry.owner != ExecutionOwner::Settled
                    || (entry.foreground_done
                        && entry
                            .operations
                            .iter()
                            .all(|operation| operation.disposition.is_some_and(settled))))
                && match &entry.resolution {
                    None => true,
                    Some(DependencyDecision::Resolve(proof)) => {
                        settled(*proof)
                            && entry
                                .operations
                                .iter()
                                .any(|record| record.disposition == Some(*proof))
                    }
                    Some(DependencyDecision::ReleaseDependency { decision }) => {
                        !decision.is_empty()
                            && entry
                                .operations
                                .iter()
                                .any(|record| record.disposition.is_some())
                    }
                }
        })
    }

    fn predecessors(&self, admission: &AdmissionRequest) -> Vec<u64> {
        if admission.policy == OrderingPolicy::Control
            || matches!(admission.key.owner, EffectOwner::External { .. })
        {
            return Vec::new();
        }
        let needs_graph = admission.policy == OrderingPolicy::Barrier
            || self
                .entries
                .iter()
                .any(|entry| entry.policy == OrderingPolicy::Barrier);
        let complete = needs_graph.then(|| self.dependencies());
        self.entries
            .iter()
            .filter_map(|entry| {
                let completion_edge = (entry.policy == OrderingPolicy::Barrier
                    || admission.policy == OrderingPolicy::Barrier)
                    && entry.policy != OrderingPolicy::Control
                    && !matches!(entry.admission.owner, EffectOwner::External { .. });
                let needs_foreground = admission.policy == OrderingPolicy::BatchSequential
                    && entry.parent.is_none()
                    && admission.key.scope == entry.admission.scope
                    && admission
                        .key
                        .owner
                        .call()
                        .zip(entry.admission.owner.call())
                        .is_some_and(|(left, right)| left.response_id == right.response_id)
                    && !entry.foreground_released();
                (needs_foreground
                    || (completion_edge
                        && complete.as_ref().is_some_and(|done| !done[&entry.position])))
                .then_some(entry.position)
            })
            .collect()
    }

    fn predecessors_done(&self, entry: &ExecutionEntry, completed: &BTreeMap<u64, bool>) -> bool {
        entry.predecessors.iter().all(|position| {
            let predecessor = self.entry(*position).expect("validated predecessor");
            if entry.policy == OrderingPolicy::Barrier
                || predecessor.policy == OrderingPolicy::Barrier
            {
                completed[position]
            } else {
                predecessor.foreground_released()
            }
        })
    }

    fn dependencies(&self) -> BTreeMap<u64, bool> {
        let blocked_parents: BTreeSet<_> = self
            .entries
            .iter()
            .filter(|entry| !entry.operation_done())
            .filter_map(|entry| entry.parent)
            .collect();
        let mut done = BTreeMap::new();
        for entry in &self.entries {
            let complete = entry.operation_done()
                && !blocked_parents.contains(&entry.position)
                && (entry.policy != OrderingPolicy::Barrier
                    || self.predecessors_done(entry, &done));
            done.insert(entry.position, complete);
        }
        done
    }

    #[must_use]
    pub fn obligations(&self) -> Vec<ExecutionObligation> {
        self.entries
            .iter()
            .filter_map(|entry| match &entry.owner {
                ExecutionOwner::Runtime => {
                    entry
                        .execution
                        .clone()
                        .map(|execution| ExecutionObligation::RetainedPending {
                            admission: entry.admission.clone(),
                            execution,
                        })
                }
                ExecutionOwner::Admitting | ExecutionOwner::AdmissionUnknown => Some(
                    ExecutionObligation::AdmissionUnknown(entry.admission.clone()),
                ),
                ExecutionOwner::Unowned => {
                    Some(ExecutionObligation::UnownedUnknown(entry.admission.clone()))
                }
                _ => None,
            })
            .collect()
    }
}

impl ExecutionEntry {
    fn merge_receipt(&mut self, saved: Self) {
        if self.receipt.is_none() && saved.receipt.is_some() {
            self.receipt = saved.receipt;
            self.foreground_done = true;
        }
    }

    fn runtime_root(&self) -> bool {
        self.parent.is_none()
            && self.execution.is_some()
            && matches!(self.admission.owner, EffectOwner::Tool { .. })
    }

    fn remember_external_acceptance(&mut self, evidence: &EffectEvidence) -> bool {
        if self.execution.is_none()
            && matches!(self.admission.owner, EffectOwner::External { .. })
            && evidence.disposition
                == (EffectDisposition::Terminal {
                    outcome: TerminalEffectOutcome::Succeeded,
                })
            && let Some(CallReply::Return(reply)) = evidence.reply.as_deref()
            && Some(&reply.call) == self.admission.owner.call()
            && let CallDisposition::Retained { execution_id } = &reply.disposition
            && !execution_id.as_str().is_empty()
        {
            self.execution = Some(execution_id.clone());
            return true;
        }
        false
    }

    fn operation_done(&self) -> bool {
        self.owner == ExecutionOwner::Settled || self.released()
    }

    fn foreground_released(&self) -> bool {
        self.receipt.is_some()
            || self.released()
            || (self.foreground_done
                && !matches!(
                    self.owner,
                    ExecutionOwner::AdmissionUnknown | ExecutionOwner::Unowned
                ))
    }

    fn released(&self) -> bool {
        matches!(
            self.resolution,
            Some(DependencyDecision::ReleaseDependency { .. })
        )
    }
}

fn nested_under(child: &AdmissionKey, parent: &AdmissionKey) -> bool {
    let (
        EffectOwner::Tool {
            occurrence: child_occurrence,
            ..
        },
        EffectOwner::Tool {
            occurrence: parent_occurrence,
            ..
        },
    ) = (&child.owner, &parent.owner)
    else {
        return false;
    };
    child.scope == parent.scope
        && child_occurrence.call == parent_occurrence.call
        && child_occurrence.path.len() > parent_occurrence.path.len()
        && child_occurrence.path.starts_with(&parent_occurrence.path)
}

pub(crate) fn settled(effect: EffectDisposition) -> bool {
    matches!(
        effect,
        EffectDisposition::NotDispatched | EffectDisposition::Terminal { .. }
    )
}

fn conflict() -> SafeFailure {
    failure(
        ErrorKind::ToolOrExecution,
        "execution_admission_conflict",
        "The execution correlation or ordering record conflicts with the original admission.",
    )
}
