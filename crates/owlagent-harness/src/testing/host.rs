use std::{
    collections::BTreeMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
};

use owlagent_core::BoxFuture;
use owlagent_core::{
    ErrorKind, FrontierEvidence, HistoryScope, LineageId, ModelCallId, ModelUsageRecord,
    PrivateNetworkAccess, RunId, SafeFailure, ThreadId, UsageId, UsageScope, UsageSnapshot,
};
use owlagent_model::{
    AdmittedGeneration, BudgetDisposition, CancellationToken, GenerationAdmission,
    GenerationAdmissionRequest, Model, PendingGeneration, RequestBudget,
};
use tokio::sync::Notify;

use crate::{
    checkpoint::{
        BoundarySink, CheckpointCandidate, CheckpointCompatibility, ContinuationBinding,
        DeferredClaim, Publication, PublicationSelection, ReattachedGeneration, RestoreAuthority,
        RestoreRequest,
    },
    failure,
    run::{EgressPolicy, ModelBinding, RunBindings, RunIdentity},
    usage::{UsageAck, UsageDeltaReporter, UsageSnapshotReporter, usage_resume_required},
};

/// Reporter selection for an isolated test Host's bindings.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum TestReporting {
    None,
    Full,
    #[default]
    Delta,
    Both,
}

/// Observable Host-side settlement. No display consumption is needed to update this evidence.
#[derive(Clone, Debug, Default)]
pub struct TestHostEvidence {
    pub admissions: Vec<GenerationAdmissionRequest>,
    pub holds: BTreeMap<ModelCallId, BudgetDisposition>,
    pub abandoned: Vec<PendingGeneration>,
    pub offers: Vec<UsageAck>,
    pub snapshots: BTreeMap<UsageId, UsageSnapshot>,
    pub writers: BTreeMap<UsageId, RunId>,
    confirmed: Vec<UsageAck>,
    obligations: BTreeMap<ModelCallId, owlagent_model::GenerationBinding>,
    pub settlements: Vec<(ModelCallId, BudgetDisposition)>,
}

#[derive(Default)]
struct HostState {
    evidence: Mutex<TestHostEvidence>,
    reject: AtomicBool,
    fail_finish: AtomicBool,
    lose_ack: AtomicBool,
    pause_report: AtomicBool,
    pause_admit: AtomicBool,
    reports: AtomicUsize,
    report_arrived: Notify,
    admit_release: Notify,
    report_release: Notify,
}

/// Fresh binding factory with in-memory admissions, holds and durable usage acknowledgements.
#[derive(Clone)]
pub struct TestHost {
    model: Arc<dyn Fn() -> ModelBinding<'static> + Send + Sync>,
    state: Arc<HostState>,
    reporting: TestReporting,
    private_network_access: Option<PrivateNetworkAccess>,
    checkpoints: Arc<super::TestCheckpoints>,
    execution: Option<(Arc<super::TestExecution>, bool)>,
}

impl TestHost {
    #[must_use]
    pub fn new(model: Arc<dyn Model>) -> Self {
        Self::from_binding(move || ModelBinding::new(model.clone(), EgressPolicy::LocalOnly))
    }

    #[must_use]
    pub fn from_binding(model: impl Fn() -> ModelBinding<'static> + Send + Sync + 'static) -> Self {
        Self {
            model: Arc::new(model),
            state: Arc::new(HostState::default()),
            reporting: TestReporting::default(),
            private_network_access: None,
            checkpoints: Arc::new(super::TestCheckpoints::default()),
            execution: None,
        }
    }

    #[must_use]
    pub const fn with_reporting(mut self, reporting: TestReporting) -> Self {
        self.reporting = reporting;
        self
    }

    #[must_use]
    pub fn with_execution(mut self, execution: Arc<super::TestExecution>, retained: bool) -> Self {
        self.execution = Some((execution, retained));
        self
    }

    /// Explicitly permit local transport for a fixture that owns its network targets.
    #[must_use]
    pub fn with_local_network(mut self) -> Self {
        self.private_network_access = Some(PrivateNetworkAccess::AllowLocal);
        self
    }

    /// Every call allocates an independent Run identity and Host cancellation token.
    #[must_use]
    pub fn bindings(&self) -> (RunBindings<'static>, CancellationToken) {
        let id = uuid::Uuid::new_v4().to_string();
        let identity = RunIdentity {
            history: HistoryScope {
                thread_id: ThreadId::new(&id),
                lineage_id: LineageId::new(&id),
            },
            run_id: RunId::new(id),
            principal: "test-host".into(),
        };
        self.bind_identity(identity)
    }

    /// Fresh Run in an existing test Thread, without selecting another checkpoint writer.
    #[must_use]
    pub fn thread_bindings(
        &self,
        scope: &HistoryScope,
    ) -> (RunBindings<'static>, CancellationToken) {
        self.bind_identity(RunIdentity {
            history: scope.clone(),
            run_id: RunId::new(uuid::Uuid::new_v4().to_string()),
            principal: "test-host".into(),
        })
    }

    fn bind_identity(&self, identity: RunIdentity) -> (RunBindings<'static>, CancellationToken) {
        let token = CancellationToken::new();
        let mut bindings = RunBindings::new(
            identity,
            (self.model)(),
            Arc::new(|_, _| true),
            token.clone(),
        )
        .with_generation_admission(Arc::new(self.clone()));
        if matches!(self.reporting, TestReporting::Delta | TestReporting::Both) {
            bindings = bindings.with_usage_delta_reporter(self.state.clone());
        }
        if matches!(self.reporting, TestReporting::Full | TestReporting::Both) {
            bindings = bindings.with_usage_snapshot_reporter(self.state.clone());
        }
        if let Some((execution, retained)) = &self.execution {
            bindings = execution.attach(bindings, *retained);
        }
        bindings.host.limits.private_network_access = self.private_network_access;
        (bindings, token)
    }

    /// Bind a different adapter while retaining the same test Host state.
    #[must_use]
    pub fn with_model(mut self, model: Arc<dyn Model>) -> Self {
        self.model = Arc::new(move || ModelBinding::new(model.clone(), EgressPolicy::LocalOnly));
        self
    }

    #[must_use]
    pub fn checkpoints(&self) -> Arc<super::TestCheckpoints> {
        self.checkpoints.clone()
    }

    /// # Panics
    /// If a generated fixture lineage already exists.
    #[must_use]
    pub fn checkpoint_bindings(&self) -> (RunBindings<'static>, CancellationToken) {
        let (bindings, token) = self.bindings();
        let selection = self
            .checkpoints
            .select(&bindings.identity, None)
            .expect("fresh lineage");
        (self.attach_checkpoints(bindings, selection), token)
    }

    /// Select a fresh Host writer for a detached fixture or fork target.
    ///
    /// # Errors
    /// Rejects a scope that already has a selected writer.
    pub fn initial_checkpoint_selection(
        &self,
        scope: &HistoryScope,
    ) -> Result<PublicationSelection, SafeFailure> {
        let (bindings, _) = self.thread_bindings(scope);
        self.checkpoints.select(&bindings.identity, None)
    }

    /// Authorize fixture operations with an explicit current policy.
    #[must_use]
    pub fn authorize_bindings(
        mut bindings: RunBindings<'static>,
        authority: Arc<crate::run::RunAuthority>,
    ) -> RunBindings<'static> {
        bindings.authority = authority;
        bindings
    }

    /// # Errors
    /// Rejects a predecessor that is no longer the authoritative selected cut.
    pub fn successor_bindings(
        &self,
        predecessor: &CheckpointCandidate,
    ) -> Result<(RunBindings<'static>, CancellationToken), SafeFailure> {
        let identity = RunIdentity {
            history: predecessor.state().history.scope.clone(),
            run_id: RunId::new(uuid::Uuid::new_v4().to_string()),
            principal: "test-host".into(),
        };
        let selection = self.checkpoints.select(&identity, Some(predecessor))?;
        let (bindings, token) = self.bind_identity(identity);
        Ok((self.attach_checkpoints(bindings, selection), token))
    }

    fn attach_checkpoints(
        &self,
        bindings: RunBindings<'static>,
        selection: PublicationSelection,
    ) -> RunBindings<'static> {
        bindings
            .with_boundary_sink(Arc::new(self.clone()))
            .with_publication_selection(selection)
            .with_restore_authority(Arc::new(self.clone()))
            .with_checkpoint_store(self.checkpoints.blobs())
            .with_checkpoint_compatibility(CheckpointCompatibility {
                definition: "fixture-definition".into(),
                output: "fixture-output".into(),
            })
    }

    fn permit(
        &self,
        binding: owlagent_model::GenerationBinding,
        call: ModelCallId,
    ) -> AdmittedGeneration {
        let abandon = self.state.clone();
        AdmittedGeneration::new(
            binding,
            call.clone(),
            Some(Box::new(Hold {
                host: self.state.clone(),
                call,
            })),
            move |pending| {
                abandon
                    .evidence
                    .lock()
                    .expect("test Host state")
                    .abandoned
                    .push(pending);
            },
        )
    }

    pub fn fail_next_budget_finish(&self) {
        self.state.fail_finish.store(true, Ordering::SeqCst);
    }

    pub fn reject_admission(&self, reject: bool) {
        self.state.reject.store(reject, Ordering::SeqCst);
    }
    pub fn pause_next_admission(&self) {
        self.state.pause_admit.store(true, Ordering::SeqCst);
    }
    pub fn release_admission(&self) {
        self.state.admit_release.notify_one();
    }
    pub fn pause_next_report(&self) {
        self.state.pause_report.store(true, Ordering::SeqCst);
    }
    pub fn release_report(&self) {
        self.state.report_release.notify_one();
    }
    pub fn lose_next_ack(&self) {
        self.state.lose_ack.store(true, Ordering::SeqCst);
    }

    pub async fn wait_for_reports(&self, count: usize) {
        loop {
            let notified = self.state.report_arrived.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.state.reports.load(Ordering::SeqCst) >= count {
                return;
            }
            notified.await;
        }
    }

    /// # Panics
    /// Panics if a test previously poisoned the evidence lock.
    #[must_use]
    pub fn evidence(&self) -> TestHostEvidence {
        self.state.evidence.lock().expect("test Host state").clone()
    }
}

impl GenerationAdmission for TestHost {
    fn admit(
        &self,
        request: GenerationAdmissionRequest,
    ) -> BoxFuture<'_, Result<AdmittedGeneration, SafeFailure>> {
        Box::pin(async move {
            let binding = request.binding.clone();
            self.state
                .evidence
                .lock()
                .expect("test Host state")
                .admissions
                .push(request);
            if self.state.pause_admit.swap(false, Ordering::SeqCst) {
                self.state.admit_release.notified().await;
            }
            if self.state.reject.load(Ordering::SeqCst) {
                return Err(host_failure("test_admission_denied"));
            }
            {
                let mut host = self.state.evidence.lock().expect("test Host state");
                let writer = host
                    .writers
                    .entry(binding.contribution.usage_id.clone())
                    .or_insert_with(|| binding.run.clone());
                if writer != &binding.run {
                    return Err(host_failure("test_usage_writer_conflict"));
                }
            }
            let call =
                ModelCallId::new(binding.contribution.record_id.as_str()).expect("fixture call ID");
            self.state
                .evidence
                .lock()
                .expect("test Host state")
                .obligations
                .insert(call.clone(), binding.clone());
            Ok(self.permit(binding, call))
        })
    }
}

impl BoundarySink for TestHost {
    fn publish(&self, cut: Arc<CheckpointCandidate>) -> BoxFuture<'_, Publication> {
        self.checkpoints.publish(cut)
    }

    fn reconcile(&self, cut: Arc<CheckpointCandidate>) -> BoxFuture<'_, Publication> {
        self.checkpoints.reconcile(cut)
    }

    fn claim_withdrawal(
        &self,
        withdrawal: &crate::checkpoint::WithdrawalCandidate,
    ) -> BoxFuture<'_, Publication> {
        self.checkpoints.claim_withdrawal(withdrawal)
    }

    fn supports_deferred_claim(&self) -> bool {
        true
    }
    fn deferred_now(&self) -> time::OffsetDateTime {
        self.checkpoints.deferred_now()
    }

    fn deferred_incarnation(&self, binding: crate::tools::DeferredBinding<'_>) -> Option<String> {
        self.checkpoints.deferred_incarnation(binding)
    }

    fn deferred_environment_continuity(&self, binding: crate::tools::DeferredBinding<'_>) -> bool {
        self.checkpoints.deferred_environment_continuity(binding)
    }

    fn verify_deferred<'a>(
        &'a self,
        entry: crate::tools::DeferredVerification<'a>,
    ) -> BoxFuture<'a, Result<(), SafeFailure>> {
        self.checkpoints.verify_deferred(entry)
    }

    fn deferred_replay<'a>(
        &'a self,
        entry: crate::tools::DeferredVerification<'a>,
    ) -> BoxFuture<'a, crate::tools::ReplayEligibility> {
        self.checkpoints.deferred_replay(entry)
    }

    fn deferred_decision_current(&self, entry: crate::tools::DeferredVerification<'_>) -> bool {
        self.checkpoints.deferred_decision_current(entry)
    }

    fn claim_deferred(
        &self,
        cut: Arc<CheckpointCandidate>,
        claim: DeferredClaim,
    ) -> BoxFuture<'_, Publication> {
        Box::pin(self.checkpoints.claim(cut, claim, &self.state.evidence))
    }
}

impl RestoreAuthority for TestHost {
    fn verify<'a>(
        &'a self,
        identity: &'a RunIdentity,
        selection: &'a PublicationSelection,
        request: &'a RestoreRequest,
    ) -> BoxFuture<'a, Result<(), SafeFailure>> {
        Box::pin(async move {
            self.checkpoints
                .verify(identity, selection, &request.cut, &request.pending)?;
            if request.resume_usage {
                let snapshot = request.cut.usage_snapshot();
                let usage = &snapshot.scope.usage_id;
                let mut host = self.state.evidence.lock().expect("test Host state");
                let ack = request.cut.acknowledged_usage_through();
                let durable = host.snapshots.get(usage);
                let sequence = durable.map_or(0, |snapshot| snapshot.scope.sequence);
                if sequence < ack
                    || sequence > snapshot.scope.sequence
                    || durable
                        .is_some_and(|actual| actual.scope == snapshot.scope && actual != snapshot)
                    || host
                        .writers
                        .get(usage)
                        .is_some_and(|writer| writer != request.cut.run_id())
                    || sequence > ack
                        && request
                            .cut
                            .uncertain_usage()
                            .is_none_or(|offer| !host.confirmed.contains(offer))
                {
                    return Err(usage_resume_required());
                }
                if request.cut.state().deferred.is_none()
                    && !matches!(
                        request.cut.state().history_evidence,
                        Some(FrontierEvidence::ProviderSuspended { .. })
                    )
                {
                    host.writers.insert(usage.clone(), identity.run_id.clone());
                }
            }
            Ok(())
        })
    }

    fn rebind<'a>(
        &'a self,
        request: ContinuationBinding<'a>,
    ) -> BoxFuture<'a, Result<ReattachedGeneration, SafeFailure>> {
        Box::pin(async move {
            let suspension = request.suspension;
            let call = suspension.call_id();
            let usage_id = &suspension.contribution().usage_id;
            let mut host = self.state.evidence.lock().expect("test Host state");
            let prior = host
                .obligations
                .get(call)
                .ok_or_else(usage_resume_required)?;
            if host.holds.get(call) != Some(&BudgetDisposition::PreserveSuspended)
                || host.writers.get(usage_id) != Some(suspension.run())
                || prior.run != *suspension.run()
                || prior.contribution != *suspension.contribution()
                || prior.response != request.binding.response
                || prior.route != request.binding.route
            {
                return Err(usage_resume_required());
            }
            host.writers
                .insert(usage_id.clone(), request.binding.run.clone());
            host.holds.remove(call);
            host.obligations
                .insert(call.clone(), request.binding.clone());
            let permit = self.permit(request.binding.clone(), call.clone());
            let fence = owlagent_model::UsageWriterFence::verified_by_host(
                suspension.run().clone(),
                request.binding.run.clone(),
                usage_id.clone(),
            );
            Ok(ReattachedGeneration {
                permit,
                fence,
                provider_predecessor: suspension.requirements().predecessor.clone(),
            })
        })
    }
}

struct Hold {
    host: Arc<HostState>,
    call: ModelCallId,
}
impl RequestBudget for Hold {
    fn finish(&mut self, disposition: BudgetDisposition) -> BoxFuture<'_, Result<(), SafeFailure>> {
        Box::pin(async move {
            if self.host.fail_finish.swap(false, Ordering::SeqCst) {
                return Err(host_failure("test_budget_finish_failed"));
            }
            let mut evidence = self.host.evidence.lock().expect("test Host state");
            evidence
                .holds
                .insert(self.call.clone(), disposition.clone());
            evidence.settlements.push((self.call.clone(), disposition));
            Ok(())
        })
    }
}

impl UsageDeltaReporter for HostState {
    fn report_delta(
        &self,
        writer: RunId,
        after_sequence: u64,
        scope: UsageScope,
        changed: Vec<ModelUsageRecord>,
    ) -> BoxFuture<'_, Result<UsageAck, SafeFailure>> {
        Box::pin(async move {
            self.persist(
                UsageAck {
                    writer,
                    after_sequence,
                    scope,
                },
                changed,
                false,
            )
            .await
        })
    }

    fn reconcile(&self, offer: UsageAck) -> BoxFuture<'_, Result<Option<UsageAck>, SafeFailure>> {
        Box::pin(async move { self.reconciled(offer) })
    }
}

impl UsageSnapshotReporter for HostState {
    fn report(
        &self,
        writer: RunId,
        snapshot: UsageSnapshot,
    ) -> BoxFuture<'_, Result<UsageAck, SafeFailure>> {
        Box::pin(async move {
            self.persist(
                UsageAck {
                    writer,
                    after_sequence: 0,
                    scope: snapshot.scope,
                },
                snapshot.records,
                true,
            )
            .await
        })
    }

    fn reconcile(&self, offer: UsageAck) -> BoxFuture<'_, Result<Option<UsageAck>, SafeFailure>> {
        Box::pin(async move { self.reconciled(offer) })
    }
}

impl HostState {
    async fn persist(
        &self,
        ack: UsageAck,
        records: Vec<ModelUsageRecord>,
        full: bool,
    ) -> Result<UsageAck, SafeFailure> {
        self.evidence
            .lock()
            .expect("test Host state")
            .offers
            .push(ack.clone());
        self.reports.fetch_add(1, Ordering::SeqCst);
        self.report_arrived.notify_waiters();
        if self.pause_report.swap(false, Ordering::SeqCst) {
            self.report_release.notified().await;
        }
        {
            let mut host = self.evidence.lock().expect("test Host state");
            if host.writers.get(&ack.scope.usage_id) != Some(&ack.writer) {
                return Err(host_failure("test_usage_writer_conflict"));
            }
            let mut snapshot = host
                .snapshots
                .get(&ack.scope.usage_id)
                .cloned()
                .unwrap_or_else(|| UsageSnapshot {
                    scope: UsageScope {
                        usage_id: ack.scope.usage_id.clone(),
                        sequence: 0,
                    },
                    records: Vec::new(),
                });
            let committed = snapshot.scope.sequence;
            if ack.after_sequence > committed
                || ack.after_sequence > ack.scope.sequence
                || (full && ack.after_sequence != 0)
            {
                return Err(host_failure("test_usage_frontier_conflict"));
            }
            let offered: BTreeMap<_, _> =
                records.iter().map(|record| (&record.key, record)).collect();
            if offered.len() != records.len() {
                return Err(host_failure("test_usage_record_conflict"));
            }
            if full
                && ack.scope.sequence >= committed
                && snapshot.records.iter().any(|prior| {
                    offered
                        .get(&prior.key)
                        .is_none_or(|next| next.revision < prior.revision)
                })
            {
                return Err(host_failure("test_usage_record_conflict"));
            }
            for record in records {
                if snapshot
                    .records
                    .iter()
                    .find(|prior| prior.key == record.key)
                    .is_some_and(|prior| !prior.same_attribution(&record))
                {
                    return Err(host_failure("test_usage_record_conflict"));
                }
                snapshot
                    .merge_record(record)
                    .map_err(|_| host_failure("test_usage_record_conflict"))?;
            }
            if snapshot.scope.sequence > committed.max(ack.scope.sequence)
                || (committed < ack.scope.sequence && snapshot.scope.sequence == committed)
            {
                return Err(host_failure("test_usage_frontier_conflict"));
            }
            if ack.scope.sequence > committed {
                snapshot.scope.sequence = ack.scope.sequence;
                host.snapshots.insert(ack.scope.usage_id.clone(), snapshot);
            }
            if !host.confirmed.contains(&ack) {
                host.confirmed.push(ack.clone());
            }
        }
        if self.lose_ack.swap(false, Ordering::SeqCst) {
            return Err(host_failure("test_usage_ack_lost"));
        }
        Ok(ack)
    }

    fn reconciled(&self, offer: UsageAck) -> Result<Option<UsageAck>, SafeFailure> {
        let host = self.evidence.lock().expect("test Host state");
        if host.confirmed.contains(&offer) {
            return Ok(Some(offer));
        }
        if !host.writers.contains_key(&offer.scope.usage_id) {
            return Err(host_failure("test_usage_writer_conflict"));
        }
        let frontier = host
            .snapshots
            .get(&offer.scope.usage_id)
            .map_or(0, |snapshot| snapshot.scope.sequence);
        if frontier == offer.after_sequence {
            Ok(None)
        } else {
            Err(host_failure("test_usage_frontier_conflict"))
        }
    }
}

fn host_failure(code: &str) -> SafeFailure {
    failure(
        ErrorKind::CapabilityOrLifecycle,
        code,
        "Injected test Host failure.",
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use owlagent_core::{
        ContributionKey, ModelAttemptId, ModelCostQuote, ModelUsageSource, RequestUsage,
        ResponseId, UsageRecordId,
    };
    use owlagent_model::{
        GenerationBinding, GenerationLimits, NewGenerationReason, testing::TestModel,
    };

    #[tokio::test]
    async fn reporter_preserves_new_frontiers_with_overlap_replay_and_wrong_writers() {
        let host = TestHost::new(Arc::new(TestModel::new()));
        let writer = RunId::new("bound-writer");
        let usage_id = UsageId::new("scope");
        let scope = |sequence| UsageScope {
            usage_id: usage_id.clone(),
            sequence,
        };
        let route = (host.model)().adapter().profile().route.clone();
        let contribution = ContributionKey {
            usage_id: usage_id.clone(),
            record_id: UsageRecordId::new("first"),
            response_ordinal: 0,
        };
        let permit = host
            .admit(GenerationAdmissionRequest {
                binding: GenerationBinding {
                    run: writer.clone(),
                    attempt: ModelAttemptId::new("attempt"),
                    response: ResponseId::new("response"),
                    route: route.clone(),
                    contribution: contribution.clone(),
                },
                requested_model_id: route.model_id,
                reason: NewGenerationReason::Primary,
                limits: GenerationLimits::default(),
            })
            .await
            .unwrap();
        let record = ModelUsageRecord {
            key: contribution,
            call_id: permit.call_id().clone(),
            revision: 1,
            provider: "p".into(),
            model: "m".into(),
            selected_model_id: None,
            lineage_id: LineageId::new("lineage"),
            source: ModelUsageSource::Primary,
            tool: None,
            usage: RequestUsage::default(),
            price_context: owlagent_core::PriceContext::default(),
            valuation: ModelCostQuote::Disabled,
            context: None,
        };
        let mut newer = record.clone();
        newer.revision = 2;
        newer.usage.counts.input_tokens = Some(8);
        let reporter = &*host.state;
        let first = reporter
            .report_delta(writer.clone(), 0, scope(1), vec![record.clone()])
            .await
            .unwrap();
        let overlap = reporter
            .report_delta(writer.clone(), 0, scope(2), vec![newer.clone()])
            .await
            .unwrap();
        assert_eq!(overlap.scope, scope(2));
        assert_eq!(
            UsageDeltaReporter::reconcile(reporter, first.clone())
                .await
                .unwrap(),
            Some(first)
        );
        assert_eq!(
            reporter
                .report(
                    writer.clone(),
                    UsageSnapshot {
                        scope: scope(1),
                        records: vec![record]
                    }
                )
                .await
                .unwrap()
                .scope,
            scope(1)
        );
        let rejected = reporter
            .report_delta(RunId::new("other-writer"), 2, scope(2), vec![newer.clone()])
            .await
            .unwrap_err();
        assert_eq!(rejected.code, "test_usage_writer_conflict");
        let mut conflict = newer.clone();
        conflict.usage.counts.input_tokens = Some(9);
        assert!(
            reporter
                .report_delta(writer, 0, scope(2), vec![conflict])
                .await
                .is_err()
        );
        assert_eq!(
            host.evidence().snapshots[&usage_id],
            UsageSnapshot {
                scope: scope(2),
                records: vec![newer]
            }
        );
    }
}
