use std::{
    collections::BTreeMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
};

use owlagent_core::{
    ErrorKind, HistoryScope, LineageId, ModelCallId, ModelUsageRecord, RunId, SafeFailure,
    ThreadId, UsageId, UsageScope, UsageSnapshot,
};
use owlagent_model::{
    AdmittedGeneration, BudgetDisposition, CancellationToken, GenerationAdmission,
    GenerationAdmissionRequest, Model, ModelFuture, PendingGeneration, RequestBudget,
};
use tokio::sync::Notify;

use crate::{
    failure,
    run::{EgressPolicy, ModelBinding, RunBindings, RunIdentity},
    usage::{UsageAck, UsageDeltaReporter, UsageReporter},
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
}

#[derive(Default)]
struct HostState {
    evidence: Mutex<TestHostEvidence>,
    reject: AtomicBool,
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
    model: Arc<dyn Model>,
    state: Arc<HostState>,
    reporting: TestReporting,
}

impl TestHost {
    #[must_use]
    pub fn new(model: Arc<dyn Model>) -> Self {
        Self {
            model,
            state: Arc::new(HostState::default()),
            reporting: TestReporting::default(),
        }
    }

    #[must_use]
    pub const fn with_reporting(mut self, reporting: TestReporting) -> Self {
        self.reporting = reporting;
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
        let token = CancellationToken::new();
        let mut bindings = RunBindings::new(
            identity,
            ModelBinding::new(self.model.clone(), EgressPolicy::LocalOnly),
            Arc::new(|_, _| true),
            token.clone(),
        )
        .with_model_call_check(Arc::new(self.clone()));
        if matches!(self.reporting, TestReporting::Delta | TestReporting::Both) {
            bindings = bindings.with_usage_delta_reporter(self.state.clone());
        }
        if matches!(self.reporting, TestReporting::Full | TestReporting::Both) {
            bindings = bindings.with_usage_reporter(self.state.clone());
        }
        (bindings, token)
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
    ) -> ModelFuture<'_, Result<AdmittedGeneration, SafeFailure>> {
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
            let abandon = Arc::clone(&self.state);
            Ok(AdmittedGeneration::new(
                binding,
                call.clone(),
                Some(Box::new(Hold {
                    host: Arc::clone(&self.state),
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
            ))
        })
    }
}

struct Hold {
    host: Arc<HostState>,
    call: ModelCallId,
}
impl RequestBudget for Hold {
    fn finish(
        &mut self,
        disposition: BudgetDisposition,
    ) -> ModelFuture<'_, Result<(), SafeFailure>> {
        Box::pin(async move {
            self.host
                .evidence
                .lock()
                .expect("test Host state")
                .holds
                .insert(self.call.clone(), disposition);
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
    ) -> ModelFuture<'_, Result<UsageAck, SafeFailure>> {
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

    fn reconcile(&self, offer: UsageAck) -> ModelFuture<'_, Result<Option<UsageAck>, SafeFailure>> {
        Box::pin(async move { self.reconciled(offer) })
    }
}

impl UsageReporter for HostState {
    fn report(
        &self,
        writer: RunId,
        snapshot: UsageSnapshot,
    ) -> ModelFuture<'_, Result<UsageAck, SafeFailure>> {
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

    fn reconcile(&self, offer: UsageAck) -> ModelFuture<'_, Result<Option<UsageAck>, SafeFailure>> {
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
                    .is_some_and(|prior| !same_attribution(prior, &record))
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
        if host.writers.get(&offer.scope.usage_id) != Some(&offer.writer) {
            return Err(host_failure("test_usage_writer_conflict"));
        }
        if host.confirmed.contains(&offer) {
            return Ok(Some(offer));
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

fn same_attribution(first: &ModelUsageRecord, next: &ModelUsageRecord) -> bool {
    first.call_id == next.call_id
        && first.provider == next.provider
        && first.model == next.model
        && first.selected_model_id == next.selected_model_id
        && first.lineage_id == next.lineage_id
        && first.source == next.source
        && first.tool == next.tool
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
        let route = host.model.profile().route.clone();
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
