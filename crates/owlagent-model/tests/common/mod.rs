#![allow(
    dead_code,
    reason = "integration targets share fixture constructors selectively"
)]

pub mod wire;

use std::sync::{
    Arc, Mutex,
    atomic::{AtomicU64, Ordering},
};

use owlagent_core::{
    CanonicalHistory, ContributionKey, ErrorKind, HistoryScope, LineageId, ModelAttemptId,
    ModelCallId, ResponseId, RunId, SafeFailure, ThreadId, UsageId, UsageRecordId,
};
use owlagent_model::{
    AdmittedGeneration, BudgetDisposition, CancellationToken, GenerationAdmission,
    GenerationAdmissionRequest, GenerationBinding, GenerationLimits, GenerationPath, ModelFuture,
    ModelProfile, ModelStreamRequest, NewGenerationReason, PendingGeneration, ProjectionOptions,
    RequestBudget, prepare,
};

pub fn history() -> CanonicalHistory {
    CanonicalHistory {
        scope: HistoryScope {
            thread_id: ThreadId::new("thread"),
            lineage_id: LineageId::new("lineage"),
        },
        messages: vec![],
    }
}

pub fn options() -> ProjectionOptions {
    ProjectionOptions {
        requested_id: "alias".into(),
        ..ProjectionOptions::default()
    }
}

pub fn request(profile: &ModelProfile, number: u32) -> ModelStreamRequest {
    request_with(profile, number, &history(), options())
}

pub fn request_with(
    profile: &ModelProfile,
    number: u32,
    history: &CanonicalHistory,
    options: ProjectionOptions,
) -> ModelStreamRequest {
    ModelStreamRequest {
        prepared: prepare(history, profile, options).unwrap(),
        binding: GenerationBinding {
            run: RunId::new("run"),
            attempt: ModelAttemptId::new("attempt"),
            response: ResponseId::new(format!("response-{number}")),
            route: profile.route.clone(),
            contribution: ContributionKey {
                usage_id: UsageId::new("usage"),
                record_id: UsageRecordId::new(format!("record-{number}")),
                response_ordinal: 0,
            },
        },
        path: GenerationPath::NewGeneration(NewGenerationReason::Primary),
        limits: GenerationLimits::default(),
        authorize_reuse: None,
    }
}

pub fn failure(code: &str) -> SafeFailure {
    SafeFailure {
        kind: ErrorKind::ModelOrTransport,
        code: code.to_owned(),
        message: "Fixture failure.".to_owned(),
        correlation: None,
        retry_hint: None,
        effect: None,
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum BudgetLog {
    Finished(ModelCallId, Box<BudgetDisposition>),
    Abandoned(Box<PendingGeneration>),
}

#[derive(Default)]
pub struct Admission {
    pub check: AtomicU64,
    pub reasons: Mutex<Vec<NewGenerationReason>>,
    pub log: Arc<Mutex<Vec<BudgetLog>>>,
    pub refusal: Option<SafeFailure>,
    pub cancel_after_admit: Option<CancellationToken>,
    pub fail_finalization: bool,
    pub stall_finalization: bool,
}

struct Budget {
    id: ModelCallId,
    log: Arc<Mutex<Vec<BudgetLog>>>,
    fail: bool,
    stall: bool,
}

impl RequestBudget for Budget {
    fn finish(
        &mut self,
        disposition: BudgetDisposition,
    ) -> ModelFuture<'_, Result<(), SafeFailure>> {
        Box::pin(async move {
            self.log
                .lock()
                .unwrap()
                .push(BudgetLog::Finished(self.id.clone(), Box::new(disposition)));
            if self.stall {
                return std::future::pending().await;
            }
            if self.fail {
                Err(failure("budget_ack_lost"))
            } else {
                Ok(())
            }
        })
    }
}

impl Admission {
    pub fn permit(&self, binding: GenerationBinding, id: ModelCallId) -> AdmittedGeneration {
        let budget: Box<dyn RequestBudget> = Box::new(Budget {
            id: id.clone(),
            log: Arc::clone(&self.log),
            fail: self.fail_finalization,
            stall: self.stall_finalization,
        });
        let log = Arc::clone(&self.log);
        AdmittedGeneration::new(binding, id, Some(budget), move |pending| {
            log.lock()
                .unwrap()
                .push(BudgetLog::Abandoned(Box::new(pending)));
        })
    }

    pub fn calls(&self) -> u64 {
        self.check.load(Ordering::SeqCst)
    }

    pub fn log(&self) -> Vec<BudgetLog> {
        self.log.lock().unwrap().clone()
    }
}

impl GenerationAdmission for Admission {
    fn admit(
        &self,
        req: GenerationAdmissionRequest,
    ) -> ModelFuture<'_, Result<AdmittedGeneration, SafeFailure>> {
        Box::pin(async move {
            let number = self.check.fetch_add(1, Ordering::SeqCst);
            self.reasons.lock().unwrap().push(req.reason);
            if let Some(failure) = &self.refusal {
                return Err(failure.clone());
            }
            let id = ModelCallId::new(format!("call-{number}")).unwrap();
            let permit = self.permit(req.binding, id);
            if let Some(cancel) = &self.cancel_after_admit {
                cancel.cancel();
            }
            Ok(permit)
        })
    }
}

pub mod recovery;

/// Model-only continuation fixture: reattach the original contribution under a fresh writer.
pub fn resume(
    mut req: ModelStreamRequest,
    suspension: Box<owlagent_model::ProviderSuspension>,
    admission: &Admission,
) -> ModelStreamRequest {
    use owlagent_model::{ContinuationRebindProof, UsageWriterFence};
    req.binding.run = RunId::new("run-resumed");
    req.binding.attempt = ModelAttemptId::new("attempt-resumed");
    let fence = UsageWriterFence::verified_by_host(
        suspension.run().clone(),
        req.binding.run.clone(),
        req.binding.contribution.usage_id.clone(),
    );
    let permit = admission.permit(req.binding.clone(), suspension.call_id().clone());
    let predecessor = suspension.requirements().predecessor.clone();
    req.path = GenerationPath::ProviderContinuation(
        ContinuationRebindProof::verify(suspension, permit, &fence, &predecessor, true).unwrap(),
    );
    req
}
