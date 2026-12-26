//! Finalize browser authority after navigation-free target preparation and inline review.

use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, Ordering},
};

use owlagent_core::{EffectDisposition, SafeFailure};
use serde_json::{Value, json};
use tokio::sync::{mpsc, oneshot};

use super::{
    RunAuthority,
    batch::FunctionState,
    bindings::{LiveRun, check_running},
    driver::RunDriver,
    execution::{
        DispatchContext, Materialize, OWNER_CONTACT, owner_wait, reconcile, report_effect,
    },
};
use crate::{
    browser::{BeginEffect, BrowserError, EffectFence, EffectPlan},
    capability::CapabilityState,
    checkpoint::EffectFrontier,
    tools::{
        EffectEvidence, EffectGate, EffectIntent, ExecutionLease, GateDecision, ThreadOrdering,
    },
};

pub(super) type Requests = mpsc::Sender<BrowserFrontier>;

pub(super) struct BrowserFrontier {
    position: u64,
    original: Arc<EffectFrontier>,
    effect: Arc<EffectFrontier>,
    activate: oneshot::Sender<EffectIntent>,
}

impl RunDriver {
    pub(super) async fn activate_browser_frontier(
        &mut self,
        live: &LiveRun,
        state: &CapabilityState,
        batch: &mut FunctionState,
        request: BrowserFrontier,
    ) -> Result<(), SafeFailure> {
        if request.activate.is_closed() || batch.stop_dispatch.load(Ordering::SeqCst) {
            return Ok(());
        }
        live.execution
            .ordering
            .as_ref()
            .expect("reserved browser invocation")
            .bind_browser_intent(request.position, &request.original, &request.effect)?;
        self.activate_effect(live, state, &request.effect, request.activate, Some(batch))
            .await
    }
}

pub(super) struct BrowserOperation {
    pub position: u64,
    pub requests: Requests,
    pub ordering: Arc<ThreadOrdering>,
    pub gate: Arc<dyn EffectGate>,
    pub lease: Arc<ExecutionLease>,
    pub original: EffectIntent,
    pub authority: Arc<RunAuthority>,
    pub authorize: super::execution::DispatchCheck,
    pub stop_dispatch: Option<Arc<AtomicBool>>,
}

#[derive(Default)]
enum Claim {
    #[default]
    Absent,
    Uncertain(EffectIntent),
    Permitted(EffectIntent, Arc<AtomicBool>),
    Existing(EffectEvidence),
}

impl BrowserOperation {
    pub async fn execute(self, materialize: Materialize) -> EffectEvidence {
        let operation = Arc::new(self);
        let claim = Arc::new(Mutex::new(Claim::Absent));
        let begin: BeginEffect = {
            let operation = operation.clone();
            let claim = claim.clone();
            Arc::new(move |plan| Box::pin(operation.clone().begin(plan, claim.clone())))
        };
        let evidence = match owner_wait(&operation.lease, materialize()).await {
            Some(Ok(dispatch)) => {
                owner_wait(
                    &operation.lease,
                    dispatch(DispatchContext {
                        #[cfg(feature = "codeact")]
                        codeact_lease: None,
                        effect: operation.original.effect.clone(),
                        cancellation: operation.lease.cancellation().child_token(),
                        deadline: operation.lease.deadline(),
                        browser: Some(begin),
                        desktop: None,
                        #[cfg(feature = "mcp")]
                        lease: operation.lease.clone(),
                    }),
                )
                .await
            }
            _ => None,
        };
        let claim = std::mem::take(&mut *claim.lock().expect("browser effect claim"));
        let absent = || EffectEvidence::operation(EffectDisposition::NotDispatched);
        let evidence = match claim {
            Claim::Absent => evidence.unwrap_or_else(absent),
            Claim::Existing(previous) => previous,
            Claim::Uncertain(intent) => reconcile(operation.gate.as_ref(), &intent).await,
            Claim::Permitted(intent, started) => {
                let evidence = evidence
                    .unwrap_or_else(|| {
                        if started.load(Ordering::Acquire) {
                            EffectEvidence::operation(EffectDisposition::UnknownEffect)
                        } else {
                            absent()
                        }
                    })
                    .checked(&intent.effect.owner);
                report_effect(operation.gate.as_ref(), &operation.lease, &intent, evidence).await
            }
        }
        .checked(&operation.original.effect.owner);
        operation.ordering.record(
            operation.position,
            &operation.original.effect.operation,
            &evidence,
            false,
        );
        evidence
    }

    fn current(&self, intent: &EffectIntent) -> bool {
        self.stop_dispatch
            .as_ref()
            .is_none_or(|stop| !stop.load(Ordering::SeqCst))
            && self.lease.is_current()
            && check_running(self.lease.cancellation(), self.lease.deadline()).is_ok()
            && (self.authorize)()
            && (self.authority)(&intent.run, intent.effect.as_run_use())
    }

    async fn begin(
        self: Arc<Self>,
        plan: EffectPlan,
        claim: Arc<Mutex<Claim>>,
    ) -> Result<EffectFence, BrowserError> {
        let denied = || BrowserError::refused("browser_effect_not_authorized");
        let mut effect = self.original.effect.as_ref().clone();
        let field = |key| plan.target[key].as_str().map(str::to_owned);
        effect.target.provider = Some("browser".into());
        effect.target.generation = field("runtime");
        effect.target.device = field("scope");
        effect.target.session = field("page_session");
        if effect.target.generation.is_none() || effect.target.device.is_none() {
            return Err(denied());
        }
        let mut decision: Value = (*effect.decision).clone();
        decision["inline_approval"] = json!(if plan.approved {
            "accepted"
        } else {
            "not_required"
        });
        effect.decision = Arc::new(decision);
        effect.operands = Arc::new(json!({"arguments":plan.arguments,"browser":plan.target}));
        let (activate, activated) = oneshot::channel();
        self.requests
            .send(BrowserFrontier {
                position: self.position,
                original: self.original.effect.clone(),
                effect: Arc::new(effect),
                activate,
            })
            .await
            .map_err(|_| denied())?;
        let intent = activated.await.map_err(|_| denied())?;
        if !self.current(&intent) {
            return Err(denied());
        }
        *claim.lock().expect("browser effect claim") = Claim::Uncertain(intent.clone());
        match tokio::time::timeout(OWNER_CONTACT, self.gate.before_effect(&intent)).await {
            Ok(Ok(GateDecision::Permit(permit))) => {
                let started = Arc::new(AtomicBool::new(false));
                *claim.lock().expect("browser effect claim") =
                    Claim::Permitted(intent.clone(), started.clone());
                let check =
                    Arc::new(move || permit.check(&intent, || self.current(&intent)).is_ok());
                let start = Arc::new({
                    let check = check.clone();
                    move || {
                        if !check() {
                            return false;
                        }
                        started.store(true, Ordering::Release);
                        true
                    }
                });
                Ok(EffectFence { check, start })
            }
            Ok(Ok(GateDecision::Existing(previous))) => {
                *claim.lock().expect("browser effect claim") = Claim::Existing(previous);
                Err(denied())
            }
            Ok(Ok(GateDecision::Refused)) => {
                *claim.lock().expect("browser effect claim") = Claim::Absent;
                Err(denied())
            }
            _ => Err(denied()),
        }
    }
}
