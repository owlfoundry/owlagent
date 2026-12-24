use std::{
    collections::{HashMap, VecDeque},
    sync::{
        Arc, Mutex, MutexGuard,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use owlagent_core::{ErrorKind, InputKey, InputSource, ModelAttemptId, SafeFailure, SubmissionId};
use owlagent_model::CancellationToken;
use owlagent_storage::state::StateBlobStore;
use tokio::{sync::watch, time::Instant};

use super::{
    AdmissionRecord, DeliveryEvidence, HandoffAction, HandoffMode, SteeringAdmission,
    SteeringHandle, SteeringOptions, SteeringReceipt, fingerprint, valid_input,
};
use crate::{
    checkpoint::{PendingInput, blobs},
    failure,
    run::RunInput,
};

type Submission = (InputSource, SubmissionId);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum WaitKind {
    Blocker,
    Runtime,
    #[cfg_attr(
        not(test),
        allow(
            dead_code,
            reason = "observation is reserved for bounded non-execution waits"
        )
    )]
    Observation,
}

pub(crate) enum Phase {
    ClosedTemporarily,
    BetweenSteps,
    Preparing,
    Attempt {
        id: ModelAttemptId,
        cancel: CancellationToken,
    },
    Batch,
    Closing,
}

struct Offer {
    input: InputKey,
    mode: HandoffMode,
    progress: OfferProgress,
}

enum OfferProgress {
    InFlight,
    GuardStarted(String),
    Resolved(Recorded),
}

struct Recorded {
    fingerprint: String,
    result: Result<SteeringReceipt, SafeFailure>,
}

struct InputEntry {
    fingerprint: Option<String>,
    submission: Option<Submission>,
    evidence: InputEvidence,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum InputEvidence {
    Pending,
    Incorporated,
    Withdrawn,
    WithdrawnIncorporated,
    GuardUnknown,
    Rejected,
}

struct State {
    phase: Phase,
    offers: HashMap<Submission, Offer>,
    inputs: HashMap<InputKey, InputEntry>,
    pending: VecDeque<Arc<PendingInput>>,
    incorporated: Vec<InputKey>,
    withdrawn: Vec<InputKey>,
    incorporated_withdrawals: Vec<InputKey>,
    records: Vec<AdmissionRecord>,
    position: u64,
    observations: Vec<SteeringReceipt>,
    handoff: Option<HandoffAction>,
    release: CancellationToken,
    yielded: CancellationToken,
    waits: [usize; 3],
}

pub(crate) struct Shared {
    state: Mutex<State>,
    changed: watch::Sender<()>,
    has_observations: AtomicBool,
    runtime: bool,
    cancellation: CancellationToken,
    deadline: Option<Instant>,
    store: Option<Arc<dyn StateBlobStore>>,
}

pub(crate) struct AdmissionOwner(pub(crate) SteeringHandle);

pub(crate) struct Snapshot {
    pub(crate) pending: Vec<PendingInput>,
    pub(crate) incorporated: Vec<InputKey>,
    pub(crate) withdrawn: Vec<InputKey>,
    pub(crate) incorporated_withdrawals: Vec<InputKey>,
    pub(crate) records: Vec<AdmissionRecord>,
}

impl AdmissionOwner {
    pub(crate) fn new(
        runtime: bool,
        cancellation: CancellationToken,
        deadline: Option<std::time::Instant>,
        store: Option<Arc<dyn StateBlobStore>>,
    ) -> Self {
        Self(SteeringHandle(Arc::new(Shared {
            state: Mutex::new(State {
                phase: Phase::ClosedTemporarily,
                offers: HashMap::new(),
                inputs: HashMap::new(),
                pending: VecDeque::new(),
                incorporated: Vec::new(),
                withdrawn: Vec::new(),
                incorporated_withdrawals: Vec::new(),
                records: Vec::new(),
                position: 0,
                observations: Vec::new(),
                handoff: None,
                release: CancellationToken::new(),
                yielded: CancellationToken::new(),
                waits: [0; 3],
            }),
            changed: watch::channel(()).0,
            has_observations: AtomicBool::new(false),
            runtime,
            cancellation,
            deadline: deadline.map(Instant::from_std),
            store,
        })))
    }

    fn shared(&self) -> &Shared {
        &self.0.0
    }

    pub(crate) fn phase(&self, phase: Phase) {
        let mut state = self.shared().lock();
        if matches!(state.phase, Phase::Closing) {
            return;
        }
        if matches!(phase, Phase::Batch) {
            state.release = CancellationToken::new();
            state.yielded = CancellationToken::new();
            state.waits = [0; 3];
        }
        state.phase = phase;
        state.handoff = None;
        drop(state);
        self.shared().notify();
    }

    pub(crate) fn close(&self) {
        self.phase(Phase::Closing);
    }

    /// Linearizes the accepted response or suspension against the attempt's handoff.
    pub(crate) fn commit_attempt(&self, attempt: &ModelAttemptId, suspended: bool) -> bool {
        let mut state = self.shared().lock();
        if !matches!(&state.phase, Phase::Attempt {id, ..} if id == attempt) {
            return false;
        }
        if state.handoff == Some(HandoffAction::CancelAttempt) && !suspended {
            return false;
        }
        state.phase = if suspended {
            Phase::Closing
        } else {
            Phase::Batch
        };
        state.release = CancellationToken::new();
        state.yielded = CancellationToken::new();
        state.waits = [0; 3];
        state.handoff = None;
        drop(state);
        self.shared().notify();
        true
    }

    pub(crate) fn attempt_preempted(&self) -> bool {
        self.shared().lock().handoff == Some(HandoffAction::CancelAttempt)
    }

    pub(crate) fn wait(&self, kind: WaitKind) -> WaitRegistration {
        let mut state = self.shared().lock();
        let token = match kind {
            WaitKind::Blocker => CancellationToken::new(),
            WaitKind::Runtime => state.release.clone(),
            WaitKind::Observation => state.yielded.clone(),
        };
        state.waits[kind as usize] += 1;
        drop(state);
        self.shared().notify();
        WaitRegistration {
            shared: self.0.0.clone(),
            kind,
            token,
        }
    }

    /// Bounded observation with an independent yield signal; never calls runtime cancellation.
    #[cfg_attr(
        not(test),
        allow(
            dead_code,
            reason = "used when a capability supplies an interruptible observation"
        )
    )]
    pub(crate) async fn observe<T>(
        &self,
        deadline: Instant,
        observation: impl std::future::Future<Output = T>,
    ) -> Result<T, ObservationEnd> {
        let wait = self.wait(WaitKind::Observation);
        let deadline = self
            .shared()
            .deadline
            .map_or(deadline, |run| run.min(deadline));
        tokio::select! {
            biased;
            () = self.shared().cancellation.cancelled() => Err(ObservationEnd::RunCancelled),
            () = wait.token.cancelled() => Err(ObservationEnd::Yielded),
            () = tokio::time::sleep_until(deadline) => Err(ObservationEnd::Deadline),
            value = observation => Ok(value),
        }
    }

    /// Competes with acceptance before committing a terminal output.
    pub(crate) fn close_or_continue(&self, may_continue: bool) -> bool {
        let mut state = self.shared().lock();
        let more = !self.shared().cancellation.is_cancelled()
            && if may_continue {
                !state.pending.is_empty()
            } else {
                // A live steering acceptance defeats output selection even if the Run
                // has exhausted its budget. Restore-seeded input can remain pending
                // behind the completed provider continuation without selecting again.
                state.pending.iter().any(|input| {
                    state
                        .inputs
                        .get(&input.key)
                        .is_some_and(|entry| entry.submission.is_some())
                })
            };
        state.phase = if may_continue && more {
            Phase::BetweenSteps
        } else {
            Phase::Closing
        };
        state.handoff = None;
        drop(state);
        self.shared().notify();
        more
    }

    pub(crate) fn has_pending(&self) -> bool {
        !self.shared().lock().pending.is_empty()
    }

    pub(crate) fn take_inputs(&self) -> VecDeque<Arc<PendingInput>> {
        self.take(false)
    }

    pub(crate) fn take_between_steps(&self) -> VecDeque<Arc<PendingInput>> {
        self.take(true)
    }

    fn take(&self, only_between: bool) -> VecDeque<Arc<PendingInput>> {
        let mut state = self.shared().lock();
        if only_between && !matches!(state.phase, Phase::BetweenSteps) {
            if !matches!(state.phase, Phase::Closing | Phase::ClosedTemporarily) {
                state.phase = Phase::Preparing;
            }
            drop(state);
            self.shared().notify();
            return VecDeque::new();
        }
        if !matches!(state.phase, Phase::Closing | Phase::ClosedTemporarily) {
            state.phase = Phase::Preparing;
            state.handoff = None;
        }
        let inputs = std::mem::take(&mut state.pending);
        for input in &inputs {
            state.incorporated.push(input.key.clone());
            state
                .inputs
                .get_mut(&input.key)
                .expect("queued input has identity")
                .evidence = InputEvidence::Incorporated;
        }
        drop(state);
        self.shared().notify();
        inputs
    }

    pub(crate) fn seed(&self, input: RunInput) -> Result<(), SafeFailure> {
        if !valid_input(&input) {
            return Err(invalid());
        }
        let fingerprint = fingerprint(&input.content)?;
        let mut state = self.shared().lock();
        state.reserve_input()?;
        if state.inputs.contains_key(&input.key) {
            return Err(invalid());
        }
        state.inputs.insert(
            input.key.clone(),
            InputEntry {
                fingerprint: Some(fingerprint),
                submission: None,
                evidence: InputEvidence::Pending,
            },
        );
        state.pending.push_back(Arc::new(PendingInput {
            key: input.key,
            content: input.content,
        }));
        Ok(())
    }

    pub(crate) fn restore(
        &self,
        snapshot: Snapshot,
        history: &owlagent_core::CanonicalHistory,
    ) -> Result<(), SafeFailure> {
        let Snapshot {
            pending,
            mut incorporated,
            withdrawn,
            incorporated_withdrawals,
            records,
        } = snapshot;
        incorporated
            .try_reserve(pending.len())
            .map_err(|_| capacity())?;
        let pending = pending.into_iter().map(Arc::new).collect::<VecDeque<_>>();
        let mut inputs = HashMap::new();
        for (keys, evidence) in [
            (&incorporated, InputEvidence::Incorporated),
            (&withdrawn, InputEvidence::Withdrawn),
            (
                &incorporated_withdrawals,
                InputEvidence::WithdrawnIncorporated,
            ),
        ] {
            for key in keys {
                inputs.insert(
                    key.clone(),
                    InputEntry {
                        fingerprint: None,
                        submission: None,
                        evidence,
                    },
                );
            }
        }
        for message in &history.messages {
            if let owlagent_core::Message::Request(request) = message {
                for part in &request.parts {
                    if let owlagent_core::RequestPart::UserInput { input, content, .. } = part
                        && let Some(entry) = inputs.get_mut(input)
                    {
                        entry.fingerprint = Some(fingerprint(content)?);
                    }
                }
            }
        }
        for input in &pending {
            inputs.insert(
                input.key.clone(),
                InputEntry {
                    fingerprint: Some(fingerprint(&input.content)?),
                    submission: None,
                    evidence: InputEvidence::Pending,
                },
            );
        }
        let mut offers = HashMap::new();
        for AdmissionRecord {
            receipt,
            fingerprint,
        } in &records
        {
            let input = inputs.get_mut(&receipt.input).ok_or_else(conflict)?;
            if input
                .fingerprint
                .as_ref()
                .is_some_and(|prior| prior != fingerprint)
            {
                return Err(conflict());
            }
            let submission = (receipt.input.source.clone(), receipt.submission_id.clone());
            input.fingerprint = Some(fingerprint.clone());
            input.submission = Some(submission.clone());
            offers.insert(
                submission,
                Offer {
                    input: receipt.input.clone(),
                    mode: receipt.mode,
                    progress: OfferProgress::Resolved(Recorded {
                        fingerprint: fingerprint.clone(),
                        result: Ok(receipt.clone()),
                    }),
                },
            );
        }
        let mut state = self.shared().lock();
        state
            .offers
            .try_reserve(offers.len())
            .map_err(|_| capacity())?;
        state.position = records.last().map_or(0, |record| record.receipt.position);
        state.pending = pending;
        state.incorporated = incorporated;
        state.withdrawn = withdrawn;
        state.incorporated_withdrawals = incorporated_withdrawals;
        state.records = records;
        state.inputs = inputs;
        state.offers.extend(offers);
        drop(state);
        self.shared().notify();
        Ok(())
    }

    pub(crate) fn snapshot(&self) -> Snapshot {
        let (pending, incorporated, withdrawn, incorporated_withdrawals, records) = {
            let state = self.shared().lock();
            (
                state.pending.clone(),
                state.incorporated.clone(),
                state.withdrawn.clone(),
                state.incorporated_withdrawals.clone(),
                state.records.clone(),
            )
        };
        Snapshot {
            pending: pending.iter().map(|input| (**input).clone()).collect(),
            incorporated,
            withdrawn,
            incorporated_withdrawals,
            records,
        }
    }

    pub(crate) fn drain_observations(&self) -> Vec<SteeringReceipt> {
        let shared = self.shared();
        if !shared.has_observations.load(Ordering::Acquire) {
            return Vec::new();
        }
        let mut state = shared.lock();
        shared.has_observations.store(false, Ordering::Release);
        std::mem::take(&mut state.observations)
    }
}

impl Drop for AdmissionOwner {
    fn drop(&mut self) {
        self.close();
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[cfg_attr(
    not(test),
    allow(dead_code, reason = "used by bounded interruptible observations")
)]
pub(crate) enum ObservationEnd {
    Yielded,
    RunCancelled,
    Deadline,
}

pub(crate) struct WaitRegistration {
    shared: Arc<Shared>,
    kind: WaitKind,
    pub(crate) token: CancellationToken,
}

#[cfg(feature = "browser")]
impl WaitRegistration {
    pub(crate) fn yielded(&self) -> bool {
        self.kind == WaitKind::Observation
            && self.shared.lock().handoff == Some(HandoffAction::YieldObservation)
    }

    pub(crate) fn switch(&mut self, kind: WaitKind) -> bool {
        let mut state = self.shared.lock();
        // The handoff is accepted under this lock; cancelling the wake token follows outside it.
        if self.kind == WaitKind::Observation
            && kind == WaitKind::Blocker
            && state.handoff == Some(HandoffAction::YieldObservation)
        {
            return false;
        }
        state.waits[self.kind as usize] -= 1;
        state.waits[kind as usize] += 1;
        self.kind = kind;
        self.token = match kind {
            WaitKind::Blocker => CancellationToken::new(),
            WaitKind::Runtime => state.release.clone(),
            WaitKind::Observation => state.yielded.clone(),
        };
        drop(state);
        self.shared.notify();
        true
    }
}

impl Drop for WaitRegistration {
    fn drop(&mut self) {
        self.shared.lock().waits[self.kind as usize] -= 1;
        self.shared.notify();
    }
}

struct Claim<'a> {
    shared: &'a Shared,
    submission: Submission,
    owned: bool,
}

impl Drop for Claim<'_> {
    fn drop(&mut self) {
        if self.owned {
            let mut state = self.shared.lock();
            if state
                .offers
                .get(&self.submission)
                .is_some_and(|offer| matches!(offer.progress, OfferProgress::InFlight))
            {
                state.offers.remove(&self.submission);
            }
            drop(state);
            self.shared.notify();
        }
    }
}

impl Shared {
    fn lock(&self) -> MutexGuard<'_, State> {
        // GuardStarted and GuardUnknown remain fenced if the synchronous guard panics.
        // Claim::drop wakes the other waiters without releasing either identity.
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn notify(&self) {
        self.changed.send_modify(|()| ());
    }

    pub(super) fn pending_inputs(&self) -> Vec<PendingInput> {
        let pending = self.lock().pending.clone();
        pending.iter().map(|input| (**input).clone()).collect()
    }

    pub(super) fn delivery(
        &self,
        source: &InputSource,
        submission: &SubmissionId,
    ) -> DeliveryEvidence {
        let state = self.lock();
        let Some(disposition) = state
            .offers
            .get(&(source.clone(), submission.clone()))
            .and_then(|offer| match &offer.progress {
                OfferProgress::Resolved(recorded) => Some(recorded),
                _ => None,
            })
        else {
            return DeliveryEvidence::Unknown;
        };
        let Ok(receipt) = &disposition.result else {
            return DeliveryEvidence::ConfirmedNotDelivered(None);
        };
        match state.inputs.get(&receipt.input).map(|input| input.evidence) {
            Some(InputEvidence::Pending) => DeliveryEvidence::Pending(receipt.clone()),
            Some(InputEvidence::Incorporated | InputEvidence::WithdrawnIncorporated) => {
                DeliveryEvidence::Incorporated(receipt.clone())
            }
            Some(InputEvidence::Withdrawn) => {
                DeliveryEvidence::ConfirmedNotDelivered(Some(receipt.clone()))
            }
            Some(InputEvidence::GuardUnknown) => DeliveryEvidence::Unknown,
            Some(InputEvidence::Rejected) => DeliveryEvidence::ConfirmedNotDelivered(None),
            None => DeliveryEvidence::Accepted(receipt.clone()),
        }
    }

    pub(super) async fn submit(
        &self,
        offer: SteeringAdmission,
        options: SteeringOptions,
        before_accept: impl FnOnce(&AdmissionRecord) -> Result<(), SafeFailure>,
    ) -> Result<SteeringReceipt, SafeFailure> {
        let now = Instant::now();
        let caller_deadline = now
            .checked_add(options.readiness_budget.unwrap_or(Duration::from_secs(5)))
            .into_iter()
            .chain(options.deadline.map(Instant::from_std))
            .min()
            .ok_or_else(timeout)?;
        let deadline = self
            .deadline
            .map_or(caller_deadline, |run| run.min(caller_deadline));
        let SteeringAdmission {
            mut input,
            submission_id,
            mode,
        } = offer;
        if !valid_input(&input) || submission_id.as_str().is_empty() {
            return Err(invalid());
        }
        let submission = (input.key.source.clone(), submission_id.clone());
        let mut claim = Claim {
            shared: self,
            submission,
            owned: false,
        };
        let mut changes = self.changed.subscribe();
        loop {
            {
                let mut state = self.lock();
                if let Some(prior) = state.offers.get(&claim.submission) {
                    if prior.input != input.key || prior.mode != mode {
                        return Err(conflict());
                    }
                    if !matches!(prior.progress, OfferProgress::InFlight) {
                        break;
                    }
                } else {
                    self.check(&options, deadline)?;
                    if matches!(state.phase, Phase::Closing) {
                        return Err(closed());
                    }
                    if !self.runtime && mode == HandoffMode::StrictPreempt {
                        return Err(unsupported());
                    }
                    state.offers.try_reserve(1).map_err(|_| capacity())?;
                    state.offers.insert(
                        claim.submission.clone(),
                        Offer {
                            input: input.key.clone(),
                            mode,
                            progress: OfferProgress::InFlight,
                        },
                    );
                    claim.owned = true;
                    break;
                }
            }
            self.changed_or_stop(&mut changes, &options, deadline)
                .await?;
        }
        if claim.owned {
            tokio::select! {
                biased;
                error = self.stop(&options, deadline) => return Err(error),
                result = blobs::hydrate_input(&mut input, self.store.as_deref()) => result?,
            }
        } else {
            // A previously committed disposition can be queried after Run termination.
            tokio::select! {
                biased;
                () = options.cancellation.cancelled() => return Err(cancelled()),
                () = tokio::time::sleep_until(caller_deadline) => return Err(timeout()),
                result = blobs::hydrate_input(&mut input, self.store.as_deref()) => result?,
            }
        }
        let digest = fingerprint(&input.content)?;
        let input = Arc::new(PendingInput {
            key: input.key,
            content: input.content,
        });
        let mut guard = Some(before_accept);
        loop {
            if let Some(result) = self.commit(
                &mut claim,
                &input,
                &submission_id,
                mode,
                &digest,
                &options,
                deadline,
                &mut guard,
            )? {
                return result;
            }
            self.changed_or_stop(&mut changes, &options, deadline)
                .await?;
        }
    }

    #[expect(
        clippy::too_many_arguments,
        clippy::too_many_lines,
        reason = "all acceptance prerequisites and the infallible commit share one fence"
    )]
    fn commit(
        &self,
        claim: &mut Claim<'_>,
        input: &Arc<PendingInput>,
        submission_id: &SubmissionId,
        mode: HandoffMode,
        digest: &str,
        options: &SteeringOptions,
        deadline: Instant,
        guard: &mut Option<impl FnOnce(&AdmissionRecord) -> Result<(), SafeFailure>>,
    ) -> Result<Option<Result<SteeringReceipt, SafeFailure>>, SafeFailure> {
        let mut state = self.lock();
        let prior = state.offers.get(&claim.submission).expect("claimed offer");
        if prior.input != input.key || prior.mode != mode {
            return Err(conflict());
        }
        match &prior.progress {
            OfferProgress::Resolved(recorded) if recorded.fingerprint == digest => {
                return Ok(Some(recorded.result.clone()));
            }
            OfferProgress::GuardStarted(prior) if prior == digest => return Err(guard_unknown()),
            OfferProgress::InFlight => (),
            OfferProgress::GuardStarted(_) | OfferProgress::Resolved(_) => return Err(conflict()),
        }
        if let Some(entry) = state.inputs.get(&input.key) {
            if entry
                .fingerprint
                .as_deref()
                .is_some_and(|prior| prior != digest)
            {
                return Err(conflict());
            }
            if entry.evidence == InputEvidence::GuardUnknown {
                return Err(guard_unknown());
            }
            if entry.evidence != InputEvidence::Rejected {
                // Another submission cannot acquire the semantic identity. Retain this
                // submission's negative disposition so its ID cannot later be repurposed.
                let error = duplicate();
                state
                    .offers
                    .get_mut(&claim.submission)
                    .expect("claimed offer")
                    .progress = OfferProgress::Resolved(Recorded {
                    fingerprint: digest.into(),
                    result: Err(error.clone()),
                });
                claim.owned = false;
                drop(state);
                self.notify();
                return Ok(Some(Err(error)));
            }
        }
        self.check(options, deadline)?;
        let Some(action) = state.action(mode, self.runtime)? else {
            return Ok(None);
        };
        let position = state.position.checked_add(1).ok_or_else(capacity)?;
        state.reserve_input()?;
        state.records.try_reserve(1).map_err(|_| capacity())?;
        state.observations.try_reserve(1).map_err(|_| capacity())?;
        let receipt = SteeringReceipt {
            input: input.key.clone(),
            submission_id: submission_id.clone(),
            mode,
            action,
            position,
        };
        let record = AdmissionRecord {
            receipt: receipt.clone(),
            fingerprint: digest.into(),
        };
        let observation = receipt.clone();
        let result = receipt.clone();
        let submission = claim.submission.clone();
        let key = input.key.clone();
        let entry = InputEntry {
            fingerprint: Some(digest.into()),
            submission: Some(submission.clone()),
            evidence: InputEvidence::GuardUnknown,
        };
        let guard_digest = digest.to_owned();
        let prepared = Recorded {
            fingerprint: digest.into(),
            result: Ok(receipt.clone()),
        };
        let signal = match (action, &state.phase) {
            (HandoffAction::CancelAttempt, Phase::Attempt { cancel, .. }) => Some(cancel.clone()),
            (HandoffAction::ReleaseWait, _) => Some(state.release.clone()),
            (HandoffAction::YieldObservation, _) => Some(state.yielded.clone()),
            _ => None,
        };
        state
            .offers
            .get_mut(&submission)
            .expect("claimed offer")
            .progress = OfferProgress::GuardStarted(guard_digest);
        state.inputs.insert(key, entry);
        let decision = guard.take().expect("one guard per offer")(&record);
        claim.owned = false;
        let (recorded, accepted) = match decision {
            Ok(()) => (prepared, Ok(result)),
            Err(error) => (
                Recorded {
                    result: Err(error.clone()),
                    ..prepared
                },
                Err(error),
            ),
        };
        state
            .offers
            .get_mut(&submission)
            .expect("claimed offer")
            .progress = OfferProgress::Resolved(recorded);
        state
            .inputs
            .get_mut(&input.key)
            .expect("claimed input")
            .evidence = if accepted.is_ok() {
            InputEvidence::Pending
        } else {
            InputEvidence::Rejected
        };
        if accepted.is_err() {
            drop(state);
            self.notify();
            return Ok(Some(accepted));
        }
        state.pending.push_back(Arc::clone(input));
        state.records.push(record);
        state.observations.push(observation);
        self.has_observations.store(true, Ordering::Release);
        state.position = position;
        if signal.is_some() {
            state.handoff = Some(action);
        }
        drop(state);
        if let Some(signal) = signal {
            signal.cancel();
        }
        self.notify();
        Ok(Some(accepted))
    }

    fn check(&self, options: &SteeringOptions, deadline: Instant) -> Result<(), SafeFailure> {
        if self.cancellation.is_cancelled() {
            return Err(closed());
        }
        if options.cancellation.is_cancelled() {
            return Err(cancelled());
        }
        if Instant::now() >= deadline {
            return Err(timeout());
        }
        Ok(())
    }

    async fn stop(&self, options: &SteeringOptions, deadline: Instant) -> SafeFailure {
        tokio::select! {
            biased;
            () = self.cancellation.cancelled() => closed(),
            () = options.cancellation.cancelled() => cancelled(),
            () = tokio::time::sleep_until(deadline) => timeout(),
        }
    }

    async fn changed_or_stop(
        &self,
        changes: &mut watch::Receiver<()>,
        options: &SteeringOptions,
        deadline: Instant,
    ) -> Result<(), SafeFailure> {
        tokio::select! {
            biased;
            result = changes.changed() => result.map_err(|_| closed()),
            error = self.stop(options, deadline) => Err(error),
        }
    }
}

impl State {
    fn reserve_input(&mut self) -> Result<(), SafeFailure> {
        self.inputs.try_reserve(1).map_err(|_| capacity())?;
        self.pending.try_reserve(1).map_err(|_| capacity())?;
        // Incorporation can move the whole queue into the manifest without growing it.
        self.incorporated
            .try_reserve(self.pending.len() + 1)
            .map_err(|_| capacity())
    }

    fn action(
        &self,
        mode: HandoffMode,
        runtime: bool,
    ) -> Result<Option<HandoffAction>, SafeFailure> {
        use HandoffAction as Action;
        if matches!(self.phase, Phase::Closing) {
            return Err(closed());
        }
        if !runtime && mode == HandoffMode::StrictPreempt {
            return Err(unsupported());
        }
        if matches!(self.phase, Phase::ClosedTemporarily) {
            return Ok(None);
        }
        if !runtime || mode == HandoffMode::Queued || matches!(self.phase, Phase::BetweenSteps) {
            return Ok(Some(Action::Queue));
        }
        let action = match self.phase {
            Phase::Attempt { .. } => Some(Action::CancelAttempt),
            Phase::Batch => match self.waits {
                [0, runtime, 0] if runtime != 0 => Some(Action::ReleaseWait),
                [0, 0, observation] if observation != 0 => Some(Action::YieldObservation),
                _ => None,
            },
            _ => None,
        };
        Ok(match action {
            Some(action) if self.handoff == Some(action) => Some(Action::Join),
            Some(action) => Some(action),
            None if mode == HandoffMode::BestEffortPreempt => Some(Action::Queue),
            None => None,
        })
    }
}

fn invalid() -> SafeFailure {
    failure(
        ErrorKind::InputOrBinding,
        "invalid_run_input",
        "Steering requires an input identity, submission identity, and content.",
    )
}
fn conflict() -> SafeFailure {
    failure(
        ErrorKind::InputOrBinding,
        "steering_conflict",
        "The input or submission identity is already bound to different content or mode.",
    )
}
fn duplicate() -> SafeFailure {
    failure(
        ErrorKind::InputOrBinding,
        "steering_duplicate",
        "The semantic input already has a disposition.",
    )
}
fn closed() -> SafeFailure {
    failure(
        ErrorKind::InputOrBinding,
        "run_not_active",
        "The Run is not accepting steering input.",
    )
}
fn unsupported() -> SafeFailure {
    failure(
        ErrorKind::InputOrBinding,
        "steering_runtime_required",
        "Strict steering requires a tool execution runtime.",
    )
}
fn timeout() -> SafeFailure {
    failure(
        ErrorKind::InputOrBinding,
        "steering_timeout",
        "Steering readiness budget expired.",
    )
}
fn guard_unknown() -> SafeFailure {
    failure(
        ErrorKind::StateOrIntegrity,
        "steering_guard_unknown",
        "The original steering admission could not be confirmed.",
    )
}
fn cancelled() -> SafeFailure {
    failure(
        ErrorKind::InputOrBinding,
        "steering_cancelled",
        "The steering offer was cancelled.",
    )
}
fn capacity() -> SafeFailure {
    failure(
        ErrorKind::OutputOrLimit,
        "steering_capacity",
        "No further steering input can be accepted.",
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::poll;
    use owlagent_core::{Content, InputId};
    use std::{future::pending, task::Poll};

    fn offer(id: &str, mode: HandoffMode) -> SteeringAdmission {
        SteeringAdmission {
            input: RunInput {
                key: InputKey {
                    source: InputSource::new("test"),
                    input_id: InputId::new(id),
                },
                content: vec![Content::Text(id.into())],
            },
            submission_id: SubmissionId::new(id),
            mode,
        }
    }

    #[test]
    fn state_by_mode_and_sticky_handoffs() {
        use HandoffAction as A;
        use HandoffMode as M;
        let owner = AdmissionOwner::new(true, CancellationToken::new(), None, None);
        let shared = owner.shared();
        let expect = |expected: [Option<A>; 3]| {
            let state = shared.lock();
            for (mode, action) in [M::Queued, M::BestEffortPreempt, M::StrictPreempt]
                .into_iter()
                .zip(expected)
            {
                assert_eq!(state.action(mode, true).unwrap(), action);
                if mode == M::StrictPreempt {
                    assert_eq!(
                        state.action(mode, false).unwrap_err().code,
                        "steering_runtime_required"
                    );
                } else {
                    assert_eq!(state.action(mode, false).unwrap(), action.map(|_| A::Queue));
                }
            }
        };
        expect([None; 3]);
        owner.phase(Phase::BetweenSteps);
        expect([Some(A::Queue); 3]);
        owner.phase(Phase::Preparing);
        expect([Some(A::Queue), Some(A::Queue), None]);
        let attempt = ModelAttemptId::new("attempt");
        owner.phase(Phase::Attempt {
            id: attempt.clone(),
            cancel: CancellationToken::new(),
        });
        expect([
            Some(A::Queue),
            Some(A::CancelAttempt),
            Some(A::CancelAttempt),
        ]);
        shared.lock().handoff = Some(A::CancelAttempt);
        expect([Some(A::Queue), Some(A::Join), Some(A::Join)]);
        assert!(!owner.commit_attempt(&attempt, false));
        owner.phase(Phase::Batch);
        expect([Some(A::Queue), Some(A::Queue), None]);
        let runtime = owner.wait(WaitKind::Runtime);
        expect([Some(A::Queue), Some(A::ReleaseWait), Some(A::ReleaseWait)]);
        shared.lock().handoff = Some(A::ReleaseWait);
        expect([Some(A::Queue), Some(A::Join), Some(A::Join)]);
        let blocker = owner.wait(WaitKind::Blocker);
        expect([Some(A::Queue), Some(A::Queue), None]);
        drop((blocker, runtime));
        let observation = owner.wait(WaitKind::Observation);
        expect([
            Some(A::Queue),
            Some(A::YieldObservation),
            Some(A::YieldObservation),
        ]);
        drop(observation);
        owner.close();
        for mode in [M::Queued, M::BestEffortPreempt, M::StrictPreempt] {
            assert_eq!(
                shared.lock().action(mode, true).unwrap_err().code,
                "run_not_active"
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn readiness_uses_one_deadline_and_ownership_drop_wakes_a_follower() {
        let owner = AdmissionOwner::new(true, CancellationToken::new(), None, None);
        let handle = owner.0.clone();
        let offer = offer("candidate", HandoffMode::StrictPreempt);
        let mut first = Box::pin(
            handle.submit(offer.clone(), SteeringOptions::default(), |_| {
                panic!("guard before readiness")
            }),
        );
        let mut follower =
            Box::pin(handle.submit(offer.clone(), SteeringOptions::default(), |_| Ok(())));
        assert!(poll!(first.as_mut()).is_pending());
        assert!(poll!(follower.as_mut()).is_pending());
        drop(first);
        assert!(poll!(follower.as_mut()).is_pending());
        owner.phase(Phase::Preparing);
        tokio::time::advance(Duration::from_secs(2)).await;
        assert!(poll!(follower.as_mut()).is_pending());
        owner.phase(Phase::Batch);
        tokio::time::advance(Duration::from_secs(2)).await;
        assert!(poll!(follower.as_mut()).is_pending());
        tokio::time::advance(Duration::from_secs(1)).await;
        assert_eq!(follower.await.unwrap_err().code, "steering_timeout");
        let early = SteeringOptions {
            deadline: Some((Instant::now() + Duration::from_millis(5)).into_std()),
            ..SteeringOptions::default()
        };
        assert_eq!(
            handle
                .submit(offer.clone(), early, |_| panic!("caller deadline"))
                .await
                .unwrap_err()
                .code,
            "steering_timeout"
        );
        let cancellation = CancellationToken::new();
        cancellation.cancel();
        assert_eq!(
            handle
                .submit(
                    offer.clone(),
                    SteeringOptions {
                        cancellation,
                        ..SteeringOptions::default()
                    },
                    |_| panic!("cancelled offer")
                )
                .await
                .unwrap_err()
                .code,
            "steering_cancelled"
        );
        let mut closed_offer = Box::pin(handle.submit(
            offer.clone(),
            SteeringOptions::default(),
            |_| panic!("guard on closed Run"),
        ));
        assert!(poll!(closed_offer.as_mut()).is_pending());
        drop(owner);
        assert_eq!(closed_offer.await.unwrap_err().code, "run_not_active");
        assert_eq!(handle.pending_inputs(), []);
    }

    #[tokio::test]
    async fn rejection_does_not_signal_or_occupy_position_and_duplicates_are_exact() {
        let owner = AdmissionOwner::new(true, CancellationToken::new(), None, None);
        let token = CancellationToken::new();
        owner.phase(Phase::Attempt {
            id: ModelAttemptId::new("attempt"),
            cancel: token.clone(),
        });
        let handle = &owner.0;
        let old = offer("candidate", HandoffMode::StrictPreempt);
        let denied = handle
            .submit(old.clone(), SteeringOptions::default(), |entry| {
                assert_eq!(entry.receipt.position, 1);
                Err(unsupported())
            })
            .await
            .unwrap_err();
        assert!(!token.is_cancelled());
        assert_eq!(handle.pending_inputs(), []);
        assert_eq!(
            handle
                .submit(old.clone(), SteeringOptions::default(), |_| panic!(
                    "duplicate guard"
                ))
                .await
                .unwrap_err(),
            denied
        );
        let mut new = old.clone();
        new.submission_id = SubmissionId::new("retry");
        let receipt = handle
            .submit(new.clone(), SteeringOptions::default(), |_| Ok(()))
            .await
            .unwrap();
        assert_eq!(receipt.position, 1);
        assert_eq!(receipt.action, HandoffAction::CancelAttempt);
        assert!(token.is_cancelled());
        let joined = handle
            .submit(
                offer("join", HandoffMode::BestEffortPreempt),
                SteeringOptions::default(),
                |_| Ok(()),
            )
            .await
            .unwrap();
        assert_eq!(joined.action, HandoffAction::Join);
        let mut conflict_offer = new.clone();
        conflict_offer.mode = HandoffMode::Queued;
        assert_eq!(
            handle
                .submit(conflict_offer, SteeringOptions::default(), |_| panic!(
                    "mode conflict"
                ))
                .await
                .unwrap_err()
                .code,
            "steering_conflict"
        );
        let mut alias = new.clone();
        alias.submission_id = SubmissionId::new("alias");
        assert_eq!(
            handle
                .submit(alias.clone(), SteeringOptions::default(), |_| panic!(
                    "semantic duplicate"
                ))
                .await
                .unwrap_err()
                .code,
            "steering_duplicate"
        );
        alias.input.content = vec![Content::Text("different".into())];
        assert_eq!(
            handle
                .submit(alias, SteeringOptions::default(), |_| panic!(
                    "content conflict"
                ))
                .await
                .unwrap_err()
                .code,
            "steering_conflict"
        );
        owner.close();
        assert_eq!(
            handle
                .submit(new.clone(), SteeringOptions::default(), |_| panic!(
                    "terminal duplicate"
                ))
                .await
                .unwrap(),
            receipt
        );
        assert!(matches!(
            handle.delivery(&new.input.key.source, &new.submission_id),
            DeliveryEvidence::Pending(_)
        ));
    }

    #[tokio::test]
    async fn panicking_guard_fences_both_identities_and_wakes_a_follower() {
        use std::sync::atomic::AtomicUsize;
        use tokio::sync::Notify;

        let owner = AdmissionOwner::new(true, CancellationToken::new(), None, None);
        let original = offer("panic", HandoffMode::Queued);
        let handle = owner.0.clone();
        let claimed = Arc::new(Notify::new());
        let calls = Arc::new(AtomicUsize::new(0));
        let original_task = tokio::spawn({
            let claimed = claimed.clone();
            let calls = calls.clone();
            let original = original.clone();
            let handle = handle.clone();
            async move {
                let mut admission =
                    Box::pin(handle.submit(original, SteeringOptions::default(), |_| {
                        calls.fetch_add(1, Ordering::SeqCst);
                        panic!("ambiguous Host outcome");
                    }));
                assert!(poll!(admission.as_mut()).is_pending());
                claimed.notify_one();
                admission.await
            }
        });
        claimed.notified().await;
        let mut follower = Box::pin(handle.submit(
            original.clone(),
            SteeringOptions::default(),
            |_| panic!("guard repeated"),
        ));
        assert!(poll!(follower.as_mut()).is_pending());
        owner.phase(Phase::BetweenSteps);
        assert!(original_task.await.unwrap_err().is_panic());
        assert_eq!(follower.await.unwrap_err().code, "steering_guard_unknown");
        for submission in [
            original.submission_id.clone(),
            SubmissionId::new("different"),
        ] {
            let mut retry = original.clone();
            retry.submission_id = submission.clone();
            assert_eq!(
                handle
                    .submit(retry, SteeringOptions::default(), |_| panic!(
                        "guard repeated"
                    ))
                    .await
                    .unwrap_err()
                    .code,
                "steering_guard_unknown"
            );
            assert_eq!(
                handle.delivery(&original.input.key.source, &submission),
                DeliveryEvidence::Unknown
            );
        }
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(handle.pending_inputs(), []);
        assert_eq!(
            handle
                .submit(
                    offer("other", HandoffMode::Queued),
                    SteeringOptions::default(),
                    |_| Ok(())
                )
                .await
                .unwrap()
                .position,
            1
        );
    }

    #[tokio::test]
    async fn followers_share_a_receipt_and_source_keys_stay_independent_across_growth() {
        let owner = AdmissionOwner::new(true, CancellationToken::new(), None, None);
        let handle = &owner.0;
        let first = offer("same", HandoffMode::Queued);
        let mut leading =
            Box::pin(handle.submit(first.clone(), SteeringOptions::default(), |_| Ok(())));
        let mut follower = Box::pin(handle.submit(
            first.clone(),
            SteeringOptions::default(),
            |_| panic!("owner has the sole guard"),
        ));
        assert!(poll!(leading.as_mut()).is_pending());
        assert!(poll!(follower.as_mut()).is_pending());
        owner.phase(Phase::BetweenSteps);
        let (receipt, repeated) = tokio::join!(leading, follower);
        assert_eq!(receipt, repeated);
        let receipt = receipt.unwrap();
        assert_eq!(receipt.position, 1);
        let mut elsewhere = first;
        elsewhere.input.key.source = InputSource::new("independent-source");
        let other = handle
            .submit(elsewhere, SteeringOptions::default(), |_| Ok(()))
            .await
            .unwrap();
        assert_eq!(other.position, 2);
        for position in 3..=40 {
            let next = offer(&format!("input-{position}"), HandoffMode::Queued);
            assert_eq!(
                handle
                    .submit(next, SteeringOptions::default(), |_| Ok(()))
                    .await
                    .unwrap()
                    .position,
                position
            );
        }
        assert_eq!(owner.take_between_steps().len(), 40);
        assert_eq!(owner.snapshot().incorporated.len(), 40);
        assert_eq!(
            handle.delivery(&receipt.input.source, &receipt.submission_id),
            DeliveryEvidence::Incorporated(receipt)
        );
        assert_eq!(
            handle.delivery(&other.input.source, &other.submission_id),
            DeliveryEvidence::Incorporated(other)
        );
    }

    #[tokio::test]
    async fn queued_preserves_observation_and_preempt_yields_only_observation() {
        for mode in [HandoffMode::BestEffortPreempt, HandoffMode::StrictPreempt] {
            let cancellation = CancellationToken::new();
            let owner = AdmissionOwner::new(true, cancellation.clone(), None, None);
            owner.phase(Phase::Batch);
            let mut observing =
                Box::pin(owner.observe(Instant::now() + Duration::from_secs(1), pending::<()>()));
            assert!(poll!(observing.as_mut()).is_pending());
            assert_eq!(
                owner
                    .0
                    .submit(
                        offer("queued", HandoffMode::Queued),
                        SteeringOptions::default(),
                        |_| Ok(())
                    )
                    .await
                    .unwrap()
                    .action,
                HandoffAction::Queue
            );
            assert!(matches!(poll!(observing.as_mut()), Poll::Pending));
            assert_eq!(
                owner
                    .0
                    .submit(
                        offer("immediate", mode),
                        SteeringOptions::default(),
                        |_| Ok(())
                    )
                    .await
                    .unwrap()
                    .action,
                HandoffAction::YieldObservation
            );
            assert_eq!(observing.await, Err(ObservationEnd::Yielded));
            assert!(!cancellation.is_cancelled());
        }
    }
}
