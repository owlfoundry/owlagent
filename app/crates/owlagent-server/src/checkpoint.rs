//! One selected writer per Thread. A writer keeps its captured predecessor and
//! base revision; the increasing boundary sequence orders its intermediate cuts.
use crate::{
    cas::{Cas, CasLease, Kind},
    db::Db,
    http::{ApiResult, Shared, fail, require},
    now,
    threads::{self, new_id},
};
use anyhow::{Context, Result, ensure};
use axum::{
    Json,
    extract::{Path, State},
    http::StatusCode as Code,
};
use owlagent::{
    BoxFuture, ErrorKind, HistoryScope, LineageId, RunId, RunIdentity, SafeFailure, ThreadId,
    core::{CutId, EffectDisposition},
    harness::{
        checkpoint::{
            BoundaryKind, BoundarySink, CheckpointCandidate, DeferredClaim, ForkStores, ForkTarget,
            Publication, PublicationReceipt, PublicationSelection, RestoreAuthority,
            RestoreRequest,
        },
        tools::{
            ApprovalDecision, DeferredBinding, DeferredFeedback, DeferredVerification,
            EffectEvidence, EffectGate, EffectIntent, EffectPermit, GateDecision,
            ReplayEligibility,
        },
    },
};
use owlagent_protocol::Thread;
use rusqlite::{OptionalExtension, Transaction, params};
use sha2::{Digest, Sha256};
use std::{
    sync::Arc,
    time::{Duration, Instant},
};
use tokio_util::sync::CancellationToken;

#[cfg(test)]
tokio::task_local! {
    pub(crate) static FORK_COMMIT_PAUSE: std::cell::RefCell<Option<(
        tokio::sync::oneshot::Sender<String>,
        tokio::sync::oneshot::Receiver<()>,
    )>>;
}

pub fn hash(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}
pub(crate) fn load(lease: CasLease) -> Result<Arc<CheckpointCandidate>> {
    let bytes = lease.read()?;
    drop(lease);
    Ok(Arc::new(serde_json::from_slice(&bytes)?))
}

/// Hand off the file lease while the selected reference is still in its WAL snapshot.
pub(crate) fn selected(db: &rusqlite::Connection, cas: &Cas, id: &str) -> Result<Option<CasLease>> {
    db.prepare_cached("SELECT selected_checkpoint_digest FROM threads WHERE thread_id=?")?
        .query_row([id], |r| r.get::<_, Option<String>>(0))?
        .map(|digest| cas.lease(Kind::Checkpoint, digest))
        .transpose()
}
pub(crate) fn context(cut: &CheckpointCandidate) -> (Option<u64>, Option<u64>) {
    let input = cut
        .usage_snapshot()
        .records
        .iter()
        .rev()
        .find(|r| r.source == owlagent::core::ModelUsageSource::Primary)
        .and_then(|r| r.usage.counts.input_tokens);
    (input, cut.state().model_profile.capabilities.context_limit)
}

fn failed() -> SafeFailure {
    SafeFailure::new(
        ErrorKind::StateOrIntegrity,
        "writer_fenced",
        "The current checkpoint or operation could not be verified.",
    )
}
pub(crate) fn receipt_insert(
    tx: &Transaction,
    cut: &CheckpointCandidate,
    digest: &str,
    revision: u64,
) -> Result<()> {
    tx.execute(
        "INSERT INTO publication_receipts(cut_id,thread_id,run_id,boundary_seq,committed_revision,digest) VALUES(?,?,?,?,?,?)",
        params![
            cut.cut_id().as_str(),
            cut.state().history.scope.thread_id.as_str(),
            cut.run_id().as_str(),
            cut.boundary_seq(),
            revision,
            digest
        ],
    )?;
    Ok(())
}
#[derive(Clone)]
pub struct Owner {
    pub db: Db,
    pub app: std::sync::Weak<crate::http::App>,
    pub selection: PublicationSelection,
    pub composition: String,
    pub revoked: CancellationToken,
    pub approval: Option<(String, u64)>,
    pub approved_edits: std::collections::BTreeMap<String, serde_json::Value>,
    pub takeover: Option<Arc<CheckpointCandidate>>,
    pub closing: bool,
}
impl Owner {
    fn current(&self, id: &RunIdentity) -> bool {
        !self.revoked.is_cancelled()
            && self.selection.scope == id.history
            && id.run_id == self.selection.writer_run
    }
    fn authorized(&self, v: &DeferredVerification) -> bool {
        if !self.current(v.identity)
            || v.target.request.request_id != v.feedback.request_id
            || v.target.request.occurrence != v.feedback.occurrence
        {
            return false;
        }
        if let Some(prior) = &self.takeover {
            return prior
                .state()
                .deferred
                .as_ref()
                .and_then(|b| b.accepted.as_ref())
                .is_some_and(|entries| {
                    entries
                        .iter()
                        .any(|a| &a.feedback == v.feedback && a.operation.as_ref() == v.operation)
                });
        }
        if self.approval.is_none() {
            return false;
        }
        match &v.feedback.feedback {
            DeferredFeedback::Cancelled => true,
            _ if v.target.request.expires_at <= time::OffsetDateTime::now_utc() => false,
            DeferredFeedback::Approval(ApprovalDecision::Approve {
                decision_ref,
                authorized_override,
            }) => {
                decision_ref == self.selection.writer_run.as_str()
                    && authorized_override.as_ref()
                        == self.approved_edits.get(&v.target.request.request_id)
            }
            DeferredFeedback::Approval(
                ApprovalDecision::Deny | ApprovalDecision::DenyWithReason { .. },
            )
            | DeferredFeedback::External(_) => true,
        }
    }
    async fn publish_cut(
        &self,
        cut: Arc<CheckpointCandidate>,
        claim: Option<DeferredClaim>,
        reconcile: bool,
    ) -> Publication {
        let cas = self.db.cas.clone();
        let pending_external = cut.state().execution.entries.iter().any(|entry| {
            entry.producing_run == self.selection.writer_run
                && matches!(
                    entry.admission.owner,
                    owlagent::harness::tools::EffectOwner::External { .. }
                )
                && entry.execution.is_some()
        });
        let close_after_commit = self.closing && cut.kind() == BoundaryKind::ReadyForModel;
        let owner = self.clone();
        let copy = cut.clone();
        let Ok(Ok((digest, lease))) = tokio::task::spawn_blocking(move || -> Result<_> {
            let bytes = serde_json::to_vec(&*copy)?;
            if reconcile {
                Ok((hash(&bytes), None))
            } else {
                let lease = cas.store(Kind::Checkpoint, &bytes)?;
                Ok((lease.digest().to_owned(), Some(lease)))
            }
        })
        .await
        else {
            return Publication::Rejected(failed());
        };
        let app = self.app.clone();
        let result = self
            .db
            .publish(
                move |tx| {
                    let cid = cut.cut_id().as_str();
                    let saved = tx
                        .query_row(
                            "SELECT committed_revision, digest
                         FROM publication_receipts
                         WHERE cut_id=?",
                            [cid],
                            |row| Ok((row.get::<_, u64>(0)?, row.get::<_, String>(1)?)),
                        )
                        .optional()?;
                    if let Some((revision, recorded)) = saved {
                        ensure!(recorded == digest, "receipt mismatch");
                        let receipt = PublicationReceipt::for_cut(&cut, revision);
                        return Ok((Publication::Committed(receipt), Vec::new()));
                    }
                    if reconcile {
                        return Ok((Publication::Rejected(failed()), Vec::new()));
                    }
                    let (revision, instance) = owner.check_writer(tx, &cut, claim)?;
                    owner.select_cut(tx, &cut, &digest, revision + 1, &instance)
                },
                move |(_, retired_schedules)| {
                    drop(lease);
                    if !retired_schedules.is_empty()
                        && let Some(app) = app.upgrade()
                    {
                        for id in retired_schedules {
                            crate::schedules::changed(&app, id);
                        }
                    }
                },
            )
            .await
            .map(|(publication, _)| publication);
        if pending_external
            && !reconcile
            && matches!(result, Ok(Publication::Committed(_)))
            && let Some(app) = self.app.upgrade()
        {
            let thread = self.selection.scope.thread_id.as_str();
            let run = self.selection.writer_run.as_str();
            if let Ok(state) = crate::automation_wait::inspect(&app, run).await
                && !state.pending_questions.is_empty()
            {
                app.hub.invalidate("run", thread);
                let key = thread.to_owned();
                if app
                    .db
                    .read(move |db| crate::push::human_eligible(db, &key))
                    .await
                    .unwrap_or(false)
                {
                    for question in &state.pending_questions {
                        if let Some(id) = question["execution_id"].as_str() {
                            app.push.offer(crate::push::Event::human(
                                thread,
                                run,
                                &format!("question:{id}"),
                            ));
                        }
                    }
                }
            }
        }
        if close_after_commit && matches!(result, Ok(Publication::Committed(_))) {
            self.revoked.cancel();
        }
        result.unwrap_or_else(|_| Publication::Unknown(failed()))
    }
    fn check_writer(
        &self,
        tx: &Transaction<'_>,
        cut: &CheckpointCandidate,
        claim: Option<DeferredClaim>,
    ) -> Result<(u64, String)> {
        let selection = &self.selection;
        let id = selection.scope.thread_id.as_str();
        let run = selection.writer_run.as_str();
        ensure!(
            PublicationReceipt::for_cut(cut, 0).selection == *selection,
            "wrong selection"
        );
        let (head, revision, last, instance): (Option<String>, u64, Option<String>, String) = tx
            .query_row(
                "SELECT t.selected_cut_id,t.base_revision,r.latest_cut_id,r.instance_id
                 FROM threads t JOIN runs r USING(thread_id)
                 WHERE t.thread_id=?1 AND t.writer_epoch=?2 AND r.writer_epoch=?2
                 AND r.run_id=?3 AND r.ended_at IS NULL AND t.lineage_id=?4",
                params![
                    id,
                    selection.writer_epoch,
                    run,
                    selection.scope.lineage_id.as_str()
                ],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )?;
        if let Some(last) = last {
            let seq: u64 = tx.query_row(
                "SELECT boundary_seq
                 FROM publication_receipts
                 WHERE cut_id=? AND run_id=?",
                [&last, run],
                |r| r.get(0),
            )?;
            ensure!(
                claim.is_none() && head == Some(last) && seq < cut.boundary_seq(),
                "stale boundary"
            );
        } else {
            ensure!(
                head.as_deref() == selection.predecessor_cut_id.as_ref().map(CutId::as_str)
                    && revision == selection.base_revision,
                "stale writer"
            );
            ensure!(
                (self.approval.is_some() || self.takeover.is_some()) == claim.is_some(),
                "missing claim"
            );
        }
        if let Some(claim) = claim {
            ensure!(!self.revoked.is_cancelled(), "revoked");
            match claim {
                DeferredClaim::Consume { .. } => {
                    let (old, rev) = self.approval.as_ref().context("approval")?;
                    consume(tx, cut, old, *rev, &self.composition, self.closing)?;
                }
                DeferredClaim::Takeover { .. } => {
                    let previous = self.takeover.as_ref().context("previous claim")?;
                    let batch = previous
                        .state()
                        .deferred
                        .as_ref()
                        .context("accepted batch")?;
                    ensure!(
                        batch.accepted.is_some() && Some(batch) == cut.state().deferred.as_ref(),
                        "decision changed"
                    );
                }
            }
        }
        Ok((revision, instance))
    }
    fn select_cut(
        &self,
        tx: &Transaction<'_>,
        cut: &CheckpointCandidate,
        digest: &str,
        revision: u64,
        instance: &str,
    ) -> Result<(Publication, Vec<String>)> {
        let selection = &self.selection;
        let cid = cut.cut_id().as_str();
        let id = selection.scope.thread_id.as_str();
        let run = selection.writer_run.as_str();
        receipt_insert(tx, cut, digest, revision)?;
        crate::executions::retain(tx, cut)?;
        let (input_tokens, context_limit) = context(cut);
        let pin = format!("owlagent.checkpoint:{cid}");
        crate::runs::history::retain_terminal(tx, cut, digest, &pin)?;
        crate::retention::retire_pin(tx, id, Some(&pin))?;
        let retired_schedules = retire_selected_handoff(tx, id)?;
        tx.execute(
            "UPDATE threads
             SET selected_cut_id=?, selected_checkpoint_digest=?, selected_state_pin_id=?,
             base_revision=?, last_primary_input_tokens=?, context_limit=?
             WHERE thread_id=?",
            params![cid, digest, pin, revision, input_tokens, context_limit, id],
        )?;
        tx.execute(
            "UPDATE runs
             SET latest_cut_id=?, latest_checkpoint_digest=?, latest_boundary_kind=?
             WHERE run_id=?",
            params![cid, digest, format!("{:?}", cut.kind()), run],
        )?;
        crate::runs::pending::select_native(
            tx,
            run,
            cid,
            &cut.state().history,
            cut.state().deferred.is_some(),
        )?;
        if cut.kind() == BoundaryKind::ReadyForModel {
            tx.execute(
                "UPDATE runs SET goal_boundary_json=goal_json WHERE run_id=?",
                [run],
            )?;
        }
        if !self.closing
            && (cut.kind() == BoundaryKind::ReadyForModel
                || cut
                    .state()
                    .deferred
                    .as_ref()
                    .is_some_and(|b| b.accepted.is_some()))
        {
            tx.execute(
                "INSERT INTO restart_handoffs(run_id,instance_id,state,updated_at) VALUES(?,?,'watching',?)
                 ON CONFLICT(run_id) DO UPDATE SET state=excluded.state, updated_at=excluded.updated_at",
                params![run, instance, now()?],
            )?;
        }
        Ok((
            Publication::Committed(PublicationReceipt::for_cut(cut, revision)),
            retired_schedules,
        ))
    }
}
pub(crate) const RETIRE_SELECTED_HANDOFF: &str =
    "UPDATE restart_handoffs SET state='consumed' WHERE state!='consumed' AND run_id IN (
     SELECT r.run_id FROM runs r WHERE r.thread_id=?1 AND r.latest_cut_id =
     (SELECT selected_cut_id FROM threads WHERE thread_id=?1))";

/// Retire the handoff before replacing the selected cut. The caller publishes
/// changes to the returned Schedules after committing the transaction.
pub(crate) fn retire_selected_handoff(
    db: &rusqlite::Connection,
    thread: &str,
) -> Result<Vec<String>> {
    let retired = db
        .prepare_cached(&format!("{RETIRE_SELECTED_HANDOFF} RETURNING run_id"))?
        .query_map([thread], |row| row.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let mut schedules = Vec::new();
    for run in retired {
        schedules.extend(crate::schedules::abandon_handoff(db, &run)?);
    }
    Ok(schedules)
}

fn consume(
    tx: &Transaction<'_>,
    cut: &CheckpointCandidate,
    old: &str,
    revision: u64,
    composition: &str,
    closing: bool,
) -> Result<()> {
    let id = cut.state().history.scope.thread_id.as_str();
    let batch = cut.state().deferred.as_ref().context("batch")?;
    let accepted = batch.accepted.as_ref().context("feedback")?;
    for entry in accepted {
        let target = batch
            .targets
            .iter()
            .find(|t| t.request.request_id == entry.feedback.request_id)
            .context("target")?;
        ensure!(
            entry.feedback.feedback == DeferredFeedback::Cancelled
                || target.request.expires_at > time::OffsetDateTime::now_utc(),
            "expired"
        );
        if let Some(op) = &entry.operation {
            ensure!(
                !tx.query_row(
                    "SELECT EXISTS(SELECT 1
                     FROM effects
                     WHERE thread_id=? AND operation=?)",
                    [id, op.as_str()],
                    |r| r.get::<_, bool>(0)
                )?,
                "already dispatched"
            );
        }
    }
    let updated = tx.execute(
        "UPDATE runs SET approval_revision=approval_revision+1, pending_approvals_json=NULL, status=?
         WHERE run_id=? AND approval_revision=? AND latest_cut_id=? AND thread_id=?
         AND status='waiting_approval' AND composition_digest=?",
         params![
            if closing { "cancelled" } else { "completed" }, old, revision,
            cut.predecessor_cut_id().map(CutId::as_str), id, composition,
        ],
    )?;
    ensure!(updated == 1, "approval conflict");
    Ok(())
}
impl BoundarySink for Owner {
    fn publish(&self, cut: Arc<CheckpointCandidate>) -> BoxFuture<'_, Publication> {
        Box::pin(self.publish_cut(cut, None, false))
    }
    fn reconcile(&self, cut: Arc<CheckpointCandidate>) -> BoxFuture<'_, Publication> {
        Box::pin(self.publish_cut(cut, None, true))
    }
    fn supports_deferred_claim(&self) -> bool {
        true
    }
    fn deferred_incarnation(&self, b: DeferredBinding<'_>) -> Option<String> {
        self.current(b.identity)
            .then(|| format!("{}:{}:{}", self.composition, b.owner, b.target))
    }
    fn deferred_environment_continuity(&self, b: DeferredBinding<'_>) -> bool {
        self.current(b.identity) && b.environment.is_some()
    }
    fn verify_deferred<'a>(
        &'a self,
        v: DeferredVerification<'a>,
    ) -> BoxFuture<'a, Result<(), SafeFailure>> {
        Box::pin(async move { self.authorized(&v).then_some(()).ok_or_else(failed) })
    }
    fn deferred_decision_current(&self, v: DeferredVerification<'_>) -> bool {
        self.authorized(&v)
    }
    fn deferred_replay<'a>(
        &'a self,
        v: DeferredVerification<'a>,
    ) -> BoxFuture<'a, ReplayEligibility> {
        Box::pin(async move {
            if !self.authorized(&v) {
                return ReplayEligibility::Unknown;
            }
            let Some(op) = v.operation else {
                return ReplayEligibility::Eligible;
            };
            let op = op.as_str().to_owned();
            let id = v.identity.history.thread_id.as_str().to_owned();
            match self
                .db
                .read(move |c| {
                    Ok(c.query_row(
                        "SELECT EXISTS(SELECT 1
                         FROM effects
                         WHERE thread_id=? AND operation=?)",
                        [id, op],
                        |r| r.get(0),
                    )?)
                })
                .await
            {
                Ok(false) => ReplayEligibility::Eligible,
                Ok(true) => ReplayEligibility::ReconcileOriginal,
                Err(_) => ReplayEligibility::Unknown,
            }
        })
    }
    fn claim_deferred(
        &self,
        cut: Arc<CheckpointCandidate>,
        claim: DeferredClaim,
    ) -> BoxFuture<'_, Publication> {
        Box::pin(self.publish_cut(cut, Some(claim), false))
    }
}
impl RestoreAuthority for Owner {
    fn verify<'a>(
        &'a self,
        id: &'a RunIdentity,
        s: &'a PublicationSelection,
        r: &'a RestoreRequest,
    ) -> BoxFuture<'a, Result<(), SafeFailure>> {
        Box::pin(async move {
            if !self.current(id) || &self.selection != s || !r.pending.is_empty() || r.resume_usage
            {
                return Err(failed());
            }
            let key = id.history.thread_id.as_str().to_owned();
            let epoch = s.writer_epoch;
            let cut = r.cut.clone();
            let (cid, digest) = tokio::task::spawn_blocking(move || -> Result<_> {
                Ok((cut.cut_id().clone(), hash(&serde_json::to_vec(&*cut)?)))
            })
            .await
            .map_err(|_| failed())?
            .map_err(|_| failed())?;
            self.db
                .read(move |db| {
                    let d: String = db.query_row(
                        "SELECT selected_checkpoint_digest
                         FROM threads
                         WHERE thread_id=? AND writer_epoch=? AND selected_cut_id=?",
                        params![key, epoch, cid.as_str()],
                        |row| row.get(0),
                    )?;
                    ensure!(digest == d, "cut mismatch");
                    Ok(())
                })
                .await
                .map_err(|_| failed())
        })
    }
}
fn evidence(raw: Option<String>) -> Result<EffectEvidence> {
    if let Some(raw) = raw {
        let (disposition, reply) = serde_json::from_str(&raw)?;
        Ok(EffectEvidence { disposition, reply })
    } else {
        Ok(EffectEvidence::operation(EffectDisposition::UnknownEffect))
    }
}
impl EffectGate for Owner {
    fn before_effect<'a>(
        &'a self,
        i: &'a EffectIntent,
    ) -> BoxFuture<'a, Result<GateDecision, SafeFailure>> {
        Box::pin(async move {
            if !self.current(&i.run) {
                return Ok(GateDecision::Refused);
            }
            let i = i.clone();
            let token = self.revoked.clone();
            let epoch = self.selection.writer_epoch;
            self.db
                .write(move |tx| {
                    let id = i.run.history.thread_id.as_str();
                    let op = i.effect.operation.as_str();
                    let digest = hash(&serde_json::to_vec(&*i.effect)?);
                    let n = tx.execute(
                        "INSERT OR IGNORE INTO effects(thread_id, operation, run_id, intent_digest, evidence_json)
                         SELECT ?1, ?2, ?3, ?4, NULL
                         FROM threads
                         WHERE thread_id=?1 AND writer_epoch=?5",
                        params![id, op, i.run.run_id.as_str(), digest, epoch],
                    )?;
                    if n == 0 {
                        let raw = tx.query_row(
                            "SELECT evidence_json
                             FROM effects
                             WHERE thread_id=? AND operation=? AND intent_digest=?",
                            [id, op, &digest],
                            |r| r.get(0),
                        )?;
                        return Ok(GateDecision::Existing(evidence(raw)?));
                    }
                    Ok(GateDecision::Permit(EffectPermit::issue(
                        i,
                        Instant::now() + Duration::from_secs(30),
                        move || !token.is_cancelled(),
                    )))
                })
                .await
                .map_err(|_| failed())
        })
    }
    fn record<'a>(
        &'a self,
        i: &'a EffectIntent,
        e: EffectEvidence,
    ) -> BoxFuture<'a, Result<(), SafeFailure>> {
        Box::pin(async move {
            let i = i.clone();
            let epoch = self.selection.writer_epoch;
            self.db
                .write(move |tx| {
                    ensure!(
                        tx.execute(
                            "UPDATE effects
                             SET evidence_json=?1
                             WHERE thread_id=?2 AND operation=?3 AND run_id=?4 AND intent_digest=?5 AND
                             EXISTS(SELECT 1
                             FROM threads
                             WHERE thread_id=?2 AND writer_epoch=?6)",
                            params![
                                serde_json::to_string(&(e.disposition, e.reply))?,
                                i.run.history.thread_id.as_str(),
                                i.effect.operation.as_str(),
                                i.run.run_id.as_str(),
                                hash(&serde_json::to_vec(&*i.effect)?),
                                epoch
                            ]
                        )? == 1,
                        "stale operation"
                    );
                    Ok(())
                })
                .await
                .map_err(|_| failed())
        })
    }
    fn reconcile<'a>(
        &'a self,
        caller: &'a RunIdentity,
        i: &'a EffectIntent,
    ) -> BoxFuture<'a, Result<EffectEvidence, SafeFailure>> {
        Box::pin(async move {
            if !self.current(caller) || caller.history != i.run.history {
                return Err(failed());
            }
            let i = i.clone();
            self.db
                .read(move |db| {
                    evidence(db.query_row(
                        "SELECT evidence_json
                         FROM effects
                         WHERE thread_id=? AND operation=? AND run_id=? AND intent_digest=?",
                        params![
                            i.run.history.thread_id.as_str(),
                            i.effect.operation.as_str(),
                            i.run.run_id.as_str(),
                            hash(&serde_json::to_vec(&*i.effect)?)
                        ],
                        |r| r.get(0),
                    )?)
                })
                .await
                .map_err(|_| failed())
        })
    }
}
#[expect(
    clippy::too_many_lines,
    reason = "fence the source and commit the derived Thread with its checkpoint"
)]
pub async fn fork(
    State(app): State<Shared>,
    Path(id): Path<String>,
    Json(f): Json<owlagent_protocol::ForkThread>,
) -> ApiResult<(Code, Json<Thread>)> {
    let _admission = app.thread_bus.lock(&id).await;
    let blob_use = app.blob_users.clone().read_owned().await;
    let snapshot = app.config.borrow().clone();
    let key = id.clone();
    let initial = app
        .db
        .read(move |db| {
            threads::require_root(db, &key)?;
            threads::find(db, &key)
        })
        .await?;
    if initial.config.agent_runtime == owlagent_protocol::AgentRuntime::Acp {
        if f.from_cut_id.is_some() {
            return Err(crate::runs::history::historical_acp());
        }
        let workspace = f.workspace.clone();
        let thread = crate::acp::fork_workspace(&app, initial, f, workspace).await?;
        return Ok((Code::CREATED, Json(thread)));
    }
    require(
        (f.workspace.is_some() || f.acp_options.is_empty())
            && (f.from_cut_id.is_none() || f.head.history_revision.is_some()),
        Code::UNPROCESSABLE_ENTITY,
    )?;
    if let Some(workspace) = &f.workspace {
        let key = id.clone();
        let source = app.db.read(move |db| threads::find(db, &key)).await?;
        require(
            source.kind == owlagent_protocol::ThreadKind::Root
                && source.role == owlagent_protocol::ThreadRole::Ordinary
                && !source.archived,
            Code::NOT_FOUND,
        )?;
        require(f.acp_options.is_empty(), Code::UNPROCESSABLE_ENTITY)?;
        if source.selected_cut_id.is_none() && f.from_cut_id.is_none() {
            let roots = crate::acp_scope::workspace(workspace.roots.clone())?;
            let changes = owlagent_protocol::ConfigPatch {
                expected_config_version: 1,
                agent_id: workspace.agent_id.clone(),
                default_model_id: workspace.model_id.clone(),
                environment_profile_id: workspace.environment_profile_id.clone(),
                browser_bindings: None,
                mcp_servers: None,
                ..Default::default()
            };
            let thread = app
                .db
                .write(move |tx| {
                    let source = threads::fenced(tx, &id, &f.head)?;
                    require(
                        !source.archived
                            && source.kind == owlagent_protocol::ThreadKind::Root
                            && source.role == owlagent_protocol::ThreadRole::Ordinary
                            && source.config.agent_runtime
                                == owlagent_protocol::AgentRuntime::Native,
                        Code::CONFLICT,
                    )?;
                    let dest = threads::new_id("thread");
                    threads::copy_workspace(tx, &id, &dest, &roots)?;
                    let before = threads::find(tx, &dest)?;
                    let config =
                        threads::preview_config(&snapshot.resolved.root, &before, &changes)?;
                    require(
                        config.agent_runtime == owlagent_protocol::AgentRuntime::Native,
                        Code::UNPROCESSABLE_ENTITY,
                    )?;
                    threads::patch_config(tx, &dest, 1, &config)?;
                    threads::find(tx, &dest)
                })
                .await?;
            app.hub.invalidate("thread", &thread.thread_id);
            return Ok((Code::CREATED, Json(thread)));
        }
    }
    let key = id.clone();
    let cas = app.db.cas.clone();
    let history = f.from_cut_id.clone();
    let fence = f.head.clone();
    let (lease, historical) = app
        .db
        .read(move |db| {
            threads::fenced(db, &key, &fence)?;
            if let Some(cut) = &history {
                let saved = crate::runs::history::selected_cut(db, &key, cut)?
                    .ok_or_else(|| fail(Code::CONFLICT))?;
                Ok((
                    cas.lease(Kind::Checkpoint, saved.digest.clone())?,
                    Some(saved),
                ))
            } else {
                Ok((
                    selected(db, &cas, &key)?.ok_or_else(|| fail(Code::CONFLICT))?,
                    None,
                ))
            }
        })
        .await?;
    let cut = tokio::task::spawn_blocking(move || load(lease))
        .await
        .context("fork checkpoint")??;
    let target = ForkTarget {
        scope: HistoryScope {
            thread_id: ThreadId::new(new_id("thread")),
            lineage_id: LineageId::new(new_id("lineage")),
        },
        cut_id: CutId::new(new_id("cut")),
    };
    let selection = PublicationSelection {
        scope: target.scope.clone(),
        writer_run: RunId::new(new_id("run")),
        predecessor_cut_id: None,
        base_revision: 0,
        writer_epoch: 1,
    };
    let blob = Some(app.blobs.as_ref() as &dyn owlagent::storage::state::StateBlobStore);
    // The SDK may create this pin before returning. Register retirement before
    // that call while the blob-user guard prevents GC from racing publication.
    let pin = target.pin_id().as_str().to_owned();
    app.db
        .write(move |tx| {
            tx.execute(
                "INSERT OR IGNORE INTO blob_pin_retirements(pin_id) VALUES(?)",
                [pin],
            )?;
            Ok(())
        })
        .await?;
    let next = cut
        .fork(
            &target,
            &selection,
            ForkStores {
                source: blob,
                target: blob,
                rebind_namespace: None,
                verify_external_settlement: None,
            },
            Instant::now() + Duration::from_secs(15),
        )
        .await
        .map_err(|_| fail(Code::CONFLICT))?;
    let cas = app.db.cas.clone();
    let (lease, next) = tokio::task::spawn_blocking(move || -> Result<_> {
        Ok((
            cas.store(Kind::Checkpoint, &serde_json::to_vec(&next)?)?,
            next,
        ))
    })
    .await
    .context("fork")??;
    let digest = lease.digest().to_owned();
    let destination = target.scope.thread_id.as_str().to_owned();
    let display = crate::runs::fork_display::ForkDisplay::stage(
        &app,
        &id,
        &destination,
        historical.as_ref().map(|cut| cut.display_through),
    )
    .await?;
    let staged = display.copied_paths();
    #[cfg(test)]
    if let Ok(Some((ready, resume))) = FORK_COMMIT_PAUSE.try_with(|pause| pause.borrow_mut().take())
    {
        let _ = ready.send(target.pin_id().as_str().to_owned());
        let _ = resume.await;
    }
    // A queued writer can outlive the HTTP request. Keep both leases until it
    // settles, so GC cannot release the target pin before it has a durable root.
    let result = app
        .db
        .write_guarded((lease, blob_use), move |tx| {
            let source = threads::fenced(tx, &id, &f.head)?;
            if let Some(from) = &f.from_cut_id {
                require(crate::runs::history::selected_cut(tx, &id, from)? == historical
                    && cut.cut_id().as_str() == from, Code::CONFLICT)?;
            } else {
                require(f.head.expected_cut_id.as_deref() == Some(cut.cut_id().as_str()), Code::CONFLICT)?;
            }
            let dest = target.scope.thread_id.as_str();
            let (input_tokens, context_limit) = context(&next);
            tx.execute(
                "INSERT INTO threads(thread_id, lineage_id, kind, title, title_source, first_human_completed, selected_cut_id,
                 selected_checkpoint_digest, selected_state_pin_id, base_revision,
                 writer_epoch, created_at, updated_at, activity_at, touched_at, history_revision,
                 last_primary_input_tokens, context_limit) SELECT ?1, ?2,
                 'root', title, title_source, first_human_completed, ?3, ?4, ?5, 1, 1, ?6, ?6, ?6, ?6, history_revision+1, ?8, ?9
                 FROM threads
                 WHERE thread_id=?7",
                params![
                    dest,
                    target.scope.lineage_id.as_str(),
                    next.cut_id().as_str(),
                    digest,
                    target.pin_id().as_str(),
                    now()?,
                    id,
                    input_tokens,
                    context_limit,
                ],
            )?;
            tx.execute(
                "INSERT INTO thread_configs(thread_id, config_version, project_id, agent_runtime,
                 agent_id, default_model_id, environment_profile_id, mounts_json, mcp_servers_json,
                 acp_options_json, browser_bindings_json, model_controls_json)
                 SELECT ?, 1, project_id, agent_runtime,
                 agent_id, default_model_id, environment_profile_id,
                 mounts_json, mcp_servers_json, acp_options_json, browser_bindings_json, model_controls_json
                 FROM thread_configs
                 WHERE thread_id=?",
                [dest, &id],
            )?;
            if let Some(workspace) = f.workspace {
                require(
                    !source.archived
                        && source.kind == owlagent_protocol::ThreadKind::Root
                        && source.role == owlagent_protocol::ThreadRole::Ordinary,
                    Code::CONFLICT,
                )?;
                let before = threads::find(tx, dest)?;
                let changes = owlagent_protocol::ConfigPatch {
                    expected_config_version: 1,
                    agent_id: workspace.agent_id,
                    default_model_id: workspace.model_id,
                    environment_profile_id: workspace.environment_profile_id,
                    browser_bindings: None,
                    mcp_servers: None,
                    ..Default::default()
                };
                let config = threads::preview_config(&snapshot.resolved.root, &before, &changes)?;
                require(
                    config.agent_runtime == owlagent_protocol::AgentRuntime::Native,
                    Code::UNPROCESSABLE_ENTITY,
                )?;
                crate::acp_scope::environment(false, &config.environment_profile_id)?;
                if changes.agent_id.is_some()
                    || changes.default_model_id.is_some()
                    || changes.environment_profile_id.is_some()
                {
                    threads::patch_config(tx, dest, 1, &config)?;
                }
                let roots = crate::acp_scope::workspace(workspace.roots)?;
                tx.execute(
                    "UPDATE thread_configs SET mounts_json=? WHERE thread_id=?",
                    params![serde_json::to_string(&roots)?, dest],
                )?;
                tx.execute(
                    "UPDATE threads SET auto_followup=0 WHERE thread_id=?",
                    [dest],
                )?;
            }
            display.commit(tx, dest)?;
            tx.execute("INSERT INTO turn_cuts(thread_id,cut_id,ordinal,digest,pin_id,lineage_id,
                history_revision,display_through,kind) VALUES(?1,?2,1,?3,?4,?5,?6,?7,'fork_base')",
                params![dest,next.cut_id().as_str(),digest,target.pin_id().as_str(),target.scope.lineage_id.as_str(),
                    source.history_revision+1,display.through])?;
            receipt_insert(tx, &next, &digest, 1)?;
            tx.execute("DELETE FROM blob_pin_retirements WHERE pin_id=?", [target.pin_id().as_str()])?;
            threads::find(tx, dest)
        })
        .await;
    let t = crate::runs::fork_display::discard_on_error(&app, destination, staged, result).await?;
    app.hub.invalidate("thread", &t.thread_id);
    Ok((Code::CREATED, Json(t)))
}
