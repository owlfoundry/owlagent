//! Durable model admission, settlement, and replayable usage acknowledgements.
use crate::{
    checkpoint,
    db::Db,
    usage_ledger::{Attribution, Fact},
};
use owlagent::{
    BoxFuture, RunId,
    core::{ErrorKind, ModelCallId, ModelUsageRecord, SafeFailure, UsageScope},
    harness::usage::{UsageAck, UsageDeltaReporter},
    model::{
        AdmittedGeneration, BudgetDisposition, GenerationAdmission, GenerationAdmissionRequest,
        NewGenerationReason, RequestBudget,
    },
};
use rusqlite::{OptionalExtension, params};
use tokio_util::{sync::CancellationToken, task::TaskTracker};

#[derive(Clone)]
pub struct Admission {
    pub db: Db,
    pub tasks: TaskTracker,
    pub writer: RunId,
    pub cancel: CancellationToken,
    pub goal_offer: Option<crate::goal::PendingDelivery>,
}

impl GenerationAdmission for Admission {
    fn admit(
        &self,
        request: GenerationAdmissionRequest,
    ) -> BoxFuture<'_, Result<AdmittedGeneration, SafeFailure>> {
        Box::pin(async move {
            if self.cancel.is_cancelled()
                || request.limits.capacity_exhausted
                || request.limits.usage_exhausted
            {
                return Err(failure());
            }
            let call = ModelCallId::new(format!("owlagent-app-{}", uuid::Uuid::new_v4().simple()))
                .map_err(|_| failure())?;
            let evidence = serde_json::to_string(&request.binding).map_err(|_| failure())?;
            let call_key = call.as_str().to_owned();
            let run = self.writer.as_str().to_owned();
            let requested_run = request.binding.run.as_str().to_owned();
            let cancel = self.cancel.clone();
            // Root requests have no app-level spend reservation. An SDK async
            // budget finalizer would turn an ordinary preempt into pending budget
            // reconciliation once its provider cancellation token is cancelled.
            let holds_budget = request.reason == NewGenerationReason::Compaction;
            let state = if holds_budget { "held" } else { "admitted" };
            let offered = if !holds_budget && requested_run == run {
                self.goal_offer
                    .as_ref()
                    .and_then(|pending| pending.lock().unwrap().take())
            } else {
                None
            };
            let inserted = self.db.write(move |t| {
                if cancel.is_cancelled() { return Ok(0); }
                if requested_run != run && !t.query_row("SELECT EXISTS(SELECT 1 FROM inline_subagent_claims
                    WHERE inline_run_id=?1 AND parent_run_id=?2)", params![requested_run, run], |row| row.get::<_, bool>(0))? {
                    return Ok(0);
                }
                t.execute("UPDATE runs SET dispatched=1 WHERE run_id=? AND ended_at IS NULL AND dispatched=0", [&run])?;
                let inserted = t.execute("INSERT INTO generation_admissions(call_id,run_id,binding_json,state) SELECT ?1,run_id,?3,?4 FROM runs WHERE run_id=?2 AND ended_at IS NULL", params![call_key, run, evidence, state])?;
                if inserted == 1 && let Some(offered) = offered {
                    crate::goal::record_delivery(t, &run, offered)?;
                }
                Ok(inserted)
            }).await.map_err(|_| failure())?;
            if inserted != 1 {
                return Err(failure());
            }
            let mut budget = Budget {
                db: self.db.clone(),
                call: call.clone(),
            };
            let owned = budget.clone();
            let tasks = self.tasks.clone();
            Ok(AdmittedGeneration::new(
                request.binding,
                call,
                holds_budget.then(|| Box::new(owned) as Box<dyn RequestBudget>),
                move |pending| {
                    tasks.spawn(async move {
                        if let Err(error) = budget.finish(pending.disposition).await {
                            eprintln!(
                                "owlagent: model admission settlement pending: {}",
                                error.code
                            );
                        }
                    });
                },
            ))
        })
    }
}

#[derive(Clone)]
struct Budget {
    db: Db,
    call: ModelCallId,
}

impl RequestBudget for Budget {
    fn finish(&mut self, disposition: BudgetDisposition) -> BoxFuture<'_, Result<(), SafeFailure>> {
        Box::pin(async move {
            let (state, details) = match disposition {
                BudgetDisposition::ReleaseUnused => ("released", None),
                BudgetDisposition::Settle(evidence) => ("settled", Some(evidence)),
                BudgetDisposition::PreserveSuspended => ("suspended", None),
                BudgetDisposition::Reconcile(evidence) => ("uncertain", Some(evidence)),
            };
            if details
                .as_ref()
                .is_some_and(|evidence| evidence.call_id != self.call)
            {
                return Err(failure());
            }
            let evidence = details
                .map(|evidence| serde_json::to_string(&evidence))
                .transpose()
                .map_err(|_| failure())?;
            let call = self.call.as_str().to_owned();
            self.db.write(move |t| {
                let (previous, previous_evidence): (String, Option<String>) = t.query_row("SELECT state,evidence_json FROM generation_admissions WHERE call_id=?1", [&call], |row| Ok((row.get(0)?, row.get(1)?)))?;
                if previous == state && previous_evidence == evidence { return Ok(()); }
                anyhow::ensure!(matches!(previous.as_str(), "admitted" | "held" | "suspended" | "uncertain"), "model call already settled");
                t.execute("UPDATE generation_admissions SET state=?2,evidence_json=?3 WHERE call_id=?1", params![call, state, evidence])?;
                Ok(())
            }).await.map_err(|_| failure())
        })
    }
}

#[derive(Clone)]
pub struct UsageReporter(pub Db);

impl UsageDeltaReporter for UsageReporter {
    fn report_delta(
        &self,
        writer: RunId,
        after_sequence: u64,
        scope: UsageScope,
        changed: Vec<ModelUsageRecord>,
    ) -> BoxFuture<'_, Result<UsageAck, SafeFailure>> {
        Box::pin(async move {
            if scope.sequence <= after_sequence || changed.is_empty() {
                return Err(failure());
            }
            let offer = UsageAck {
                writer,
                after_sequence,
                scope,
            };
            let ack = offer.clone();
            let payload = serde_json::to_string(&changed).map_err(|_| failure())?;
            let digest = checkpoint::hash(payload.as_bytes());
            // One idempotent SQL job: exact replays return the same acknowledgement.
            self.0.publish_grouped(move |t| {
                let usage = ack.scope.usage_id.as_str();
                let end = ack.scope.sequence;
                let start = ack.after_sequence;
                let writer = ack.writer.as_str();
                if let Some((previous_writer, previous_digest)) = t.query_row("SELECT reported_writer,digest FROM usage_delta_receipts WHERE usage_id=?1 AND after_sequence=?2 AND through_sequence=?3", params![usage, start, end], |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))).optional()? {
                    anyhow::ensure!(previous_writer == writer && previous_digest == digest, "conflicting usage replay");
                    return Ok(());
                }
                let overlaps: bool = t.query_row("SELECT EXISTS(SELECT 1 FROM usage_delta_receipts WHERE usage_id=?1 AND after_sequence < ?3 AND through_sequence > ?2)", params![usage, start, end], |r| r.get(0))?;
                anyhow::ensure!(!overlaps, "overlapping usage delta interval");
                let inline: Option<String> = t.query_row("SELECT parent_run_id FROM inline_subagent_claims WHERE inline_run_id=?", [writer], |r| r.get(0)).optional()?.flatten();
                let owner = inline.as_deref().unwrap_or(writer);
                t.execute("INSERT INTO usage_delta_receipts(usage_id,after_sequence,through_sequence,writer_run,reported_writer,digest,records_json) VALUES (?,?,?,?,?,?,?)", params![usage, start, end, owner, writer, digest, payload])?;
                let mut attribution = Attribution::run(t, owner, inline.is_some())?;
                for record in &changed {
                    anyhow::ensure!(record.key.usage_id == ack.scope.usage_id, "usage fact outside receipt scope");
                    let kind = attribution.kind;
                    if record.source == owlagent::core::ModelUsageSource::Compaction {
                        attribution.kind = "compaction";
                    }
                    Fact { writer, provider: &record.provider, model: &record.model,
                        revision: record.revision, counts: record.usage.counts }
                        .publish_quote(t, &attribution, &record.key, &record.valuation)?;
                    attribution.kind = kind;
                    t.execute("UPDATE generation_admissions SET state='settled' WHERE call_id=?1 AND state='admitted'", [record.call_id.as_str()])?;
                }
                Ok(())
            }, |()| {}).await.map_err(|_| failure())?;
            Ok(offer)
        })
    }

    fn reconcile(&self, offer: UsageAck) -> BoxFuture<'_, Result<Option<UsageAck>, SafeFailure>> {
        Box::pin(async move {
            // The writer is the barrier: a dropped report with a queued write either
            // commits or rolls back before this lookup can say evidence is absent.
            self.0.write(move |t| {
                let writer: Option<String> = t.query_row("SELECT reported_writer FROM usage_delta_receipts WHERE usage_id=?1 AND after_sequence=?2 AND through_sequence=?3", params![offer.scope.usage_id.as_str(), offer.after_sequence, offer.scope.sequence], |row| row.get(0)).optional()?;
                if let Some(writer) = writer {
                    anyhow::ensure!(writer == offer.writer.as_str(), "usage receipt writer mismatch");
                    return Ok(Some(offer));
                }
                Ok(None)
            }).await.map_err(|_| failure())
        })
    }
}

fn failure() -> SafeFailure {
    SafeFailure::new(
        ErrorKind::CapabilityOrLifecycle,
        "generation_ledger_unavailable",
        "The Daemon could not authorize or persist model usage.",
    )
}
