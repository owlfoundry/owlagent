use std::{
    sync::Arc,
    time::{Duration, Instant},
};

use owlagent_core::{
    ContributionKey, ErrorKind, ModelUsageRecord, RunId, SafeFailure, UsageScope, UsageSnapshot,
};
use owlagent_model::{CancellationToken, ModelFuture};
use serde::{Deserialize, Serialize};

use super::UsageRecoveryHandle;
use crate::json_size::compact_bytes;
use crate::{failure, run::bindings::interrupted};

const FLUSH_BUDGET: Duration = Duration::from_secs(5);
const DISPLAY_BYTES: usize = 56 * 1024;
const DISPLAY_RECORDS: usize = 64;

/// The exact durably acknowledged interval; `after_sequence` is exclusive.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UsageAck {
    pub writer: RunId,
    pub after_sequence: u64,
    pub scope: UsageScope,
}

pub trait UsageDeltaReporter: Send + Sync {
    fn report_delta(
        &self,
        writer: RunId,
        after_sequence: u64,
        scope: UsageScope,
        changed: Vec<ModelUsageRecord>,
    ) -> ModelFuture<'_, Result<UsageAck, SafeFailure>>;

    /// Look up the exact outstanding write without changing durable state.
    /// `None` requires proof that no part of the offer was committed and that it cannot commit later.
    fn reconcile(
        &self,
        _offer: UsageAck,
    ) -> ModelFuture<'_, Result<Option<UsageAck>, SafeFailure>> {
        Box::pin(async { Err(report_failure()) })
    }
}

pub trait UsageReporter: Send + Sync {
    fn report(
        &self,
        writer: RunId,
        snapshot: UsageSnapshot,
    ) -> ModelFuture<'_, Result<UsageAck, SafeFailure>>;

    /// Look up the offered full snapshot by scope, writer and interval.
    fn reconcile(
        &self,
        _offer: UsageAck,
    ) -> ModelFuture<'_, Result<Option<UsageAck>, SafeFailure>> {
        Box::pin(async { Err(report_failure()) })
    }
}

#[derive(Clone, Default)]
pub(crate) struct Reporters {
    pub(crate) delta: Option<Arc<dyn UsageDeltaReporter>>,
    pub(crate) full: Option<Arc<dyn UsageReporter>>,
}

impl Reporters {
    pub(crate) fn available(&self) -> bool {
        self.delta.is_some() || self.full.is_some()
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct UsageDisplay {
    pub scope: UsageScope,
    pub records: Vec<DisplayUsageRecord>,
    pub gap: Option<UsageDisplayGap>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct DisplayUsageRecord {
    #[serde(flatten)]
    pub record: ModelUsageRecord,
    pub context_omitted: bool,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct UsageDisplayGap {
    pub key: ContributionKey,
    pub revision: u64,
}

pub(crate) fn display_chunks(
    scope: &UsageScope,
    records: Vec<ModelUsageRecord>,
) -> Vec<UsageDisplay> {
    let empty = || UsageDisplay {
        scope: scope.clone(),
        records: Vec::new(),
        gap: None,
    };
    let mut chunks = Vec::new();
    let mut chunk = empty();
    let overhead = compact_bytes(&chunk, DISPLAY_BYTES);
    let record_limit = overhead.map(|overhead| DISPLAY_BYTES - overhead);
    let mut used = 0;
    for record in records {
        let mut item = DisplayUsageRecord {
            record,
            context_omitted: false,
        };
        let size = record_limit.and_then(|limit| compact_bytes(&item, limit));
        if !chunk.records.is_empty()
            && (chunk.records.len() == DISPLAY_RECORDS
                || size
                    .zip(record_limit)
                    .is_none_or(|(size, limit)| used + 1 + size > limit))
        {
            chunks.push(std::mem::replace(&mut chunk, empty()));
            used = 0;
        }
        let size = size.or_else(|| {
            item.context_omitted = item.record.context.take().is_some();
            item.context_omitted.then_some(())?;
            compact_bytes(&item, record_limit?)
        });
        if let Some(size) = size {
            used += usize::from(!chunk.records.is_empty()) + size;
            chunk.records.push(item);
        } else {
            chunks.push(UsageDisplay {
                gap: Some(UsageDisplayGap {
                    key: item.record.key,
                    revision: item.record.revision,
                }),
                ..empty()
            });
        }
    }
    if !chunk.records.is_empty() {
        chunks.push(chunk);
    }
    chunks
}

#[derive(Default)]
pub(crate) struct Reporting {
    pub(crate) uncertain: Option<UsageAck>,
    flush_deadline: Option<tokio::time::Instant>,
}

impl Reporting {
    pub(crate) fn resume(&mut self) {
        self.flush_deadline = None;
    }

    pub(crate) async fn report(
        &mut self,
        reporters: &Reporters,
        ledger: &UsageRecoveryHandle,
        writer: &RunId,
        cancellation: &CancellationToken,
        deadline: Option<Instant>,
        shield: bool,
    ) -> Result<(), SafeFailure> {
        if !reporters.available() {
            return Ok(());
        }
        if let Some(offer) = self.uncertain.clone() {
            let reconciliation = async {
                if let Some(delta) = &reporters.delta {
                    delta.reconcile(offer.clone()).await
                } else {
                    reporters
                        .full
                        .as_ref()
                        .expect("bound reporter")
                        .reconcile(offer.clone())
                        .await
                }
            };
            match self
                .drive(cancellation, deadline, shield, reconciliation)
                .await?
                .map_err(|_| report_failure())?
            {
                Some(ack) if ack == offer => ledger.lock().acknowledged = ack.scope.sequence,
                Some(_) => return Err(report_failure()),
                None => {}
            }
            self.uncertain = None;
        }
        let (expected, changed, snapshot) = {
            let local = ledger.lock();
            let after = local.acknowledged;
            let scope = local.snapshot.scope.clone();
            if after == scope.sequence {
                return Ok(());
            }
            let expected = UsageAck {
                writer: writer.clone(),
                after_sequence: if reporters.delta.is_some() { after } else { 0 },
                scope,
            };
            let changed = reporters.delta.as_ref().map(|_| local.changed_after(after));
            let snapshot = changed.is_none().then(|| local.snapshot.clone());
            (expected, changed, snapshot)
        };
        self.uncertain = Some(expected.clone());
        let report = async {
            if let Some(delta) = &reporters.delta {
                delta
                    .report_delta(
                        writer.clone(),
                        expected.after_sequence,
                        expected.scope.clone(),
                        changed.expect("delta records"),
                    )
                    .await
            } else {
                reporters
                    .full
                    .as_ref()
                    .expect("bound reporter")
                    .report(writer.clone(), snapshot.expect("full snapshot"))
                    .await
            }
        };
        let ack = self
            .drive(cancellation, deadline, shield, report)
            .await?
            .map_err(|_| report_failure())?;
        if ack != expected {
            return Err(report_failure());
        }
        ledger.lock().acknowledged = ack.scope.sequence;
        self.uncertain = None;
        Ok(())
    }

    async fn drive<T>(
        &mut self,
        cancellation: &CancellationToken,
        deadline: Option<Instant>,
        shield: bool,
        future: impl Future<Output = T>,
    ) -> Result<T, SafeFailure> {
        tokio::pin!(future);
        if !shield && self.flush_deadline.is_none() {
            tokio::select! {
                biased;
                value = &mut future => return Ok(value),
                _ = interrupted(cancellation, deadline) => {}
            }
        }
        let end = *self
            .flush_deadline
            .get_or_insert_with(|| tokio::time::Instant::now() + FLUSH_BUDGET);
        if tokio::time::Instant::now() >= end {
            return Err(report_failure());
        }
        tokio::time::timeout_at(end, future)
            .await
            .map_err(|_| report_failure())
    }
}

fn report_failure() -> SafeFailure {
    failure(
        ErrorKind::CapabilityOrLifecycle,
        "usage_report_failed",
        "The Host did not confirm the offered usage interval.",
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use owlagent_core::{ContextBreakdown, UsageId, UsageRecordId};

    fn scope() -> UsageScope {
        UsageScope {
            usage_id: UsageId::new("scope"),
            sequence: 77,
        }
    }
    fn record(index: u32) -> ModelUsageRecord {
        super::super::ledger::fixture_record(ContributionKey {
            usage_id: scope().usage_id,
            record_id: UsageRecordId::new(index.to_string()),
            response_ordinal: index,
        })
    }

    #[test]
    fn display_splits_by_records_and_bytes_and_marks_oversize_without_mutating_accounting() {
        let scope = scope();
        let chunks = display_chunks(&scope, (0..65).map(record).collect());
        assert_eq!(
            chunks
                .iter()
                .map(|chunk| chunk.records.len())
                .collect::<Vec<_>>(),
            [64, 1]
        );
        let mut item = record(0);
        item.context = Some(ContextBreakdown::default());
        // Set the single-item body exactly at the display ceiling, without its context.
        let base = compact_bytes(
            &UsageDisplay {
                scope: scope.clone(),
                records: vec![DisplayUsageRecord {
                    record: record(0),
                    context_omitted: true,
                }],
                gap: None,
            },
            DISPLAY_BYTES,
        )
        .unwrap();
        item.model.push_str(&"x".repeat(DISPLAY_BYTES - base - 8));
        let direct = item.clone();
        let chunks = display_chunks(&scope, vec![item.clone(), record(1)]);
        assert_eq!(chunks.len(), 2);
        assert!(chunks[0].records[0].context_omitted);
        assert_eq!(direct.context, Some(ContextBreakdown::default()));
        assert!(chunks[0].records[0].record.context.is_none());
        assert!(
            chunks
                .iter()
                .all(|chunk| compact_bytes(chunk, DISPLAY_BYTES).is_some())
        );
        item.model.push_str("beyond bound");
        let chunks = display_chunks(&scope, vec![item]);
        assert_eq!(chunks[0].gap.as_ref().unwrap().key, direct.key);
        assert_eq!(chunks[0].records.len(), 0);
    }
}
