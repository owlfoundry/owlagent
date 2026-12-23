use std::{
    collections::{BTreeMap, BTreeSet},
    io,
    sync::{Arc, Mutex},
};

use owlagent_core::{
    ContributionKey, ErrorKind, MAX_USAGE_RECORDS, MAX_USAGE_SNAPSHOT_BYTES, ModalityUsage,
    ModelCallId, ModelUsageRecord, SafeFailure, Usage, UsageId, UsageIntersections, UsageScope,
    UsageSnapshot,
};
use owlagent_model::{GenerationBinding, GenerationEvidence, ProviderSuspension};
use serde::Serialize;

use crate::{
    failure,
    run::{BudgetUsage, CleanupIssue},
};

/// Accounting evidence that remains available independently of display and terminal delivery.
#[derive(Clone, Default)]
pub struct PendingUsage {
    pub acknowledged_through: u64,
    pub unconfirmed: Option<(u64, u64)>,
    pub holds: Vec<GenerationEvidence>,
    pub native_effects: Vec<owlagent_model::NativeEffectEvidence>,
    pub rejected_calls: Vec<(owlagent_core::CallKey, owlagent_core::EffectDisposition)>,
    /// The latest publicly observable sample for an opened generation. Attribution and
    /// counts remain provisional until the producer returns final evidence.
    pub provisional: Option<GenerationEvidence>,
    /// Metered work for which no definitive snapshot contribution could be written.
    pub accounting_gap: Option<GenerationEvidence>,
    pub unfenced: Vec<(GenerationBinding, Option<ModelCallId>)>,
    pub cleanup: Vec<CleanupIssue>,
    pub(crate) suspension: Option<Box<ProviderSuspension>>,
}

impl PendingUsage {
    /// A provider suspension is private recovery material and should not be projected to display.
    #[must_use]
    pub fn suspension(&self) -> Option<&ProviderSuspension> {
        self.suspension.as_deref()
    }
}

/// Retain before polling to inspect local accounting even after abandoning the owning stream.
#[derive(Clone)]
pub struct UsageRecoveryHandle(pub(crate) Arc<Mutex<Ledger>>);

impl UsageRecoveryHandle {
    pub(crate) fn new(usage_id: UsageId) -> Self {
        Self(Arc::new(Mutex::new(Ledger::new(usage_id))))
    }

    pub(crate) fn lock(&self) -> std::sync::MutexGuard<'_, Ledger> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    #[must_use]
    pub fn read(&self) -> (UsageSnapshot, PendingUsage) {
        let ledger = self.lock();
        (ledger.snapshot.clone(), ledger.pending())
    }
}

pub(crate) struct Ledger {
    pub(crate) snapshot: UsageSnapshot,
    pub(crate) acknowledged: u64,
    pub(crate) pending: PendingUsage,
    last_changed: BTreeMap<ContributionKey, (u64, usize, usize)>,
    open: BTreeMap<ContributionKey, usize>,
    call_ids: BTreeSet<ModelCallId>,
    // Excludes open records, which consume their full reservation even after a sampled revision.
    settled_bytes: usize,
    reserved_bytes: usize,
    open_with_records: usize,
}

// 15 counters × 6 issue kinds; each can carry a full fixed-shape raw report with
// 20-decimal-digit counts and all inclusion keys. The remaining budget covers
// fixed-width IDs, scope growth, the other normalized values, quote and context.
pub(crate) const RECORD_RESERVATION: usize = 256 * 1024;

impl Ledger {
    fn new(usage_id: UsageId) -> Self {
        let snapshot = UsageSnapshot {
            scope: UsageScope {
                usage_id,
                sequence: 0,
            },
            records: Vec::new(),
        };
        let settled_bytes =
            compact_bytes(&snapshot, MAX_USAGE_SNAPSHOT_BYTES).expect("bounded fresh scope") + 19;
        Self {
            snapshot,
            acknowledged: 0,
            pending: PendingUsage::default(),
            last_changed: BTreeMap::new(),
            open: BTreeMap::new(),
            call_ids: BTreeSet::new(),
            settled_bytes,
            reserved_bytes: 0,
            open_with_records: 0,
        }
    }

    pub(crate) fn reserve(
        &mut self,
        key: ContributionKey,
        bytes: usize,
    ) -> Result<(), SafeFailure> {
        if self.open.contains_key(&key)
            || self.last_changed.contains_key(&key)
            || self.last_changed.len() + self.open.len() - self.open_with_records
                >= MAX_USAGE_RECORDS
            || self.settled_bytes + self.reserved_bytes + bytes > MAX_USAGE_SNAPSHOT_BYTES
        {
            return Err(usage_capacity_failure());
        }
        self.reserved_bytes += bytes;
        self.open.insert(key, bytes);
        Ok(())
    }

    pub(crate) fn reserved(&self, key: &ContributionKey) -> bool {
        self.open.contains_key(key)
    }

    pub(crate) fn register_call(&mut self, call: ModelCallId) -> bool {
        self.call_ids.insert(call)
    }

    pub(crate) fn settle(&mut self, key: &ContributionKey) {
        if let Some(reserved) = self.open.remove(key) {
            self.reserved_bytes -= reserved;
            if let Some((_, _, bytes)) = self.last_changed.get(key) {
                self.settled_bytes += bytes;
                self.open_with_records -= 1;
            }
        }
    }

    pub(crate) fn record(&mut self, mut record: ModelUsageRecord) -> Result<(), SafeFailure> {
        let Some(&reserved) = self.open.get(&record.key) else {
            return Err(usage_capacity_failure());
        };
        let key = record.key.clone();
        let index = if let Some(&(_, index, _)) = self.last_changed.get(&key) {
            let prior = &self.snapshot.records[index];
            record.revision = prior.revision;
            if &record == prior {
                return Ok(());
            }
            record.revision += 1;
            index
        } else {
            self.snapshot.records.len()
        };
        // Count one separator even for the first record; reserve full sequence digit growth.
        let bytes = compact_bytes(&record, reserved - 1).ok_or_else(usage_capacity_failure)? + 1;
        self.snapshot
            .merge_record(record)
            .map_err(|_| usage_capacity_failure())?;
        if self
            .last_changed
            .insert(key, (self.snapshot.scope.sequence, index, bytes))
            .is_none()
        {
            self.open_with_records += 1;
        }
        Ok(())
    }

    pub(crate) fn pending(&self) -> PendingUsage {
        let mut pending = self.pending.clone();
        pending.acknowledged_through = self.acknowledged;
        pending.unconfirmed = (self.acknowledged < self.snapshot.scope.sequence)
            .then_some((self.acknowledged, self.snapshot.scope.sequence));
        pending
    }

    pub(crate) fn changed_after(&self, after: u64) -> Vec<ModelUsageRecord> {
        let mut changed: Vec<_> = self
            .last_changed
            .values()
            .filter(|(sequence, _, _)| *sequence > after)
            .collect();
        changed.sort_unstable_by_key(|(sequence, _, _)| *sequence);
        changed
            .into_iter()
            .map(|&(_, index, _)| self.snapshot.records[index].clone())
            .collect()
    }

    pub(crate) fn totals(&self) -> BudgetUsage {
        let gap = self.pending.accounting_gap.as_ref();
        let mut records = self
            .snapshot
            .records
            .iter()
            .filter(|record| gap.is_none_or(|evidence| record.key != evidence.binding.contribution))
            .map(|record| record.usage.counts)
            .chain(gap.into_iter().map(|evidence| evidence.usage.usage.counts));
        let requests = self.snapshot.records.len() as u64
            + u64::from(gap.is_some_and(|evidence| {
                !self
                    .last_changed
                    .contains_key(&evidence.binding.contribution)
            }));
        let Some(first) = records.next() else {
            return BudgetUsage::default();
        };
        BudgetUsage {
            requests,
            tokens: records.fold(first, sum),
        }
    }
}

fn sum(a: Usage, b: Usage) -> Usage {
    macro_rules! add { ($($f:ident).+) => { a.$($f).+.zip(b.$($f).+).and_then(|(a,b)| a.checked_add(b)) }; }
    Usage {
        input_tokens: add!(input_tokens),
        output_tokens: add!(output_tokens),
        cache_read_tokens: add!(cache_read_tokens),
        cache_write_tokens: add!(cache_write_tokens),
        reasoning_tokens: add!(reasoning_tokens),
        input_modalities: ModalityUsage {
            audio_tokens: add!(input_modalities.audio_tokens),
            other_tokens: add!(input_modalities.other_tokens),
        },
        output_modalities: ModalityUsage {
            audio_tokens: add!(output_modalities.audio_tokens),
            other_tokens: add!(output_modalities.other_tokens),
        },
        intersections: UsageIntersections {
            cache_read_audio: add!(intersections.cache_read_audio),
            cache_read_other: add!(intersections.cache_read_other),
            cache_write_audio: add!(intersections.cache_write_audio),
            cache_write_other: add!(intersections.cache_write_other),
            reasoning_audio: add!(intersections.reasoning_audio),
            reasoning_other: add!(intersections.reasoning_other),
        },
    }
}

pub(crate) fn compact_bytes(value: &impl Serialize, limit: usize) -> Option<usize> {
    struct Count {
        bytes: usize,
        limit: usize,
    }
    impl io::Write for Count {
        fn write(&mut self, data: &[u8]) -> io::Result<usize> {
            if data.len() > self.limit - self.bytes {
                return Err(io::Error::other("serialized limit"));
            }
            self.bytes += data.len();
            Ok(data.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }
    let mut writer = Count { bytes: 0, limit };
    serde_json::to_writer(&mut writer, value).ok()?;
    Some(writer.bytes)
}

pub(crate) fn usage_capacity_failure() -> SafeFailure {
    failure(
        ErrorKind::OutputOrLimit,
        "usage_capacity_exceeded",
        "No generation record capacity is available.",
    )
}

#[cfg(test)]
pub(super) fn fixture_record(key: ContributionKey) -> ModelUsageRecord {
    use owlagent_core::{LineageId, ModelCostQuote, ModelUsageSource, RequestUsage};
    ModelUsageRecord {
        key,
        call_id: ModelCallId::new("call").unwrap(),
        revision: 1,
        provider: "p".into(),
        model: "m".into(),
        selected_model_id: None,
        lineage_id: LineageId::new("l"),
        source: ModelUsageSource::Primary,
        tool: None,
        usage: RequestUsage::default(),
        valuation: ModelCostQuote::NotReached,
        context: None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use owlagent_core::{UsageAccumulator, UsageRecordId, UsageUpdate, UsageUpdateMode};
    use std::sync::Barrier;

    fn key(index: usize) -> ContributionKey {
        ContributionKey {
            usage_id: UsageId::new("scope"),
            record_id: UsageRecordId::new(index.to_string()),
            response_ordinal: 0,
        }
    }

    #[test]
    fn positioned_replacement_preserves_confirmed_counts_and_only_changed_records_advance() {
        let mut ledger = Ledger::new(UsageId::new("scope"));
        let mut record = fixture_record(key(0));
        ledger.reserve(key(0), RECORD_RESERVATION).unwrap();
        let mut accumulator = UsageAccumulator::default();
        let mut update = UsageUpdate {
            position: 1,
            mode: UsageUpdateMode::Cumulative,
            usage: owlagent_core::RequestUsage::default(),
        };
        update.usage.counts.input_tokens = Some(10);
        assert!(accumulator.apply(update.clone()).unwrap());
        assert!(!accumulator.apply(update.clone()).unwrap());
        record.usage = accumulator.usage().clone();
        ledger.record(record.clone()).unwrap();
        assert_eq!(ledger.snapshot.scope.sequence, 1);
        update.usage.counts.input_tokens = Some(11);
        assert!(accumulator.apply(update.clone()).is_err());
        assert_eq!(accumulator.usage().counts.input_tokens, Some(10));
        update.position = 2;
        assert!(accumulator.apply(update).unwrap());
        record.usage = accumulator.usage().clone();
        ledger.record(record.clone()).unwrap();
        ledger.record(record).unwrap();
        assert_eq!(ledger.snapshot.records[0].revision, 2);
        assert_eq!(ledger.snapshot.scope.sequence, 2);
        assert_eq!(ledger.totals().tokens.input_tokens, Some(11));
        ledger.settle(&key(0));
        ledger.reserve(key(1), RECORD_RESERVATION).unwrap();
        let mut other = fixture_record(key(1));
        other.usage.counts.input_tokens = Some(6);
        ledger.record(other).unwrap();
        assert_eq!(ledger.totals().tokens.input_tokens, Some(17));
        assert_eq!(ledger.changed_after(2).len(), 1);
    }

    #[test]
    fn record_and_byte_capacity_reserve_atomically_and_return_unused_remainder() {
        for byte_boundary in [false, true] {
            let recovery = UsageRecoveryHandle::new(UsageId::new("scope"));
            let bytes = if byte_boundary { RECORD_RESERVATION } else { 1 };
            if byte_boundary {
                let mut ledger = recovery.lock();
                let used = MAX_USAGE_SNAPSHOT_BYTES - ledger.settled_bytes - bytes;
                ledger.reserve(key(1), used).unwrap();
            } else {
                let mut ledger = recovery.lock();
                for index in 0..MAX_USAGE_RECORDS - 1 {
                    ledger.reserve(key(index), 1).unwrap();
                }
            }
            let barrier = Barrier::new(2);
            let (one, two) = std::thread::scope(|scope| {
                let reserve = |index| {
                    barrier.wait();
                    recovery.lock().reserve(key(index), bytes).is_ok()
                };
                let first = scope.spawn(move || reserve(MAX_USAGE_RECORDS));
                let second = scope.spawn(move || reserve(MAX_USAGE_RECORDS + 1));
                (first.join().unwrap(), second.join().unwrap())
            });
            assert_ne!(one, two);
            let mut ledger = recovery.lock();
            let winner = if one {
                MAX_USAGE_RECORDS
            } else {
                MAX_USAGE_RECORDS + 1
            };
            if byte_boundary {
                ledger.record(fixture_record(key(winner))).unwrap();
            }
            ledger.settle(&key(winner));
            ledger
                .reserve(
                    key(MAX_USAGE_RECORDS + 2),
                    if byte_boundary { bytes - 2048 } else { bytes },
                )
                .unwrap();
            if byte_boundary {
                assert_eq!(ledger.snapshot.records.len(), 1);
            }
        }
    }
}
