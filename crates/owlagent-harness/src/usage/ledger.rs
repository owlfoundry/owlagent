use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex},
};

use owlagent_core::{
    CallKey, ContributionKey, EffectDisposition, ErrorKind, LineageId, MAX_USAGE_RECORDS,
    MAX_USAGE_SNAPSHOT_BYTES, ModalityUsage, ModelCallId, ModelUsageRecord, SafeFailure, Usage,
    UsageAccumulator, UsageId, UsageIntersections, UsageScope, UsageSnapshot,
};
use owlagent_model::{
    DispatchEvidence, GenerationBinding, GenerationEvidence, NativeEffectEvidence,
    ProviderSuspension,
};
use serde::{Deserialize, Serialize};
use time::OffsetDateTime;

use super::UsageAck;

use crate::{
    failure,
    json_size::compact_bytes,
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

    pub(crate) fn restore(
        &self,
        saved: UsageCheckpoint,
        lineage: &LineageId,
        suspension: Option<&ProviderSuspension>,
    ) -> Result<(), SafeFailure> {
        *self.lock() = Ledger::restore(saved, lineage, suspension)?;
        Ok(())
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
    pub(crate) generation: Option<GenerationAccounting>,
    last_changed: BTreeMap<ContributionKey, (u64, usize, usize)>,
    changed_order: BTreeMap<u64, usize>,
    settled_totals: BudgetUsage,
    open: BTreeMap<ContributionKey, usize>,
    detached_request: Option<ContributionKey>,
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
    pub(crate) fn new(usage_id: UsageId) -> Self {
        Self::try_new(usage_id).expect("bounded fresh usage scope")
    }

    fn try_new(usage_id: UsageId) -> Option<Self> {
        let snapshot = UsageSnapshot {
            scope: UsageScope {
                usage_id,
                sequence: 0,
            },
            records: Vec::new(),
        };
        let settled_bytes = compact_bytes(&snapshot, MAX_USAGE_SNAPSHOT_BYTES - 19)? + 19;
        Some(Self {
            snapshot,
            acknowledged: 0,
            pending: PendingUsage::default(),
            generation: None,
            last_changed: BTreeMap::new(),
            changed_order: BTreeMap::new(),
            settled_totals: BudgetUsage::default(),
            open: BTreeMap::new(),
            detached_request: None,
            call_ids: BTreeSet::new(),
            settled_bytes,
            reserved_bytes: 0,
            open_with_records: 0,
        })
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

    /// Hold a generation slot while a detached worker has no usage record yet.
    pub(crate) fn reserve_detached(&mut self, key: ContributionKey) -> Result<(), SafeFailure> {
        if self.detached_request.is_some() {
            return Err(usage_capacity_failure());
        }
        self.reserve(key.clone(), RECORD_RESERVATION)?;
        self.detached_request = Some(key);
        Ok(())
    }

    pub(crate) fn admission_totals(&self, own: Option<&ContributionKey>) -> BudgetUsage {
        let mut totals = self.totals();
        if let Some(key) = &self.detached_request
            && Some(key) != own
            && !self.last_changed.contains_key(key)
            && !self
                .pending
                .accounting_gap
                .as_ref()
                .is_some_and(|gap| &gap.binding.contribution == key && gap.request_count() != 0)
        {
            totals.requests = totals.requests.saturating_add(1);
        }
        totals
    }

    pub(crate) fn reserved(&self, key: &ContributionKey) -> bool {
        self.open.contains_key(key)
    }

    pub(crate) fn register_call(&mut self, call: ModelCallId) -> bool {
        self.call_ids.insert(call)
    }

    pub(crate) fn settle(&mut self, key: &ContributionKey) {
        if self.detached_request.as_ref() == Some(key) {
            self.detached_request = None;
        }
        if let Some(reserved) = self.open.remove(key) {
            self.reserved_bytes -= reserved;
            if let Some(&(.., index, bytes)) = self.last_changed.get(key) {
                self.settled_bytes += bytes;
                add_usage(
                    &mut self.settled_totals,
                    &self.snapshot.records[index].usage.counts,
                );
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
            record.revision = record
                .revision
                .checked_add(1)
                .ok_or_else(usage_capacity_failure)?;
            index
        } else {
            self.snapshot.records.len()
        };
        // Count one separator even for the first record; reserve full sequence digit growth.
        let bytes = compact_bytes(&record, reserved - 1).ok_or_else(usage_capacity_failure)? + 1;
        // The detached snapshot reserves the full record bound up front. An indexed
        // replacement only needs the new record's size, not an entire snapshot encode.
        if let Some(prior) = self.snapshot.records.get(index)
            && (prior.call_id != record.call_id
                || prior.lineage_id != record.lineage_id
                || prior.provider != record.provider
                || prior.model != record.model
                || prior.selected_model_id != record.selected_model_id
                || prior.source != record.source
                || prior.tool != record.tool)
        {
            return Err(usage_capacity_failure());
        }
        self.snapshot.scope.sequence = self
            .snapshot
            .scope
            .sequence
            .checked_add(1)
            .ok_or_else(usage_capacity_failure)?;
        if index == self.snapshot.records.len() {
            self.snapshot.records.push(record);
        } else {
            self.snapshot.records[index] = record;
        }
        let sequence = self.snapshot.scope.sequence;
        if let Some((previous, ..)) = self.last_changed.insert(key, (sequence, index, bytes)) {
            self.changed_order.remove(&previous);
        } else {
            self.open_with_records += 1;
        }
        self.changed_order.insert(sequence, index);
        Ok(())
    }

    pub(crate) fn record_for(&self, key: &ContributionKey) -> Option<&ModelUsageRecord> {
        self.last_changed
            .get(key)
            .map(|&(_, index, _)| &self.snapshot.records[index])
    }

    pub(crate) fn pending(&self) -> PendingUsage {
        let mut pending = self.pending.clone();
        pending.acknowledged_through = self.acknowledged;
        pending.unconfirmed = (self.acknowledged < self.snapshot.scope.sequence)
            .then_some((self.acknowledged, self.snapshot.scope.sequence));
        pending
    }

    pub(crate) fn changed_after(&self, after: u64) -> Vec<ModelUsageRecord> {
        if after >= self.snapshot.scope.sequence {
            return Vec::new();
        }
        self.changed_order
            .range((std::ops::Bound::Excluded(after), std::ops::Bound::Unbounded))
            .map(|(_, &index)| self.snapshot.records[index].clone())
            .collect()
    }

    pub(crate) fn totals(&self) -> BudgetUsage {
        if self.pending.accounting_gap.is_some() {
            return self.totals_since(0, None);
        }
        let mut totals = self.settled_totals;
        for key in self.open.keys() {
            if let Some(record) = self.record_for(key) {
                add_usage(&mut totals, &record.usage.counts);
            }
        }
        totals
    }

    pub(crate) fn totals_since(
        &self,
        after: u64,
        resumed: Option<&(ContributionKey, Usage)>,
    ) -> BudgetUsage {
        let gap = self.pending.accounting_gap.as_ref();
        let records = self
            .changed_order
            .range((std::ops::Bound::Excluded(after), std::ops::Bound::Unbounded))
            .filter_map(|(_, &index)| {
                let record = &self.snapshot.records[index];
                gap.is_none_or(|gap| record.key != gap.binding.contribution)
                    .then_some((&record.key, &record.usage.counts))
            });
        let mut usage = BudgetUsage::default();
        let mut counted = false;
        for (key, counts) in
            records.chain(gap.map(|gap| (&gap.binding.contribution, &gap.usage.usage.counts)))
        {
            let delta = run_counts(key, counts, resumed);
            usage.tokens = if counted {
                sum(&usage.tokens, &delta)
            } else {
                delta
            };
            usage.requests += u64::from(resumed.is_none_or(|(resumed, _)| resumed != key));
            counted = true;
        }
        usage
    }
}

pub(crate) fn run_counts(
    key: &ContributionKey,
    counts: &Usage,
    resumed: Option<&(ContributionKey, Usage)>,
) -> Usage {
    match resumed {
        Some((original, baseline)) if original == key => counts.since(baseline),
        _ => *counts,
    }
}

fn add_usage(total: &mut BudgetUsage, counts: &Usage) {
    total.tokens = if total.requests == 0 {
        *counts
    } else {
        sum(&total.tokens, counts)
    };
    total.requests += 1;
}

fn sum(a: &Usage, b: &Usage) -> Usage {
    macro_rules! add { ($($f:ident).+) => { a.$($f).+.zip(b.$($f).+).and_then(|(a,b)| a.checked_add(b)) }; }
    Usage {
        input_tokens: add!(input_tokens),
        output_tokens: add!(output_tokens),
        cache_read_tokens: add!(cache_read_tokens),
        cache_write_tokens: add!(cache_write_tokens),
        cache_write_5m_tokens: add!(cache_write_5m_tokens),
        cache_write_1h_tokens: add!(cache_write_1h_tokens),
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

pub(crate) fn usage_capacity_failure() -> SafeFailure {
    failure(
        ErrorKind::OutputOrLimit,
        "usage_capacity_exceeded",
        "No generation record capacity is available.",
    )
}

#[cfg(any(test, feature = "testing"))]
pub(crate) fn fixture_record(key: ContributionKey) -> ModelUsageRecord {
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
        price_context: owlagent_core::PriceContext::default(),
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
    fn detached_request_reserves_only_its_unsettled_admission_slot() {
        let mut ledger = Ledger::new(UsageId::new("scope"));
        ledger.reserve_detached(key(0)).unwrap();
        assert_eq!(ledger.totals().requests, 0);
        assert_eq!(ledger.admission_totals(None).requests, 1);
        assert_eq!(ledger.admission_totals(Some(&key(0))).requests, 0);
        assert_eq!(ledger.admission_totals(Some(&key(1))).requests, 1);
        ledger.settle(&key(0));
        assert_eq!(ledger.admission_totals(None).requests, 0);
        ledger.reserve_detached(key(1)).unwrap();
        ledger.record(fixture_record(key(1))).unwrap();
        assert_eq!(ledger.admission_totals(None).requests, 1);
        ledger.settle(&key(1));
        assert_eq!(ledger.admission_totals(None).requests, 1);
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
    fn changed_tail_skips_superseded_positions_and_cached_totals_follow_settlement() {
        let mut ledger = Ledger::new(UsageId::new("scope"));
        let record = |key, input_tokens| {
            let mut record = fixture_record(key);
            record.usage.counts.input_tokens = input_tokens;
            record
        };
        for index in 0..3 {
            ledger.reserve(key(index), 1024).unwrap();
            ledger.record(record(key(index), Some(1))).unwrap();
        }
        ledger.settle(&key(2));
        ledger.record(record(key(0), Some(u64::MAX))).unwrap();
        ledger.settle(&key(0));
        assert_eq!(ledger.totals().tokens.input_tokens, None);
        ledger.record(record(key(1), None)).unwrap();
        ledger.settle(&key(1));
        assert_eq!(ledger.totals(), ledger.totals_since(0, None));
        assert_eq!(
            ledger
                .changed_after(0)
                .into_iter()
                .map(|record| record.key)
                .collect::<Vec<_>>(),
            [key(2), key(0), key(1)]
        );
        assert_eq!(ledger.changed_after(4)[0].key, key(1));
        assert_eq!(ledger.changed_after(u64::MAX), []);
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

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum PricingBasis {
    Disabled,
    Catalog(String),
    Custom(String),
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct GenerationAccounting {
    pub(crate) contribution: ContributionKey,
    #[serde(with = "time::serde::rfc3339")]
    pub(crate) request_start: OffsetDateTime,
    pub(crate) pricing: Option<PricingBasis>,
}

#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct UsageCheckpoint {
    snapshot: UsageSnapshot,
    acknowledged: u64,
    pub(crate) uncertain: Option<UsageAck>,
    last_changed: Vec<(ContributionKey, u64)>,
    calls: Vec<ModelCallId>,
    holds: Vec<GenerationEvidence>,
    native_effects: Vec<NativeEffectEvidence>,
    rejected_calls: Vec<(CallKey, EffectDisposition)>,
    provisional: Option<GenerationEvidence>,
    accounting_gap: Option<GenerationEvidence>,
    unfenced: Vec<(GenerationBinding, Option<ModelCallId>)>,
    generation: Option<GenerationAccounting>,
}

pub(crate) fn resolve_native_effects(
    pending: &mut Vec<NativeEffectEvidence>,
    evidence: &GenerationEvidence,
) {
    pending.retain(|effect| !evidence.native_effects.contains(effect));
}

impl UsageCheckpoint {
    pub(crate) fn pricing_basis(&self) -> Option<&PricingBasis> {
        self.generation.as_ref()?.pricing.as_ref()
    }

    pub(crate) fn snapshot(&self) -> &UsageSnapshot {
        &self.snapshot
    }
    pub(crate) fn acknowledged(&self) -> u64 {
        self.acknowledged
    }

    pub(crate) fn empty() -> Self {
        Ledger::new(UsageId::new(uuid::Uuid::new_v4().to_string())).checkpoint(None)
    }

    pub(crate) fn positions(&self, lineage: &LineageId) -> Option<Vec<u64>> {
        let scope = &self.snapshot.scope;
        if scope.usage_id.as_str().is_empty()
            || self.acknowledged > scope.sequence
            || self.snapshot.records.len() > MAX_USAGE_RECORDS
            || self.uncertain.as_ref().is_some_and(|offer| {
                offer.scope.usage_id != scope.usage_id
                    || offer.scope.sequence > scope.sequence
                    || offer.scope.sequence <= self.acknowledged
                    || offer.after_sequence >= offer.scope.sequence
                    || (offer.after_sequence != 0 && offer.after_sequence != self.acknowledged)
                    || offer.writer.as_str().is_empty()
            })
        {
            return None;
        }
        let known_calls: BTreeSet<_> = self.calls.iter().collect();
        let mut positions: BTreeMap<_, _> = self
            .last_changed
            .iter()
            .map(|(key, seq)| (key, *seq))
            .collect();
        if known_calls.len() != self.calls.len()
            || known_calls.iter().any(|call| call.as_str().is_empty())
            || positions.len() != self.last_changed.len()
            || positions.len() != self.snapshot.records.len()
        {
            return None;
        }
        let mut calls = BTreeSet::new();
        let mut cursors = BTreeMap::new();
        let mut ordered = Vec::with_capacity(positions.len());
        for record in &self.snapshot.records {
            let last = positions.remove(&record.key)?;
            if &record.lineage_id != lineage
                || record.key.usage_id != scope.usage_id
                || record.revision == 0
                || record.revision > last
                || last > scope.sequence
                || !known_calls.contains(&record.call_id)
                || !calls.insert(&record.call_id)
                || cursors.insert(last, record.revision).is_some()
            {
                return None;
            }
            ordered.push(last);
        }
        if self.holds.iter().any(|hold| {
            !known_calls.contains(&hold.call_id)
                || hold.binding.contribution.usage_id != scope.usage_id
        }) || self
            .holds
            .iter()
            .map(|hold| &hold.call_id)
            .collect::<BTreeSet<_>>()
            .len()
            != self.holds.len()
        {
            return None;
        }
        let mut revisions = 0u64;
        for (last, revision) in cursors {
            revisions = revisions.checked_add(revision)?;
            if revisions > last {
                return None;
            }
        }
        (revisions == scope.sequence).then_some(ordered)
    }

    pub(crate) fn verified_generation(&mut self, evidence: &GenerationEvidence) {
        resolve_native_effects(&mut self.native_effects, evidence);
    }

    pub(crate) fn unresolved(&self) -> bool {
        !(self.holds.is_empty() && self.native_effects.is_empty() && self.unfenced.is_empty())
            || self.accounting_gap.is_some()
            || self.provisional.is_some()
            || self.uncertain.is_some()
    }
}

impl Ledger {
    pub(crate) fn checkpoint(&self, uncertain: Option<&UsageAck>) -> UsageCheckpoint {
        UsageCheckpoint {
            snapshot: self.snapshot.clone(),
            acknowledged: self.acknowledged,
            uncertain: uncertain.cloned(),
            last_changed: self
                .last_changed
                .iter()
                .map(|(key, (sequence, ..))| (key.clone(), *sequence))
                .collect(),
            calls: self.call_ids.iter().cloned().collect(),
            holds: self.pending.holds.clone(),
            native_effects: self.pending.native_effects.clone(),
            rejected_calls: self.pending.rejected_calls.clone(),
            provisional: self.pending.provisional.clone(),
            accounting_gap: self.pending.accounting_gap.clone(),
            unfenced: self.pending.unfenced.clone(),
            generation: self.generation.clone(),
        }
    }

    fn restore(
        mut saved: UsageCheckpoint,
        lineage: &LineageId,
        suspension: Option<&ProviderSuspension>,
    ) -> Result<Self, SafeFailure> {
        let invalid = usage_resume_required;
        let positions = saved.positions(lineage).ok_or_else(invalid)?;
        if saved.provisional.is_some()
            || saved.accounting_gap.is_some()
            || !saved.unfenced.is_empty()
        {
            return Err(invalid());
        }
        let mut ledger =
            Self::try_new(saved.snapshot.scope.usage_id.clone()).ok_or_else(invalid)?;
        ledger.call_ids = std::mem::take(&mut saved.calls).into_iter().collect();
        for (index, (record, last)) in saved.snapshot.records.iter().zip(positions).enumerate() {
            let bytes = compact_bytes(record, RECORD_RESERVATION - 1).ok_or_else(invalid)? + 1;
            ledger
                .last_changed
                .insert(record.key.clone(), (last, index, bytes));
            ledger.changed_order.insert(last, index);
            ledger.settled_bytes += bytes;
        }
        if ledger.settled_bytes > MAX_USAGE_SNAPSHOT_BYTES {
            return Err(invalid());
        }
        ledger.restore_hold(&saved, suspension)?;
        for record in &saved.snapshot.records {
            if !ledger.open.contains_key(&record.key) {
                add_usage(&mut ledger.settled_totals, &record.usage.counts);
            }
        }
        ledger.snapshot = saved.snapshot;
        ledger.acknowledged = saved.acknowledged;
        ledger.generation = saved.generation;
        ledger.pending.holds = saved.holds;
        ledger.pending.native_effects = saved.native_effects;
        ledger.pending.rejected_calls = saved.rejected_calls;
        Ok(ledger)
    }

    fn restore_hold(
        &mut self,
        saved: &UsageCheckpoint,
        suspension: Option<&ProviderSuspension>,
    ) -> Result<(), SafeFailure> {
        let invalid = usage_resume_required;
        match suspension {
            Some(suspension) => {
                let [hold] = &saved.holds[..] else {
                    return Err(invalid());
                };
                let key = suspension.contribution();
                let (_, index, bytes) = *self.last_changed.get(key).ok_or_else(invalid)?;
                let record = &saved.snapshot.records[index];
                if hold.call_id != *suspension.call_id()
                    || record.call_id != hold.call_id
                    || hold.binding.contribution != *key
                    || hold.dispatch != DispatchEvidence::Dispatched
                    || hold.binding.run != *suspension.run()
                    || hold.binding.attempt != *suspension.attempt()
                    || hold.binding.response != *suspension.assembler().response_id()
                    || !hold
                        .binding
                        .route
                        .origin
                        .is_compatible_with(suspension.origin())
                    || hold.usage != *suspension.usage()
                    || record.usage != hold.usage.usage
                    || saved
                        .generation
                        .as_ref()
                        .is_none_or(|generation| generation.contribution != *key)
                    || UsageAccumulator::from_state(hold.usage.clone()).is_err()
                {
                    return Err(invalid());
                }
                self.settled_bytes -= bytes;
                if self.settled_bytes + RECORD_RESERVATION > MAX_USAGE_SNAPSHOT_BYTES {
                    return Err(invalid());
                }
                self.open.insert(key.clone(), RECORD_RESERVATION);
                self.reserved_bytes = RECORD_RESERVATION;
                self.open_with_records = 1;
            }
            None if !saved.holds.is_empty()
                || saved.generation.is_some()
                || !saved.native_effects.is_empty() =>
            {
                return Err(invalid());
            }
            None => {}
        }
        Ok(())
    }
}

pub(crate) fn usage_resume_required() -> SafeFailure {
    failure(
        ErrorKind::InputOrBinding,
        "usage_resume_required",
        "Continuation requires the exact accounted generation and a current usage writer fence.",
    )
}
