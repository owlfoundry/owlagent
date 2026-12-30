use std::{
    collections::{BTreeMap, BTreeSet},
    io,
};

use serde::{Deserialize, Serialize};

use crate::{
    ContributionKey, LineageId, ModelCallId, ModelCostQuote, PriceContext, TargetOccurrence,
    UsageId,
};

/// Inclusive normalized totals and independent breakdowns. Unknown and measured zero differ.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Usage {
    pub input_tokens: Option<u64>,
    pub output_tokens: Option<u64>,
    pub cache_read_tokens: Option<u64>,
    pub cache_write_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_write_5m_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_write_1h_tokens: Option<u64>,
    pub reasoning_tokens: Option<u64>,
    #[serde(default)]
    pub input_modalities: ModalityUsage,
    #[serde(default)]
    pub output_modalities: ModalityUsage,
    #[serde(default)]
    pub intersections: UsageIntersections,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ModalityUsage {
    pub audio_tokens: Option<u64>,
    pub other_tokens: Option<u64>,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UsageIntersections {
    pub cache_read_audio: Option<u64>,
    pub cache_read_other: Option<u64>,
    pub cache_write_audio: Option<u64>,
    pub cache_write_other: Option<u64>,
    pub reasoning_audio: Option<u64>,
    pub reasoning_other: Option<u64>,
}

macro_rules! usage_counters {
    ($($counter:ident => $($field:ident).+),+ $(,)?) => {
        /// Fixed counter names used for semantics, diagnostics, and exact partitioning.
        #[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
        #[serde(rename_all = "snake_case")]
        pub enum UsageCounter { $($counter),+ }

        impl UsageCounter {
            const ALL: [Self; usage_counters!(@len $($counter),+)] = [$(Self::$counter),+];
        }

        impl Usage {
            #[must_use]
            pub fn count(&self, counter: UsageCounter) -> Option<u64> {
                match counter { $(UsageCounter::$counter => self.$($field).+),+ }
            }

            fn set(&mut self, counter: UsageCounter, count: Option<u64>) {
                match counter { $(UsageCounter::$counter => self.$($field).+ = count),+ }
            }
        }
    };
    (@len $($counter:ident),+) => { [$(stringify!($counter)),+].len() };
}

usage_counters!(
    Input => input_tokens, Output => output_tokens,
    CacheRead => cache_read_tokens, CacheWrite => cache_write_tokens, Reasoning => reasoning_tokens,
    InputAudio => input_modalities.audio_tokens, InputOther => input_modalities.other_tokens,
    OutputAudio => output_modalities.audio_tokens, OutputOther => output_modalities.other_tokens,
    CacheReadAudio => intersections.cache_read_audio, CacheReadOther => intersections.cache_read_other,
    CacheWriteAudio => intersections.cache_write_audio, CacheWriteOther => intersections.cache_write_other,
    ReasoningAudio => intersections.reasoning_audio, ReasoningOther => intersections.reasoning_other,
    CacheWrite5m => cache_write_5m_tokens, CacheWrite1h => cache_write_1h_tokens,
);

use UsageCounter as Counter;

/// Two disjoint axes within one inclusive directional total. A cell is their intersection.
#[derive(Clone, Copy)]
pub(crate) struct Direction {
    pub total: Counter,
    pub rows: &'static [Counter],
    pub columns: &'static [Counter],
    pub intersections: &'static [&'static [Counter]],
}

pub(crate) const DIRECTIONS: [Direction; 2] = [
    Direction {
        total: Counter::Input,
        rows: &[Counter::CacheRead, Counter::CacheWrite],
        columns: &[Counter::InputAudio, Counter::InputOther],
        intersections: &[
            &[Counter::CacheReadAudio, Counter::CacheReadOther],
            &[Counter::CacheWriteAudio, Counter::CacheWriteOther],
        ],
    },
    Direction {
        total: Counter::Output,
        rows: &[Counter::Reasoning],
        columns: &[Counter::OutputAudio, Counter::OutputOther],
        intersections: &[&[Counter::ReasoningAudio, Counter::ReasoningOther]],
    },
];

impl Usage {
    /// Checks inclusive directional totals, disjoint subsets and known overlaps.
    ///
    /// # Errors
    /// Rejects contradictory measures and overflow, regardless of which fields a tariff prices.
    pub fn validate_counts(&self) -> Result<(), UsageIssueKind> {
        self.check_cache_write()?;
        for direction in DIRECTIONS {
            direction.check(self)?;
        }
        Ok(())
    }

    fn check_cache_write(&self) -> Result<(), UsageIssueKind> {
        let ttl_sum = u128::from(self.cache_write_5m_tokens.unwrap_or_default())
            + u128::from(self.cache_write_1h_tokens.unwrap_or_default());
        if self
            .cache_write_tokens
            .is_some_and(|total| ttl_sum > u128::from(total))
        {
            return Err(UsageIssueKind::ConflictingCounts);
        }
        let ttl_sum = u64::try_from(ttl_sum).map_err(|_| UsageIssueKind::Overflow)?;
        // A partially reported retention split still provides a lower bound for writes.
        if self.cache_write_tokens.is_none() && ttl_sum != 0 {
            let cells = self
                .intersections
                .cache_write_audio
                .unwrap_or_default()
                .checked_add(self.intersections.cache_write_other.unwrap_or_default())
                .ok_or(UsageIssueKind::Overflow)?;
            let mut bounded = *self;
            bounded.cache_write_tokens = Some(ttl_sum.max(cells));
            DIRECTIONS[0].check(&bounded)?;
        }
        Ok(())
    }

    #[must_use]
    pub fn total_tokens(&self) -> Option<u64> {
        self.input_tokens?.checked_add(self.output_tokens?)
    }

    /// Difference from a verified previous generation baseline, counter by counter.
    #[must_use]
    pub fn since(&self, baseline: &Self) -> Self {
        let mut delta = Self::default();
        for counter in Counter::ALL {
            delta.set(
                counter,
                self.count(counter)
                    .zip(baseline.count(counter))
                    .and_then(|(current, prior)| current.checked_sub(prior)),
            );
        }
        delta
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SubsetInclusion {
    Inclusive,
    Excluded,
    Unknown,
}

/// Raw totals and separately reported subsets. For each observed subset, an omitted inclusion
/// has the same meaning as `Unknown`. Omit the entry entirely for unreported dimensions.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RawUsageReport {
    pub counts: Usage,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub inclusion: BTreeMap<UsageCounter, SubsetInclusion>,
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UsageIssueKind {
    UnknownInclusion,
    MissingExcludedCount,
    MissingIntersection,
    ConflictingCounts,
    Overflow,
    UnknownUpdateMode,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UsageIssue {
    pub counter: UsageCounter,
    pub kind: UsageIssueKind,
    /// Count and inclusion evidence from normalization. Contains no provider payload.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub evidence: Option<RawUsageReport>,
}

impl UsageIssue {
    fn key(&self) -> (UsageCounter, UsageIssueKind) {
        (self.counter, self.kind)
    }
}

/// Normalized contribution with structured evidence for unavailable or conflicting counts.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RequestUsage {
    pub counts: Usage,
    /// One issue per counter and kind; repeated evidence retains the latest raw report.
    pub issues: Vec<UsageIssue>,
}

impl RequestUsage {
    fn invalidate(&mut self, counter: Counter, kind: UsageIssueKind) {
        self.counts.set(counter, None);
        self.remember_issue(&UsageIssue {
            counter,
            kind,
            evidence: None,
        });
    }

    fn remember_issue(&mut self, issue: &UsageIssue) {
        if let Some(existing) = self
            .issues
            .iter_mut()
            .find(|existing| existing.key() == issue.key())
        {
            if issue.evidence.is_some() {
                existing.clone_from(issue);
            }
        } else {
            self.issues.push(issue.clone());
        }
    }

    fn check_issues(&self) -> Result<(), UsageMergeError> {
        let mut keys = BTreeSet::new();
        if self.issues.iter().all(|issue| keys.insert(issue.key())) {
            Ok(())
        } else {
            Err(UsageMergeError::DuplicateUsageIssue)
        }
    }

    fn validate_direction(&mut self, direction: Direction) {
        if let Err(kind) = direction.check(&self.counts) {
            self.invalidate(direction.total, kind);
        }
    }

    fn validate_cache_write(&mut self) {
        if let Err(kind) = self.counts.check_cache_write() {
            self.invalidate(Counter::Input, kind);
        }
    }

    fn validate_counts(&mut self) {
        self.validate_cache_write();
        for direction in DIRECTIONS {
            self.validate_direction(direction);
        }
    }
}

impl RawUsageReport {
    #[must_use]
    pub fn normalize(&self) -> RequestUsage {
        // Retention buckets are children of cache writes, never separate additions to input.
        let mut raw = self.clone();
        if raw.counts.cache_write_tokens.is_none() {
            raw.counts.cache_write_tokens = raw
                .counts
                .cache_write_5m_tokens
                .zip(raw.counts.cache_write_1h_tokens)
                .and_then(|(short, long)| short.checked_add(long));
        }
        let mut result = RequestUsage {
            counts: raw.counts,
            issues: Vec::new(),
        };
        for direction in DIRECTIONS {
            match raw.normalize_direction(direction) {
                Ok(count) => result.counts.set(direction.total, count),
                Err(kind) => result.invalidate(direction.total, kind),
            }
            result.validate_direction(direction);
        }
        result.validate_cache_write();
        for issue in &mut result.issues {
            issue.evidence = Some(self.clone());
        }
        result
    }

    fn normalize_direction(&self, direction: Direction) -> Result<Option<u64>, UsageIssueKind> {
        use SubsetInclusion::{Excluded, Inclusive, Unknown};
        let Some(raw_total) = self.counts.count(direction.total) else {
            return Ok(None);
        };
        // Separately reported exclusions must not make impossible inclusive counts look valid.
        let is_inclusive = |counter| self.inclusion.get(&counter) == Some(&Inclusive);
        let mut inclusive = Usage::default();
        inclusive.set(direction.total, Some(raw_total));
        for &subset in direction.rows.iter().chain(direction.columns) {
            if is_inclusive(subset) {
                inclusive.set(subset, self.counts.count(subset));
            }
        }
        for (row, &row_counter) in direction.rows.iter().enumerate() {
            for (column, &column_counter) in direction.columns.iter().enumerate() {
                if is_inclusive(row_counter) && is_inclusive(column_counter) {
                    let intersection = direction.intersections[row][column];
                    inclusive.set(intersection, self.counts.count(intersection));
                }
            }
        }
        direction.check(&inclusive)?;

        let mut total = u128::from(raw_total);
        for &subset in direction.rows.iter().chain(direction.columns) {
            match (
                self.counts.count(subset),
                self.inclusion.get(&subset).copied(),
            ) {
                (_, Some(Inclusive)) | (Some(0), _) | (None, None) => (),
                (Some(value), Some(Excluded)) => total += u128::from(value),
                (None, Some(Excluded)) => return Err(UsageIssueKind::MissingExcludedCount),
                (_, Some(Unknown) | None) => return Err(UsageIssueKind::UnknownInclusion),
            }
        }
        for (row, &direction_row) in direction.rows.iter().enumerate() {
            for (column, &modality) in direction.columns.iter().enumerate() {
                let exclusions = (
                    self.inclusion.get(&direction_row) == Some(&Excluded),
                    self.inclusion.get(&modality) == Some(&Excluded),
                );
                if exclusions == (true, true) {
                    let overlap = direction
                        .overlap(&self.counts, row, column)
                        .ok_or(UsageIssueKind::MissingIntersection)?;
                    total = total
                        .checked_sub(u128::from(overlap))
                        .ok_or(UsageIssueKind::ConflictingCounts)?;
                } else if (exclusions.0 && self.inclusion.get(&modality) == Some(&Inclusive)
                    || exclusions.1 && self.inclusion.get(&direction_row) == Some(&Inclusive))
                    && direction
                        .overlap(&self.counts, row, column)
                        .is_some_and(|overlap| overlap != 0)
                {
                    return Err(UsageIssueKind::ConflictingCounts);
                }
            }
        }
        u64::try_from(total)
            .map(Some)
            .map_err(|_| UsageIssueKind::Overflow)
    }
}

impl Direction {
    pub(crate) fn overlap(self, counts: &Usage, row: usize, col: usize) -> Option<u64> {
        counts.count(self.intersections[row][col]).or_else(|| {
            (counts.count(self.rows[row]) == Some(0) || counts.count(self.columns[col]) == Some(0))
                .then_some(0)
        })
    }

    /// Check observed disjoint sums, overlap upper bounds, and known lower bounds on the union.
    pub(crate) fn check(self, counts: &Usage) -> Result<(), UsageIssueKind> {
        let sum = |counters: &[Counter]| {
            counters
                .iter()
                .filter_map(|&counter| counts.count(counter))
                .map(u128::from)
                .sum::<u128>()
        };
        let within = |value: u128, limit: Option<u64>| {
            if value > u128::from(u64::MAX) {
                return Err(UsageIssueKind::Overflow);
            }
            if limit.is_some_and(|limit| value > u128::from(limit)) {
                return Err(UsageIssueKind::ConflictingCounts);
            }
            Ok(())
        };
        let total = counts.count(self.total);
        within(sum(self.rows), total)?;
        within(sum(self.columns), total)?;
        within(self.intersections.iter().map(|row| sum(row)).sum(), total)?;
        let mut known_union = 0;
        for (row, &counter) in self.rows.iter().enumerate() {
            let row_count = counts.count(counter);
            let cell_sum = sum(self.intersections[row]);
            within(cell_sum, row_count)?;
            known_union += u128::from(row_count.unwrap_or_default()).max(cell_sum);
        }
        within(known_union, total)?;
        let mut columns_union = 0;
        for (column, &counter) in self.columns.iter().enumerate() {
            let col_count = counts.count(counter);
            let cell_sum = self
                .intersections
                .iter()
                .filter_map(|row| counts.count(row[column]))
                .map(u128::from)
                .sum();
            within(cell_sum, col_count)?;
            columns_union += u128::from(col_count.unwrap_or_default()).max(cell_sum);
        }
        within(columns_union, total)?;
        // Disjoint marginals on each axis form a union across the two axes. Require the
        // measured bounds for every fully known rectangle (at most 2×2), not just each cell.
        for rows in 1..(1 << self.rows.len()) {
            for columns in 1..(1 << self.columns.len()) {
                if let Some(union) = self.known_union(counts, rows, columns) {
                    within(union, total)?;
                }
            }
        }
        Ok(())
    }

    fn known_union(self, counts: &Usage, rows: usize, columns: usize) -> Option<u128> {
        let selected = |len, mask| (0..len).filter(move |&index| mask & (1_usize << index) != 0);
        let mut marginals = 0;
        let mut overlaps = 0;
        for row in selected(self.rows.len(), rows) {
            marginals += u128::from(counts.count(self.rows[row])?);
            for col in selected(self.columns.len(), columns) {
                overlaps += u128::from(counts.count(self.intersections[row][col])?);
            }
        }
        for col in selected(self.columns.len(), columns) {
            marginals += u128::from(counts.count(self.columns[col])?);
        }
        // Cells outside both selected axes are disjoint from their union.
        let outside = (0..self.rows.len())
            .filter(|&row| rows & (1 << row) == 0)
            .flat_map(|row| {
                (0..self.columns.len())
                    .filter(move |&col| columns & (1 << col) == 0)
                    .filter_map(move |col| counts.count(self.intersections[row][col]))
            })
            .map(u128::from)
            .sum::<u128>();
        Some(marginals - overlaps + outside)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UsageUpdateMode {
    Cumulative,
    Incremental,
    Unknown,
}

/// A positioned update of normalized counts and evidence from one generation.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UsageUpdate {
    pub position: u64,
    pub mode: UsageUpdateMode,
    pub usage: RequestUsage,
}

/// Detached baseline and replay evidence for one generation. No position history is retained.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UsageAccumulatorState {
    pub usage: RequestUsage,
    pub last_position: Option<u64>,
    pub last_update: Option<UsageUpdate>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct UsageAccumulator {
    usage: RequestUsage,
    last_update: Option<UsageUpdate>,
}

impl UsageAccumulator {
    #[must_use]
    pub fn usage(&self) -> &RequestUsage {
        &self.usage
    }

    #[must_use]
    pub fn position(&self) -> Option<u64> {
        self.last_update.as_ref().map(|update| update.position)
    }

    #[must_use]
    pub fn export_state(&self) -> UsageAccumulatorState {
        UsageAccumulatorState {
            usage: self.usage.clone(),
            last_position: self.position(),
            last_update: self.last_update.clone(),
        }
    }

    /// Restores the baseline and evidence needed to recognize a replay at its high-water mark.
    ///
    /// # Errors
    /// Rejects inconsistent baseline or cursor evidence and duplicate issue keys.
    pub fn from_state(state: UsageAccumulatorState) -> Result<Self, UsageMergeError> {
        match &state.last_update {
            Some(update) if state.last_position == Some(update.position) => {
                update.usage.check_issues()?;
                let counts = &state.usage.counts;
                let compatible = match update.mode {
                    UsageUpdateMode::Cumulative => true,
                    UsageUpdateMode::Incremental => Counter::ALL.into_iter().all(|counter| {
                        counts.count(counter).is_none_or(|base| {
                            update
                                .usage
                                .counts
                                .count(counter)
                                .is_some_and(|inc| base >= inc)
                        })
                    }),
                    UsageUpdateMode::Unknown => Counter::ALL
                        .into_iter()
                        .all(|counter| counts.count(counter).is_none()),
                };
                let mut baseline = if update.mode == UsageUpdateMode::Cumulative {
                    update.usage.clone()
                } else {
                    state.usage.clone()
                };
                baseline.validate_counts();
                if !compatible || baseline != state.usage {
                    return Err(UsageMergeError::InvalidAccumulatorState);
                }
            }
            None if state.last_position.is_none() && state.usage == RequestUsage::default() => (),
            _ => return Err(UsageMergeError::InvalidAccumulatorState),
        }
        state.usage.check_issues()?;
        Ok(Self {
            usage: state.usage,
            last_update: state.last_update,
        })
    }

    /// Advances the high-water mark. Older updates are ignored; a replay at the current position
    /// is idempotent only when it carries identical counts, mode and evidence.
    ///
    /// # Errors
    /// Rejects conflicting evidence at the current position or duplicate issue keys in new updates.
    pub fn apply(&mut self, update: UsageUpdate) -> Result<bool, UsageMergeError> {
        if let Some(prior) = &self.last_update {
            match update.position.cmp(&prior.position) {
                std::cmp::Ordering::Less => return Ok(false),
                std::cmp::Ordering::Equal if &update == prior => return Ok(false),
                std::cmp::Ordering::Equal => return Err(UsageMergeError::ConflictingPosition),
                std::cmp::Ordering::Greater => (),
            }
        }
        update.usage.check_issues()?;
        if update.mode == UsageUpdateMode::Cumulative
            || (update.mode == UsageUpdateMode::Incremental && self.last_update.is_none())
        {
            self.usage.clone_from(&update.usage);
        } else {
            for issue in &update.usage.issues {
                self.usage.remember_issue(issue);
            }
            for counter in Counter::ALL {
                let prior = self.usage.counts.count(counter);
                let increment = update.usage.counts.count(counter);
                match (update.mode, prior, increment) {
                    (UsageUpdateMode::Incremental, Some(prior), Some(increment)) => {
                        if let Some(sum) = prior.checked_add(increment) {
                            self.usage.counts.set(counter, Some(sum));
                        } else {
                            self.usage.invalidate(counter, UsageIssueKind::Overflow);
                        }
                    }
                    (UsageUpdateMode::Unknown, _, _) if prior.is_some() || increment.is_some() => {
                        self.usage
                            .invalidate(counter, UsageIssueKind::UnknownUpdateMode);
                    }
                    (UsageUpdateMode::Unknown | UsageUpdateMode::Incremental, _, _) => {
                        self.usage.counts.set(counter, None);
                    }
                    (UsageUpdateMode::Cumulative, _, _) => unreachable!("handled above"),
                }
            }
        }
        self.usage.validate_counts();
        self.last_update = Some(update);
        Ok(true)
    }
}

pub const MAX_USAGE_RECORDS: usize = 10_000;
pub const MAX_USAGE_SNAPSHOT_BYTES: usize = 16 * 1024 * 1024;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ModelUsageSource {
    Primary,
    Review,
    MediaUnderstanding,
    Compaction,
    Realtime,
    Detached,
    ExternalPeer,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ModelUsageRecord {
    pub key: ContributionKey,
    pub call_id: ModelCallId,
    pub revision: u64,
    pub provider: String,
    pub model: String,
    pub selected_model_id: Option<String>,
    pub lineage_id: LineageId,
    pub source: ModelUsageSource,
    pub tool: Option<TargetOccurrence>,
    pub usage: RequestUsage,
    #[serde(default, skip_serializing_if = "PriceContext::is_empty")]
    pub price_context: PriceContext,
    pub valuation: ModelCostQuote,
    pub context: Option<ContextBreakdown>,
}

impl ModelUsageRecord {
    /// Compare generation attribution once the contribution key matches.
    #[must_use]
    pub fn same_attribution(&self, other: &Self) -> bool {
        self.call_id == other.call_id
            && self.provider == other.provider
            && self.model == other.model
            && self.selected_model_id == other.selected_model_id
            && self.lineage_id == other.lineage_id
            && self.source == other.source
            && self.tool == other.tool
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UsageScope {
    pub usage_id: UsageId,
    pub sequence: u64,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UsageSnapshot {
    pub scope: UsageScope,
    pub records: Vec<ModelUsageRecord>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum UsageMergeError {
    #[error("different usage update at the current position")]
    ConflictingPosition,
    #[error("invalid usage accumulator baseline or cursor")]
    InvalidAccumulatorState,
    #[error("usage repeats an issue for the same counter and kind")]
    DuplicateUsageIssue,
    #[error("usage record is outside its snapshot scope")]
    ScopeMismatch,
    #[error("snapshot repeats a contribution key")]
    DuplicateRecord,
    #[error("different records share a revision in one contribution")]
    ConflictingRevision,
    #[error("usage revision changes the generation attribution")]
    ConflictingAttribution,
    #[error("usage sequence is exhausted")]
    SequenceOverflow,
    #[error("usage record or snapshot byte limit exceeded")]
    CapacityExceeded,
    #[error("usage snapshot cannot be serialized")]
    Serialization,
}

impl UsageSnapshot {
    /// Checks a detached snapshot before using it as a merge baseline.
    ///
    /// # Errors
    /// Rejects scope, duplicate identity, and capacity violations.
    pub fn validate(&self) -> Result<(), UsageMergeError> {
        if self.records.len() > MAX_USAGE_RECORDS {
            return Err(UsageMergeError::CapacityExceeded);
        }
        let mut keys = BTreeSet::new();
        for record in &self.records {
            if record.key.usage_id != self.scope.usage_id {
                return Err(UsageMergeError::ScopeMismatch);
            }
            if !keys.insert(&record.key) {
                return Err(UsageMergeError::DuplicateRecord);
            }
        }
        self.check_bytes()
    }

    /// Merges into a valid snapshot. Only a new contribution or higher revision advances sequence.
    ///
    /// # Errors
    /// Rejects conflicting or out-of-scope records, insufficient capacity, and sequence overflow
    /// without changing the snapshot.
    pub fn merge_record(&mut self, record: ModelUsageRecord) -> Result<bool, UsageMergeError> {
        if record.key.usage_id != self.scope.usage_id {
            return Err(UsageMergeError::ScopeMismatch);
        }
        let existing = self
            .records
            .iter()
            .position(|prior| prior.key == record.key);
        if let Some(index) = existing {
            let prior = &self.records[index];
            match record.revision.cmp(&prior.revision) {
                std::cmp::Ordering::Less => return Ok(false),
                std::cmp::Ordering::Equal if &record == prior => return Ok(false),
                std::cmp::Ordering::Equal => return Err(UsageMergeError::ConflictingRevision),
                std::cmp::Ordering::Greater => {
                    if !record.same_attribution(prior) {
                        return Err(UsageMergeError::ConflictingAttribution);
                    }
                }
            }
        } else if self.records.len() >= MAX_USAGE_RECORDS {
            return Err(UsageMergeError::CapacityExceeded);
        }
        let sequence = self
            .scope
            .sequence
            .checked_add(1)
            .ok_or(UsageMergeError::SequenceOverflow)?;
        let old_sequence = std::mem::replace(&mut self.scope.sequence, sequence);
        let prior = if let Some(index) = existing {
            Some(std::mem::replace(&mut self.records[index], record))
        } else {
            self.records.push(record);
            None
        };
        if let Err(error) = self.check_bytes() {
            self.scope.sequence = old_sequence;
            if let (Some(index), Some(prior)) = (existing, prior) {
                self.records[index] = prior;
            } else {
                self.records.pop();
            }
            return Err(error);
        }
        Ok(true)
    }

    fn check_bytes(&self) -> Result<(), UsageMergeError> {
        let mut bytes = SnapshotBytes::default();
        serde_json::to_writer(&mut bytes, self).map_err(|_| {
            if bytes.exceeded {
                UsageMergeError::CapacityExceeded
            } else {
                UsageMergeError::Serialization
            }
        })
    }
}

#[derive(Default)]
struct SnapshotBytes {
    written: usize,
    exceeded: bool,
}

impl io::Write for SnapshotBytes {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        if buf.len() > MAX_USAGE_SNAPSHOT_BYTES - self.written {
            self.exceeded = true;
            return Err(io::Error::other("usage snapshot byte limit exceeded"));
        }
        self.written += buf.len();
        Ok(buf.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ContextMeasurementMethod {
    #[default]
    #[serde(rename = "text_characters_v1")]
    TextCharacters,
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ContextGroup {
    System,
    Tools,
    Skills,
    Memory,
    EnvironmentContext,
    RuntimeState,
    Conversation,
    ToolCalls,
    Other,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ContextTextKind<'a> {
    Text(&'a str),
    Arguments(&'a serde_json::Value),
    Result(&'a serde_json::Value),
}

/// A transient projected occurrence. Its source version key is never included in the breakdown.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ContextOccurrence<'a> {
    pub group: ContextGroup,
    pub version: Option<&'a str>,
    pub text: ContextTextKind<'a>,
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UnmeasuredMedia {
    Audio,
    Image,
    Video,
    Document,
    Other,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ContextItemUsage {
    pub characters: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub occurrences: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub distinct_versions: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub calls: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub argument_characters: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result_characters: Option<u64>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ContextGroupUsage {
    pub characters: u64,
    /// A subset of `characters`: projected visible reasoning text only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub visible_reasoning_characters: Option<u64>,
    /// Occurrences whose media payload is not included in the character measurement.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub unmeasured_media: BTreeMap<UnmeasuredMedia, u64>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub items: BTreeMap<String, ContextItemUsage>,
    #[serde(default, skip_serializing_if = "is_zero_u32")]
    pub omitted_items: u32,
}

#[expect(
    clippy::trivially_copy_pass_by_ref,
    reason = "Serde predicates take a reference"
)]
const fn is_zero_u32(value: &u32) -> bool {
    *value == 0
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ContextBreakdown {
    pub method: ContextMeasurementMethod,
    pub counted_input_characters: u64,
    pub groups: BTreeMap<ContextGroup, ContextGroupUsage>,
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub unmeasured_content: BTreeSet<UnmeasuredMedia>,
}

#[derive(Debug, thiserror::Error)]
pub enum ContextMeasurementError {
    #[error("context measurement counter exhausted")]
    LimitExceeded,
    #[error("structured context cannot be represented as compact JSON")]
    InvalidStructuredContent(#[from] serde_json::Error),
}

/// Counts characters as Unicode scalar values, including whitespace.
#[must_use]
pub fn text_characters(text: &str) -> usize {
    text.chars().count()
}

#[derive(Default)]
struct Utf8CharCountWriter(usize);

impl io::Write for Utf8CharCountWriter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        // JSON is valid UTF-8. Each scalar contributes exactly one non-continuation
        // byte, even when the serializer splits a scalar across writes.
        self.0 = self
            .0
            .checked_add(bytes.iter().filter(|&&byte| byte & 0xc0 != 0x80).count())
            .ok_or_else(|| io::Error::other("context measurement counter exhausted"))?;
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn json_characters(value: &serde_json::Value) -> Result<usize, ContextMeasurementError> {
    let mut writer = Utf8CharCountWriter::default();
    serde_json::to_writer(&mut writer, value).map_err(|error| {
        if error.is_io() {
            ContextMeasurementError::LimitExceeded
        } else {
            error.into()
        }
    })?;
    Ok(writer.0)
}

impl ContextBreakdown {
    /// Measures projected occurrences and reports one `total` item per measured group.
    /// Text without version evidence counts as an occurrence but not as a distinct version.
    ///
    /// # Errors
    /// Rejects overflowing counters or unrepresentable structured content.
    pub fn measure<'a>(
        occurrences: impl IntoIterator<Item = ContextOccurrence<'a>>,
        calls: usize,
        media: impl IntoIterator<Item = UnmeasuredMedia>,
    ) -> Result<Self, ContextMeasurementError> {
        let mut totals = BTreeMap::<ContextGroup, ContextItemUsage>::new();
        let mut versions = BTreeSet::new();
        let mut counted_input_characters = 0_u64;
        for occurrence in occurrences {
            let item = totals.entry(occurrence.group).or_default();
            let (length, detail) = match occurrence.text {
                ContextTextKind::Text(text) => (text_characters(text), None),
                ContextTextKind::Arguments(value) => {
                    (json_characters(value)?, Some(&mut item.argument_characters))
                }
                ContextTextKind::Result(value) => {
                    (json_characters(value)?, Some(&mut item.result_characters))
                }
            };
            let length =
                u64::try_from(length).map_err(|_| ContextMeasurementError::LimitExceeded)?;
            if let Some(detail) = detail {
                add_characters(detail.get_or_insert(0), length)?;
            }
            add_characters(&mut item.characters, length)?;
            add_characters(&mut counted_input_characters, length)?;
            let occurrences = item.occurrences.get_or_insert(0);
            *occurrences = occurrences
                .checked_add(1)
                .ok_or(ContextMeasurementError::LimitExceeded)?;
            if let Some(version) = occurrence.version {
                let distinct = item.distinct_versions.get_or_insert(0);
                if versions.insert((occurrence.group, version)) {
                    *distinct = distinct
                        .checked_add(1)
                        .ok_or(ContextMeasurementError::LimitExceeded)?;
                }
            }
        }
        if calls != 0 {
            totals.entry(ContextGroup::ToolCalls).or_default().calls =
                Some(u32::try_from(calls).map_err(|_| ContextMeasurementError::LimitExceeded)?);
        }
        Ok(Self {
            method: ContextMeasurementMethod::TextCharacters,
            counted_input_characters,
            groups: totals
                .into_iter()
                .map(|(group, item)| {
                    (
                        group,
                        ContextGroupUsage {
                            characters: item.characters,
                            items: BTreeMap::from([("total".into(), item)]),
                            ..ContextGroupUsage::default()
                        },
                    )
                })
                .collect(),
            unmeasured_content: media.into_iter().collect(),
        })
    }
}

fn add_characters(total: &mut u64, length: u64) -> Result<(), ContextMeasurementError> {
    *total = total
        .checked_add(length)
        .ok_or(ContextMeasurementError::LimitExceeded)?;
    Ok(())
}

#[cfg(test)]
mod character_tests {
    use super::*;
    use std::io::Write;

    #[test]
    fn streamed_json_counts_escaped_and_multibyte_text() {
        let value = serde_json::json!({"é🚀": ["中\n\"\\", 7, null]});
        assert_eq!(
            json_characters(&value).unwrap(),
            value.to_string().chars().count()
        );
        let mut split = Utf8CharCountWriter::default();
        for byte in "aé中🚀".as_bytes() {
            split.write_all(std::slice::from_ref(byte)).unwrap();
        }
        assert_eq!(split.0, 4);
        let mut full = Utf8CharCountWriter(usize::MAX);
        assert!(full.write_all(b"a").is_err());
        assert_eq!(full.0, usize::MAX);
    }
}
