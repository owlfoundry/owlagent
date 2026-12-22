use std::{
    collections::{BTreeMap, BTreeSet},
    io,
};

use serde::{Deserialize, Serialize};

use crate::{ContributionKey, LineageId, ModelCallId, ModelCostQuote, TargetOccurrence, UsageId};

/// Inclusive normalized totals and independent breakdowns. Unknown and measured zero differ.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Usage {
    pub input_tokens: Option<u64>,
    pub output_tokens: Option<u64>,
    pub cache_read_tokens: Option<u64>,
    pub cache_write_tokens: Option<u64>,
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

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UsageIssueKind {
    UnknownInclusion,
    MissingExcludedCount,
    MissingIntersection,
    ConflictingCounts,
    Overflow,
    UnknownUpdateMode,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UsageIssue {
    pub counter: UsageCounter,
    pub kind: UsageIssueKind,
}

/// Normalized contribution with structured evidence for unavailable or conflicting counts.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RequestUsage {
    pub counts: Usage,
    pub issues: Vec<UsageIssue>,
}

impl RequestUsage {
    fn invalidate(&mut self, counter: Counter, kind: UsageIssueKind) {
        self.counts.set(counter, None);
        let issue = UsageIssue { counter, kind };
        if !self.issues.contains(&issue) {
            self.issues.push(issue);
        }
    }

    fn validate_counts(&mut self) {
        for direction in DIRECTIONS {
            if let Err(kind) = direction.check(&self.counts) {
                self.invalidate(direction.total, kind);
            }
        }
    }
}

impl RawUsageReport {
    #[must_use]
    pub fn normalize(&self) -> RequestUsage {
        let mut result = RequestUsage {
            counts: self.counts,
            issues: Vec::new(),
        };
        for direction in DIRECTIONS {
            match self.normalize_direction(direction) {
                Ok(count) => result.counts.set(direction.total, count),
                Err(kind) => result.invalidate(direction.total, kind),
            }
        }
        result.validate_counts();
        result
    }

    fn normalize_direction(&self, direction: Direction) -> Result<Option<u64>, UsageIssueKind> {
        use SubsetInclusion::{Excluded, Inclusive, Unknown};
        let Some(total) = self.counts.count(direction.total) else {
            return Ok(None);
        };
        let mut total = u128::from(total);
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
        // A pair of measured marginals must fit in the inclusive total once their overlap is removed.
        for (row, &row_counter) in self.rows.iter().enumerate() {
            for (column, &col_counter) in self.columns.iter().enumerate() {
                if let (Some(row_count), Some(col_count), Some(overlap)) = (
                    counts.count(row_counter),
                    counts.count(col_counter),
                    self.overlap(counts, row, column),
                ) {
                    within(
                        u128::from(row_count) + u128::from(col_count) - u128::from(overlap),
                        total,
                    )?;
                }
            }
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UsageUpdateMode {
    Cumulative,
    Incremental,
    Unknown,
}

/// A positioned update of already normalized counts from one generation.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UsageUpdate {
    pub position: u64,
    pub mode: UsageUpdateMode,
    pub counts: Usage,
}

/// One generation's high-water mark and observed updates, retained across continuation.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct UsageAccumulator {
    usage: RequestUsage,
    observed: BTreeMap<u64, UsageUpdate>,
}

impl UsageAccumulator {
    #[must_use]
    pub fn usage(&self) -> &RequestUsage {
        &self.usage
    }

    #[must_use]
    pub fn position(&self) -> Option<u64> {
        self.observed
            .last_key_value()
            .map(|(&position, _)| position)
    }

    /// Applies an update beyond the high-water mark. Older observations cannot revise the current
    /// baseline; repeated positions still have to carry the same evidence.
    ///
    /// # Errors
    /// Returns `ConflictingPosition` for different evidence at an observed position.
    pub fn apply(&mut self, update: UsageUpdate) -> Result<bool, UsageMergeError> {
        if let Some(prior) = self.observed.get(&update.position) {
            return if *prior == update {
                Ok(false)
            } else {
                Err(UsageMergeError::ConflictingPosition)
            };
        }
        let previous = self.position();
        self.observed.insert(update.position, update);
        if previous.is_some_and(|position| update.position < position) {
            return Ok(false);
        }
        if update.mode == UsageUpdateMode::Cumulative
            || (update.mode == UsageUpdateMode::Incremental && previous.is_none())
        {
            self.usage = RequestUsage {
                counts: update.counts,
                issues: Vec::new(),
            };
        } else {
            for counter in Counter::ALL {
                let prior = self.usage.counts.count(counter);
                let increment = update.counts.count(counter);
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
    pub valuation: ModelCostQuote,
    pub context: Option<ContextBreakdown>,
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
    #[error("different usage update at an observed position")]
    ConflictingPosition,
    #[error("usage record is outside its snapshot scope")]
    ScopeMismatch,
    #[error("snapshot repeats a contribution key")]
    DuplicateRecord,
    #[error("different records share a revision in one contribution")]
    ConflictingRevision,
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
                std::cmp::Ordering::Greater => (),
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
    TextCharactersV1,
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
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

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum UnmeasuredMedia {
    Audio,
    Other,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ContextCounts {
    pub characters: u64,
    pub occurrences: u32,
    pub distinct_versions: u32,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ContextBreakdown {
    pub method: ContextMeasurementMethod,
    pub system: ContextCounts,
    pub tools: ContextCounts,
    pub skills: ContextCounts,
    pub memory: ContextCounts,
    pub environment_context: ContextCounts,
    pub runtime_state: ContextCounts,
    pub conversation: ContextCounts,
    pub tool_calls: ContextCounts,
    pub other: ContextCounts,
    pub calls: u32,
    pub arguments: u32,
    pub results: u32,
    pub unmeasured_audio: u32,
    pub unmeasured_other: u32,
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

impl ContextBreakdown {
    /// Measures final projected occurrences; the same version is counted once per provenance group.
    /// Text without version evidence still counts as an occurrence.
    ///
    /// # Errors
    /// Rejects overflowing counters or unrepresentable structured content.
    pub fn measure<'a>(
        occurrences: impl IntoIterator<Item = ContextOccurrence<'a>>,
        calls: usize,
        media: impl IntoIterator<Item = UnmeasuredMedia>,
    ) -> Result<Self, ContextMeasurementError> {
        let mut breakdown = Self {
            calls: u32::try_from(calls).map_err(|_| ContextMeasurementError::LimitExceeded)?,
            ..Self::default()
        };
        let mut versions = BTreeSet::new();
        for occurrence in occurrences {
            let length = match occurrence.text {
                ContextTextKind::Text(text) => text_characters(text),
                ContextTextKind::Arguments(value) => {
                    increment(&mut breakdown.arguments)?;
                    text_characters(&serde_json::to_string(value)?)
                }
                ContextTextKind::Result(value) => {
                    increment(&mut breakdown.results)?;
                    text_characters(&serde_json::to_string(value)?)
                }
            };
            let counts = breakdown.group_mut(occurrence.group);
            counts.characters = counts
                .characters
                .checked_add(
                    u64::try_from(length).map_err(|_| ContextMeasurementError::LimitExceeded)?,
                )
                .ok_or(ContextMeasurementError::LimitExceeded)?;
            increment(&mut counts.occurrences)?;
            if occurrence
                .version
                .is_some_and(|version| versions.insert((occurrence.group, version)))
            {
                increment(&mut counts.distinct_versions)?;
            }
        }
        for item in media {
            increment(match item {
                UnmeasuredMedia::Audio => &mut breakdown.unmeasured_audio,
                UnmeasuredMedia::Other => &mut breakdown.unmeasured_other,
            })?;
        }
        Ok(breakdown)
    }

    fn group_mut(&mut self, group: ContextGroup) -> &mut ContextCounts {
        match group {
            ContextGroup::System => &mut self.system,
            ContextGroup::Tools => &mut self.tools,
            ContextGroup::Skills => &mut self.skills,
            ContextGroup::Memory => &mut self.memory,
            ContextGroup::EnvironmentContext => &mut self.environment_context,
            ContextGroup::RuntimeState => &mut self.runtime_state,
            ContextGroup::Conversation => &mut self.conversation,
            ContextGroup::ToolCalls => &mut self.tool_calls,
            ContextGroup::Other => &mut self.other,
        }
    }
}

fn increment(counter: &mut u32) -> Result<(), ContextMeasurementError> {
    *counter = counter
        .checked_add(1)
        .ok_or(ContextMeasurementError::LimitExceeded)?;
    Ok(())
}
