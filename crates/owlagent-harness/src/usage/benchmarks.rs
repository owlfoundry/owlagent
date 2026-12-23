//! Fixtures for measuring the real usage and checkpoint code without an async Run.

use owlagent_core::{ContributionKey, ModelUsageRecord, UsageId, UsageRecordId};

use super::{
    UsageDisplay, display_chunks,
    ledger::{Ledger, fixture_record},
};
use crate::{
    checkpoint::{HarnessState, blobs},
    run::BudgetUsage,
};

pub struct UsageFixture {
    ledger: Ledger,
    next: ModelUsageRecord,
}

impl UsageFixture {
    /// # Panics
    /// Panics if the fixture exceeds the ledger record or byte budget.
    #[must_use]
    pub fn new(records: u32) -> Self {
        let scope = UsageId::new("bench");
        let mut ledger = Ledger::new(scope.clone());
        let make = |index: u32| {
            fixture_record(ContributionKey {
                usage_id: scope.clone(),
                record_id: UsageRecordId::new(index.to_string()),
                response_ordinal: index,
            })
        };
        for index in 0..records {
            let mut record = make(index);
            record.usage.counts.input_tokens = Some(7);
            let key = record.key.clone();
            ledger
                .reserve(key.clone(), 1024)
                .expect("bounded benchmark record");
            ledger.record(record).expect("benchmark record");
            ledger.settle(&key);
        }
        let next = make(records);
        ledger
            .reserve(next.key.clone(), 1024)
            .expect("bounded benchmark record");
        let mut fixture = Self { ledger, next };
        fixture.record();
        fixture
    }

    /// # Panics
    /// Panics if the benchmark record exhausts its revision or byte budget.
    pub fn record(&mut self) {
        self.next.usage.counts.input_tokens = Some(
            self.next
                .usage
                .counts
                .input_tokens
                .map_or(1, |count| count + 1),
        );
        self.ledger
            .record(self.next.clone())
            .expect("benchmark revision");
    }

    #[must_use]
    pub fn totals(&self) -> BudgetUsage {
        self.ledger.totals()
    }

    #[must_use]
    pub fn changed_after(&self, tail: u64) -> Vec<ModelUsageRecord> {
        self.ledger
            .changed_after(self.ledger.snapshot.scope.sequence - tail)
    }

    #[must_use]
    pub fn display(&self, records: Vec<ModelUsageRecord>) -> Vec<UsageDisplay> {
        display_chunks(&self.ledger.snapshot.scope, records)
    }
}

/// # Panics
/// Panics on an inconsistent benchmark blob fixture.
#[must_use]
pub fn blob_closure_len(state: &HarnessState) -> usize {
    blobs::closure(state).expect("benchmark blob closure").len()
}
