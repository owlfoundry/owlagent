//! Host accounting interfaces and Run-local usage recovery.

mod context;
mod ledger;
mod reporting;

pub use ledger::{PendingUsage, UsageRecoveryHandle};
pub use reporting::{
    DisplayUsageRecord, UsageAck, UsageDeltaReporter, UsageDisplay, UsageDisplayGap, UsageReporter,
};

pub(crate) use context::measure;
pub(crate) use ledger::{
    GenerationAccounting, PricingBasis, RECORD_RESERVATION, UsageCheckpoint, compact_bytes,
    run_counts, usage_resume_required,
};
pub(crate) use reporting::{Reporters, Reporting, display_chunks};

#[cfg(feature = "testing")]
pub mod benchmarks;
