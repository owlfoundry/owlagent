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
    resolve_native_effects, run_counts, usage_resume_required,
};
pub(crate) use reporting::{Reporters, Reporting, display_chunks};

#[cfg(any(test, feature = "testing"))]
pub(crate) use ledger::{Ledger, fixture_record};
