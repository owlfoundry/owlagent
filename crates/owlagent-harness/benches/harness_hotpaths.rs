#![allow(
    clippy::cast_precision_loss,
    reason = "benchmark reporting uses floating-point rates"
)]

use std::{hint::black_box, time::Instant};

fn measure<T>(
    name: &str,
    scale: usize,
    bytes: usize,
    iterations: u32,
    baseline: f64,
    mut op: impl FnMut() -> T,
) -> f64 {
    drop(black_box(op()));
    let start = Instant::now();
    for _ in 0..iterations {
        drop(black_box(op()));
    }
    let ns = start.elapsed().as_secs_f64() * 1e9 / f64::from(iterations);
    let mib_per_sec = bytes as f64 * 1e9 / (ns * 1_048_576.0);
    let ratio = if scale == 1 { 1.0 } else { ns / baseline };
    println!(
        "bench={name} scale={scale} ns_per_op={ns:.2} mib_per_sec={mib_per_sec:.2} ratio_4x={ratio:.3}"
    );
    ns
}

use owlagent_core::{
    BlobIntegrity, BlobRef, BytesValue, CanonicalHistory, Content, HistoryScope, LineageId,
    MediaSource, Message, ModelRequest, ProviderOrigin, RequestPart, ThreadId,
};
use owlagent_harness::{
    checkpoint::{Frontier, HarnessState, NextModel},
    testing::benchmarks::{UsageFixture, blob_closure_len},
};
use owlagent_model::{ModelCapabilities, ModelProfile, ModelRoute};

fn checkpoint(size: usize) -> HarnessState {
    let scope = HistoryScope {
        thread_id: ThreadId::new("bench"),
        lineage_id: LineageId::new("bench"),
    };
    let history = CanonicalHistory {
        scope,
        messages: vec![Message::Request(ModelRequest {
            parts: vec![RequestPart::Continuation {
                source: owlagent_core::ContinuationSource::Driver,
                reason: "bench".into(),
                annotations: std::collections::BTreeMap::new(),
                context: (0..size)
                    .map(|i| Content::Document {
                        media_type: "application/octet-stream".into(),
                        display_name: None,
                        source: MediaSource::Bytes(BytesValue::Ref(BlobRef {
                            locator: i.to_string(),
                            expected_len: 8192,
                            integrity: BlobIntegrity::Sha256(format!("{i:064x}")),
                        })),
                    })
                    .collect(),
            }],
            annotations: std::collections::BTreeMap::new(),
        })],
    };
    let profile = ModelProfile {
        route: ModelRoute {
            scope: "bench".into(),
            dialect: "bench".into(),
            model_id: "bench".into(),
            origin: ProviderOrigin {
                adapter: "bench".into(),
                api_family: "bench".into(),
                endpoint_or_deployment: "bench".into(),
                account: None,
                model: None,
                session: None,
            },
        },
        capabilities: ModelCapabilities::default(),
    };
    HarnessState::new(
        history,
        profile,
        Frontier::ReadyForModel {
            reason: NextModel::Primary,
        },
    )
}

fn main() {
    let mut display = 0.0;
    let mut record = 0.0;
    let mut totals = 0.0;
    let mut changed = 0.0;
    let mut unchanged = 0.0;
    let mut closure = 0.0;
    for scale in [1, 4] {
        let mut usage = UsageFixture::new(u32::try_from(512 * scale).unwrap());
        let records = usage.changed_after(u64::try_from(16 * scale).unwrap());
        display = measure("display_chunks", scale, 0, 250, display, || {
            usage.display(black_box(&records).clone())
        });
        assert_eq!(usage.changed_after(4).len(), 4);
        totals = measure("usage_ledger_totals", scale, 0, 25_000, totals, || {
            black_box(&usage).totals()
        });
        changed = measure(
            "usage_ledger_changed_tail",
            scale,
            0,
            8_000,
            changed,
            || black_box(&usage).changed_after(4),
        );
        unchanged = measure(
            "usage_ledger_up_to_date",
            scale,
            0,
            25_000,
            unchanged,
            || black_box(&usage).changed_after(0),
        );
        record = measure("usage_ledger_record", scale, 0, 8_000, record, || {
            black_box(&mut usage).record();
        });
        let state = checkpoint(64 * scale);
        closure = measure("checkpoint_blob_closure", scale, 0, 600, closure, || {
            blob_closure_len(black_box(&state))
        });
    }
}
