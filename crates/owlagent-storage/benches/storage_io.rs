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

use bytes::Bytes;
use owlagent_storage::{
    reference::{InMemoryStateBlobStore, LocalDirStateBlobStore},
    state::{PinId, StateBlobStore, StateStoreConfig},
};
use std::sync::Arc;

fn main() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    for local in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let config = StateStoreConfig {
            scope: "bench".into(),
            authorize: Arc::new(|_, _| true),
        };
        let mut put_base = 0.0;
        let mut get_base = 0.0;
        let mut manifest_base = 0.0;
        for scale in [1, 4] {
            let store: Box<dyn StateBlobStore> = if local {
                Box::new(
                    runtime
                        .block_on(LocalDirStateBlobStore::open(
                            root.path().join(scale.to_string()),
                            config.clone(),
                        ))
                        .unwrap(),
                )
            } else {
                Box::new(InMemoryStateBlobStore::new(config.clone()))
            };
            let prefix = if local { "local_dir" } else { "in_memory" };
            let payload_bytes = 16_384 * scale;
            let payloads: Vec<_> = (0_u8..=12)
                .map(|index| Bytes::from(vec![index; payload_bytes]))
                .collect();
            let pin = PinId::new("payloads");
            let mut next_payload = payloads.into_iter();
            put_base = measure(
                &format!("{prefix}_blob_put"),
                scale,
                payload_bytes,
                12,
                put_base,
                || {
                    runtime
                        .block_on(store.put(&pin, next_payload.next().unwrap()))
                        .unwrap()
                },
            );
            let mut refs = Vec::new();
            for index in 0..16 * scale {
                refs.push(
                    runtime
                        .block_on(store.put(&pin, Bytes::from(index.to_string())))
                        .unwrap(),
                );
            }
            let existing = runtime
                .block_on(store.put(&pin, Bytes::from(vec![0; payload_bytes])))
                .unwrap();
            get_base = measure(
                &format!("{prefix}_blob_get"),
                scale,
                payload_bytes,
                80,
                get_base,
                || runtime.block_on(store.load(black_box(&existing))).unwrap(),
            );
            let mut next_pin = 0;
            manifest_base = measure(
                &format!("{prefix}_manifest_pin"),
                scale,
                0,
                16,
                manifest_base,
                || {
                    next_pin += 1;
                    runtime
                        .block_on(store.pin(
                            &PinId::new(format!("manifest-{next_pin}")),
                            black_box(&refs),
                        ))
                        .unwrap();
                },
            );
        }
    }
}
