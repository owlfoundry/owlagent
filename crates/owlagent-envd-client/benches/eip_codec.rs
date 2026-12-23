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

use bytes::{BufMut as _, Bytes};
use owlagent_envd_client::{eipd, esf1, protocol::decode_request};
use serde_json::json;

fn main() {
    let mut eipd_encode = 0.0;
    let mut eipd_decode = 0.0;
    let mut esf1_encode = 0.0;
    let mut esf1_decode = 0.0;
    let mut schema = 0.0;
    for scale in [1, 4] {
        let payload = Bytes::from(vec![0x5a; 16_384 * scale]);
        let frame = eipd::Frame {
            selectors: eipd::Selectors::new("s", "h").unwrap(),
            kind: eipd::Kind::Chunk,
            reset: None,
            offset: 0,
            payload: payload.clone(),
        };
        let wire = frame.encode(1 << 20).unwrap();
        eipd_encode = measure("eipd_encode", scale, wire.len(), 2_000, eipd_encode, || {
            black_box(&frame).encode(1 << 20).unwrap()
        });
        eipd_decode = measure(
            "eipd_decode",
            scale,
            wire.len(),
            20_000,
            eipd_decode,
            || eipd::Frame::decode(black_box(&wire), 1 << 20).unwrap(),
        );
        // The client receives ESF1; build a server-format fixture to measure the encoding side.
        let encode_screen = || {
            let payload = black_box(&payload);
            let mut frame = Vec::with_capacity(esf1::HEADER_LEN + payload.len());
            frame.extend_from_slice(b"ESF1");
            frame.put_u64(1);
            frame.put_i64(0);
            frame.put_u32(640);
            frame.put_u32(480);
            frame.put_u32(u32::try_from(payload.len()).unwrap());
            frame.extend_from_slice(payload);
            Bytes::from(frame)
        };
        let wire = encode_screen();
        esf1_encode = measure(
            "esf1_fixture_encode",
            scale,
            wire.len(),
            2_000,
            esf1_encode,
            encode_screen,
        );
        esf1_decode = measure(
            "esf1_decode_owned",
            scale,
            wire.len(),
            20_000,
            esf1_decode,
            || {
                let mut parser = esf1::Parser::new(640).unwrap();
                parser
                    .push_bytes(&mut black_box(&wire).clone())
                    .unwrap()
                    .unwrap()
            },
        );
        let request = serde_json::to_vec(&json!({
            "jsonrpc": "2.0", "id": "bench", "method": "process.start",
            "eip_session": "session", "eip_owner_epoch": 1, "eip_max_response_bytes": 65536,
            "params": { "context": {"operation_id": "bench", "timeout_ms": null}, "request": {
                "command": {"kind": "shell", "profile_id": "bench", "script": ":"},
                "cwd": null, "initial_stdin": {"encoding": "base64", "data": "YQAA".repeat(4096 * scale)}
            }}
        })).unwrap();
        schema = measure(
            "schema_validate_nullable",
            scale,
            request.len(),
            160,
            schema,
            || decode_request(black_box(&request), 1 << 20).unwrap(),
        );
    }
}
