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
    CanonicalHistory, Content, HistoryScope, LineageId, Message, ModelResponse, ProviderOrigin,
    ResponseId, ResponsePart, ResponseStatus, ThreadId,
};
use owlagent_model::{
    FinishReason, ModelCapabilities, ModelProfile, ModelRoute, PartDelta, PartKind,
    ProjectionOptions, ProviderEvent, RequestSettings, StreamAssembler, Support,
    adapters::{
        EndpointPolicy, StaticApiKey, TransportLimits,
        openai::{OpenAiResponses, ResponsesOptions},
    },
    prepare,
};
use serde_json::json;

fn profile(api: &str) -> ModelProfile {
    ModelProfile {
        route: ModelRoute {
            scope: "bench".into(),
            dialect: "openai".into(),
            model_id: "bench".into(),
            origin: ProviderOrigin {
                adapter: "openai".into(),
                api_family: api.into(),
                endpoint_or_deployment: "bench".into(),
                account: None,
                model: None,
                session: None,
            },
        },
        capabilities: ModelCapabilities::default(),
    }
}

fn main() {
    let mut chat = 0.0;
    let mut responses = 0.0;
    let mut assemble = 0.0;
    let mut prefix = 0.0;
    let mut seeded = profile("responses");
    seeded.capabilities.conversation = Support::Yes;
    let model = OpenAiResponses::bind(
        seeded.clone(),
        "http://127.0.0.1:1/responses",
        ResponsesOptions::default(),
        &EndpointPolicy {
            allow_loopback_cleartext: true,
            private_network_access: owlagent_core::PrivateNetworkAccess::AllowLocal,
            ..EndpointPolicy::default()
        },
        TransportLimits::default(),
        std::sync::Arc::new(StaticApiKey::new("benchmark-placeholder").unwrap()),
    )
    .unwrap();
    for scale in [1, 4] {
        let scope = HistoryScope {
            thread_id: ThreadId::new("bench"),
            lineage_id: LineageId::new("bench"),
        };
        let text = "sample 中🚀".repeat(128);
        let count = 32 * scale;
        let history = CanonicalHistory {
            scope,
            messages: (0..count)
                .map(|i| {
                    Message::Response(ModelResponse {
                        id: ResponseId::new(i.to_string()),
                        status: ResponseStatus::Accepted,
                        provider_response_id: None,
                        parts: vec![ResponsePart::Content(Content::Text(text.clone()))],
                        annotations: std::collections::BTreeMap::new(),
                    })
                })
                .collect(),
        };
        for (api, baseline) in [("chat", &mut chat), ("responses", &mut responses)] {
            let profile = profile(api);
            *baseline = measure(
                &format!("prepare_{api}"),
                scale,
                count * text.len(),
                100,
                *baseline,
                || {
                    prepare(
                        black_box(&history),
                        black_box(&profile),
                        ProjectionOptions {
                            requested_id: "bench".into(),
                            ..ProjectionOptions::default()
                        },
                    )
                    .unwrap()
                },
            );
        }
        prefix = measure(
            "prepare_and_confirm_responses_prefix",
            scale,
            count * text.len(),
            100,
            prefix,
            || {
                let prepared = prepare(
                    black_box(&history),
                    &seeded,
                    ProjectionOptions {
                        requested_id: "bench".into(),
                        settings: RequestSettings {
                            conversation: Some("bench-conversation".into()),
                            ..RequestSettings::default()
                        },
                        ..ProjectionOptions::default()
                    },
                )
                .unwrap();
                model.confirm_explicit_prefix(&prepared, count).unwrap()
            },
        );
        assemble = measure_assembly(scale, count, assemble);
    }
}

fn measure_assembly(scale: usize, count: usize, assemble: f64) -> f64 {
    let profile = profile("responses");
    let mut events = Vec::new();
    for i in 0..u32::try_from(count).unwrap() {
        let id = i * 2;
        let provider_call_id = format!("native-{i}");
        events.extend([
            ProviderEvent::PartStart {
                id,
                kind: PartKind::NativeCall {
                    kind: "search".into(),
                    provider_call_id: provider_call_id.clone(),
                },
            },
            ProviderEvent::PartDelta {
                id,
                delta: PartDelta::Json(json!({"q": i}).to_string()),
            },
            ProviderEvent::PartEnd { id, value: None },
            ProviderEvent::PartStart {
                id: id + 1,
                kind: PartKind::NativeResult {
                    call: id,
                    provider_call_id,
                },
            },
            ProviderEvent::PartDelta {
                id: id + 1,
                delta: PartDelta::Json(json!({"ok": true}).to_string()),
            },
            ProviderEvent::PartEnd {
                id: id + 1,
                value: None,
            },
        ]);
    }
    events.push(ProviderEvent::Finished {
        reason: FinishReason::Stop,
        safe_detail: None,
    });
    measure(
        "stream_assemble_native_pairs",
        scale,
        0,
        180,
        assemble,
        || {
            let mut assembler =
                StreamAssembler::new(ResponseId::new("bench"), profile.route.origin.clone());
            for event in black_box(&events) {
                assembler.push(event).unwrap();
            }
            assembler.into_complete_parts().unwrap()
        },
    )
}
