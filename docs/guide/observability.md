---
title: Host-bound OpenTelemetry for OwlAgent
description: Inject trace and metric providers, control capture, and inspect actual Run and tool spans.
---

# Observability

**Feature:** `otel`. OwlAgent exposes OpenTelemetry API types through `harness::otel::api`. The Host configures its providers, exporter, sampling and capture policy. Attach an `OtelConfig` to the Agent builder before `build`:

```rust
use owlagent::harness::otel::{OtelConfig, TraceLevel};

let mut otel = OtelConfig::default().with_tracer_provider(host_tracer_provider);
otel.trace_level = Some(TraceLevel::Verbose);
let agent = builder.otel(otel).build()?;
```

Add a meter through `with_meter_provider` and a metrics level when needed. Use `RunBindings::with_otel_parent` to attach an existing Host trace context. Begin with metadata and enable only fields approved for your destination through `CapturePolicy` and the selected `TraceContent` level. The dependency graph adds the API; the Host decides whether to use the OpenTelemetry SDK or another provider implementation.

## Verify the path you instrument

Inspect `harness.run` for the outer Run and `execute_tool` for actual tool execution. Trace and metric signals are operational observations. Reconcile spend with the [usage snapshot](./usage-and-pricing), durable success with the Host's [checkpoint receipt](./host-runs), and user-facing progress with [AG-UI](./stream-and-display). The `full_host` fixture injects a counting tracer without an exporter or global provider and checks that the Run and tool spans are requested.
