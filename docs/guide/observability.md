---
title: Host-bound OpenTelemetry for OwlAgent
description: Inject trace and metric providers, control capture, and inspect actual Run and tool spans.
---

# Observability

Connect a run to an existing request trace. Enable `otel`. The host supplies its tracer provider, an OpenTelemetry parent `Context`, a safe session ID, and the exporter and sampling policy. API types are available under `owlagent::harness::otel::api`.

## Attach the provider before build

Use a builder with a cost policy. Configure trace detail separately from content capture, then pass the parent on each run:

```rust
use owlagent::harness::otel::{OtelConfig, TraceContent, TraceLevel};

let mut otel = OtelConfig::default().with_tracer_provider(host_tracer_provider);
otel.trace_level = Some(TraceLevel::Verbose);
otel.trace_content = Some(TraceContent::Standard);
let agent = builder.otel(otel).build()?;
let bindings = bindings
    .with_otel_parent(parent_context)
    .with_otel_session_id("review-session-42");
let result = agent.run((), input, bindings, Default::default()).await?;
```

Look for `harness.run` under the parent trace and `execute_tool` for an actual invocation. `Standard` and `Full` allow a bounded `session.id`; the fallback is a valid thread ID. It never becomes a metric dimension. For metrics, supply `with_meter_provider` and set `metrics` to `Some(MetricsLevel::Standard)`.

```mermaid The host supplies context and providers. Capture policy limits what reaches the exporter.
flowchart TD
    H[Parent context] --> R[Run span]
    R --> C[Capture policy]
    C --> E[Host exporter]
```

## Interpret model and approval signals

- **TTFT:** `gen_ai.response.time_to_first_chunk` measures seconds to the first nonempty public content chunk or atomic value. Metadata, usage, and private replay frames do not stop the timer.
- **Reasoning:** `gen_ai.usage.reasoning.output_tokens` records a reported count, including zero. Missing evidence leaves the attribute absent.
- **Decisions:** Accepted review and approval decisions emit fixed labels. Reasons, parameters, and approver identities stay private.

::: warning Export boundary
`TraceContent::None` suppresses session correlation. For content capture, allow only classified fields through `CapturePolicy`. Keep credentials, private reasoning, and checkpoint bytes out of telemetry. A span is not a commit receipt.
:::

Next: [build a user-facing event stream](./stream-and-display).
