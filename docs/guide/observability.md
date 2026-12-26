---
title: Observe OwlAgent with Host-provided OpenTelemetry
description: Wire trace and meter providers into Rust agent runs, choose what to capture, and interpret latency and approval signals.
---

# Observability

Use OpenTelemetry to see where a Run spent time: preparing a request, waiting for a provider, reviewing a tool, or executing it. Enable the `otel` feature. The Host supplies its tracer and meter providers, sampler, and exporters. The Harness adds spans and measurements to those providers as it executes.

## Connect the service's providers

Install `OtelConfig` before building the Agent. Each Run can receive an explicit parent and session ID through `RunBindings`, so the service can place it under the same trace as the API handler or job that admitted it. Import the OpenTelemetry traits and `Context` from `owlagent::harness::otel::api` to match the SDK API types.

The following production pattern exports span structure and low-cardinality metrics. It chooses whether to include an approved session identifier. The default `CapturePolicy` keeps content capture disabled in either case.

```rust
use owlagent::harness::otel::{
    MetricsLevel, OtelConfig, TraceContent, TraceLevel,
    api::{
        Context,
        metrics::MeterProvider,
        trace::{Tracer, TracerProvider},
    },
};
use owlagent::{Agent, RunBindings};

fn instrumented_agent<T, M>(
    tracer: T,
    meter: M,
    correlate_sessions: bool,
) -> Result<Agent, owlagent::BuildError>
where
    T: TracerProvider + Send + Sync + 'static,
    T::Tracer: Send + Sync + 'static,
    <T::Tracer as Tracer>::Span: Send + Sync + 'static,
    M: MeterProvider + Send + Sync + 'static,
{
    let mut config = OtelConfig::default()
        .with_tracer_provider(tracer)
        .with_meter_provider(meter);
    config.trace_level = Some(TraceLevel::Verbose);
    config.metrics = Some(MetricsLevel::Standard);
    config.trace_content = Some(if correlate_sessions {
        TraceContent::Standard
    } else {
        TraceContent::None
    });
    Agent::builder("review").otel(config).build()
}

fn request_context<'a>(
    bindings: RunBindings<'a>,
    parent: Context,
    session_id: &str,
) -> RunBindings<'a> {
    bindings
        .with_otel_parent(parent)
        .with_otel_session_id(session_id)
}
```

Start a request, run `agent.run(input).host(request_context(...))`, and look for `harness.run` under the supplied parent trace. Continue to let your service own sampling, export batches, and provider shutdown. For an independent async child, use `with_otel_link` with the approved parent span context if you want a link between traces. Define a separate session policy for that child.

```mermaid
flowchart LR
    R[API or job context] --> H[Harness run span]
    H --> A[Attempts and tool spans]
    A --> T[Host tracer provider]
    H --> M[Host meter provider]
    T --> E[Configured exporters]
    M --> E
```

## Choose disclosure separately from trace detail

`TraceLevel` selects spans. `TraceContent` controls what is eligible to attach. `CapturePolicy` selects explicit values within that ceiling. `MetricsLevel` is independent of both. Each signal also needs its provider.

| Service policy                        | `TraceLevel` | `TraceContent` | `MetricsLevel` | `CapturePolicy`                                                           |
| ------------------------------------- | ------------ | -------------- | -------------- | ------------------------------------------------------------------------- |
| Production topology and timings       | `Verbose`    | `None`         | `Standard`     | Default; trace structure and timings only                                 |
| Request-linked session debugging      | `Verbose`    | `Standard`     | `Standard`     | Default; add a safe session ID for grouping                               |
| Restricted diagnosis of a safe result | `Verbose`    | `Standard`     | `Standard`     | Explicitly list safe top-level public scalar fields                       |
| Short-term restricted tool diagnosis  | `Verbose`    | `Full`         | `Standard`     | Exact tool and field allowlists with byte ceilings; use a scoped exporter |
| Metrics-only operations dashboard     | `Off`        | `None`         | `Standard`     | Default; supply a meter                                                   |

Use an opaque ID, at most 256 bytes, for `session.id`. `Standard` and `Full` can fall back to a valid Thread ID if you do not supply one. Choose `None` for a request that requires neither session correlation nor content. `with_otel_content_limit` narrows the definition's policy for one Run; it is useful when processing a more sensitive document.

```rust
use owlagent::{
    RunBindings,
    harness::otel::{CapturePolicy, OtelConfig, TraceContent},
};

fn capture_public_status(config: &mut OtelConfig) {
    config.capture = CapturePolicy {
        public_output_fields: vec!["status".into()],
        ..Default::default()
    };
}
fn private_run(bindings: RunBindings<'_>) -> RunBindings<'_> {
    bindings.with_otel_content_limit(TraceContent::None)
}
```

For the example allowlist, the Agent's output contract must already publish `status`. Prefer field allowlists over free-form text capture. Keep prompt text, instructions, tool arguments and input media disabled until you know which data the exporter and its audience can retain. When using `Full` for a specific tool, configure exact field names and byte limits, then inspect a redacted sample before broadening rollout.

If operators need environment-based deployment controls, set `read_env = true` before build. The variables are `OWLAGENT_TRACE_LEVEL`, `OWLAGENT_TRACE_CONTENT`, and `OWLAGENT_METRICS`. Use the lowercase enum names; explicit Rust settings, including `Off`, take precedence.

## Read the trace as a timeline

| Signal                                                          | How to use it                                                                                                                |
| --------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------- |
| `harness.run`                                                   | The Run's enclosing span. Open it to see preparation, model attempts and tool executions in context.                         |
| `harness.prepare`                                               | Time spent assembling inputs and preparing the next operation. Investigate attached context sources when this dominates.     |
| `agent.attempt` and `gen_ai.chat`                               | Attempt and dispatched provider request. Use them to compare a denied attempt, actual provider latency, and any later retry. |
| `execute_tool`                                                  | Time spent invoking a tool. Inspect it after the model attempt when a response requested a tool.                             |
| `harness.review_arguments`                                      | An argument review operation, separate from actual tool execution time.                                                      |
| `harness.replace_model`, `harness.compact`, `harness.read_file` | Model recovery, context compaction, and file/media work. Inspect these when overhead occurs outside the main request.        |

On `gen_ai.chat`, `gen_ai.response.time_to_first_chunk` is measured in seconds to the first nonempty public content chunk or atomic value. Use it with the provider span duration to distinguish slow first output from a long stream. `gen_ai.usage.reasoning.output_tokens` records the reported count, including zero; missing evidence leaves the attribute absent. These are **span attributes**. For usage records and billing, read the [usage ledger](./usage-and-pricing).

Accepted approval and review decisions emit `owlagent.approval.decision` with a bounded `decision` label: `allow`, `ask`, `deny`, or `approve`. Use those labels to locate a decision point without exporting reviewer identities, arguments or free-text reasons. Load authorized decision details from the Host's record if needed.

## Build an operations dashboard

Measurements use the `owlagent-harness` instrumentation scope. Use distributions and coarse dimensions for a dashboard that remains useful at high request volume:

| Instrument                            | Type and unit         | Group by                    |
| ------------------------------------- | --------------------- | --------------------------- |
| `owlagent.harness.run.active`         | Up/down counter, runs | Service resource attributes |
| `owlagent.harness.run.duration`       | Histogram, seconds    | `outcome`                   |
| `owlagent.harness.run.model_attempts` | Histogram, attempts   | `outcome`                   |
| `owlagent.harness.operation.duration` | Histogram, seconds    | `kind`                      |

Group outcome samples as `completed`, `failed`, `cancelled`, or `suspended`. Look at high quantiles per operation kind, such as `provider_request`, `tool`, or `review_arguments`. Keep Run, user, session and tool names off metric dimensions. For instance, if total duration rises while provider latency stays steady, compare the tool and preparation histograms before changing model settings. If active Runs rise without a matching duration trend, check pending inputs, jobs, and cleanup on the Host.

### Verify the rollout

1. Send a short, non-sensitive request under a known Host parent. Confirm the topology and that the configured production mode excludes session and tool names when set to `None`.
2. Inspect one request with a tool call. The provider span and the tool span answer different latency questions; compare them with the corresponding `provider_request` and `tool` histograms.
3. Check that `run.active` returns to its pre-test value after the request and that one duration sample lands under its terminal `outcome`. Inspect the Host ledger separately if the test also exercises pricing.

### Troubleshoot missing or incomplete signals

1. For missing spans, check the feature, provider, `TraceLevel`, and your sampler. If `harness.run` appears as a separate root, confirm the request passed its `Context` to `with_otel_parent`.
2. For missing metrics, check the injected meter, `MetricsLevel`, and exporter collection interval. Metrics can be enabled while traces are off.
3. For operational recovery, use the [Host checkpoint journal](./host-runs) and execution receipts. Telemetry can link the investigation to the right Run; these Host records establish what committed.
