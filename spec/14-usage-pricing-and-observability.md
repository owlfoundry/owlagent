# 14. Usage, Pricing, and Observability

## Design Position

OwlAgent separates four orthogonal observation concerns that Hosts often conflate:

1. **Process-Local Run Event Stream (`HarnessRunStream`):** Ordered public observations emitted by one logical Run for its single consumer.
2. **Model Admission and Usage Accounting (`ModelCallCheck`, `RequestBudget`, `UsageLedger`, `UsageDeltaReporter`):** Authoritative per-generation admission, Host credit/quota holds, and durable accounting independent of display delivery or telemetry export.
3. **Model-Cost Valuation (`PricingCatalog`, `ModelCostCapability`):** Deterministic build-time valuation from an immutable pricing snapshot with exact `service_tier` matching and inclusive-modality refusal rules.
4. **OpenTelemetry Observation (`feature = "otel"`):** Inert-by-default structural traces and low-cardinality metrics projected into Host-owned OpenTelemetry providers.

Display streams and telemetry backends observe execution; they never become execution, continuation, side-effect, billing, or authorization authority.

## Ownership Matrix

| Concern                                                                          | Owner                                          |
| -------------------------------------------------------------------------------- | ---------------------------------------------- |
| Canonical `Usage`, `PricingCatalog`, `ModelCostQuote`, `ContextBreakdown` types  | `owlagent-core`                                |
| Process-local `HarnessRunStream` correlation, monotonic sequence, terminal event | `owlagent-harness` (`RunDriver`)               |
| Per-generation admission, credit/quota holds, durable billing ledger             | Host (`ModelCallCheck` + `UsageDeltaReporter`) |
| Run-local `UsageLedger`, `UsageSnapshot`, `ModelCostCapability` valuation        | `owlagent-harness`                             |
| OpenTelemetry SDK, `Resource`, sampler, exporter, batching, flush, shutdown      | Host                                           |
| Structural spans, GenAI semantic attributes, content-policy gating (`otel`)      | `owlagent-harness` (`otel` feature)            |
| Display projection of `RUN_FINISHED.usage` and `usage_report` chunks             | `owlagent-stream-protocol` (chapter 15)        |

## Process-Local Run Stream

One `HarnessRunStream` serves one logical Run and one consumer. Harness validates each source observation at production, attaches `(thread_id, run_id, sequence, occurred_at)`, and delivers items in strict production order.

| Event category           | Meaning and ownership                                                                               |
| ------------------------ | --------------------------------------------------------------------------------------------------- |
| `run_started`            | Logical Run start emitted once after preparation (including Runs making zero model requests).       |
| Model & tool events      | Native streaming part start/delta/end, model response rejection, tool call/return, deferred events. |
| `model_request`          | Request-boundary progress and delivered transport (`http` vs `websocket`) observations.             |
| `recovery`               | Scheduled `ModelAttempt` retry notices (`attempt`, `max_attempts`, `delay_seconds`, `reason?`).     |
| `delegation`             | Inline subagent lifecycle (`started`, `completed`, `failed`, `cancelled`) with `child_run_id`.      |
| `context`                | Memory delivery (`memory_context`, `memory_recall`), compaction summaries, environment changes.     |
| `usage_report`           | Bounded display chunks (<= 64 records, <= 56 KiB) carrying changed usage records.                   |
| Transient lane events    | `tool_progress`, `desktop.overlay`, and opt-in `browser.human_control` observations.                |
| `HarnessRunResultEvent`  | Single terminal receipt emitted strictly after Run teardown succeeds.                               |

Stream invariants:

1. **Single terminal boundary:** Every Harness-handled root outcome (`completed`, `suspended`, `failed`, or `cancelled`) whose teardown succeeds ends with exactly one `HarnessRunResultEvent`. Early stream drop, external cancellation, unhandled errors, or cleanup failures never synthesize a terminal result event.
2. **No retraction across attempts:** Events from an interrupted `ModelAttempt` remain visible when recovery continues; consumers establish logical outcome from the terminal event rather than intermediate model chunks.
3. **Inline child forwarding:** Forwarded inline child observations retain their child `(thread_id, run_id)` provenance without granting child control or result authority to the outer consumer.
4. **No replay buffer:** Harness owns no event store, fan-out broker, or transport cursor; persistence and multi-consumer fan-out belong to the Host.

## Model Call Admission and `RequestBudget`

Every actual model generation MUST pass the Host's optional `RunBindings.model_call_check` boundary **before** provider dispatch, across all generation paths without exception:

- primary Run requests and `ModelFallback` candidates;
- `SelfHealingModel` exact-history replays and semantic recovery attempts;
- output validation retries;
- model-backed `ToolReviewer` assessments (carrying `ToolReviewConfig.model` as `selected_model_id`);
- `FileUnderstanding` auxiliary media readers (carrying Host-named per-kind `selected_model_id`);
- synchronous, host-triggered, and background compaction summary requests;
- detached metered calls bound through `ModelUsageBinding`.

```mermaid
sequenceDiagram
    participant Caller as RunDriver / Auxiliary Caller
    participant Gate as Host ModelCallCheck
    participant Model as Serving Model
    participant Rep as Host UsageDeltaReporter

    Caller->>Gate: check(call_id, selected_model_id, attribution)
    alt Refused, exception, or deadline exceeded
        Gate-->>Caller: ModelCallCheckError (zero provider dispatch)
    else Permitted
        Gate-->>Caller: Optional RequestBudget reservation
        Caller->>Model: Model::stream(...)
        Model-->>Caller: Observed response or partial failure usage
        Caller->>Caller: Settle RequestBudget from observed generation evidence
        Caller->>Rep: report_delta(UsageDelta) before display delivery
    end
```

Admission and settlement invariants:

1. **Pre-dispatch refusal:** A refusal, raised exception, Host-owned deadline, or callback self-cancellation becomes `ModelCallCheckError` (`model_call_check_failed`) without invoking the provider or fabricating usage. Neither compaction nor model-backed review may downgrade admission failure into an optional warning.
2. **Reserve and settle:** `ModelCallCheck` may return a process-local `RequestBudget` reserved before dispatch and settled strictly from observed generation evidence—never from downstream display delivery or telemetry. Provider continuation segments of the same generation consume no second admission slot.
3. **Inline inheritance:** Inline children inherit `model_call_check` and `usage_reporter` unchanged while retaining independent accounting scopes and child-attributed records.
4. **Invocation identity:** Every admitted generation receives a stable `call_id` (<= 128 chars) plus `(record_id, response_ordinal)` within its accounting scope. Once dispatch enters the provider boundary, failure before a provider response still retains an unavailable observation with request count and `call_id` (`None` tokens, `not_reached` cost—never fabricated zero cost).
5. **Non-dispatch exclusion:** Imported history, enqueued steering inputs, and synthetic responses returned without model dispatch create zero usage contributions.

## Usage Ledger, Snapshots, and Delta Reporting

### Overlapping Dimensions and Replacement Semantics

`ModelUsageRecord` records exact provider-observed counters alongside `provider_name`, `model_name`, optional `selected_model_id`, calling Agent lineage, invocation source (`agent`, `tool_review`, `media_understanding`, `compaction`), optional tool attribution, pricing provenance, and optional `ContextBreakdown`.

- **Overlapping subsets:** Cache-read, cache-write, reasoning, and audio token counters are overlapping subsets of total input/output tokens as defined in [Messages, Content, and History](01-messages-content-and-history.md). Unknown counters remain `None` and are **never** fabricated as `0`.
- **Replacement, never summation:** Each generation owns one stable `(record_id, response_ordinal)` within its scope. Later cumulative updates (streaming finals, provider continuations) **replace** earlier observations for that identity. Hosts and consumers MUST deduplicate by stable record identity and never sum repeated snapshots or `usage_report` chunks.
- **Hard capacity bounds:** Each accounting scope holds at most **10,000 records** and **16 MiB** serialized snapshot bytes. Exhaustion stops admission with `usage_capacity_exceeded` rather than silently dropping consumption.

### Direct Host Reporting and Cleanup Budget

Every observed generation or changed cumulative counter invokes direct Host reporting **before** display delivery:

| Reporter interface   | Payload and contract                                                                                             |
| -------------------- | ---------------------------------------------------------------------------------------------------------------- |
| `UsageDeltaReporter` | Receives `UsageDelta(scope, after_sequence, changed_records)`; preferred when a Host implements both interfaces. |
| `UsageReporter`      | Receives the complete detached `UsageSnapshot` at each reporting boundary.                                       |

Reporting invariants:

1. **Durable acknowledgement:** Returning `Ok` acknowledges durable persistence of both changed contributions and `scope.sequence`. Hosts reject sequence gaps, accept overlapping intervals after uncertain commits, deduplicate retries, and serialize each scope's writer. Reporter failure produces `usage_report_failed` and retains pending deltas without replaying the model.
2. **5-second shielded cleanup budget:** On model failure, cancellation, or failed/cancelled terminal teardown, Harness flushes unacknowledged accounting facts to the Host reporter under a dedicated **5-second shielded cleanup budget**, preserving the original failure or cancellation afterward. Persisted acknowledgement and display progress track independently so display interruption never re-persists acknowledged usage.
3. **Display chunking:** After direct reporting, Usage emits bounded `usage_report` display extensions (<= 64 records and <= 56 KiB per chunk) carrying only changed records, `usage_id`, `scope.sequence`, and current observer identity.

### Continuation, `resume_usage`, and Delegation

`HarnessState` carries the latest detached `UsageSnapshot` under namespace `owlagent.usage` (built lazily on read/export; excludes live accumulators, collaborators, and pricing catalogs):

- Ordinary `run()`, `stream()`, `fork()`, and HITL-answer continuations default to `resume_usage = false` and open a fresh accounting scope.
- `resume_usage = true` continues the exact same single writer (`usage_id` and sequence domain under a fresh `run_id`) and is **mandatory** when continuing a provider-suspended generation (`usage_resume_required` if omitted) so cumulative provider tokens cannot be recounted.
- Inline children use independent accumulators and inherit the root Run's build-time `ModelCostCapability`. `HarnessRunResult.usage` and `HarnessRunResult.usage_records` cover the local Run only; Hosts compute tree-wide billing totals by joining stable record identities across lineage.

## Pricing Catalog and Model-Cost Valuation

Every built Agent contains exactly one compile-time `ModelCostCapability`: `CatalogModelCostCapability` (pinning an immutable `PricingCatalog` snapshot at build time), a custom implementation (such as `TokenPricingCapability` keyed by `selected_model_id`), or explicit opt-out `NoModelCostCapability`. Refreshing a process catalog never mutates an already-built Agent or active Run.

Valuation rules:

1. **Exact decimal quote:** On a normal completed response, valuation receives content-free `ModelCostInput` (`selected_model_id`, response provider/model, safe provider URL, request-start and response timestamps, usage copy with cost cleared, and served `service_tier`) and returns an optional `ModelCostQuote` carrying an exact finite non-negative decimal amount, ISO currency (default `USD`), pricing catalog revision, matched rule identifier, and status (`applied`, `declined`, `failed`, `disabled`, or `not_reached`).
2. **Exact `service_tier` matching:** `service_tier` comes strictly from actual served response metadata (such as provider `service_tier` or Vertex `traffic_type`), never from requested routing preferences. Exact-tier rules win; absent or standard identifiers (`default`, `standard`, `on_demand`) fall back to the active untiered rule; OpenAI `fast` maps to `priority`; any unrecognized nonstandard tier **declines** valuation rather than silently applying standard rates.
3. **Inclusive modality and context-bound refusal:** Missing tariffs for unused modalities (deterministically zero usage) do not block valuation. Positive or ambiguous usage in any required unpriced modality, cache, or reasoning bucket—or input tokens exceeding a rule's inclusive `max_input_tokens` ceiling—**declines** valuation rather than assuming a free tariff or extrapolating unpublished long-context rates.
4. **Non-fatal fallback:** Declined or failed valuation leaves cost unset without failing the Run and never fabricates `0.00`.

## Context Breakdown

Each `ModelUsageRecord` may carry an optional detached `ContextBreakdown` (`method = "text_characters_v1"`) measuring model-neutral text input across nine canonical groups: `system`, `tools`, `skills`, `memory`, `environment_context`, `runtime_state`, `conversation`, `tool_calls`, and `other`, plus an explicit `unmeasured_content` list (`audio`, `other`). Items expose bounded character, occurrence, distinct-version, call, argument, and result counts with fixed detail names—never prompt text, file paths, or secret identifiers.

## OpenTelemetry Observation (`feature = "otel"`)

OpenTelemetry observation is **inert by default** (`trace = off`, `metrics = off`). Signals are independently opt-in via explicit Host-supplied providers or bounded environment variables resolved once at builder construction:

| Variable                     | Values                     | Default    | Effect                                                            |
| ---------------------------- | -------------------------- | ---------- | ----------------------------------------------------------------- |
| `OWLAGENT_TRACE_LEVEL`       | `off`, `verbose`           | `off`      | Selects Host-configured global tracer provider when `verbose`.    |
| `OWLAGENT_TRACE_CONTENT`     | `none`, `standard`, `full` | `standard` | Dormant while tracing is off; governs content capture when on.    |
| `OWLAGENT_METRICS`           | `off`, `standard`          | `off`      | Selects Host-configured global meter provider when `standard`.    |

| Trace content | Normal prompt/output/tool text | Harness root I/O projection | Binary content | Full request parameters |
| ------------- | ------------------------------ | --------------------------- | -------------- | ----------------------- |
| `none`        | Excluded                       | Excluded                    | Excluded       | Excluded                |
| `standard`    | Included                       | Bounded (<= 8 KiB/dir)      | Excluded       | Excluded                |
| `full`        | Included                       | Bounded (<= 8 KiB/dir)      | Included       | Included                |

When either signal is disabled, Harness binds an explicit no-op provider for that signal so disabled signals never fall back to global providers. Competing instrumentation wrappers on the same executable fail composition (`single owner` invariant).

```mermaid
flowchart TD
    Host["Host Span (optional)"] --> Run["harness.run (logical Run)"]
    Run --> Prep["harness.prepare / skills"]
    Run --> Att1["agent.attempt (ModelAttempt 1)"]
    Att1 --> Mod["gen_ai.chat / model.request"]
    Att1 --> Tool["execute_tool"]
    Tool --> Child["harness.run (Inline Child)"]
    Tool --> Aux["tool_review / media_understanding"]
    Run --> Rec["harness.operation (recovery / compaction)"]
    Run --> Att2["agent.attempt (ModelAttempt 2)"]
    AsyncChild["Async Child Trace (independent)"] -.->|SpanLink| Tool
```

Telemetry lifecycle invariants:

1. **Host owns SDK lifecycle:** Harness uses only the OpenTelemetry API surface (`owlagent-harness` scope) and never installs global providers, configures samplers/exporters, spawns export threads, or flushes/shuts down the SDK.
2. **Independent async child traces:** Durable asynchronous subagents execute in independent traces linked to their delegating tool span via OpenTelemetry **SpanLinks**—never as open parent-child spans crossing worker or process boundaries.
3. **No live spans across retained executions:** When `ToolExecutionRuntime` releases a foreground wait with an `exec-*` receipt, the foreground tool span closes with its handoff outcome rather than staying open across Runs or idle background lifetimes.
4. **Failure isolation:** Export timeouts, dropped batches, or collector failures remain strictly diagnostic and **never** fail, cancel, retry, or alter a Run outcome or checkpoint.

## Failure Semantics and Compatibility

| Condition                                             | Required outcome                                                                                     |
| ----------------------------------------------------- | ---------------------------------------------------------------------------------------------------- |
| `ModelCallCheck` refusal, timeout, or error           | `model_call_check_failed` before provider dispatch; zero usage fabricated                            |
| `UsageLimitExceeded`                                  | `status = "failed"`, `SafeFailure.code = "usage_limit_exceeded"`, `retry_hint = "dependency_change"` |
| Accounting scope exceeds 10,000 records / 16 MiB      | Fails closed with `usage_capacity_exceeded`                                                          |
| Provider-suspended resume with `resume_usage = false` | Fails pre-dispatch with `usage_resume_required`                                                      |
| Unrecognized `service_tier` or unpriced modality      | Pricing returns `declined` (no `0.00` charge); Run continues                                         |
| OTel exporter timeout or drop                         | Diagnostic only; never affects Run status, checkpoints, or usage persistence                         |

## Conformance Vectors

1. **Universal Admission Gate:** Execute primary generation, `SelfHealingModel` replay, `ToolReviewer`, `FileUnderstanding`, and compaction in one Run; verify every generation passes `ModelCallCheck` before provider I/O and settles its `RequestBudget` from observed evidence.
2. **Replacement vs Summation:** Emit three cumulative usage updates sharing `(record_id, response_ordinal)` across two `UsageDeltaReporter` flushes; verify durable totals count the generation once and never sum intermediate snapshots.
3. **5-Second Shielded Cleanup Flush:** Cancel a Run immediately after a model response commits before reporting finishes; verify `UsageDeltaReporter` receives the unacknowledged delta within the 5-second shielded window while the Run ends `cancelled`.
4. **Pricing Refusal on Unknown Tier or Modality:** Submit usage with `service_tier = "custom_tier"` or positive audio tokens against a text-only rule; verify `declined` status with no fabricated `0.00` charge.
5. **`resume_usage` Guard:** Attempt to continue a provider-suspended generation with `resume_usage = false`; verify pre-dispatch failure `usage_resume_required`.
6. **OTel Isolation & Async SpanLink:** Enable `trace_content = none` with a failing exporter and delegate one inline child plus one async child; verify inline child nests under the tool span, async child runs in an independent trace with a SpanLink, zero prompt text leaks, no live span spans a retained `exec-*` handoff, and exporter errors never fail the Run.
