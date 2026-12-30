# Usage, pricing, and observability

The Harness accounts for model work at the generation boundary. The Host decides which requests
can spend, acknowledges durable usage and settles any charge. A display can disconnect and a
telemetry exporter can fail while accounting continues.

| Concern                                                       | Owner                              |
| ------------------------------------------------------------- | ---------------------------------- |
| Usage counters, pricing values and context measurements       | `owlagent-core`                    |
| Optional imported pricing catalogs and snapshot updates       | `owlagent-prices`                  |
| Provider evidence and generation correlation                  | Model binding and provider adapter |
| Ordered public events, Run-local ledger and valuation         | `owlagent-harness`                 |
| Admission, credit holds and durable accounting                | Host                               |
| [Display projection](15-ag-ui-stream-protocol-and-display.md) | `owlagent-stream-protocol`         |
| Instrumentation hooks                                         | `owlagent-harness/otel`            |
| OpenTelemetry providers, sampling, export and shutdown        | Host                               |

## Process-local Run stream

`RunStream` serves one logical Run and one consumer. A collecting caller drains the same
stream. The Harness validates each public observation and records its Thread, Run, production
sequence and occurrence time. Delivery follows production order, including across interrupted
attempts. The Host owns durable journals, cursors and fan-out.

| Observation            | Meaning                                                                    |
| ---------------------- | -------------------------------------------------------------------------- |
| `run_started`          | Preparation succeeded, including a Run with zero requests                  |
| `model_request`        | Request progress and actual transport, such as HTTP or WebSocket           |
| Model and tool events  | Parts and deltas, acceptance or rejection, calls, returns and pending work |
| `recovery`             | Scheduled retry with attempt, limit, delay and optional reason             |
| `delegation`           | Child Run identity and start, completion, failure or cancellation          |
| `context`              | Memory delivery, compaction or Environment topology changes                |
| `usage_report`         | Bounded changes for display after direct accounting                        |
| Transient observations | Tool progress, desktop overlays and browser control waits                  |
| `RunResultEvent`       | Classified local outcome after required cleanup attempts                   |

Use one increasing root sequence for ordered observations, assigning a root position to each
forwarded inline child item. Preserve the child's own `(thread_id, run_id, sequence)` separately.
A child terminal closes its invocation only. Recovery retains earlier observations and their
attribution; it never starts another root sequence.

A slow consumer backpressures the ordered stream within bounded capacity. Cancellation and
required cleanup remain possible while delivery is blocked. Lossy observations may coalesce or
drop independently; they occupy no required position in the replayable sequence. Abandoning the
owning stream follows [Run cancellation](03-run-driver-steering-and-recovery.md). Losing a
separate display consumer leaves the owner intact.

Environment observations use the authorized alias and canonical target-native operands. A
successful file change may project bounded metadata from the provider receipt; failed and
unchanged operations do not establish an applied change. Observations do not reread the file
or disclose original file text as change metadata.

A denied or skipped call publishes its classified reply and remains not dispatched. Keep its
classification distinct from system failure when projecting the [public display](15-ag-ui-stream-protocol-and-display.md#denied-and-skipped-replies).

### Terminal delivery

After cause classification and all required cleanup attempts, a drained stream emits exactly
one `RunResultEvent`. Its disposition is `completed`, `suspended`, `failed` or
`cancelled`. Preserve the primary cause, cleanup issues, outstanding owners and uncertain
effects. A required cleanup failure changes otherwise clean completion or suspension to `failed`;
a cancelled Run remains `cancelled`. Transferred work can still be active at this boundary.

A preparation failure can precede `run_started` and project as a first-frame `RUN_ERROR`.
A crash, early drop or broken stream can leave the consumer without a terminal observation.
Treat that sequence as truncated. Later Host delivery errors cannot create another Run outcome.

## Generation admission

Every new generation goes through one admission boundary before provider dispatch. Apply the
current route, disclosure, usage and capacity limits. Call the `GenerationAdmission` supplied
with `RunBindings::with_generation_admission` when bound. `require_generation_admission` in
`ModelRequirements` or `HostConfiguration` makes its absence a binding failure; otherwise
local limits remain in force.
A Host check can authorize directly or return a `RequestBudget` reservation for this generation.

```mermaid
sequenceDiagram
    participant C as Generation caller
    participant H as Host admission
    participant P as Provider
    participant L as Usage owner
    C->>L: Reserve record capacity and allocate correlation
    C->>H: Check generation, route and attribution
    alt Refused before dispatch
        C->>L: Release unused capacity
    else Admitted
        H-->>C: Permit and optional budget
        C->>P: Begin generation
        P-->>C: Response, partial usage or failure evidence
        C->>L: Record observed work and budget disposition
        L->>H: Report changes before display delivery
    end
```

A refusal, check exception, deadline or callback self-cancellation reports
`model_call_check_failed` before dispatch. Review and compaction propagate that failure even
when their ordinary recommendations are optional. A Run usage-limit breach reports `failed`
with `SafeFailure.code = "usage_limit_exceeded"` and `retry_hint = "dependency_change"`.
Imported history, queued input and synthetic responses without dispatch consume no generation.

### Which requests share admission?

Apply the [model admission rules](04-models-providers-and-output.md#generation-admission):

- A primary request, output retry or driver recovery starts a new generation. Each fallback
  candidate and each effective exact repair, including a 400 item-count overlay trim, gets a
  fresh `call_id`, `GenerationAdmission` and budget even within one `ModelAttempt`.
- A credential refresh is not a generation. An eligible authentication replay, transport retry
  or handshake fallback retains the original admission only under current authority and proof
  that generation never began. If it may have begun, reconcile the original request rather than
  replaying it transparently.
- A verified provider continuation retains the original generation, budget obligation and
  accounting scope. Across Runs it enters a new attempt with `resume_usage = true`. A broken
  socket alone cannot establish continuation.
- A realtime response, including an automatically triggered response, needs its own admission.
  Gate before enabling the triggering action. If a provider can start responses outside that
  gate, disable automatic creation or reject the incompatible mode. Media delivery alone does
  not authorize another generation.
- A model-backed review, auxiliary media reader or compaction summary gets a separate
  admission, including Host-triggered and background jobs. Attribute the reviewer's configured
  model or the Host's per-kind reader selection as `selected_model_id`.

`ModelUsageBinding` supplies a detached caller with its own authorized route, generation gate,
usage scope, attribution, valuation policy, reporter and cleanup responsibility. It supports
metered work outside an active Run, including post-run inference. Record the actual source and
any originating operation independently of the observer's lifetime.

Inline children inherit the admission and reporting policy but use separate ledgers. A
[Host-managed child](08-delegation-and-external-acp.md) uses its own binding. An external ACP
peer controls its own generations. Preserve measured peer usage and currency as attributed
external evidence; a session total cannot stand in for a locally admitted generation.

### Budget disposition

Assign each proposed generation a stable `call_id` of at most 128 characters. Bind a returned
reservation to that identity and the effective route. A Host with durable holds retains enough
correlation to resolve a lost callback or worker independently of process-local budget objects.

1. A cancellation or refusal with proof of no dispatch releases unused reservations and creates
   no provider contribution. If a reservation response is lost, reconcile the original hold.
2. Once dispatched, count the request even if no response arrives. Preserve partial evidence;
   absent token counts stay unknown and valuation can remain `not_reached`. Unknown consumption
   requires Host reconciliation, not an automatic full refund or a zero-valued charge.
3. Settle a finished generation against observed evidence. Preserve the outstanding obligation
   across a confirmed suspension. A continuation rebinds the same obligation under new authority.
4. A failed or uncertain release or settlement remains pending against the original `call_id`.
   Reconcile before a replacement settlement or dependent spend. Repeating an acknowledged
   disposition has no additional accounting effect. Display delivery never settles a hold.

## Usage records and snapshots

A `ModelUsageRecord` retains accounting scope, `call_id`, record identity, response ordinal,
revision, observed provider and model, selected model if known, Agent lineage, invocation source,
optional tool correlation, normalized usage, observed `PriceContext` and valuation evidence. Sources distinguish primary
work, review, media understanding, compaction, realtime and other detached work. A record can
also carry a bounded `ContextBreakdown`.

### Counter semantics

Normalize provider evidence once at the adapter boundary before aggregation or pricing.

- Input includes every prompt token, including cache reads, cache writes and non-text input.
  Cache reads and writes are disjoint subsets of input. Output includes reasoning tokens.
  Add a separately reported subset only when the provider explicitly excludes it from its total.
- `cache_write_5m_tokens` and `cache_write_1h_tokens` are disjoint subsets of cache writes.
  Derive a missing aggregate only when both are available and their checked sum fits. When a
  known subset or their sum exceeds the measured aggregate, record `ConflictingCounts`.
  Retention buckets flow through cumulative and incremental reporting independently; they add
  no tokens beyond the aggregate counted in input.
- Audio and other modality counters can overlap cache or reasoning dimensions. Preserve those
  dimensions as breakdowns. Never add them again to an inclusive total. Derive total tokens as
  normalized input plus output only when both are known.
- Preserve the distinction between a measured zero and an absent count. Flag conflicting
  evidence, such as known disjoint subsets exceeding their total. Leave an indeterminate
  normalized count unavailable and preserve the evidence needed for reconciliation.
- For incremental reports add each distinct ordered increment once to its generation baseline.
  For cumulative reports replace that baseline. Retain source position across a provider
  continuation. If the reporting mode or overlap cannot be established, keep the uncertainty
  instead of guessing a sum.

A contribution is keyed by `(usage_id, record_id, response_ordinal)`. A changed observation
advances its revision and the scope sequence. The newer revision replaces the prior value.
An identical repeat is idempotent, an older revision cannot regress the record and a different
payload at the same revision is a conflict. Apply these rules to estimates replaced by final
counts, changed valuation and resumed provider usage alike.

### Capacity and concurrency

Each accounting scope admits at most 10,000 records and 16 MiB of serialized snapshot data.
Before dispatch reserve a record and enough space for its bounded final representation,
including changes still possible on open records. Concurrent admissions count outstanding
reservations. Exhaustion rejects new work with `usage_capacity_exceeded` without evicting
observed work. Release unused capacity at settlement. Optional diagnostic detail can be bounded
before admission; accounting identities and observed counts are required evidence.

## Reporting and recovery

A bound Host reporter receives new or changed contributions before their display delivery.
`UsageDeltaReporter` is preferred when both interfaces are available. It receives a scope, the
exclusive `after_sequence` and changed records through the inclusive `scope.sequence`.
`UsageSnapshotReporter` instead receives a detached complete `UsageSnapshot`. Without an optional
reporter, the Harness still accounts locally; missing required reporting fails binding.

### Acknowledgement

The Host serializes writers within a scope and atomically persists the record revisions and
covered high-water mark before acknowledging. Compare the offered interval to the committed
frontier:

| Interval                                 | Disposition                                               |
| ---------------------------------------- | --------------------------------------------------------- |
| Starts after the committed frontier      | Reject the gap and recover missing evidence               |
| Extends an acknowledged prefix           | Verify overlap, apply newer revisions and advance once    |
| Already covered                          | Acknowledge compatible duplicates without changing totals |
| Conflicting identity, revision or writer | Reject and retain the original committed state            |

An acknowledgement applies only to its scope, writer and offered interval. A stale reply cannot
advance another writer or erase newer pending changes. A rejection, callback failure or lost
reply reports `usage_report_failed` and retains unacknowledged changes. Reconcile the Host
frontier before resending an overlapping interval. Never repeat the model call to recover usage.

On generation failure, cancellation or failed teardown, flush outstanding changes under a
separate five-second cleanup budget shielded from ordinary cancellation. Preserve the primary
failure or cancellation. On expiry report the unconfirmed interval and cleanup issue. Keep the
last acknowledged frontier, pending contributions and unresolved holds available to the Host
for recovery from its retained records or selected checkpoint. If an abrupt loss leaves only
partial evidence, the Host reconciles that gap before resuming the writer.

### Display delivery

After the direct reporting boundary, emit `usage_report` observations with `usage_id`, scope
sequence, observing Run and changed records. Each display chunk holds at most 64 records and
56 KiB of compact UTF-8 JSON. Multiple chunks can share one frontier. Correlate by contribution
and revision, not by chunk arrival or frontier alone.

For one oversized record, omit optional context detail first and mark the omission. If the
required display representation still cannot fit, mark a display gap and refer the Host to the
accounting snapshot. Preserve the direct record and its acknowledgement. Retrying display
delivery cannot trigger a second accounting write or charge.

### Continuation and attribution

`HarnessState` carries a detached snapshot in `owlagent.usage`. Restore validates scope identity,
revision and sequence continuity, including whether the revisions observed by each cursor can
fit in the sequence prefix it claims. Live reporters, budget handles and pricing catalogs are fresh
bindings. The Host owns the current writer fence and durable acknowledgement evidence.

- Ordinary continuation, including HITL answers, defaults to `resume_usage = false` and a fresh
  scope. A fork always starts fresh; it cannot acquire the source writer through a copied cut.
- `resume_usage = true` preserves `usage_id` and its sequence domain under a new `RunId`.
  Verify the exact predecessor and fence the prior writer before admitting changes. A provider
  suspension requires this mode; reject missing or incompatible continuity before dispatch with
  `usage_resume_required`.
- `result.usage` reports the increment for this Run. `result.usage_snapshot.records` contains
  cumulative ledger records, including the full record of a generation continued across Runs.
  Use the increment for per-Run totals; summing snapshots would count earlier work again. Omit an indeterminate difference rather than recounting an
  earlier Run or publishing a negative count. If a resumed provider reports a served model that
  conflicts with the published attribution, retain the new evidence as an accounting gap and
  fail the generation without repricing the original record.
- Hosts join stable identities across lineage for tree-wide billing. The
  [AG-UI terminal rollup](15-ag-ui-stream-protocol-and-display.md) includes this Run's inline
  children and recovered attempts, excluding independent async Runs and prior contributions.

## Pricing

Each Agent definition selects one `ModelCostPolicy`: a static immutable `CostCatalog`, a live
`CostCatalogSource`, a custom evaluator, or explicit opt-out. Root Run admission reads a live
source once and retains its catalog. `RunBindings::with_cost_catalog` overrides that choice
for one root Run. Inline children inherit the root policy, including its frozen revision.
A suspended provider generation verifies its original pricing basis before continuation;
the Host can bind the retained revision even if the live source has advanced.

`ModelCostInput` carries selected and served identities, safe provider origin, request-start
and response timestamps, normalized usage and `PriceContext`. The context is a content-free
map of at most eight keys. Keys contain lowercase ASCII letters, digits or underscores
(up to 32 bytes); labels contain up to 64 bytes and no control characters. Adapters carry
observed values such as `service_tier`, `speed` and `processing` through response metadata,
usage and suspension. Harness Runs pass that evidence through directly. When a Host constructs
its own `ModelCostInput` for offline or batch valuation, `PriceContext::merge_host_defaults`
adds missing context keys without overwriting provider observations.

### Exact Host tariffs

`HostTariffCatalog` matches exactly one provider/model/route family active at request start.
A rule's start is inclusive and its end exclusive. Use an exact served tier, treating OpenAI
`fast` as `priority`. Only absent, `default`, `standard` or `on_demand` can fall back to the
untiered rule. Within a tier, use the smallest eligible inclusive input ceiling.

Partition inclusive counts once. Separately priced modality and cache or reasoning axes
require the intersection or an explicit tariff covering it. Compute exact decimal amounts
with the rule's divisor and rounding policy. Keep currencies separate. Exact rules can
price total cache writes. A `HostTariffCatalog` band with any explicit `CacheWrite5m` or
`CacheWrite1h` tariff declines with `UnpricedUsage`; `PriceOverlay::set` rejects such bands.
Use `genai-prices` estimates or a `VersionedCustom` policy for retention-specific rates.

`ModelCostQuote::Applied` carries the exact Host amount, currency, provenance and rule ID.
`Estimated` carries an estimate, its currency, provenance, matched upstream provider and
model, and warnings. `declined`, `failed`, `disabled` and `not_reached` carry no amount.
A declined or failed valuation leaves usage intact; settlement is a separate Host decision.

### Imported pricing catalogs

`owlagent-prices` wraps `genai-prices` 0.4.1. Its bundled dataset is available offline with
no refresh feature. `from_json` accepts the upstream v2 provider array or a v3 artifact with
both `units` and `providers`. The calculator selects date, daily time and context variants
using the request-start instant and observed pricing context. It partitions inclusive totals
with cache retention, reasoning and audio evidence. Unknown aggregate input or output or
contradictory usage declines pricing. Estimates use USD and round half-even to 12 decimal
places. The importer identifies Vertex by the `google-vertex` provider alias or by the
`google` provider with a `google-vertex` API family. Only absent or baseline Vertex tiers
can use Gemini Developer API rates, without forwarding the Vertex tier as a Developer API
label. An exact whole-key `PriceOverlay` takes precedence using the original provider and
model; an empty override masks the key.

With `refresh`, `PriceCache::builder()` selects `DEFAULT_SOURCE_URL`, the raw GitHub v3 feed,
with a one-hour freshness window and a one-minute failure backoff. The Host calls refresh or explicitly runs a
cancellable timer. Readers obtain one immutable snapshot without I/O. Concurrent due checks
share one HTTP request. A valid same-source HTTP 304 renews freshness without changing the
revision; a valid HTTP 200 replaces the source as a unit. Fetch, validation and disk errors
preserve the previous snapshot and validator. A revision identifies engine and adapter
versions, source content and Host overrides; freshness and ETags are separate metadata.

An optional disk path stores validated source bytes and freshness metadata in one atomic
replacement. Missing or invalid disk data falls back to the bundle on startup. Mirrors use
HTTPS with public-only direct DNS by default. An explicitly allowed local mirror still
cannot reach metadata addresses. The client sends an identity body request with a 4 MiB
response cap, a three-second connect timeout and a 15-second total timeout, without proxy,
redirects, credentials or automatic retries.

## Context measurements

`ContextBreakdown` uses `TextCharacters` (`text_characters_v1` on the wire) on the final
model-neutral request projection.
Count Unicode scalar values in each delivered text occurrence, including whitespace, before
provider-specific framing or escaping. For structured textual arguments and results count the
compact projected JSON once. Assign each occurrence to one group by provenance:

- `system`, `tools`, `skills`, `memory` and `environment_context`;
- `runtime_state`, `conversation`, `tool_calls` and `other`.

`counted_input_characters` is the sum of the group character totals. Each entry in `groups`
reports `characters` and may carry item details and an `omitted_items` count. The measurement
reports a `total` item per measured group, counting repeated occurrences separately from distinct
versions. Tool-call details also report measured call counts and character counts for structured
arguments and results. File memory details distinguish automatically projected material from
explicit file reads by logical mount. `visible_reasoning_characters`, when present, is the subset
of conversation characters from visible reasoning text. Private reasoning and opaque replay
artifacts are excluded. `unmeasured_media` counts projected occurrences by kind in each group;
`unmeasured_content` identifies kinds across the request (`audio`, `image`, `video`, `document`,
or `other`). These measurements do not estimate provider tokens or expose prompt text, paths,
media locations, or source version identifiers.

## OpenTelemetry

`owlagent-harness/otel` exposes instrumentation through the OpenTelemetry API. Tracing and
metrics are independently off by default. Resolve explicit Host selections first, including an
explicit off, then any permitted environment settings once at build time. Enabled signals use
the selected Host provider; disabled signals cannot fall back to global providers. Reject
competing instrumentation owners on one executable.

| Variable                 | Values                     | Default                                 |
| ------------------------ | -------------------------- | --------------------------------------- |
| `OWLAGENT_TRACE_LEVEL`   | `off`, `verbose`           | `off`                                   |
| `OWLAGENT_TRACE_CONTENT` | `none`, `standard`, `full` | `standard`, dormant when tracing is off |
| `OWLAGENT_METRICS`       | `off`, `standard`          | `off`                                   |

`none` emits structure only. `standard` permits authorized prompt, output and tool text with
root input and output each bounded to 8 KiB. `full` can additionally include authorized binary
content and request parameters within Host capture limits. All levels exclude credentials,
private reasoning and replay artifacts, expanded object bytes or base64, and sensitive transport
material. Apply exclusions before recording, including on errors. If safe projection is not
possible, omit the affected content.

### Span ownership

```mermaid
flowchart TD
    Host[Optional Host span] --> Run[Logical Run]
    Run --> Prep[Preparation]
    Run --> A[Model attempt]
    A --> M[Provider request]
    Run --> T[Tool execution]
    T --> C[Inline child Run]
    T --> X[Tool review]
    Run --> R[Recovery or compaction]
    D[Independent async child trace] -. Span link .-> T
```

The Run span covers preparation through cleanup and classification. An attempt ends before tool
settlement. Attribute auxiliary requests to the operation that issued them. A retained execution
closes its foreground span at handoff. Subsequent work can link to that context without keeping
an idle span open. An async child starts an independent trace with a link to its delegating span
when valid context is available. Without it, keep the separate trace and rely on authorized
Host execution correlation; never fabricate a parent span.

Under `standard` or `full`, spans receive a bounded `session.id` at creation. The Host can
supply approved session and user identifiers; a valid Thread ID is the default session identifier.
Inline Runs inherit their parent's `session.id` and `user.id`. A span link does not transfer
these attributes. Host-supplied root attributes cannot occupy `session.id`, `user.id`,
`owlagent.*`, `langfuse.*`, or `gen_ai.*`. These identifiers are never metric dimensions.

A dispatched generation records `gen_ai.operation.name = chat`, its requested model, the serving
adapter as `gen_ai.provider.name` when known, and the served model when known. Measured input,
output, cache-read and cache-write counts use `gen_ai.usage.input_tokens`,
`gen_ai.usage.output_tokens`, `gen_ai.usage.cache_read.input_tokens`, and
`gen_ai.usage.cache_creation.input_tokens`, respectively. Only
primary generation spans with nonempty projected Skill context record a bounded available-count
attribute. Descriptions, source paths, and Skill contents do not enter this attribute.

A dispatched chat records `gen_ai.response.time_to_first_chunk` in seconds at the first nonempty
public content chunk or atomic value, before publishing the observation. Metadata, usage and
private replay frames do not count. Use final generation evidence for
`gen_ai.usage.reasoning.output_tokens`, including a reported zero, and omit an absent or
unrepresentable count. The chat span is materialized after dispatch, not between authorization
and sending. Authorized tool attribution covers the target and its owning capability; accepted
review and approval decisions emit fixed labels without reasons, parameters or approver data.

### Metrics and lifecycle

Use instrumentation scope `owlagent-harness` and the following low-cardinality instruments:

| Instrument                            | Kind and unit            | Allowed dimensions     |
| ------------------------------------- | ------------------------ | ---------------------- |
| `owlagent.harness.run.duration`       | Histogram, `s`           | Run outcome            |
| `owlagent.harness.run.active`         | Up-down counter, `{run}` | None                   |
| `owlagent.harness.run.model_attempts` | Histogram, `{attempt}`   | Run outcome            |
| `owlagent.harness.operation.duration` | Histogram, `s`           | Bounded operation kind |

Record one duration and attempt count per classified Run, including zero attempts. Balance each
active increment once at cleanup. Use fixed outcome and operation categories; exclude user,
Thread, Run, endpoint and free-form tool identifiers from dimensions. Metrics work independently
of spans. The Host configures the SDK, resource, sampling, exporters, batching, flush and
shutdown. Export drops and failures remain diagnostic; they cannot change execution, accounting
or checkpoint publication.

## Conformance vectors

1. **Terminal delivery.** Fail cleanup after success and after cancellation. A drained stream
   delivers one failed or cancelled result respectively. A broken stream stays truncated.
2. **Generation identity.** Exercise fallback, exact repair, review, reader, summary and live
   response creation. Each new generation checks admission. A proven pre-generation auth retry
   retains its check. A refused check never reaches the provider.
3. **Reservation race.** Cancel between permit and send, then lose settlement after a different
   dispatch. Release the first hold and reconcile the second without another generation.
4. **Normalization.** Combine incremental counts, an inclusive cumulative final and disjoint
   cache reads and writes. An out-of-order earlier revision cannot increase the final total.
5. **Capacity and reporting.** Race the last record reservation. Lose a durable ACK and report
   an overlapping interval. Reject a gap. Oversized display detail leaves direct usage intact.
6. **Cleanup budget.** Delay a reporter beyond five seconds after cancellation. Preserve the
   cancellation, pending interval and cleanup issue; recover against the Host frontier.
7. **Continuation.** Reject a suspended generation without `resume_usage`. Resume an input count
   of 80 at 110. Display 30 new tokens while the ledger retains 110. A fork cannot take over.
8. **Pricing.** Apply a Host ceiling exactly once. Decline a band and reject an overlay that
   set separate cache-write retention tariffs. Estimate mixed retention and date, daily time
   and context variants. Distinguish Developer API tiers from Vertex traffic for the same
   provider identity. Revalidate after one hour without revising a retained body. Advance a
   live source between Runs and require the original revision for a suspended generation.
9. **Telemetry.** With an explicit off override and a failing exporter, keep Run outcomes intact.
   Verify redaction at every level, balanced active counts and async children with and without
   parent span context.
