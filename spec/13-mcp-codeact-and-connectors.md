# 13. MCP, CodeAct, and Connectors

## Design Position

OwlAgent integrates external tool ecosystems, restricted programmatic tool orchestration, and third-party Web and application Connector providers through explicit, feature-gated Capabilities in `owlagent-harness`:

- **MCP Client (`feature = "mcp"`):** Connects to local stdio and remote streamable HTTP Model Context Protocol servers, binds fresh per-Run headers through `ContextualMCP`, enforces bounded tool-name projection, supervises **SEP-2663 Recoverable MCP Tasks** and **MCP Elicitation**, and loads read-only Skills over MCP.
- **Restricted CodeAct (`feature = "codeact"`):** Allows a model to coordinate multiple eligible tools inside one tool call behind an abstract `CodeActRuntime` trait without pulling an embedded script VM into default workspace builds.
- **Web and Connector Providers:** Provides inert provider definitions, conditional authentication declarations, setup-identity verification, versioned tool-catalog discovery, verified webhook event hooks, and egress-constrained web search/scrape operations.

Across all three surfaces, external tool schemas, server annotations, web content, and sandbox scripts never widen authority beyond the Run's prepared tool surface, permission policy, and Host bindings.

## Ownership Matrix

| Concern                                                                     | Owner                                                        |
| --------------------------------------------------------------------------- | ------------------------------------------------------------ |
| MCP server trust, OAuth credentials, transport lifetime, elicitation UI     | Host                                                         |
| `ContextualMCP`, `BoundedPrefixToolset`, MCP Tasks supervision, MCP Skills  | `owlagent-harness` (`mcp` feature)                           |
| `CodeActCapability`, typed eligibility, limits, nested dispatch bridge      | `owlagent-harness` (`codeact` feature)                       |
| Restricted script execution, memory/recursion/wall-time enforcement         | Concrete `CodeActRuntime` implementation                     |
| Connector & Web definitions, credential schemas, setup/event verification   | `owlagent-harness` provider interfaces                       |
| Connector account persistence, webhook HTTP serving, Web egress deployment  | Host                                                         |
| Retained execution records (`ToolExecutionRecord`) and durable scheduling   | `ToolExecutionRuntime` & Host (chapter 06)                   |

## Model Context Protocol (MCP)

### Transports, Contextual Binding, and Tool Surface

The MCP client supports two local-execution transports:

- **Stdio transport:** Launches a trusted local command with explicit opt-in environment inheritance, separate stderr draining, and process-tree cleanup on close.
- **Streamable HTTP transport:** Honors `RunConfiguration.allowed_hosts` on the target URL and every redirect hop, applies Host TLS and standard proxy routing (`HTTP_PROXY`/`HTTPS_PROXY`/`ALL_PROXY`/`NO_PROXY`), and never forwards authorization headers across redirects or cross-origin hops.

Binding, schema, and permission contracts:

1. **`ContextualMCP`:** Resolves fresh per-Run headers and transport options once per logical Run on `AgentContext`, reusing that bound replacement across internal `ModelAttempt` retries while isolating independent Runs and never mutating shared definitions.
2. **`BoundedPrefixToolset`:** Projects local MCP tool names into a 64-character wire budget as `<prefix>_<native>` (`ToolPrefix`: 1..=20 lowercase ASCII chars starting with a letter). Long or invalid names receive a deterministic digest alias; projected collisions fail preparation loudly. Dispatch, `ToolPermissions`, `object_ref_tools`, and `CodeActToolPolicy` always match the **original unprefixed native tool name** and canonical `mcp/<source-id>/<native-name>` identity.
3. **External schema compatibility:** Locally executed MCP tools expose `ToolDefinition.strict = false` so arbitrary upstream JSON Schemas remain intact; execution-side validation, permissions, and approvals remain authoritative.
4. **Annotations are hints, never authority:**

| Matched permission rule                  | Policy default | `respect_mcp_annotations` | `readOnlyHint: true` | `destructiveHint: true` (not read-only) | Effective mode        |
| ---------------------------------------- | -------------- | ------------------------- | -------------------- | --------------------------------------- | --------------------- |
| Explicit (`allow`/`deny`/`ask`/`review`) | Any            | Any                       | Any                  | Any                                     | Matched rule          |
| `inherit`                                | Explicit       | Any                       | Any                  | Any                                     | Tool declared default |
| `inherit`                                | `inherit`      | `false` (default)         | Any                  | Any                                     | Tool declared default |
| `inherit`                                | `inherit`      | `true`                    | `true`               | Any                                     | `allow`               |
| `inherit`                                | `inherit`      | `true`                    | `false` / absent     | `true`                                  | `ask`                 |

MCP approval requests always surface annotation risk (`low` for read-only, `high` for destructive) independently of `respect_mcp_annotations`.

5. **Object Reference Transport:** Local MCP servers opt into `owlagent-object://obj_*` substitution via `object_ref_tools` rules defined in [Memory, Objects, and Media](12-memory-objects-and-media.md).
6. **No opaque replay:** Transport failure, timeout, or disconnect after dispatching `tools/call` settles as `UnknownEffect` and never automatically replays the business tool call. Teardown cancels local client waits and terminates owned stdio process trees without claiming remote rollback.

### SEP-2663 Recoverable MCP Tasks and Elicitation

An MCP server supporting SEP-2663 may answer `tools/call` with a durable task handle instead of an immediate result. OwlAgent persists MCP task supervision directly on `ToolExecutionRecord` under [Execution Ownership and Effect Recovery](06-execution-ownership-and-effect-recovery.md):

```mermaid
stateDiagram-v2
    [*] --> Dispatched: tools/call
    Dispatched --> Completed: Immediate tool result
    Dispatched --> Checkpointed: Server returns SEP-2663 task handle
    Checkpointed --> Polling: Save binding + task_id + poll deadline on ToolExecutionRecord
    Polling --> InputRequired: tasks/get returns input_required
    InputRequired --> Polling: Host sends tasks/update & publishes updated handle
    Polling --> Completed: tasks/get returns terminal MCP result
    Polling --> CancelledOrExpired: Explicit cancel or task expiry
    InputRequired --> CancelledOrExpired: Explicit cancel or task expiry
```

1. **Checkpoint before polling:** Harness checkpoints `McpTaskExecutionState` (task ID, originating connection binding, poll deadline, expiration timestamp, and optional `input_required` elicitation entries) onto the `ToolExecutionRecord` before issuing the first poll.
2. **Handoff and crash recovery:** Foreground waits follow ordinary `ToolExecutionConfig` policy and return an `exec-*` receipt on timeout or Immediate Steering. Recovery after worker restart or handoff polls the original handle with `tasks/get` and **never** replays `tools/call`.
3. **Progress vs terminal:** MCP request progress notifications coalesce (~250 ms window, <= 512 chars plain text) onto transient `owlagent.harness.tool_progress` events and never establish task completion. Only terminal `tasks/get` evidence settles the `ToolExecutionRecord`.
4. **MCP Elicitation (`input_required`):** Polling parks whenever `tasks/get` reports `input_required`, retaining the server's elicitation IDs and payload (bounded form schema or HTTPS URL with display host). Hosts project active elicitations via `PendingInteractions` in [AG-UI Stream Protocol and Display](15-ag-ui-stream-protocol-and-display.md), authorize the user's reply, invoke `tasks/update`, and publish the updated handle to resume polling.

### Skills over MCP

MCP servers may expose read-only Skill catalogs consumed by the Skills layer in [Checkpoints, Context, and Compaction](07-checkpoints-context-and-compaction.md). Discovery respects server timeouts, byte budgets, and untrusted-content escaping; MCP Skills never execute host code or grant Environment permissions.

## Restricted CodeAct Orchestration

`CodeActCapability` (`feature = "codeact"`) exposes `run_code` (inline script) and/or `run_program` (file-backed script read through an authorized Environment `FileOperator`) to coordinate multiple eligible tools within one model tool call.

### `CodeActRuntime` Trait Boundary and Limits

OwlAgent decouples orchestration from the script engine via a `CodeActRuntime` trait so default builds incur zero embedded VM dependencies while concrete sandboxes (restricted Python, Wasm, or JS engines) enforce pure-compute isolation:

| Limit field            | Default    | Enforced boundary                                                    |
| ---------------------- | ---------- | -------------------------------------------------------------------- |
| `max_source_bytes`     | `256 KiB`  | Inline script or file-backed program source UTF-8 size               |
| `max_output_bytes`     | `10 MiB`   | Outer returned value and captured runner output                      |
| `max_state_bytes`      | `10 MiB`   | Aggregate serialized JSON size of explicit `store` namespace         |
| `max_state_entries`    | `256`      | Distinct keys stored in the CodeAct `AgentContextState` namespace    |
| `max_tool_calls`       | `128`      | Admitted nested host tool attempts per runner invocation             |
| `max_concurrency`      | `16`       | Concurrent in-flight nested tool callbacks per runner invocation     |
| `timeout_seconds`      | `300.0`    | Wall-time deadline per runner invocation                             |
| `max_memory_bytes`     | `100 MiB`  | Sandbox heap ceiling                                                 |
| `max_recursion_depth`  | `1000`     | Sandbox call-stack depth ceiling                                     |

Sandboxed code has no ambient filesystem, network, subprocess, environment-variable, or credential access. A Host may lower any limit but never widen runtime or deployment ceilings; unsupported limits fail construction or execution rather than being silently ignored.

### Typed Eligibility and Nested Dispatch

Eligibility is an owner-controlled typed policy (`CodeActToolPolicy`), never inferred from tool names, descriptions, JSON Schemas, or `readOnlyHint` annotations. Runner tools, external client tools, provider-native tools, deferred-loading controls, delegation tools, compaction/handoff tools, structured user interaction, and tools requiring cross-turn suspension are permanently excluded. Valid final names are deterministically mapped to collision-free sandbox identifiers; any canonical or sanitized collision fails preparation.

```mermaid
flowchart LR
    Call["Model Call (run_code / run_program)"] --> Sandbox["CodeActRuntime Sandbox"]
    Sandbox -->|"await tool(**kwargs)"| Bridge["CodeAct Dispatch Bridge"]
    Bridge -->|"count, byte, concurrency & usage check"| Surface["Immutable PreparedSurface Snapshot"]
    Surface --> Gate["Ordinary tool pipeline for the resolved target"]
    Gate --> Owner["Original Owning Toolset"]
    Owner --> Sandbox
    Sandbox --> Outer["Bounded Result or Outer exec-* Receipt"]
```

Nested dispatch and lifecycle invariants:

1. **Shared policy and surface:** Each runner invocation captures one immutable snapshot of the step's `PreparedSurface`. Every nested callback checks `max_tool_calls`, cumulative argument/result byte budgets, `max_concurrency`, and parent `UsageLimits.tool_calls_limit` (waiting on pending callbacks before rejecting a borderline projection), then enters the [ordinary tool pipeline](05-tools-permissions-and-deferred.md) on the exact target, including the same front gate, validation, effective-value checks, and authorized object substitution.
2. **Proxy `ToolSearch` composition:** When proxy `ToolSearch` precedes CodeAct, only the discovery/description/call controls are exported for grouped sources. A nested proxy call resolves `(group, tool, arguments)` against the same `PreparedSurface`, independently verifies the resolved target's typed CodeAct eligibility, and dispatches the target directly with conservative sequential barrier ordering.
3. **Zero orphaned tasks:** Every nested tool callback spawned by a runner MUST settle or cancel and join before the runner exits—including on timeout, memory exhaustion, sandbox exception, or cancellation.
4. **Outer-only retention and compaction fence:** Only the outer runner enters `ToolExecutionRuntime` and may release a foreground wait with an `exec-*` receipt. Nested calls always await real results (or run-local process handles) without independent runtime admission. While a retained runner holds a live `PreparedSurface` catalog dependency, history replacement is deferred per [Checkpoints, Context, and Compaction](07-checkpoints-context-and-compaction.md). This does not defer Immediate Steering or release of the outer foreground wait under [execution ownership](06-execution-ownership-and-effect-recovery.md).
5. **Inline-only deferral:** Nested approvals or deferred calls succeed only through inline Host handlers that settle before the runner continues; unresolved cross-turn deferral fails the nested callback inside the sandbox rather than suspending interpreter state.
6. **Opt-in final output submission (`allow_final_output`):** When enabled with structured output targets, the runner stays foreground-only, stops execution immediately upon calling an output target, drains prior callbacks, and submits arguments to `OutputContract` validation.
7. **Explicit stored values:** `store`, `load`, and `forget` persist explicit JSON values in the CodeAct `AgentContextState` namespace (surviving Host checkpoint/restore independently of sandbox exceptions), never interpreter heaps or closures. Root, child, and forked Threads never share a catalog, interpreter, or state namespace.

## Web and Connector Providers

Provider definitions are inert immutable values declaring stable `type` (`^[a-z][a-z0-9_]{0,63}$`), `display_name` (<= 128 chars), configuration and credential JSON Schemas (self-contained, no remote `$ref`), conditional `Authentication` rules (`required`, `optional`, `forbidden` with exact JSON scalar cases), and domain operations. Constructing or inspecting a definition performs zero I/O and grants zero authority.

### Connector Provider Contract

| Boundary           | Normative requirement                                                                                                                                                                          |
| ------------------ | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Setup identity     | `SetupStarted.expected_metadata` captures provider-resolved string predicates at setup start; every key MUST match `ConnectionInspection.safe_metadata` before granting account authority.     |
| Catalog pagination | `tool_catalog(connector_key, provider_version?)` holds one exact upstream version across every discovery page and sparse detail fetch; version mismatches or unavailable versions fail closed. |
| Event verification | Optional `verify_event` validates webhook signatures and versioned event schemas before normalizing messages; the Host owns HTTP serving, storage, and delivery.                               |
| Secret isolation   | Credentials stay out of representations, `safe_metadata`, and `HarnessState`, revealed only at the outbound HTTP transport boundary.                                                           |

### Web Provider Contract

Web providers expose optional `search` and `scrape` operations with explicit declared support for restricted-host scraping:

1. **Egress safety:** Every outbound HTTP request and redirect hop validates against `RunConfiguration.allowed_hosts` and Host endpoint/TLS policy (audience-safe HTTP(S), no embedded credentials, no HTTPS downgrade, bounded redirects, bounded response bytes and timeouts). Under restrictive `allowed_hosts`, provider-managed native web search is disabled in favor of Host-checked web tools, and failed proxies never fall back to direct connections.
2. **Untrusted provenance:** All search snippets, URLs, titles, and scraped text enter model context as untrusted data with explicit source provenance; web responses never escalate permissions or modify instructions.

## Failure Semantics and Compatibility

| Condition                                                  | Required outcome                                                                                                |
| ---------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------- |
| Projected MCP name collision or invalid `ToolPrefix`       | Fails preparation before model work                                                                             |
| Previously advertised MCP tool withheld from active Run    | Returns MCP tool error (`isError: true`) with skip guidance; unknown tool remains parameter error               |
| Dispatched `tools/call` interrupted by transport loss      | Settles as `UnknownEffect`; never automatically replayed                                                        |
| CodeAct sandbox timeout, OOM, recursion overflow, or panic | Tears down sandbox, cancels/joins all nested callbacks, preserves committed `store` writes, reports uncertainty |
| CodeAct unsupported configured limit                       | Fails construction or execution; never silently ignored                                                         |
| Connector `expected_metadata` mismatch or missing key      | Fails account activation closed                                                                                 |
| Connector catalog version mismatch across pages            | Fails discovery without blending schemas from multiple versions                                                 |

## Conformance Vectors

1. **MCP Prefix Collision & Annotation Precedence:** Mount an MCP server whose `tool_prefix` collides with another tool and verify preparation fails; mount a server with `destructiveHint: true` and verify an explicit `allow` rule overrides the hint while `inherit` with `respect_mcp_annotations = true` triggers `ask`.
2. **SEP-2663 Task Recovery Without Replay:** Dispatch an MCP tool returning a task handle, checkpoint `ToolExecutionRecord`, simulate restart, and verify recovery polls `tasks/get` rather than re-sending `tools/call`.
3. **MCP Elicitation Park & Resume:** Return `input_required` from `tasks/get`; verify polling pauses, `PendingInteractions` projects the elicitation, and polling resumes only after Host `tasks/update`.
4. **CodeAct Eligibility & Zero Orphan Tasks:** Attempt to call an excluded tool or spawn 8 slow callbacks when `timeout_seconds` fires; verify the excluded call fails pre-dispatch and every nested callback cancels and joins before `run_code` returns.
5. **CodeAct Nested Deferred Refusal:** Trigger an unresolved `ApprovalRequired` inside `run_code` without an inline handler; verify the runner does not suspend the interpreter and returns a bounded failure inside the sandbox.
6. **Connector Setup Identity & Version Pinning:** Capture `expected_metadata = {"auth_config_id": "cfg_1"}` and inspect `"cfg_2"` -> verify closed rejection; request `tool_catalog` with pinned version and simulate a page returning a different version -> verify closed failure.
7. **Web Egress Redirect Hop Check:** Issue `scrape` to an allowed host that 302-redirects to a disallowed host under `RunConfiguration.allowed_hosts`; verify rejection before dialing the disallowed host.
