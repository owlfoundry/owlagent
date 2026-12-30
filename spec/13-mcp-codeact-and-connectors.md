# MCP, CodeAct, and connectors

A Host can bind external tools, let a restricted program coordinate prepared tools, or connect
an account to a versioned provider. The execution path determines who sees credentials, who
can dispatch and which evidence can settle an invocation.

| Surface                        | Owning contract                                                                          |
| ------------------------------ | ---------------------------------------------------------------------------------------- |
| `owlagent-harness/mcp`         | MCP client transports, local tool bindings, tasks and elicitation                        |
| `owlagent-harness/codeact`     | Runner catalog, limits and nested tool dispatch                                          |
| Host-supplied `CodeActRuntime` | Restricted computation and interpreter lifetime                                          |
| Harness provider interfaces    | Inert connector and Web definitions, discovery and verification                          |
| Host                           | Accounts, credentials, network policy, setup UI, webhook serving and durable supervision |

## MCP trust paths

A remote server can be reached by the Harness, a model provider or an external agent. Choose the
path at preparation. Failure on one path cannot silently transfer a call to another.

| Path                 | Dispatcher                 | Scope and policy                                              |
| -------------------- | -------------------------- | ------------------------------------------------------------- |
| Local MCP client     | Harness sends `tools/call` | Prepared local tool, Host-bound transport and ordinary policy |
| Provider-native MCP  | Serving model provider     | Provider capability, approved disclosure and native evidence  |
| ACP Host tool bridge | Peer requests a Host tool  | Active root prompt and Host dispatcher                        |

The local client owns prefix projection, argument validation, local review, authorized object
expansion and task supervision. The Host approves the server and binds credentials to the
selected account and endpoint. The provider-native path discloses only explicitly authorized
connection inputs. It requires provider support for applicable egress and authorization rules;
withhold it if those guarantees are unavailable. A provider-owned call stays in its native
[message group](01-messages-content-and-history.md).

The [ACP bridge](08-delegation-and-external-acp.md#callback-authority-and-host-tools) exports
Host tools to a peer. It owns its shorter name budget, discovery during setup and idle periods,
and the difference between withheld and unknown tools. `owlagent-harness/acp` is independent of
the MCP client. A bridge exporting a locally bound MCP target also applies that target's client
policy.

### Transport and discovery

- **Stdio.** Start the trusted Host-selected command with explicit argv and environment.
  Drain stderr separately from the protocol. The built-in transport uses a Unix process group;
  trusted servers must keep descendants in that group. On close settle the owned process tree
  and report incomplete cleanup under its original owner. Targets without this process-group
  support use Streamable HTTP.

- **Streamable HTTP.** Check `RunConfiguration.allowed_hosts`, endpoint trust and TLS policy on
  the initial request and before every redirect. Honor the Host's proxy routing, including
  `HTTP_PROXY`, `HTTPS_PROXY`, `ALL_PROXY` and `NO_PROXY` where enabled. Strip authorization
  on redirect. A new origin needs separate Host authorization. The Host authorizes every
  eligible proxy and any possible direct route, including `NO_PROXY` bypass. Do not replay a
  possibly dispatched mutation, a task-capable call, or a call carrying materialized objects
  to follow a redirect or recover a failed connection.

  For each hop in normal work or recovery, select one route. Use validated DNS and literal
  addresses for direct connections; use operator-side DNS for a configured proxy. A proxy failure
  never falls through to direct, and `NO_PROXY` bypasses the proxy, not the address policy.

Resolve contextual headers and transport options once for the logical Run. Reuse the binding
across `ModelAttempt` retries, recheck current grants at dispatch and isolate other Runs.
Transport loss, cancellation or timeout after possible dispatch leaves `UnknownEffect` unless
stronger evidence exists. Close ends local waits; the original execution owner reconciles
remote work.

`McpProtocol::Current` negotiates MCP 2026-07-28 using `server/discover` and per-request profile
metadata. A Host can instead select `LegacyInitialize` with 2025-11-25, 2025-06-18 or 2025-03-26.
Verify the exact version and capabilities before `notifications/initialized`. Keep any HTTP session
identifier on the original binding. Legacy results cannot start a modern `input_required`
continuation. Protocol errors never trigger negotiation on a different profile.

`McpOnError::Fail` propagates connection and discovery errors. `Skip` makes a source optional:
on an availability failure close it and discard the entire catalog. Authority refusal, invalid
negotiation, malformed catalogs, cancellation, required recovery and failed cleanup still fail.
A clean peer EOF can signal unavailability. HTTP 401 or 403, a denied redirect, malformed JSON,
a partial frame and an oversized frame remain failures regardless of content type.

Use the Host-bound server and account identity and verify advertised operations before tool
discovery. Bound pages, schema size, response bytes and time. Pin the prepared target's
source, account and schema identity for the step. Refresh changed catalogs at a new preparation
boundary. A revoked or replaced target fails the current dispatch.

Read-only MCP Skill catalogs feed [Skill discovery](07-checkpoints-context-and-compaction.md).
Apply the same discovery limits, retain source identity for rereads and project escaped,
untrusted content. [File Skill sources](09-environments-and-operations.md#file-skill-sources)
use the authorized Environment view instead of MCP. Skill text supplies neither executable Host
code nor resource grants.

### Tool names and permissions

Budget 64 characters for the full model name `<prefix>_<native>`. `ToolPrefix` has 1–20
lowercase ASCII characters and starts with a letter. Use a stable digest alias for a long or
invalid native name. Reject invalid prefixes and projected collisions before model work. Preserve
upstream JSON Schema semantics with a non-strict provider declaration and local validation.
Keep the server's top-level description separate from `inputSchema` in direct and grouped
projections. A missing `_meta.ui.visibility` includes the model. An explicit value must be an
array of `model` and `app` entries that includes `model`; hidden entries still count against
catalog limits. The Host supplies the source's [definition authority](05-tools-permissions-and-deferred.md#definition-authority).
Server metadata cannot raise it.

Resolve the alias to the original unprefixed name and stable source. Apply
[tool identity and permissions](05-tools-permissions-and-deferred.md) to the canonical
`mcp/<source-id>/<native-name>` with each segment independently percent-encoded. Dispatch,
CodeAct eligibility and [object disclosure](12-memory-objects-and-media.md) use that same target.
A server cannot grant object export through its own annotations.

Project direct and recovered tool completions through the same
[result boundary](#observation-and-settlement).

Select the most specific permission rule first. Without a match select the configured default.
An explicitly matched `inherit` selects source policy directly, not the next broader rule.
`respect_mcp_annotations` defaults to false. The following table applies in order:

| Selection                                  | Respect hints | Server hints                                         | Effective policy                            |
| ------------------------------------------ | ------------- | ---------------------------------------------------- | ------------------------------------------- |
| Concrete rule or selected concrete default | Either        | Any                                                  | Selected `allow`, `deny`, `ask` or `review` |
| `inherit`                                  | No            | Any                                                  | Trusted tool default                        |
| `inherit`                                  | Yes           | `destructiveHint: true`, including conflicting hints | `ask`                                       |
| `inherit`                                  | Yes           | `readOnlyHint: true` without destructive hint        | `allow`                                     |
| `inherit`                                  | Yes           | Neither affirmative hint                             | Trusted tool default                        |

Indicate destructive or contradictory hints as high risk and unopposed read-only hints as low
risk in approval prompts, even when ignored for policy. Missing hints leave risk unspecified.
These hints never grant resource access, replay eligibility or CodeAct admission.

### MCP Apps

An opted-in Host advertises the MCP Apps UI extension. For successful, admitted results whose
tool declares a UI resource URI, the SDK calls the Host with the original descriptor, arguments
and result before model-facing redaction. The callback is live and borrowed: a replacement
worker cannot reconstruct a capture when the original descriptor or arguments are unavailable.

`McpAppClient` uses the bound MCP transport and validates arguments against the discovered tool
schema. It exposes app-visible tools (including app-only tools) and separately authorized
resource discovery and reads. It does not run model tools, accept elicitation or submit
recoverable tasks. App metadata alone never grants permission to fetch a resource.

## Elicitation and recoverable tasks

A direct elicitation belongs to the active request under its negotiated MCP profile. Bind the
interaction to the server, account, originating call, request identity and expiry. Validate a
bounded form or present a verified HTTPS destination with its display host. Recheck responder
authority and validate input before sending. Decline, cancellation and expiry are distinct
from supplying an answer. Retain each answer's authorization evidence until the continuation fence, recheck every key
immediately before dispatch, and close stale prompts without forwarding revoked answers.

When the profile uses a multi-round-trip input request, continue only the original correlated
exchange with its continuation evidence. This differs from sending an uncorrelated replacement
`tools/call`. A task already created receives input through `tasks/update` only.

### Negotiation and handoff

Use [MCP Tasks 2026-07-28][tasks] (SEP-2663). Verify `io.modelcontextprotocol/tasks` in the
server's discovery capabilities and advertise it in the per-request client capabilities of
eligible `tools/call` requests. The server chooses an immediate result or `resultType: "task"`.
Reject a task result on an unnegotiated or unsupported method. Over Streamable HTTP, task
methods carry the JSON-RPC method in `Mcp-Method` and the exact `taskId` in `Mcp-Name`.

```mermaid
stateDiagram-v2
    [*] --> Dispatched
    Dispatched --> Settled: Immediate result
    Dispatched --> Recording: Task handle
    Dispatched --> UnknownEffect: Reply lost
    Recording --> Observing: Supervision accepted
    Recording --> UnknownEffect: Lost before recoverable handoff
    Observing --> AwaitingInput: Outstanding input requests
    AwaitingInput --> Observing: Partial reply or refresh
    Observing --> Reconciling: Cancel requested
    AwaitingInput --> Reconciling: Update or cancel sent
    Reconciling --> Observing: Acknowledged or uncertain delivery
    Observing --> Settled: Verified terminal task
    Observing --> SupervisionLost: Original evidence unavailable
```

Before polling or releasing a wait, associate the task with the original
[execution record](06-execution-ownership-and-effect-recovery.md). Preserve the task ID,
stable server and account binding, tool identity, supervision deadline, latest timing evidence
and outstanding input state. A durable Host acknowledges that association before offering
restart recovery. Store reconstructible references, never live connections or headers.

On worker loss before a recoverable handoff, preserve `UnknownEffect` and look for the original
admission. If the handle survives, reauthorize the same server and account and resume observation
of that ID. Do not resend `tools/call`. A supervision write failure while the owner is still
alive leaves it responsible for the known handle and any necessary cleanup. A staged terminal
observation is not a ready execution result. The current owner settles the original effect,
cleanup and ordering before publishing completion to the execution record.

A foreground timeout or accepted immediate steering can release an `exec-*` receipt only to a
retained owner with the full authorized scope. Without one, keep the invocation foreground and
respect its deadline. If observation must end, report the last evidence and unresolved work.
A receipt never substitutes for a durable task checkpoint.

### Observation and settlement

Project direct and recovered MCP tool completions once, before constructing canonical
model-visible content. Keep protocol content blocks in order; retain a block with no `audience`
or a valid audience containing `assistant`. Drop user-only, empty or malformed audiences.
Rebuild supported protocol block fields and preserve `structuredContent` as untrusted application
data, including its business keys. Keep `isError`; an all-hidden success remains a success with
empty content. Omit protocol `_meta`, non-content annotations and unknown extensions from model
requests, retained results, public streams and telemetry.

For assistant-visible images and audio, validate the MIME category and decode base64 into native
inline byte content. The untrusted data envelope preserves each block's index into the ordered
media list. [Object capture](12-memory-objects-and-media.md) can publish a reference to those
bytes for authorized downstream tool fields. The model receives media subject to its serving profile.

`McpLimits.max_result_bytes` bounds one compact JSON result before media extraction. It defaults
to 256 KiB and accepts 1 byte through 16 MiB. Apply it to immediate results and task completion,
including recovered observations. Frame and aggregate response limits apply independently.
Enforce size and disclosure limits against the original result. Task settlement verifies the
unaltered result fingerprint before projection. JSON-RPC faults reveal their safe code, not the
remote error payload.

Use `tasks/get` to observe the original task. A negotiated subscription can supply the same
complete evidence through `notifications/tasks`. Verify identity and reject conflicting or
stale transitions. Refresh `pollIntervalMs` and `ttlMs` from current evidence. Measure TTL from
`createdAt`, not from the last poll. A null TTL leaves the Host's supervision deadline in force.

| Observed status  | Action                                                               |
| ---------------- | -------------------------------------------------------------------- |
| `working`        | Continue bounded observation                                         |
| `input_required` | Reconcile the current `inputRequests` set and await authorized input |
| `completed`      | Apply the original tool result, including a possible `isError: true` |
| `failed`         | Preserve the task's JSON-RPC error                                   |
| `cancelled`      | Record confirmed task cancellation and retain known effects          |

`tasks/update` and `tasks/cancel` acknowledge requests, not final state. Either acknowledgement
can precede more `working`, `input_required` or terminal evidence, including completion after
cancellation. Use `tasks/cancel` for task cancellation. Continue supervision after an ACK or an
uncertain send until evidence settles or supervision is lost. A transient poll error remains
pending. Expiry without a terminal result, a verified missing task or loss of the original
supervision scope yields `SupervisionLost`, not proof that the work stopped.

Ordinary request progress can produce transient `owlagent.harness.tool_progress` during an
open Run. The task subscription carries task status instead of ordinary progress notifications.

### Input reconciliation

Track each input by server, account, task ID and input key. A repeated key identifies the same
request. Reject incompatible reuse. A new snapshot replaces the outstanding set: retire absent
keys and surface newly requested keys, including replacements with new identities.

Before `tasks/update`, validate current outstanding keys and record the intended responses.
Bind each outcome to its key. Send only supported, authorized responses; a permitted partial
update leaves other keys outstanding. Preserve sent, acknowledged and uncertain answers across
handoff. Repeated snapshots during eventual consistency cannot cause another prompt or an
automatic resend for those keys. Reconcile uncertainty before considering new input.

The Host publishes [pending interactions](15-ag-ui-stream-protocol-and-display.md) as a full
replacement for the authorized audience. Remove answered, superseded, expired and revoked
interactions. On terminal settlement or supervision loss clear that task's entries even if the
originating Run already closed. This sidecar can follow retained work independently of a Run
suspension or the lifetime of a display stream.

## Restricted CodeAct orchestration

`CodeActCapability` exposes `run_code`, `run_program` or both. The Host supplies a restricted
`CodeActRuntime`; the `codeact` feature links no interpreter. The Host owns the sandbox process
or worker boundary, enforces the memory and execution ceilings, and interrupts and joins
outstanding evaluation on close. The sandbox has no ambient filesystem, network, subprocess,
environment or credential access. It reaches Host services only through its admitted callback
catalog.
A layer's approval requirement applies to both runners even after a low-risk review. Missing or
denied approval stops the runner before execution.

### Source and session identity

- `run_code` admits one active feed per inline session in a logical Run. Successful feeds can
  retain temporary bindings until restart or Run exit. An unsuccessful feed clears them. A
  concurrent feed returns `busy` without evaluating source or resetting the active session,
  including when `restart` was requested or the first feed returned a receipt.
- `run_program(path, alias?, inputs?, allow_final_output?)` reads bounded, strictly UTF-8 source
  through one authorized [Environment Stat and Read scope](09-environments-and-operations.md).
  The alias selects only the source; nested calls each select their own target. Start evidence
  records the effective `source_alias`, native source address and exact source hash. Each
  invocation starts a fresh session, with no filename-extension constraint.
- Root, child and forked Threads have separate sessions, catalogs and state owners. A new Run
  can restore explicit values but starts with fresh interpreter state.

### Resource limits

| Boundary              | Default | Measurement                               |
| --------------------- | ------- | ----------------------------------------- |
| `max_source_bytes`    | 256 KiB | UTF-8 program or inline source            |
| `max_output_bytes`    | 10 MiB  | Outer result and captured output combined |
| `max_state_bytes`     | 10 MiB  | Serialized explicit JSON namespace        |
| `max_state_entries`   | 256     | Distinct stored keys                      |
| `max_tool_calls`      | 128     | Nested Host call attempts per invocation  |
| `max_concurrency`     | 16      | Simultaneous nested callbacks             |
| `timeout_seconds`     | 300     | Wall time including callbacks             |
| `max_memory_bytes`    | 100 MiB | Sandbox heap                              |
| `max_recursion_depth` | 1,000   | Sandbox call depth                        |

The runtime binding also declares three positive finite byte ceilings: one encoded argument
set, one returned callback value and cumulative callback traffic per invocation. Charge the
UTF-8 JSON bytes of each input and result, including errors, to that shared allowance. Bound
program inputs before evaluation and each callback input before admission. Check returned data
before it enters the sandbox. These checks apply even if the program prints nothing. Final
object expansion also obeys its target's independent dispatch budget.

Enforce the most restrictive applicable runtime, Host, tool and deployment limits. Unsupported
limits fail binding or execution before affected work. Concurrent callbacks share reservations;
a failed result-size check preserves the already dispatched effect and prevents redelivery as a
new call.

### Catalog and nested calls

`CodeActToolPolicy` is a typed decision of the tool owner. Descriptions, schemas, names and
server annotations cannot establish eligibility. Reject canonical, sanitized and reserved-name
collisions before exposing sandbox identifiers. Exclude runners, delegation, client and
provider-native tools, deferred-loading controls, compaction, handoff, structured interaction
and any target requiring cross-turn suspension. MCP tools default to excluded; the Host can opt
in to inline calls for tools without release enabled.

```mermaid
flowchart LR
    R[Runner] --> C[Captured prepared surface]
    C --> P[Resolve direct or proxy target]
    P --> A[Eligibility and shared budgets]
    A --> T[Ordinary tool policy and dispatch]
    T --> O[Bounded result and effect evidence]
    O --> R
```

Each invocation captures the step's immutable `PreparedSurface`. A `ToolSearch` proxy can expose
its discovery, description and invocation controls for already prepared grouped members.
This enumerates the captured directory, not a way to load new tools. Resolve `(group, tool,
arguments)` against that directory and check the real member's eligibility. Keep grouped
members behind the proxy and enforce conservative sequential ordering for proxy dispatch.
[Directory inspection](05-tools-permissions-and-deferred.md#discovery-and-forwarding) uses the
same redacted definition view as the model batch. Each description, list or discovery callback
reserves a parent Run tool call before querying. Callback pages fit both the configured result
limit and the invocation's remaining traffic allowance after argument and reservation charges.

Before each attempt reserve callback count, bytes and concurrency and check the parent tool-call
limit. If the decision depends on pending callbacks, settle those reservations first. Apply the
[ordinary tool pipeline](05-tools-permissions-and-deferred.md) with current authority, effective
value checks and a distinct nested effect correlation. Only inline Host handlers may resolve
approval or feedback. Unresolved deferral fails the callback inside the sandbox. A validation
checkpoint instead returns bounded reading guidance without dispatching the target. The model
can read the requested Skill and retry in a later turn.

### Settlement, retention and explicit values

Callback replies pass bounded JSON into the sandbox. Authorized Computer and browser screenshot
bytes stay in the Harness. Each supplement carries its image's geometry ID and travels once
with a successful outer result in callback admission order. Unsupported content fails the
callback without exposing its payload. No supplements publish after a failed runner or a
final-output submission.

In Live, inline tools share the prepared surface with direct Computer, clipboard, accessibility
and overlay calls. The runner stays foreground and retains the response's control scope through
approval, any program-file read and all callbacks. Revocation wakes the sandbox, closes callback
admission and drains started work with its original owner. A bounded ledger reports admitted
operations and their effect evidence in admission order, excluding those confirmed not
dispatched. A newer control epoch cannot revive an old script.

Only the outer runner can enter `ToolExecutionRuntime` and release an `exec-*` receipt. Nested
calls await actual results or original-scope process observations. A task requiring independent
retention is ineligible; advertise task support only if the outer owner can supervise it through
settlement. Retain every required scope and apply the
[compaction fence](07-checkpoints-context-and-compaction.md) while the runner depends on the
live catalog. Immediate steering can still release the outer wait under
[execution ownership](06-execution-ownership-and-effect-recovery.md).

On return, timeout, cancellation, sandbox failure or resource exhaustion, seal admission and
drain or cancel and join all callbacks. If the cleanup deadline expires, fence late writes,
identify the owner of each outstanding operation and report unresolved effects. The supervisor
keeps cleanup responsibility; the runner cannot report a clean completion with orphaned work.

With `allow_final_output` and an eligible structured output target the runner stays foreground.
The first admitted submission stops further source execution and closes callback admission.
Competing submissions fail. Drain earlier callbacks and pass the single candidate to the
[output contract](04-models-providers-and-output.md). Validation alone decides acceptance.

`store`, `load` and `forget` operate on detached, finite JSON values in the versioned
`owlagent.codeact` state namespace. A successful mutation survives subsequent script failure.
A retained runner can publish later writes only through its still-authorized state owner. The
next eligible checkpoint from that owner includes acknowledged writes through its cut; an
earlier cut stays immutable. Across Run boundaries the Host must preserve writer continuity or
fence the old writer before admitting a successor. A receipt alone cannot merge detached state.

## Connectors and Web providers

The built-in interfaces describe immutable providers without performing I/O. A definition has a
stable `type` matching `^[a-z][a-z0-9_]{0,63}$`, a `display_name` of at most 128 characters,
self-contained configuration and credential schemas, and supported operations. Conditional
authentication uses exact JSON scalar matches to select `required`, `optional` or `forbidden`.
Reject ambiguous rules, remote schema references and incompatible credential inputs at setup.

### Account and catalog binding

1. Bind setup to the authorized principal, provider type and version, connector instance,
   configuration and credential selection. Retain provider-resolved `expected_metadata` as
   exact string predicates for that setup attempt.
2. On return verify the current attempt and every predicate against inspected `safe_metadata`.
   Missing keys, a changed instance or credentials, or stale callbacks cannot activate an
   account. Reveal credentials only to their intended outbound transport.
3. Pin one catalog version for every discovery page and sparse detail lookup. A changed or
   unavailable version rejects the incomplete discovery. Recheck the selected account, version,
   tool and grant at dispatch.
4. For webhooks, verify the signature against the original payload and intended connection,
   then validate the versioned schema before normalization. The Host authorizes routing,
   deduplicates deliveries by scoped event identity and owns persistence and delivery. A verified
   message remains untrusted content.

### Web access

`search` and `scrape` are independently declared operations. Before every outbound request and
redirect, validate the destination against `RunConfiguration.allowed_hosts`, endpoint and TLS
policy. Reject embedded credentials and HTTPS downgrade. Bound redirects, response bytes and
deadlines. A required proxy failure cannot fall back to a direct connection.

A Host provider receives the frozen direct-network ceiling and enforces it at connection time
in addition to hostname and redirect checks. The same policy applies to separately acquired media;
acquiring a URL does not grant end-to-end authorization for a remote scraper to fetch it.

Under restrictive host policy withhold provider-native search. A remote scrape requires evidence
that the service enforces the same destination and redirect restrictions downstream; checking
only the service endpoint is insufficient. Use an authorized Host-checked route or refuse before
disclosure. Project snippets, URLs, titles and page text as untrusted data with source provenance.

## Conformance vectors

1. **Routing.** Project two same-named tools from different servers. Their canonical grants
   remain separate. A final alias collision fails preparation. A concrete default beats hints
   when no rule matches; contradictory inherited hints require approval when enabled.
2. **Recoverable task.** Persist a handle, lose the worker and resume on the same account. Check
   `Mcp-Name` and observe the original task without repeating `tools/call`.
3. **Cancellation race.** Acknowledge cancel, observe `working`, then `completed` with a tool
   error. Keep that result distinct from `failed`. A missing task reports supervision loss.
4. **Input.** Answer one of two keys, lose the reply and receive the same snapshot twice.
   Reconcile without duplicate prompts or sends. A replacement key supersedes its predecessor.
   Clear the final interaction after Run closure.
5. **Nested policy.** A grouped member remains ineligible through its proxy. An unresolved
   approval fails inline. A second feed cannot restart an active retained session.
6. **Runner cleanup.** Time out with eight callbacks active. Drain them or retain cleanup
   responsibility with fenced late writes. Preserve previously acknowledged explicit values.
7. **Output race.** Competing structured submissions produce one foreground candidate.
   Excess callback traffic fails even when the outer result would fit.
8. **Connector.** Reject a stale setup response and a catalog changing version mid-page. A
   duplicate authenticated webhook is delivered once under the Host's deduplication policy.
9. **Egress.** Reject a disallowed redirect before dialing it and a remote scrape whose service
   cannot enforce redirect policy.

[tasks]: https://tasks.extensions.modelcontextprotocol.io/specification/2026-07-28/tasks
