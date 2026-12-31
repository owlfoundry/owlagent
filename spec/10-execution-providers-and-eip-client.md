# Execution providers and EIP client

An execution provider connects to one existing Host-selected target. The Host provisions,
configures, and authorizes that target. An Environment execution owns an access scope, not an
infrastructure lifecycle. Envd supplies the general remote execution contract through EIP;
native adapters expose the smaller Files and Shell surface.

[Environments and operations](09-environments-and-operations.md) owns routing and effective
action permissions. This chapter owns the fixed-target provider boundary and the EIP client
compatibility contract. The upstream [Envd specifications][envd] and [EIP v1 IDL][idl] own
native protocol behavior and wire shapes. A client release records the reviewed upstream
revision for the IDL, generated descriptors, carrier profiles and conformance fixtures together.

## Fixed-target execution

| Concern                               | Owner                                   |
| ------------------------------------- | --------------------------------------- |
| Provisioning, renewal, stop, destroy  | Host or explicit infrastructure manager |
| Current target and connection policy  | Host                                    |
| Provider metadata, state codec, I/O   | Execution provider                      |
| Exact target connection               | `EnvironmentConnector`                  |
| Ready operation scope and its cleanup | `EnvironmentExecution`                  |
| EIP wire, Session and transfer client | `owlagent-envd-client`                  |
| Aggregate mount and operation policy  | `owlagent-harness`                      |

An `EnvironmentConnector` binds validated connection inputs, optional portable state, and
authorized credentials to one target. It does not own an already entered execution or expose any
management operation. `open` returns a fresh `EnvironmentExecution` with a verified target
descriptor, effective operation availability, and scoped I/O. Open failure and cancellation
release partially acquired access resources. An execution has one owner, with explicit
borrowing; separate caller scopes do not inherit ownership accidentally.

`open`, readiness, credential refresh, and reconnect cannot create, resume, replace, or destroy
the backing target. A connection can negotiate a new protocol Session on the same target under
authorized acquisition, which is distinct from allocating another native target. Close releases
execution-owned clients, observations, protocol Sessions or attachment leases according to
ownership. It does not destroy a container, terminate an unrelated daemon, or renew management
resources.

The Host persists provisioned state, binding authority and Session recovery evidence. Its
`EnvironmentSource` can prepare the selected resource before supplying a fixed-target connector.
The connector receives scoped access inputs and owns only execution I/O.

### Configuration, identity, and state

A provider's inert descriptor and codec advertise applicable input shape, credential
requirements, and possible operations without acquiring clients. Current connection material can
change under the same authorized target binding; an endpoint alias, generic allocation recipe,
and vendor account name are not sufficient native target identities. Opening and reconnecting
verify the backend namespace, exact target, generation or equivalent incarnation evidence, and
required operations.

A versioned `EnvironmentState` is a detached provider-owned reference sufficient for validating
the target, including an existing but stopped target where applicable. It is not a credential,
runtime Session, process handle, management instruction, or readiness guarantee. A stateless
provider fixes the target with validated configuration. The Host resolves the current
authoritative state before mounting; restored portable values cannot silently select another
target. Provider state codec versions are independent of Host writer epochs and EIP Session
owner epochs.

### Execution backend boundary

| Backend                  | Feature                       | Native access and ceiling                       |
| ------------------------ | ----------------------------- | ----------------------------------------------- |
| `LocalEnvironmentSource` | Built into `owlagent-harness` | Local Files and Shell under the process account |
| `EnvdEnvironmentSource`  | `owlagent-harness/envd`       | EIP execution, isolation, ports and Computer    |
| Optional native Docker   | `owlagent-harness/docker`     | Files and Shell on an existing container        |
| Optional native E2B      | `owlagent-harness/e2b`        | Files and Shell on an existing sandbox          |

Actual actions and limits come from the activated backend and Host policy. Direct Local does not
become an OS sandbox because model-visible paths are scoped. Native Docker or E2B does not
inherit Envd isolation, egress, monitoring, or Computer semantics just by sharing a
provider-neutral operation. Envd's execution boundary depends on Device deployment, advertised
methods, and effective Session policy. Requiring isolation checks its observed descriptor rather
than assuming deployment from a provider name.

Docker, E2B, or another vendor can host Envd. The infrastructure integration owns target
allocation, inspection, lifecycle, bootstrap, and account-specific connection setup, which are
not portable generic SDK operations. A trusted Host can launch or borrow an existing daemon
under explicit ownership; the low-level EIP client never discovers, installs, starts, or manages
the daemon. A missing Envd prerequisite fails explicitly; it does not fall back to vendor-native
calls or a different target.

## EIP v1 wire contract

`owlagent-envd-client` implements JSON-RPC 2.0 control and each carrier's binary data mapping.
The reviewed IDL is the code-generation input. Validate the complete method inventory against
its artifacts: wire names, Device or Session scope, typed errors, replay and admission classes,
transfer direction and framing. Test canonical field presence, discriminators and error pairs
with upstream fixtures. EIP uses its own JSON profile, neither gRPC nor ProtoJSON. Binary
transfers carry raw bytes.

EIP v1 names the source schema. `initialize` verifies compatibility without negotiating an
alternate version. Reject duplicate advertised method names before ignoring unknown names.
Accept compatible additive response fields. Reject unknown typed discriminators and distinguish
unknown methods from known but unsupported ones.

Expose the intersection of client, carrier or proxy, Device, applicable Session and Host
capabilities. Check every required method against that intersection. Apply the smallest
applicable request, response and frame limits, including selectors and framing. Advertise the
effective response budget on each control request. Reject oversized sends before dispatch and
an inadequate binary frame capacity at initialization, preserving native descriptor evidence.

Control uses one bounded request and result/error envelope, without batching or application
notifications. Device calls, including `initialize`, `session.open` and the browser methods,
omit Session selectors and epochs. Session requests carry `eip_session` and `eip_owner_epoch`;
responses echo `eip_session`. Only `session.attach` proposes a newer epoch. The selector is
routing data, not a credential.

Correlate outstanding request IDs within Device or Session scope on the original carrier,
independently of `OperationId`. Check the route before decoding the payload. Never deliver a
wrongly routed response by ID alone. Isolate a malformed correlated response to its scope;
unrouteable framing corruption fails the carrier. Cancellation releases the local waiter but
preserves correlation until settlement or carrier failure. A late response can update original
evidence only; it cannot satisfy a new call.

### Replay classes and evidence

| Replay class        | Original operation behavior                                                                  |
| ------------------- | -------------------------------------------------------------------------------------------- |
| `terminal_evidence` | Retain bounded native terminal result/error and receipt under exact same-Session correlation |
| `active_only`       | Track active request ownership/cancellation without retaining each terminal observation page |
| Ledger-external     | Device or lifecycle control uses its own fence and reconciliation contract                   |

An operation's correlation includes Device, generation, Session, and `operation_id`. Reuse
against another method or canonical operand digest conflicts; relative timeout and response
delivery budget do not change the underlying operation. A same-Session duplicate while active
reports in progress. Exact retained replay returns saved evidence without re-dispatch and cannot
restore a resource that has since expired or been released. This facility is not permission to
automatically replay a possibly dispatched mutation after loss.

Preserve dispatch evidence (including error `dispatch_stage`), the operation `receipt`, and the
receipt's optional `outcome` as separate facts. An accepted or dispatched receipt and an actual
terminal outcome have different meanings. Map authoritative
pre-dispatch rejection to `NotDispatched`. A timeout, cancel acknowledgement, partial output,
missing record, or transport failure can leave `UnknownEffect`; local error formatting must not
strengthen it to a proof of non-dispatch. Native receipts do not establish Host history or
billing settlement.
[Execution ownership and effect recovery](06-execution-ownership-and-effect-recovery.md) owns
that correlation.

## Carriers and framing

| Carrier           | Control                                                   | Data and ownership                                                       |
| ----------------- | --------------------------------------------------------- | ------------------------------------------------------------------------ |
| Host-dialed HTTP  | `POST /eip/control`, one authenticated JSON-RPC envelope  | `/eip/transfer` with protected selectors and raw bodies; no TCP affinity |
| Reverse WebSocket | Envd dials the Host using `eip.v1`; control text messages | Binary EIPD frames on the same admitted Device attachment                |
| Trusted stdio     | `Content-Length` framed UTF-8 control bodies              | Content-typed EIPD bodies over trusted pipes; stderr remains diagnostic  |

Preserve equivalent Session and operation semantics across carriers. Scope and validate
connection authorization first; credentials and Session/transfer selectors never leak through
URLs, logs, or model context. No carrier falls back to another transport to replay outstanding
operations. Reverse WebSocket role reversal changes who initiates the socket; Envd remains the
protocol responder. HTTP transport authentication and Session ownership are independent of TCP
pooling. External HTTP Envd clients default to public-only direct addresses and require an explicit
instance opt-in to reach a private network. Preconnected carriers, reverse WebSockets, managed EIP
tunnels and Unix sockets retain their own transport ownership. Stdio EOF follows the owning daemon deployment's shutdown semantics, not proof of
effect absence.

```mermaid
flowchart LR
    C[Trusted Host EIP client] --> D[Authenticated Device carrier]
    D --> S1[Session A]
    D --> S2[Session B]
    S1 --> R1[Operations and transfers for A]
    S2 --> R2[Operations and transfers for B]
    D -. separate browser tunnel .-> B[Device CDP slot]
```

### Reverse WebSocket write scheduling

Reply to an inbound Ping with its payload in a Pong. The newest pending Pong takes priority
over every queued EIP frame and is flushed before selecting another control or binary frame.
An in-progress frame remains atomic.

The Host sends an eight-byte sequence Ping after each batch of at least 64 KiB of outbound binary
frames, or earlier when the next frame cannot fit. With no outstanding Ping, it sends an idle
keepalive after 20 seconds without a Ping. The writer budgets outstanding binary bytes in
64 KiB units; a frame larger than the current window can go only by itself. Pong, cancellation,
keepalive, and other control frames remain eligible when binary sends pause. A matching Pong
acknowledges its Ping and all older ones on the same carrier. Any matching Pong can seed or lower
the minimum RTT. Only a Ping sent without older Pings outstanding can raise the baseline after
10 seconds. When the window is full and the latest matching Pong's RTT exceeds the baseline by
less than 20 ms, grow by one batch. When the difference exceeds 35 ms, halve the window. The
window starts at two batches and stays between one and sixteen. Close the carrier if the oldest
outstanding Ping remains unacknowledged for 60 seconds after its flush completes. This carrier-level window applies only
to WebSocket; EIPD transfer credit still applies independently.

### EIPD transfer profile

WebSocket and stdio follow [EIPD binary profile 1][carriers]. Validate header and aggregate
lengths before allocation and route to the exact attachment, Session, handle and direction.
Reset an identifiable broken transfer; fail the carrier when safe routing is impossible.

`ATTACH` and `ATTACHED` establish one attachment before data. Non-empty `CHUNK` frames advance
contiguous byte offsets. A sender stops after eight uncredited chunks; payload-free `CREDIT`
advances cumulatively to a sent chunk boundary. Gaps, regressions, invalid offsets, or
post-terminal data fail the transfer rather than broadening its window. Drain outstanding credit
before `END`. Backpressure is per transfer: control, cancellation, keepalive, and unrelated
Sessions retain bounded progress. HTTP translates that capacity behavior into raw-body
backpressure without extra credit requests.

Finite readers drain through `END` or HTTP body completion and verify byte count and SHA-256
before accepting content. Readers have no `END_ACK`. Use the close method matching the resource:

| Resource              | Close method                   | Completion evidence                         |
| --------------------- | ------------------------------ | ------------------------------------------- |
| File                  | `file.close_reader`            | Finite transfer verified                    |
| Computer observation  | `computer.close_observation`   | Image verified; geometry expires separately |
| Live screen           | `computer.close_screen_stream` | Capture stopped and reader released         |

A managed reader binds to its issuing Session epoch and open method. `computer.zoom` and
`computer.observe` use separate negotiated opens and share `computer.close_observation` for
verified completion. The carrier reclaims a failed attachment using the issuing resource's
scoped RESET or DELETE; it does not accept a partial image through the finite close method.

The [screen stream][computer] carries `ESF1` records. A record can cross EIPD chunks or HTTP
body boundaries; one chunk can contain parts of several frames. Bound each header and JPEG,
check frame sequence and geometry, and reject partial trailing records. Credit tracks bytes.
There is no finite-file digest. Detach ends capture; a reattached Session opens a new reader.

On abandonment use the scoped RESET or HTTP transfer DELETE even after buffered delivery.
Cancellation during a framed attach waits for the single RESET on that selector. Reclaim an
issued reader with no local attachment through the unclaimed transfer path. Distinguish cleanup
failure from accepted content and keep uncertain capacity charged until its owner confirms release.

A writer receives `END_ACK` after sealing its uploaded candidate. It publishes the destination
only through explicit `file.commit_writer`. RESET, typed abort, or Session cleanup can reclaim
the pre-handoff candidate; accepted commit takes ownership of the frozen destination and can
settle even if the transfer waiter or Session closes. Lost commit response follows the original
operation evidence route. A fresh carrier cannot resume an incomplete attachment or commit on
the old handle by invention.

## Device and Session lifecycle

```mermaid
sequenceDiagram
    participant H as Host
    participant C as EIP client
    participant D as Envd Device
    H->>C: Supply authenticated fixed target
    C->>D: initialize with expected Device
    D-->>C: Device identity and generation
    alt Open a newly authorized Session
        C->>D: session.open with expected identity and requirements
        D-->>C: Session descriptor
    else Recover an existing Session
        H->>H: Reserve and persist a newer owner epoch
        C->>D: session.attach with exact Session and new epoch
        D-->>C: Verified original Session descriptor
    end
    C->>D: environment.readiness
    D-->>C: Ready with Device, generation, and Session evidence
    C-->>H: Publish usable execution scope
```

`initialize` verifies expected Device identity and learns the generation and capabilities
without opening a Session. Only an explicit trusted registration workflow omits expected
identity. Hosts can call `Device::describe`, `metrics`, and `list_directory` before Session
acquisition, over any authenticated carrier. `describe` verifies the returned descriptor's
identity and generation. `metrics` sends and verifies both fields. `list_directory` sends both
fields for the Device to check before listing; the EIP v1 page contains no identity fields.

`session.open` checks the verified Device/generation, exact required methods,
authorized configuration and resolved working directory. The host-facing path is native to the
selected mount. Envd converts Windows drive and UNC paths to and from `/C:/…` and
`/UNC/server/share/…` only at the EIP boundary. A configured Session directory is checked
exactly. An external Envd mount can omit it and use the verified Session default at first
admitted use. The Session path style governs conversion between Harness native lexical paths
and EIP paths, including `/C:/...` and `/UNC/server/share/...` on Windows. A Session that
advertises process, output or Shell capabilities cannot satisfy `commands: false`. Until
initial readiness, admit only
`environment.readiness`, `session.keepalive`, `session.attach`, `session.detach` and
`session.close` within the Session. Publish ordinary operations only after `ready` is true and
the returned Device, generation and Session match the authorized descriptor. A lost open
response can leave an unclaimed Session. Reconcile it before another acquisition.

A Session owns native commands, output resources, operation receipts, and transfer capacity. It
has one current attachment owner epoch independent of Host publication fences and Device
generation. Requests carry the matching `eip_owner_epoch`. On takeover, a strictly newer epoch
fences old admissions and old attachment cleanup while allowing already admitted operations to
settle. Stable Session configuration and target identity survive compatible attach; live
transfer handles and pending response delivery do not.

For bounded file reads, the Envd adapter clamps each requested range to the native transfer
ceiling and verifies actual stream settlement. A range that fills the effective limit may
require an explicit lookahead probe; an exact-fit file is valid. Whole-file consumers require
complete, bounded bytes before publishing a result or beginning a destination mutation. Reader
close, abandonment and sealed writer reauthorization keep their independent effect boundaries.

### Update controlled egress

`ReadySession::update_egress` issues the negotiated `egress.update` method under the active
Session's owner epoch. The caller supplies a nonzero expected revision and may replace the
destination policy or add, replace, and remove secrets in one atomic update. Omitting the
policy preserves it; Envd checks the revision and applies the update. Success returns the
new revision, destination policy, and secret metadata with sentinels in place of values.
Egress updates are ledger-external. A lost response leaves the outcome unknown; the client
does not replay the mutation automatically.

### Reattach, retire, and close

Persist the takeover epoch before sending `session.attach`, and verify the returned descriptor
and readiness before publishing operations. On a lost attach response, retain the reservation
and fence both unverified owners. Reconcile from authoritative Host evidence or reserve and
persist a strictly newer epoch for another authorized attach to the same Session. Verify that
immutable descriptor facts are unchanged and methods and limits have not widened. On failed
validation release only the newly acquired attachment under its own fence.

Active borrowers keep the Session under current ownership, including quiet periods. Keepalive,
carrier liveness, command output, and Session idle or maximum lifetime are separate facts. Final
borrower release can detach and stop keepalive for a recoverable Session; isolated execution
ownership can explicitly close its own Session. Close/expiry fences future attach, reclaims
Session-owned resources, and leaves siblings alone. Carrier loss aborts incomplete framed
transfers; a surviving Session may still be reattached before expiry. An owned stdio daemon can
end on EOF and need not survive Host loss.

Exact retained recovery opens no successor. Ordinary authorized acquisition can open a successor
only after verified loss of the stored Session or an explicit Host retirement/reset. Verify the
responder's Device and generation on `session_expired` or `session_not_found` from attach or
close. Missing identity evidence on a mutable route leaves absence unverified, even after an
earlier HTTP handshake. A replacement generation cannot attest to the old Session. Successor
acquisition never relaunches old commands.

### Reconciling the original operation

1. Restore the exact authorized Device, generation, and Session or report why exact recovery is
   unavailable.
2. Query `receipt.get` with the original target identity and operation correlation to recover
   available native evidence.
3. For an uncertain `process.start`, use `process.resolve_start` on that exact Session with the
   original start operation ID. Use the original process handle if resolved; the method never
   starts a process.
4. Preserve pending status while the original operation remains active and observe any verified
   terminal result. A missing/collected receipt or handle leaves the effect unresolved when no
   stronger evidence exists.

Keepalive has dedicated capacity. Controls such as `operation.cancel`, release and close have a
bounded reserve distinct from reconciliation. Reconciliation can use ordinary capacity or its
own reserve. Neither stalled binary transfers nor polling may exhaust control progress.
Cancellation and observation use fresh correlation. Preserve the native cancellation response
separately from actual termination and resource cleanup.

## Device browser tunnel

The Device-level browser slot is separate from Environment Sessions, `computer.*`, and any
Agent's browser scope. The low-level EIP client exposes the four Device methods and adapts the
accepted `a13n.cdp.v1` tunnel to ordered CDP messages. The Host authorizes the Device/attachment
and upgrade, chooses whether it may prepare or stop a browser, and owns transport admission. The
CDP consumer lives in the [browser subsystem](11-multi-browser-and-live-desktop.md); Harness
bridges this path only with both `owlagent-harness/browser` and `owlagent-harness/envd`.

| Method                       | Slot contract                                                                             |
| ---------------------------- | ----------------------------------------------------------------------------------------- |
| `browser.describe`           | Read the exact current slot and phase without probing or launching                        |
| `browser.prepare`            | Validate Device/generation/current slot and start preparation or observe the same mode    |
| `browser.open_cdp`           | Accept one Host-issued token for an ordinary, one-shot prepared slot                      |
| `browser.open_resumable_cdp` | Claim a prepared or retained browser with a fresh token and the continuity key            |
| `browser.stop`               | Disconnect or stop the selected slot; only owned managed browser processes can be stopped |

The [Device browser profile][browser] owns preparation modes, approval and expiry windows,
upgrade authentication, message framing, deadlines and liveness. Envd alone attaches locally,
launches managed processes and implements `disconnect` versus `stop`.

1. Verify the expected Device and generation. Read the current slot, including when idle.
   `prepare`, `open_cdp`, `open_resumable_cdp` and `stop` require `expected_slot`. New preparation rotates it and
   binds the claim to the exact reverse EIP attachment. A same-mode request on the current
   active slot observes progress; a retained disconnect is still active. A stale slot,
   conflicting mode or second open conflicts.
2. Observe `prepared` before the first claim. For a resumable reclaim, observe `disconnected`
   with a `retained_slot` and send the current `slot` as `expected_slot`. The `retained_slot`
   tracks the original local approval and is never a mutation precondition. Resumable claims
   carry the Host's original continuity key, 1–256 printable non-space ASCII bytes. Keep it
   out of diagnostic and portable state. Register a fresh single-use token for the Device,
   credential, generation, attachment and slot before sending either open method. The separate
   `a13n.cdp.v1` upgrade authenticates and consumes that admission.
3. Publish after matching the authenticated socket and the native `opening` acknowledgement,
   in either order. For a lost acknowledgement, `browser.describe` may show `opening` or
   `connected` for the same current claim. A stale observation cannot retire a successor claim.
   An observation of the same retained disconnect leaves a pending reconnect claim active.
4. On rejection, timeout, slot change or attachment loss, revoke pending admission and close
   unmatched or late sockets. Reconcile a lost lifecycle reply with `browser.describe` before
   any new action. The client delivers complete ordered CDP messages from an accepted tunnel;
   a failed message closes the tunnel without replay. Each write is bounded to 10 seconds,
   each logical message to 30 seconds, and the Envd heartbeat expects a Pong within 60 seconds.

Tunnel loss alone leaves the EIP carrier and Sessions usable. Loss or revocation of the owning
EIP attachment tears down its browser tunnel and detaches affected EIP Sessions under their
ordinary survival policy; closing a tunnel cannot close a sibling Session. An ordinary tunnel
requires fresh preparation after loss. A retained resumable browser preserves the approved
local socket and starts a new CDP epoch under the same continuity binding. Each epoch requires
fresh admission; observations invalidated by the browser scope's lifecycle remain invalid.

## Conformance vectors

1. **Stopped target.** Open an existing but stopped E2B or Docker target. Return an explicit
   readiness failure; do not call a lifecycle method to start or replace it.
2. **Capability mismatch.** Select Envd with required controlled execution and an incompatible
   descriptor. Reject before exposing operations; native execution is not a fallback.
3. **Canonical wire.** Encode one shared request/response fixture and verify the upstream
   JSON-RPC envelope and EIP JSON field rules on every carrier. Check the EIPD header and exact
   selector order against the IDL fixture.
4. **Bounded transfer.** Withhold CREDIT after eight chunks. That transfer stops; another
   Session and Session-control requests can still make progress. Invalid advancing credit resets
   only its resolvable transfer.
5. **Sealed but uncommitted.** Receive `END_ACK`, then detach before commit. The destination
   remains unchanged. If commit already took ownership, reconcile its original evidence
   independently of transfer cleanup.
6. **Fenced takeover.** Persist epoch N+1 before attach, lose the response, and reject a delayed
   request or cleanup under epoch N. Recovery observes the original Session without replaying
   commands.
7. **Lost Shell start.** `process.resolve_start` finds the original successful handle or reports
   in-progress/lost evidence. No second native start is invoked, even when the original evidence
   was reclaimed.
8. **False absence.** A different Device generation, or unverified HTTP responder, reports the
   old Session missing. Exact recovery never replaces the Session or treats this as proof of the
   original outcome.
9. **Browser slot.** Reject a token used twice or on a different slot. Closing a CDP tunnel
   leaves sibling Session operations usable. Carrier loss clears tunnel admission without
   replaying chunks.
10. **Feature separation.** The EIP client works without a browser dependency; a browser scope
    without `owlagent-harness/envd` does not expose the Device tunnel bridge.
11. **Reader boundaries.** Split a live frame across chunks and combine two in one body read.
    Close each reader by resource kind. Reattach starts a fresh stream, not an old frame tail.
12. **Late upgrade.** Deliver a socket before the opening reply, then revoke the attachment.
    The late reply cannot publish the socket or transfer admission to a successor slot.
13. **Stalled WebSocket window.** Withhold Pong while EIPD credit is available. The window
    stalls binary sends while Pong, cancellation, and keepalive pass. A delayed cumulative
    acknowledgement can shrink the window; a missing acknowledgement closes the carrier.
14. **Controlled egress update.** Send a typed update with the current revision and active
    owner epoch. Decode the resulting egress revision and metadata, and reject invalid request
    fields before dispatch.

[envd]: https://github.com/converge-ai-labs/agent-foundation/tree/main/spec/a13n-envd
[idl]: https://github.com/converge-ai-labs/agent-foundation/tree/main/proto/a13n-envd/eip/v1
[carriers]: https://github.com/converge-ai-labs/agent-foundation/blob/main/spec/a13n-envd/03-transports-and-sessions.md
[computer]: https://github.com/converge-ai-labs/agent-foundation/blob/main/spec/a13n-envd/10-computer-use.md
[browser]: https://github.com/converge-ai-labs/agent-foundation/blob/main/spec/a13n-envd/12-browser.md
