# Execution providers and EIP client

An execution provider connects to one existing Host-selected target. The Host provisions,
configures, and authorizes that target. An Environment execution owns an access scope, not an
infrastructure lifecycle. Envd supplies the general remote execution contract through EIP;
native adapters expose the smaller Files and Shell surface.

[Environments and operations](09-environments-and-operations.md) owns routing and effective
action permissions. This chapter owns the fixed-target provider boundary and the EIP client
compatibility contract. Upstream
[Envd specifications](https://github.com/converge-ai-labs/agent-foundation/tree/main/spec/a13n-envd)
and the
[EIP v1 IDL](https://github.com/converge-ai-labs/agent-foundation/tree/main/proto/a13n-envd/eip/v1)
own native protocol behavior and exact wire shapes.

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

The provider boundary is database-free. A Host may use a durable store for provisioned state,
binding authority, and Session recovery without passing transactions, principals, or database
handles into the provider. Execution is not I/O-free: it can use filesystem, network,
subprocess, and authorized vendor calls to access the selected target. A Host can prepare an
explicit resource through `EnvironmentSource` before passing its fixed-target connector; those
management effects remain outside connector logic.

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

| Backend                | Feature      | Native access and ceiling                                                       |
| ---------------------- | ------------ | ------------------------------------------------------------------------------- |
| `DirectLocal`          | `env-local`  | Host-selected local Files and Shell, under process account and declared limits  |
| `Envd`                 | `envd`       | EIP-based access; general OS sandbox, egress, ports, Computer, and metrics path |
| Optional native Docker | `env-docker` | Vendor-native Files and Shell on one existing container                         |
| Optional native E2B    | `env-e2b`    | Vendor-native Files and Shell on one existing sandbox                           |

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
The checked EIP v1 service IDL contains 152 RPCs and expresses method, scope, errors, replay
classification, and framing metadata. Protobuf defines the IDL and code-generation input;
neither gRPC nor ProtoJSON is the EIP wire format. The client uses the canonical EIP JSON
profile, including field presence, discriminators, method names, and typed error pairs. Native
file bytes are streamed as raw bytes, not embedded as protobuf or JSON file payloads.

The client maintains no parallel handwritten catalog that competes with upstream IDL. Validate
compatibility using the shared method inventory, wire fixtures, descriptor rules, and carrier
profiles rather than a product-specific negotiation of version strings. EIP v1 identifies the
source namespace; `initialize` does not negotiate an alternate protocol after rejection. Ignore
additive response fields as the EIP profile permits. Unknown methods cannot satisfy exact
required capabilities. Known unavailable methods and malformed fields fail explicitly.

Control uses one bounded request and result/error envelope, no batch or application
notifications. Each in-flight ID is correlated in its Device or Session scope and is distinct
from `OperationId`. A Session selector is routing data, not a credential. Validate response
routing before payload admission; malformed correlated Session payloads can fail that Session
without closing siblings. Framing corruption that prevents routing fails the carrier. A
cancelled local waiter does not make an outstanding request ID safe to reuse until its
correlation settles.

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
pooling. Stdio EOF follows the owning daemon deployment's shutdown semantics, not proof of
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

### EIPD transfer profile

WebSocket and stdio use EIPD binary profile 1. The 24-byte network-order header contains magic,
version, kind, terminal status, Session length, handle length, stream offset, and payload
length. It is followed by the Session selector, transfer handle, and payload in that order.
Validate checked lengths before buffer admission and route to the exact attachment, Session,
handle, and direction. Scope resets to the affected transfer when it can be identified safely;
malformed framing that defeats routing fails the carrier.

`ATTACH` and `ATTACHED` establish one attachment before data. Non-empty `CHUNK` frames advance
contiguous byte offsets. A sender stops after eight uncredited chunks; payload-free `CREDIT`
advances cumulatively to a sent chunk boundary. Gaps, regressions, invalid offsets, or
post-terminal data fail the transfer rather than broadening its window. Drain outstanding credit
before `END`. Backpressure is per transfer: control, cancellation, keepalive, and unrelated
Sessions retain bounded progress. HTTP translates that capacity behavior into raw-body
backpressure without extra credit requests.

A finite reader follows `END` with consumer drain, byte-count and digest verification, and
explicit `file.close_reader`. `END` alone is producer completion; there is no reader `END_ACK`.
Abandonment resets or deletes the attachment under the carrier rules; a cleanup
acknowledgement is not acceptance of content.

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
identity. `session.open` checks the verified Device/generation, exact required methods,
authorized configuration, and resolved cwd. Before readiness, only EIP's permitted readiness and
Session control calls are valid. Publish ordinary operations only after the readiness result and
Session descriptor match the admission. A lost open response can leave an unclaimed Session; do
not automatically open another to disguise it.

A Session owns native commands, output resources, operation receipts, and transfer capacity. It
has one current attachment owner epoch independent of Host publication fences and Device
generation. Requests carry the matching `eip_owner_epoch`. On takeover, a strictly newer epoch
fences old admissions and old attachment cleanup while allowing already admitted operations to
settle. Stable Session configuration and target identity survive compatible attach; live
transfer handles and pending response delivery do not.

### Reattach, retire, and close

Persist the takeover epoch before sending `session.attach`, and verify the returned descriptor
and readiness before publishing operations. A lost attach response retains the reserved epoch;
query or advance it under the same Host authorization rather than assuming the previous owner
stayed active. Verify that immutable descriptor facts are unchanged and allowed methods and
limits have not widened. A failed validation releases the newly acquired attachment without
retargeting work.

Active borrowers keep the Session under current ownership, including quiet periods. Keepalive,
carrier liveness, command output, and Session idle or maximum lifetime are separate facts. Final
borrower release can detach and stop keepalive for a recoverable Session; isolated execution
ownership can explicitly close its own Session. Close/expiry fences future attach, reclaims
Session-owned resources, and leaves siblings alone. Carrier loss aborts incomplete framed
transfers; a surviving Session may still be reattached before expiry. An owned stdio daemon can
end on EOF and need not survive Host loss.

Exact retained recovery opens no successor. Ordinary authorized acquisition can open a successor
only after verified loss of the stored Session or an explicit Host retirement/reset. Verify the
responder's Device and generation in absence evidence; a stale route or replacement generation
cannot attest that the original owner is gone. A previous HTTP handshake alone does not identify
the later responder behind a mutable route. Successor acquisition never relaunches old commands.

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

Observation and cancellation use their own fresh request correlation and bounded capacity. Stuck
data transfers cannot make eligible control and reconciliation requests depend on the same
consumed window. A Host records retained result and cleanup evidence independently of EIP
resource release.

## Device browser tunnel

The Device-level browser slot is separate from Environment Sessions, `computer.*`, and any
Agent's browser scope. The low-level EIP client exposes the four Device methods and adapts the
accepted `a13n.cdp.v1` tunnel to ordered CDP messages. The Host authorizes the Device/attachment
and upgrade, chooses whether it may prepare or stop a browser, and owns transport admission. The
CDP consumer lives in the [browser subsystem](11-multi-browser-and-live-desktop.md); Harness
bridges the path only when both `browser` and `envd` are enabled.

| Method             | Slot contract                                                                             |
| ------------------ | ----------------------------------------------------------------------------------------- |
| `browser.describe` | Read the exact current slot and phase without probing or launching                        |
| `browser.prepare`  | Validate Device/generation/current slot and start preparation or observe the same mode    |
| `browser.open_cdp` | Accept one Host-issued token for the prepared slot and initiate outbound upgrade          |
| `browser.stop`     | Disconnect or stop the selected slot; only owned managed browser processes can be stopped |

Preparation belongs to the authorized reverse EIP attachment. It can require local human
approval (the upstream `awaiting_approval` window is at most 120 seconds) or an Envd-managed
browser launch. An unclaimed prepared slot expires after 30 seconds.
Opening is acceptance of the upgrade attempt, not connection success. Host token admission binds
the single-use secret to the exact Device, generation, carrier attachment, and slot. Reconcile a
lost lifecycle response by describing the slot, never by blindly issuing a new open or stop. An
attached human-owned browser is not an Envd-managed process.

On a compatible reverse-WebSocket deployment, Envd dials the same configured URL with the
separate `a13n.cdp.v1` subprotocol. Binary messages carry one flag byte and 1–262,143 payload
bytes; bit 0 marks END. Each nonfinal chunk has exactly 262,143 payload bytes. A direction
carries one contiguous logical message at a time. At END, reassemble and validate one UTF-8 CDP
message of at most 32 MiB. Invalid flags, size, UTF-8, or timeout close the tunnel under its
profile; do not replay undelivered chunks.

Tunnel loss alone leaves the EIP carrier and Sessions usable. Loss or revocation of the owning
EIP attachment tears down its browser tunnel and detaches affected EIP Sessions under their
ordinary survival policy; closing a tunnel cannot close a sibling Session. A new tunnel requires
fresh preparation and admission; it does not restore browser observations invalidated by the
browser scope's lifecycle.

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
    without `envd` does not expose the Device tunnel bridge.
