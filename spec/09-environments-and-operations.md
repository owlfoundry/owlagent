# Environments and operations

An Environment catalog routes Run operations to exact Host-selected targets. A mount presents a
logical route and permission ceiling over one execution source. Target selection, lazy
preparation, operation authorization and native dispatch are separate transitions.

[Execution providers and EIP client](10-execution-providers-and-eip-client.md) owns fixed-target
access and native transport.
[Execution ownership and effect recovery](06-execution-ownership-and-effect-recovery.md) owns
execution transfer and effect intent. This chapter owns aggregate routing, scope and permission
fencing, and the provider-neutral operation surfaces.

## Catalog and identity

| Value                          | Contract                                                                        |
| ------------------------------ | ------------------------------------------------------------------------------- |
| Alias                          | Public unique name within the Run's catalog                                     |
| `default_mount`                | Optional selected alias for operations without an independent selector          |
| Logical aggregate root         | Canonical route prefix for absolute paths used at the Harness boundary          |
| Provider path style and cwd    | Native addressing and optional configured working directory for this mount      |
| `MountId`                      | Run-local identity of one mounted incarnation                                   |
| Target identity and generation | Provider-confirmed identity and incarnation of the authorized backing execution |
| Permission ceiling             | Maximum allowed operation families and actions on this mount                    |
| `EnvironmentSource`            | Trusted, initially inert recipe for obtaining fixed-target access               |

An empty initial catalog supports model-only work. At initial validation only, a sole mount
becomes the default if none was supplied. An explicit default must name a registered mount.
With multiple mounts an omitted default leaves unqualified operations unavailable. Exact
selectors still work. Dynamic changes follow the explicit rules below.

Catalog validation checks the complete set of aliases, roots, cwd and path styles, configured
descriptors, and ceilings before publishing routes. An advertised descriptor says which actions
can be prepared and how to address them. Published descriptors distinguish configured from live
availability and omit secrets and private native handles. An inert mount can omit its working
directory when the source resolves it during preparation. An outline omits an unknown default
and shows the verified logical working directory once the mount is live. The root and working
directory are routing inputs, not evidence of a filesystem or OS sandbox boundary.

`MountId` changes when the same alias is replaced, even if a Host label and root are unchanged.
It is not durable across Runs. The Host binds resource authority to a stable target identity,
configuration revision, applicable generation, and fresh access policy; these facts cannot be
recovered from a mounted string alias alone. A portable `EnvironmentState` is owned by the
provider codec and never substitutes for a Host-authorized route.

## Routing and pinned scopes

1. A known process/observation reference routes to its captured incarnation. It cannot be
   redirected by selecting another alias.
2. Match each absolute logical path or absolute `cwd` against all route boundaries. Select the
   longest complete component prefix before checking visibility, readiness or permissions.
3. An explicit alias, reference and absolute selector for one role must agree on the same
   incarnation. If none selects a mount, use the effective default or return a selection error.
4. Resolve relative operands from the selected mount's working directory, or from an explicit
   command `cwd` where accepted. A relative `cwd` uses the same mount default. When the default
   is still unknown, Review and Ask capture the selected mount, validated relative operands and
   action authorization without preparing it. The Host path check receives no absolute path for
   a deferred operand and checks its exact paths once resolved.
5. On admitted use, resolve remaining operands against the verified live working directory of
   the captured mount. Recheck ownership by the longest-prefix route and exact path authority
   before recording effect operands or pinning the execution. A changed winner fails the call;
   it never redirects the reviewed request.

Preserve the root kind during normalization. POSIX components are case-sensitive. Windows
routes compare drive letters, UNC server/share and components case-insensitively and accept
both native separators. Preserve native spelling for I/O. Collapse repeated separators after
recognizing the anchor, trailing separators and `.`. Reject empty operands, NUL, `..`,
drive-relative paths, incomplete UNC anchors and ambiguous styles. Reject equivalent roots at
registration. The selected provider's path style governs native addressing.

A deeper route shadows its parent even when the child is unavailable, denied or hidden from a
borrowed view. Preserve these exclusions in narrowed views without disclosing hidden mounts.
A failed match or inaccessible winner stops selection. A lookup miss on a selected mount stays
a lookup miss there. Shell runs on that mount alone.

Map the logical suffix onto the captured provider root. Reproject returned paths through the
inverse mapping. Listing, search and traversal exclude shadowed descendants. Expose only
operands that round-trip to the same route and provider path; report an unrepresentable name
instead of emitting a path that would select a different target.

Borrowed views expose a subset of exact incarnations with their own allowed/default routing.
They share readiness and operation scopes where explicitly permitted; they omit unselected
mounts from dispatch, handle resolution, and context. Replacing an alias never expands an
existing borrowed view to its successor. Retirement fences new admissions through every view.
An admitted operation holds its original lease through completion or an owned cleanup handoff.

### Compound operations

A copy admits source and destination together. Compare each reviewed route with the current
snapshot and pin both exact incarnations, paths and independent permissions in one admission
before source I/O. A stale or denied role rejects the entire operation at this boundary.

After admission, a copy, conversion, streaming write or download may drain on a retired
incarnation under its original lease. Recheck current authority for each new effect. Revocation
stops unsent steps; record each completed role, partial destination, staging cleanup and unknown
outcome separately. No later step resolves the alias again.

## Preparation and Run lifecycle

```mermaid
stateDiagram-v2
    [*] --> Inert
    Inert --> Preparing: First authorized use
    Preparing --> Ready: Identity and operation scope verified
    Preparing --> Failed: Preparation or open fails
    Inert --> Retiring: Unmount or Run close
    Preparing --> Retiring: Replacement or Run close
    Ready --> Retiring: Replacement or Run close
    Failed --> Retiring: Replacement or Run close
    Retiring --> Closed: Acquired resources and leases settle
```

`EnvironmentSource::ensure_ready()` is the Host preparation boundary. Static validation and
context projection do not invoke it. Harness invokes it only for an admitted mount use and
groups concurrent first uses into one readiness flight for that incarnation. The resulting
connector opens an execution, verifies the exact target and live capability evidence, and
requires a canonical absolute native `cwd` inside the native root. The working directory must
match any configured default and map to a logical path that is not shadowed by a deeper mount.
The aggregate publishes only the current incarnation and closes an invalid unpublished
execution. The live descriptor can narrow the configured ceiling. Ready establishes a usable
scope; each operation still requires authorization.

Cancellation releases only that waiter. Even when the last waiter leaves, the aggregate owns
the flight until it publishes readiness or settles failure. Retirement and Run closure fence
publication and drain the flight; the opener closes any unpublished execution. A failed flight
stays failed for that incarnation. The Host can replace the source or enter a fresh Run to try
again and reconciles any management effects of its preparation separately.

| Lifecycle step        | Contract                                                                    |
| --------------------- | --------------------------------------------------------------------------- |
| Validate and register | Publish a complete inert initial snapshot, or none                          |
| Enter Run Extensions  | Enter trusted aggregate scopes in supplied order before Agent input         |
| Prepare on demand     | Open only used mounts and publish through the current incarnation fence     |
| Capture continuation  | Export available portable references without activating unused mounts       |
| Retire aggregate      | Fence new work, unwind extensions in reverse order, and drain admitted uses |
| Release executions    | Close acquired scopes in reverse acquisition order under their owner        |

Extensions are trusted Run-local integration scopes. If entry fails while independent mounts
open in parallel, stop new work, fence late publication and settle all started acquisitions.
Unwind only successfully entered extensions, then release acquired executions. Record exit
failures alongside the primary cause. A retained owner keeps its transferred scope until
settlement.

On [checkpoint export](07-checkpoints-context-and-compaction.md), preserve a validated restored
`environment_states` entry for an unactivated, unchanged binding. For an opened mount, use the
current provider's validated export. Removing or replacing an incarnation drops its association
from future cuts, even under the same alias. A replacement has only its own authorized state;
late exports from a retired incarnation cannot overwrite it.

### Dynamic mount changes

| Operation      | Commit precondition and effect                                                 |
| -------------- | ------------------------------------------------------------------------------ |
| `mount`        | Alias absent; publish one fresh registered incarnation                         |
| `replace`      | Alias present; retire old incarnation and retain the alias/default selection   |
| `unmount`      | Alias present; remove route and clear its selected default if applicable       |
| `set_default`  | Select a current alias or explicitly clear routing default                     |

Mounting preserves the current default, including an absent default. Clearing a default or
unmounting its target leaves it unset until `set_default` selects one, even if the catalog now
has exactly one mount. A replacement preserves selection by alias, not the old approval.

The trusted controller atomically validates and commits the prospective full route set. Failure
leaves the prior snapshot intact. The change linearizes into one new catalog snapshot, visible
in the next root model request and in subsequent operation admissions. An operation already
pinned keeps its exact incarnation through cleanup; an earlier context render never reserves
that incarnation for a later dispatch. Retired mounts receive no new admissions. A retained
execution's control path is separately authorized.

Dynamic changes neither provision backing targets nor persist a Host's desired mount catalog. A
durable association change is a Host operation that can feed a later Run or an explicit
reconciliation at a root request boundary. Borrowed child views stay pinned and do not acquire
new aliases. Trusted topology observations can refresh model context without appearing as
synthetic user input.

## Target-bound approval

Mutation approval for files, `shell_exec`, and computer inputs binds the exact action and
normalized operands to authority at the time of review. Within a Run the binding includes
`MountId` and target identity/generation; a compound operation includes each authority-relevant
role. Pending admission, readiness, or human review cannot substitute a different target after
approval.

At dispatch admission compare the current route, exact target, incarnation and action authority
with the reviewed binding and pin the matching scope atomically. A change before that point
rejects the operation and requires fresh review for the new target. Prepare an inert source
first when trusted target evidence depends on opening it. A change after admission follows the
original lease and revocation rules above.

Across Runs, an explicit Host policy can retain an approval only under verified durable target,
configuration, and authority evidence and the same canonical action and operands. The Host
checks current incarnation continuity and uses the new Run's scoped identity; it never compares
Run-local `MountId` as a durable identifier. If evidence is absent or the backing binding
changed, reapproval is required. Recovery never redirects a pending mutation to a new default
mount. [Tools, permissions, and deferred calls](05-tools-permissions-and-deferred.md) owns the
general policy gate; this chapter owns the Environment target binding.

## Files

Files expose bounded metadata, directory listing, read, stream, search, patch, create, copy,
move, and removal operations. Exact actions are independently authorized; listing or reading
does not authorize mutation. Directory traversal yields bounded deterministic pages under the
selected provider semantics. Offset and cursor observations report what they actually returned.
A clipped source line can be incomplete even when there are no more lines; pagination and
truncation are distinct.

Mutation receipts identify the authorized operation and report delivery/effect evidence.
Upload/seal and commit are separate when the provider has a staging transfer; delivery of bytes
does not publish the destination. Unknown outcomes follow the original intent identity and
provider recovery contract. A multi-step operation reports known completed roles and any
unresolved work instead of claiming implied rollback.

Provider-specific path, regex, and metadata support can narrow the portable surface. Explicit
invalid pattern, denied path, missing path, and successful zero matches are distinguishable.
Page continuation expects the original query and a compatible live filesystem view; it is not a
snapshot or a new capability. Media reads preserve the exact captured file scope and then hand
detached content to the [media boundary](12-memory-objects-and-media.md), which grants no
filesystem authority to a separate inference service.

## Shell and processes

The Shell surface adapts foreground-only command execution and process-backed commands. An
exposed operation is supported only when the exact selected mount advertises it and current
authority permits it. Shell arguments select one fixed scope and supported native shell
semantics. A model-supplied hard deadline is an execution request, rejected before dispatch when
the Provider cannot enforce it.

| Fact                  | Evidence and owner                                                               |
| --------------------- | -------------------------------------------------------------------------------- |
| Foreground wait       | How long the caller observes before it returns or releases its wait              |
| Hard timeout          | Provider-enforced command deadline, independent of the foreground wait           |
| Native exit           | Provider-observed exit/signal/termination status, possibly unavailable           |
| Stdout/stderr closure | Separate producer and observation coverage per stream, including gaps/truncation |
| Process-tree cleanup  | Native evidence of cleanup, still independent of command exit and stream closure |
| History settlement    | Canonical result or receipt incorporation, independent of native success         |

With a runtime-bound top-level `shell_exec`, a fast result returns native status and bounded
output. A process-backed foreground wait can release to a retained `exec-*` receipt under Host
policy; it does not start a second command. With no retained owner, a live process on a
supporting mount can produce a Run-local `process-*` observation after the initial wait. A
nested CodeAct callback awaits the native call's contract and never admits its own independent
`exec-*`. Foreground-only providers return their supported bounded result and never fabricate
process controls.

Capture terminal status and both output observations before treating a process-backed execution
as settled with a complete result. A stream can close with truncated coverage. EOF is not
command success; exit does not prove both streams reached EOF or that descendants stopped.
Report missing native outcome, failed cleanup, or incomplete log capture independently. An
automatic reclamation failure preserves any terminal status and output already observed. A native
semantic signal is displayed as reported even when the provider has no platform signal number.
If capture spills to a Run-owned file, that file can expire independently of a retained result; a
stored path does not itself retain bytes.

### Discovery, observation, and control

- Discovery lists a bounded set only where the selected mount explicitly supports and authorizes
  native discovery. It creates fresh local references, not durable process identities.
  Inspection of a known reference is a distinct action and does not imply discovery or output
  access.
- Wait observes stdout and stderr independently by byte offset. A zero timeout polls. Report
  the actual start, any skipped interval, `next_offset` and the reason coverage ended. On a gap
  advance to the retained start, then past the source bytes represented, not the length of
  rendered text. Keep an incomplete UTF-8 suffix for the next page or report a decoding gap.
  A page too small for the next character gives an explicit limit error. An unchanged offset
  indicates a live wait or terminal boundary, never another immediately available empty page.
  Content completeness is independent of transport closure and UTF-8 gaps. Envd reports EOF
  when the producer finishes and the page reaches the retained tail, including truncated streams.
  Reads are non-consuming. Releasing a wait preserves process lifetime and the output budget.
- Stdin writes and EOF are separate native controls; a signal reports its own acceptance without
  promising exit or cleanup. Unsupported signals do not silently substitute another signal.
  Control and wait can proceed independently when authorized.
- Release retires the local reference and ends its observation lease. Run close retires all
  remaining Run-local references. Native termination and output reclamation follow the actual
  provider ownership contract. Report retained, transferred, stopped or unresolved work under
  its original owner. A matching native PID cannot revive an observation.

A later Run can use an `exec-*` control only while the same Thread's retained owner can serve it
and the current caller is authorized for the exact original target and operation. The owner
supplies the native handle; it supplies no general authority to the caller. A `process-*` handle
does not survive its Run, including when it appears in a saved result. A Host may discover or
reattach verified native work through provider support without treating an old observation
handle as proof of survival.

## Ports

Port operations inspect or wait for readiness on one selected target, optionally pinned by
process identity. A matching port observation is not command completion or proof of application
behavior. A wait timeout bounds the observer only. Public exposure, URL allocation, external
authentication, and durable proxy lifecycle are independent Host/provider operations.

## Computer, clipboard, and accessibility

Computer actions use the native `computer.*` family, separate from browser CDP and `browser.*`.
Exact permissions distinguish description, observation, zoom, pointer/keyboard input, clipboard,
and Accessibility operations. An observation binds a target, mount incarnation, generation, and
applicable geometry. A native-input admission also binds the applicable control epoch. Checked
coordinates establish the correct frame, not pixel freshness, focus, or application outcome.

Pointer input uses an admitted observation and explicit coordinate space. Keyboard and clipboard
actions select their own target, rather than silently inheriting a prior screenshot's mount.
Zoom returns detail from the original source frame and does not create a replacement input
coordinate space. Validate bounds, selected target, generation, and control epoch immediately
before native dispatch; a changed binding requires fresh observation or control admission.
Run-local observations and native nodes are not resumable handles.

Clipboard read and write are independent plain-text actions. A permitted read does not grant
write, typing, or synchronization with a human client. Accessibility reads and mutations use
bounded native node references and method-specific capabilities. Platform identifiers and node
data are observations, not general process or filesystem authority. Missing methods fail
explicitly without a Shell, browser, clipboard, or keyboard fallback.

A multi-step input request pins the same exact target, validates the requested actions before
the first step, then rechecks current permission, geometry and control epoch before each native
dispatch. Revocation before a step yields `NotDispatched` for that step; earlier steps retain
their evidence. A receipt verifies native input only within its declared effect scope.
`input_cleanup_complete` separately reports whether input such as held keys/buttons was
released. On partial or unknown effect, or incomplete cleanup, preserve the evidence and require
a fresh observation and inspection before further mutation. In particular, when
`input_cleanup_complete = false`, reconcile held input before admitting new actions. Reject a
missing, expired or mismatched pointer anchor before dispatch. A new observation can establish
current geometry; it cannot settle an earlier unknown effect.

### Screen stream

A screen stream yields bounded ordered frames for an authorized display, with sequence and
geometry evidence. It is observation-only, does not allocate a new pointer-control handle per
frame, and closes with its captured scope. Backpressure or failure does not establish that
recent input failed to take effect. A Live Desktop consumer correlates a displayed frame with a
current input anchor and revokes stale geometry or control epochs independently of image
delivery. [Multi-browser and live desktop](11-multi-browser-and-live-desktop.md) owns human
takeover, Guide/Control mode, and live session presentation.

## Failure surface

Return bounded typed failures that distinguish invalid selection, denied action, unsupported
method, stale target, unavailable dependency, not found, known pre-dispatch rejection, and
unknown effect. Do not expose credentials, native handles, or paths outside the intended
authority. On cleanup failure report the failed scope without inventing rollback, native
absence, or authorization to provision a replacement.

## Conformance vectors

1. **Absent default.** Supply two ready mounts without an explicit default. An unqualified
   request fails; both mounts remain usable by exact selectors. Insertion order never determines
   routing.
2. **Component routing.** A deeper root matches its descendants but not a longer sibling
   component. Equivalent Windows and UNC roots are rejected under the applicable normalization;
   parent traversal does not select a different mount.
3. **Lazy single-flight.** Cancel one of two concurrent readiness waiters. The other completes
   through one activation, and a narrower returned descriptor never broadens the configured
   ceiling.
4. **Retired activation.** Replace a mount while it is opening. Late acquisition drains without
   publishing or dispatching work on the replacement; a pinned child view cannot see the
   successor.
5. **Approval race.** Replace a target while a file write, Shell command, or computer action
   waits for approval. No native call reaches the successor using the old approval. A new
   Run-local ID cannot be used as durable approval evidence.
6. **Copy fencing.** Change the destination alias mid-copy. The pinned destination either
   finishes under original authority or fails with its evidence; it is never resolved again
   after reading starts.
7. **Shell independence.** Expire a foreground wait before native exit, then observe exit before
   stdout closes. Neither the receipt nor exit alone settles complete output. A repeated page
   read does not consume it.
8. **Reference scope.** Pass an old `process-*` from a restored checkpoint. Reject it while
   allowing an independently authorized exact `exec-*` control if that retained owner is still
   live.
9. **Input revocation.** Advance control epoch between two admitted input steps. The first keeps
   its receipt and cleanup status; the second does not dispatch under the obsolete epoch.
10. **Port and screen reads.** A listening port and current screen frame establish only their
    respective observation facts. Neither grants process, pointer, clipboard, or publication
    authority.
11. **Shadowed mount.** Hide `/work/private` from a view of `/work`. An absolute path, a
    relative path under that subtree and a parent traversal listing all preserve the exclusion.
12. **Default transitions.** Start empty, mount one, select it, add a second and remove the
    selected mount. Both single-mount transitions leave the dynamic default unset.
13. **Observation gap.** Drop a prefix and split a multibyte character across output pages.
    Report the missing interval once when advancing and resume at a complete character boundary.
14. **Unopened restore.** Export a restored inert mount without activation. Its reference
    survives; replacing the alias removes that reference from the next cut.
