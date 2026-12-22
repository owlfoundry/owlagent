# Environments and operations

An Environment catalog routes Run operations to exact Host-selected targets. A mount presents a
logical route and permission ceiling over one execution source. Target selection, lazy
preparation, operation authorization, and native dispatch are separate transitions. Knowing a
path or seeing an available operation does not establish that the operation is authorized.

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
| Provider path style and cwd    | Native addressing and selected working directory for this mount                 |
| `MountId`                      | Run-local identity of one mounted incarnation                                   |
| Target identity and generation | Provider-confirmed identity and incarnation of the authorized backing execution |
| Permission ceiling             | Maximum allowed operation families and actions on this mount                    |
| `EnvironmentSource`            | Trusted, initially inert recipe for obtaining fixed-target access               |

An empty catalog is valid for model-only work. A sole mount is the implicit default unless the
Host explicitly removes the default after entry. When several mounts exist, a default must be
explicitly selected for unqualified operations. If none is selected, an operation requiring a
default fails with an explicit selection error; operations with an exact mount/path remain
available. Map order, readiness, backend preference, and the previous call never choose an
implicit default.

Catalog validation checks the complete set of aliases, roots, cwd and path styles, configured
descriptors, and ceilings before publishing routes. An advertised descriptor says which actions
can be prepared and how to address them. Published descriptors distinguish configured from live
availability and omit secrets and private native handles. A logical root and cwd are routing
inputs, not evidence of a filesystem or OS sandbox boundary.

`MountId` changes when the same alias is replaced, even if a Host label and root are unchanged.
It is not durable across Runs. The Host binds resource authority to a stable target identity,
configuration revision, applicable generation, and fresh access policy; these facts cannot be
recovered from a mounted string alias alone. A portable `EnvironmentState` is owned by the
provider codec and never substitutes for a Host-authorized route.

## Routing and pinned scopes

1. A known process/observation reference routes to its captured incarnation. It cannot be
   redirected by selecting another alias.
2. An absolute logical path selects the longest complete path-component prefix among eligible
   roots.
3. An explicit alias selects that mount; if another selector is supplied, both must identify the
   same incarnation.
4. A relative path or cwd uses the explicitly selected or effective default mount. Missing
   selection is an error, not a search.

Normalize POSIX, Windows drive, and UNC forms consistently at the aggregate boundary. Preserve
their root/type semantics; normalize recognized repeated separators, trailing separators, and
dot segments in operation paths. Reject empty paths, NUL, ambiguous anchors and parent
traversal. Check route equivalence using the applicable path style; equivalent roots are invalid
across mounts. A deeper different root under a parent is legal and wins only on a
complete-component match. Do not retarget a nonmatching path because it resembles a route or
looked valid under another path style.

Provider paths are interpreted using the selected backend's style, not the Host's filesystem
defaults. Reproject returned file names under the captured logical root. A path outside every
available route fails selection without checking native existence. A missing file within an
authorized selected route is a lookup failure, not a global Host absence. Shell runs on exactly
one mount. Selecting `cwd` is not an authorization to reach a second mount.

Borrowed views expose a subset of exact incarnations with their own allowed/default routing.
They share readiness and operation scopes where explicitly permitted; they omit unselected
mounts from dispatch, handle resolution, and context. Replacing an alias never expands an
existing borrowed view to its successor. Ordinary provider calls hold a lease on the captured
incarnation until operation or cleanup settles.

### Compound operations

Pin all source and destination roles before I/O. A compound copy validates both exact
incarnations, paths, and independent source-read and destination-mutation permissions; never
resolve the destination after the source already starts. Conversion, streaming writes, and
downloads retain the selected scope until their owned cleanup or verified handoff. A denied role
causes pre-dispatch failure for that operation. Once admitted, the capture can drain on the
retired mount when allowed; it cannot redirect later steps to a replacement.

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
connector opens an execution, validates exact target, cwd and live capability evidence, and
publishes the effective descriptor only if the incarnation is still current. The live descriptor
may narrow the configured ceiling; it cannot expand it. Ready means the scope is usable, not
that the next operation is authorized or guaranteed to succeed.

One waiter cancellation ends that wait, not shared preparation. Run closure and mount retirement
fence new use and settle the flight. A late result cannot revive a removed mount; the owning
opener closes any acquired unpublished execution. A failed flight affects that incarnation;
another mount remains unaffected. A trusted Host can replace the source or enter a fresh Run to
try again. If the Host's preparation involved a management effect, the Host reconciles that
effect separately; execution failure does not authorize destroy or reallocation.

| Lifecycle step        | Contract                                                                    |
| --------------------- | --------------------------------------------------------------------------- |
| Validate and register | Publish a complete inert initial snapshot, or none                          |
| Enter Run Extensions  | Enter trusted aggregate scopes in supplied order before Agent input         |
| Prepare on demand     | Open only used mounts and publish through the current incarnation fence     |
| Capture continuation  | Export available portable references without activating unused mounts       |
| Retire aggregate      | Fence new work, unwind extensions in reverse order, and drain admitted uses |
| Release executions    | Close acquired scopes in reverse acquisition order under their owner        |

Extensions are trusted Run-local integration scopes, distinct from provider connectors or
catalog entries. Partial enter failure unwinds only successfully entered scopes and then
releases the aggregate's resources. Exit failures join cleanup outcomes without selecting target
destruction or hiding failure evidence. An ordinary Run close releases the Run's observation and
leases; work transferred to a retained owner keeps its original execution scope until
settlement.

### Dynamic mount changes

| Operation      | Commit precondition and effect                                                 |
| -------------- | ------------------------------------------------------------------------------ |
| `mount`        | Alias absent; publish one fresh registered incarnation                         |
| `replace`      | Alias present; retire old incarnation and retain the alias/default selection   |
| `unmount`      | Alias present; remove route and clear its selected default if applicable       |
| `set_default`  | Select a current alias or explicitly clear routing default                     |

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

Before dispatch, resolve the current selection again, compare it with the approved incarnation
and exact target, and recheck current action authority. If it differs, fail closed before
sending I/O and require fresh approval when policy would grant the new request. An earlier
explicit selector, visible root, matching command string, or cached approval by tool name cannot
bypass the comparison. If an inert source cannot yet provide trusted target evidence, complete
the necessary preparation before approval can be honored.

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
Report missing native outcome, failed cleanup, or incomplete log capture independently. If
capture spills to a Run-owned file, that file can expire independently of a retained result; a
stored path does not itself retain bytes.

### Discovery, observation, and control

- Discovery lists a bounded set only where the selected mount explicitly supports and authorizes
  native discovery. It creates fresh local references, not durable process identities.
  Inspection of a known reference is a distinct action and does not imply discovery or output
  access.
- Wait performs bounded observation with independent stdout/stderr offsets. Zero can poll.
  Returned offsets advance over the bytes actually presented, including empty tails; report
  gaps, coverage, and unknown producer counts separately. Reads are non-consuming. A timeout or
  released wait does not stop the process or reset its output budget.
- Stdin writes and EOF are separate native controls; a signal reports its own acceptance without
  promising exit or cleanup. Unsupported signals do not silently substitute another signal.
  Control and wait can proceed independently when authorized.
- Release ends the applicable observation lease. Scope close follows the provider contract; it
  does not blanket-kill unowned processes or destroy the backing target. Reference reuse across
  an unrelated process, mount, or Run is invalid even if a native PID matches.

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
inspection before any further mutation. Failure to display the screenshot does not justify
replaying the input.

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
