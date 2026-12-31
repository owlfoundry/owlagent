# Environments and operations

An Environment catalog selects exact Host-bound execution targets by alias. Each mount exposes
one execution source through a permission ceiling. Selection, lexical operand resolution, review,
lazy preparation and pinned native dispatch are distinct transitions.

[Execution providers and EIP client](10-execution-providers-and-eip-client.md) owns fixed-target
access and native transport.
[Execution ownership and effect recovery](06-execution-ownership-and-effect-recovery.md) owns
execution transfer and effect intent. This chapter owns mount selection, permissions, and the
provider-neutral operation surfaces.

## Catalog and identity

| Value                          | Contract                                                                        |
| ------------------------------ | ------------------------------------------------------------------------------- |
| Alias                          | Public unique name within the Run's catalog                                     |
| `default_mount`                | Optional selected alias for operations without an explicit alias or reference   |
| Path style and root            | The source's native lexical rules and authorized containment boundary           |
| `working_directory`            | Optional absolute native mount override, independent of the provider default    |
| `MountId`                      | Run-local identity of one mounted incarnation                                   |
| Target identity and generation | Provider-confirmed identity and incarnation of the authorized backing execution |
| Permission ceiling             | Maximum allowed actions on this mount                                           |
| `EnvironmentSource`            | Trusted, initially inert recipe for obtaining fixed-target access               |

An empty initial catalog supports model-only work. At initial validation only, a sole mount
becomes the default if none was supplied. An explicit default must name a registered mount.
Dynamic changes preserve the existing default unless explicitly changed or removed.

An outline reports alias, default selection, `path_style`, the effective `working_directory`
when known, status and actions with configured or execution provenance. Static projection never
opens a mount. The outline omits provider roots, credentials and internal identifiers.

`MountId` changes when the same alias is replaced. It is not durable across Runs. A Host verifies
stable target identity, configuration revision, applicable generation, and current access policy
separately from the alias. The portable state envelope is keyed and bound to the alias and exact
native configuration, target and authority revisions. Its Owl addressing version is independent
of the provider codec version; an older logical-addressing envelope or a swapped member fails restore.

## Routing and pinned scopes

1. A known process or observation reference selects its original incarnation. A conflicting
   alias fails selection; hidden, stale or unusable references never select another mount.
2. Otherwise an explicit alias selects one visible mount. Only an omitted or null alias selects
   the view's default. Empty, unknown or hidden aliases and a missing default fail selection.
   Absolute paths stay on that mount, even when another mount has an identical native root.
3. Parse operands using the selected target's style and enforce the provider root. POSIX uses `/`
   and case-sensitive components. Windows accepts either separator and uses target comparison
   rules for drive, UNC and components. Display `C:/…` or `//server/share/…` with original spelling.
   Fold repeated separators and `.`; reject empty input, NUL, drive-relative paths, incomplete
   UNC and device namespaces. Directory scope rejects `..`. Direct Local Host scope preserves
   it for native resolution in explicit file operands and shell `cwd`. Shell scripts and argument
   vectors are unchanged.
4. Resolve relative paths against the mount override, then the configured provider default, then
   the verified live default. An explicit shell `cwd` takes precedence; a relative `cwd` uses the
   same base. The root is a containment boundary and does not provide a fallback working directory.
5. If the base is unknown, review captures the mount and normalized relative operand without
   preparing it. The Host receives no invented absolute address. On first authorized use, resolve
   against the verified live default on that incarnation and authorize the exact action and native
   operands before pinning. An external Envd catalog can also omit static native path evidence;
   its inert outline omits path style, and review captures undecoded operands until activation.
   A ready Session provides the verified style and working directory. Canonical absolute paths
   can address different Windows drives under the same authorized Session. Replacement or default
   changes cannot redirect a reviewed operation.

Returned stat, list and search paths use the selected style. Each returned address is checked
against the provider boundary and requested entry or subtree and paired with the effective alias.
A miss stays on the selected mount. Shell dispatch uses one mount.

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
requires a canonical absolute native `cwd` inside any configured provider root. The live Session default
matches any configured provider default; the independent mount override may differ.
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

### Standalone Environment sessions

A Host can activate a `MountCatalog` with `open_session()` on an active Tokio runtime for uses
outside a Run, such as ACP callbacks. The `EnvironmentSession` supplies an `Environment` view
and a separate Host-only `EnvironmentController`. Standalone sessions share mount readiness,
routing, and authority rules with Run environments. A mount that rejects fresh-state validation
returns its validation error on use without starting preparation.

Explicit close makes all cloned views stale and cancels in-flight preparations before waiting
for cleanup up to the Host's deadline. Dropping a session also revokes its views and cancels
preparation. Hosts use explicit close to wait for cleanup and receive cleanup errors.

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
changed, reapproval is required. If approval captured a resolved address for a relative operand
and the same binding opens lazily in the new Run, first verify the unchanged approved input and
Host continuity. Then resolve the operand on that binding and compare its exact native address
with the saved address before claiming the approval. When the approved binding had no native path
style yet, first activation can resolve the unchanged operand using the verified Session style and
working directory. Recovery never redirects a pending mutation
to a new default mount. [Tools, permissions, and deferred calls](05-tools-permissions-and-deferred.md) owns the
general policy gate; this chapter owns the Environment target binding. Owl versions pending
Environment evidence and the affected tool declarations at the alias/native cut. A cut using
logical operands cannot claim or dispatch new work. Completed history retains its recorded meaning.

## Files

Files expose bounded metadata, directory listing, read, stream, search, patch, create, copy,
move, and removal operations. Exact actions are independently authorized; listing or reading
does not authorize mutation. Directory traversal yields bounded deterministic pages under the
selected provider semantics. Offset and cursor observations report what they actually returned.
A clipped source line can be incomplete even when there are no more lines; pagination and
truncation are distinct.

File tools accept `path` and optional `alias`. `file_move` accepts `src` and `dst` under one
selected alias. `file_copy` accepts `src`, `dst`, `src_alias`, `dst_alias` and optional `overwrite`.
Each omitted alias independently selects the default, including the destination. Copy pins both
roles before source I/O and rechecks authority immediately before the destination effect. Results
include effective native addresses and aliases; transfer receipts also identify the destination.

Direct Local and the Docker/E2B guest helper skip a whole candidate containing NUL or invalid
UTF-8 before advancing match offsets or detecting `has_more`. Skipped bytes count against the
1 MiB scan budget. Reaching that bound allows an EOF probe; further candidate data returns a
limit error. Envd reports its native `file.search` paging without client-side filtering.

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

### Direct Local filesystem scope

Directory is the default Direct Local scope. It confines filesystem traversal to the configured
root and rejects symbolic links in an operand. The Host can explicitly select Host scope for
native file tools and shell working directories. Absolute operands use native anchors and
relative operands start in the mount's working directory. The operating system resolves parent
components and link traversal; shell `cwd` must identify an existing directory. A trailing native
separator on a file operand requires a directory. Automatic context and Skill discovery always
use the Directory scope.
`Environment::read` and `Environment::list` take `ReadScope::Confined` for automatic file context
and outlines. Confined operations validate the original operand with Directory grammar and use the
Directory provider path even on a Host mount. Explicit document tools use `ReadScope::Mount`;
both modes retain the same mount-incarnation and current-grant checks.

A Host calls `protect_local_files` before opening database files and keeps the returned guard
until its native handles close. Each guard independently registers exact paths across all Direct
Local mounts in the process, including existing mounts and sidecars created later. Checks match
resolved names and, on Unix, current device and inode pairs to cover hard links.
`protect_local_dirs` registers resolved directory trees, including late-created paths and symlinks into them.

Explicit content reads, including streams, single-file search, patches and copy sources, return
`EnvironmentError::Denied` before opening a protected file. Recursive search skips it. Metadata
inspection, writes that need no source read, shell commands and concurrent filesystem substitutions
remain outside the guard.

Mutations reject bare `.` and `..`, filesystem roots, ancestors of the configured root, and
final symbolic-link targets. In Host scope, mutations resolve the parent directory before
inspecting the final name. File writes and patches reject directory operands.
Direct Local writes and patches stage a new file in the destination directory, synchronize its
bytes, and atomically publish it. Replacements retain destination permissions. A cancelled or
failed stage before publication leaves the previous destination intact and removes its stage
when the worker unwinds. An abrupt process exit can leave an unpublished staging file.

For Envd, a shallow list forwards its requested offset and limit to a single native page.
Recursive listing uses bounded breadth-first traversal over native pages.

### Local tool execution owner

An embedded Host can bind `LocalToolExecutionRuntime` to own and observe admitted tool work.
`ToolExecutionCapability` presents controls and pending records from that same runtime under the
caller's current authority. See [execution ownership](06-execution-ownership-and-effect-recovery.md#tool-execution-runtime)
for the admission and release contract.

The runtime bounds active executions and retains terminal results up to configured capacity and
TTL. A bounded set of expired records preserves admission evidence after result eviction;
a missing record never proves that an effect can be replayed. `close` seals admission and
requests cancellation of live native work without cancelling pending external requests.
`retire` additionally stops the actor; retire it before reusing its private record store.
On reopen, unfinished native execution records become lost without dispatching again.
Ownerless external requests remain answerable under the original contract and expiry.

### File Skill sources

A Host-configured Skill source discovers `.agents/skills` on the authorized view's default
mount or uses explicit alias roots. It lists child directories and checks `SKILL.md` metadata
on the same captured incarnation without reading its contents. The Host supplies an independently
verified SHA-256 for each eligible `SKILL.md` at its canonical alias and native address. Files
without a trusted digest are not cataloged. Size and timestamps are not content identity.

The catalog shows the effective alias and native path. `SkillRef { source, id, revision }`
binds the exact Host inventory entry, its content digest, and the configured mount identity.
A read uses the exact inventory address without relying on the current catalog page or default
mount. On the captured mount it checks that the file is `SKILL.md` in an immediate child of the
configured source root. It checks the current binding and the Run's captured incarnation,
rechecks the selected Skill and mount grants before reading and at each transfer step, and
verifies the bounded bytes against the trusted digest before use. A fresh Run can rebind an unchanged source and
reference. Within a Run, replacing a captured mount makes its references stale independently
of catalog refreshes. An MCP source or a same-named directory cannot substitute for it.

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

On POSIX, Direct Local spawns each command in its own process group. Where it can observe
root exit without reaping, it retains the root's identity through TERM and, after a bounded
grace period, KILL if the group is still present. After reaping the root it only checks for
group disappearance; it never sends another destructive signal to that group ID. Cleanup is
`verified` only when the root identity was retained through signaling and the group check
reports `ESRCH`. An unconfirmed group, including `EPERM`, yields `failed` and causes native
release or close to report a cleanup error. The root exit and available output remain independent
observations. Platforms without this group supervision can report `unverified` after reaping
the root.

### Discovery, observation, and control

- Discovery lists a bounded set only where the selected mount explicitly supports and authorizes
  native discovery. It creates fresh local references, not durable process identities.
  Inspection of a known reference is a distinct action and does not imply discovery or output
  access.
- Wait observes stdout and stderr independently by byte offset. A zero timeout polls. Report
  the actual start, any skipped interval, `next_offset` and the reason coverage ended. On a gap
  advance to the retained start, then past the source bytes represented, not the length of
  rendered text. Keep an incomplete UTF-8 suffix for the next page or report a decoding gap.
  A page too small for the next character gives an explicit limit error. Wait returns on actual
  page advancement, exit or stream closure first observed during the wait, settlement, or timeout.
  An incomplete UTF-8 suffix and an already observed exit while streams drain do not by themselves
  produce another immediately available empty page. Content completeness is independent of
  transport closure and UTF-8 gaps. Envd reports EOF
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

Port operations inspect or wait for readiness on one selected target, named by alias or default.
The provider boundary can also pin an observation by
process identity. A matching port observation is not command completion or proof of application
behavior. A wait timeout bounds the observer only. Public exposure, URL allocation, external
authentication, and durable proxy lifecycle are independent Host/provider operations.

## Computer, clipboard, and accessibility

`ComputerCapability` is an explicit opt-in, independent of browser and realtime. Model-facing
`computer_*` tools use their exact native operations and independent Environment grants:

| Operations                          | Model operands and bounds                                                                                                                                                                                    |
| ----------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `describe`, `observe`               | Optional alias; observation may select a display and set `max_dimension` (256–2048, 1280 default)                                                                                                            |
| `zoom`                              | Observation ID, nonempty half-open region and the same `max_dimension`                                                                                                                                       |
| `click`, `move`, `drag`, `scroll`   | Observation ID, then points; buttons are left, right or middle. Click count is 1–2. Drag duration is 100–3000 ms. Scroll validates the advertised unit before moving (±10000 pixels or ±100 steps per axis). |
| `type_text`, `press_keys`           | Optional alias; 1–16384 UTF-8 bytes or 1–8 simultaneous canonical physical keys                                                                                                                              |
| `read_clipboard`, `write_clipboard` | Optional alias; read limit 1–16384 UTF-8 bytes, no truncation. Write allows empty text up to 16384 UTF-8 bytes without NUL.                                                                                  |

Points are closed `{x,y}` objects. Normalized coordinates accept 0–1000 and map as
`min(size - 1, floor(value * size / 1000))`. Pixel coordinates use `0 <= value < size`.
For normalized zoom, floor low edges and ceil high edges, allowing a right or bottom edge at
1000. Zoom uses the original observation's coordinate frame and neither creates nor renews an anchor. Scroll
amounts never scale with the coordinate mode; positive values move right and down.
`describe`, `observe` and `zoom` report the coordinate space. Ordinary calls default to pixels;
Live uses `normalized_1000`.

An opaque observation binds its Run view, mount, execution, generation, target, geometry,
applicable control epoch and expiry. Pointer and zoom calls inherit its exact scope without an
alias override. Keyboard and clipboard select their own ordinary alias or default. Clipboard read
reports `text`, `no_content` or `no_text`; write grants neither paste nor typing.

The accessibility facet offers `computer_accessibility_{describe,roots,inspect,find,read,range,range_read}`
and the closed unions `computer_ax`, `computer_uia` and `computer_atspi`. Each mutation variant
has a separate grant. Opaque node, range, action and continuation references bind the original
execution and backend epoch. Inspect is an additional grant at mutation admission and readback
publication; AT-SPI copy/cut require clipboard write and paste requires clipboard read. A
mutation reports native status and `dispatch_complete` separately from its application outcome,
which remains unverified. Missing capabilities never fall back to Shell, CDP or simulated input.

One input call owns one operation ID, one dispatch, its receipt and separate cleanup evidence.
Validate the requested and effective operands, then check the current pin, geometry, permissions
and control epoch again at dispatch. Revocation before dispatch reports `NotDispatched`.
Successful input requires a successful receipt, executed effect and `input_cleanup_complete`.
A partial or unknown effect and incomplete cleanup require reconciliation before another Live
mutation. A new observation establishes coordinates, not the earlier effect or release of held
keys and buttons. Run-local observation and accessibility handles cannot cross a checkpoint.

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
11. **Identical addresses.** Bind two sources with the same native root and path. An alias
    picks only one source. Without a default, even an absolute path fails selection. A borrowed
    view cannot use another alias and still enforces its own provider root.
12. **Default transitions.** Start empty, mount one, select it, add a second and remove the
    selected mount. Both single-mount transitions leave the dynamic default unset.
13. **Observation gap.** Drop a prefix and split a multibyte character across output pages.
    Report the missing interval once when advancing and resume at a complete character boundary.
14. **Unopened restore.** Export a restored inert mount without activation. Its reference
    survives; replacing the alias removes that reference from the next cut.
