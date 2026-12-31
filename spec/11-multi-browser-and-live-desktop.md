# Multi-browser and live desktop

A Run can use several browsers. The Host chooses each connection and its allowed tabs. The
Harness resolves one binding per call, checks control at dispatch and returns evidence for that
page. A Host can keep the same browser open across Runs while each Run gets fresh references.

Live Desktop uses a separate control surface. It shares a display with a realtime model and
routes native input through an authorized Environment. A browser binding grants neither access
to that display nor control of its keyboard.

## Ownership and features

| Boundary                | Responsibility                                                                          |
| ----------------------- | --------------------------------------------------------------------------------------- |
| Host                    | Provisioning, profiles, network policy, transport trust, viewers and resource lifetimes |
| Browser subsystem       | CDP connections, page and frame sessions, tab ownership and human control               |
| `BrowserCapability`     | Catalog, tools, lazy activation, reference owners and model context                     |
| Host staging adapter    | File export, private browser-host storage and cleanup leases                            |
| Live Desktop controller | Frame delivery, control mode, anchors, input batches and overlays                       |
| Stream adapter          | Authorized observations of progress, control waits and overlays                         |

`owlagent-harness/browser` accepts a Host-authorized, ordered, message-oriented `CdpTransport`.
The browser subsystem consumes scoped inputs and produces page observations and bytes. Agent
composition, model selection and object access stay in the composing capability or Host.

With `owlagent-harness/envd` also enabled, the Harness can adapt an accepted `a13n.cdp.v1`
tunnel to the same transport. The Host admits the upgrade, Envd attaches or launches locally
and manages any owned process, and the EIP client handles tunnel framing. The
[Device browser tunnel](10-execution-providers-and-eip-client.md#device-browser-tunnel) owns
slot and attachment checks. Reconnecting the Device does not restore a page session.

`owlagent-harness/realtime` enables Live Desktop with `owlagent-model/realtime` and the built-in
Environment abstraction. It works independently of `owlagent-harness/browser`.

## Browser catalog

An Agent without browser support needs no catalog. An installed `BrowserCapability` requires
an explicit `BrowserCatalog` in `RunBindings`; an orphan catalog or missing binding fails Run
preparation before model or transport work. An explicitly empty catalog offers no browser tools.
A restrictive `RunConfiguration.allowed_hosts` with browser access fails preparation with
`browser_host_policy_unavailable`: the browser host must enforce browser network isolation.

Direct SDK connections to arbitrary browser WebSocket endpoints default to public-only addresses;
private endpoints require explicit instance permission. This governs the control socket, not
browser navigation. A managed browser tunnel has its own authorized carrier.

Each ordered binding has a unique, nonempty opaque `key`, a lazy `BrowserSource`, a
`HumanControlPolicy` and a `BrowserFilePolicy`. Its optional `supported_tools` narrows the
advertised tools. Omission allows all tools the source supports; an empty set allows none.

| Bindings | Omitted `default_browser`       | Explicit `default_browser`    |
| -------- | ------------------------------- | ----------------------------- |
| None     | No default                      | Invalid                       |
| One      | Select the sole key             | Must equal that key           |
| Several  | Require `browser` on every call | Must identify an existing key |

The tool argument `browser` selects the exact key. Only omission uses the default. Resolve it
before interpreting handles. Reject missing, unknown or conflicting selectors before activation.
Order controls presentation only.

For each binding intersect the capability's `enabled_tools`, configured support, binding policy
and any narrower live support. Resize also requires native window resize support. Offer the
union across bindings, then check the selected binding again. A known unsupported operation
fails before any browser I/O. A capability lost during activation fails before page dispatch.

### Lazy readiness

```mermaid
flowchart LR
    A[Selected binding] --> B[Authorized source]
    B --> C[Verified runtime and connection generation]
    C --> D[Owned scope]
    C --> E[Global scope]
    F[Accepted EIP tunnel] -. CDP messages .-> C
```

Registration, schema preparation, context projection and checkpoint export leave a source
inert. The first authorized tool use calls `BrowserSource::ensure_ready()`. Concurrent uses of
the same authorized physical runtime and connection generation share one acquisition. Each
binding verifies its own scope and grants before use. Cancelling one waiter leaves the other
waiters and the source owner's cleanup obligation intact.

Envd local attach approval, including `awaiting_approval`, belongs to acquisition. Expiry or
HTTP 403 rejection fails preparation, independently of the human-control gate below. A failed
or cancelled acquisition stays failed for that binding incarnation. A replacement or a fresh
Run can try again. Retiring a binding fences late readiness; the owner releases unpublished
resources and preserves shared connections still in use.

At each eligible model request, project a bounded trusted catalog with the keys, default,
`tab_access`, effective tools and readiness (`unchecked`, `connected`, `human_control` or
`disconnected`). Identify any omitted entries and the need to name a binding when appropriate.
Keep CDP URLs, native IDs, profiles, tunnel tokens and credentials private.

## Tabs, pages and scopes

All connections sharing a physical browser coordinate ownership and human control. Tab access
controls selection and action. Cleanup ownership determines what the Host closes automatically.
Neither mode isolates cookies, extensions, storage or logged-in accounts.

| `tab_access`      | Visible and actionable pages                    | Attaching an existing page       |
| ----------------- | ----------------------------------------------- | -------------------------------- |
| `owned` (default) | Owned pages and their owned popups              | Claim the exact page exclusively |
| `global`          | All live pages, including user and sibling tabs | Borrow without claiming          |

Every live target has at most one cleanup owner. Global listing and selection leave ownership
unchanged. An explicit authorized close may affect any accessible tab. Lifecycle cleanup closes
only owned targets.

- A new tab requested through `browser_tabs` belongs to the caller, even from a borrowed page.
  A popup inherits its opener's ownership. Reconcile by exact target and opener identities;
  title, URL and native window grouping cannot prove ownership.
- A binding selects a logical page independently of foreground focus. A Host can group owned
  tabs in a dedicated window or admit individual targets. A resize affecting other tabs requires
  verified exclusive window ownership. Otherwise report `unsupported`.
- Losing a selected target invalidates that selection. A Host may select another eligible owned
  page for future work under explicit fallback policy. A queued or approved action bound to the
  lost page fails rather than following that selection. `BrowserScope::snapshot` reports its
  cleanup-owned targets, tab access, and the latest selection in a live Run binding, if that
  target is still visible. It performs no CDP call and grants no access.
- Serialize operations on a binding and on a shared page. Recheck admission when each operation
  reaches dispatch. Different bindings on independent pages may progress concurrently. A change
  of reference owner on a shared page expires the prior owner's page observations.

### Connection recovery

A caller-local cancellation or deadline ends that call, not the shared transport. On disconnect,
`BrowserRuntime::replace_connection` accepts a fresh Host-authorized transport for the same
browser. It enumerates exact live targets before reopening admission, preserves ownership and
selections only for survivors, and advances the reference epoch. If the selected tab is lost,
the Run must explicitly select or create a tab before acting again. A replacement never claims
foreign tabs or replays a command. It preserves a human-control pause until normal handback.
A sent input release awaits its correlated acknowledgment; the browser never replays it.
If old input cleanup remains uncertain, reads can observe the page but mutations stay fenced
until the Host resolves input and confirms the exact target during human control. A preflight
disconnect is `not_dispatched`; a disconnect during attach after `Target.createTarget` is
`unknown` and the newly created tab remains cleanup-owned.

### Lifetime and cleanup

Run exit revokes that Run's handles and releases its borrows. It leaves a longer-lived Host
scope and its process intact. Scope retirement fences admissions and wakes waiters. Scope close
also drains operations on its owned pages, reconciles late creations and closes those pages.
The cleanup owner retains failed work for an authorized retry. A cancelled or preempted tab
creation still records a late-created target for cleanup.

A transport disconnect invalidates the old connection's observations and fences new dispatch
until recovery. Surviving scopes can resume with a verified replacement connection. Explicit
runtime retirement ends those scopes and invalidates their selections. In-flight commands with
uncertain delivery keep that uncertainty. The connection owner closes the client; process
lifetime follows the original provisioning contract.

An [inline child](08-delegation-and-external-acp.md) gets browser access by explicit delegation
only. Give it a separate `BrowserScope` and reference owner. Sharing a runtime preserves existing
tab ownership. Switching to the child on a shared page invalidates affected parent observations.
The display adapter attributes child tools, images and control waits to its `subagentRunId`.

## References and tools

A short handle identifies one issuance within a binding, Run, runtime and connection generation,
scope, reference owner and epoch. Page observations also bind the exact page, document and
applicable frame. A screenshot records its capture geometry. A later issuance cannot reuse a
spelling in a way that makes an old handle resolve to another entity. Advancing the epoch,
replacing the runtime or entering a new model attempt invalidates prior attempt handles.

A missing, expired or cross-binding handle returns `dispatch: "not_dispatched"` and
`verification: "unverified"`. A prior-epoch handle returns `reference_unavailable`; unresolved
current-epoch tabs and screenshots can report their type-specific reason. This miss consumes no
tool retry and preserves unrelated references.

| Tool                 | Operation                                                                 |
| -------------------- | ------------------------------------------------------------------------- |
| `browser_observe`    | Bounded DOM and accessibility tree with element handles and frame context |
| `browser_read`       | Rendered text, links, tables or forms from a frame or referenced subtree  |
| `browser_navigate`   | `goto`, `back`, `forward` or `reload` with a deadline up to 60 seconds    |
| `browser_act`        | One typed action by handle, unique semantic locator or visual reference   |
| `browser_wait`       | Bounded element, text, URL or load-state observation                      |
| `browser_tabs`       | List, create, select or close accessible tabs by binding-local handles    |
| `browser_files`      | Inspect tracked downloads or set an authorized file input                 |
| `browser_dialog`     | Inspect, accept or dismiss an alert, confirm or prompt                    |
| `browser_js`         | Evaluate a main-world expression, await promises and return a JSON value  |
| `browser_cdp`        | Send one admitted command to the selected page session                    |
| `browser_screenshot` | Capture a viewport, viewport clip or full-page JPEG                       |
| `browser_resize`     | Resize a native Chromium window and return the measured CSS viewport      |

Observation includes roles, names, states, redacted values and CSS viewport dimensions. Mask
passwords; escape line separators in observation fields. An observation includes at most
24,000 characters of text and at least one row when rows exist. A hidden native file input can
appear once as an upload-only handle; other hidden controls are not added. A pending dialog
gets a bounded single-line summary; dialog inspection returns full details. Both apply the same
local approval and identity recheck for the exact dialog before disclosing its contents. Rendered
reads preserve actionable handles and return continuation offsets. Navigation defaults to 25 seconds
and reports dispatch, load verification and final URL and title separately. Navigation and wait
report `verification: "timed_out"` if the total deadline expires during setup or observation. Resize requests use
320–3840 by 320–2160 CSS pixels without device emulation; report `ok`, `clamped`, `cannot_fit`
or `unsupported`.

Pointer actions reject inert, disabled and ARIA-disabled controls before dispatch. They sample
visible rectangles, including through open shadow roots, and retry an occluded target or frame
once after centering it. Persistent occlusion returns a bounded blocker description. Native date
and time fill validates a detached round trip before setting the connected control. Check supports
native and ARIA checkable controls, and cannot uncheck a checked native radio. Select rejects
inert controls and disabled options, including options in disabled groups. Fill, check and select
report verified readback only on a connected control; scroll reports measured offsets and movement
when available.

### Invalidation and dispatch

- A fresh observation replaces its element set. Main-frame navigation expires page elements and
  screenshots. Subframe navigation expires that frame's subtree and any affected visual capture.
  Closing a tab also expires its tab handle. Selection changes expire affected page observations.
- Invalidate affected elements and screenshots on dispatch of an action, navigation, tab
  mutation, dialog response, file selection, resize, JavaScript or CDP command, including
  uncertain dispatch or failure after sending. Other live tab identities survive page programming.
  A known local refusal leaves valid references intact unless a separate invalidation occurred.
- Reads, polling, dialog inspection and tab listing preserve references while the underlying
  document and ownership remain valid. Capture preserves elements but replaces the previous
  screenshot handle. Only a viewport or clip with `visual_action: true` supports one visual
  click or hover. A full page is observation-only. Takeover and handback invalidate observations.
- `browser_act` accepts `click`, `fill`, `type`, `press`, `hover`, `check`, `select` or `scroll`.
  Before pointer dispatch verify visibility, hit testing and target identity, including between
  double-click events. Map normalized coordinates in `[0, 1]` through the captured CSS clip and
  viewport, independently of device pixel ratio. Reject stale geometry.
- Verify focus and applicable editability before keyboard input. Attempt to release held keys and
  buttons on every exit. Report incomplete or uncertain cleanup separately from action success;
  reconcile held input and observe again before further mutation.

Use [inline review](05-tools-permissions-and-deferred.md) for mutations tied to volatile page
identity. A suspended Run loses its handles. A semantic locator alone cannot prove the reviewed
node survived. Require fresh observation and review for a changed or unverifiable target.

### Page programming

`browser_js` bounds synchronous renderer execution to 10 seconds and transport to 15 seconds.
`browser_cdp` fixes the session envelope and validates the method and payload against the
reviewed page-command profile. Eligible domains are `Accessibility`, `Animation`, `CSS`, `DOM`,
`DOMDebugger`, `DOMSnapshot`, `Debugger`, `Emulation`, `Input`, `Log`, `Network`, `Overlay`,
`Page`, `Performance` and `Runtime`. Script and raw protocol tools return `{"ok":true,"value":…}`
or `{"ok":false,"dispatch":…, "error":…}`. An undefined script value is JSON `null`.

Reject target, session or endpoint overrides, `DOM.setFileInputFiles`, `DOM.getFileInfo`,
`Page.setDownloadBehavior`, `Page.disable` and `Runtime.disable`. Admit `Input.dispatchDragEvent`
only with validated drag data containing no files or file-bearing alternatives. Raw commands
cannot supply local paths to bypass the file policy. A dialog interrupting a command after send
reports `dispatch: "dispatched"` and `dialog_pending: true`, not permission to replay it. While a dialog is pending the only programming exception is an authorized
`Page.handleJavaScriptDialog` for that dialog.

A correlated `-32601` or `-32602` rejects that command before native dispatch. Other CDP error
responses report dispatched failure. A timeout, disconnect or cancellation after a possible send
reports `dispatch: "unknown"`. Preserve earlier steps even if the last command was rejected.
A protocol result alone cannot verify the application's business outcome. Inspect uncertain
mutations rather than replaying them.

## Human control

The Host controls one gate across every scope on a physical runtime. Gate closure and admission
to dispatch have one order. Once closure wins, queued automation stops before sending. If an
operation already dispatched, preserve its result or uncertainty and fence subsequent steps.

```mermaid
stateDiagram-v2
    [*] --> Automated
    Automated --> Draining: Close automation admission and expire observations
    Draining --> Human: Drain or fence in-flight work before viewer input
    Human --> Handback: Revoke viewer input
    Handback --> Automated: Advance epoch and reopen automation
    Automated --> Retired: Disconnect
    Draining --> Retired: Disconnect
    Human --> Retired: Disconnect
    Handback --> Retired: Disconnect
```

The default `HumanControlPolicy` returns immediately with `dispatch: "not_dispatched"`,
`verification: "unverified"`, `reason: "human_control"` and Host handback guidance. The Host
registers interest against `(thread_id, runtime_id, control_epoch)` and rechecks the gate so a
concurrent handback cannot be missed. Coalesce registrations and deliver one authorized notice
per key, including when handback just won. Hosts can also register directly via
`BrowserRuntime::register_handback_notice`: it returns the registered epoch, `AlreadyAvailable`
when automation is open, or `Retired` when the runtime cannot reopen. Retirement clears obsolete
interest. A notice invites
fresh observation; it does not resume the refused action.

### Per-call waiting

`wait_for_handback` opts into a finite wait. A waiting call holds no exclusive binding or page
slot. Other browsers continue independently.

```mermaid
stateDiagram-v2
    [*] --> Check
    Check --> Refused: Paused under default policy
    Check --> Waiting: Paused with time remaining
    Waiting --> Refused: Timeout or retirement
    Waiting --> Yielded: Accepted immediate steering
    Waiting --> Revalidate: Handback
    Check --> Revalidate: Gate open
    Revalidate --> Refused: Stale target or authority
    Revalidate --> Check: Paused again within original budget
    Revalidate --> Admitted: Current binding and gate verified
```

The first settled transition wins. Cancellation, scope retirement or timeout ends the wait
without dispatch. Accepted immediate steering yields `human_control_interrupted_by_steering`
without a retained execution; queued input leaves the wait intact. On handback recheck deadline,
cancellation, selection, target, references, permissions, approval and control epoch at dispatch.
A new pause never resets the original budget.

A read-only `browser_wait` checks admission and steering between polls under both policies.
Immediate steering ends the remaining wait with `reason: "steering"` and no further dispatch.
During an open Run, opt-in waits can emit `waiting`, `resumed` and `yielded` through the lossy
[human-control observation](15-ag-ui-stream-protocol-and-display.md). Delivery is independent
of gate transitions and Host notifications.

## Browser files

`BrowserFilePolicy` scopes download tracking and upload inputs. Report at most 100 download
records per owner bucket with an explicit `omitted` count. A record identifies browser-host
activity; it grants no Environment access.

- `browserHostPaths` is the default. Accept only absolute paths on the browser host, within
  Host-authorized file scope. Reject object references and Environment path substitution.
- `stagedObjects` requires explicit Host selection and a browser-host staging adapter. Accept
  authorized `owlagent-object://obj_*` references. The composing capability mediates
  [object access](12-memory-objects-and-media.md); the browser subsystem receives scoped file
  inputs only.

### Upload admission and lease lifetime

1. Bind review to the exact runtime generation, tab, document, origin, frame session and
   file-input node. Check source identity, count, size and disclosure to that origin. For
   objects, verify scoped read and cross-domain export rights, immutable digest and size from
   authorized metadata before approval or staging. Defer payload reads until authorization.
2. For staged inputs, verify the acquired bytes against that metadata and materialize them in a
   private, quota-bounded location under a Host-owned lease. On partial failure clean up all
   created files. Keep paths and lease secrets out of tool replies and history.
3. Immediately before `DOM.setFileInputFiles`, revalidate the same node, frame, tab, document,
   origin, source identity, current grants, review and human-control gate. Verify staged size
   and digest under the lease. Reject substitution, revocation or navigation before dispatch.
4. On verified non-dispatch release staged files promptly. Once selection may have occurred,
   retain the lease until confirmed consumption, explicit Host release or revocation, actual
   scope close or bounded TTL expiry. A CDP acknowledgement proves neither reading nor upload.
   Releasing a Run's borrow is not scope close. The staging owner records and retries failed
   cleanup independently of the page action.

## Live Desktop and overlays

`Agent::live(input, realtime_model)` prepares a [duplex Run](04-models-providers-and-output.md).
Pass the same adapter to `ModelBinding::from_realtime` in `RunBindings`. `LiveRunBuilder`
accepts dependencies, overrides, optional `.desktop(config)` and the session options
`output_mode`, `input_audio`, `input_transcription`, `truncation` and `reconnect`. Configure
these before `.host(bindings)` binds current Host authority and returns a `LiveSession`.
Input is little-endian mono PCM16 at 24 kHz for OpenAI and 16 or 24 kHz for Gemini Live.

The socket declaration supports role-free instructions and authorized direct function tools.
Only `EnvironmentContext` data is eligible; the Harness derives mount aliases from scoped grants,
not from contributed text. Other `ContextBlock` kinds, provider-native tools and between-turn
driver actions are incompatible. Graph-only capabilities, including Handoff, fail before Live
history processing regardless of the graph driver-actions setting. Manual image frames must meet
the bound media policy before send; desktop frames still use `offer_frame`. `ModelSettingsPatch` supports `max_output_tokens` on both
routes (1–4096 on OpenAI), and `temperature` from 0 through 2 only on Gemini Live. The
profile's output ceiling still applies. Reject other explicit request settings.

`guide` permits screen observation and guidance only. `control`
requires a current input grant for the selected Environment mount and display. Host-pushed
`offer_frame(jpeg, w, h)` content alone permits guidance; control also requires a trusted
association between the delivered frame and that exact native target. A Host starting in Guide
can opt into a stable input tool declaration with `with_control_capable(true)` and upgrade the
controller without opening a new socket. Each mutation still requires a current Control grant.
`yield_control` returns to Guide, advances the control epoch, drops queued input, and clears the
current overlay.

`subscribe_frames` observes the same JPEGs admitted for the model at up to one frame per second.
The latest-only channel identifies the overlay target, native display when known, image size,
and a monotonically increasing delivery sequence. The Host authorizes viewers; the channel
opens no additional screen stream and gives no input authority.

`Agent::resume_live(cut, realtime_model)` opens a fresh OpenAI Realtime or Gemini Live socket from an authorized
closed checkpoint. The initial text seed projects canonical history, including tool evidence,
compaction summaries and explicit interrupted-prefix markers. Unavailable media become text
notices, without changing the canonical source. Provider wire limits bound the seed suffix.

At 64 KiB of accumulated confirmed text and tool payloads, a bound compaction operator can
summarize a closed Live prefix while the socket continues serving. An applied summary and the
subsequent confirmed suffix seed the next reconnect without a provider resumption handle. The
canonical summary is also available at a successor checkpoint. A valid provider handle retains
its own session state. Closing a Live Run cancels any unfinished summary without waiting for it.

Live rounds span socket callbacks. `StepStarted` and `StepFinished` bracket a round, including
its declaration and manual response preparation. Bound toolsets and context use the same
read-only step view as ordinary requests. Live overlays are transient: they neither trigger
first-input memory recall nor consume between-step actions for an ordinary primary decision.
Bound FileMemory freezes the opening projection before connection and commits its cursor and
dependencies only after the socket opens. First-seen paths get immediate guards; rereads do not
refresh an existing guard during that Live session. Unresolved approvals produce a native failed
tool result, without suspending the session. A Live CodeAct runner is a sequential dispatch
barrier; graph responses require a runner to be a sole tool call.

### Frame and anchor

`open_screen_stream` captures at most one frame per second with a 1280-pixel longest edge and
change suppression. Check the optional Host `frame_delivery` guard on every send. Track the last
frame confirmed delivered on the current share and stream. Captured, skipped, rejected or
uncertain frames cannot replace that basis. Gemini Live has no per-frame provider ACK. For a
protected frame, the adapter confirms transport delivery on a successful guarded socket flush
or a covering session-resumption update. This does not prove provider processing or model
attention. A delivery gap that makes the current basis
ambiguous suspends input until a fresh verified frame arrives.

A response captures its control epoch, optional native share and optional confirmed frame basis.
Only `observation_id = "live"` requires that frame basis. Obtain a `computer.observe` anchor on
demand and match the current share, stream, mount execution, display, acknowledged encoded
size and control epoch. A Host-native frame also matches the anchor's native origin and extent.
An Envd ESF1 frame binds the reader's original Session and display to the active stream and its
acknowledged JPEG size. ESF1 has no per-frame native origin or extent; the daemon checks the
native layout retained by `computer.observe` immediately before input. Equal image sizes alone
never authorize a share. Reuse a live anchor for at most 90 seconds while its provider and
captured basis remain current. Reject missing or conflicting evidence before dispatch.

Each `normalized_1000` axis accepts integers from 0 through 1000. Map `v` into an image axis of
positive `size` as `min(size - 1, floor(v * size / 1000))`. Reject out-of-range input. The
[computer surface](09-environments-and-operations.md) applies the native geometry mapping.

### Input and overlays

The [same atomic Computer tools](09-environments-and-operations.md#computer-clipboard-and-accessibility)
use `normalized_1000` in Live. Native calls bind the captured share; an explicit alias must
match it. A Run-local observation can supply coordinates without borrowing a new Live basis.
Keyboard and clipboard calls need a share but no frame. Guide admits only reads and overlay.

Control mutations on the same target enter a FIFO. Each dispatch rechecks authority, execution,
control epoch and any required basis at the provider's send boundary. Barge-in, `yield_control`,
pause, share change or close revokes queued work, invalidates anchors and clears the overlay.
A transport drop and its reconnect each advance the control epoch, clear overlays and invalidate
prior frame delivery. Require a new verified first frame before restarting mutations. If provider
state is not restored, atomically downgrade Control to Guide and notify mode observers. A tool
result whose delivery cannot be confirmed remains an unsettled delivery observation, separate
from its local tool settlement; subsequent rounds do not replay it.

Calls revoked before dispatch report `NotDispatched`; the original owner settles already sent
calls. Success requires a successful receipt, executed effect and confirmed input cleanup.
Partial, unknown and incomplete cleanup freeze new mutations until `reconcile_input()` settles
the original input. Recapture the control epoch and any required observation before reuse.

The prepared Live surface exposes `overlay_set` for up to 16 boxes, ellipses, arrows, points or labels
in `normalized_1000` coordinates. Publish full snapshots, including an empty clear, with a
monotonic revision per share generation and a client-local TTL (default three seconds). Ignore
older revisions and stale targets, including updates that arrive after a newer clear. A viewer
drops expired overlays and clears on share change. A Guide overlay can use a Host-pushed
share without a native mount or a frame. Direct and CodeAct overlay updates use the same
registration and epoch fence. A direct overlay result is transient, outside canonical history;
overlays do not modify desktop pixels or `HarnessState`.

## Conformance vectors

1. **Catalog.** Omit the catalog, bind an empty one and bind two keys without a default. Check
   preparation, offered tools and selection separately. A missing selector opens no source.
2. **Activation.** Cancel one of two waiters during acquisition. The other receives the single
   verified connection. An Envd approval timeout fails readiness without a handback wait.
3. **Stale references.** Change attempts, replace a runtime and switch reference owners on a
   shared page. Every stale handle fails before dispatch, including an old tab on a new socket.
4. **Tab cleanup.** Pause during tab creation. Reconcile the late target, close it with its
   owner and preserve borrowed user pages. A lost target never redirects a queued action.
5. **Gate race.** Register two refusals while handback wins. Deliver one notice. Interrupt a
   finite wait by immediate steering while another browser progresses. No action is replayed.
6. **Input evidence.** Reject the second click after the first dispatch and fail key release.
   Preserve the first effect and cleanup failure. A page command cannot inject a file payload.
7. **Upload.** Navigate during staging and reclaim the unused lease. Lose a selection reply on
   another upload. Its files survive Run exit until the owning scope or lease releases them.
8. **Inline child.** Delegate a separate scope on a shared page. Child navigation expires parent
   references but preserves the original cleanup owner and child observation provenance.
9. **Live control.** Reject input from an unbound pushed frame or a same-size replacement display.
   Interrupt one dispatched input and fence the next queued call. Preserve settlement and cleanup
   evidence from the dispatched input. A delayed old overlay cannot undo the clear.
