# 11. Multi-Browser and Live Desktop

## Design Position

OwlAgent treats Multi-Browser automation and Live Desktop control as native, feature-gated runtime surfaces inside `owlagent-harness` (`browser` and `realtime` features). Internally, the Chromium CDP runtime, tab-ownership backend, and human-control gate stay cleanly isolated from Agent composition, model adapters, and storage layers. An embedding Host can therefore hold and manage long-lived Chromium connections, tab scopes, and viewer handoffs across multiple Runs while `BrowserUseCapability` binds Run-local tools, non-reusable short handles, and dynamic context projection for each Run.

When both `browser` and `envd` features are enabled, `owlagent-harness` bridges `owlagent-envd-client`'s `a13n.cdp.v1` reverse-WebSocket tunnel into the same message-oriented `CdpTransport` contract used for direct loopback CDP connections. Neither browser scopes nor Live Desktop sessions are durable continuation state: a Run borrows Host-authorized sources, discards volatile handles on teardown, and never installs, launches, or destroys a browser process implicitly.

## Ownership and Boundaries

| Concern                                                                                             | Owner                                                |
| --------------------------------------------------------------------------------------------------- | ---------------------------------------------------- |
| Browser provisioning, profile lifetime, network isolation, CDP transport trust, viewer authority    | Host                                                 |
| `a13n.cdp.v1` reverse-WebSocket framing, slot fence, local browser attach/launch, managed stop      | `owlagent-envd-client` and Envd daemon               |
| CDP connection, explicit target/frame sessions, page operations, protocol framing                   | Internal Chromium CDP runtime (`browser` module)     |
| `owned` / `global` tab access, exclusive cleanup ownership, popup ancestry, human-control gate      | `BrowserBackend` / `BrowserScope`                    |
| Lazy `BrowserSource::ensure_ready()`, catalog routing, `(scope, epoch)` short refs, tool projection | `BrowserUseCapability`                               |
| Live screen capture, `normalized_1000` mapping, `live` anchor lifecycle, and `OverlayCapability`    | Live Desktop controller (`realtime` + `environment`) |
| Transient human-control and desktop overlay projection to AG-UI 1.0                                 | `owlagent-stream-protocol`                           |

## Multi-Browser Catalog and Lazy Readiness

`BrowserUseCapability` is a compile-time code-first Capability defined under [SDK Composition and Capabilities](02-sdk-composition-and-capabilities.md). Supplying browser bindings in `RunBindings` without installing `BrowserUseCapability`, or installing `BrowserUseCapability` without valid bindings, fails Run preparation before any model or transport work. OwlAgent exposes no legacy single-backend compatibility path: every Run receives a typed `BrowserCatalog` carrying an ordered set of `BrowserBinding` entries and an optional explicit `default_browser` key.

| Entry count | `default_browser` omitted          | `default_browser` supplied                                |
| ----------- | ---------------------------------- | --------------------------------------------------------- |
| `0`         | Empty catalog; no browser tools    | Invalid; fails preparation                                |
| `1`         | Sole binding is the default        | Must match the sole binding key                           |
| `> 1`       | No default; every call names `key` | Must match an existing key; used when `browser` is absent |

Catalog order never selects authority when multiple browsers are bound. Each `BrowserBinding` declares:

- a unique non-empty opaque `key` (routing selector exposed to the model);
- a `BrowserSource` implementing lazy single-flight readiness;
- an optional `supported_tools` subset limiting which of the twelve browser tools that binding accepts;
- a `HumanControlPolicy` governing admission while a human controls the browser;
- an explicit `BrowserFilePolicy` governing file uploads and tracked downloads.

The exposed toolset is the intersection of the Capability's `enabled_tools` with the union of `supported_tools` across active bindings (`resize` additionally requires viewport-resize support on at least one binding). Calling an unknown key or a tool unsupported by the selected binding fails before dispatch without touching any browser runtime.

```mermaid
flowchart LR
    Run["RunBindings (BrowserCatalog)"] --> Source["BrowserSource::ensure_ready()"]
    Source -->|single-flight per physical runtime| Runtime["Chromium CDP Runtime"]
    Runtime --> ScopeA["BrowserScope (owned)"]
    Runtime --> ScopeB["BrowserScope (global)"]
    Envd["owlagent-envd-client (a13n.cdp.v1)"] -.->|CdpTransport adapter| Runtime
```

`BrowserSource::ensure_ready()` activates a browser lazily on first actual browser tool use, matching the readiness discipline of [Environments and Operations](09-environments-and-operations.md):

1. Registration, tool schema construction, dynamic context projection, and checkpoint export perform zero browser I/O and never invoke `ensure_ready()`.
2. Concurrent first uses targeting the same physical runtime share one single-flight readiness transition. Cancelling one waiter does not abort readiness required by other admitted waiters.
3. Envd attach approval waits (such as the daemon's 120-second `awaiting_approval` window specified in [Execution Providers and EIP Client](10-execution-providers-and-eip-client.md)) belong strictly to preparation, not human takeover. Expiry or HTTP 403 rejection fails preparation cleanly without entering human-control handback.
4. A Run finishing without calling a browser tool leaves all bound browser sources unactivated.
5. A failed or cancelled readiness attempt stays failed for that binding incarnation; retrying requires explicit Host binding replacement or a new Run.

### Dynamic Browser Context Projection

At each eligible model-request boundary, `BrowserUseCapability` projects a bounded trusted dynamic context block listing every bound browser's `key`, `default` flag, `tab_access` mode (`owned` or `global`), effective supported tool keys, and readiness state (`unchecked`, `connected`, `human_control`, or `disconnected`). The projection never includes CDP URLs, tunnel tokens, browser profile paths, native target IDs, or Host credentials. When multiple browsers are bound, guidance lists active keys, identifies any explicit default, and states that handles belong strictly to the binding and epoch that issued them.

## Physical Runtime, Tab Ownership, and Lifecycle

One Chromium runtime coordinates target ownership across every scope sharing a browser process. Tab access (`owned` vs `global`) is an admission policy independent of cleanup ownership and shared profile state: neither mode isolates cookies, storage, extensions, or logged-in accounts.

| Access mode       | Visible and actionable targets                                          | Existing-page attachment            | Scope close               |
| ----------------- | ----------------------------------------------------------------------- | ----------------------------------- | ------------------------- |
| `owned` (default) | Owned page targets and popups with owned opener ancestry                | Claims the exact target exclusively | Closes owned targets only |
| `global`          | All live page targets on the runtime, including user and sibling scopes | Borrows the target without claiming | Closes owned targets only |

Ownership, placement, and concurrency invariants:

1. **Exclusive cleanup ownership:** Every live target has at most one cleanup owner across all scopes on a runtime. Global listing and selection never claim a tab; explicit `browser_tabs(action="close")` may close any accessible tab, while lifecycle cleanup closes owned targets only.
2. **Popup and creation ancestry:** Tabs created via `browser_tabs(action="new")` belong to the creating scope regardless of access mode. Popups inherit their opener's exact ownership ancestry; a new-tab command issued from a borrowed page creates an independent target owned by the caller rather than inheriting the borrowed page's owner.
3. **Exact reconciliation:** Reconciliation uses exact CDP target IDs and opener ancestry; it never adopts tabs by matching title, URL, or native window grouping.
4. **Placement and selection:** `thread_window` keeps sibling owned tabs in an owned native window; `target_only` claims only the returned target without requiring window grouping (resizing in `target_only` requires verified exclusive window ownership and otherwise returns `unsupported`). Each binding tracks its own logical selection without following foreground OS window focus. A durable Host may set `fallback_selection = false` or call `clear_selection()` so target loss clears selection instead of falling back to another owned tab.
5. **Per-page serialization and cross-page concurrency:** Operations serialize within a binding and on each shared Page, rechecking admission when the operation reaches its dispatch turn. Independent pages on the same or different browsers execute concurrently. Switching the active `reference_owner` on a shared Page invalidates that Page's element and screenshot references and forces fresh observation by the incoming owner.
6. **Independent lifecycle boundaries:**
   - Run completion discards Run-local short handles and leaves borrowed scopes, connections, and browser processes alive.
   - Scope retirement revokes admission and wakes handback waiters without closing tabs.
   - Scope close retires admission, drains other bindings' operations on owned pages, reconciles target membership, and closes owned tabs only (failed cleanup remains retryable).
   - If cancellation or human takeover interrupts `browser_tabs(action="new")`, any late-created target remains registered as owned for cleanup rather than leaking orphaned.
   - Runtime disconnect retires attached scopes, settles in-flight CDP calls as `unknown`, invalidates observations, and closes the CDP client while leaving the browser process alive.

## Non-Reusable Short Handles and Tool Surface

Short handles for elements, tabs, and screenshots (`e...`, `t...`, `s...`) are scoped strictly to `(scope, epoch)` and **never wrap back to `1`** across `ModelAttempt` retries, epoch advances, or fresh observations. A handle issued for one browser binding or epoch can never alias a node, tab, or screenshot in another binding, attempt, or epoch.

| Tool                 | Contract and invalidation behavior                                                                                                                                         |
| -------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `browser_observe`    | Bounded accessibility/DOM tree with roles, names, states, values (passwords redacted), frame context, viewport CSS size, and `(scope, epoch)` element handles.             |
| `browser_read`       | Reads rendered `text`, `links`, `tables`, or `forms` from a frame or referenced subtree with continuation offsets; preserves existing actionable handles; no HTTP fetch.   |
| `browser_navigate`   | Performs `goto`, `back`, `forward`, or `reload` (deadline <= 60 s); reports dispatch, load verification, and final URL/title; invalidates element and screenshot handles.  |
| `browser_act`        | One discriminated action (`click`, `fill`, `type`, `press`, `hover`, `check`, `select`, `scroll`) by handle, unique semantic locator, or one-shot visual screenshot ref.   |
| `browser_wait`       | Waits for element visibility/state, rendered text, URL substring, or load readiness; polls admission and steering between iterations; does not revoke existing handles.    |
| `browser_tabs`       | Lists, creates, selects, or closes accessible tabs using `(scope, epoch)` tab handles; non-list mutations invalidate element and screenshot handles.                       |
| `browser_files`      | Lists tracked downloads (100 records per owner bucket with explicit `omitted` overflow count) or sets a file-input node under the binding's `BrowserFilePolicy`.           |
| `browser_dialog`     | Inspects, accepts, or dismisses a pending JS `alert`/`confirm`/`prompt`; `accept`/`dismiss` invalidates element handles.                                                   |
| `browser_js`         | Evaluates a JS expression in the selected page's main world (10 s sync renderer cap, 15 s CDP transport deadline), awaits Promises, returns JSON only; expires all refs.   |
| `browser_cdp`        | Sends one allowlisted page-session CDP command and returns its protocol JSON result without semantic verification; expires all refs.                                       |
| `browser_screenshot` | Captures JPEG of viewport, viewport clip (`visual_action: true`, one-shot handle), or full page (`visual_action: false`, observation-only); preserves element handles.     |
| `browser_resize`     | Resizes the native Chromium window in CSS pixels (`320..=3840` by `320..=2160`) without device-metrics emulation; returns `ok`, `clamped`, `cannot_fit`, or `unsupported`. |

### Handle, Action, and Page Programming Invariants

1. **Pre-dispatch handle misses:** A missing, expired, or cross-binding handle returns `dispatch: "not_dispatched"`, `verification: "unverified"`, and `reason: "reference_unavailable" | "screenshot_unavailable" | "tab_unavailable"` without spending a tool retry or invalidating unrelated handles.
2. **Invalidation boundaries:** Main-frame navigation, tab selection/close, `browser_js`, `browser_cdp`, human control, `BrowserRuntimeChanged`, and native window resize invalidate affected element and screenshot handles. Subframe navigation invalidates only that frame and its descendants. Actionable screenshots expire immediately after any intervening action, navigation, tab change, resize, handback, or newer capture, and carry geometry metadata protected from slicing or rotation by [Memory, Objects, and Media](12-memory-objects-and-media.md).
3. **Action guarantees:** Pointer actions verify visibility, hit-testing, and target identity before dispatch (including between double-click events). Keyboard actions verify focus and editability and release held modifier keys even when a release fails. Visual actions map normalized `(0..=1)` coordinates through the screenshot's CSS clip and viewport independently of device pixel ratio.
4. **Page programming (`browser_js` / `browser_cdp`):** `browser_cdp` fixes the envelope to the selected page session and permits only `Accessibility`, `Animation`, `CSS`, `DOM`, `DOMDebugger`, `DOMSnapshot`, `Debugger`, `Emulation`, `Input`, `Log`, `Network`, `Overlay`, `Page`, `Performance`, and `Runtime`, explicitly rejecting `DOM.setFileInputFiles`, `DOM.getFileInfo`, `Input.dispatchDragEvent` with non-empty files, `Page.setDownloadBehavior`, `Page.disable`, and `Runtime.disable`. A JS dialog opened during `browser_js` or `browser_cdp` yields a known dispatched interruption; while a dialog is pending, programming commands reject pre-dispatch except `Page.handleJavaScriptDialog`.
5. **Approval across Runs:** Because volatile handles never survive a suspended Run and semantic locators cannot prove target identity across an out-of-band pause, approval-gated browser mutations SHOULD use inline Host approval handlers defined in [Tools, Permissions, and Deferred Calls](05-tools-permissions-and-deferred.md). If a browser mutation resumes across a suspended Run with stale handles, it fails before dispatch as `not_dispatched` and directs the model to re-observe.

## Human Control Handoff and Steering

When a Host activates human control on a browser runtime, it gates all new automation calls on every scope sharing that browser, drains or fences in-flight operations per Host policy, invalidates observations, and revokes viewer input before reopening automation.

```mermaid
stateDiagram-v2
    [*] --> Automated
    Automated --> HumanPaused: Host pauses browser runtime
    HumanPaused --> NotDispatchedReturn: Default policy (immediate non-blocking)
    HumanPaused --> HandbackWaiting: Opt-in finite wait without reserving page execution
    HandbackWaiting --> SteeringReleased: Immediate Steering arrives
    HandbackWaiting --> Automated: Host hands back before deadline
    HandbackWaiting --> NotDispatchedReturn: Wait deadline expires
    NotDispatchedReturn --> Automated: Host hands back + coalesced notice
    SteeringReleased --> HumanPaused: Browser stays paused for human
```

`HumanControlPolicy` supports two explicit modes:

1. **Non-blocking receipt (default):** Any browser call encountering an active human-control gate returns immediately before dispatch with `dispatch: "not_dispatched"`, `verification: "unverified"`, `reason: "human_control"` (`NotDispatched(human_control)`), and Host-provided handback guidance. When the human finishes, the Host delivers one coalesced `(thread_id, runtime_id, control_epoch)` handback notice rather than keeping a tool call or worker slot parked.
2. **Opt-in finite wait (`wait_for_handback`):** A Host may explicitly opt into bounded inline waiting (for example, in single-user local embeddings). While waiting:
   - the waiter reserves no exclusive page or binding execution slot and never stalls operations on unrelated browsers;
   - Accepted Immediate Steering interrupts the wait; queued steering does not. The interruption settles the wait, returning `dispatch: "not_dispatched"`, `verification: "unverified"`, `reason: "human_control_interrupted_by_steering"` without creating a retained background execution;
   - during an open Run only, Harness mirrors transient `owlagent.browser.human_control` observations (`waiting`, `resumed`, `yielded`) onto the lossy stream lane in [AG-UI Stream Protocol and Display](15-ag-ui-stream-protocol-and-display.md). These observations never grant viewer or automation authority.

Read-only `browser_wait` polls check admission and steering between iterations under both modes, releasing early on Immediate Steering (`reason: "steering"`, `dispatch: "not_dispatched"`).

## File Upload Security Boundary

`BrowserFilePolicy` strictly separates browser-host filesystems from `ObjectStore`:

| Policy mode        | Availability         | Contract                                                                                                                   |
| ------------------ | -------------------- | -------------------------------------------------------------------------------------------------------------------------- |
| `browserHostPaths` | Default              | `browser_files(upload)` accepts only Host-authorized absolute browser-host paths; `ObjectRef` values are rejected.         |
| `stagedObjects`    | Explicit Host opt-in | Requires a Host-supplied browser-host staging adapter; stages authorized `owlagent-object://obj_*` inputs into temp files. |

`stagedObjects` is disabled by default and never turns `ObjectStore` into an ambient write channel onto the browser host. When explicitly enabled, every staged upload MUST satisfy this four-step contract:

1. **Pre-approval verification:** Validate source `ObjectStore` read permission, cross-domain export policy, target runtime/tab/frame/origin and file-input node identity, plus object digest and size bounds **before** approval completion or staging I/O.
2. **Private staging:** Materialize verified bytes into a private, quota-bounded temporary location owned by the Host's browser-host staging adapter.
3. **Post-materialization re-verification:** Re-verify live page identity, origin, frame session, and human-control gate **after** materialization and immediately before `DOM.setFileInputFiles`.
4. **Lease retention:** Hold a private temporary file lease until confirmed upload completion, explicit Host release/revocation, scope teardown, or bounded TTL expiry. **Never** delete the staged file immediately after `DOM.setFileInputFiles` returns, because CDP file selection does not prove the web page has read or submitted the file.

## Inline Subagent Browser Isolation

Inline subagents never inherit parent browser bindings implicitly. When a Host explicitly delegates browser access to an inline child, Harness allocates a distinct `BrowserScope` and `reference_owner` on the shared physical runtime:

1. The child uses its own reference owner. A child action on a shared page invalidates affected parent handles under the same page invalidation rules.
2. Delegation never double-claims an already-owned tab or downgrades the parent's cleanup ownership of parent-owned tabs.
3. Child browser tool calls, `owlagent.tool_images`, and transient `owlagent.browser.human_control` observations carry `subagentRunId` on the parent AG-UI stream.

## Live Desktop and Overlay Control

`ExecutableAgent::live()` pairs a duplex `RealtimeSession` ([Models, Providers, and Output](04-models-providers-and-output.md)) with an optional `LiveDesktopConfig` for continuous screen observation and desktop control over a bound Environment mount or Host-pushed JPEG frames.

| Surface                 | Contract                                                                                                                                           |
| ----------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------- |
| `LiveDesktopConfig`     | Selects `guide` (observe-only) or `control` (authorized mutations) over an Environment mount/display or Host-pushed `offer_frame(jpeg, w, h)`.     |
| Screen streaming        | `open_screen_stream` caps capture at 1 fps and 1280 px longest edge with diff-skipping; optional Host `frame_delivery` guard gates each send.      |
| `normalized_1000` space | Live Desktop enforces integer `0..=1000` coordinates mapped via referenced observation geometry (`min(size - 1, v * size / 1000)`); OOB rejects.   |
| `observation_id="live"` | Resolves an on-demand `computer.observe` anchor matching delivered frame dimensions (reused <= 90 s); dimension mismatch fails `stale_mount`.      |
| `computer_batch`        | Runs 1..=8 ordered steps pinned to one `(share, control_epoch, mount_execution, mode, geometry)`, rechecking epochs before every native step.      |
| `OverlayCapability`     | Exposes `overlay_set` (boxes, ellipses, arrows, points, labels in `normalized_1000`, <= 16 items, default 3 s TTL) via `owlagent.desktop.overlay`. |

Barge-in, `yield_control`, `pause`, share reconfiguration, or session close immediately revokes queued control steps (reporting `completed_steps` and `stopped_before_step` without rolling back already-dispatched input) and clears the active overlay. Overlays never enter desktop pixels or durable `HarnessState`.

## Failure Semantics and Compatibility

| Condition                                                     | Required outcome                                                                                     |
| ------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------- |
| Restrictive `RunConfiguration.allowed_hosts` with browser     | Fails Run preparation (`browser_host_policy_unavailable`); network isolation belongs to browser host |
| Missing `default_browser` with `> 1` bindings and omitted key | Fails pre-dispatch without triggering `ensure_ready()`                                               |
| Stale or cross-binding `(scope, epoch)` handle                | Returns `not_dispatched` (`reference_unavailable` / `screenshot_unavailable` / `tab_unavailable`)    |
| CDP `-32601` (method not found) or `-32602` (invalid params)  | Known pre-dispatch rejection (`dispatch: "not_dispatched"`)                                          |
| Other CDP error response                                      | Completed dispatched failure (`dispatch: "dispatched"`); earlier page effects may remain             |
| CDP timeout, disconnect, or cancellation after dispatch       | Settles as `dispatch: "unknown"`; never automatically replayed                                       |
| Envd `awaiting_approval` timeout or 403 rejection             | Preparation failure; never enters human-control handback                                             |

## Conformance Vectors

1. **Ambiguous Multi-Browser Default:** Bind two `BrowserSource` entries without `default_browser`; verify a call omitting `browser` fails before `ensure_ready()` runs on either source.
2. **Single-Flight Lazy Readiness & Waiter Cancel:** Issue two concurrent first calls to browser `A` while `ensure_ready()` blocks; cancel waiter 1 and verify waiter 2 still receives the ready runtime with only one connection opened.
3. **Non-Reusable `(scope, epoch)` Handles:** Observe handles in epoch 1, advance epoch via `BrowserRuntimeChanged` or retry, observe again, and verify epoch 1 handles return `not_dispatched` (`reference_unavailable`) and epoch 2 handles never reuse epoch 1 identifiers.
4. **Human-Control Default vs Steering-Interruptible Wait:** Under default policy, pause browser `A` and verify immediate `not_dispatched` (`human_control`) plus coalesced handback notice on resume; under opt-in wait mode, send Immediate Steering while waiting and verify immediate `human_control_interrupted_by_steering`, no exclusive page or binding execution slot is held during the wait, and browser `B` is unaffected.
5. **Interrupted `browser_tabs(new)` Cleanup:** Cancel or pause while `browser_tabs(new)` is in flight and late-creates a target; verify scope close still closes that owned target while preserving all `global` user tabs.
6. **Staged Upload Lease Safety:** Enable `stagedObjects`, verify pre-approval digest/origin/gate checks and post-materialization re-verification, and confirm the temp file remains readable after `DOM.setFileInputFiles` until explicit lease release or expiry.
7. **Inline Subagent Scope Isolation:** Share one runtime between parent and inline child via distinct scopes; have child navigate a shared tab and verify parent's subsequent handle-based `browser_act` fails stale without dispatching.
8. **Live Desktop Barge-In Fence:** Start a 4-step `computer_batch` under `control` mode, trigger barge-in after step 1 dispatches, and verify step 2 does not dispatch and active overlay clears.
