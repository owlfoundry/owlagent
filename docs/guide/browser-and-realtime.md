---
title: Embed scoped browser tools, desktop control, and realtime voice
description: Connect browser tabs and mounted desktops to OwlAgent; drive a duplex session from a Rust Host.
---

# Browser, Computer Use, and Live Desktop

Use browser tools for page-level actions and Computer Use for a native desktop. Add a realtime session when the user wants to speak to the agent while sharing a screen. Enable `browser` for CDP, `envd-client` for an Envd source, `realtime` for voice and Live Desktop, and `codeact` only for script callbacks. The Host chooses targets and grants; the Harness applies those grants on each tool use.

## Bind authorized browser tabs

A `BrowserRuntime` owns a Host-supplied CDP connection source. A `BrowserScope` selects the tabs and lifetime an Agent can use within that runtime. Bind the scope to a catalog key with `BrowserBinding`; one key becomes the default automatically, while multiple bindings can use an explicit default or `browser` argument.

The example assigns authorized tab IDs to the `review` browser and enables a bounded wait during human takeover. Register the capability on the Agent you plan to run with those bindings.

```rust
use owlagent::harness::{
    browser::{
        BrowserBinding, BrowserCatalog, BrowserError, BrowserRuntime, BrowserScope, BrowserSource,
        HumanControlPolicy, TabAccess,
    },
    capability::browser::BrowserCapability,
};
use owlagent::{Agent, RunBindings};
use std::{sync::Arc, time::Duration};

fn browser_agent() -> Result<Agent, owlagent::BuildError> {
    Agent::builder("browser-review")
        .capability(BrowserCapability::default())
        .build()
}

fn bind_browser<'a>(
    bindings: RunBindings<'a>,
    source: Arc<dyn BrowserSource>,
    tabs: Vec<String>,
) -> Result<(RunBindings<'a>, Arc<BrowserRuntime>, Arc<BrowserScope>), BrowserError> {
    let runtime = BrowserRuntime::new(source);
    let scope = BrowserScope::new(runtime.clone(), TabAccess::Owned, tabs);
    let mut review = BrowserBinding::new("review", scope.clone());
    review.human_control = HumanControlPolicy {
        max_wait: Some(Duration::from_secs(30)),
        ..Default::default()
    };
    let catalog = BrowserCatalog::new(vec![review], Some("review".into()))?;
    Ok((bindings.with_browsers(catalog), runtime, scope))
}
```

Start with `browser_tabs` and `browser_observe`, then act with an element from the selected tab's current observation. Give each session an isolation boundary appropriate to the service, and keep browser scope and desktop grants separate. Retain the returned `Arc<BrowserScope>`. At session retirement, call `scope.close().await` to close owned tabs. On failure keep the handle and retry cleanup.

### Dialogs, script envelopes, CDP profile, and tab invalidation

- **JavaScript dialogs (`browser_dialog`):** Pending dialogs report a bounded single-line summary, and `browser_dialog` with `action: "inspect"` returns full details. Both apply local approval and recheck exact dialog identity before disclosing contents.
- **Explicit script and protocol envelopes:** `browser_js` and `browser_cdp` return `{"ok": true, "value": ...}` (mapping an undefined JavaScript result to JSON `null`) or `{"ok": false, "dispatch": ..., "error": ...}`. When a dialog opens and interrupts a command after send, the failure reports `dispatch: "dispatched"` and `dialog_pending: true`.
- **15-domain `browser_cdp` allowlist:** Raw CDP commands are restricted to `Accessibility`, `Animation`, `CSS`, `DOM`, `DOMDebugger`, `DOMSnapshot`, `Debugger`, `Emulation`, `Input`, `Log`, `Network`, `Overlay`, `Page`, `Performance`, and `Runtime`. Target/session overrides and file-bypass or disable methods (`DOM.setFileInputFiles`, `DOM.getFileInfo`, `Page.setDownloadBehavior`, `Page.disable`, `Runtime.disable`) are rejected.
- **Recoverable tab invalidation:** If the selected tab closes or detaches, the page selection transitions to a recoverable `Invalidated` state. Call `browser_tabs` to select or open a live tab, then call `browser_observe` before issuing new actions.

For a remote browser, combine `browser` and `envd-client`. Adapt the authorized Device's browser slot using `EnvdBrowserSource::new`; the source opens the CDP tunnel on demand. For human assistance, wait for `runtime.takeover().await` to drain existing actions before granting viewer input. Revoke viewer input before calling `handback()`, then observe the page again. A tool may set `wait_for_handback: true` when the binding permits a bounded wait.

```rust
use owlagent::{
    envd_client::tunnel::BrowserSlot,
    harness::browser::{BrowserError, BrowserRuntime, BrowserSource, EnvdBrowserSource},
};
use std::{future::Future, sync::Arc};

fn envd_browser(slot: BrowserSlot) -> Arc<dyn BrowserSource> {
    Arc::new(EnvdBrowserSource::new(slot, None))
}

async fn handoff(
    runtime: &BrowserRuntime,
    viewer_session: impl Future<Output = ()>,
) -> Result<(), BrowserError> {
    runtime.takeover().await?;
    // This Host callback grants input, waits for the user, and revokes input.
    viewer_session.await;
    runtime.handback()
}
```

## Use atomic Computer tools

Register `ComputerCapability` and bind a [mount catalog](./environments) with `with_mounts`. The provider's negotiated capabilities, the mount ceiling, and current grants determine the available tools. A Run can expose just desktop tools. In a catalog with several visible mounts and no default, choose the alias before requesting an observation.

| Task               | Tools and workflow                                                                                                                                            |
| ------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Inspect or capture | `computer_describe` identifies the desktop, `computer_observe` captures it, and `computer_zoom` inspects an area of an observation.                           |
| Pointer actions    | `computer_click`, `computer_move`, `computer_drag`, `computer_scroll` consume a current `observation_id`. Ordinary desktop coordinates use pixels by default. |
| Keyboard           | `computer_type_text` and `computer_press_keys` use the selected mount's input grant.                                                                          |
| Clipboard          | `computer_read_clipboard` and `computer_write_clipboard` use distinct grants.                                                                                 |
| Accessibility      | `computer_accessibility_*` reads the native accessibility tree; `computer_ax`, `computer_uia`, and `computer_atspi` expose platform actions where supported.  |

For a click, first call `computer_observe` and identify the target in the image. Use its `observation_id` and pixel coordinates for `computer_click`. If the window or display geometry changes, capture a new observation before acting. For accessibility mutations, set `readback: true` and grant the corresponding inspect action when you need to confirm the visible change.

### Recover a remote desktop operation

`EnvdEnvironmentSource` opens the authorized EIP v1 Device and Session. If a carrier disconnects after dispatch, reattach the original Session using the original recovery evidence and `Acquire::Exact`, then query that operation on the original source. Use the returned receipt to decide what follow-up is safe. After independently completing and confirming native input cleanup, acknowledge the terminal receipt to retire the lookup record.

```rust
use owlagent::harness::environment::{Result, envd::EnvdEnvironmentSource};
use owlagent::{
    core::OperationId,
    envd_client::{protocol::Receipt, session::ReadySession},
};

async fn lookup(
    source: &EnvdEnvironmentSource,
    session: &ReadySession,
    operation: &OperationId,
) -> Result<Receipt> {
    source.reconcile_computer_receipt(session, operation).await
}
fn retire_after_verified_cleanup(
    source: &EnvdEnvironmentSource,
    session: &ReadySession,
    terminal: &Receipt,
) -> Result<()> {
    source.acknowledge_computer_cleanup(session, terminal)
}
```

## Drive a live voice and desktop session

Bind `OpenAiRealtime` or `GoogleRealtime` to an authorized endpoint and duplex profile. Pass the same `Arc` to `ModelBinding::from_realtime` and `agent.live(input, model)`. For an authorized closed checkpoint, use `agent.resume_live(cut, model)` with successor bindings. A realtime-only binding cannot serve `agent.run(...)`.

Set `output_mode`, `input_audio`, `input_transcription`, `truncation` and `reconnect` on `LiveRunBuilder` before `.host(bindings)`. Add `.desktop(config)` only when sharing a desktop. Keep polling the `LiveSession` in one task while another uses its cloned `LiveHandle` for input, interruption and close.

| Mode                   | Setup                                                                     | What the user gets                                                                |
| ---------------------- | ------------------------------------------------------------------------- | --------------------------------------------------------------------------------- |
| `DesktopMode::Guide`   | Host-pushed JPEG or an authorized native share; frames are optional       | Visual guidance and overlays; native reads depend on the share's grants           |
| `DesktopMode::Control` | `ComputerCapability` plus `native_share(DesktopShare, Arc<DesktopGrant>)` | Native control with a separate per-action input grant and verified frame geometry |

A `DesktopShare` names the exact mount incarnation and display. The grant covers that share and one action at a time. To push JPEG from your own capture pipeline, call `offer_frame` with its actual dimensions. `true` means the frame queued locally; for Control use a delivered native observation as the coordinate basis.

```rust
use bytes::Bytes;
use owlagent::{
    Agent, CancellationToken, LiveDesktopConfig, LiveHandle, LiveSession, ModelBinding,
    OutputMode, RealtimeAudioFormat, RealtimeInput, RealtimeModel, RealtimeTruncation,
    ReconnectPolicy, RunAuthority, RunBindings, RunIdentity, RunInput, RunResult, SafeFailure,
    harness::{checkpoint::RestoreRequest, realtime::DesktopError, run::StreamTruncated},
};
use std::sync::Arc;

fn start_session(
    agent: &Agent,
    identity: RunIdentity,
    authority: Arc<RunAuthority>,
    input: RunInput,
    model: Arc<dyn RealtimeModel>,
    config: LiveDesktopConfig,
) -> (LiveSession<String>, LiveHandle) {
    let bindings = RunBindings::new(
        identity, ModelBinding::from_realtime(model.clone()), authority, CancellationToken::new(),
    );
    let session = agent.live(input, model)
        .output_mode(OutputMode::Audio)
        .input_audio(RealtimeAudioFormat::Pcm16Mono { sample_rate_hz: 24_000 })
        .input_transcription(false)
        .truncation(RealtimeTruncation::Auto)
        .reconnect(ReconnectPolicy::default())
        .desktop(config)
        .host(bindings);
    let handle = session.handle();
    (session, handle)
}
fn resume_session(
    agent: &Agent,
    cut: RestoreRequest,
    model: Arc<dyn RealtimeModel>,
    successor: RunBindings<'_>,
) -> LiveSession<String> {
    agent.resume_live(cut, model).output_mode(OutputMode::Text).host(successor)
}
async fn drive(session: LiveSession<String>) -> Result<RunResult<String>, StreamTruncated> {
    session.collect().await
}
async fn utterance(handle: &LiveHandle, pcm16: Bytes) -> Result<(), SafeFailure> {
    handle.send(RealtimeInput::Audio(pcm16)).await?;
    handle.send(RealtimeInput::Commit).await?;
    handle.create_response().await?;
    Ok(())
}
fn offer_preview(
    handle: &LiveHandle,
    jpeg: Bytes,
    width: u32,
    height: u32,
) -> Result<bool, DesktopError> {
    handle.desktop().map_or(Ok(false), |desktop| {
        desktop.offer_frame(jpeg, width, height)
    })
}
```

Match `input_audio` to little-endian mono PCM16 chunks: 24 kHz for OpenAI, 16 or 24 kHz for Gemini Live. Send `Commit` when the speaker finishes the turn and then call `create_response`. Stream output events when you need to render audio or transcripts. Call `handle.close()` on session exit and keep polling until you get the terminal result. With `stream-protocol`, render `owlagent.desktop.overlay` updates through [AG-UI](./stream-and-display).

Use `normalized_1000` coordinates for Live Control. `observation_id: "live"` selects the confirmed native frame captured for that response. If input cleanup becomes uncertain, the session pauses new input. Confirm the original operation and release held inputs, then call `reconcile_input()` and `resume_control()` on the `DesktopController`. Wait for a new delivered native frame in that control epoch, or request a fresh `computer_observe`. If the original execution owner is gone, end the session and establish a new authorized share.

Gemini Live (Google AI or Vertex AI) reports `ResultDelivery::Unconfirmed` after sending a result without provider acknowledgment. Reconnect does not resend uncertain results or pending inputs. Check the close evidence before deciding what to ask the user to repeat.

### Which capabilities can run live?

Use instructions without an explicit role and authorized direct function tools. Keep the declaration stable across turns. The Harness accepts `EnvironmentContext` blocks and derives the alias outline from authorized mounts. Other `ContextBlock` kinds, including `RuntimeContextCapability` and working-state reminders, are incompatible. Graph-only capabilities, including `HandoffCapability`, are rejected upfront before Live history processing regardless of graph driver-action settings. Manual image frames must satisfy the bound media policy before send, while desktop frames continue to use `offer_frame`.

Bound `FileMemory` freezes its opening projection before socket connection and commits its cursor and dependencies after the socket opens. Unresolved tool approvals produce a native failed tool result without suspending the Live session.

Both routes accept `ModelSettingsPatch::max_output_tokens` within the profile ceiling (1–4096 on OpenAI). Gemini Live also accepts `temperature` from 0 through 2. OpenAI Realtime GA and unary requests reject `temperature`. Other explicit request settings, including `tool_choice`, `parallel_tools` and `reasoning`, are unsupported on the live path.

## Offer a desktop callback to CodeAct

If a task needs several observations or small actions from a script, register `CodeActCapability::new([CodeActRunner::Inline])` and attach the interpreter with `with_codeact_runtime`. The interpreter exposes a narrow Host entry point that uses `CodeActRequest.callbacks`. Call the same atomic tools and return their structured results or screenshot references to the script. The Harness applies the same mount, review, and Live control checks; the runtime handles its own sandbox limits and teardown. A Live CodeAct runner acts as a sequential dispatch barrier, and graph responses require a CodeAct runner to be the sole tool call.

```rust
use owlagent::{SafeFailure, harness::capability::codeact::CodeActRequest};

async fn observe_in_script(request: &CodeActRequest) -> Result<serde_json::Value, SafeFailure> {
    request
        .callbacks
        .call("computer_observe".into(), serde_json::json!({}))
        .await
}
```
