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

Bind `OpenAiRealtime` to an authorized WebSocket endpoint and duplex model profile. Call `agent.live(input, live_model)` to start building a Run. Add `.desktop(config)` to share a desktop, then `.host(bindings)`. For voice alone, use `.host(bindings)` directly. Keep polling the `LiveSession` in one task while another task uses a cloned `LiveHandle` for microphone input, frame pushes, interruptions, and close.

| Mode                   | Setup                                                                     | What the user gets                                                                |
| ---------------------- | ------------------------------------------------------------------------- | --------------------------------------------------------------------------------- |
| `DesktopMode::Guide`   | Host-pushed JPEG or an authorized native share; frames are optional       | Visual guidance and overlays; native reads depend on the share's grants           |
| `DesktopMode::Control` | `ComputerCapability` plus `native_share(DesktopShare, Arc<DesktopGrant>)` | Native control with a separate per-action input grant and verified frame geometry |

A `DesktopShare` names the exact mount incarnation and display. The grant covers that share and one action at a time. To push JPEG from your own capture pipeline, call `offer_frame` with its actual dimensions. `true` means the frame queued locally; for Control use a delivered native observation as the coordinate basis.

```rust
use bytes::Bytes;
use owlagent::harness::{
    realtime::{DesktopError, LiveDesktopConfig, LiveHandle, LiveSession},
    run::StreamTruncated,
};
use owlagent::{Agent, RealtimeInput, RealtimeModel, RunBindings, RunInput, RunResult, SafeFailure};
use std::sync::Arc;

fn start_session(
    agent: &Agent,
    bindings: RunBindings<'_>,
    input: RunInput,
    model: Arc<dyn RealtimeModel>,
    config: LiveDesktopConfig,
) -> (LiveSession<String>, LiveHandle) {
    let session = agent.live(input, model).desktop(config).host(bindings);
    let handle = session.handle();
    (session, handle)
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

Encode each audio chunk as little-endian mono PCM16 at 24 kHz; send `Commit` when the speaker finishes the turn and then call `create_response`. Stream output events when you need to render audio or transcripts. Call `handle.close()` on session exit and keep polling until you get the terminal result. With `stream-protocol`, render `owlagent.desktop.overlay` updates through [AG-UI](./stream-and-display).

Use `normalized_1000` coordinates for Live Control. `observation_id: "live"` selects the confirmed native frame captured for that response. If input cleanup becomes uncertain, the session pauses new input. Confirm the original operation and release held inputs, then call `reconcile_input()` and `resume_control()` on the `DesktopController`. Wait for a new delivered native frame in that control epoch, or request a fresh `computer_observe`. If the original execution owner is gone, end the session and establish a new authorized share.

Use `OpenAiRealtime` for OpenAI or bind `GoogleRealtime` with scoped credentials for Gemini Live (Google AI or Vertex AI). Both implement `RealtimeModel`, so the same session driver works with either. Commit input and admit each new response explicitly. `ResultDelivery::Unconfirmed` means Gemini Live sent a result without a provider acknowledgment; a reconnect does not resend that uncertain result. Bound resumption and truncation with `ReconnectPolicy` and `RealtimeTruncation` when configuring a direct `RealtimeSession`.

## Offer a desktop callback to CodeAct

If a task needs several observations or small actions from a script, register `CodeActCapability::new([CodeActRunner::Inline])` and attach the interpreter with `with_codeact_runtime`. The interpreter exposes a narrow Host entry point that uses `CodeActRequest.callbacks`. Call the same atomic tools and return their structured results or screenshot references to the script. The Harness applies the same mount, review, and Live control checks; the runtime handles its own sandbox limits and teardown.

```rust
use owlagent::{SafeFailure, harness::capability::codeact::CodeActRequest};

async fn observe_in_script(request: &CodeActRequest) -> Result<serde_json::Value, SafeFailure> {
    request
        .callbacks
        .call("computer_observe".into(), serde_json::json!({}))
        .await
}
```
