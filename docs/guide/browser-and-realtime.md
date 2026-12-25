---
title: CDP browser tools, Computer Use, and Live Desktop
description: Bind scoped browsers, authorize human control, and connect a duplex Live Desktop session to desktop observations.
---

# Browser, Computer Use, and Live Desktop

Use `browser` with a host-owned `Arc<BrowserScope>` for CDP tools and `realtime` with an `Arc<CodexLiveModel>` for duplex sessions. Browser and desktop grants are separate. Guidance alone needs no native desktop mount.

## Scope browser access

Register `BrowserUseCapability` when building the agent. The host controls browser network isolation, allowed tabs, file access, and human takeover. Bind a key to the authorized scope:

```rust
use owlagent::harness::browser::{BrowserBinding, BrowserCatalog};

let catalog = BrowserCatalog::new(
    vec![BrowserBinding::new("review", scope)],
    Some("review".into()),
)?;
let bindings = bindings.with_browsers(catalog);
```

One browser becomes the default. With multiple keys, set a default or pass an explicit browser key. To connect remotely, combine `envd-client` and `browser`, adapt an admitted `a13n.cdp.v1` tunnel using [EnvdSource::new](./features), and scope it to the original Device.

::: warning Human control
Stop issuing actions during takeover. Wait for handback and observe again: element and screenshot references from before the handoff may be stale.
:::

## Register atomic Computer tools

Register `ComputerTools` when building the agent, then bind a host-managed mount catalog with `RunBindings::with_environment`. The available tools follow the mounted provider's capabilities and current grants.

In an ordinary Run that registers only `ComputerTools`, if several mounts are visible and none is the default, the Host supplies their aliases in the model context; desktop discovery does not require file or command tools.

```rust
use std::sync::Arc;
use owlagent::harness::{HarnessBuilder, environment::ComputerTools};

let builder: HarnessBuilder = HarnessBuilder::new("desktop")
    .capability(Arc::new(ComputerTools::default()));
```

| Task                        | Tools                                                                 |
| --------------------------- | --------------------------------------------------------------------- |
| Inspect the desktop         | `computer_describe`, `computer_observe`, `computer_zoom`              |
| Use the pointer             | `computer_click`, `computer_move`, `computer_drag`, `computer_scroll` |
| Use the keyboard            | `computer_type_text`, `computer_press_keys`                           |
| Read or write the clipboard | `computer_read_clipboard`, `computer_write_clipboard`                 |

Each call performs one operation. Pointer and zoom calls use the `observation_id` returned by `computer_observe`; keyboard and clipboard calls use the mount grant. Ordinary runs use pixels by default. The accessibility facet exposes `computer_accessibility_*` reads and the platform-specific `computer_ax`, `computer_uia`, and `computer_atspi` tools. Post-mutation readback requires explicit `readback: true` and a current inspect grant.

For a remote desktop, enable `envd-client` and use `harness::environment::envd::Envd` as the mount source. The host prepares the authorized EIP v1 Device, generation, and Session. Capture uses EIP images or ESF1 screen streams, and coordinates resolve against the observation retained by the original Session. If the carrier disconnects after a send, reattach that exact Session and query the original operation with `Envd::reconcile_computer_receipt`. This query only reads the receipt. After independently checking and releasing held inputs, call `Envd::acknowledge_computer_cleanup` with the terminal receipt to retire the stored lookup.

## Run a live session

`LiveDesktopConfig::new(DesktopMode::Guide)` enables guidance without sharing frames or granting control. Pass `None` as the last argument to `agent.live` to omit desktop support. To supply frames, choose one source:

- **Native share:** Set `native` to `Some((share, grant))`. A `DesktopShare` identifies the authorized mount and display; an `Arc<DesktopGrant>` checks observation access. Set `frame` to `None`.
- **Host push:** Set `native` to `None` and `frame` to `Some((jpeg, w, h))`. Supply the JPEG as `bytes::Bytes` and its actual width and height as `u32` values.

```rust
use owlagent::harness::realtime::{DesktopMode, LiveDesktopConfig, LiveHandle, LiveSession};

let guide = LiveDesktopConfig::new(DesktopMode::Guide);
let config = match native {
    Some((share, grant)) => guide.native_share(share, grant),
    None => guide,
};
let session: LiveSession<String> = agent.live(
    (), input, bindings, Default::default(), live_model, Some(config),
);
let handle: LiveHandle = session.handle();
if let (Some(desktop), Some((jpeg, w, h))) = (handle.desktop(), frame) {
    let queued = desktop.offer_frame(jpeg, w, h)?;
    println!("Frame queued: {queued}");
}
let result = session.collect().await?;
```

```mermaid The handle carries input. Polling the session drives the run to its terminal result.
flowchart TD
    H[LiveHandle] --> S[LiveSession]
    S --> R[Run result]
    S --> D[Desktop overlays]
```

A queued frame is not a delivery receipt. For continuous input, pass the handle to an input task while `collect()` drives the session to a terminal result or `StreamTruncated`. Host-pushed images support guidance only. Control uses the same atomic tools. Register `ComputerTools`, select `DesktopMode::Control`, and bind `native_share(share, grant)` with separate observation and input grants. Pointer calls use `normalized_1000` coordinates and can set `observation_id: "live"` to use the native share's confirmed frame for that response. Guide exposes reads and overlays. The former `computer_batch` tool has been removed.

An unknown or partial input effect or unconfirmed input cleanup freezes new input in the current session. Once the host has checked the original operation and released any held inputs, call `desktop.reconcile_input()` and `desktop.resume_control()`. For pointer input with `observation_id: "live"`, wait for a new shared frame to be delivered in the current control epoch. Alternatively, call `computer_observe` again in that epoch and use the observation ID it returns. Loss of the original execution owner ends the session; do not replay the operation.

With `stream-protocol`, project an `OverlaySnapshot` as the `owlagent.desktop.overlay` custom event in [AG-UI](./stream-and-display).

## Use the desktop from CodeAct

With `codeact` enabled, register `CodeActCapability` and bind a host runtime. In the host's `CodeActSession::evaluate` implementation, `CodeActRequest.callbacks` provides the Rust interface `CodeActCallbacks::call`. Scripts invoke a host-exposed entry point that forwards permitted atomic `computer_*` calls to that interface. The same mount grants, approvals, and Live control rules apply. The script receives bounded structured results and screenshot references; the model may receive screenshots while pixel bytes stay out of the script. Pause or barge-in revokes queued calls, and the original execution owner settles calls already sent.
