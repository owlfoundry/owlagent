---
title: CDP browser tools and Live Desktop
description: Bind scoped browsers, authorize human control, and connect a duplex Live Desktop session to desktop observations.
---

# Browser and Live Desktop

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

A queued frame is not a delivery receipt. For continuous input, pass the handle to an input task while `collect()` drives the session to a terminal result or `StreamTruncated`. Host-pushed images support guidance only. Control also requires a separate input grant and a confirmed frame tied to the native target.

With `stream-protocol`, project an `OverlaySnapshot` as the `owlagent.desktop.overlay` custom event in [AG-UI](./stream-and-display).
