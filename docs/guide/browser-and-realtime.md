---
title: CDP browser tools and Live Desktop
description: Bind scoped browsers, authorize human control, and connect a duplex Live Desktop session to desktop observations.
---

# Browser and Live Desktop

Browser tools operate on Host-bound CDP pages. Live Desktop pairs a duplex model with a display share and authorized input route. Their feature flags and grants are independent.

## Bind browser tools

1. Enable `browser`, register `BrowserUseCapability`, and supply a `BrowserCatalog` through `with_browsers`. Bind one or more opaque browser keys to lazy CDP sources. Choose a default or require explicit keys when several browsers are present.
2. Apply the binding's file and human-control policies. The browser Host owns network isolation. Add `envd-client` to adapt an admitted EIP `a13n.cdp.v1` tunnel through `EnvdSource`; keep that tunnel scoped to the original Device authority.
3. Observe a page before acting. Navigation, page programming, or human control can invalidate old element or screenshot references. During a takeover, use handback evidence before resuming; use a fresh observation for the next action.

## Bind Live Desktop

Enable `realtime` and call `Agent::live` with the Run bindings, an `Arc<CodexLiveModel>`, and an `Option<LiveDesktopConfig>`. Pass `Some(config)` to attach desktop support. The Host continuously polls the returned `LiveSession` to the terminal event and uses `session.handle()` to obtain a `LiveHandle` for input and control. The Harness connects and closes the underlying `RealtimeSession`.

Bind a display source and the appropriate Environment grants in the Host. Use Guide mode for overlays and Control mode only with admitted input authority. Keep the frame and overlay anchor together; confirm visible completion separately from the remote input receipt.

Enable `stream-protocol` alongside `realtime` to project `OverlaySnapshot` to `owlagent.desktop.overlay` AG-UI `CUSTOM` events. Consume them as display evidence in the [stream pipeline](./stream-and-display).
