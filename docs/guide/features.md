---
title: OwlAgent Cargo feature matrix
description: Select facade features and see which integrations, crate reexports, and Host bindings each one enables.
---

# Feature matrix

Choose the smallest build that supports your host. `default = []` includes `core`, `model`, `storage`, and `harness`. A backend service can bind its own model, tools, and checkpoint sink with this base. Use the [feature picker](/#features) to generate a manifest.

## Choose a build for your application

| Scenario                                     | Features                            | Reason                                            |
| -------------------------------------------- | ----------------------------------- | ------------------------------------------------- |
| Local functions and a hosted model           | Base                                | Includes all four text adapters                   |
| Offline tests                                | `testing`                           | Adds deterministic model and host fixtures        |
| [Coding CLI](./app-cli-agent)                | `prices-refresh`                    | Adds a cached catalog and includes offline prices |
| [Service with live UI](./app-hosted-service) | `stream-protocol`, `prices-refresh` | Adds event projection and refreshed estimates     |

Cargo combines feature requests across dependents. Put `testing` in `[dev-dependencies]` when fixtures belong to tests. Select `full` to compile the 12 runtime integrations together; add `prices` or `prices-refresh` and `testing` separately as needed.

## Add an Envd browser

For an already authorized EIP v1 session with a CDP tunnel, select both features:

```toml
[dependencies]
owlagent = { version = "0.4", default-features = false, features = ["browser", "envd-client"] }
```

```rust
use owlagent::{
    envd_client::tunnel::BrowserSlot,
    harness::browser::EnvdBrowserSource,
};

fn cdp_source(tunnel: BrowserSlot) -> EnvdBrowserSource {
    EnvdBrowserSource::new(tunnel, None)
}
```

`browser` provides CDP tools. Adding `envd-client` exposes `EnvdBrowserSource`. Pass the admitted tunnel and bind a browser scope for the current run.

```mermaid Both features enable the tunnel adapter. Only a host grant permits use.
flowchart TD
    B[browser] --> A[EnvdBrowserSource]
    E[envd-client] --> A
    A --> C[Browser catalog]
```

## Feature matrix

| Facade feature    | Adds or forwards                                                                                  | Host supplies                                        |
| ----------------- | ------------------------------------------------------------------------------------------------- | ---------------------------------------------------- |
| `acp`             | `harness::subagents::acp`; weak forwarding to `stream_protocol::acp`                              | ACP transport, session authority, callbacks          |
| `browser`         | `harness::browser` and CDP tools                                                                  | Browser catalog, scoped transports, approval policy  |
| `codeact`         | `harness::capability::codeact` and `run_code`, `run_program`                                      | Bounded runtime and approved callbacks               |
| `docker`          | `harness::environment::docker`                                                                    | A pinned existing container                          |
| `e2b`             | `harness::environment::e2b`                                                                       | A pinned existing sandbox                            |
| `envd-client`     | Reexports `envd_client`; forwards Harness `envd`                                                  | EIP session, target and resource authority           |
| `mcp`             | `harness::mcp`                                                                                    | `McpHost`, transport, tool grants, schema compiler   |
| `mem0`            | `storage::memory::mem0`                                                                           | Scoped adapter and record-memory mount               |
| `oauth`           | `model::oauth`                                                                                    | Account binding, lease storage and refresh authority |
| `otel`            | `harness::otel` and the OpenTelemetry API                                                         | Provider handles and capture policy                  |
| `realtime`        | Duplex models and Live Desktop; weak forwarding to the stream crate                               | Session, display share, authorized input route       |
| `stream-protocol` | Reexports `stream_protocol` for AG-UI and `DisplayFold`                                           | Audience processor, durable journal and delivery     |
| `prices`          | `bundled_prices()` for offline estimates with `genai-prices` 0.4.1                                | Catalog selection and pinning                        |
| `prices-refresh`  | `prices` plus `PriceCache` with one-hour freshness by default                                     | Schedule, HTTP policy and overrides                  |
| `testing`         | Model and Harness fixture modules                                                                 | Scripted test inputs and fixture state               |
| `full`            | Exactly `acp,browser,codeact,docker,e2b,envd-client,mcp,mem0,oauth,otel,realtime,stream-protocol` | Bind only the capabilities a Run uses                |

## Verify isolation

Run these from the OwlAgent repository root:

```bash
cargo tree --locked -p owlagent --no-default-features -e normal --format '{p} [{f}]'
cargo tree --locked -p owlagent --no-default-features --features realtime -e normal --format '{p} [{f}]'
```

Compare the graphs. `realtime` and `acp` use weak feature forwarding: the stream crate appears when you also select `stream-protocol`. Repeat the second command with `--features realtime,stream-protocol` to see the new dependency.

Next: [supply run authority](./host-runs).
