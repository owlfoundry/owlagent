---
title: OwlAgent Cargo feature matrix
description: Select facade features and see which integrations, crate reexports, and Host bindings each one enables.
---

# Feature matrix

`owlagent` ships `default = []`. Start with `default-features = false` for the base `core`, `model`, `storage`, and `harness` modules. Add features for the integrations your Host can bind and authorize.

```toml
# In the OwlAgent workspace, a checkout of core and browser support only.
owlagent = { path = "crates/owlagent", default-features = false, features = ["browser"] }
```

| Facade feature    | Adds or forwards                                                                                  | Host supplies                                        |
| ----------------- | ------------------------------------------------------------------------------------------------- | ---------------------------------------------------- |
| `acp`             | `harness::subagents::acp`; weak forwarding to `stream_protocol::acp`                              | ACP transport, session authority, callbacks          |
| `browser`         | `harness::browser` and CDP tools                                                                  | Browser catalog, scoped transports, approval policy  |
| `codeact`         | `harness::capability::codeact` and `run_code`                                                     | Bounded runtime and approved callbacks               |
| `docker`          | `harness::environment::docker`                                                                    | A pinned existing container                          |
| `e2b`             | `harness::environment::e2b`                                                                       | A pinned existing sandbox                            |
| `envd-client`     | Reexports `envd_client`; forwards Harness `envd`                                                  | EIP session, target and resource authority           |
| `mcp`             | `harness::mcp`                                                                                    | `McpHost`, transport, tool grants, schema compiler   |
| `mem0`            | `storage::memory::mem0`                                                                           | Scoped adapter and record-memory mount               |
| `oauth`           | `model::oauth`                                                                                    | Account binding, lease storage and refresh authority |
| `otel`            | `harness::otel` and the OpenTelemetry API                                                         | Provider handles and capture policy                  |
| `realtime`        | Duplex models and Live Desktop; weak forwarding to the stream crate                               | Session, display share, authorized input route       |
| `stream-protocol` | Reexports `stream_protocol` for AG-UI and `DisplayFold`                                           | Audience processor, durable journal and delivery     |
| `prices`          | Reexports `prices` for the bundle and compiler                                                    | Catalog selection and pinning                        |
| `prices-refresh`  | `prices` plus HTTP refresh                                                                        | Schedule, HTTP policy and overrides                  |
| `testing`         | Model and Harness fixture modules                                                                 | Scripted test inputs and fixture state               |
| `full`            | Exactly `acp,browser,codeact,docker,e2b,envd-client,mcp,mem0,oauth,otel,realtime,stream-protocol` | Bind only the capabilities a Run uses                |

`acp` and `realtime` add their stream projections only if `stream-protocol` is also enabled. The Envd CDP tunnel requires `browser,envd-client`. Select `prices`, `prices-refresh`, or `testing` separately from `full`. Cargo's `--all-features` selects every feature of the selected packages.

Inspect the normal dependency graph with `cargo tree --locked -p owlagent --no-default-features -e normal --format '{p} [{f}]'`; append `--features realtime` to see weak forwarding without the observer. Feature unification makes code available; the Host's [Run bindings](./host-runs) determine which resources a particular Run can use.
