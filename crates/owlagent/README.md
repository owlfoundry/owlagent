# owlagent

OwlAgent embeds a process-local agent harness in a Rust Host. With `default = []`, the facade reexports `core` for shared values, `model` for provider-neutral model streams, `storage` for state, objects and memory, and `harness` for Agent composition, runs and tools. These are the same types as in the owning crates.

## Optional features

| Feature           | Adds                                                                             |
| ----------------- | -------------------------------------------------------------------------------- |
| `acp`             | External ACP client; ACP projection when `stream-protocol` is present.           |
| `browser`         | Host-scoped CDP operations; combine with `envd-client` for the Envd CDP tunnel.  |
| `codeact`         | `run_code` and the Host-supplied `CodeActRuntime` boundary.                      |
| `docker`, `e2b`   | Independent execution sources for existing Docker containers and E2B sandboxes.  |
| `envd-client`     | `envd_client` reexport and the EIP v1 Environment source.                        |
| `mcp`             | Host-bound MCP 2026-07-28 integration.                                           |
| `mem0`            | Mem0 record-memory adapters.                                                     |
| `oauth`           | Host-bound OAuth authentication and token refresh for model requests.            |
| `otel`            | OpenTelemetry API and Host-bound Harness observation hooks.                      |
| `realtime`        | Duplex models and Live Desktop; overlay projection with `stream-protocol`.       |
| `stream-protocol` | `stream_protocol` reexport: AG-UI 1.0 observer and resumable `DisplayFold`.      |
| `prices`          | `prices` reexport: offline bundled pricing catalog and compiler.                 |
| `prices-refresh`  | `prices` and explicit HTTP catalog refresh.                                      |
| `testing`         | Model and Harness fixtures behind their respective `testing` modules.            |
| `full`            | All twelve runtime integrations above; pricing and testing are separate opt-ins. |

The default Harness includes Direct Local execution, file and record memory, Inline and Async subagent boundaries, and Host-bound Web and Connector interfaces. See the [embedding guide](https://owlagent-docs.owlfoundry.org/guide/getting-started) for a runnable Host and the [feature matrix](https://owlagent-docs.owlfoundry.org/guide/features) for forwarding details.
