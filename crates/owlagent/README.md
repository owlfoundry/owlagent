# owlagent

Embed a typed agent SDK and a production execution harness in your Rust process. Define an `Agent` once, then bind the identity, model, and permissions for each run. Your application commits checkpoints in its own storage transaction.

The facade reexports `owlagent::core`, `owlagent::model`, `owlagent::storage`, and `owlagent::harness` with their original type identities. The default build includes Direct Local mounts, memory interfaces, Inline and Async delegation, and Host-bound Web and Connector interfaces.

## Quickstart

Run a deterministic agent without a provider account. Use stable Rust and add the `owlagent` crate with the `testing` feature:

```bash
cargo new hello-owl
cd hello-owl
cargo add owlagent@0.3 --no-default-features --features testing
cargo add tokio --features rt,macros
```

Replace `src/main.rs` with:

```rust
use owlagent::{
    Agent, EmbeddedHost, ModelBinding,
    model::{EgressPolicy, testing::TestModel},
};
use std::sync::Arc;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let model = TestModel::new()
        .custom_output("Hello from OwlAgent".into());
    let host = EmbeddedHost::new(ModelBinding::new(
        Arc::new(model), EgressPolicy::LocalOnly,
    ));

    let agent = Agent::builder("hello")
        .build()?;
    let reply = agent.run("Say hello")
        .embedded(host)
        .await?
        .into_output()?;
    println!("{reply}");
    Ok(())
}
```

Run `cargo run`. The program prints `Hello from OwlAgent`. `TestModel` supplies a fixed response. Keep the same agent and [connect a provider or bind your own host](https://owlagent-docs.owlfoundry.org/guide/getting-started).

## Compose an application

Import `Capability` and `BoundCapability` to bind per-Run behavior. Use the opt-in Core Capabilities for workspace context, Skills, working state, tools, and model policies. `BoundToolset` contributes registrations; `ToolsetLayer` narrows the inventory. Add `LocalToolExecutionRuntime` for locally owned work that can outlive foreground waits, and `CompactionOperator` for independently admitted background summaries.

The root reexports common embedding types. `owlagent::core`, `owlagent::harness`, `owlagent::model`, and `owlagent::storage` retain the owning APIs. Optional features expose additional integrations: `realtime` includes Gemini Live and OpenAI Realtime, `stream-protocol` adds paged display snapshots, and `envd-client` adds typed egress and a backpressured WebSocket carrier.

## Optional features

`default = []`. Start with the features you intend to bind. For example, to connect a browser over an authorized Envd session:

```toml
[dependencies]
owlagent = { version = "0.3", default-features = false, features = ["browser", "envd-client"] }
```

| Feature           | Adds                                                                             |
| ----------------- | -------------------------------------------------------------------------------- |
| `acp`             | External ACP client; ACP projection when `stream-protocol` is present.           |
| `browser`         | Host-scoped CDP operations; combine with `envd-client` for the Envd CDP tunnel.  |
| `codeact`         | `run_code`, `run_program`, and the Host-supplied `CodeActRuntime` boundary.      |
| `docker`          | Execution in an existing Docker container.                                       |
| `e2b`             | Execution in an existing E2B sandbox.                                            |
| `envd-client`     | `envd_client` reexport and the EIP v1 Environment source.                        |
| `mcp`             | Host-bound MCP 2026-07-28 integration.                                           |
| `mem0`            | Mem0 record-memory adapters.                                                     |
| `oauth`           | Host-bound OAuth authentication and token refresh for model requests.            |
| `otel`            | OpenTelemetry API and Host-bound Harness observation hooks.                      |
| `realtime`        | Duplex models and Live Desktop; overlay projection with `stream-protocol`.       |
| `stream-protocol` | `stream_protocol` reexport: AG-UI 1.0 observer and resumable `DisplayFold`.      |
| `prices`          | `bundled_prices()` for offline estimates with `genai-prices` 0.4.1.              |
| `prices-refresh`  | `prices` plus `PriceCache` for HTTP refresh (one-hour freshness by default).     |
| `testing`         | Model and Harness fixtures behind their respective `testing` modules.            |
| `full`            | All twelve runtime integrations above; pricing and testing are separate opt-ins. |

`full` leaves `prices`, `prices-refresh`, and `testing` off. Enabling `acp` or `realtime` alone keeps the stream observer out of the graph. See the [feature matrix](https://owlagent-docs.owlfoundry.org/guide/features), [host integration example](https://github.com/owlfoundry/owlagent/blob/main/crates/owlagent/tests/hosted_flow.rs), and [license](https://github.com/owlfoundry/owlagent/blob/main/LICENSE).
