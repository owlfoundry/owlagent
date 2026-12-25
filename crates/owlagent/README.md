# owlagent

Embed an agent in your Rust process. The facade reexports `owlagent::core`, `owlagent::model`, `owlagent::storage`, and `owlagent::harness` with their original type identities. The default build includes Direct Local mounts, memory interfaces, Inline and Async delegation, and Host-bound Web and Connector interfaces.

## Quickstart

Run a deterministic agent without a provider account. Use stable Rust and add the Git dependency with the `testing` feature:

```bash
cargo new hello-owl
cd hello-owl
cargo add --git https://github.com/owlfoundry/owlagent owlagent --no-default-features --features testing
cargo add tokio --features rt,macros
```

Replace `src/main.rs` with:

```rust
use owlagent::{
    core::{Content, InputId, InputKey, InputSource},
    harness::{
        Agent, HarnessBuilder, RunInput, composition::ModelCostPolicy,
        testing::TestHost,
    },
    model::testing::TestModel,
};
use std::sync::Arc;

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let agent: Agent<(), String> = HarnessBuilder::new("hello")
        .cost_policy(ModelCostPolicy::Disabled)
        .text_output()
        .build()
        .unwrap();

    let model = TestModel::new()
        .custom_output("Hello from OwlAgent".into());
    let (bindings, _) = TestHost::new(Arc::new(model)).bindings();
    let result = agent
        .run((), prompt(), bindings, Default::default())
        .await
        .unwrap();
    println!("{}", result.output.unwrap());
}

fn prompt() -> RunInput {
    RunInput {
        key: InputKey {
            source: InputSource::new("cli"),
            input_id: InputId::new("greeting"),
        },
        content: vec![Content::Text("Say hello".into())],
    }
}
```

Run `cargo run`. The program prints `Hello from OwlAgent`. `TestModel` supplies the response; the harness still prepares the input and runs the agent. [Replace the test host](https://owlagent-docs.owlfoundry.org/guide/getting-started) with your model, identity, and authorization callback.

## Optional features

`default = []`. Start with the features you intend to bind. For example, to connect a browser over an authorized Envd session:

```toml
[dependencies]
owlagent = { git = "https://github.com/owlfoundry/owlagent", default-features = false, features = ["browser", "envd-client"] }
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
| `prices`          | `prices` reexport: offline bundled pricing catalog and compiler.                 |
| `prices-refresh`  | `prices` and explicit HTTP catalog refresh.                                      |
| `testing`         | Model and Harness fixtures behind their respective `testing` modules.            |
| `full`            | All twelve runtime integrations above; pricing and testing are separate opt-ins. |

`full` leaves `prices`, `prices-refresh`, and `testing` off. Enabling `acp` or `realtime` alone keeps the stream observer out of the graph. See the [feature matrix](https://owlagent-docs.owlfoundry.org/guide/features), [host integration example](https://github.com/owlfoundry/owlagent/blob/main/crates/owlagent/tests/hosted_flow.rs), and [license](https://github.com/owlfoundry/owlagent/blob/main/LICENSE).
