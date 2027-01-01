<!-- rumdl-disable MD033 MD041 -->
<p align="center"><img src="docs/public/favicon.svg" width="56" height="56" alt=""></p>
<h1 align="center">OwlAgent</h1>

<p align="center">A single-binary local agent workbench and an embeddable Rust SDK &amp; execution harness. Run locally out of the box, or embed the same typed runtime inside your Rust application.</p>

<p align="center">
  <a href="https://github.com/owlfoundry/owlagent/actions/workflows/ci.yml"><img src="https://github.com/owlfoundry/owlagent/actions/workflows/ci.yml/badge.svg?branch=main" alt="CI"></a>
  <a href="https://owlagent-docs.owlfoundry.org/"><img src="https://img.shields.io/badge/docs-owlagent--docs.owlfoundry.org-0f766e" alt="Documentation"></a>
  <a href="https://crates.io/crates/owlagent"><img src="https://img.shields.io/crates/v/owlagent?color=0f766e" alt="owlagent on crates.io"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-BSD--3--Clause-0f766e" alt="BSD 3-Clause"></a>
</p>

<p align="center"><a href="https://owlagent-docs.owlfoundry.org/zh/">简体中文文档</a></p>
<!-- rumdl-enable MD033 MD041 -->

OwlAgent ships two layers under the BSD 3-Clause License, synchronized from `v0.4.0` onward under the same `vX.Y.Z` tag and GitHub Release:

1. **OwlAgent Application (`owlagent`)** — a single executable (50 MiB Linux/macOS and 60 MiB Windows stripped budget, embedded Brotli-precompressed `en` / `zh-CN` WebUI, zero Node.js runtime) combining a shared local daemon, SQLite WAL storage, interactive TUI, embedded WebUI, Inbound ACP and Management MCP, five-provider OAuth subscription pools, Coordinator/Worker collaboration, editable Goals, Side Chat, Schedules, CRDT shared drafts, segmented dictation, Live Computer, an official DeskBot ESM plugin, and Ed25519-signed atomic upgrades.
2. **OwlAgent SDK & Execution Harness (`crates/*`)** — an acyclic eight-crate Rust workspace with zero host-database assumptions, Capability 2.0 composition, checkpoint recovery, multi-mount environments (DirectLocal, Docker, E2B, Envd EIP v1), scoped Browser CDP, Live Desktop, CodeAct, ACP v1, and resumable AG-UI 1.0 display folding.

## Application quickstart

Install the `owlagent` binary from the OwlFoundry release mirror (`https://dl.owlfoundry.org/owlagent/vX.Y.Z/`, with automatic GitHub Releases fallback and `SHA256SUMS` verification; pass `--version v0.4.0` to pin a release):

```bash
# Linux / macOS (installs to ~/.local/bin/owlagent)
curl -fsSL https://dl.owlfoundry.org/owlagent/install.sh | sh
```

```powershell
# Windows x64 / ARM64 (installs to %LOCALAPPDATA%\OwlAgent\bin\owlagent.exe)
irm https://dl.owlfoundry.org/owlagent/install.ps1 | iex
```

Launch the interactive TUI (auto-spawning the local daemon) or open the embedded WebUI and its three-step `/setup` wizard:

```bash
owlagent          # Open the interactive TUI
owlagent webui    # Print the private local browser sign-in URL
owlagent acp      # Serve Inbound ACP v1 over stdio for editors
```

Read the [OwlAgent Application guides](https://owlagent-docs.owlfoundry.org/guide/app-quickstart) for OAuth pools, collaboration, Host controls, ESM plugins, and signed upgrades.

## Rust SDK quickstart

Run a deterministic agent inside your Rust binary without a provider account. Add the `owlagent` crate with the `testing` feature:

```bash
cargo new hello-owl
cd hello-owl
cargo add owlagent@0.4 --no-default-features --features testing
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

Run `cargo run`. The program prints `Hello from OwlAgent`. Keep the same `Agent` and [connect a provider or bind your own host](https://owlagent-docs.owlfoundry.org/guide/getting-started).

## Why OwlAgent

- **Ship a complete local workbench in one binary.** Run the daemon, TUI, embedded WebUI, Monty CodeAct worker, and Inbound ACP/MCP from one executable. Manage five subscription OAuth pools (`codex`, `chatgpt`, `copilot`, `grok`, `google_ai_plan`), coordinate Workers across Projects, edit active Goals live, share Threads with Guest isolation, and upgrade atomically with SQLite `VACUUM INTO` probation and rollback.
- **Compose behavior with Capabilities.** Build one typed `Agent<D, O>` with opt-in [Core Capabilities](https://owlagent-docs.owlfoundry.org/guide/capabilities), custom hooks, and tool layers. Bind a principal, model, and scoped tools for each Run.
- **Keep recovery in your application.** Commit checkpoints in your storage transaction, use SHA-256 content-addressed state blobs locally, and bind a separate model for background compaction. `LocalToolExecutionRuntime` owns transferable tools across foreground release.
- **Choose where work runs.** Address local files or remote environments (Docker, E2B, Envd EIP v1) by alias with POSIX process-group cleanup and Envd WebSocket backpressure. Bind an authorized browser CDP scope or desktop separately and use OpenAI Realtime or Gemini Live for duplex interaction.
- **Serve a separate view for each audience.** Filter AG-UI 1.0 events and restore a display from sealed snapshot pages and its journal without calling the model again.

```mermaid
flowchart TD
    app[OwlAgent App · single binary: TUI, Brotli WebUI, Daemon, SQLite WAL, ACP/MCP] -->|Scoped bindings| owl
    host[Custom Rust hosts: services, CLIs, desktop, OwlSpace Hosted Flow] -->|Scoped bindings| owl
    subgraph owl[OwlAgent SDK · in process]
        sdk[Typed Agent SDK] --> run[Production Execution Harness]
    end
    owl -->|Checkpoint candidate → host commit| app
    owl -->|Checkpoint candidate → host commit| host
    run --> models[Model providers & OAuth pools]
    run --> env[DirectLocal, Docker, E2B, Envd & CDP]
    run -.-> view[Optional AG-UI 1.0 display]
```

Read the [architecture guide](https://owlagent-docs.owlfoundry.org/guide/architecture), the [SDK contracts](spec/README.md), or the [Application contracts](app/spec/00-architecture-and-packaging.md).

## Choose SDK features

| Scenario                                                | Facade features               |
| ------------------------------------------------------- | ----------------------------- |
| Host-bound model, tools, and checkpoint sink            | None                          |
| Local model fixtures                                    | `testing`                     |
| Browser over an Envd tunnel                             | `browser`, `envd-client`      |
| Duplex session with overlay events                      | `realtime`, `stream-protocol` |
| All runtime integrations with offline pricing and tests | `full`, `prices`, `testing`   |

[Generate Cargo.toml](https://owlagent-docs.owlfoundry.org/#features) or see the [complete feature table](crates/owlagent/README.md#optional-features). `prices` includes the offline `genai-prices` 0.4.1 catalog. Add `prices-refresh` to [refresh a shared `PriceCache`](https://owlagent-docs.owlfoundry.org/guide/usage-and-pricing) from the GitHub v3 feed. Successful checks stay fresh for one hour by default.

## Crates and workspaces

| Surface                                                        | Owns                                                                                              |
| -------------------------------------------------------------- | ------------------------------------------------------------------------------------------------- |
| [`owlagent-core`](crates/owlagent-core/)                       | Shared identifiers, messages, usage, valuation, and error categories                              |
| [`owlagent-prices`](crates/owlagent-prices/)                   | Bundled model pricing catalog and optional live refresh                                           |
| [`owlagent-model`](crates/owlagent-model/)                     | Model interfaces, profiles, provider adapters, OAuth, and provider recovery                       |
| [`owlagent-storage`](crates/owlagent-storage/)                 | State, immutable objects, and memory boundaries                                                   |
| [`owlagent-envd-client`](crates/owlagent-envd-client/)         | Client boundary for the Environment Interface Protocol (EIP) v1                                   |
| [`owlagent-harness`](crates/owlagent-harness/)                 | Agent composition, run lifecycle, tools, steering, multi-mount environments, browser, and ACP     |
| [`owlagent-stream-protocol`](crates/owlagent-stream-protocol/) | AG-UI 1.0 observation, resumable display folding, and optional desktop overlay or ACP projection  |
| [`owlagent`](crates/owlagent/)                                 | SDK facade and feature forwarding; no optional features enabled by default                        |
| [`app/`](app/)                                                 | Single-binary `owlagent` application workspace (CLI, TUI, daemon, embedded WebUI, CodeAct worker) |

## Acknowledgements and references

- [Pydantic AI 2](https://ai.pydantic.dev/) inspired the design of typed agents, toolsets, and structured output.
- [`a13n-harness`](https://github.com/converge-ai-labs/agent-foundation/tree/main/spec/a13n-harness) informed run bindings, checkpoints, and strict Immediate Steering.
- [`a13n-stream-protocol`](https://github.com/converge-ai-labs/agent-foundation/tree/main/spec/a13n-stream-protocol) informed the design of resumable views over [AG-UI 1.0](https://docs.ag-ui.com/spec/1.0) events.
- [`a13n-envd` EIP v1](https://github.com/converge-ai-labs/agent-foundation/tree/main/proto/a13n-envd/eip/v1) defines the protocol used by the remote environment client.
- [OwlSpace](https://github.com/owlfoundry/owlspace) Hosted Flow helped shape the boundary between workspace coordination and agent execution.

## Development

```bash
make install
make rust-check rust-test
make app-check app-test
make docs-install docs-check
make docs-dev
make check
```

See [Contributing](CONTRIBUTING.md) for prerequisites and local validation, and [Development](DEVELOPMENT.md) for engineering rules. OwlAgent is licensed under the [BSD 3-Clause License](LICENSE).
