---
title: Getting started with OwlAgent
description: Build and test the OwlAgent Rust workspace and see which capabilities are available today.
---

# Getting started

OwlAgent is a Rust library workspace for embedding agent execution into a host application. The current scaffold contains seven compiling crates, shared core types, and optional facade features.

## Build the workspace

From the root of the [source repository](https://github.com/owlfoundry/owlagent), run:

```sh
cargo check --workspace --all-features --locked
cargo test --workspace --all-features --locked
```

The checked-in Rust toolchain selects Rust with edition 2024 support. The all-features build checks the facade and its optional envd and stream-protocol dependency paths.

## What is available today

The core crate provides typed thread, run, and model-attempt IDs and basic messages, usage, valuation, and error categories. The other crates reserve their public boundaries. Provider adapters, runtime execution, storage backends, and protocol interoperability are planned capabilities of the architecture.

Read [Architecture](architecture.md) to see which crate owns each layer.
