# OwlAgent development

The [specification](spec/README.md) defines crate ownership, runtime contracts, and conformance vectors. Use [Contributing](CONTRIBUTING.md) for setup and checks available in this checkout.

## Code quality and naming

- Organize modules by feature and name them for the domain or the resource they own. Avoid generic `Manager`, `Helper`, `Common`, and `Utils` buckets and crate or repository prefixes that repeat the module path.
- Give each rule one owner. Use direct calls that make admission, execution, and publication easy to trace. Fix rules at their owner and check affected callers.
- Keep stable wire fields, `owlagent.*` keys, and error codes unchanged in refactors. Use Rust 2024 and workspace lints, including `unsafe_code = "forbid"`.
- Keep canonical data independent of async executors. Use Tokio for process, timer, networking, and coordination work. Libraries run on the Host's executor and leave global runtime and subscriber setup to the Host. Add dependencies for concrete capabilities and check the all-feature graph with `cargo deny`.

## Cargo profiles and features

Root `Cargo.toml` keeps `[profile.dev]` and `[profile.test]` compact for parallel `.worktrees/`: workspace crates use `debug = "line-tables-only"` for file-and-line backtraces, both profiles set `incremental = false`, and dependency overrides set `debug = false`. CI sets both profile debug levels to `0`.

Follow the [Cargo feature contract](spec/00-architecture-and-crate-boundaries.md#cargo-features) when implementing a capability:

- Keep the facade at `default = []` with the execution core available. Add each optional feature with the code or forwarding it enables, without empty stubs. Build each affected crate and each enabled feature in isolation with defaults off; the all-feature build can hide missing dependency edges.
- Keep `owlagent-harness/browser` independent of Agent composition, Model selection, and Store access. Enable the envd CDP bridge only under `all(feature = "browser", feature = "envd")`.
- Forward facade `acp` and `realtime` to the stream crate through `owlagent-stream-protocol?/acp` and `owlagent-stream-protocol?/realtime` so they do not select the observer. Keep `owlagent/full` the curated union specified in chapter 00, distinct from Cargo's `--all-features`.

## Authority, admission, and storage

- The Host supplies bindings, current authority, and durable publication. Keep the observer downstream of the Harness. EIP v1 governs remote execution, AG-UI 1.0 governs display projection, and `owlagent-model` owns provider HTTP/SSE. A receipt or observation neither grants authority nor proves completion.
- Release locks and storage transactions before awaiting I/O, calling providers, executing tools, or waiting for approvals. Give owned work a deadline and preserve cancellation and uncertain outcomes. Use the synchronous, non-yielding `before_accept` guard as the [last fallible action](spec/03-run-driver-steering-and-recovery.md#atomic-acceptance), with no I/O or reentrant driver call.
- Keep private checkpoint bytes in [`StateBlobStore`](spec/07-checkpoints-context-and-compaction.md#stateblobstore) and scoped Agent objects in [`ObjectStore`](spec/12-memory-objects-and-media.md). Preserve separate references, authorization, and retention. A denied `ObjectRef` use reads zero payload bytes; authorize the specific use before reading.
- Send every new generation through [model admission](spec/14-usage-pricing-and-observability.md#generation-admission) before provider dispatch. Invoke the `GenerationAdmission` provided by `RunBindings::with_generation_admission` for each generation; binding fails when `require_generation_admission` is set and no gate is supplied. Keep unknown token counts unknown and declined valuation without an amount. Zero represents a measured count or an applied amount, not absence.

## Testing strategy

Choose the cheapest layer that can expose the regression. Use function-style tests and the owning chapter's conformance vectors. Exercise real boundaries when a pure test or fixture cannot verify their behavior.

| Crate                      | Test at the owning boundary                                                                                                                                                                                    |
| -------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `owlagent-core`            | Pure tests for identities, messages, schema values, and usage; no async executor.                                                                                                                              |
| `owlagent-storage`         | Scoped reads, authorization, and retention with reference stores; use real temporary directories for file semantics and assert zero payload reads on denial.                                                   |
| `owlagent-prices`          | Deterministic catalog and pricing fixtures; loopback HTTP for snapshot refresh, conditional requests, and bounded responses.                                                                                   |
| `owlagent-model`           | Deterministic projection and accounting fixtures; loopback HTTP/SSE or realtime transports for framing, admission, and provider failure evidence.                                                              |
| `owlagent-envd-client`     | EIP v1 wire fixtures for codecs; loopback sockets for carrier framing, flow control, and session recovery.                                                                                                     |
| `owlagent-harness`         | Controlled bindings for admission, handoff, effect recovery, and checkpoint publication. Use real subprocesses for native process or ACP lifecycles and Chromium for CDP behavior that depends on the browser. |
| `owlagent-stream-protocol` | Projection and fold fixtures against the pinned AG-UI 1.0 schema; test cut/replay equivalence and reject invalid continuations without partial publication.                                                    |
| `owlagent`                 | Compile embedding examples and isolated feature combinations; check reexport identity and weak forwarding without duplicating the owning crates' behavioral suites.                                            |

Give each test isolated mutable state. Wait for observable events or drive a controllable clock; use a fixed sleep only when elapsed time is the behavior under test. Assert ordering only where the contract guarantees it. Distinguish accepted input, retained work, and terminal outcomes in race and recovery tests.

Run the [local checks](CONTRIBUTING.md#local-validation) for the changed inputs and use the [CI coverage matrix](CONTRIBUTING.md#ci-coverage) to confirm which platforms run.
