# OwlAgent development

The [architecture specification](spec/00-architecture-and-crate-boundaries.md) owns the crate graph and runtime contracts.

## Rust and Tokio

- Use Rust 2024 and workspace lint settings in every crate. Keep `unsafe` forbidden. Write function-style tests.
- Keep canonical data and validation independent of async executors. Add Tokio where process, timer, networking, or coordination work needs it. Library APIs run on the host's executor and do not install a global runtime or tracing subscriber.
- Keep synchronous locks and storage transactions short. Release them before async I/O, provider calls, or user approval. Keep steering acceptance as one non-yielding state transition.
- Carry cancellation and uncertain outcomes through boundaries. Give owned work deadlines, and make task ownership explicit when a wait is released without cancelling the work.
- Add dependencies for real capabilities. `cargo deny` enforces the permissive-license and source policies for the all-feature graph.

## Library boundaries

- The harness composes models, storage, and environments. The facade may expose the optional stream observer and envd client; those features must not couple the harness to display or hosting infrastructure.
- Production durable state belongs to the host. Library storage contracts and portable reference stores have no SQL driver or embedded database dependency.
- Keep protocol adapters at the edge. Use EIP v1 for remote environments and AG-UI 1.0 for display projections. Provider HTTP/SSE belongs to `owlagent-model`, separate from display streaming.
- Treat host bindings, authorization, and credentials according to the host's policy. A library-level observation or retained work receipt does not authorize an operation or assert completion.

## Testing strategy

Use the cheapest layer that exposes the regression. Test canonical data and state transitions in process. Exercise storage contracts with real temporary directories where file semantics matter, and transport contracts with real sockets, subprocesses, or compatible fixtures where framing and process behavior matter.

Use observable synchronization rather than fixed sleeps for concurrent tests. Cover steering before acceptance, after acceptance, and during model or tool work; distinguish terminal results from retained receipts. Test replay and resume at the boundary that owns them, including failed replay without partial publication. Keep runtime conformance claims tied to tests that exercise the actual boundary.

Run the [local validation](CONTRIBUTING.md#local-validation) matching changed inputs. CI always runs repository hygiene and workflow lint; Rust packaging and native platform tests follow their input paths on PRs and `main`. Scheduled and manual CI cover the complete matrix.
