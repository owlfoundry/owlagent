# owlagent-core

Executor-independent OwlAgent values and validators:

- Opaque scoped identifiers and distinct private blob and catalog object references.
- Canonical multimodal requests, responses, and call settlements with history and frontier validation. Canonical serialization preserves restricted replay data; authorized projections decide what to disclose.
- Normalized optional usage counts, positioned updates, revisioned snapshots, and content-free context measurements.
- `HostTariffCatalog` prices usage with exact decimal amounts and explicit overlap tariffs. Only applied valuations carry money.
- `BoxFuture` for sendable futures returned from asynchronous SDK boundaries.

See the [OwlAgent architecture](https://github.com/owlfoundry/owlagent/blob/main/spec/00-architecture-and-crate-boundaries.md) for crate ownership and implementation scope.
