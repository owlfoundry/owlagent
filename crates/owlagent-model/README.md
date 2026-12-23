# owlagent-model

Provider-neutral generation for OwlAgent. A `ModelProfile` describes the capabilities of one
bound serving route. `ProviderCatalog` resolves exact IDs and aliases within a scope and API
dialect. `prepare` creates an immutable route-bound request from canonical history, per-request
instructions, tool declarations, and output requirements.

`Model::stream` exposes a pull-based stream. Models use `establish` to validate bindings and obtain
Host admission before dispatch. `collect()` drains that same stream into a response candidate,
provider suspension, or interruption. The Host owns budget reservations and reconciliation; the
Run driver separately decides whether to accept a completed candidate.

The default build includes `testing::TestModel` for deterministic multi-turn responses,
`testing::FunctionModel` and `testing::ScriptedModel` for controlled event sources, and
`testing::StepBarrier` for pull and cancellation races. These Models use the same admission and
assembly path as provider adapters.

Private replay bytes belong to canonical response candidates and detached checkpoint material.
Public stream deltas redact them. The Host must treat serialized suspensions as private state and
use fresh writer-fence evidence when rebinding them.

See the [OwlAgent architecture](https://github.com/owlfoundry/owlagent/blob/main/spec/00-architecture-and-crate-boundaries.md) for crate ownership and implementation scope.
