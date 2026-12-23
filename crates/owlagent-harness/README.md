# owlagent-harness

The embeddable, process-local agent execution and coordination layer.

See the [OwlAgent architecture](https://github.com/owlfoundry/owlagent/blob/main/spec/00-architecture-and-crate-boundaries.md) for crate ownership and implementation scope.

Build a reusable `Agent<D, O>` with `HarnessBuilder`. The builder freezes instructions,
model selection rules, one output contract, one cost policy, and an ordered capability graph.
Use `Agent::definition` for the type-erased view of the same contracts.

`RunBindings` supplies a Run's identity, dependencies, and live Host authority.
`RunConfiguration` records effective limits after intersecting definition, Host, parent,
and Run restrictions. Capability callbacks receive only their owner's state, scratch,
and declared resources. Use `testing::TestRunContext` to exercise binding, entry, exit,
and delivery without starting a model or dispatching a tool.
