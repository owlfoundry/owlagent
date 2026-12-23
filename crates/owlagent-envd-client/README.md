# owlagent-envd-client

The client boundary for remote environments served by a13n-envd over EIP v1.

See the [OwlAgent architecture](https://github.com/owlfoundry/owlagent/blob/main/spec/00-architecture-and-crate-boundaries.md) for crate ownership and implementation scope.

Bind `transport::http` to one trusted origin, pass an already admitted stream to
`transport::ws`, or supply trusted stdin/stdout pipes to `transport::stdio`. Use the
Host's Tokio runtime and keep stdio stderr separate from the protocol. Disable
`tungstenite` debug and trace logs in the Host's logging filter; dependency-level
frame diagnostics are outside the client's redacted error interfaces.

Send `initialize` first. Its descriptor sets the Device ceiling for method and byte
budgets. The client correlates requests on that attachment with unique JSON-RPC IDs.
An `OperationId` belongs to the native operation, not its delivery waiter. Caller
cancellation releases the waiter; it does not cancel the native operation or make
an uncertain effect safe to replay.

A finite reader drains its bytes and verifies byte count and SHA-256 at the matching
close RPC. A screen reader delivers bounded ESF1 records and closes without a digest.
Sealing a writer does not publish the destination: explicitly commit the candidate
when the Host authorizes publication. Abandonment and unconfirmed cleanup are distinct.

The reviewed upstream revision, unchanged schema, inventory and conformance fixtures
are recorded in [the EIP v1 fixture manifest](tests/fixtures/eip-v1/README.md).
