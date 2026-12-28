# owlagent-envd-client

The client boundary for remote environments served by a13n-envd over EIP v1.

See the [OwlAgent architecture](https://github.com/owlfoundry/owlagent/blob/main/spec/00-architecture-and-crate-boundaries.md) for crate ownership and implementation scope.

Bind `transport::http` to one trusted origin, pass an already admitted stream to
`transport::ws`, or supply trusted stdin/stdout pipes to `transport::stdio`. Use the
Host's Tokio runtime and keep stdio stderr separate from the protocol. Disable
`tungstenite` debug and trace logs in the Host's logging filter; dependency-level
frame diagnostics are outside the client's redacted `transport::TransportError` and `session::SessionError` interfaces.

Call `session::Device::initialize` with the Host-authorized Device ID and generation.
It initializes the carrier once and makes its raw client clones unavailable for unmanaged
calls. Use `Device::acquire` to open or exactly recover a Session. Supply a `SessionPolicy`
and an `AcquisitionStore` that atomically persists acquisition and owner-epoch changes for
the fixed Host binding. Store unresolved acquisition evidence until verified reconciliation
or explicit Host retirement. `ReadySession` and its readers and writers hold the verified
lease; the final borrower detaches or closes it according to the Host's policy.

The Device descriptor sets the method and byte budget ceiling. The client correlates requests on that attachment with unique JSON-RPC IDs.
An `OperationId` belongs to the native operation, not its delivery waiter. Caller
cancellation releases the waiter; it does not cancel the native operation or make
an uncertain effect safe to replay. A verified resource reply that goes unclaimed
triggers scoped cleanup. Resource requests retain a second deadline interval to
receive such replies; an acquisition without a reply remains uncertain.

A finite reader drains its bytes and verifies byte count and SHA-256 at the matching
close RPC. A screen reader delivers bounded ESF1 records and closes without a digest.
Sealing a writer does not publish the destination: explicitly commit the candidate
when the Host authorizes publication. The client checks the transfer at handoff and
compares the reported bytes and digest after commit. A mismatched commit reply
retains its receipt without claiming that publication did not occur.

Reverse WebSocket carriers apply binary backpressure with a bounded Ping/Pong window. Pong and control frames remain eligible while binary writes wait. Use `ReadySession::update_egress(&EgressUpdateParams)` to update policy on the authorized, revision-scoped Session and obtain `EgressStatus`.

On a reverse WebSocket attachment, `Device::browser` manages the Device browser slot.
Route the separate `a13n.cdp.v1` upgrade to `BrowserSlot::accept` on the original Device; the
single-use token and authenticated `opening` state must both match before the Host gets a
CDP message stream. No browser runtime is linked by this crate.

The client embeds the [EIP v1 schema](https://github.com/owlfoundry/owlagent/blob/main/crates/owlagent-envd-client/assets/eip-v1/schema.json). The reviewed upstream revision,
artifact checksums, and conformance fixtures are recorded in the
[EIP v1 fixture manifest](https://github.com/owlfoundry/owlagent/blob/main/crates/owlagent-envd-client/tests/fixtures/eip-v1/README.md).
