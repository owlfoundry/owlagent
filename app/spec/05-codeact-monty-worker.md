# Monty CodeAct worker

The application implements the [SDK CodeAct boundary](../../spec/13-mcp-codeact-and-connectors.md#restricted-codeact-orchestration) through `harness::capability::codeact`. `open` creates an inert session. The first evaluation spawns the same executable with `__codeact-worker`, cleared environment (except Windows system roots), private pipes and a separate Unix process group or Windows `CREATE_NO_WINDOW`.

The binary installs `monty-alloc` globally. Only the synchronous worker arms its hard limit, before initializing any async runtime. Monty 1.7 applies heap, depth and per-feed execution limits. The host also enforces the absolute deadline across callbacks. The dedicated allocator exit status maps to `MemoryLimit` without terminating the daemon.

```mermaid
sequenceDiagram
    Host->>Worker: worker.init, worker.evaluate
    Worker->>Host: host.start_call or host.start_sleep
    Host-->>Worker: started
    Worker->>Host: host.await_futures
    Host-->>Worker: ready settlement
    Worker-->>Host: finite JSON result or fixed fault
```

Each JSON-RPC message has a `Content-Length` header followed by CRLF, a blank line and the UTF-8 JSON bytes. Check the maximum of source, output, arguments and result budgets plus 16 KiB before allocating a payload. Reserve stdout for frames. Drain stderr into a private 4 KiB tail.

- `run_code` retains a successful `MontyRepl` heap until restart, failure or Run exit. `run_program` uses a fresh `MontyRun` and exactly one `async def main(inputs)` entrypoint. The current SDK request has no runner field: supply a non-null inputs object (use `{}` for no values) for programs; null selects inline mode.
- Resolve only captured, collision-checked names. Tools accept keyword arguments. `host.print`, `host.store`, `host.load` and `host.forget` delegate to invocation callbacks. Explicit keys belong to the Thread lineage and are shared by Native and outbound ACP. A retained call can still write to its current lineage after its prompt ends; Clear Context replaces the lineage and removes its keys. Explicit writes survive heap loss.
- Start independent callbacks on the host executor, bounded by the session concurrency limit (default 16). Wake on the first requested settlement. Timers never block the interpreter loop. Before `host.submit_output`, drain admitted calls; successful submission seals the invocation and ends evaluation without executing further source.
- Cancellation, timeout and close interrupt blocked pipe operations and non-yielding code alike. Kill and reap the process, cancel timers, settle outstanding callback tasks under the cleanup bound and discard the heap. The SDK owns already-admitted effects, even after the interpreter exits.
