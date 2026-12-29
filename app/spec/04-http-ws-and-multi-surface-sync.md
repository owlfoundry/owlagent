# HTTP, WebSocket and multi-surface synchronization

`owlagent-protocol` owns serialized DTOs and the [OpenAPI snapshot](openapi.json). Regenerate with `UPDATE_OPENAPI=1 cargo test --manifest-path app/Cargo.toml -p owlagent-protocol published_snapshot_matches_contract`. CI compares the deterministic export. `/api/v1/openapi.json` serves the same document.

The foundation serves status, session exchange and logout, shutdown, configuration status, project listing and Thread create/list/get under `/api/v1`. Thread creation returns `201` after both metadata and configuration commit. A lost acknowledgement does not authorize a second creation. The Run collection and Thread-scoped admission are reserved contracts. Admission returns an ID, not a terminal result. Metadata, configuration and approvals use independent revisions; conflicting decisions return `409`.

## Realtime contract

Multiplex summary and focused Thread channels over `/api/v1/realtime/ws`. Authenticate before subscription. Subscribe before exporting the snapshot; replay only durable positions beyond its watermark. Cursors bind instance, Thread, Run and position. A missing replay interval resets the channel instead of silently skipping events.

```mermaid
sequenceDiagram
    Client->>Daemon: subscribe focus, optional cursor
    Daemon->>Hub: attach before snapshot
    Daemon-->>Client: snapshot or replay, then ready
    Hub-->>Client: AG-UI event, patch and resume cursor
    Client->>Daemon: approval with expected revision
    Daemon-->>Client: accepted or conflict
```

Summary invalidations trigger targeted refetches. Focus frames carry [SDK display observations](../../spec/15-ag-ui-stream-protocol-and-display.md), separate from durable execution authority. WebUI and Desktop share revisioned composer drafts. Send consumes an expected draft revision atomically with admission; the terminal owns its own input buffer.
