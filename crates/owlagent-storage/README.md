# owlagent-storage

Database-free storage boundaries for OwlAgent. Hosts supply production persistence; continuation state, immutable objects, and agent memory keep separate owners.

- `state`: `StateBlobStore` for private continuation state blobs, externalized binary content, and integrity-checked reads
- `object`: `ObjectStore`, `owlagent-object://obj_*` URIs, and object-reference transport for tools
- `reference`: in-memory and local-directory implementations of `StateBlobStore`, `ObjectStore`, and `FileMemoryStore` (including `LocalDirFileStore`), plus an in-memory `RecordMemoryStore`
- `memory`: scoped file trees with versioned atomic mutations, and record stores with bounded search
- `mem0` feature: optional HTTP adapters for Mem0 Platform and OSS record memory. The default build has no HTTP dependency.

`LocalDirStateBlobStore` deduplicates payloads by SHA-256 within each scope. A pin journal tracks cut reachability independently of payload addresses. Retire pins only after the Host has settled or retired their cuts.

See the [OwlAgent architecture](https://github.com/owlfoundry/owlagent/blob/main/spec/00-architecture-and-crate-boundaries.md) for crate ownership and implementation scope.
