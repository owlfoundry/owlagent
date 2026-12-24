# owlagent-storage

Database-free storage boundaries for OwlAgent. Hosts supply production persistence; continuation state, immutable objects, and agent memory keep separate owners.

- `state`: `StateBlobStore` for private continuation state blobs, externalized binary content, and integrity-checked reads
- `object`: `ObjectStore`, `owlagent-object://obj_*` URIs, and object-reference transport for tools
- `reference`: portable in-memory and local-directory reference implementations of `StateBlobStore` and `ObjectStore`
- `memory`: reserved boundary for `FileMemoryStore` and `RecordMemoryStore`

See the [OwlAgent architecture](https://github.com/owlfoundry/owlagent/blob/main/spec/00-architecture-and-crate-boundaries.md) for crate ownership and implementation scope.
