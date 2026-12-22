# OwlAgent repository guide

OwlAgent is an embeddable, process-local Rust SDK and harness. Keep the library independent of host storage engines, product services, and application transports.

## Sources of truth

- [Architecture specification](spec/README.md): accepted boundaries and intended runtime contracts.
- [Development](DEVELOPMENT.md): Rust, dependency, and testing rules.
- [Contributing](CONTRIBUTING.md): local validation, repository workflow, and title format.
- [Public docs](docs/index.md): bilingual user guides for the implemented workspace and its architecture.
- [Security](SECURITY.md): private vulnerability reporting and trust boundaries.

## Invariants

- Keep the crate graph acyclic. The stream protocol observes the harness; the harness never depends on the stream protocol.
- Keep execution in the harness and authority in the host. State, object, and memory boundaries do not depend on an embedded database.
- Reuse EIP v1 for remote environment execution and AG-UI 1.0 for display observations. The workspace owns neither an envd daemon nor an application server.
- Preserve strict steering admission, tool execution ownership, and explicit acceptance versus completion semantics.
- Use English for canonical repository content and Mermaid for diagrams. Keep user-facing docs paired in English (`docs/`) and Simplified Chinese (`docs/zh/`). Keep speculative proposals out of accepted specifications.

Read the owning specification before changing a boundary. Update the affected behavior, tests, and documentation together; run the [applicable local checks](CONTRIBUTING.md#local-validation). Committing, pushing, opening or modifying a PR, and publishing are separate actions governed by the scope explicitly authorized by the user.
