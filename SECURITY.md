# OwlAgent security policy

## Report a vulnerability

Use [GitHub private vulnerability reporting](https://github.com/owlfoundry/owlagent/security/advisories/new). Keep suspected vulnerabilities out of public issues during triage.

Include the affected version or commit, the relevant crate, expected and observed behavior, and the trust boundary affected. Use synthetic data and redact credentials, private messages, and host paths.

## Security model

The [architecture specification](spec/00-architecture-and-crate-boundaries.md) assigns application authorization, provider credentials, persistent storage, and network surfaces to the embedding host. OwlAgent maintains execution, continuation, and observation boundaries inside the process. Model output and external tool results remain untrusted inputs; capability admission and host approval apply before consequential effects.

## Supported versions

The workspace is at the repository scaffolding stage. No software releases are supported yet.
