---
name: audit-repository-consistency
description: Audit OwlAgent for specification drift, misowned behavior, duplicate semantics, or removable code. Report evidence-backed findings and remediate only when requested.
---

# Repository consistency audit

Follow [Development](../../../DEVELOPMENT.md) and start from the [architecture specification](../../../spec/README.md). Set the worktree or revision range and record the baseline before tracing affected contracts through owning crates, consumers, tests, and workflow checks. Include relevant staged or untracked content when auditing the current worktree.

- Check the crate DAG, feature boundaries, and canonical IDs. The stream observer stays downstream of the harness; the envd client implements the upstream EIP contract.
- Trace steering admission, accepted versus completed work, model recovery, snapshot authority, and observer resume. Keep host-specific storage engines and transport out of the library boundaries that do not own them.
- Distinguish stale documentation, implementation drift, incomplete scaffold, private implementation details, and unsettled design. Verify consumers and remaining test coverage before proposing deletions.

Remain read-only unless remediation is requested. Report actionable findings by severity with exact file and line references, actual versus required behavior, concrete consequence, and a focused remedy. Report zero actionable findings if the evidence supports that result.
