---
name: spec-writing
description: Write or review accepted OwlAgent technical contracts under spec/, including crate and host boundaries, execution lifecycle, storage, and protocol compatibility.
---

# Specification authoring

Start at [the specification index](../../../spec/README.md). Read the chapter that owns the changed behavior and inspect affected code and tests. Use the accepted decision supplied by the user or concluded discussion. Keep open proposals and progress tracking in issues and pull requests.

- Give each durable fact one owner. Update the owning section first, then summaries, links, and crate docs.
- State ownership, observable lifecycle, acceptance versus completion, cancellation, retry or uncertain outcomes, and compatibility where they affect the contract. Keep private implementation decisions out of specifications.
- Keep the process-local execution, host persistence, and transport boundaries distinct. Reference upstream protocol contracts rather than copying their wire shapes.
- Write in direct present-tense English. Use short sections, tables for ownership, and Mermaid for topology or transitions. Retain normative exclusions; omit boilerplate disclaimers.

Search affected names and anchors; run `make lint` and `git diff --check`. Update validation when the contract changes. Report unresolved cross-repository decisions separately from accepted rules.
