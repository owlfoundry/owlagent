---
name: commit-push-pr
description: Prepare focused OwlAgent commits, push branches, and create or update GitHub pull requests. Perform only the authorized stages.
---

# Commit, push, and pull request

Follow [Contributing](../../../CONTRIBUTING.md). Inspect status, staged and unstaged diff, and the intended remote. Work in the selected task checkout and preserve unrelated edits. Do not commit, push, open a PR, merge, or publish beyond the authorization in the request.

## Validate

Run the [local checks](../../../CONTRIBUTING.md#local-validation) relevant to the change. Stage new paths with `git add -N <paths>` before lint if needed, inspect `git diff --check` and the staged diff, and reuse passing checks whose inputs have not changed. Never bypass hooks.

## Handoff

- Use the English [Conventional Commit format](../../../CONTRIBUTING.md#commit-and-squash-titles), including the canonical OwlAgent scopes. Stage only intended files and commit only when authorized.
- Confirm the branch and destination before using `git push -u origin HEAD`. Preserve remote history; force-push requires explicit authorization.
- Use `gh` to inspect or create a PR for the confirmed base and head. Preserve an existing PR's draft state, follow the [PR template](../../../.github/pull_request_template.md), and apply [agent attribution](../../../CONTRIBUTING.md#agent-attribution) when applicable. Avoid duplicate PRs.
- Check PR status once and report the exact completed stages, validation, and unresolved issues. Monitor CI or merge only when authorized.
