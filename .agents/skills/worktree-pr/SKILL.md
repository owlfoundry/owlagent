---
name: worktree-pr
description: Prepare a task worktree from freshly fetched origin/main, implement and validate the change, and hand off authorized PR stages to commit-push-pr. Use only for requested worktree-based development.
---

# Worktree to pull request

Follow [Contributing](../../../CONTRIBUTING.md) and [Development](../../../DEVELOPMENT.md). Preserve the original checkout and keep follow-ups on the same task worktree.

1. Inspect `git status --short --branch`, `git remote -v`, and `git worktree list --porcelain`. Verify `origin` is the intended repository.
2. For a new worktree, fetch `origin`, choose a descriptive branch and ignored `.worktrees/<slug>` path, then run `git worktree add --no-track -b <branch> .worktrees/<slug> origin/main`. Stop if the fetch fails; do not silently use a stale base.
3. Record the absolute worktree path, branch, and starting commit. Read the applicable guidance there and implement and validate there.
4. Pass the selected worktree, branch, base, scope, and validation evidence to [commit-push-pr](../commit-push-pr/SKILL.md). Perform only authorized Git and GitHub stages.

After an authorized merge, verify the merged PR and preserve dirty or unmerged worktrees. Remove a clean task worktree and local branch only when the user has authorized that cleanup. Report the worktree path, checks, and completed handoff stages.
