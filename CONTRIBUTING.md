# Contributing to OwlAgent

OwlAgent uses the stable Rust toolchain defined in `rust-toolchain.toml`, GNU Make, Git, Python 3.11 or later, and pre-commit. Install `cargo-deny` for dependency policy checks and Docker for workflow lint. Docs development also uses Node 24.9 or later in the Node 24 line, Corepack, Bash, GNU coreutils, and jq. Start with `make install`.

## Local validation

New files must be visible to Git for `make lint`; stage them with `git add -N <paths>` or stage the intended content before linting. If a hook reformats a file, review the change, stage the corrected content as appropriate, and rerun the checks.

| Command               | Checks                                                                          |
| --------------------- | ------------------------------------------------------------------------------- |
| `make rust-check`     | Rust formatting and Clippy with all features and targets                        |
| `make rust-test`      | Workspace tests with default features disabled and with all features            |
| `make bench`          | Optimized workspace benchmarks with per-operation timing and 1×/4× scale ratios |
| `make test-scripts`   | PR title, CI dispatch and gating, and release tooling                           |
| `make release-check`  | Development versions and local packaging for all eight crates                   |
| `make deny`           | Advisories, allowed licenses, dependency bans, and sources                      |
| `make lint`           | Repository pre-commit hooks, Markdown, and formatting                           |
| `make lint-workflows` | GitHub Actions workflow syntax and embedded shell checks in Docker              |
| `make docs-install`   | Install VitePress and Wrangler from the docs lockfile                           |
| `make docs-dev`       | Serve the local bilingual VitePress site                                        |
| `make docs-build`     | Build the bilingual static site                                                 |
| `make docs-check`     | Verify built HTML, sitemap, robots, Preview cleanup and Worker bundle           |
| `make check`          | All local checks                                                                |

## CI coverage

Repository hygiene and workflow lint run on every Repository CI event. Rust inputs run formatting, Clippy, both workspace test builds on Linux, and dependency policy checks. Inputs that can affect crate archives also run local packaging without verification builds or publication.

CI covers Linux and Windows. Pull requests add Windows tests for workspace build inputs, envd and storage crates, and Harness environment, browser, MCP, ACP, and process modules. Other Rust changes receive Windows coverage on the next `main` push that touches Rust inputs. CI dispatch changes, weekly runs, and manual Repository CI runs exercise the full matrix. Validate macOS locally as needed.

Scheduled and manual Repository CI runs also publish benchmark measurements in their run summary.
Benchmark execution does not gate pull requests; the Rust checks compile and lint every bench target.

## Writing issues and pull requests

Use the issue form for a bug, proposal, or question. Lead with the scenario and outcome. Identify the affected crate, contract, and caller; include sanitized evidence and concrete reproduction steps when relevant. Use the [private reporting process](SECURITY.md) for security vulnerabilities.

Use the [pull request template](.github/pull_request_template.md). Describe observable changes, link related issues, and give focused validation evidence. Call out compatibility, authority, or persistence changes when they affect the reviewer. Use a small Mermaid diagram when it makes a cross-boundary flow easier to review.

### Agent attribution

When an agent materially creates or edits a change, include a visible Markdown blockquote before the PR summary naming the agent tool, model identifier, and responsible human. The human author reviews and understands the change before submission.

## Commit and squash titles

Use an English Conventional Commit title with a concrete outcome:

```text
<type>(<scope>[+<scope>...])[!]: <summary>
```

Types: `feat`, `fix`, `docs`, `refactor`, `perf`, `test`, `build`, `ci`, `chore`, `revert`, `style`.
Scopes: `core`, `model`, `storage`, `envd`, `harness`, `stream`, `facade`, `spec`, `docs`, `repo`, `all`.
Start the summary with a lowercase letter, omit a trailing period, and use `!` for a breaking change. Combine distinct scopes with `+`; use `all` alone for a workspace-wide change. Example: `fix(harness+stream): preserve accepted steering across resume`.

## PR labels

The [PR Labels workflow](.github/workflows/pr-labels.yml) assigns a changelog category on same-repository PRs. A `!` in the title or a `BREAKING CHANGE:` / `BREAKING-CHANGE:` footer adds `breaking-change`. Editing a PR preserves any existing category (`enhancement`, `bug`, `documentation`, `chore`); adjust it manually if the scope changes. Apply labels manually for forks. Use `skip-changelog` only to mark non-breaking changes for omission from release notes; breaking changes should always be retained.

## Documentation and previews

Keep the public English and Simplified Chinese guides paired under `docs/` and `docs/zh/`. Build both with `make docs-check`. Describe the available SDK separately from the design in `spec/`.

Pushes touching docs or docs workflows on `preview/`, `feat/`, `fix/`, `docs/`, `ci/`, and `chore/` branches build Cloudflare Worker Previews. The **Docs** workflow can also build one manually from an eligible branch. Draft PRs skip preview writes. Preview comments link both locales, and branch previews disallow crawlers. Existing previews can update at the 20-preview cap; the workflow warns at 15. Branch deletion removes its preview; **Docs Preview Cleanup** also sweeps expired and orphaned previews daily, with a seven-day inactivity default. Cleanup only manages previews in the CI `docs-…-<hash>` namespace.

Production docs deploy from `main`, on a docs push or a manual **Docs** run, at <https://owlagent-docs.owlfoundry.org/>. Before activating the workflows, create the `docs-preview` and `docs-production` GitHub environments with `CLOUDFLARE_ACCOUNT_ID` and `CLOUDFLARE_API_TOKEN` secrets. Restrict the production environment to `main`. Deploy or provision `owlagent-docs` before the first quota check; attach `owlagent-docs.owlfoundry.org` as its production Custom Domain in Cloudflare. The `workers.dev` production route stays disabled; account preview URLs remain available.

Preview and production target the same Worker. Cloudflare's Preview write permission also permits edits to that Worker in production. Limit `docs-preview` credentials to trusted same-repository branches and protect the environment with deployment approval where branch writers are not already trusted with that Worker. Use a separate preview Worker and a token restricted to it if preview authors must have no production authority.

## Releases

Keep source manifests on `0.0.0-dev`, with exact, versioned local paths for first-party dependencies. Tag a commit reachable from `main` with `vMAJOR.MINOR.PATCH` or a SemVer prerelease such as `v0.1.0-rc.1`. The workflow fetches `origin/main` and verifies the tagged commit is an ancestor. It then injects the release version, refreshes workspace lock entries, runs workspace checks and local packaging, and publishes in the order defined by `scripts/release/prepare_release.py`.

After all crates are published, the workflow creates a GitHub Release with notes grouped by the PR labels in [`.github/release.yml`](.github/release.yml). It uses `--prerelease` for prerelease tags and preserves any existing release for the tag on reruns.

Run the **Release Crates** workflow manually with an unprefixed `version` and `dry_run=true` to rehearse version preparation and packaging. Manual runs cannot publish. `make release-check` packages the development workspace locally without uploading anything.

### Trusted Publishing setup

Configure the GitHub Actions `release` environment for version tags. For each crate on crates.io, authorize GitHub Trusted Publishing for owner `owlfoundry`, repository `owlagent`, workflow `release.yml`, and environment `release`. The release job uses OIDC to obtain a short-lived token for Cargo; no repository token secret is used.

Crates.io requires each crate to exist before you can configure Trusted Publishing. An authorized maintainer must complete the one-time first publication with a crates.io API token outside this workflow. See the [crates.io Trusted Publishing guide](https://crates.io/docs/trusted-publishing) for prerequisites. Configure all eight crates before running a tag-triggered automated release.

On a partial release, rerun the same tag workflow. Its fixed Cargo toolchain rebuilds the archive for that tag; an existing version counts as complete only when the rebuilt and published checksums match. A checksum mismatch requires maintainer intervention. Do not move a published tag to reconcile a different archive.
