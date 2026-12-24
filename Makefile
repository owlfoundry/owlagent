.DEFAULT_GOAL := help

PRE_COMMIT ?= pre-commit
PYTHON ?= python3
PNPM ?= corepack pnpm

.PHONY: help install format lint lint-workflows test-scripts rust-check rust-test bench deny release-check docs-install docs-dev docs-check docs-build check

help: ## Show available targets
	@awk 'BEGIN {FS = ":.*## "; printf "Usage: make <target> [PRE_COMMIT=command]\n\nTargets:\n"} /^[a-zA-Z_-]+:.*## / {printf "  %-16s %s\n", $$1, $$2}' $(MAKEFILE_LIST)

install: docs-install ## Install tools and fetch locked Rust and docs dependencies
	$(PRE_COMMIT) install --install-hooks
	cargo fetch --locked

format: ## Apply pre-commit and Rust formatting fixes
	cargo fmt --all
	$(PRE_COMMIT) run --all-files

lint: ## Run repository hooks, including Markdown lint and Rust formatting
	$(PRE_COMMIT) run --all-files --show-diff-on-failure

lint-workflows: ## Validate GitHub Actions workflows with actionlint in Docker
	docker run --rm -v "$$PWD:/repo:ro" -w /repo rhysd/actionlint:1.7.12

test-scripts: ## Run repository tooling and release script tests
	$(PYTHON) scripts/test_validate_pr_title.py
	$(PYTHON) scripts/test_ci_gate.py
	$(PYTHON) scripts/release/test_release_tooling.py

rust-check: ## Check Rust formatting, Clippy, and isolated feature graphs
	cargo fmt --all --check
	cargo clippy --workspace --all-targets --all-features --locked -- -D warnings
	cargo clippy --workspace --lib --no-default-features --locked -- -D warnings
	cargo check --lib --locked --no-default-features -p owlagent-model --features oauth
	cargo check --lib --locked --no-default-features -p owlagent-model --features realtime
	cargo check --lib --locked --no-default-features -p owlagent-harness
	cargo check --lib --locked --no-default-features -p owlagent-harness --features browser
	cargo check --lib --locked --no-default-features -p owlagent-harness --features envd
	cargo check --lib --locked --no-default-features -p owlagent-harness --features realtime
	cargo check --lib --locked --no-default-features -p owlagent-harness --features browser,envd
	cargo check --lib --locked --no-default-features -p owlagent-harness --features docker
	cargo check --lib --locked --no-default-features -p owlagent-harness --features e2b
	cargo check --lib --locked --no-default-features -p owlagent
	cargo check --lib --locked --no-default-features -p owlagent --features browser
	cargo check --lib --locked --no-default-features -p owlagent --features envd-client
	cargo check --lib --locked --no-default-features -p owlagent --features realtime
	cargo check --lib --locked --no-default-features -p owlagent --features browser,envd-client
	cargo check --lib --locked --no-default-features -p owlagent --features realtime,stream-protocol
	cargo check --lib --locked --no-default-features -p owlagent --features full
	cargo check --lib --locked --no-default-features -p owlagent --features docker
	cargo check --lib --locked --no-default-features -p owlagent --features e2b

rust-test: ## Test workspace and isolated embedding combinations
	cargo test --workspace --no-default-features --locked
	cargo test --workspace --all-features --locked
	cargo test --locked --no-default-features -p owlagent-model --features realtime
	cargo test --locked --no-default-features -p owlagent-harness
	cargo test --locked --no-default-features -p owlagent-harness --features browser
	cargo test --locked --no-default-features -p owlagent-harness --features envd
	cargo test --locked --no-default-features -p owlagent-harness --features realtime
	cargo test --locked --no-default-features -p owlagent-harness --features browser,envd
	cargo test --locked --no-default-features -p owlagent-harness --features docker
	cargo test --locked --no-default-features -p owlagent-harness --features e2b
	cargo test --locked --no-default-features -p owlagent
	cargo test --locked --no-default-features -p owlagent --features browser
	cargo test --locked --no-default-features -p owlagent --features envd-client
	cargo test --locked --no-default-features -p owlagent --features realtime
	cargo test --locked --no-default-features -p owlagent --features browser,envd-client
	cargo test --locked --no-default-features -p owlagent --features realtime,stream-protocol
	cargo test --locked --no-default-features -p owlagent --features full

bench: ## Run the lightweight workspace performance benchmarks
	cargo bench --workspace --all-features --locked

deny: ## Check dependency advisories, licenses, bans, and sources
	cargo deny --locked check

release-check: ## Verify the development release state and package all crates locally
	$(PYTHON) scripts/release/prepare_release.py --check-dev
	cargo package --workspace --locked --allow-dirty --no-verify

docs-install: ## Install the locked documentation site dependencies
	$(PNPM) --dir docs install --frozen-lockfile

docs-dev: ## Serve the VitePress development site
	$(PNPM) --dir docs run dev

docs-build: ## Build the bilingual documentation site
	$(PNPM) --dir docs run build

docs-check: docs-build ## Verify the built docs, preview lifecycle, and Worker bundle
	$(PNPM) --dir docs run check
	WRANGLER_SEND_METRICS=false $(PNPM) --dir docs run check:worker

check: lint lint-workflows test-scripts rust-check rust-test deny release-check docs-check docs-build ## Run all local checks
