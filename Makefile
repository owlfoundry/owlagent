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
	$(PYTHON) scripts/prices/bundled.py --check

rust-check: ## Check Rust formatting, Clippy, and isolated feature graphs
	cargo fmt --all --check
	cargo clippy --workspace --all-targets --all-features --locked -- -D warnings
	cargo clippy --workspace --lib --no-default-features --locked -- -D warnings
	cargo check --lib --locked --no-default-features -p owlagent-storage
	cargo check --lib --locked --no-default-features -p owlagent-storage --features mem0
	cargo check --lib --locked --no-default-features -p owlagent --features mem0
	@graph=$$(cargo tree --locked -p owlagent-storage --no-default-features -e normal --prefix none) && \
	  if printf '%s\n' "$$graph" | grep -Eq '^reqwest '; then \
	    echo 'default owlagent-storage must not activate reqwest' >&2; exit 1; fi
	cargo check --lib --locked --no-default-features -p owlagent-model --features oauth
	cargo check --lib --locked --no-default-features -p owlagent-model --features realtime
	cargo check --lib --locked --no-default-features -p owlagent-harness
	cargo check --lib --locked --no-default-features -p owlagent-harness --features browser
	cargo check --lib --locked --no-default-features -p owlagent-harness --features mcp
	cargo check --lib --locked --no-default-features -p owlagent-harness --features codeact
	cargo check --lib --locked --no-default-features -p owlagent-harness --features browser,codeact
	cargo check --lib --locked --no-default-features -p owlagent-harness --features codeact,mcp
	cargo check --lib --locked --no-default-features -p owlagent-harness --features acp
	cargo check --lib --locked --no-default-features -p owlagent-stream-protocol --features acp
	cargo check --lib --locked --no-default-features -p owlagent-harness --features envd
	cargo check --lib --locked --no-default-features -p owlagent-harness --features realtime
	cargo check --lib --locked --no-default-features -p owlagent-harness --features otel
	cargo check --lib --locked --no-default-features -p owlagent-harness --features otel,realtime
	cargo check --lib --locked --no-default-features -p owlagent-harness --features browser,envd
	cargo check --lib --locked --no-default-features -p owlagent-harness --features docker
	cargo check --lib --locked --no-default-features -p owlagent-harness --features e2b
	cargo check --lib --locked --no-default-features -p owlagent
	cargo check --lib --locked --no-default-features -p owlagent --features browser
	cargo check --lib --locked --no-default-features -p owlagent --features codeact
	cargo check --lib --locked --no-default-features -p owlagent --features browser,codeact
	cargo check --lib --locked --no-default-features -p owlagent --features codeact,mcp
	cargo check --lib --locked --no-default-features -p owlagent --features envd-client
	cargo check --lib --locked --no-default-features -p owlagent --features realtime
	cargo check --lib --locked --no-default-features -p owlagent --features otel
	cargo check --lib --locked --no-default-features -p owlagent --features otel,realtime
	cargo check --lib --locked --no-default-features -p owlagent --features browser,envd-client
	cargo check --lib --locked --no-default-features -p owlagent --features realtime,stream-protocol
	cargo check --lib --locked --no-default-features -p owlagent --features acp
	cargo check --lib --locked --no-default-features -p owlagent --features acp,stream-protocol
	cargo check --lib --locked --no-default-features -p owlagent --features acp,browser
	@graph=$$(cargo tree --locked -p owlagent --no-default-features --features acp -e normal --prefix none) && \
	  if printf '%s\n' "$$graph" | grep -Eq '^owlagent-stream-protocol '; then \
	    echo 'facade acp must not activate stream-protocol' >&2; exit 1; fi
	@graph=$$(cargo tree --locked -p owlagent-harness --no-default-features --features acp -e normal --depth 1 --prefix none) && \
	  if printf '%s\n' "$$graph" | grep -Eq '^reqwest '; then \
	    echo 'harness acp must not activate its optional reqwest dependency' >&2; exit 1; fi
	cargo check --lib --locked --no-default-features -p owlagent --features full
	cargo check --lib --locked --no-default-features -p owlagent --features docker
	cargo check --lib --locked --no-default-features -p owlagent --features e2b
	cargo check --lib --locked --no-default-features -p owlagent-prices
	cargo check --lib --locked --no-default-features -p owlagent-prices --features refresh
	cargo check --lib --locked --no-default-features -p owlagent --features prices
	cargo check --lib --locked --no-default-features -p owlagent --features prices-refresh
	@graph=$$(cargo tree --locked -p owlagent-prices --no-default-features -e normal --prefix none) && \
	  if printf '%s\n' "$$graph" | grep -Eq '^(arc-swap|reqwest|tokio|owlagent-harness|owlagent-model|owlagent-storage) '; then \
	    echo 'owlagent-prices without refresh must stay offline and core-only' >&2; exit 1; fi

rust-test: ## Test workspace and isolated embedding combinations
	cargo test --workspace --no-default-features --locked
	cargo test --workspace --all-features --locked
	cargo test --locked --no-default-features -p owlagent-storage
	cargo test --locked --no-default-features -p owlagent-storage --features mem0
	cargo test --lib --test realtime --locked --no-default-features -p owlagent-model --features realtime
	cargo test --lib --locked --no-default-features -p owlagent-envd-client
	cargo test --lib --locked --no-default-features -p owlagent-harness
	cargo test --lib --locked --no-default-features -p owlagent-harness --features browser
	cargo test --lib --locked --no-default-features -p owlagent-harness --features mcp
	cargo test --lib --locked --no-default-features -p owlagent-harness --features acp
	cargo test --lib --locked --no-default-features -p owlagent-harness --features envd
	cargo test --lib --locked --no-default-features -p owlagent-harness --features realtime
	cargo test --locked --no-default-features -p owlagent-harness --features otel --lib --test otel --test tools
	cargo test --lib --locked --no-default-features -p owlagent-harness --features browser,envd
	cargo test --lib --locked --no-default-features -p owlagent-harness --features docker
	cargo test --lib --locked --no-default-features -p owlagent-harness --features e2b
	cargo test --lib --locked --no-default-features -p owlagent
	cargo test --lib --locked --no-default-features -p owlagent --features browser
	cargo test --lib --locked --no-default-features -p owlagent --features envd-client
	cargo test --lib --locked --no-default-features -p owlagent --features realtime
	cargo test --lib --locked --no-default-features -p owlagent --features otel
	cargo test --lib --locked --no-default-features -p owlagent --features browser,envd-client
	cargo test --lib --locked --no-default-features -p owlagent --features realtime,stream-protocol
	cargo test --lib --locked --no-default-features -p owlagent --features full
	cargo test --locked --no-default-features -p owlagent-prices
	cargo test --locked --no-default-features -p owlagent-prices --features refresh
	cargo test --lib --locked --no-default-features -p owlagent --features prices
	cargo test --lib --locked --no-default-features -p owlagent --features prices-refresh
	@graph=$$(cargo tree --locked -p owlagent --no-default-features --features realtime -e normal --prefix none --format '{p} [{f}]') && \
	  if printf '%s\n' "$$graph" | grep -Eq '^owlagent-(stream-protocol|envd-client) |^owlagent-harness .*\[([^]]*,)?(browser|envd)(,|\])'; then \
	    echo 'realtime alone must not activate stream-protocol, browser, or envd' >&2; exit 1; fi
	@graph=$$(cargo tree --locked -p owlagent --no-default-features --features full -e normal --prefix none --format '{p} [{f}]') && \
	  if printf '%s\n' "$$graph" | grep -Eq '^owlagent-prices |^owlagent(-[^ ]+)? .*\[([^]]*,)?testing(,|\])'; then \
	    echo 'full must not activate prices or OwlAgent testing features' >&2; exit 1; fi
	@set -e; for package in owlagent-harness owlagent; do \
	  off=$$(cargo tree --locked -p $$package --no-default-features --target all -e normal --prefix none --format '{p} [{f}]'); \
	  on=$$(cargo tree --locked -p $$package --no-default-features --features otel --target all -e normal --prefix none --format '{p} [{f}]'); \
	  if printf '%s\n' "$$off" | grep -Eq '^opentelemetry'; then \
	    echo "$$package without features must not depend on OpenTelemetry" >&2; exit 1; fi; \
	  if ! printf '%s\n' "$$on" | grep -Eq '^opentelemetry '; then \
	    echo "$$package/otel must activate the OpenTelemetry API" >&2; exit 1; fi; \
	  off=$$(printf '%s\n' "$$off" | sed 's/ (\*)$$//' | sort -u); \
	  on=$$(printf '%s\n' "$$on" | sed -E '/^opentelemetry /d; /^owlagent(-harness)? /{ s/\[otel,/[/; s/,otel(,|\])/\1/; s/\[otel\]/[]/; }; s/ \(\*\)$$//' | sort -u); \
	  if [ "$$off" != "$$on" ]; then \
	    echo "$$package/otel must only add the OpenTelemetry API to normal dependencies" >&2; exit 1; fi; \
	done
	@graph=$$(cargo tree --locked -p owlagent --no-default-features --features full -e normal --prefix none) && \
	  printf '%s\n' "$$graph" | grep -Eq '^opentelemetry ' && \
	  ! printf '%s\n' "$$graph" | grep -Eq '^opentelemetry[_-]'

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
