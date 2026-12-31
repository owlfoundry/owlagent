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
	cargo check --lib --locked --no-default-features -p owlagent-core
	cargo check --lib --locked --no-default-features -p owlagent-envd-client
	cargo check --lib --locked --no-default-features -p owlagent-storage
	cargo check --lib --locked --no-default-features -p owlagent-storage --features mem0
	cargo check --lib --locked --no-default-features -p owlagent --features mem0
	@graph=$$(cargo tree --locked -p owlagent-storage --no-default-features -e normal --prefix none) && \
	  if printf '%s\n' "$$graph" | grep -Eq '^reqwest '; then \
	    echo 'default owlagent-storage must not activate reqwest' >&2; exit 1; fi
	cargo check --lib --locked --no-default-features -p owlagent-model
	cargo check --lib --locked --no-default-features -p owlagent-model --features testing
	cargo check --lib --locked --no-default-features -p owlagent-model --features oauth
	cargo check --lib --locked --no-default-features -p owlagent-model --features realtime
	cargo check --lib --locked --no-default-features -p owlagent-harness
	cargo check --lib --locked --no-default-features -p owlagent-harness --features testing
	cargo check --lib --locked --no-default-features -p owlagent-harness --features browser
	cargo check --lib --locked --no-default-features -p owlagent-harness --features mcp
	cargo check --lib --locked --no-default-features -p owlagent-harness --features codeact
	cargo check --lib --locked --no-default-features -p owlagent-harness --features browser,codeact
	cargo check --lib --locked --no-default-features -p owlagent-harness --features codeact,mcp
	cargo check --lib --locked --no-default-features -p owlagent-harness --features acp
	cargo check --lib --locked --no-default-features -p owlagent-stream-protocol
	cargo check --lib --locked --no-default-features -p owlagent-stream-protocol --features acp
	cargo check --lib --locked --no-default-features -p owlagent-stream-protocol --features realtime
	cargo check --lib --locked --all-features -p owlagent-stream-protocol
	cargo check --lib --locked --no-default-features -p owlagent --features stream-protocol
	cargo check --lib --locked --no-default-features -p owlagent --features acp,realtime,stream-protocol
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
	cargo check --lib --locked --no-default-features -p owlagent --features oauth
	cargo check --lib --locked --no-default-features -p owlagent --features mcp
	cargo check --lib --locked --no-default-features -p owlagent --features testing
	cargo check --lib --locked --no-default-features -p owlagent --features full,prices,testing
	@set -e; \
	  graph=$$(cargo tree --locked -p owlagent --no-default-features --target all -e normal --prefix none --format '{p} [{f}]'); \
	  if printf '%s\n' "$$graph" | grep -Eq '^(owlagent-(envd-client|stream-protocol|prices)|opentelemetry[^ ]*) |^owlagent(-[^ ]+)? .*\[([^]]*,)?(acp|browser|codeact|docker|e2b|envd|mcp|mem0|oauth|otel|realtime|testing)(,|\])'; then \
	    echo 'default facade must not select optional OwlAgent crates, features, or telemetry' >&2; exit 1; fi; \
	  for feature in acp realtime; do \
	    graph=$$(cargo tree --locked -p owlagent --no-default-features --features $$feature --target all -e normal --prefix none --format '{p} [{f}]'); \
	    if printf '%s\n' "$$graph" | grep -Eq '^owlagent-stream-protocol '; then \
	      echo "facade $$feature must not activate stream-protocol" >&2; exit 1; fi; \
	    graph=$$(cargo tree --locked -p owlagent --no-default-features --features $$feature,stream-protocol --target all -e normal --prefix none --format '{p} [{f}]'); \
	    if ! printf '%s\n' "$$graph" | grep -Eq "^owlagent-stream-protocol .*\[([^]]*,)?$$feature(,|\])"; then \
	      echo "facade $$feature with stream-protocol must forward $$feature to owlagent-stream-protocol" >&2; exit 1; fi; \
	  done
	@set -e; \
	  full=$$(cargo tree --locked -p owlagent --no-default-features --features full --target all -e normal --prefix depth --format '{p} [{f}]'); \
	  expanded=$$(cargo tree --locked -p owlagent --no-default-features --features mem0,stream-protocol,envd-client,oauth,realtime,docker,e2b,browser,mcp,codeact,acp,otel --target all -e normal --prefix depth --format '{p} [{f}]'); \
	  full=$$(printf '%s\n' "$$full" | sed '1s/,full,/,/'); \
	  if [ "$$full" != "$$expanded" ]; then \
	    echo 'full must match the explicit twelve-feature normal dependency graph' >&2; \
	    exit 1; fi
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
	@graph=$$(cargo tree --locked -p owlagent --no-default-features --features full --target all -e normal --prefix none --format '{p} [{f}]') && \
	  printf '%s\n' "$$graph" | grep -Eq '^opentelemetry ' && \
	  ! printf '%s\n' "$$graph" | grep -Eq '^opentelemetry[_-]'

rust-test: ## Test workspace and isolated embedding combinations
	cargo test --workspace --no-default-features --locked
	cargo test --workspace --all-features --locked
	cargo test --locked -p owlagent --no-default-features --test hosted_flow
	cargo test --locked -p owlagent --no-default-features --features full,prices,testing --test full_host
	cargo test --locked --no-default-features -p owlagent-storage --features mem0
	cargo test --lib --test realtime --locked --no-default-features -p owlagent-model --features realtime
	cargo test --locked --no-default-features -p owlagent-prices --features refresh
	cargo test --locked --no-default-features -p owlagent-harness --features otel --lib --test otel
	cargo test --locked --no-default-features -p owlagent-stream-protocol --features acp
	cargo test --locked --no-default-features -p owlagent-stream-protocol --features realtime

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

.PHONY: app-check app-test app-deny
app-check: ## Validate application formatting and lint all targets
	cargo fmt --manifest-path app/Cargo.toml --all -- --check
	cargo clippy --manifest-path app/Cargo.toml --workspace --all-targets --all-features --locked -- -D warnings

app-test: ## Test the application and its release tool
	$(PYTHON) app/scripts/test_prepare_app_release.py
	cargo test --manifest-path app/Cargo.toml --workspace --locked

app-deny: ## Check the application dependency graph
	cargo deny --manifest-path app/Cargo.toml --config app/deny.toml --locked check

.PHONY: app-webui-install app-webui-check app-webui-build
app-webui-install: ## Install locked application WebUI dependencies
	cd app/frontend/webui && $(PNPM) install --frozen-lockfile

app-webui-check: ## Check the browser contract, types, lint, tests and licenses
	cd app/frontend/webui && $(PNPM) check

app-webui-build: ## Build and precompress the embedded application WebUI
	cd app/frontend/webui && $(PNPM) build
