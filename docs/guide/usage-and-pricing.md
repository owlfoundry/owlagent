---
title: Usage accounting and pinned model pricing
description: Inspect usage evidence, apply a bundled tariff, and explicitly refresh or overlay a price catalog.
---

# Usage and pricing

**Features:** Base for metering and core valuation; `prices` for the offline catalog and `prices-refresh` for explicit HTTP refresh. Choose a `ModelCostPolicy` on the Agent. For Host admission before provider dispatch, pass an `Arc<dyn model::GenerationAdmission>` to `RunBindings::with_model_call_check`. On success, `admit` returns an `AdmittedGeneration` with an optional `RequestBudget`. The budget callback receives the generation disposition, and the Host can reconcile unacknowledged work by call ID.

## Pin and inspect a valuation

```rust
use owlagent::{harness::{HarnessBuilder, composition::ModelCostPolicy}, prices};

let catalog = prices::bundled();
let agent = HarnessBuilder::<(), String>::new("metered")
    .cost_policy(ModelCostPolicy::Catalog(catalog.clone()))
    .build()?;
```

Read `result.usage_snapshot.records` for provider, served model, normalized counters and valuation. The `full_host` test checks the Harness valuation of a scripted `openai/gpt-5.3` generation for `ModelCostQuote::Applied` with the pinned catalog revision. Cache count `Some(0)` means a measured zero; `None` means unknown. Declined or failed valuation has no amount. Host reporters can publish deltas or full snapshots and deduplicate by contribution identity and revision across recovery.

The base facade also accepts a Host-built `core::PricingCatalog` or a `ModelCostPolicy::VersionedCustom` policy. Give a custom policy a stable revision when it must survive checkpoint recovery, and test exact decimal amounts as in `hosted_flow`.

## Refresh and override explicitly

With `prices-refresh`, build a Host-owned `PriceUpdater` and configure an `HttpPriceSource` for the desired feed and HTTP policy. Schedule `updater.refresh(&source).await` in the Host: conditional validation uses the source ETag when available; unchanged or failed refresh leaves the usable snapshot in place. Use `PriceOverlay` with `set_overlay` to override selected model keys and `PriceHandle::snapshot()` to read the atomic effective catalog. Pin its revision for new Agent definitions and keep an admitted Run on its original revision.
