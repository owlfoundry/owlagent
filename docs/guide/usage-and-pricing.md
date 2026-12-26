---
title: Usage accounting and pinned model pricing
description: Inspect usage evidence, estimate costs with a bundled catalog, and explicitly refresh or overlay a price catalog.
---

# Usage and pricing

Authorize each generation before dispatch and calculate its cost from a fixed catalog. The base harness meters usage. Enable `prices` for the offline catalog and provide `admission: Arc<dyn GenerationAdmission>` from your host.

## Pin prices to a definition

```rust
use owlagent::{harness::{HarnessBuilder, composition::ModelCostPolicy}, prices};

let catalog = prices::bundled();
let agent = HarnessBuilder::<(), String>::new("metered")
    .cost_policy(ModelCostPolicy::Catalog(catalog.clone()))
    .build()?;
let bindings = bindings.with_model_call_check(admission);
let result = agent.run((), input, bindings, Default::default()).await?;
```

The host's `GenerationAdmission::admit` may reject dispatch or return an `AdmittedGeneration` with an optional `RequestBudget`. Reconcile uncertain settlement by model call ID. Read `result.usage_snapshot.records` for the served model, usage counters, and valuation.

```mermaid Admission precedes dispatch. The selected catalog prices the reported usage.
flowchart TD
    A[Host admission] --> D[Dispatch]
    D --> U[Usage record]
    C[Pinned catalog] --> U
```

`Some(0)` is a measured zero. `None` means the counter is unknown. Imported prices produce `Estimated` quotes. Exact Host tariffs produce `Applied` quotes. A declined quote carries no amount. For a host tariff that must survive recovery, use `ModelCostPolicy::VersionedCustom` with a stable revision.

## Refresh on your schedule

Enable `prices-refresh` instead of `prices`. Use one `PriceCache` for the raw GitHub v3 feed. Call `refresh_if_due` on your schedule; it skips HTTP while the catalog is fresh (one hour by default):

```rust
use std::sync::Arc;
use owlagent::{harness::{HarnessBuilder, composition::ModelCostPolicy}, prices::PriceCache};

let cache = PriceCache::github().open().await?;
let agent = HarnessBuilder::<(), String>::new("metered")
    .cost_policy(ModelCostPolicy::Live(Arc::new(cache.handle())))
    .build()?;
cache.refresh_if_due().await?;
```

Each root Run captures the current snapshot at admission, and its inline children use the same revision. If a provider suspends, keep its catalog and pass it to `RunBindings::with_cost_catalog` to resume after the cache advances. A failed refresh keeps the last usable snapshot. Use `HttpPriceSource::new_with_access` with `PrivateNetworkAccess::AllowLocal` for an approved private HTTPS mirror; metadata addresses remain blocked. Use `set_overlay` for exact Host overrides.

Next: [trace generation latency](./observability).
