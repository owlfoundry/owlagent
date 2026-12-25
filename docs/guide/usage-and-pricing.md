---
title: Usage accounting and pinned model pricing
description: Inspect usage evidence, apply a bundled tariff, and explicitly refresh or overlay a price catalog.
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

`Some(0)` is a measured zero. `None` means the counter is unknown. A declined quote carries no amount. For a host tariff that must survive recovery, use `ModelCostPolicy::VersionedCustom` with a stable revision.

## Refresh on your schedule

Enable `prices-refresh` instead of `prices`. Keep one updater in the host so conditional requests can reuse its ETag. Run the refresh step only when scheduled:

```rust
use owlagent::{
    core::PrivateNetworkAccess,
    prices::{DEFAULT_SOURCE_URL, DataFormat, HttpPriceSource, PriceUpdater},
};

let mut updater = PriceUpdater::new(Default::default())?;
let source = HttpPriceSource::new_with_access(
    DEFAULT_SOURCE_URL, DataFormat::V2, PrivateNetworkAccess::Deny,
)?;
let snapshot = updater.refresh(&source).await?;
println!("{}", snapshot.revision);
```

A failed refresh leaves the previous snapshot available. Pin `snapshot.catalog.clone()` for new definitions and keep admitted runs on their original revision. For an approved private HTTPS mirror, set `PrivateNetworkAccess::AllowLocal` explicitly; metadata addresses remain off limits. Apply host overrides via `set_overlay`.

Next: [trace generation latency](./observability).
