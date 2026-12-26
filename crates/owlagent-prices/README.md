# owlagent-prices

`owlagent-prices` adapts the MIT-licensed `genai-prices` 0.4.1 calculator to the
`owlagent-core::CostCatalog` interface. The default build is offline and includes the full
bundled dataset (47 providers and 2,540 models). Use `bundled()` for the shared immutable
catalog or `from_json(bytes)` for a v2 provider array or a complete v3 `{units, providers}`
artifact.

```rust
use owlagent_core::{CostCatalog, ModelCostInput, ModelCostQuote};

fn quote(input: &ModelCostInput) -> ModelCostQuote {
    owlagent_prices::bundled().evaluate(input)
}
```

Imported tariffs yield `ModelCostQuote::Estimated` in USD, with the matched provider and
model and calculator warnings. `Usage` supplies inclusive input and output, cache writes
split by 5-minute and 1-hour retention, reasoning and known audio overlaps. `PriceContext`
carries measured labels such as served tier or speed. Calculations select time-dependent
pricing at request start. Missing direction totals and inconsistent counts decline pricing.

Use `PriceOverlay::set` to replace all routes, windows and tiers for an exact served
provider/model pair with Host-owned `PricingRuleFamily` values. A matching Host rule yields
`Applied` with its exact decimal amount and rule ID. An empty replacement masks the pair.
Exact rules can price total cache writes; `PriceOverlay::set` rejects separate 5-minute and
1-hour cache-write tariffs. Use `with_overlay` for a static catalog or
`PriceCache::set_overlay` for a live cache.

## Refresh

Enable the `refresh` feature to use `PriceCache`. The default source is the raw GitHub v3
artifact. Open without network access, then refresh at a Host-selected boundary:

```rust,ignore
use std::path::PathBuf;
use owlagent_prices::PriceCache;

let cache = PriceCache::builder()
    .disk(PathBuf::from("prices.cache"))
    .open()
    .await?;
let snapshot = cache.refresh_if_due().await?;
println!("{}", snapshot.revision);
```

Successful checks remain fresh for one hour. Concurrent due checks share a request; HTTP 304
renews freshness without changing the revision. Failure preserves the last valid snapshot and
backs off for one minute. `force_refresh` bypasses those timers. A disk path retains the last
valid body and validator across startup; `disk_load_error()` reports why the bundle was used
instead. `current`, `current_catalog` and `handle` perform no I/O. A Host can run `run_until`
on its executor with a cancellation token.

For a mirror, supply `HttpPriceSource::new` with an HTTPS URL. The client disables proxies,
redirects and retries and caps identity bodies at 4 MiB. Use `new_with_access` to authorize an
individual private mirror; cloud metadata addresses stay denied.

Configure a Harness with `ModelCostPolicy::Catalog` for a fixed snapshot or
`ModelCostPolicy::Live(Arc::new(cache.handle()))` to adopt updates at root Run admission.
Inline children use the same frozen revision. For a suspended generation, rebind the original
snapshot with `RunBindings::with_cost_catalog` if the cache has advanced.
