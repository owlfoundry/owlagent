---
title: Meter model usage and pin model prices per run
description: Authorize generation budgets, read incremental versus ledger usage, and apply bundled or Host-authored pricing in OwlAgent.
---

# Usage and pricing

Meter every model generation and choose which price revision to use for each Run. The base SDK tracks usage; enable `prices` for an offline catalog or `prices-refresh` to also refresh it over HTTP. The Harness records usage and computes quotes. The Host authorizes generation, owns budget reservations, and decides how to settle charges.

## Start with an offline catalog

`bundled_prices()` exposes the bundled `genai-prices` 0.4.1 dataset with 47 providers and 2,540 models. Pin it on the Agent definition to produce estimates with no runtime price lookup. The same model can run with `.unpriced()` when you only need token counts.

```rust
use owlagent::harness::run::StreamTruncated;
use owlagent::{Agent, RunBindings, RunInput, RunResult, bundled_prices};

async fn metered_run(
    bindings: RunBindings<'_>,
    input: RunInput,
) -> Result<RunResult<String>, Box<dyn std::error::Error>> {
    let agent = Agent::builder("metered")
        .pricing(bundled_prices())
        .build()?;
    let result: Result<_, StreamTruncated> = agent.run(input).host(bindings).await;
    Ok(result?)
}
```

## Read counts and quotes together

`Usage` uses optional fields: `Some(0)` is a measured zero; `None` is an unknown count. Treat cache reads and writes as input breakdowns and reasoning tokens as an output breakdown. `cache_write_5m_tokens` and `cache_write_1h_tokens` are separate subsets of cache writes. Adding those buckets to inclusive input would count the same tokens twice. When investigating a quote, compare the served route and normalized counters with the provider's reported evidence.

| Read from the Run               | Meaning                                       | Use it for                                                   |
| ------------------------------- | --------------------------------------------- | ------------------------------------------------------------ |
| `result.usage`                  | This Run's increment over its entry baseline  | Per-Run dashboard and request budget                         |
| `result.usage_snapshot.records` | Ledger records cumulative for the usage scope | Durable reconciliation by contribution identity and revision |
| `result.pending_usage`          | Outstanding accounting evidence               | A follow-up query to the original accounting owner           |

A provider can report cumulative usage after resuming across Runs. The full record belongs in the ledger; only the new increment belongs on the successor's per-Run report. Store ledger entries by stable contribution identity and replace older revisions. This handles late final counters and avoids summing the same usage across snapshots.

`PriceContext` preserves serving attributes such as tier, speed, and processing mode. If you value detached usage with `ModelCostInput`, call `merge_host_defaults` on the observed context to supply missing fields while preserving what the adapter saw. Keep these quote categories separate when presenting costs:

| `ModelCostQuote`                   | What to display                                                                                |
| ---------------------------------- | ---------------------------------------------------------------------------------------------- |
| `Estimated`                        | An imported catalog estimate with its currency, matched model, and any warnings                |
| `Applied`                          | The exact amount from your Host rule, with the currency, revision provenance, and matched rule |
| `Declined`                         | The usage and why it could not be valued, such as conflicting or unsupported counters          |
| `Failed`, `Disabled`, `NotReached` | The valuation state; no amount was produced                                                    |

## Admit requests with a Host budget

Use `GenerationAdmission` when multiple Runs share a quota or you must verify a model route before dispatch. Set the Host's `require_generation_admission` policy and attach the callback below. It is invoked for a new generation, including retries that create a new generation, fallback, review, and compaction. Keep the allocation and reservation in a single Host transaction. `RequestBudget::finish` receives the final disposition; persist enough identity to reconcile a hold when acknowledgement is lost.

The application-owned `Quota` adapter allocates a unique `ModelCallId` and returns a reservation for that exact request. Its abandonment handler should enqueue reconciliation by the stored call ID.

```rust
use owlagent::model::{
    AdmittedGeneration, GenerationAdmission, GenerationAdmissionRequest, PendingGeneration,
    RequestBudget,
};
use owlagent::{BoxFuture, RunBindings, SafeFailure, core::ModelCallId};
use std::sync::Arc;

type Reservation = (ModelCallId, Box<dyn RequestBudget>);
trait Quota: Send + Sync + 'static {
    fn reserve(
        &self,
        request: GenerationAdmissionRequest,
    ) -> BoxFuture<'_, Result<Reservation, SafeFailure>>;
    fn enqueue_reconciliation(&self, pending: PendingGeneration);
}
struct Gate<Q>(Arc<Q>);
impl<Q: Quota> GenerationAdmission for Gate<Q> {
    fn admit(
        &self,
        request: GenerationAdmissionRequest,
    ) -> BoxFuture<'_, Result<AdmittedGeneration, SafeFailure>> {
        Box::pin(async move {
            let binding = request.binding.clone();
            let (id, reservation) = self.0.reserve(request).await?;
            let quota = self.0.clone();
            Ok(AdmittedGeneration::new(
                binding,
                id,
                Some(reservation),
                move |pending| {
                    quota.enqueue_reconciliation(pending);
                },
            ))
        })
    }
}
fn bind_quota<Q: Quota>(bindings: RunBindings<'_>, quota: Arc<Q>) -> RunBindings<'_> {
    bindings.with_generation_admission(Arc::new(Gate(quota)))
}
```

## Refresh independently from execution

With `prices-refresh`, open one `PriceCache` at service startup. The default source is the raw GitHub v3 feed at `DEFAULT_SOURCE_URL`. By default `open()` reads the bundle. With `.disk(path)`, it prefers a valid disk snapshot. Both paths start offline. Run `refresh_if_due()` from a Host timer or scheduled job. The default one-hour freshness window and one-minute failure backoff bound requests; a matching ETag and HTTP 304 extend freshness. A validated update atomically replaces the disk cache when one is configured. A failed check leaves the last good snapshot available.

```rust
use owlagent::harness::composition::ModelCostPolicy;
use owlagent::{Agent, PriceCache};
use std::{path::PathBuf, sync::Arc};

async fn metered_service(path: PathBuf) -> Result<(Agent, PriceCache), Box<dyn std::error::Error>> {
    let cache = PriceCache::builder().disk(path).open().await?;
    let agent = Agent::builder("metered")
        .pricing(ModelCostPolicy::Live(Arc::new(cache.handle())))
        .build()?;
    Ok((agent, cache))
}

async fn refresh_tick(cache: &PriceCache) -> Result<(), Box<dyn std::error::Error>> {
    let snapshot = cache.refresh_if_due().await?;
    println!("pricing revision: {}", snapshot.revision);
    Ok(())
}
```

The root Run freezes an immutable catalog at admission, and its inline children share that revision. If a service must persist the exact catalog it chose, read `cache.current_catalog()`, record its revision, and bind that same catalog with `with_cost_catalog` before the Run starts. Retain the revision and a way to recover its rules for the lifetime of resumable provider work.

## Apply a contract rate and pin it across recovery

`HostTariffCatalog` evaluates exact time-bounded tariff rules in decimal currency. Use it alone for a Host-owned rate card, or build a `PriceOverlay` for one exact provider and served model key and apply it with `cache.set_overlay(overlay)`. Each overlay entry replaces the whole key; include all tiers and routes you intend to cover. Use `ModelCostPolicy::VersionedCustom` for a calculation that needs additional dimensions, such as exact per-retention cache write rates. Give the evaluator a stable revision reflecting its inputs.

Load and validate your versioned rate card at service startup. Pass the existing Host overlay to this helper to preserve rules for other keys. The catalog key identifies the served provider and model; each replacement rule must match the same key and may narrow it to an exact route. Record the returned revision for reconciliation.

```rust
use owlagent::{
    PriceCache,
    core::HostTariffCatalog,
    prices::{PriceError, PriceKey, PriceOverlay},
};

fn publish_contract_rate(
    cache: &PriceCache,
    mut overlay: PriceOverlay,
    key: PriceKey,
    rate_card: &HostTariffCatalog,
) -> Result<String, PriceError> {
    overlay.set(key, rate_card.rules().to_vec())?;
    Ok(cache.set_overlay(overlay).revision.to_string())
}
```

A suspended provider generation keeps the original usage identity and price revision. Restore the exact cut under fresh authority, reattach the original generation permit through `RestoreAuthority`, and bind the retained catalog while setting `resume_usage = true`. An ordinary continuation such as a new question can start a fresh usage scope.

```rust
use owlagent::harness::checkpoint::{CheckpointCandidate, RestoreRequest};
use owlagent::{RunBindings, core::CostCatalog};
use std::sync::Arc;

fn continue_priced<'a>(
    bindings: RunBindings<'a>,
    cut: Arc<CheckpointCandidate>,
    catalog: Arc<dyn CostCatalog>,
) -> (RunBindings<'a>, RestoreRequest) {
    let mut request = RestoreRequest::new(cut);
    request.resume_usage = true;
    (bindings.with_cost_catalog(catalog), request)
}
```

Pass the result into `agent.resume(request).host(bindings)`, following [Host recovery](./host-runs). Look up unresolved settlements by the original model call ID and keep old snapshots out of per-Run totals. For live graphs of latency and outcomes, continue to [observability](./observability).
