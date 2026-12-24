# OwlAgent prices

`owlagent-prices` supplies `Arc<owlagent_core::PricingCatalog>` for local cost estimates. The default build uses an embedded snapshot and has no HTTP client or async runtime. With the facade, enable `prices` for `owlagent::prices`, or `prices-refresh` for HTTP updates. Both are opt-in, including when using `full`.

```rust
let catalog = owlagent_prices::bundled();
// Use catalog with owlagent_core::evaluate_cost or pin it in a ModelCostCapability.
```

Use `compile` for a supplied genai-prices artifact, selecting `DataFormat::V2` or the frozen `DataFormat::V1`. `CompileOptions::default()` uses strict mode: unknown fee dimensions isolate affected cards and daily rates isolate the relevant model or tier. Inspect `diagnostics` for pricing gaps. Cache-write TTL rates require known zero cache writes. Select `UnsupportedPolicy::TokenOnly` only for workloads with no separately billed non-token usage.

Imported estimates cover ordinary, non-batch generation. Variants that require unavailable context such as speed or routing isolate the affected windows or tiers. Matching is exact. The compiler retains canonical and finite aliases from the feed. Use `ServedBinding` to assert that a specific served provider/model (and optional route) uses a particular canonical rate card. Regex and cross-provider fallback are not used automatically.

## Live refresh

With `refresh`, create one updater and distribute a clone of its read handle to independent Agent builders:

```rust
async fn refresh() -> Result<(), Box<dyn std::error::Error>> {
    use owlagent_prices::{CompileOptions, HttpPriceSource, PriceUpdater};

    let mut updater = PriceUpdater::new(CompileOptions::default())?;
    let reader = updater.handle();
    let source = HttpPriceSource::upstream()?;

    // The Host owns scheduling and cancellation. Existing catalog pins remain valid.
    updater.refresh(&source).await?;
    let next_catalog = reader.snapshot().catalog.clone();
    Ok(())
}
```

`HttpPriceSource::new` takes a plain HTTPS mirror URL and explicit format. `PriceUpdater::apply_source` accepts validated input bytes from the Host without HTTP. The updater retains the last valid catalog on failure, including when the feed exceeds the compilation budget. A missing model can fall back to the bundle; a missing bundled alias follows the current canonical card if available. A standard-tier alias follows the current base rate; an explicit live mask prevents fallback. `PriceOverlay::set` replaces all pricing for an exact provider/model; omit a tier to remove it or supply an empty replacement to mask the entire key.

## Bundled data

The curated `data/prices.json` is derived from [pydantic/genai-prices v2](https://github.com/pydantic/genai-prices/blob/8ab48c28698bb6335d50b02bd9766f2149d1d9cc/prices/new_data/v2/data.json), commit `8ab48c28698bb6335d50b02bd9766f2149d1d9cc`. It preserves rate fields, dates, variants and matching clauses. The upstream [MIT notice](data/LICENSE-MIT) ships with the data.

From the repository root, run `python3 scripts/prices/bundled.py --sync` to regenerate from the pinned revision, or `python3 scripts/prices/bundled.py --check` to check the reviewed SHA-256 pins for both the compact snapshot and the complete MIT notice offline. Cargo builds use the checked-in file.
