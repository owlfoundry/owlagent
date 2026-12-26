---
title: 用量核算与模型价格版本固定
description: 查看真实用量、用内置费率估算费用，并显式刷新或覆盖价格目录。
---

# 用量与计价

派发前逐次检查生成请求，再按固定价格目录计价。基础执行框架负责计量；启用 `prices` 可使用 `genai-prices` 0.4.1 的离线价格目录。宿主提供 `admission: Arc<dyn GenerationAdmission>`。

## 为智能体固定价格版本

```rust
use owlagent::{Agent, bundled_prices};

let agent = Agent::builder("metered")
    .pricing(bundled_prices())
    .build()?;
let bindings = bindings.with_generation_admission(admission);
let result = agent.run(input).host(bindings).await?;
```

宿主通过 `GenerationAdmission::admit` 拒绝派发，或返回可携带 `RequestBudget` 的 `AdmittedGeneration`。结算结果不明时，按模型调用 ID 核对。`result.usage` 给出本次运行的用量增量。`result.usage_snapshot.records` 保存账本截至当前的累计记录，包括实际服务模型、用量计数和估价；跨运行汇总时，不要逐次相加这些快照。

```mermaid 先接纳再派发，按固定价格目录计算返回的用量。
flowchart TD
    A[宿主接纳] --> D[模型派发]
    D --> U[用量记录]
    C[固定价格目录] --> U
```

`Some(0)` 表示测量值为零，`None` 表示未知。导入费率返回 `ModelCostQuote::Estimated` 估价，宿主精确费率返回 `ModelCostQuote::Applied`。无法计价时没有金额。自定义费率需要跨检查点恢复时，使用 `ModelCostPolicy::VersionedCustom` 并指定稳定版本。

## 由宿主定时刷新

改用 `prices-refresh`，它已包含 `prices`。`PriceCache::builder()` 默认使用 `DEFAULT_SOURCE_URL` 指向的 GitHub raw v3 数据。按宿主计划调用同一个缓存的 `refresh_if_due`。默认一小时内直接复用缓存，不发 HTTP 请求：

```rust
use std::sync::Arc;
use owlagent::{Agent, PriceCache, harness::composition::ModelCostPolicy};

let cache = PriceCache::builder().open().await?;
let agent = Agent::builder("metered")
    .pricing(ModelCostPolicy::Live(Arc::new(cache.handle())))
    .build()?;
cache.refresh_if_due().await?;
```

打开缓存时直接读取内置价格或有效的磁盘快照，不发送 HTTP 请求。检查成功后重新计算有效期，HTTP 304 也算成功。刷新失败时继续使用最近的有效快照。

根运行在接纳时固定快照，内联子运行继承同一版本。若供应商暂停生成，保留当时的价格目录；缓存更新后，用 `RunBindings::with_cost_catalog` 重新绑定原目录再恢复。恢复供应商暂停的生成时，将 `request.resume_usage` 设为 `true`。

访问获准的内网 HTTPS 镜像时，用 `HttpPriceSource::new_with_access` 显式设置 `PrivateNetworkAccess::AllowLocal`；云元数据地址仍不可访问。用 `set_overlay` 配置宿主的精确费率。

下一步：[追踪生成延迟](./observability)。
