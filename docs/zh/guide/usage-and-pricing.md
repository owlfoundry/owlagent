---
title: 用量核算与模型价格版本固定
description: 查看真实用量、用内置费率估算费用，并显式刷新或覆盖价格目录。
---

# 用量与计价

派发前逐次检查生成请求，再按固定价格目录计价。基础执行框架负责计量；启用 `prices` 可使用离线价格目录。宿主提供 `admission: Arc<dyn GenerationAdmission>`。

## 为智能体固定价格版本

```rust
use owlagent::{harness::{HarnessBuilder, composition::ModelCostPolicy}, prices};

let catalog = prices::bundled();
let agent = HarnessBuilder::<(), String>::new("metered")
    .cost_policy(ModelCostPolicy::Catalog(catalog.clone()))
    .build()?;
let bindings = bindings.with_model_call_check(admission);
let result = agent.run((), input, bindings, Default::default()).await?;
```

宿主通过 `GenerationAdmission::admit` 拒绝派发，或返回可携带 `RequestBudget` 的 `AdmittedGeneration`。结算结果不明时，按模型调用 ID 核对。从 `result.usage_snapshot.records` 查看实际服务模型、用量和计价结果。

```mermaid 先接纳再派发，按固定价格目录计算返回的用量。
flowchart TD
    A[宿主接纳] --> D[模型派发]
    D --> U[用量记录]
    C[固定价格目录] --> U
```

`Some(0)` 表示测量值为零，`None` 表示未知。导入费率返回 `Estimated` 估价，宿主精确费率返回 `Applied`。无法计价时没有金额。自定义费率需要跨检查点恢复时，使用 `ModelCostPolicy::VersionedCustom` 并指定稳定版本。

## 由宿主定时刷新

改用 `prices-refresh`，它已包含 `prices`。用同一个 `PriceCache` 缓存 GitHub raw v3 数据，按宿主计划调用 `refresh_if_due`。默认一小时内直接复用缓存，不发 HTTP 请求：

```rust
use std::sync::Arc;
use owlagent::{harness::{HarnessBuilder, composition::ModelCostPolicy}, prices::PriceCache};

let cache = PriceCache::github().open().await?;
let agent = HarnessBuilder::<(), String>::new("metered")
    .cost_policy(ModelCostPolicy::Live(Arc::new(cache.handle())))
    .build()?;
cache.refresh_if_due().await?;
```

根 Run 接纳时固定当前快照，同步子 Run 继承同一版本。若供应商暂停生成，保留当时的价格目录；缓存更新后，用 `RunBindings::with_cost_catalog` 重新绑定原目录再恢复。刷新失败时继续使用最近的有效快照。访问获准的内网 HTTPS 镜像时，用 `HttpPriceSource::new_with_access` 显式设置 `PrivateNetworkAccess::AllowLocal`；云元数据地址仍不可访问。用 `set_overlay` 配置宿主的精确费率。

下一步：[追踪生成延迟](./observability)。
