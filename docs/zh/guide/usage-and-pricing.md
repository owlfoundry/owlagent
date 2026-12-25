---
title: 用量核算与模型价格版本固定
description: 查看真实用量、应用内置费率，并显式刷新或覆盖价格目录。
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

`Some(0)` 表示测量值为零，`None` 表示未知。无法计价时没有金额。自定义费率需要跨检查点恢复时，使用 `ModelCostPolicy::VersionedCustom` 并指定稳定版本。

## 由宿主定时刷新

改用 `prices-refresh`，它已包含 `prices`。宿主保留同一个更新器，后续条件请求即可复用 ETag。只在计划时间调用刷新步骤：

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

刷新失败后旧快照仍可使用。新定义可采用 `snapshot.catalog.clone()`，已接纳的运行继续用原版本。访问获准的内网 HTTPS 镜像时需显式设置 `PrivateNetworkAccess::AllowLocal`，云元数据地址仍不可访问。用 `set_overlay` 应用宿主覆盖规则。

下一步：[追踪生成延迟](./observability)。
