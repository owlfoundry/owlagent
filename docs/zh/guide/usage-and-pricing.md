---
title: 用量核算与模型价格版本固定
description: 查看真实用量、应用内置费率，并显式刷新或覆盖价格目录。
---

# 用量与计价

**Feature：**用量计量和核心计价属于基础能力；`prices` 提供离线目录，`prices-refresh` 提供显式 HTTP 刷新。为 Agent 选定 `ModelCostPolicy`，再将 `Arc<dyn model::GenerationAdmission>` 传给 `RunBindings::with_model_call_check`，由宿主在派发前做接纳检查。`admit` 成功时返回 `AdmittedGeneration`，其中可包含 `RequestBudget`。预算回调接收生成的处置结果；结算未获确认时，宿主可按调用 ID 核对。

## 固定计价版本并检查结果

```rust
use owlagent::{harness::{HarnessBuilder, composition::ModelCostPolicy}, prices};

let catalog = prices::bundled();
let agent = HarnessBuilder::<(), String>::new("metered")
    .cost_policy(ModelCostPolicy::Catalog(catalog.clone()))
    .build()?;
```

通过 `result.usage_snapshot.records` 查看供应商、实际服务模型、规范化计数与计价。`full_host` 用 `openai/gpt-5.3` 脚本生成的记录，验证 Harness 的 `ModelCostQuote::Applied` 和固定的目录版本。缓存计数 `Some(0)` 表示实测为零，`None` 表示未知。拒绝计价或计价失败时没有金额。宿主可上报增量或完整快照，并在恢复时使用计量条目标识与版本去重。

基础统一入口也接受宿主构建的 `core::PricingCatalog`，或 `ModelCostPolicy::VersionedCustom` 自定义策略。需要跨检查点恢复的自定义策略应提供稳定版本，并参考 `hosted_flow` 验证精确十进制金额。

## 显式刷新和覆盖

启用 `prices-refresh`，在宿主内创建 `PriceUpdater`，并用 `HttpPriceSource` 配置数据源和 HTTP 策略。由宿主调度 `updater.refresh(&source).await`：有 ETag 时发送条件请求；数据未变或刷新失败时保留当前可用快照。通过 `set_overlay` 应用 `PriceOverlay` 覆盖选定模型，再用 `PriceHandle::snapshot()` 原子地读取有效目录。为新的 Agent 定义固定目录版本，已获接纳的运行继续使用原版本。
