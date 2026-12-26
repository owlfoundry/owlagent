---
title: 计量模型用量并为每次运行固定价格版本
description: 按预算核准模型生成请求，区分运行增量与账本用量，并在 OwlAgent 中使用内置或宿主费率。
---

# 用量与计价

为每次模型生成记录用量，并为本次运行选择合适的价格版本。基础 SDK 自带用量计量；启用 `prices` 可使用离线目录，启用 `prices-refresh` 则还可通过 HTTP 刷新。Harness 记录用量并报价，宿主负责生成准入、预算预留和最终结算。

## 从离线目录开始

`bundled_prices()` 提供随 SDK 附带的 `genai-prices` 0.4.1 数据集，覆盖 47 个供应商、2,540 个模型。在智能体定义中固定该目录，即可估算费用，无需在运行时查价。如果只需计数，可以给同一个模型使用 `.unpriced()`。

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

## 同时查看计数与报价

`Usage` 的计数是可选值：`Some(0)` 表示实测为零，`None` 表示未知。缓存读写属于输入明细，推理 token 属于输出明细。`cache_write_5m_tokens` 和 `cache_write_1h_tokens` 是两类互不重叠的缓存写入，把它们再加进已经包含缓存的输入总量会重复计数。排查报价时，用实际服务路由和归一化计数对照供应商提供的证据。

| 运行结果字段                    | 含义                       | 用途                         |
| ------------------------------- | -------------------------- | ---------------------------- |
| `result.usage`                  | 本次运行相对于起点的增量   | 单次运行看板和请求预算       |
| `result.usage_snapshot.records` | 当前用量范围的累计账本记录 | 按贡献标识与版本持久化并对账 |
| `result.pending_usage`          | 尚待结算的用量证据         | 向原计量所有者查询后续结果   |

供应商跨运行恢复后可能上报累计用量。完整记录进入账本，后继运行的报表只计新增用量。用稳定的贡献标识保存记录，以新版本替换旧版本，既能接纳延迟到达的最终计数，也能避免把多个快照重复相加。

`PriceContext` 保留实际服务的档位、速度和处理模式等属性。用 `ModelCostInput` 单独计价时，可在观测到的上下文上调用 `merge_host_defaults`，补全缺少的键，同时保留适配器观测到的值。费用界面应区分以下报价：

| `ModelCostQuote`                   | 建议展示                                             |
| ---------------------------------- | ---------------------------------------------------- |
| `Estimated`                        | 导入目录的估算值、币种、匹配模型及警告               |
| `Applied`                          | 宿主规则得出的精确金额，以及币种、版本来源和命中规则 |
| `Declined`                         | 用量和无法计价的原因，例如计数冲突或暂不支持         |
| `Failed`、`Disabled`、`NotReached` | 计价状态，未产生金额                                 |

## 按宿主预算核准生成请求

多个运行共享额度，或派发前必须确认模型路由时，用 `GenerationAdmission`。在宿主配置中设置 `require_generation_admission`，并绑定下面的回调。每次新生成都要经过该回调；重试触发的新生成、备用模型、审查和压缩也在此范围内。宿主应在同一事务中分配身份并预留额度。`RequestBudget::finish` 接收处置结果；持久保存关联标识，以便确认回执丢失后仍能对账。

下面的 `Quota` 是业务自己的适配器，为精确请求分配唯一的 `ModelCallId` 并返回额度预留。回收回调应按保存的调用 ID 将未结事项送入对账队列。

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

## 将刷新与运行分开

启用 `prices-refresh` 后，在服务启动时打开一个 `PriceCache`。默认来源是 `DEFAULT_SOURCE_URL` 指向的 GitHub raw v3 数据。`open()` 默认读取内置目录；配置 `.disk(path)` 后优先使用有效的磁盘快照。两种方式都可离线启动。由宿主计时器或定时任务调用 `refresh_if_due()`。默认新鲜期为一小时，失败退避为一分钟；ETag 匹配且返回 HTTP 304 时延长新鲜期。配置了磁盘缓存时，验证过的新版本会原子替换本地缓存；刷新失败时继续提供上一次有效快照。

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

根运行在准入时冻结一个不可变目录，内联子运行复用该版本。如果服务必须保存自己实际选中的目录，可以先读取 `cache.current_catalog()` 并记录版本，再在启动前用 `with_cost_catalog` 绑定同一个实例。在可恢复的供应商工作结束前，保留该版本和重建费率所需的资料。

## 应用合同费率并在恢复时延续

`HostTariffCatalog` 按生效时间窗和精确十进制费率计算金额。需要独立的宿主费率表时可直接使用它；需要覆盖某个供应商和实际服务模型时，构造相应的 `PriceOverlay`，再调用 `cache.set_overlay(overlay)`。覆盖按整个 key 替换，记得纳入所有希望提供的档位和路由。若计算需要额外维度，例如给不同缓存写入保留期制定精确费率，可选用 `ModelCostPolicy::VersionedCustom`，并为计算器分配能反映其输入规则的稳定版本。

在服务启动时加载并校验带版本的费率表。调用下列函数时传入现有的宿主覆盖表，以保留其他 key 的规则。目录 key 由实际服务的供应商和模型组成；每条替换规则都要匹配同一个 key，还可以限定到精确路由。记录返回的版本，便于后续对账。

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

恢复供应商暂停的生成时，沿用原用量标识和价格版本。用当前权限恢复精确检查点，通过 `RestoreAuthority` 重新绑定原生成许可，绑定保留的目录并设置 `resume_usage = true`。追加普通问题等类型的继续运行，可以开启新的用量范围。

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

按[宿主恢复流程](./host-runs)将结果交给 `agent.resume(request).host(bindings)`。用原模型调用 ID 查询尚未确认的结算，单次运行合计只统计增量。延迟和结果看板见[可观测性](./observability)。
