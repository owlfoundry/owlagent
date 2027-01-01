---
title: 将 OwlAgent 嵌入多租户 Rust 服务
description: 绑定租户权限，在 PostgreSQL 中提交检查点，处理审批请求，通过 SSE 回放 AG-UI 事件。
---

# 构建多租户服务

多个租户共用一份智能体定义，每次请求分别绑定权限和预算。服务保存两类记录：供后续工作进程恢复执行的私有检查点，以及供浏览器重连的受众事件日志。

```mermaid 浏览器断开后，工作进程继续管理运行。
flowchart TD
    H[HTTP] -->|租户与请求 ID| W[工作进程]
    W -->|提交| C[(检查点)]
    C -->|带审批结论恢复| W
    W --> A[AG-UI 事件处理器]
    A --> J[(受众事件日志)]
    J -->|SSE| B[浏览器]
```

## 共享定义，逐次绑定租户

从后端项目开始，以下模块使用 SQLx 操作 PostgreSQL。已认证的用户身份、限定租户范围的数据库访问、模型路由、操作授权和私有对象存储由服务提供。

```bash
cargo add owlagent@0.4 --features prices-refresh,stream-protocol
cargo add futures-util serde_json
cargo add sqlx@0.8 --no-default-features --features postgres,runtime-tokio
```

启动时构建一次智能体并打开 `PriceCache`。下面的 `publish` 是[需要审批的工具](./human-in-the-loop-and-steering)。使用服务端分配、按租户隔离的标识。查找线程前先核验登录人是否属于当前租户。

```rust
use std::sync::Arc;
use owlagent::{Agent, BuildError, CancellationToken, CheckpointBinding, ModelBinding,
    PriceCache, RunBindings, Tool, core::{HistoryScope, LineageId, RunId, ThreadId}};
use owlagent::harness::{
    checkpoint::BoundaryKind,
    run::{BudgetLimits, HostConfiguration, RunAuthority, RunIdentity, RunLimits},
    tools::{EffectGate, ThreadOrdering, ModelToolReviewer},
};

fn shared(publish: Tool) -> Result<Arc<Agent>, BuildError> {
    Agent::builder("release-desk").tool(publish).build().map(Arc::new)
}

fn identity(thread: &str, branch: &str, run: &str, principal: String) -> RunIdentity {
    RunIdentity {
        history: HistoryScope { thread_id: ThreadId::new(thread), lineage_id: LineageId::new(branch) },
        run_id: RunId::new(run), principal,
    }
}

struct TenantRun {
    id: RunIdentity,
    authorize: Arc<RunAuthority>,
    policy: HostConfiguration,
    ordering: Arc<ThreadOrdering>,
    effects: Arc<dyn EffectGate>,
    checkpoint: CheckpointBinding,
}

fn bind<'a>(mut run: TenantRun, model: ModelBinding<'a>, prices: &PriceCache,
            cancel: CancellationToken) -> RunBindings<'a> {
    run.policy.required_boundaries.extend([
        BoundaryKind::BeforeEffect, BoundaryKind::Waiting, BoundaryKind::Terminal,
    ]);
    RunBindings::new(run.id, model, run.authorize, cancel)
        .replace_host_configuration(run.policy)
        .restrict_host_limits(&RunLimits {
            budget: BudgetLimits { requests: Some(8), total_tokens: Some(32_000),
                ..Default::default() }, ..Default::default()
        })
        .with_cost_catalog(prices.current_catalog())
        .with_execution_guards(run.ordering, run.effects)
        .with_model_reviewer(ModelToolReviewer::default())
        .with_checkpoint(run.checkpoint)
}
```

- **权限。** `RunAuthority` 每次接收 `(&RunIdentity, RunUse)`。对 `Model` 核对当前身份和模型路由，对 `Restore` 核对选中的检查点，对 `Effect` 核对目标、方法和原执行授权。同一线程的工作任务共享排序协调器。
- **限额。** 用 `restrict_host_limits` 在租户策略上继续收紧限额。每次请求固定价格目录。恢复供应商暂停的生成时，重新绑定原目录版本和用量归属。租户总预算应在分发前通过生成准入预留。
- **请求归属。** 持久化去重 `(tenant, request_id)`。在工作任务中调用 `agent.run(RunInput::keyed_text("api", request_id, prompt)).host(bindings).stream()`。运行取消令牌由工作任务管理，SSE 处理器管理自己的订阅。

## 在 PostgreSQL 事务中提交检查点

`BoundarySink` 是执行框架在运行边界调用的存储接口。工作进程通过事务取得 `(租户、线程、历史分支)` 的独占写入代次。服务端为这组标识分配唯一的 `scope` 键。把当前 `head` 和 `revision` 固定为写入者的 `predecessor` 和 `base`，将 `seq` 归零，记录新的运行 ID 和代次。`PublicationSelection` 使用同一组值。

```sql
CREATE TABLE run_heads (
    scope text PRIMARY KEY, head text, revision bigint NOT NULL,
    writer text NOT NULL, epoch bigint NOT NULL, seq bigint NOT NULL,
    predecessor text, base bigint NOT NULL, active boolean NOT NULL
);
CREATE TABLE run_cuts (
    scope text REFERENCES run_heads, cut text NOT NULL, revision bigint NOT NULL,
    payload bytea NOT NULL, PRIMARY KEY (scope, cut), UNIQUE (scope, revision)
);
```

两张表都用租户级数据库角色或行级策略隔离。提交前验证所有引用对象并固定其生命周期。撤权与提交使用同一把行锁，撤权时设置 `active = false` 或更新代次。只有获准的写入者能推进当前版本。

```rust
use owlagent::{BoxFuture, SafeFailure, core::{ErrorKind, HistoryScope}};
use owlagent::harness::checkpoint::{BoundarySink, CheckpointCandidate as Cut,
    Publication, PublicationReceipt};
use sqlx::PgPool;
use std::sync::Arc;

struct PgSink { pool: PgPool, scope: String, history: HistoryScope }

fn uncertain() -> Publication {
    Publication::Unknown(SafeFailure::new(ErrorKind::StateOrIntegrity,
        "publication_unknown", "Reconcile the retained checkpoint."))
}

impl PgSink {
    async fn transact(&self, cut: &Cut, publish: bool)
        -> Result<Publication, Box<dyn std::error::Error + Send + Sync>>
    {
        if cut.state().history.scope != self.history { return Ok(Publication::Declined); }
        let id = cut.cut_id().as_str();
        let mut tx = self.pool.begin().await?;
        sqlx::query("SELECT scope FROM run_heads WHERE scope=$1 FOR UPDATE")
            .bind(&self.scope).fetch_one(&mut *tx).await?;
        let saved: Option<(Vec<u8>, i64)> = sqlx::query_as(
            "SELECT payload,revision FROM run_cuts WHERE scope=$1 AND cut=$2")
            .bind(&self.scope).bind(id).fetch_optional(&mut *tx).await?;
        if let Some((bytes, revision)) = saved {
            if &serde_json::from_slice::<Cut>(&bytes)? != cut { return Ok(Publication::Declined); }
            return Ok(Publication::Committed(PublicationReceipt::for_cut(
                cut, revision.try_into()?)));
        }
        if !publish { return Ok(uncertain()); }
        let next: Option<i64> = sqlx::query_scalar(
            "UPDATE run_heads SET head=$2,revision=revision+1,seq=$3
             WHERE scope=$1 AND active AND writer=$4 AND epoch=$5 AND seq<$3
               AND base=$6 AND predecessor IS NOT DISTINCT FROM $7
               AND (seq>0 OR (revision=base AND head IS NOT DISTINCT FROM predecessor))
             RETURNING revision")
            .bind(&self.scope).bind(id).bind(i64::try_from(cut.boundary_seq())?)
            .bind(cut.run_id().as_str()).bind(i64::try_from(cut.writer_epoch())?)
            .bind(i64::try_from(cut.base_revision())?)
            .bind(cut.predecessor_cut_id().map(|key| key.as_str()))
            .fetch_optional(&mut *tx).await?;
        let Some(revision) = next else { return Ok(Publication::Declined) };
        sqlx::query("INSERT INTO run_cuts(scope,cut,revision,payload) VALUES ($1,$2,$3,$4)")
            .bind(&self.scope).bind(id).bind(revision).bind(serde_json::to_vec(cut)?)
            .execute(&mut *tx).await?;
        tx.commit().await?;
        Ok(Publication::Committed(PublicationReceipt::for_cut(cut, revision.try_into()?)))
    }
}

impl BoundarySink for PgSink {
    fn publish(&self, cut: Arc<Cut>) -> BoxFuture<'_, Publication> {
        Box::pin(async move { self.transact(&cut, true).await.unwrap_or_else(|_| uncertain()) })
    }
    fn reconcile(&self, cut: Arc<Cut>) -> BoxFuture<'_, Publication> {
        Box::pin(async move { self.transact(&cut, false).await.unwrap_or_else(|_| uncertain()) })
    }
}
```

用上述提交端和租户的 `StateBlobStore` 构造 `CheckpointBinding::new(selection, compatibility, sink, store)`。`CheckpointCompatibility.definition` 和 `.output` 分别填写稳定版本。首个检查点比对已选前序；同一代次的写入者随后按严格递增的序号推进当前版本。

::: warning 提交回执丢失
`reconcile` 按检查点 ID 查询原始载荷，也能查到中间版本。示例将尚未查到的记录保留为 `Unknown`。核对原事务期间保留检查点及其引用对象。先阻止迟到的提交，再确认拒绝。生产中应区分本地编码与数据库故障，并记录内部原因。
:::

## 提供审批恢复端点

上面的 SQL 适配器负责普通检查点提交。先为它补上暂停批次的认领协议，再启用 `HostConfiguration.deferred_tools_supported` 和 `RunOverrides.deferred_tools = Some(true)`。初始运行和后续运行都要应用这两项配置。

```http
POST /threads/t7/runs/r8/approvals/a9 HTTP/1.1
Content-Type: application/json
Idempotency-Key: decision-371

{"decision":"approve"}
```

1. **认证。** 从会话读取租户和审批人。按服务端已提交的待处理批次查找 `a9`，核对有效期和访问权。保存决策编号，重复请求返回原响应，内容冲突返回 HTTP 409。
2. **准备。** 每个待处理项收集一条决定或外部结果。用已保存的标识组装[类型化恢复请求](./human-in-the-loop-and-steering)。选择新的写入者，通过 `with_restore_authority` 绑定 `RestoreAuthority`。它的 `verify` 核验前序和当前权限，`rebind` 在需要时重新接入暂停的生成任务。
3. **认领。** 在 `BoundarySink` 上启用 `supports_deferred_claim`，实现 `deferred_incarnation`、`verify_deferred`、`deferred_replay` 和 `deferred_decision_current`，核对当前目标、审批结论和执行证据。在 `BoundarySink::claim_deferred` 的同一事务中锁定当前版本与待处理批次，比对历史范围、响应、批次、版本和代次，复核授权、有效期及执行证据，消费批次，保存已接收的检查点与反馈。需要转移用量归属时也在此事务中完成。
4. **分发。** 若其他提交已认领相同反馈，则返回 `Publication::Observed`。由认领成功的工作进程经操作授权继续执行。任务持久化入队后返回 HTTP 202 和新运行 ID，工具完成状态通过事件流通知。

## 通过 SSE 发送运行树事件

为每个受众创建独立观察器，通过 `with_processor` 传入稳定的脱敏策略。工作进程用回调将每个 `ObservationBatch` 先写入日志，再通知 SSE 订阅者。

```rust
use futures_util::StreamExt;
use owlagent::{RunEvent, RunResult, RunStream, stream_protocol::{
    AguiEventProcessor, AguiObserver, display::DisplayIdentity,
    correlation::CallAssociation, observer::ObservationBatch, wire::Event,
}};

type Error = Box<dyn std::error::Error>;

async fn project<F: Future<Output = Result<(), Error>>>(
    mut stream: RunStream<String>, id: &DisplayIdentity,
    audience: impl AguiEventProcessor + Send + Sync + 'static,
    prior: Vec<CallAssociation>,
    mut append: impl FnMut(ObservationBatch) -> F,
) -> Result<RunResult<String>, Error> {
    let mut observer = AguiObserver::run_tree(id.thread.clone(), id.run.clone())
        .with_processor(audience)
        .with_prior_calls(prior)?;
    while let Some(item) = stream.next().await {
        append(observer.observe(&item)?).await?;
        if let RunEvent::Result(done) = item {
            observer.finish()?;
            return Ok(done.result);
        }
    }
    Err("run stream truncated".into())
}

fn sse(position: u64, frame: &Event) -> Result<String, serde_json::Error> {
    Ok(format!("id: {position}\ndata: {}\n\n", serde_json::to_string(frame)?))
}
```

将 `batch.durable` 按顺序从 1 开始编号。把各帧的 `FrameCorrelation`、匹配的 `associations` 和来源 `watermark` 原子保存。瞬时叠加层走实时通道。首轮传入空的 `prior`。后续运行在首次观察前载入该受众尚未得到回复的调用关联。承接结果时，按[帧关联规则](./stream-and-display)附上原调用和原先公开的名称。

`GET /threads/t7/runs/r8/events` 返回 `text/event-stream`。每次连接都重新验证受众权限。用 `sse` 编码**已提交**帧，以持久日志位置作为 `id`。慢客户端可从日志追赶。

进入 `append` 时，`observe` 已推进序号。提交结果不明时，在 `append` 内部保留原批次并对账，确认写入成功后再返回 `Ok`。返回 `Err` 会结束消费循环并释放事件流；观察器无法重放同一个源事件。

## 从展示快照恢复连接

`DisplayFold` 按顺序将事件帧转换成界面条目。在持久位置 `n` 保存 `fold.snapshot()`。从授权日志构造 `ResumeExpected`，包含生产者实例、受众、处理器与保留策略版本、水位、时间和内容可用性。

```rust
use owlagent::stream_protocol::{display::{DisplayError, DisplayFold, DisplaySnapshot,
    FrameCorrelation, FramePosition, ResumeExpected}, wire::Event};

fn reconnect(snapshot: DisplaySnapshot, expected: ResumeExpected<'_>,
             suffix: impl IntoIterator<Item = (u64, Event, FrameCorrelation)>)
    -> Result<DisplayFold, DisplayError>
{
    let mut view = DisplayFold::new(expected.identity.clone());
    view.resume(snapshot, expected)?;
    for (position, frame, correlation) in suffix {
        view.apply(FramePosition::Durable(position), frame, &correlation)?;
    }
    Ok(view)
}
```

标签页仍保留界面状态时，验证 `Last-Event-ID`，从下一帧开始发送。新标签页先恢复已保存的快照，从 `n + 1` 继续。积压事件和实时事件共用同一有序游标。身份变化或日志出现保留缺口时，重新获取有权访问的快照。

**验证服务。** 并发提交两次审批，确认业务操作只执行一次。数据库提交后模拟断线，核对能否找回原回执。工具执行中断开 SSE，重连回放后将 `items()` 与连续运行的结果比较。换一个租户重复测试，核对隔离效果。参见[宿主恢复](./host-runs)和[流与展示](./stream-and-display)。
