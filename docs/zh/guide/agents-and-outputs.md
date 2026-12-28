---
title: 类型化 Rust 智能体、结构化输出与事件流
description: 注入运行依赖，控制 JSON 对外可见范围，处理不同终态，并从检查点继续多轮对话。
---

# 智能体与输出

用 `Agent<D, O>` 说明一次调用需要哪些依赖（`D`），以及成功时交付什么结果（`O`）。纯文本用默认的 `Agent`。下游逻辑需要直接读取字段时，改用结构体。

## 定义类型化报告助手

在[接入模型的示例项目](./getting-started)中，除 Serde 和 Schemars 外，再执行 `cargo add serde_json@1`。给下列函数传入支持结构化输出的模型绑定。`Deps` 提供仓库名，模型只需填写问题编号。

```rust
use owlagent::{Agent, ModelBinding, RunResult, Tool};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::sync::Arc;

struct Deps { repo: String }
#[derive(Deserialize, Serialize, JsonSchema)]
struct Issue { number: u32 }
#[derive(Deserialize, Serialize, JsonSchema)]
struct Report { title: String, detail: String }

async fn report(model: ModelBinding<'_>, repo: String)
    -> Result<RunResult<Report>, Box<dyn std::error::Error>>
{
    let agent: Agent<Deps, Report> = Agent::builder("reporter")
        .deps::<Deps>()
        .instructions("Use the issue reference as the title. Summarize the problem.")
        .tool(Tool::with_deps("reference", "Format an issue reference",
            |d: Arc<Deps>, i: Issue| async move { format!("{}#{}", d.repo, i.number) }))
        .output_json_with_view::<Report>(|r| Some(serde_json::json!({"title": r.title})))
        .max_output_retries(1)
        .build()?;
    let run = agent.run("Issue 42: the queue stalls on restart").deps(Deps { repo });
    Ok(run.embedded(model).await?)
}
```

`build()` 固定定义。`.deps(value)` 为本次运行提供一份依赖，工具通过 `Arc<D>` 共享。需要本地默认值时，可注册 `.default_dependencies(|| Deps { repo: "owl".into() })`；单次调用传入的值优先。

在同一个 builder 上注册[内置能力](./capabilities)，即可启用循环检测、工作状态，或在模型支持时自动选择结构化输出工具。

## 选择公开哪些结果

| 构建方法                                | 结果类型 | JSON 公开视图 `result.public_view` |
| --------------------------------------- | -------- | ---------------------------------- |
| `.output_text()`（默认）                | `String` | 直接读取文本结果                   |
| `.output_json::<Report>()`              | `Report` | `None`                             |
| `.output_json_public::<Report>()`       | `Report` | 整个序列化结果，需实现 `Serialize` |
| `.output_json_with_view::<Report>(...)` | `Report` | 闭包挑选的字段                     |

JSON 模式用 `JsonSchema` 和 `Deserialize` 校验并解码最终值。JSON Schema 输出默认允许两次修正。用 `max_output_retries(0)` 可关闭重试。文本和输出工具默认不重试。校验提示会指出 Schema 中的位置和约束类型，不会回显被拒绝的值。设为 `max_output_retries(1)` 后，遇到可修正的校验错误，模型可在运行预算内再尝试一次。修正失败时，记录终态和用量。

::: tip 公开视图
公开视图决定向调用方展示哪些最终 JSON 字段。历史、工具结果和流式文本分别按受众策略筛选。
:::

## 逐次提供动态指令

把稳定的角色设定放进 `.instructions(...)`。服务端用 `RequestContext` 提供随步骤变化的内容。下面的回调把宿主选定的语言写成必需指令。检索出的文件放入 `ContextContribution.data`，作为请求数据传递。

```rust
use owlagent::{RunBindings, model::InstructionStability};
use owlagent::harness::run::{ContextContribution, ContextRetention,
    InstructionBlock, InstructionPlacement, RequestContext};
use std::sync::Arc;

fn language(host: RunBindings<'_>, chinese: bool) -> RunBindings<'_> {
    let locale = if chinese { "Chinese" } else { "English" };
    host.with_request_context(RequestContext {
        capture: Some(Arc::new(move |_, _| Ok(ContextContribution {
            instructions: vec![InstructionBlock {
                stable_id: "reply-language".into(), role: None,
                placement: InstructionPlacement { position: 10, exclusive: false },
                stability: InstructionStability::Dynamic,
                text: format!("Respond in {locale}."),
                retention: ContextRetention::Required,
            }],
            data: vec![],
        }))),
        ..Default::default()
    })
}
```

宿主需授权 `RunUse::RequestContext`。为各指令块分配独立的稳定 ID，用 `position` 指定相对位置。

## 将事件流读到终态

执行 `cargo add futures-util`。绑定宿主后调用 `.stream()`，即可逐条读取 `RunEvent`。文本增量用于预览，应用状态按终态结果更新。

```rust
use futures_util::StreamExt;
use owlagent::{Agent, EmbeddedHost, RunEvent, RunResult, harness::run::RunObservation};

async fn preview(agent: &Agent, host: EmbeddedHost<'_>) -> Option<RunResult<String>> {
    let mut events = agent.run("Summarize the patch").embedded(host).stream();
    while let Some(event) = events.next().await {
        match event {
            RunEvent::Observation { observation: RunObservation::ModelTextDelta { text, .. }, .. }
                => print!("{text}"),
            RunEvent::Observation { .. } => {}
            RunEvent::Result(done) => return Some(done.result),
        }
    }
    None
}
```

上例用 `None` 标记事件流提前结束。直接等待结果时，`.await?` 会传播 `StreamTruncated`。正常读完后，两条路径得到相同的 `RunResult<O>`。

## 处理各类终态

若要保存 `usage`、`public_history` 或检查点句柄，先用 `result.view()` 借用结果，再消费它。优先需要业务值时，提取失败可通过 `IntoOutputError` 取回完整结果。

```rust
use owlagent::{IntoOutputError, RunResult, RunResultView};

fn extract<O>(result: RunResult<O>) -> Result<O, RunResult<O>> {
    result.into_output().map_err(|err: IntoOutputError<O>| {
        let status = match err.result().view() {
            RunResultView::Completed(None) => "live session ended",
            RunResultView::Deferred(_) => "save pending tool requests",
            RunResultView::ProviderSuspended => "resume the provider session",
            RunResultView::Failed(_) => "record safe failure",
            RunResultView::Cancelled => "record cancellation",
            _ => "inspect outcome",
        };
        eprintln!("{status}");
        err.into_result()
    })
}
```

`Completed(Some(value))` 走 `Ok` 分支。`err.failure()` 可以借用失败原因。遇到待处理的工具请求，转入[人工审批](./human-in-the-loop-and-steering)。

## 继续多轮对话

用 `result.public_history.messages` 展示对话记录。追问需要沿用私有回放数据和工具关联信息时，读取已提交的检查点，按最新权限绑定下一次写入者。

```rust
use owlagent::{Agent, RunBindings, RunStream};
use owlagent::harness::checkpoint::{CheckpointCandidate, RestoreRequest};
use std::sync::Arc;

fn follow_up(agent: &Agent, cut: Arc<CheckpointCandidate>, host: RunBindings<'_>)
    -> RunStream<String>
{
    let next = RestoreRequest::new(cut).with_input("Which test covers that change?");
    agent.resume(next).host(host).stream()
}
```

选择可继续的检查点，保留线程和历史分支，为新运行分配独立 ID。前序版本选择与恢复授权见[宿主运行](./host-runs)。
