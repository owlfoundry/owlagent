---
title: Rust 智能体开发的核心概念
description: 从一次请求理解 Agent、Toolset 和 Capability 的分工，选择 EmbeddedHost 或 RunBindings。
---

# 核心概念

智能体根据指令调用模型，按需执行工具，再按约定的类型交付答案。应用可以复用同一份定义。每次提问发起一次**运行**，拥有自己的输入、权限和结果。

## 跟着一个问题走一遍

以“我名下还有多少待处理的问题？”为例。服务知道当前登录人，把身份通过 `D` 传给查询工具，让模型选择过滤条件，最终用 `O` 返回数量。

```mermaid 多个请求共用一份定义，宿主逐次绑定资源。
flowchart TD
    A[Agent] --> R[运行]
    H[宿主] -->|依赖、模型和授权| R
    R --> M[模型]
    M -->|查询| T[工具]
    T -->|数量| M
    M -->|校验后的 O| F[RunResult]
```

1. **定义。** `Agent::builder("issues")` 开始组装智能体。`build()` 检查各项配置，返回可复用的 `Agent<D, O>`。两个类型参数默认是 `()` 和 `String`。
2. **绑定。** `agent.run(question)` 创建 `RunBuilder`。用 `.deps(value)` 传入当前用户的依赖，再选择 `.embedded(host)` 或 `.host(bindings)`。
3. **执行。** 执行框架向模型发出请求，校验工具调用，把执行结果交回模型，直到本次运行结束。应用可等待结果，也可逐条读取事件。

## 决定哪些对象可以共享

| 对象                   | 生命周期     | 例子                                                    |
| ---------------------- | ------------ | ------------------------------------------------------- |
| `Agent<D, O>`          | 跨请求       | 返回结构化答案的问题统计助手                            |
| `Toolset<D>`           | 定义期       | 把搜索和统计等相关 Rust 函数组合起来复用                |
| `Capability`           | 注册在定义上 | 为智能体提供工具、上下文或其他行为，运行时接入具体资源  |
| `D`（常命名为 `Deps`） | 每次运行     | 工具通过 `Arc<D>` 取得带访问范围的数据库客户端和用户 ID |
| `O`                    | 成功交付时   | `String` 或 `IssueCount` 这样的结构体                   |

`Deps` 是应用自己定义的结构体，适合放凭据和服务客户端。另建一个参数结构体，存放模型填写的字段。上例中，工具从登录上下文读取用户 ID，从参数读取状态过滤条件。

## 选择工具、工具集或能力

按应用需要选择接口：

| 接口         | 适用场景                                 | 如何接入                                                      |
| ------------ | ---------------------------------------- | ------------------------------------------------------------- |
| `Tool<D>`    | 用一个 Rust 函数完成一件事，例如查询问题 | 用 `.tool(...)` 注册，运行时注入 `D`                          |
| `Toolset<D>` | 多个函数使用相同的依赖类型               | 将函数分组，用 `.toolset(...)` 注册到需要它们的智能体上       |
| `Capability` | 需要动态准备工具目录，或使用受控资源     | 用 `.capability(...)` 注册，运行时通过 `RunBindings` 提供资源 |

`EmbeddedHost` 默认向模型开放静态注册的本地工具以及内置的工作状态和交接工具。例如，[编码 CLI](./app-cli-agent) 用两个这样的函数读取项目。要授权某个能力动态提供的本地函数，调用 `EmbeddedHost::new(model).allow_local(owner, "lookup")`，传入该能力的 `CapabilityId` 和工具加前缀或改名前的原名。

如果工具目录依赖宿主资源，应用按请求选择资源：

- `EnvironmentCapability` 通过 `with_mounts` 取得[挂载目录](./environments)。
- `McpCapability` 通过 `with_capability_input` 取得对应服务器的 [MCP 宿主](./tools-and-connectors)。
- `BrowserCapability` 通过 `with_browsers` 取得[浏览器目录](./browser-and-realtime)。

## 选择宿主

**宿主**就是运行 OwlAgent 的应用。`EmbeddedHost` 创建独立身份，授权调用静态注册的本地函数，适合[第一个命令行程序](./getting-started)。服务端则根据认证后的请求组装 `RunBindings`：

```rust
use owlagent::{Agent, CancellationToken, ModelBinding, RunBindings, RunResult};
use owlagent::harness::run::{RunAuthority, RunIdentity, StreamTruncated};
use std::sync::Arc;

async fn ask(agent: &Agent, question: &str, identity: RunIdentity,
             model: ModelBinding<'_>, grants: Arc<RunAuthority>)
    -> Result<RunResult<String>, StreamTruncated>
{
    let host = RunBindings::new(identity, model, grants, CancellationToken::new());
    agent.run(question).host(host).await
}
```

`ask` 只用 `RunBindings::new` 发起模型请求。在服务端执行工具时，用 `.with_execution_guards(ordering, gate)` 加上[执行保护](./host-runs)。排序协调器安排同一线程内的工作顺序，操作授权端核准具体操作并记录结果。

需要持久化恢复时，再加上 `.with_checkpoint(...)`。执行框架将候选检查点交给服务实现的存储适配器 `BoundarySink`。宿主选择版本，并在[数据库事务](./app-hosted-service)里提交。

## 读取一次运行的结果

| 需求           | 调用方式    | 返回内容                                                      |
| -------------- | ----------- | ------------------------------------------------------------- |
| 等待回答       | `.await?`   | `RunResult<O>`，含状态、用量和公开历史                        |
| 更新终端或界面 | `.stream()` | `RunStream<O>`，逐条输出观察事件，最后交付 `RunEvent::Result` |

## 按终态处理结果

一次调用选择一条消费路径。用 `result.view()` 借用 `RunResultView`，判断后续动作。`result.into_output()` 会消费结果，遇到 `Completed(Some(_))` 时取出业务值。其他情况返回 `IntoOutputError`，调用 `into_result()` 可取回完整结果。

| 终态                | 下一步                                                                         |
| ------------------- | ------------------------------------------------------------------------------ |
| `Completed`         | 读取业务值，或结束没有业务输出的实时会话                                       |
| `Deferred`          | 为待处理批次收集[人工审批结论或外部工具结果](./human-in-the-loop-and-steering) |
| `ProviderSuspended` | 沿用原[用量范围](./usage-and-pricing)，重新接入供应商的生成任务                |
| `Cancelled`         | 记录取消状态，核对未结操作                                                     |
| `Failed`            | 查看可公开的失败原因和未结事项，再决定是否重试                                 |

两种暂停状态都会结束当前运行。审批结果或供应商续接信息就绪后，宿主可以启动后续运行。

## 按用途保存状态

| 目标     | 数据                    | 用法                                                                       |
| -------- | ----------------------- | -------------------------------------------------------------------------- |
| 展示对话 | `result.public_history` | 按受众脱敏后展示或记录日志                                                 |
| 恢复执行 | `CheckpointCandidate`   | 选取通过 `BoundarySink` 提交的版本，重新绑定资源并调用 `agent.resume(...)` |
| 重建界面 | `DisplayFold`           | 读取有权访问的快照，补齐[剩余展示事件](./stream-and-display)               |

对话记录省略了续跑需要的私有数据。为下一个工作进程保留已提交的检查点，为下次连接保留展示快照。两条路径的关系见[架构](./architecture)。
