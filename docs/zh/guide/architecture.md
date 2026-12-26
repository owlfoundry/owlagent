---
title: OwlAgent 架构
description: 了解类型化 Agent SDK 与生产级执行框架如何嵌入 Rust 宿主、谁负责提交检查点，以及八个 crate 之间的依赖关系。
---

# 架构

## 分层架构与周边应用

OwlAgent 将**类型化 Agent SDK** 和**生产级执行框架**嵌入同一个 Rust 进程。宿主可以是后端服务、CLI/TUI 智能体、桌面助手，也可以是采用 OwlSpace Hosted Flow 的多智能体协作工作区。身份、权限、持久化存储和用户界面都由宿主管理。

```mermaid 宿主为每次运行授权，并决定是否提交候选检查点。
flowchart TD
    host[宿主应用] -->|按范围绑定资源| owl
    subgraph owl[OwlAgent · 进程内]
        sdk[类型化 Agent SDK] --> run[生产级执行框架]
    end
    owl -->|候选检查点 → 宿主提交| host
    run --> external[模型与运行环境]
    run -. 可选 .-> view[AG-UI 1.0 展示]
```

1. **定义行为。** 用 SDK 将能力和工具集组合成 `Agent<D, O>`。`D` 是调用时传入的依赖类型，`O` 是通过校验后的输出类型。
2. **按授权执行。** 执行框架调用绑定的模型，让工具访问已授权的挂载、沙箱或浏览器，再将候选检查点交给[宿主在存储事务中提交](./host-runs)。

需要实时界面时，启用 `stream-protocol`。宿主按受众筛选 AG-UI 1.0 事件。[`DisplayFold`](./stream-and-display) 可以从这些事件恢复视图，无需重新运行智能体。

## 固定定义，逐次绑定

沿用[快速开始](./getting-started)里的供应商模型 `model`。`agent.run(input)` 返回 `RunBuilder`。用 `.embedded(...)` 发起一次本地运行，或用 `.host(bindings)` 应用宿主策略。

```rust
use owlagent::{Agent, EmbeddedHost};

let agent = Agent::builder("repeat").build()?;
let binding = model.into_binding();
for input in ["Say hello", "Say goodbye"] {
    let host = EmbeddedHost::new(binding.clone());
    let result = agent.run(input).embedded(host).await?;
    println!("{}", result.into_output()?);
}
```

每次嵌入式运行都有独立的身份和历史记录。应用宿主可提供自定义绑定，并用 [`agent.resume(request).host(bindings)`](./host-runs) 从已提交的历史继续。文本输出和不计价是默认行为；需要计价时显式调用 `.pricing(...)`。

## Crate 依赖

两层共用一部分代码：`Agent` 的组合与执行都由 `owlagent-harness` 实现。下图的箭头指向依赖项，虚线表示按功能启用的依赖。除统一入口外，图中省略了 `owlagent-` 前缀。

```mermaid 观察器依赖执行框架；宿主可以单独运行智能体。
flowchart TD
    facade[owlagent] --> core[core]
    facade --> model[model]
    facade --> storage[storage]
    facade --> harness[harness]
    facade -.-> stream[stream-protocol]
    facade -.-> envd[envd-client]
    facade -.-> prices[prices]
    prices --> core
    model --> core
    storage --> core
    envd --> core
    harness --> core
    harness --> model
    harness --> storage
    harness -.-> envd
    stream --> core
    stream --> harness
```

| Crate                      | 职责                                                   |
| -------------------------- | ------------------------------------------------------ |
| `owlagent`                 | SDK 统一导出与 [feature 选择](./features)。            |
| `owlagent-core`            | 规范消息与标识符、用量证据、计价和通用错误。           |
| `owlagent-model`           | 请求投影、模型配置、供应商传输与模型调用恢复。         |
| `owlagent-storage`         | 私有状态、对象和记忆的接口及参考实现。                 |
| `owlagent-harness`         | 智能体组合、运行驱动、检查点、工具和已绑定的执行能力。 |
| `owlagent-envd-client`     | EIP v1 会话、操作证据与设备隧道。                      |
| `owlagent-stream-protocol` | AG-UI 1.0 投影与独立的展示折叠。                       |
| `owlagent-prices`          | 离线估价、宿主费率与可选的 `PriceCache` 刷新。         |

下一步：[核对功能依赖](./features)。

## 致谢与参考

- [Pydantic AI 2](https://ai.pydantic.dev/) 启发了类型化智能体、工具集与结构化输出的设计。
- 运行时资源绑定、检查点与严格即时引导（Immediate Steering）的设计参考了 [`a13n-harness`](https://github.com/converge-ai-labs/agent-foundation/tree/main/spec/a13n-harness)。
- 基于 [AG-UI 1.0](https://docs.ag-ui.com/spec/1.0) 事件恢复视图的设计参考了 [`a13n-stream-protocol`](https://github.com/converge-ai-labs/agent-foundation/tree/main/spec/a13n-stream-protocol)。
- 远程环境客户端采用 [`a13n-envd` EIP v1](https://github.com/converge-ai-labs/agent-foundation/tree/main/proto/a13n-envd/eip/v1) 定义的协议。
- [OwlSpace](https://github.com/owlfoundry/owlspace) Hosted Flow 为划分工作区协调与智能体执行的职责提供了参考。
