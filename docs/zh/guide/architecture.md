---
title: OwlAgent 架构
description: 查看八个 crate 的依赖图，了解执行框架、存储、远程环境与 AG-UI 观察的职责边界与实现现状。
---

# 架构

构建一次定义，再为每次运行绑定上下文。下面沿用[快速开始](./getting-started)中的模型。

## 固定定义，逐次绑定

```rust
let agent = Agent::builder("repeat").build()?;
let binding = model.binding();
for input in ["Say hello", "Say goodbye"] {
    let result = agent.run(input).embedded(binding.clone()).await?;
    println!("{}", result.into_output()?);
}
```

每次嵌入式运行都有独立的身份和历史记录。应用宿主可提供自定义绑定，并用 [`run_from`](./host-runs) 从已提交的历史继续。文本输出和不计价是默认行为；需要计价时显式调用 `.pricing(...)`。

## Crate 依赖

箭头指向依赖项，虚线表示按功能启用的依赖。除统一入口外，图中省略了 `owlagent-` 前缀。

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
| `owlagent-prices`          | 可选的目录编译器、内置价格与显式刷新。                 |

下一步：[核对功能依赖](./features)。
