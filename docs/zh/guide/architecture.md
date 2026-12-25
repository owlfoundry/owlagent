---
title: OwlAgent 架构
description: 查看八个 crate 的依赖图，了解执行框架、存储、远程环境与 AG-UI 观察的职责边界与实现现状。
---

# 架构

构建一次智能体定义，独立运行两次。基础执行框架负责任务调度，宿主管理身份、授权和存储事务。下面沿用[快速入门](./getting-started)里的 `prompt()`、`testing` 功能和导入语句。

## 固定行为，逐次绑定资源

```rust
let agent: Agent<(), String> = HarnessBuilder::new("repeat")
    .cost_policy(ModelCostPolicy::Disabled)
    .text_output()
    .build().unwrap();
let host = TestHost::new(Arc::new(TestModel::new()));
for _ in 0..2 {
    let (bindings, _) = host.bindings();
    let result = agent.run((), prompt(), bindings, Default::default()).await.unwrap();
    println!("{}", result.output.unwrap());
}
```

`build()` 固定输出契约和能力集合。每次调用 `bindings()` 都会分配新的会话、谱系、运行标识和取消令牌。程序应输出两次 `Test response 0`，两次运行不会读取对方的历史。要从已提交的检查点续跑，使用 [run_from](./host-runs)。

::: warning 构建失败
每个定义必须选择一种计价策略。无需计价时也要指定 `Disabled`。缺少策略或重复注册会在构建时失败，模型还没开始运行。
:::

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
