---
title: OwlAgent 架构
description: 查看八个 crate 的依赖图，了解执行框架、存储、远程环境与 AG-UI 观察的职责边界与实现现状。
---

# 架构

OwlAgent 将智能体嵌入 Rust 宿主。Harness 驱动单次运行；宿主决定哪些请求可以进入，绑定获准使用的资源，并提交持久状态。Thread 是由宿主管理、跨多次运行延续的会话谱系。

## Crate 依赖

箭头指向依赖，虚线表示可选依赖。流协议依赖 Harness，展示处理位于执行链路的下游。

```mermaid
flowchart TD
    facade[owlagent] --> core[owlagent-core]
    facade --> model[owlagent-model]
    facade --> storage[owlagent-storage]
    facade --> harness[owlagent-harness]
    facade -.-> stream[owlagent-stream-protocol]
    facade -.-> envd[owlagent-envd-client]
    facade -.-> prices[owlagent-prices]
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

## 职责边界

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

[宿主运行](./host-runs)介绍权限与持久化，[流与展示](./stream-and-display)介绍公开观察链路。完整架构见[已接受的规范](https://github.com/owlfoundry/owlagent/blob/main/spec/00-architecture-and-crate-boundaries.md)。
