---
title: OwlAgent 架构
description: 查看七个 crate 的依赖图，了解执行、存储、远程环境与 AG-UI 观察的分工。
---

# 架构

OwlAgent 将进程内的智能体执行与宿主负责的策略和持久化分开。当前工作区已划定各 crate 的边界，代码包含共享基础类型和可编译骨架。

## Crate 依赖

箭头由使用方指向依赖项，虚线表示可选依赖。

```mermaid
flowchart TD
    facade[owlagent] --> core[owlagent-core]
    facade --> model[owlagent-model]
    facade --> storage[owlagent-storage]
    facade --> harness[owlagent-harness]
    facade -.-> stream[owlagent-stream-protocol]
    facade -.-> envd[owlagent-envd-client]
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

## 各层职责

- 执行框架负责智能体组合、运行循环和运行中干预。宿主负责准入、凭据、持久化和应用策略。
- 存储层分别定义续跑状态、不可变二进制对象与记忆的接口。生产环境的持久化方案由宿主提供。
- envd crate 通过 EIP v1 连接远程环境。可选的流协议 crate 观察执行过程并生成 AG-UI 事件，事件如何交付由宿主决定。

更完整的边界说明见[架构规范](https://github.com/owlfoundry/owlagent/blob/main/spec/00-architecture-and-crate-boundaries.md)。
