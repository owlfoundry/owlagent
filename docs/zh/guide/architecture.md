---
title: OwlAgent 架构
description: 查看七个 crate 的依赖图，了解执行框架、存储、远程环境与 AG-UI 观察的职责边界与实现现状。
---

# 架构

OwlAgent 将进程内的智能体执行与宿主负责的策略、凭据和持久化分离。核心类型、状态与对象存储、模型适配、EIP v1 客户端、多挂载环境（Direct Local 与可选 Docker/E2B）与执行主干已落地；记忆存储、子智能体与 AG-UI 投影仍为预留边界。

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

## 职责边界

- **核心层（`owlagent-core`）**：定义与执行器无关的标识、规范化消息/历史与调用批次校验、用量累计、上下文度量与精确十进制计价。
- **模型层（`owlagent-model`）**：负责路由绑定投影、拉取式生成流、供应商适配（OpenAI Responses/Chat Completions、Anthropic Messages、Google GenerateContent）、回退与自愈包装，以及可选的 `oauth` 与全双工 `realtime` 支持。
- **存储层（`owlagent-storage`）**：划分 `StateBlobStore`（私有续跑状态）、`ObjectStore`（不可变对象与 `owlagent-object://obj_*` 引用）、便携 `reference` 参考实现，以及预留的 `memory` 边界；生产持久化由宿主提供。
- **远程环境（`owlagent-envd-client`）**：实现基于 HTTP、WebSocket 与 stdio 的 EIP v1 客户端。`owlagent-harness::environment` 提供多挂载路由，内置 Direct Local 执行，支持对已有 Docker 容器和 E2B 沙箱启用原生执行，也可通过 `envd` feature 重导出 EIP 客户端。
- **执行框架（`owlagent-harness`）**：负责智能体组合、能力生命周期、运行循环、用量恢复、`BoundarySink` 检查点与压缩、工具权限/风控评审/延迟执行/`ThreadOrdering` 以及严格运行中干预。宿主负责准入、凭据、持久化与应用策略。子智能体编排（`subagents`）仍为预留边界。
- **流协议（`owlagent-stream-protocol`）**：预留面向下游的 AG-UI 1.0 观察与展示投影边界。执行框架从不反向依赖该 crate，事件交付方式由宿主决定。
- **入口门面（`owlagent`）**：重导出核心 crate，提供可选 feature `oauth`、`realtime`、`testing`、`envd-client`、`stream-protocol`、`docker` 和 `e2b`。`full` 一并启用除 `testing` 以外的这些 feature。

完整的基线契约见[架构规范](https://github.com/owlfoundry/owlagent/blob/main/spec/00-architecture-and-crate-boundaries.md)。
