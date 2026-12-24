---
title: OwlAgent 架构
description: 查看八个 crate 的依赖图，了解执行框架、存储、远程环境与 AG-UI 观察的职责边界与实现现状。
---

# 架构

OwlAgent 将进程内的智能体执行与宿主负责的策略、凭据和持久化分离。核心类型、状态与对象存储、模型适配、EIP v1 客户端、多挂载执行（Direct Local 与可选的 Envd、Docker 和 E2B）、浏览器工具与 Live Desktop 已实现。智能体记忆存储、子智能体以及通用 AG-UI 观察器和展示投影仍待实现。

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

- **核心层（`owlagent-core`）**：定义与执行器无关的标识、规范化消息/历史与调用批次校验、用量累计、上下文度量与精确十进制计价。
- **价格目录（`owlagent-prices`）**：将内置快照或宿主主动刷新的数据源编译为核心层使用的价格目录。宿主为每个构建的智能体固定一个目录修订版。
- **模型层（`owlagent-model`）**：负责路由绑定投影、拉取式生成流、供应商适配（OpenAI Responses/Chat Completions、Anthropic Messages、Google GenerateContent）、回退与自愈包装，以及可选的 `oauth` 与全双工 `realtime` 支持。
- **存储层（`owlagent-storage`）**：划分 `StateBlobStore`（私有续跑状态）、`ObjectStore`（不可变对象与 `owlagent-object://obj_*` 引用）、便携 `reference` 参考实现，以及预留的 `memory` 边界；生产持久化由宿主提供。
- **远程环境（`owlagent-envd-client`）**：实现基于 HTTP、WebSocket 与 stdio 的 EIP v1 客户端。`owlagent-harness::environment` 提供多挂载路由，内置 Direct Local 执行，支持对已有 Docker 容器和 E2B 沙箱启用原生执行，启用 `envd` 后可通过 `Envd` 执行源在获授权的 EIP v1 Session 中执行操作。
- **执行框架（`owlagent-harness`）**：负责智能体组合、能力生命周期、运行循环、用量恢复、`BoundarySink` 检查点与压缩、工具权限/风控评审/延迟执行/`ThreadOrdering` 以及严格运行中干预。宿主负责准入、凭据、持久化与应用策略。启用 `browser` 后可绑定宿主授权的 CDP 浏览器目录，与 `envd` 同时启用时可接入 CDP 隧道。`realtime` 将 Live Desktop 接入双工模型会话，桌面输入由单独授权的 Environment 执行。
- **流协议（`owlagent-stream-protocol`）**：启用 `realtime` 后可将 `OverlaySnapshot` 投影为 AG-UI `CUSTOM` 事件 `owlagent.desktop.overlay`。通用 AG-UI 1.0 观察器和展示投影仍待实现。该 crate 位于执行框架的下游，事件由宿主交付。
- **入口门面（`owlagent`）**：重导出核心 crate，提供可选 feature `oauth`、`realtime`、`testing`、`envd-client`、`stream-protocol`、`browser`、`docker` 和 `e2b`。`full` 一并启用以上集成，`testing` 除外。离线价格目录 `prices` 和宿主调度的 HTTPS 刷新 `prices-refresh` 需单独启用。

完整的基线契约见[架构规范](https://github.com/owlfoundry/owlagent/blob/main/spec/00-architecture-and-crate-boundaries.md)。

## 运行时的对象与媒体

安装 `ObjectStoreCapability` 后，为该能力绑定限定范围的 `ObjectStore`。通过 `ObjectExport` 配置解析和发布回调，使模型使用的每个 URI 始终指向原始目录。`asset_*` 工具通过绑定的存储操作对象。导入文件还需要经过授权的 Environment；执行框架通过锁定的挂载读取文件。

用 `RunBindings::with_media_projection` 设置服务模型的媒体限制。执行框架调整独立的请求，保留原始历史。`with_file_media_understanding` 为文件解读配置单独授权、单独计量的模型路由。`MediaUrlCapability` 使用宿主提供的单跳获取器；`with_native_image_saver` 使用宿主提供的保存器，按原始生成和图片位置核对发布结果。
