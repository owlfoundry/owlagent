---
title: OwlAgent 架构
description: 查看八个 crate 的依赖图，了解执行框架、存储、远程环境与 AG-UI 观察的职责边界与实现现状。
---

# 架构

OwlAgent 将进程内的智能体执行与宿主负责的策略、凭据和持久化分离。核心类型、状态、对象与记忆存储、模型适配、EIP v1 客户端、多挂载执行（Direct Local 与可选的 Envd、Docker 和 E2B）、浏览器工具与 Live Desktop 已实现。流协议可将 Harness 的公开观察事件转换为 AG-UI 1.0。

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
- **存储层（`owlagent-storage`）**：划分 `StateBlobStore`（私有续跑状态）、`ObjectStore`（不可变对象与 `owlagent-object://obj_*` 引用）、`FileMemoryStore`（带版本的文件树）和 `RecordMemoryStore`（可搜索的记录集合）；生产持久化由宿主提供。
- **远程环境（`owlagent-envd-client`）**：实现基于 HTTP、WebSocket 与 stdio 的 EIP v1 客户端。`owlagent-harness::environment` 提供多挂载路由，内置 Direct Local 执行，支持对已有 Docker 容器和 E2B 沙箱启用原生执行，启用 `envd` 后可通过 `Envd` 执行源在获授权的 EIP v1 Session 中执行操作。
- **执行框架（`owlagent-harness`）**：负责智能体组合、能力生命周期、运行循环、用量恢复、`BoundarySink` 检查点与压缩、工具权限/风控评审/延迟执行/`ThreadOrdering` 以及严格运行中干预。宿主负责准入、凭据、持久化与应用策略。启用 `browser` 后可绑定宿主授权的 CDP 浏览器目录，与 `envd` 同时启用时可接入 CDP 隧道。`realtime` 将 Live Desktop 接入双工模型会话，桌面输入由单独授权的 Environment 执行。
- **流协议（`owlagent-stream-protocol`）**：将 Harness Run 及其内联子智能体的公开观察事件转换为 AG-UI 1.0。宿主负责交付事件，并将持久帧和工具调用关联一同记入日志。恢复延迟工具调用时，调用 `with_prior_calls` 传入原先尚未应答的关联，结果便会沿用接收方已看到的调用 ID。
- **入口门面（`owlagent`）**：重导出核心 crate，提供可选 feature `oauth`、`realtime`、`testing`、`envd-client`、`stream-protocol`、`browser`、`docker`、`e2b` 和 `mem0`。`full` 一并启用以上集成，`testing` 除外。离线价格目录 `prices` 和宿主调度的 HTTPS 刷新 `prices-refresh` 需单独启用。

完整的基线契约见[架构规范](https://github.com/owlfoundry/owlagent/blob/main/spec/00-architecture-and-crate-boundaries.md)。

## 运行时的对象与媒体

安装 `ObjectStoreCapability` 后，为该能力绑定限定范围的 `ObjectStore`。通过 `ObjectExport` 配置解析和发布回调，使模型使用的每个 URI 始终指向原始目录。`asset_*` 工具通过绑定的存储操作对象。导入文件还需要经过授权的 Environment；执行框架通过锁定的挂载读取文件。

用 `RunBindings::with_media_projection` 设置服务模型的媒体限制。执行框架调整独立的请求，保留原始历史。`with_file_media_understanding` 为文件解读配置单独授权、单独计量的模型路由。`MediaUrlCapability` 使用宿主提供的单跳获取器；`with_native_image_saver` 使用宿主提供的保存器，按原始生成和图片位置核对发布结果。

## 运行时的智能体记忆

安装 `FileMemoryCapability` 或 `RecordMemoryCapability`，再用 `RunBindings::with_input` 为相应的能力绑定 `FileMemoryMounts` 或 `RecordMemoryMounts`。每个挂载都指定模型所用的名称、已授权的存储实例、访问模式，以及标识可见范围的 `cursor_key`。在同一对话中跨次运行时保持键值不变；可见范围变化时更换键值。

文件挂载可通过 `always_load` 指定预加载路径，记录挂载可通过 `recall` 启用检索。收到新的普通输入后，执行框架在第一次模型请求中加入有大小限制的非可信记忆上下文。修改文件时，存储同时核对对话已观察到的版本和目标文件的版本。启用 `mem0` 后，记录挂载可接入 Mem0 Platform 或 OSS。共享命名空间的适配器支持搜索、列表查询和新增；更新和删除需要能强制执行挂载范围的后端。
