---
title: Inline、Async 和 ACP 子智能体
description: 选择子智能体执行方式和所有权，了解宿主如何观察、等待并恢复子任务。
---

# 子智能体

**Feature：**基础版本支持 Inline 和宿主管理的 Async。两种模式都通过 `ChildEdge` 声明子定义、兼容版本和宿主定义的 `authority` 授权选择器。Harness 通过 `InlineInvocation.authority` 向宿主传递 Inline 调用的选择器，通过 `SubagentPlan.authority` 传递 Async 调用的选择器。接入独立的外部 ACP v1 客户端时启用 `acp`。

| 模式   | 宿主绑定与调用入口                                                                                                                                           | 可观察结果                                                                                                         |
| ------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------ | ------------------------------------------------------------------------------------------------------------------ |
| Inline | 用 `with_inline_host` 绑定 `InlineHost`，认领子运行身份并提供限定范围的资源和模型。将子智能体名称和任务传给 `delegate`，用返回的引用调用 `resume_subagent`。 | 父运行可观察子运行事件，并接收内联引用和结果。                                                                     |
| Async  | 用 `with_subagent_operator` 绑定 `SubagentOperator`。通过 `delegate_async` 启动任务，通过 `resume_subagent_async` 和原执行身份、准确的已保留切点继续执行。   | 接纳凭据包含执行身份。用 `subagent_info` 查询当前状态，或用 `subagent_wait` 在限定时长内等待；失联后按原身份恢复。 |
| ACP    | 通过获准的双工流或受支持的 stdio 创建 `subagents::acp::Client`，经由客户端调用 `open`、`prompt` 和 `close`。                                                 | 从绑定的会话观察 prompt、运行中干预和取消证据。回调授权限定在当前会话，获准重接后仍适用此约束。                    |

仅设置 `with_subagent_operator` 时，只会提供 Async 工具。同时设置两种绑定时，`delegate` 仍执行 Inline；要由 operator 接纳独立任务，请调用 `delegate_async`。

`full_host` 是最小本地示例：创建 Inline 子定义，通过 `RunBindings::new` 为子运行身份绑定 `ScriptedModel`，再执行一次委派。父子模型的请求可分别检查。展示使用 [AG-UI 流观察](./stream-and-display)；投影 ACP prompt 时还需要 `stream-protocol`。
