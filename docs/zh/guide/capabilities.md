---
title: 在 OwlAgent 中组合 Capability 2.0 策略
description: 使用 OwlAgent Rust 门面启用内置策略、包装运行阶段，并收窄模型可见的工具清单。
---

# 能力

`Capability` 在智能体上声明可复用的策略。绑定一次运行时，它通过 `Binding` 向驱动器提供该次运行专属的 `BoundCapability`。宿主通过 `RunBindings` 提供当前可用的资源和授权。

## 从内置策略开始

按应用需要注册策略。下面的智能体能检测重复调用，并提供有容量限制的工作状态工具：

```rust
use owlagent::{Agent, BuildError, DetectLoopsCapability, WorkingStateCapability};

fn research_agent() -> Result<Agent, BuildError> {
    Agent::builder("research")
        .capability(DetectLoopsCapability::default())
        .capability(WorkingStateCapability::default())
        .build()
}
```

| 用途           | 能力                                                                              | 绑定或配置                                                              |
| -------------- | --------------------------------------------------------------------------------- | ----------------------------------------------------------------------- |
| 运行与工作区   | `RuntimeContextCapability`、`FileContextCapability`、`WorkspaceOutlineCapability` | 允许公开的元数据键；挂载工作区以读取有界的项目指引和目录结构            |
| 跨步骤协作     | `WorkingStateCapability`、`HandoffCapability`、`DetectLoopsCapability`            | 工作状态容量、交接策略和循环阈值                                        |
| 挑选工具与技能 | `ToolDiscoveryCapability`、`SkillsCapability`                                     | 工具分组与发现策略；经验证的技能来源和选择规则                          |
| 检索与处理媒体 | `WebCapability`、`NativeImageGenerationCapability`、`DocumentsCapability`         | 已授权的 Web 提供方、模型原生图片生成，或宿主提供的 `DocumentConverter` |
| 选择结构化输出 | `StructuredOutputAutoToolChoiceCapability`                                        | 智能体输出契约，以及支持输出工具的模型路由                              |

`EmbeddedHost` 默认允许内置工作状态和交接工具。用 `with_request_context` 提供技能来源或可信的工作区摘要清单，供 `read_skill` 使用。`with_workspace` 只为上下文和技能读取提供只读根目录，不会自动信任目录中的文件，也不会启用 `EnvironmentCapability` 工具。

## 包装运行阶段

下面的包装器继续执行本次运行，并记录完成情况。`Call::proceed` 调用下一层包装器或驱动器负责的操作，返回 `Completion` 观测值。

```rust
use owlagent::{
    Agent, BindContext, Binding, BoundCapability, BuildError, Call, Capability,
    CapabilityId, HookFuture, HookPhase, RunDraft, SafeFailure,
};
use std::sync::Arc;

struct Measure(CapabilityId);

impl Capability for Measure {
    fn id(&self) -> &CapabilityId {
        &self.0
    }

    fn bind(self: Arc<Self>, _: BindContext<'_>) -> Result<Binding, SafeFailure> {
        Ok(Binding::new(MeasureRun))
    }
}

struct MeasureRun;

impl BoundCapability for MeasureRun {
    fn wraps(&self, phase: HookPhase) -> bool {
        matches!(phase, HookPhase::Run)
    }

    fn wrap_run<'a>(&'a self, call: Call<'a, RunDraft>) -> HookFuture<'a> {
        Box::pin(async move {
            let completion = call.proceed().await?;
            eprintln!("run succeeded: {}", completion.succeeded());
            Ok(completion)
        })
    }
}

fn with_metrics() -> Result<Agent, BuildError> {
    Agent::builder("measured")
        .capability(Measure(CapabilityId::new("example.measure")))
        .build()
}
```

只有在一个包装器需要放在另一项能力的内层或外层时，才设置 `Ordering`。通过 `context` 回调返回有界的 `ContextContribution`，通过类型化能力输入提供本次运行所需的资源。需要写入检查点的状态以能力 ID 标识，并交给对应的 `StateCodec` 编解码。

成功交接需要调用一次 `proceed()`。要拒绝操作，返回 `Err`；要跳过工具并给出提示，设置 `ArgumentsDraft::checkpoint` 后继续传递。`wrap_output` 收到的提示式 JSON 和格式错误的原生 JSON 都是 `OutputCandidate::Text`。修复草稿后再继续传递；修复原生 JSON 时还要清除 `invalid_structured_output` 标记。驱动仍会解析并校验结果。

`wrap_execute` 观察的是执行准入，`Completion::admitted()` 不表示处理函数已完成。通过 `observe` 接收 `RunFact::ExecutionSettled`，查看目标、执行影响和回复状态，包括已转为后台保留的工作。原有的 v0.2 尝试与模型回调已移除，改用 `AttemptStarted`、`AttemptFinished`、`ModelRequest` 和 `ModelResponse`。需要交接摘要时使用 `HandoffCapability`；`DriverAction::RequestHandoff` 已移除。

## 收窄工具范围

`BoundToolset` 根据当前 `RunView` 准备工具注册项。`ToolsetLayer` 可以过滤 `Inventory`、调整展示信息或收紧权限。`TargetHandle` 只在本次准备过程中有效。各层处理完毕后，宿主仍针对原始目标执行审核与授权。

通过 `Agent::builder("research").tool_layer(layer)` 直接添加工具层，也可以在已有能力中使用 `Hooks::new().tool_layer(layer)`。在 `apply` 中调用 `inventory.set_description(handle, "Look up a project")?` 只会改动模型看到的说明，不会更换处理函数或改变授权。

参阅[工具与连接器](./tools-and-connectors)了解注册、审核及执行归属，参阅[上下文与压缩](./compaction)了解如何管理模型可见的历史。
