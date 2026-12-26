---
title: Inline、Async 和 ACP 子智能体
description: 选择子智能体执行方式和所有权，了解宿主如何观察、等待并恢复子任务。
---

# 子智能体

把只读任务委派给子智能体，并明确它可以使用的权限。基础版本支持 Inline 和 Async。先构建 `child`，再按执行方式提供 `InlineHost` 和 `SubagentOperator`。

## 选择执行方

```rust
use owlagent::Agent;
use owlagent::harness::{checkpoint::CheckpointCompatibility, subagents::ChildEdge};

let edge = ChildEdge::new(
    "reader", child.definition().clone(),
    CheckpointCompatibility {
        definition: "reader-v1".into(), output: "text-v1".into(),
    },
    "reports-read",
);
let parent = Agent::builder("review").subagent_edge(edge).build()?;
let bindings = bindings
    .with_inline_host(inline_host)
    .with_subagent_operator(operator);
```

`ChildEdge.authority` 是宿主定义的权限选择器。为子运行创建绑定时，将 `reports-read` 解析为当前有效的授权。选择器未知或已撤销时拒绝委派，避免直接传递父运行的凭据。

```mermaid 同一条委派关系指定子任务权限，实际工作由内联宿主或异步执行方接管。
flowchart TD
    E[ChildEdge] -->|delegate| I[InlineInvocation]
    E -->|delegate_async| P[SubagentPlan]
    I --> H[InlineHost]
    P --> O[SubagentOperator]
```

- **Inline：** 通过 `InlineInvocation.authority` 获取权限选择器。认领子运行身份后绑定获准的模型与资源。`delegate` 返回结果和可供 `resume_subagent` 续跑的引用。
- **Async：** 执行方通过 `SubagentPlan.authority` 获取选择器。`delegate_async` 返回已接纳任务的执行标识。使用 `subagent_info` 或 `subagent_wait` 确认完成状态。失联后查询原执行标识，调用 `resume_subagent_async` 还需要保留的检查点。

## 映射外部 ACP 路径

启用 `acp` 后，使用 `subagents::acp::Client` 打开授权会话，发送 `prompt`，用完后调用 `close`。环境回调通过 `EnvironmentHost::map_path` 转换路径。校验当前会话和对端路径格式后，可以这样返回只读映射：

```rust
use owlagent::harness::{
    environment::EnvironmentFileRef, subagents::acp::environment::PathUse,
};

(use_ == PathUse::Read && path == "/reports/summary.txt").then(|| EnvironmentFileRef {
    alias: "review".into(),
    path: "/srv/review/summary.txt".into(),
})
```

这里仅允许读取 `review` 挂载上的指定文件。其他路径或写入请求返回 `None`。会话重接后仍需重新核对回调权限。

下一步：[按次计量生成用量](./usage-and-pricing)或[展示 ACP 事件](./stream-and-display)。
