---
title: Rust 工具、MCP、CodeAct 与连接器
description: 注册类型化 Rust 函数，处理取消信号，适配原始 JSON 接口，并按次绑定外部集成。
---

# 工具与连接器

工具是模型可以按名称请求调用的函数。执行框架校验参数、检查权限，把执行结果交还给模型。先组合一组小工具，再根据需要传入运行上下文。

## 注册本地函数

在[入门项目](./getting-started)中加入带 `derive` 的 Serde、Schemars 1 和 `serde_json`。下面为同一个仓库提供四个工具，每个回调按需取参。

```rust
use owlagent::{Agent, BuildError, Json, SafeFailure, Tool, ToolCallContext, Toolset};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::sync::Arc;

struct Deps { repo: String }
#[derive(Deserialize, Serialize, JsonSchema)]
struct Issue { id: u32 }

fn tools() -> Toolset<Deps> {
    Toolset::new()
        .tool(Tool::no_args("ping", "Check availability", || async { "ready" }))
        .tool(Tool::from_fn("label", "Format a number", |i: Issue| async move {
            format!("#{}", i.id)
        }))
        .tool(Tool::with_deps("issue", "Format an issue ID",
            |d: Arc<Deps>, i: Issue| async move { format!("{}#{}", d.repo, i.id) }))
        .tool(Tool::with_context("inspect", "Inspect an issue",
            |d: Arc<Deps>, i: Issue, ctx: ToolCallContext| async move {
                eprintln!("inspect {:?}, due {:?}", ctx.operation_id(), ctx.deadline());
                if ctx.is_cancelled() {
                    return Err(SafeFailure::new(owlagent::core::ErrorKind::ToolOrExecution,
                        "inspection_stopped", "Inspection stopped."));
                }
                Ok(Json(serde_json::json!({"repo": d.repo, "id": i.id})))
            }))
}

fn reporter() -> Result<Agent<Deps, String>, BuildError> {
    Agent::builder("issues").deps::<Deps>().toolset(tools()).build()
}
```

沿用入门项目的模型绑定，调用 `reporter()?.run("Inspect issue 42").deps(Deps { repo: "owl".into() }).embedded(model).await?`。其他使用相同 `D` 的智能体也可以复用 `tools()`。

| 构造方法       | 回调参数                     | 适用场景                     |
| -------------- | ---------------------------- | ---------------------------- |
| `no_args`      | 无参数                       | 检查状态                     |
| `from_fn`      | `A`                          | 纯计算                       |
| `with_deps`    | `Arc<D>, A`                  | 使用带权限范围的客户端或配置 |
| `with_context` | `Arc<D>, A, ToolCallContext` | 带截止时间、可取消的操作     |

参数采用实现 `Deserialize`、`Serialize` 和 `JsonSchema` 的对象类型，模型据此了解调用格式。`ToolCallContext` 通过 `is_cancelled()` 和 `cancelled().await` 提供对取消令牌的只读访问。耗时读取可用 `tokio::select!` 同时等待数据和取消信号。用 `operation_id()` 关联操作日志，用 `occurrence()` 区分参数相同的不同调用。

## 组织工具结果

`IntoToolOutput` 把返回值转成统一的内容格式。文本用 `String` 或 `&str`，可序列化对象用 `Json<T>`，多段结果用 `Vec<Content>`，空回复用 `()`。`Result<T, E>` 要求 `T: IntoToolOutput`、`E: Into<SafeFailure>`。对接外部服务时先把诊断信息转换成适合展示的错误码和消息。

工具回复会进入下一次模型请求。应用最终收到的答案可用[结构化输出](./agents-and-outputs)校验。

## 自定义解码与工具发现

`Tool::raw` 将声明、解码、执行和结果转换拆开。对接已有的 JSON 接口时，可在这些环节转换数据：

```rust
use owlagent::{Content, Tool, harness::tools::ToolDeclaration};
use serde_json::{Value, json};

fn echo() -> Tool<()> {
    Tool::raw(
        ToolDeclaration::new("echo", json!({
            "type":"object", "properties":{"text":{"type":"string"}}, "required":["text"]
        })),
        Ok::<Value, _>,
        |_, args, _| Box::pin(async move { Ok(args["text"].clone()) }),
        |value| Ok(vec![Content::Text(value.to_string())]),
    )
}
```

启用工具发现后，模型按需调用 `describe_tool` 展开大型 Schema，传入 `group`、`name` 和 RFC 6901 `pointer`，例如 `/schema/properties/text`。发现阶段读取脱敏副本。大型容器按子指针继续展开；长字符串用上一页的 `scope` 和 `next_offset` 作为下一页的 `scope` 和 `offset`。执行时按原始目标检查授权。

[能力](./capabilities)也可以通过 `BoundToolset::prepare(RunView)` 提供工具注册项，再用 `ToolsetLayer` 调整清单，最后由驱动器发布给模型。`ToolDefinition` 是面向模型的声明；`Tool` 和 `ToolAdapter` 负责注册本地执行与校验。

## 管理长时间运行的工具

如果模型需要查看 `LocalToolExecutionRuntime` 接管的工作，就在智能体上注册 `ToolExecutionCapability`，并将同一个运行时绑定到宿主。需要查看已保留工作时，在后续运行中复用它。当前副作用许可、会话执行顺序和检查点策略仍由宿主分别绑定。

为类型化工具调用 `Tool::with_release_after(wait)`，或通过 `EnvironmentCapability::with_shell_release_after(wait)` 调整运行时托管 Shell 的前台等待时长（默认 2 秒），让运行时在前台等待到期后继续执行。回执确认工作已被接管。`tool_execution_result` 返回对象引用，并标注省略的附件。MCP 媒体结果的大小上限由 `McpLimits.max_result_bytes` 单独控制，默认 256 KiB，传输层的限制仍然生效。

```rust
use owlagent::{
    ExecutionAuthorizer, LocalExecutionLimits, LocalToolExecutionRuntime, RunBindings,
    SafeFailure, ToolExecutionCapability,
};
use std::sync::Arc;

async fn attach_runtime<'a>(
    host: RunBindings<'a>,
    controls: &ToolExecutionCapability,
    authorize: Arc<ExecutionAuthorizer>,
) -> Result<(RunBindings<'a>, LocalToolExecutionRuntime), SafeFailure> {
    let runtime = LocalToolExecutionRuntime::in_memory(LocalExecutionLimits::default(), authorize)
        .await?;
    Ok((controls.attach(host, runtime.clone()), runtime))
}
```

要跨进程重启保留记录，可使用 `BlobBackedExecutionRecordStore`、私有状态 Blob 存储和由宿主管理的记录指针。运行时按容量和 TTL 保留结果。执行记录和前台释放回执可以确认执行归属；仍在运行的工作要等待终态。

## 分别绑定 MCP 和 CodeAct

远端工具服务器使用 `mcp`，宿主管理的代码执行器使用 `codeact`。下面组合两者，接收应用已限定范围的 MCP 宿主和运行时。绑定输入时使用注册能力的同一标识：

```rust
use owlagent::{Agent, RunBindings, RunStream};
use owlagent::harness::{
    capability::codeact::{CodeActCapability, CodeActRunner, CodeActRuntime},
    mcp::{McpCapability, McpHost, McpRunInput},
};
use std::sync::Arc;

fn connected(host: RunBindings<'_>, server: Arc<dyn McpHost>, runtime: Arc<dyn CodeActRuntime>,
             grants: std::collections::BTreeSet<String>)
    -> Result<RunStream<String>, Box<dyn std::error::Error>>
{
    let mcp = McpCapability::new("tickets", "desk")?.with_grants(grants);
    let host = host.with_capability_input(&mcp, McpRunInput(server))
        .with_codeact_runtime(runtime);
    let agent = Agent::builder("desk")
        .capability(mcp)
        .capability(CodeActCapability::new([CodeActRunner::Inline]))
        .build()?;
    Ok(agent.run("Count open tickets by priority").host(host).stream())
}
```

- **MCP：** 宿主提供传输、工具授权和 Schema 编译器。给每台服务器分配独立的小写字母前缀。模型读取对助手可见的内容，协议元数据留在应用中。
- **CodeAct：** `Inline` 提供 `run_code`。添加 `Program` 后，可用 `run_program` 按别名和路径选择 UTF-8 源文件。各层工具按目标挂载单独授权，允许内联回调时指定 `CodeActToolPolicy::Inline`。在普通图响应中，CodeAct 运行器必须是该批次唯一的工具调用。

::: warning 授权本地 MCP 端点
MCP 需要访问已获批的回环端点时，为该端点单独开一次运行。将 `RunLimits.allowed_hosts` 与获批主机取交集，按运行范围应用 `PrivateNetworkAccess::AllowLocal`。保留租户更严格的限制，逐跳检查重定向和解析地址。
:::

必要的 MCP 来源使用 `McpOnError::Fail`；可选来源可以用 `Skip` 跳过连接或发现失败。`McpHost::protocol` 默认使用 `McpProtocol::Current`，只有获准且确实需要旧握手的服务端才使用 `LegacyInitialize`。宿主通过 `DefinitionAuthority` 控制哪些发现的定义可以提供给模型，执行时还要核对当前工具授权。

## 路由 Web 请求和连接器调用

1. 查询公开信息使用 `owlagent::harness::web`。以 `WebProvider` 和本次运行的有效限制创建 `WebAccess::new(provider, limits)`。用 `search` 发现页面，再用 `scrape` 读取指定页面。
2. 操作账户资源使用 `owlagent::harness::connector`。配对 `ConnectorProvider` 和 `ConnectorHost`。按用户访问范围调用 `start_setup`、`complete_setup`。先固定账户和 `tool_catalog` 返回的版本，再调用 `dispatch`。
3. 收到外部事件后，调用 `verify_event` 验证事件信封，去重后再投递。写操作可接入[人工审批](./human-in-the-loop-and-steering)。
