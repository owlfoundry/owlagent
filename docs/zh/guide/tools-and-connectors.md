---
title: 工具、MCP、CodeAct、Web 与连接器
description: 用独立的宿主授权和执行策略接入本地函数及外部能力。
---

# 工具与连接器

用异步 Rust 闭包给智能体添加本地工具。通过 `EmbeddedHost` 运行时，静态注册的本地工具可直接执行。

## 注册本地函数

在[真实模型 CLI](./getting-started) 项目中，用下面的示例替换 `src/main.rs`。添加 `serde`（启用 `derive`）和 `schemars` 1。工具参数和最终输出各有自己的类型：

```bash
cargo add serde --features derive
cargo add schemars@1
```

```rust
use owlagent::{Agent, EmbeddedHost, OpenAiResponses, Tool, Toolset};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

#[derive(Deserialize, Serialize, JsonSchema)]
struct Pair { left: i32, right: i32 }

#[derive(Deserialize, JsonSchema)]
struct Answer { sum: i64 }

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let tools = Toolset::new()
        .tool(Tool::no_args("ping", "Check service status", || async { "pong" }))
        .tool(Tool::from_fn("add", "Add two integers", |p: Pair| async move {
            (i64::from(p.left) + i64::from(p.right)).to_string()
        }));
    let agent = Agent::builder("calculator")
        .toolset(tools)
        .output_json::<Answer>()
        .build()?;
    let model = OpenAiResponses::from_env("gpt-5.4")?;
    let host = EmbeddedHost::new(model.into_binding());
    let answer = agent.run("Use add to sum 19 and 23.")
        .embedded(host).await?.into_output()?;
    println!("{}", answer.sum);
    Ok(())
}
```

`Tool::from_fn` 先按 Schema 校验参数，再反序列化。`output_json` 校验最终结果，默认不生成公开视图。用 `output_json_with_view` 选择公开字段，或用 `output_json_public` 公开整个可序列化结果。

工具需要检查取消状态或截止时间时，用 `Tool::with_context`。回调依次接收 `Arc<D>`、参数和 `ToolCallContext`，可以通过 `operation_id()` 关联日志。

注册下面的 `add` 来替换上面的同名工具，可在宿主日志中关联每次调用：

```rust
use owlagent::ToolCallContext;

let add = Tool::with_context(
    "add", "Add two integers",
    |_, p: Pair, ctx: ToolCallContext| async move {
        eprintln!("add: {:?}", ctx.operation_id());
        (i64::from(p.left) + i64::from(p.right)).to_string()
    },
);
let tools = Toolset::new().tool(add);
```

## 分别绑定 MCP 和 CodeAct

启用 `mcp` 后注册 `McpCapability`，由宿主通过 `McpRunInput` 提供传输、授权和 Schema 编译器。启用 `codeact` 后注册 `CodeActCapability`，绑定 `Arc<dyn CodeActRuntime>`。

下例只用于专门访问本地服务的运行。宿主已批准 MCP 回环端点 `127.0.0.1`，并为本次运行准备好 `local_run_policy`。保留原有策略，将允许的主机范围与该地址取交集，再一次性绑定配置：

```rust
use owlagent::{
    core::PrivateNetworkAccess,
    harness::run::HostConfiguration,
};

let mut host: HostConfiguration = local_run_policy;
let loopback = "127.0.0.1";
match &mut host.limits.allowed_hosts {
    Some(hosts) => hosts.retain(|name| name == loopback),
    None => host.limits.allowed_hosts = Some([loopback.to_owned()].into()),
}
host.limits.private_network_access.get_or_insert(PrivateNetworkAccess::AllowLocal);
let bindings = bindings
    .with_capability_input(&mcp, mcp_input)
    .with_codeact_runtime(runtime)
    .replace_host_configuration(host);
```

- **MCP：** 只保留未指定 `audience`，或受众合法且包含 `assistant` 的内容块。仅面向用户、受众为空或格式错误的块都会被丢弃。协议层 `_meta` 不进入模型内容，`structuredContent` 仍按业务数据处理。
- **CodeAct：** `run_code` 执行传入的代码。调用 `run_program` 可传 `{"alias":"review","path":"report.py"}`。别名只决定从哪里读取 UTF-8 源码；嵌套调用各自选择挂载并接受授权。允许内联回调时显式设置 `CodeActToolPolicy::Inline`。
- **Web 和连接器：** 搜索和抓取由 `WebProvider` 提供。为 `ConnectorProvider`、`ConnectorHost` 固定账号和目录版本。接收 webhook 时先验证原始消息并去重，再投递。

::: warning 直连网络
`replace_host_configuration` 会替换整份宿主配置。不要用 `HostConfiguration::default()` 覆盖已有的主机限制、预算、授权和必需检查。

直连默认采用 `PrivateNetworkAccess::Deny`。`AllowLocal` 作用于整次运行，不限于某个 MCP 服务。上例保留显式的 `Deny`，也不会把已被排除的回环地址加回允许列表。云元数据地址始终被拒绝。每次连接前都要复核重定向目标和解析出的地址。
:::

## 自定义解码与工具发现

要自行解码或转换结果，用 `Tool::raw` 传入声明、解码器、执行函数和结果映射函数。

```mermaid 发现阶段展示脱敏后的定义，执行仍需针对原目标授权。
flowchart TD
    D[工具发现] --> T[确定目标]
    T --> A[宿主授权]
    A --> R[工具结果]
```

定义过大时，向 `describe_tool` 传入 `group`、`name` 和 RFC 6901 `pointer`，例如 `/schema/properties/key`。指针在脱敏后的副本上取值，不会沿 `$ref` 跳转。大型对象或数组返回子指针，长字符串按 Unicode 标量值分页。下一次请求使用上页的 `scope`，将 `next_offset` 传给 `offset`。

下一步：[委派有权限边界的任务](./subagents)。
