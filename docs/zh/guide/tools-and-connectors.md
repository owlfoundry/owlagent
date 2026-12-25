---
title: 工具、MCP、CodeAct、Web 与连接器
description: 用独立的宿主授权和执行策略接入本地函数及外部能力。
---

# 工具与连接器

先为智能体开放一个 Rust 函数，再按需接入远程工具和回调。基础版本支持本地工具、Web 和连接器接口。宿主负责授权、执行顺序和副作用准入。下例使用 `serde_json` 和已配置计价策略的 `HarnessBuilder<(), String>`。

## 注册本地函数

```rust
use owlagent::{core::Content, harness::tools::{Tool, ToolDeclaration}};
use serde_json::{Value, json};

let ping = Tool::standalone(
    ToolDeclaration::new("ping", json!({"type":"object", "properties":{}})),
    Ok::<Value, _>,
    None,
    |_, _| Box::pin(async { Ok(()) }),
    |()| Ok(vec![Content::Text("pong".into())]),
);
let agent = builder.tool(ping).build()?;
```

让模型用 `{}` 调用 `ping`，工具回复里应出现 `pong`。检查工具本身的结果，再核对模型最终答复。

```mermaid 发现阶段展示脱敏后的定义，执行仍需针对原目标授权。
flowchart TD
    D[工具发现] --> T[确定目标]
    T --> A[宿主授权]
    A --> R[工具结果]
```

定义过大时，向 `describe_tool` 传入 `group`、`name` 和 RFC 6901 `pointer`，例如 `/schema/properties/key`。指针在脱敏后的副本上取值，不会沿 `$ref` 跳转。大型对象或数组返回子指针，长字符串按 Unicode 标量值分页。下一次请求使用上页的 `scope`，将 `next_offset` 传给 `offset`。

## 分别绑定 MCP 和 CodeAct

启用 `mcp` 后注册 `ContextualMcp`，由宿主通过 `McpRunInput` 提供传输、授权和 Schema 编译器。启用 `codeact` 后注册 `CodeActCapability`，绑定 `Arc<dyn CodeActRuntime>`。

下例只用于专门访问本地服务的运行。宿主已批准 MCP 回环端点 `127.0.0.1`，并为本次运行准备好 `local_run_policy`。保留原有策略，将允许的主机范围与该地址取交集，再一次性绑定配置：

```rust
use owlagent::{
    core::PrivateNetworkAccess,
    harness::{capability::Capability, run::HostConfiguration},
};

let mut host: HostConfiguration = local_run_policy;
let loopback = "127.0.0.1";
match &mut host.limits.allowed_hosts {
    Some(hosts) => hosts.retain(|name| name == loopback),
    None => host.limits.allowed_hosts = Some([loopback.to_owned()].into()),
}
host.limits.private_network_access.get_or_insert(PrivateNetworkAccess::AllowLocal);
let bindings = bindings
    .with_input(mcp.id().clone(), mcp_input)
    .with_codeact_runtime(runtime)
    .with_host_configuration(host);
```

- **MCP：** 只保留未指定 `audience`，或受众合法且包含 `assistant` 的内容块。仅面向用户、受众为空或格式错误的块都会被丢弃。协议层 `_meta` 不进入模型内容，`structuredContent` 仍按业务数据处理。
- **CodeAct：** `run_code` 执行传入的代码。调用 `run_program` 可传 `{"alias":"review","path":"report.py"}`。别名只决定从哪里读取 UTF-8 源码；嵌套调用各自选择挂载并接受授权。允许内联回调时显式设置 `CodeActToolPolicy::Inline`。
- **Web 和连接器：** 搜索和抓取由 `WebProvider` 提供。为 `ConnectorProvider`、`ConnectorHost` 固定账号和目录版本。接收 webhook 时先验证原始消息并去重，再投递。

::: warning 直连网络
`with_host_configuration` 会替换整份宿主配置。不要用 `HostConfiguration::default()` 覆盖已有的主机限制、预算、授权和必需检查。

直连默认采用 `PrivateNetworkAccess::Deny`。`AllowLocal` 作用于整次运行，不限于某个 MCP 服务。上例保留显式的 `Deny`，也不会把已被排除的回环地址加回允许列表。云元数据地址始终被拒绝。每次连接前都要复核重定向目标和解析出的地址。
:::

下一步：[委派有权限边界的任务](./subagents)。
