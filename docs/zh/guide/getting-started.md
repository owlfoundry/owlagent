---
title: OwlAgent 快速入门
description: 用 TestModel 离线运行 Rust 智能体，切换到 OpenAI，再通过 RunBindings 接入多租户授权。
---

# 快速开始

先用固定回复验证程序，再换成真实模型。两种方式都使用进程内的 `EmbeddedHost`，无需单独启动服务。

## 运行第一个智能体

用稳定版 Rust 创建项目。`testing` 提供离线模型，不需要 API 密钥：

```bash
cargo new hello-owl
cd hello-owl
cargo add owlagent@0.2 --no-default-features --features testing
cargo add tokio --features rt,macros
```

将 `src/main.rs` 替换为以下代码：

```rust
use owlagent::{
    Agent, EmbeddedHost, ModelBinding,
    model::{EgressPolicy, testing::TestModel},
};
use std::sync::Arc;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let model = TestModel::new()
        .custom_output("Hello from OwlAgent".into());
    let host = EmbeddedHost::new(ModelBinding::new(
        Arc::new(model), EgressPolicy::LocalOnly,
    ));

    let agent = Agent::builder("hello")
        .build()?;
    let reply = agent.run("Say hello")
        .embedded(host)
        .await?
        .into_output()?;
    println!("{reply}");
    Ok(())
}
```

执行 `cargo run`，应输出 `Hello from OwlAgent`。`TestModel` 返回固定文本。要检查模型收到的请求，参见[模型与测试](./models-and-testing)。

## 接入真实模型

在另一个 CLI 项目中安装基础版和 Tokio，无需 `testing`。把 `OPENAI_API_KEY` 设置在本地环境中：

```bash
cargo add owlagent@0.2 --no-default-features
cargo add tokio --features rt,macros
```

```rust
use owlagent::{Agent, EmbeddedHost, OpenAiResponses};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let model = OpenAiResponses::from_env("gpt-5.4")?;
    let host = EmbeddedHost::new(model.into_binding());
    let agent = Agent::builder("hello").build()?;
    let prompt = std::env::args().nth(1).ok_or("pass a prompt")?;
    let reply = agent.run(prompt).embedded(host).await?.into_output()?;
    println!("{reply}");
    Ok(())
}
```

将程序保存到 `src/main.rs`，执行 `cargo run -- "Say hello"`。这会向 OpenAI 官方 HTTPS 端点发送请求，可能产生费用。`into_binding()` 根据端点生成出站访问策略。也可用 `AnthropicMessages::from_env`（`ANTHROPIC_API_KEY`）或 `GoogleGenerateContent::from_env`（`GEMINI_API_KEY`）。

`EmbeddedHost` 只自动授权静态注册的本地工具，并拒绝私网模型连接。工具闭包以应用进程的权限运行，请只注册可信代码。参见[类型化工具与结构化输出](./tools-and-connectors)。

## 接入自己的宿主

多租户服务可复用同一个 `Agent`。每次请求都从已认证的租户上下文取得身份、模型和授权回调，并传入本次运行的取消令牌：

```rust
use owlagent::{Agent, ModelBinding, RunBindings, CancellationToken};
use owlagent::harness::run::{RunAuthority, RunIdentity};
use std::sync::Arc;

async fn answer(
    agent: &Agent,
    prompt: &str,
    identity: RunIdentity,
    model: ModelBinding<'_>,
    authority: Arc<RunAuthority>,
    cancel: CancellationToken,
) -> Result<String, Box<dyn std::error::Error>> {
    let bindings = RunBindings::new(identity, model, authority, cancel);
    let result = agent.run(prompt).host(bindings).await?;
    Ok(result.into_output()?)
}
```

`into_output()` 提取已完成的输出。需要处理暂停、取消或失败时，保留 `IntoOutputError` 中的完整结果。参见[宿主运行与恢复](./host-runs)和[架构](./architecture)。
