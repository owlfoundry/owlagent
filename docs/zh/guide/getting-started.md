---
title: OwlAgent 快速入门
description: 使用 OwlAgent、OpenAI 和本地 Rust 工具运行第一个智能体。
---

# 快速开始

在 Rust 程序中调用模型，并向模型开放一个本地函数。`LocalHost` 使用同一套运行机制执行智能体，无需自行接入宿主服务。

## 运行第一个智能体

安装基础版 OwlAgent 和 Tokio，并在当前环境中设置 `OPENAI_API_KEY`：

```bash
cargo new hello-owl
cd hello-owl
cargo add --git https://github.com/owlfoundry/owlagent owlagent --no-default-features
cargo add tokio --features rt,macros
```

将 `src/main.rs` 替换为以下代码：

```rust
use owlagent::{Agent, OpenAiResponses};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let model = OpenAiResponses::from_env("gpt-4.1-mini")?;
    let agent = Agent::builder("hello")
        .tool_text0("ping", "Return the service status", || async { "pong" })
        .build()?;
    let result = agent
        .run("Call ping, then tell me what it returned.")
        .embedded(model.binding())
        .await?;
    println!("{}", result.into_output()?);
    Ok(())
}
```

执行 `cargo run`。`from_env` 使用官方 HTTPS 端点；适配器的 `binding()` 按实际端点生成模型连接策略。也可以使用 `AnthropicMessages::from_env`（`ANTHROPIC_API_KEY`）或 `GoogleGemini::from_env`（`GEMINI_API_KEY`）。想在不连接供应商的情况下运行测试，请使用[模型与测试指南](./models-and-testing)中的脚本模型。

`LocalHost` 只自动授权定义中静态注册的本地工具，并拒绝私网模型连接。Rust 工具闭包仍以应用程序进程的权限运行，请只注册可信代码。

如需结构化结果，为结果类型派生 `Deserialize` 和 `JsonSchema` 后调用 `.output_json::<T>()`。它验证原始 JSON，且默认不产生公开视图。要展示结果，请显式使用 `.output_json_with_view(...)` 指定公开字段，或用 `.output_public_json::<T>()` 公开整个结构。

## 接入自己的宿主

自定义授权、远程工具、持久化和恢复时，通过 `.host(bindings)` 运行。同一个定义可以接收普通文本，也可以用 `RunInput::keyed` 为输入指定稳定的幂等键。将 `.await` 换成 `.stream()` 可逐条读取事件。

`into_output()` 只提取已完成的业务值。如果运行失败、暂停、取消，或完成时没有输出，可通过 `RunIncomplete::into_result()` 取回完整结果，检查用量和继续执行所需的信息。

见[宿主运行](./host-runs)和[架构](./architecture)。
