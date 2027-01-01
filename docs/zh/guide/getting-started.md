---
title: 快速上手 OwlAgent Rust SDK
description: 离线运行第一个 Rust 智能体，切换到四种模型接口之一，再让模型调用类型化工具。
---

# 快速入门

先用固定回复验证程序，再切换到真实模型，最后让模型调用 Rust 函数。三步都在自己的进程里运行智能体。

## 运行第一个智能体

**60 秒离线入门。** 用稳定版 Rust 创建项目。首次构建时 Cargo 会下载依赖，示例本身在本地运行，无需 API 密钥。

```bash
cargo new hello-owl
cd hello-owl
cargo add owlagent@0.4 --features testing
cargo add tokio --features rt,macros
```

将 `src/main.rs` 替换为以下程序：

```rust
use owlagent::{Agent, EmbeddedHost, ModelBinding};
use owlagent::model::{EgressPolicy, testing::TestModel};
use std::sync::Arc;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let text = "Hello from OwlAgent";
    let model = TestModel::new()
        .custom_output(text.into());
    let binding = ModelBinding::new(
        Arc::new(model),
        EgressPolicy::LocalOnly,
    );
    let host = EmbeddedHost::new(binding);

    let agent = Agent::builder("hello")
        .build()?;
    let reply = agent.run("Say hello")
        .embedded(host).await?.into_output()?;
    println!("{reply}");
    Ok(())
}
```

执行 `cargo run`，终端会打印 `Hello from OwlAgent`。`TestModel` 提供固定答案，`EmbeddedHost` 为这次运行分配独立身份。`into_output()` 取出最终的 `String`。

## 接入真实模型

在终端中设置所选供应商的密钥变量，将 `MODEL_ID` 设为该账户可用的模型名。用下面的命令行程序替换 `src/main.rs`，第一个参数选择接口：

| 参数        | 接口                    | 环境变量            |
| ----------- | ----------------------- | ------------------- |
| `responses` | OpenAI Responses        | `OPENAI_API_KEY`    |
| `chat`      | OpenAI Chat Completions | `OPENAI_API_KEY`    |
| `anthropic` | Anthropic Messages      | `ANTHROPIC_API_KEY` |
| `google`    | Google GenerateContent  | `GEMINI_API_KEY`    |

```rust
use owlagent::{AnthropicMessages, GoogleGenerateContent,
    OpenAiChatCompletions, OpenAiResponses};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args().skip(1);
    let id = std::env::var("MODEL_ID")?;
    let model = match args.next().as_deref() {
        Some("responses") => OpenAiResponses::from_env(id)?.into_binding(),
        Some("chat") => OpenAiChatCompletions::from_env(id)?.into_binding(),
        Some("anthropic") => AnthropicMessages::from_env(id)?.into_binding(),
        Some("google") => GoogleGenerateContent::from_env(id)?.into_binding(),
        _ => return Err("choose responses, chat, anthropic or google".into()),
    };
    let prompt = args.next().ok_or("pass a prompt")?;
    let agent = owlagent::Agent::builder("hello").build()?;
    let result = agent.run(prompt).embedded(model).await?;
    println!("{}", result.into_output()?);
    Ok(())
}
```

执行 `cargo run -- responses "Say hello"`，按需替换 `responses`。`from_env` 读取凭据，`into_binding()` 将适配器和出站访问策略组合起来。真实模型用基础包即可，离线测试用 `testing`。

`.embedded(model)` 使用默认嵌入式宿主。需要附加价格目录或取消令牌时，可传入 `EmbeddedHost::new(model).with_cost_catalog(catalog)` 或 `EmbeddedHost::new(model).with_cancellation(cancel)`。

## 添加第一个类型化工具

选择支持函数调用的模型。执行下面的命令，把上面程序中的 `let agent = ...;` 改为 `let agent = calculator()?;`，再将函数追加到文件末尾。

```bash
cargo add serde --features derive
cargo add schemars@1
```

```rust
fn calculator() -> Result<owlagent::Agent, owlagent::BuildError> {
    #[derive(serde::Deserialize, serde::Serialize, schemars::JsonSchema)]
    struct Pair { left: i32, right: i32 }

    owlagent::Agent::builder("calculator")
        .tool(owlagent::Tool::from_fn("add", "Add two integers", |p: Pair| async move {
            eprintln!("add: {} + {}", p.left, p.right);
            (i64::from(p.left) + i64::from(p.right)).to_string()
        }))
        .build()
}
```

执行 `cargo run -- responses "Call add with 19 and 23"`。标准错误中出现 `add: 19 + 23`，就能确认函数确实执行了。SDK 根据 `Pair` 生成的 Schema 校验参数，解码后调用函数，再把结果交回模型组织回答。

## 选择下一步

- [核心概念](./core-concepts)：了解哪些定义可以复用，哪些资源要逐次绑定。
- [智能体与输出](./agents-and-outputs)：把模型回答转成 Rust 结构体。
- 动手实现[本地编码助手](./app-cli-agent)或[多租户后端](./app-hosted-service)。
