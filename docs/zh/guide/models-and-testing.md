---
title: 模型绑定、OAuth 与离线 Rust 测试
description: 接入 OpenAI、Anthropic 或 Google，通过确定性测试查看模型请求，并离线回放供应商报文。
---

# 模型与测试

`ModelBinding` 把模型实现与允许访问的目标绑定在一起。给同一个智能体传入不同的绑定，即可在离线测试和在线模型之间切换。

## 绑定供应商

使用官方 HTTPS 接口时，在环境变量中设置密钥，按模型 ID 选择绑定。每个标签页都是一个完整的辅助函数。在[入门项目](./getting-started)中调用 `agent.run(prompt).embedded(bind(id)?).await?`。

::: code-group

```rust [Responses]
use owlagent::{ModelBinding, OpenAiResponses, SafeFailure};

fn bind(id: &str) -> Result<ModelBinding<'static>, SafeFailure> {
    // OPENAI_API_KEY
    Ok(OpenAiResponses::from_env(id)?.into_binding())
}
```

```rust [Chat]
use owlagent::{ModelBinding, OpenAiChatCompletions, SafeFailure};

fn bind(id: &str) -> Result<ModelBinding<'static>, SafeFailure> {
    // OPENAI_API_KEY
    Ok(OpenAiChatCompletions::from_env(id)?.into_binding())
}
```

```rust [Anthropic]
use owlagent::{ModelBinding, AnthropicMessages, SafeFailure};

fn bind(id: &str) -> Result<ModelBinding<'static>, SafeFailure> {
    // ANTHROPIC_API_KEY
    Ok(AnthropicMessages::from_env(id)?.into_binding())
}
```

```rust [Google]
use owlagent::{ModelBinding, GoogleGenerateContent, SafeFailure};

fn bind(id: &str) -> Result<ModelBinding<'static>, SafeFailure> {
    // GEMINI_API_KEY
    Ok(GoogleGenerateContent::from_env(id)?.into_binding())
}
```

:::

`from_env` 选择供应商端点并读取凭据，`into_binding()` 根据适配器访问的目标生成出站策略。进程内模型则使用 `ModelBinding::new(Arc::new(model), EgressPolicy::LocalOnly)`。

## 配置模型路由与凭据

`ModelProfile` 描述路由（范围、接口方言、模型 ID、供应商来源）和能力。按真实部署填写，`ModelProfile::new` 会把路由和两组覆盖值合并。工具调用看 `function_tools`，原生结构化输出看 `native_json_schema`。

在模型请求转换层，`RequestSettings` 提供 `max_output_tokens`、`parallel_tools`、`tool_choice` 等参数。逐项对照模型能力配置。要限制整次运行的请求数和 token 数，使用 `RunLimits.budget`。

需要轮换凭据时启用 `oauth`。向适配器传入已授权的端点、属于同一账户和接口系列的模型配置，以及绑定到该目标的 `OAuthSource`。

```rust
use owlagent::{ModelBinding, OpenAiResponses};
use owlagent::model::{
    ModelProfile,
    adapters::{EndpointPolicy, TransportLimits, openai::ResponsesOptions},
    oauth::{OAuthSource, OAuthTarget, RotationOwner},
};
use std::sync::Arc;

fn tenant_model(profile: ModelProfile, url: &str, policy: &EndpointPolicy,
                owner: Arc<RotationOwner>, target: OAuthTarget)
    -> Result<ModelBinding<'static>, Box<dyn std::error::Error>>
{
    let auth = OAuthSource::bind(owner, vec![target])?;
    let model = OpenAiResponses::bind(profile, url, ResponsesOptions::default(),
        policy, TransportLimits::default(), Arc::new(auth))?;
    Ok(model.into_binding())
}
```

共用同一刷新令牌的路由共享一个 `RotationOwner`。多进程部署用 `AtomicStore` 持久化刷新任务的占用记录。账户选择和凭据存储由宿主管理。

## 离线验证结果

执行 `cargo add --dev owlagent@0.4 --features testing`，并为 Tokio 开启 `rt,macros`。把下面的测试放入 `tests/answer.rs`，执行 `cargo test --test answer`。

```rust
use owlagent::{Agent, ModelBinding, model::{EgressPolicy, testing::TestModel}};
use std::sync::Arc;

#[tokio::test]
async fn fixed_answer() {
    let model = TestModel::new().seed(7).custom_output("ready".into());
    let binding = ModelBinding::new(Arc::new(model), EgressPolicy::LocalOnly);
    let agent = Agent::builder("status").build().unwrap();
    let result = agent.run("Report status").embedded(binding).await.unwrap();
    assert_eq!(result.into_output().unwrap(), "ready");
}
```

用 `TestModel` 固定输出，或按 Schema 生成参数。用 `call_tools(CallTools::Selected(...))` 指定工具。测试关心增量、调用和结束事件的先后顺序时，选 `ScriptedModel`。

若工具参数生成报 `unsupported_schema_fixture`，可在脚本的 `PartKind::FunctionCall` 轮次中明确提供 JSON 参数，让真实校验器检查指定的值。

## 检查一次预备请求

把第二个测试保存为 `tests/request.rs`。外层集合的每项对应一次模型请求，内层向量按顺序发出该轮供应商事件。

```rust
use owlagent::{Agent, ModelBinding, model::{EgressPolicy, FinishReason, PartKind,
    PartValue, ProviderEvent, testing::{ScriptedModel, Step}}};
use std::sync::Arc;

#[tokio::test]
async fn inspect_request() {
    let model = Arc::new(ScriptedModel::from_steps([vec![
        Step::Emit(ProviderEvent::PartStart { id: 0, kind: PartKind::Text }),
        Step::Emit(ProviderEvent::PartEnd {
            id: 0, value: Some(PartValue::Text("ready".into())),
        }),
        Step::Emit(ProviderEvent::Finished {
            reason: FinishReason::Stop, safe_detail: None,
        }),
    ]]));
    let binding = ModelBinding::new(model.clone(), EgressPolicy::LocalOnly);
    let agent = Agent::builder("fixture").build().unwrap();
    let result = agent.run("Say ready").embedded(binding).await.unwrap();
    assert_eq!(result.into_output().unwrap(), "ready");
    let sent = model.received();
    assert_eq!(sent.len(), 1);
    let (request, _info) = &sent[0];
    assert_eq!(request.history().messages.len(), 1);
    assert!(request.tools().is_empty());
}
```

`received()` 将预备请求与 `RequestInfo` 配对。用 `tools()` 检查声明的工具名，用 `history()` 检查模型实际收到的消息。测试工具往返时，第一轮发函数调用，再安排第二轮，检查 `sent[1].0.history()` 里的工具回复。

## 验证供应商报文

Cassette 是预先录制的供应商请求和响应。缓存好 Cargo 依赖后，在 OwlAgent 仓库根目录离线回放：

```bash
cargo test --locked --offline -p owlagent-model --test cassette --features realtime
```

这一层适合检查供应商报文细节。例如，Gemini 将并行调用的 `functionResponse` 放入同一条用户消息，后续用户输入另起一条。请求中包含供应商文件时，按路由、文件 ID 和 MIME 类型绑定 `ProviderFileAuthorizer`。详见[媒体转换](./memory-objects-media)。
