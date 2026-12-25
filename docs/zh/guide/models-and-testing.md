---
title: 模型、OAuth 与确定性测试
description: 绑定模型配置和凭据，选择测试夹具，并在本地回放供应商请求记录。
---

# 模型与测试

先确认模型实际收到了什么，再排查供应商接口。启用 `testing`，复用[快速入门](./getting-started)中的文本智能体和 `prompt()`。宿主提供身份和授权回调，下面的测试无需 API 密钥。

## 检查一次预备请求

```rust
use owlagent::{
    harness::run::{EgressPolicy, ModelBinding, RunBindings},
    model::{CancellationToken, FinishReason, PartKind, PartValue, ProviderEvent,
            testing::{ScriptedModel, Step}},
};

let model = Arc::new(ScriptedModel::from_steps([vec![
    Step::Emit(ProviderEvent::PartStart { id: 0, kind: PartKind::Text }),
    Step::Emit(ProviderEvent::PartEnd {
        id: 0, value: Some(PartValue::Text("ready".into())),
    }),
    Step::Emit(ProviderEvent::Finished {
        reason: FinishReason::Stop, safe_detail: None,
    }),
]]));
let bindings = RunBindings::new(
    identity, ModelBinding::new(model.clone(), EgressPolicy::LocalOnly),
    authority, CancellationToken::new(),
);
let result = agent.run((), prompt(), bindings, Default::default()).await.unwrap();
assert_eq!(result.output.as_deref(), Some("ready"));
assert_eq!(model.received().len(), 1);
```

`ScriptedModel::received()` 返回预备请求及对应的 `RequestInfo`。对元组第一项调用 `history()`，就能看到投影后发给模型的历史，再与宿主检查点里的原始历史比较。

```mermaid 测试模型检查预备请求，录制回放检查供应商的报文格式。
flowchart TD
    R[预备请求] --> S[ScriptedModel]
    R --> A[供应商适配器]
    A --> C[录制回放]
```

## 验证供应商报文

基础版本支持 OpenAI Responses 或 Chat Completions、Anthropic Messages 和 Google GenerateContent。按实际路由绑定凭据、`ModelProfile` 和出站策略。宿主需要轮换 OAuth 凭据时可启用 `oauth`。在仓库中执行以下命令即可离线回放录制样本：

```bash
cargo test --locked -p owlagent-model --test cassette --features realtime
```

以 Gemini 为例，查看 `contents` 数组。并行调用对应的 `functionResponse` 会单独组成一条用户消息，普通用户输入另起一条。回复缺失或与调用不匹配会导致投影失败，不能把后续文字拼进工具回复组。

`ProviderFile` 还需要 `ProviderFileAuthorizer` 核对当前路由、文件 ID 和 MIME 类型。未提供授权时，即使是重试也不能发送该文件。下一步：[配置媒体规则](./memory-objects-media)。
