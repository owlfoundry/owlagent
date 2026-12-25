---
title: 模型、OAuth 与确定性测试
description: 绑定模型配置和凭据，选择测试夹具，并在本地回放供应商请求记录。
---

# 模型与测试

**Feature：**基础版本支持增量模型；`oauth` 提供 OAuth 凭据支持，`realtime` 提供双工会话，`testing` 提供夹具。宿主通过 `ModelBinding` 绑定所选路由，用 `ModelProfile` 描述实际服务模型的能力和限制。

## 绑定模型路由

1. 选择供应商适配器：OpenAI Responses 或 Chat Completions、Anthropic Messages，或 Google GenerateContent。按供应商和部署绑定路由配置及凭据。定义允许在多个获准且兼容的路由间选择时，提供 `ProviderCatalog` 或解析器。
2. 使用 OAuth 时，通过 `RotationOwner` 和针对帐号的 `OAuthTarget` 绑定 `OAuthAuthSource`。宿主管理凭据租约和原子轮换。令牌留在私有凭据边界，不进入公开历史、遥测或可移植检查点。
3. 自定义进程内模型时，在配置中启用 `Transport::InMemory`，在 `Model::stream` 中调用 `model::establish` 并生成 `DispatchStream`。`hosted_flow` 在关闭全部可选 feature 的条件下演示了完整边界。

预备请求可以收窄模型能力、投影工具与媒体，或省略不兼容的供应商重放数据。在[用量记录](./usage-and-pricing)中区分所选模型和实际服务模型。处理流中断时，检查明确的终态或挂起证据。

## 选择合适的测试边界

用 `ScriptedModel` 和 `TestHost` 验证确定性的宿主路径。通过 `ScriptedModel::received()` 查看实际预备请求，从宿主的检查点证据查看规范历史。仓库的 Provider Cassette Replay 集成测试使用已保存的请求记录验证供应商协议帧与适配器：

```bash
cargo test --locked -p owlagent-model --test cassette --features realtime
```

回放仅在本地进行。录制需显式设置 `OWLAGENT_RECORD_CASSETTES=1`，另需指定用例、凭据和输出位置。日常测试和 CI 只运行回放。
