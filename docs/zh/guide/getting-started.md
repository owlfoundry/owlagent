---
title: OwlAgent 快速入门
description: 通过 OwlAgent 统一接口运行第一个 Rust 智能体，并在本地验证宿主集成，无需供应商账号。
---

# 快速入门

`Agent` 定义行为。每次启动时，宿主为本次运行绑定模型、权限和身份。示例使用 `testing` 提供的内存模型，无需供应商账号。

## 运行最小宿主

使用[工作区的 Rust 工具链](https://github.com/owlfoundry/owlagent/blob/main/rust-toolchain.toml)，创建二进制项目并添加统一入口和 Tokio：

```bash
cargo new hello-owl
cd hello-owl
cargo add --git https://github.com/owlfoundry/owlagent owlagent --no-default-features --features testing
cargo add tokio --features rt,macros
```

将以下代码保存到 `src/main.rs`：

```rust
use std::sync::Arc;

use owlagent::{
    core::{Content, HistoryScope, InputId, InputKey, InputSource, LineageId, RunId, ThreadId},
    harness::{
        Agent, HarnessBuilder, RunInput,
        composition::ModelCostPolicy,
        run::{EgressPolicy, ModelBinding, RunBindings, RunDisposition, RunIdentity, RunOverrides},
    },
    model::{
        CancellationToken, FinishReason, PartKind, PartValue, ProviderEvent,
        testing::{ScriptedModel, Step},
    },
};

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let agent: Agent<(), String> = HarnessBuilder::new("greeting")
        .cost_policy(ModelCostPolicy::Disabled)
        .text_output()
        .build()
        .unwrap();
    let model = ScriptedModel::from_steps([vec![
        Step::Emit(ProviderEvent::PartStart {
            id: 0,
            kind: PartKind::Text,
        }),
        Step::Emit(ProviderEvent::PartEnd {
            id: 0,
            value: Some(PartValue::Text("Hello from OwlAgent".into())),
        }),
        Step::Emit(ProviderEvent::Finished {
            reason: FinishReason::Stop,
            safe_detail: None,
        }),
    ]]);
    let bindings = RunBindings::new(
        RunIdentity {
            history: HistoryScope {
                thread_id: ThreadId::new("example-thread"),
                lineage_id: LineageId::new("example-lineage"),
            },
            run_id: RunId::new("example-run"),
            principal: "example-user".into(),
        },
        ModelBinding::new(Arc::new(model), EgressPolicy::LocalOnly),
        Arc::new(|_, _| true),
        CancellationToken::new(),
    );
    let input = RunInput {
        key: InputKey {
            source: InputSource::new("example"),
            input_id: InputId::new("hello"),
        },
        content: vec![Content::Text("Say hello".into())],
    };
    let result = agent
        .run((), input, bindings, RunOverrides::default())
        .await
        .unwrap();
    assert_eq!(result.outcome.disposition(), &RunDisposition::Completed);
    println!("{}", result.output.unwrap());
}
```

运行 `cargo run`，程序会输出 `Hello from OwlAgent`。`RunBindings::new` 接收运行身份、模型、授权回调和取消令牌。示例中的放行回调只用于测试；实际应用应按操作检查当前权限。`Agent::run` 返回终态结果；需要处理过程观察时使用 `Agent::stream`。

## 验证嵌入边界

在 OwlAgent 仓库根目录运行：

```bash
cargo test --locked -p owlagent --no-default-features --test hosted_flow
cargo test --locked -p owlagent --no-default-features --features full,prices,testing --test full_host
```

- `hosted_flow` 在不启用任何可选 feature 的情况下构建，验证本地工具、精确计价以及含私有重放数据的检查点提交。
- `full_host` 覆盖本地执行、对象与记忆、Inline 委派、计价、OpenTelemetry、AG-UI 展示续接、本地回环 MCP 和宿主提供的 CodeAct 回调，不依赖供应商凭据或外部服务。

接下来按需选择 [feature](./features)，再为应用配置[宿主授权和检查点发布](./host-runs)。
