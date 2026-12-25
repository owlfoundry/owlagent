---
title: OwlAgent 快速入门
description: 通过 OwlAgent 统一接口运行第一个 Rust 智能体，并在本地验证宿主集成，无需供应商账号。
---

# 快速入门

在新的 Rust 项目里运行一个文本智能体。`testing` 提供内存中的测试宿主和模型。Cargo 下载依赖后，运行程序无需联网、配置凭据或启动数据库。

## 运行离线示例

```bash
cargo new hello-owl
cd hello-owl
cargo add --git https://github.com/owlfoundry/owlagent owlagent --no-default-features --features testing
cargo add tokio --features rt,macros
```

将 `src/main.rs` 替换为：

```rust
use owlagent::{
    core::{Content, InputId, InputKey, InputSource},
    harness::{
        Agent, HarnessBuilder, RunInput, composition::ModelCostPolicy,
        testing::TestHost,
    },
    model::testing::TestModel,
};
use std::sync::Arc;

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let agent: Agent<(), String> = HarnessBuilder::new("hello")
        .cost_policy(ModelCostPolicy::Disabled)
        .text_output()
        .build()
        .unwrap();

    let model = TestModel::new()
        .custom_output("Hello from OwlAgent".into());
    let (bindings, _) = TestHost::new(Arc::new(model)).bindings();
    let result = agent
        .run((), prompt(), bindings, Default::default())
        .await
        .unwrap();
    println!("{}", result.output.unwrap());
}

fn prompt() -> RunInput {
    RunInput {
        key: InputKey {
            source: InputSource::new("cli"),
            input_id: InputId::new("greeting"),
        },
        content: vec![Content::Text("Say hello".into())],
    }
}
```

执行 `cargo run`，终端应输出一行 `Hello from OwlAgent`。修改 `custom_output` 就能更换答复。只改提示词，结果不会变：这里验证的是运行流程，模型回复由测试代码指定。

```mermaid 测试宿主绑定本地模型，智能体返回字符串。
flowchart TD
    H[TestHost] --> B[运行绑定]
    B --> A[Agent::run]
    A --> O[String]
```

## 换成应用自己的绑定

保留 `agent` 和 `prompt()`，把测试模型和宿主替换为应用提供的 `RunIdentity`、进程内模型 `Arc<dyn Model>` 和实时授权回调。使用联网模型时，应选择与实际出站行为相符的策略。

```rust
use owlagent::{
    harness::run::{EgressPolicy, ModelBinding, RunBindings},
    model::CancellationToken,
};

let bindings = RunBindings::new(
    identity,
    ModelBinding::new(model, EgressPolicy::LocalOnly),
    authority,
    CancellationToken::new(),
);
```

`TestHost` 会放行测试操作。生产环境应在 `authority` 中拒绝越权操作，并先核对 `result.outcome.disposition()` 再取输出。运行被拒绝时可能没有文本，直接 `unwrap()` 会触发 panic。

[hosted_flow.rs](https://github.com/owlfoundry/owlagent/blob/main/crates/owlagent/tests/hosted_flow.rs) 展示了关闭所有可选功能的完整宿主。下一步：[复用智能体](./architecture)或[选择集成](./features)。
