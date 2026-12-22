---
title: OwlAgent 快速入门
description: 在本地构建和测试 OwlAgent Rust 工作区，了解当前可以使用的功能。
---

# 快速入门

OwlAgent 是一个 Rust 库工作区，目标是在宿主应用中嵌入智能体执行能力。当前骨架包含七个可编译的 crate、共享核心类型和可按需启用的 SDK feature。

## 构建工作区

在[源码仓库](https://github.com/owlfoundry/owlagent)的根目录运行：

```sh
cargo check --workspace --all-features --locked
cargo test --workspace --all-features --locked
```

仓库的工具链配置会选用支持 Rust 2024 edition 的版本。启用全部 feature 可一并检查 SDK 入口以及可选的 envd 和流协议依赖。

## 当前可用功能

核心 crate 提供类型化的线程、运行和模型尝试标识，以及基础消息、用量、计价和错误分类。其他 crate 已划定公开接口的归属；供应商适配、执行框架、存储后端和协议互通仍属于后续实现范围。

阅读[架构](architecture.md)，了解各层由哪个 crate 负责。
