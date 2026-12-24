---
layout: home
title: OwlAgent
description: 了解 OwlAgent Rust 智能体 SDK 的八个 crate、架构边界，以及如何在本地构建工作区。
hero:
  name: OwlAgent
  text: 可嵌入 Rust 应用的智能体框架
  tagline: 从类型化的基础组件入手，了解进程内执行、工具调用和状态恢复的设计。
  image:
    src: /favicon.svg
    alt: OwlFoundry 徽标
  actions:
    - theme: brand
      text: 快速入门
      link: /zh/guide/getting-started
    - theme: alt
      text: 了解架构
      link: /zh/guide/architecture
    - theme: alt
      text: GitHub
      link: https://github.com/owlfoundry/owlagent
features:
  - title: owlagent-core
    details: 统一标识符、消息、用量、计价与错误分类。
  - title: owlagent-model
    details: 模型接口、供应商适配与供应商请求恢复。
  - title: owlagent-storage
    details: 续跑状态、不可变对象与记忆存储接口。
  - title: owlagent-envd-client
    details: EIP v1 环境协议的客户端边界。
  - title: owlagent-harness
    details: 智能体组合、运行生命周期、工具调用与运行中干预。
  - title: owlagent-stream-protocol
    details: 进程内 AG-UI 事件与展示状态投影。
  - title: owlagent
    details: 统一入口，可按 feature 启用流协议与 envd 客户端。
---
