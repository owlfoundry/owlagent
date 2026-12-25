---
title: CDP 浏览器工具与实时桌面
description: 绑定限定范围的浏览器、授权人工接管，并将双工实时桌面会话接入展示链路。
---

# 浏览器与实时桌面

浏览器工具操作宿主绑定的 CDP 页面。实时桌面将双工模型与屏幕共享、获准的输入路径组合起来，两者的 feature 和授权相互独立。

## 绑定浏览器工具

1. 启用 `browser`，注册 `BrowserUseCapability`，通过 `with_browsers` 传入 `BrowserCatalog`。将一个或多个不透明的浏览器键绑定到延迟启动的 CDP 源。有多个浏览器时，可指定默认项，或要求每次调用明确选择。
2. 应用绑定的文件和人工接管策略，由浏览器宿主实施网络隔离。加开 `envd-client` 后，可通过 `EnvdSource` 适配已获准的 EIP `a13n.cdp.v1` 隧道；隧道仍受原 Device 的授权约束。
3. 操作之前先观察页面。导航、执行页面脚本或人工接管都可能让旧的元素和截图引用失效。人工操作期间等待交还信号，再重新观察后继续。

## 绑定实时桌面

启用 `realtime`，将运行绑定、`Arc<CodexLiveModel>` 和 `Option<LiveDesktopConfig>` 传给 `Agent::live`。传入 `Some(config)` 即可接入桌面能力。宿主持续轮询返回的 `LiveSession` 直至终态事件，并通过 `session.handle()` 获取用于输入和控制的 `LiveHandle`。底层 `RealtimeSession` 由 Harness 连接和关闭。

由宿主绑定显示源和相应的 Environment 授权。Guide 模式提供覆盖层提示；Control 模式须获准发送输入。保持帧与覆盖层锚点的关联，并在收到远程输入接收凭据后另行确认可见结果。

同时启用 `realtime` 和 `stream-protocol`，可将 `OverlaySnapshot` 投影为 `owlagent.desktop.overlay` AG-UI `CUSTOM` 事件。[流处理链路](./stream-and-display)可将这些事件用作展示证据。
