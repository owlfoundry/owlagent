---
title: CDP 浏览器工具与实时桌面
description: 绑定限定范围的浏览器、授权人工接管，并将双工实时桌面会话接入展示链路。
---

# 浏览器与实时桌面

操作 CDP 页面需要 `browser` 和宿主管理的 `Arc<BrowserScope>`。双工会话需要 `realtime` 和 `Arc<CodexLiveModel>`。浏览器和桌面分别授权；仅提供桌面引导时无需原生桌面挂载。

## 限定浏览器范围

构建智能体时注册 `BrowserUseCapability`。宿主管理网络隔离、可访问的标签页、文件权限和人工接管策略，再将浏览器键绑定到授权范围：

```rust
use owlagent::harness::browser::{BrowserBinding, BrowserCatalog};

let catalog = BrowserCatalog::new(
    vec![BrowserBinding::new("review", scope)],
    Some("review".into()),
)?;
let bindings = bindings.with_browsers(catalog);
```

只有一个浏览器时会自动选中它。多个浏览器需配置默认项或显式传入浏览器键。远程连接同时启用 `envd-client` 和 `browser`，通过 [EnvdSource::new](./features) 适配已获准的 `a13n.cdp.v1` 隧道，权限范围限定在原 Device。

::: warning 人工接管
接管期间停止操作，等用户交还控制权后重新观察页面。接管前的元素和截图引用可能已失效。
:::

## 运行实时会话

`LiveDesktopConfig::new(DesktopMode::Guide)` 只启用引导模式，不会自动共享画面，也不授予控制权。无需桌面功能时，向 `agent.live` 的最后一个参数传入 `None`。需要提供画面时，选择以下一种来源：

- **原生共享：** 将 `native` 设为 `Some((share, grant))`。`DesktopShare` 指定获准的挂载和显示器，`Arc<DesktopGrant>` 检查观察权限。将 `frame` 设为 `None`。
- **宿主推送：** 将 `native` 设为 `None`，通过 `frame` 传入 `Some((jpeg, w, h))`。`jpeg` 是 `bytes::Bytes`，宽高是与 JPEG 实际尺寸一致的 `u32`。

```rust
use owlagent::harness::realtime::{DesktopMode, LiveDesktopConfig, LiveHandle, LiveSession};

let guide = LiveDesktopConfig::new(DesktopMode::Guide);
let config = match native {
    Some((share, grant)) => guide.native_share(share, grant),
    None => guide,
};
let session: LiveSession<String> = agent.live(
    (), input, bindings, Default::default(), live_model, Some(config),
);
let handle: LiveHandle = session.handle();
if let (Some(desktop), Some((jpeg, w, h))) = (handle.desktop(), frame) {
    let queued = desktop.offer_frame(jpeg, w, h)?;
    println!("Frame queued: {queued}");
}
let result = session.collect().await?;
```

```mermaid 句柄负责输入，持续消费会话才能得到运行终态。
flowchart TD
    H[LiveHandle] --> S[LiveSession]
    S --> R[运行结果]
    S --> D[桌面标注]
```

入队成功不代表画面已经送达。持续推送时，把句柄交给输入任务，同时用 `collect()` 驱动会话直到得到终态结果或 `StreamTruncated`。宿主推送的图片仅供引导。Control 模式还需要独立的输入授权，以及与原生目标对应且已确认送达的画面。

启用 `stream-protocol` 后，可将 `OverlaySnapshot` 投影为 [AG-UI](./stream-and-display) 的 `owlagent.desktop.overlay` 自定义事件。
