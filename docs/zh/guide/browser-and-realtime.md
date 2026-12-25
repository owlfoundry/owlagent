---
title: CDP 浏览器、计算机操作与实时桌面
description: 绑定限定范围的浏览器、授权人工接管，并将双工实时桌面会话接入展示链路。
---

# 浏览器、计算机操作与实时桌面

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

## 注册原子计算机工具

构建智能体时注册 `ComputerTools`，再通过 `RunBindings::with_environment` 绑定宿主管理的挂载目录。工具列表取决于挂载提供的能力和当前授权。

如果普通 Run 只注册了 `ComputerTools`，且有多个可见挂载但未设置默认挂载，宿主会在模型上下文中提供这些挂载的别名；发现桌面无需注册文件或命令工具。

```rust
use std::sync::Arc;
use owlagent::harness::{HarnessBuilder, environment::ComputerTools};

let builder: HarnessBuilder = HarnessBuilder::new("desktop")
    .capability(Arc::new(ComputerTools::default()));
```

| 用途       | 工具                                                                  |
| ---------- | --------------------------------------------------------------------- |
| 检查桌面   | `computer_describe`、`computer_observe`、`computer_zoom`              |
| 操作指针   | `computer_click`、`computer_move`、`computer_drag`、`computer_scroll` |
| 操作键盘   | `computer_type_text`、`computer_press_keys`                           |
| 读写剪贴板 | `computer_read_clipboard`、`computer_write_clipboard`                 |

每次调用只执行一个操作。指针和缩放调用使用 `computer_observe` 返回的 `observation_id`；键盘和剪贴板通过挂载授权。普通运行默认使用像素坐标。无障碍工具提供读取接口 `computer_accessibility_*`，以及按原生后端区分的 `computer_ax`、`computer_uia` 和 `computer_atspi`。改动后的回读需要显式设置 `readback: true`，并持有当前检查权限。

远程桌面启用 `envd-client`，以 `harness::environment::envd::Envd` 作为挂载源，并由宿主准备获授权的 EIP v1 Device、generation 和 Session。采集使用 EIP 图像或 ESF1 屏幕流；坐标根据原 Session 保留的观察记录解析。发送后断线时，由宿主精确重新附着原 Session，并用 `Envd::reconcile_computer_receipt` 查询原操作的回执。独立核实并释放仍按住的按键或按钮后，用终态回执调用 `Envd::acknowledge_computer_cleanup`，移除对应的查询记录。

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

入队成功不代表画面已经送达。持续推送时，把句柄交给输入任务，同时用 `collect()` 驱动会话直到得到终态结果或 `StreamTruncated`。宿主推送的图片仅供引导。Control 模式使用同一组原子工具。先注册 `ComputerTools`，再用 `DesktopMode::Control` 和 `native_share(share, grant)`；分别批准观察和输入。指针调用使用 `normalized_1000` 坐标空间，并可用 `observation_id: "live"` 引用本轮已确认的原生共享画面。Guide 模式只开放读取和标注。旧版 `computer_batch` 已移除。

输入效果未知、部分执行或清理未确认时，当前会话会冻结新的输入。宿主核实原操作并确认已释放输入后，调用 `desktop.reconcile_input()`，再调用 `desktop.resume_control()`。指针操作如果使用 `observation_id: "live"`，需等待当前控制 epoch 的新共享画面送达。也可以在该 epoch 重新调用 `computer_observe`，使用它返回的观察 ID。失去原执行所有者时，会话终止，原操作不得重放。

启用 `stream-protocol` 后，可将 `OverlaySnapshot` 投影为 [AG-UI](./stream-and-display) 的 `owlagent.desktop.overlay` 自定义事件。

## 在 CodeAct 中使用桌面

启用 `codeact` 后，注册 `CodeActCapability` 并绑定宿主运行时。宿主实现 `CodeActSession::evaluate` 时，从 `CodeActRequest.callbacks` 获得 Rust 接口 `CodeActCallbacks::call`。脚本调用宿主暴露的入口，由入口通过该接口转发允许的 `computer_*` 原子工具调用。挂载授权、审批和 Live 控制规则保持一致。脚本获得有界的结构化结果和截图引用；模型可接收截图，脚本不读取图像字节。暂停或打断会撤销排队中的调用，已经发出的操作由原执行所有者完成结算。
