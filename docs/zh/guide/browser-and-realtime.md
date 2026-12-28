---
title: 嵌入有范围的浏览器工具、桌面控制与实时语音
description: 为 OwlAgent 连接浏览器标签页和挂载桌面，从 Rust 宿主驱动双工会话。
---

# 浏览器、Computer Use 和实时桌面

页面内操作使用浏览器工具，原生桌面操作使用 Computer Use。用户希望一边分享屏幕、一边和智能体语音交流时，再接入实时会话。CDP 需要 `browser`，Envd 执行源需要 `envd-client`，语音和实时桌面需要 `realtime`，脚本回调才需要 `codeact`。宿主选择目标和授权，Harness 在每次工具调用时应用这些限制。

## 绑定获准的浏览器标签页

`BrowserRuntime` 管理由宿主提供的 CDP 连接来源。`BrowserScope` 指定智能体能使用哪些标签页，以及如何管理它们的生命周期。通过 `BrowserBinding` 把范围绑定到目录键。只有一个键时自动设为默认值；有多个绑定时可以指定默认值，或在调用中传 `browser` 参数。

下面把一组获准标签页绑定到 `review` 浏览器，并允许工具在人工接管期间限时等待。给要使用该绑定的智能体注册浏览器能力。

```rust
use owlagent::harness::{
    browser::{
        BrowserBinding, BrowserCatalog, BrowserError, BrowserRuntime, BrowserScope, BrowserSource,
        HumanControlPolicy, TabAccess,
    },
    capability::browser::BrowserCapability,
};
use owlagent::{Agent, RunBindings};
use std::{sync::Arc, time::Duration};

fn browser_agent() -> Result<Agent, owlagent::BuildError> {
    Agent::builder("browser-review")
        .capability(BrowserCapability::default())
        .build()
}

fn bind_browser<'a>(
    bindings: RunBindings<'a>,
    source: Arc<dyn BrowserSource>,
    tabs: Vec<String>,
) -> Result<(RunBindings<'a>, Arc<BrowserRuntime>, Arc<BrowserScope>), BrowserError> {
    let runtime = BrowserRuntime::new(source);
    let scope = BrowserScope::new(runtime.clone(), TabAccess::Owned, tabs);
    let mut review = BrowserBinding::new("review", scope.clone());
    review.human_control = HumanControlPolicy {
        max_wait: Some(Duration::from_secs(30)),
        ..Default::default()
    };
    let catalog = BrowserCatalog::new(vec![review], Some("review".into()))?;
    Ok((bindings.with_browsers(catalog), runtime, scope))
}
```

先调用 `browser_tabs` 和 `browser_observe`，再使用所选标签页最新观测中的元素引用执行操作。按服务要求隔离会话，并把浏览器范围与桌面授权分开管理。保存返回的 `Arc<BrowserScope>`，会话结束时调用 `scope.close().await` 关闭该范围拥有的标签页。清理失败时保留句柄并重试。

远程浏览器同时启用 `browser` 和 `envd-client`。用 `EnvdBrowserSource::new` 适配已获准设备的浏览器槽，首次使用时才打开 CDP 隧道。需要人协助时，等待 `runtime.takeover().await` 清空在途操作，然后开放查看器输入。先撤销查看器输入，再调用 `handback()`，随后重新观察页面。绑定允许限时等待时，工具可设置 `wait_for_handback: true`。

```rust
use owlagent::{
    envd_client::tunnel::BrowserSlot,
    harness::browser::{BrowserError, BrowserRuntime, BrowserSource, EnvdBrowserSource},
};
use std::{future::Future, sync::Arc};

fn envd_browser(slot: BrowserSlot) -> Arc<dyn BrowserSource> {
    Arc::new(EnvdBrowserSource::new(slot, None))
}

async fn handoff(
    runtime: &BrowserRuntime,
    viewer_session: impl Future<Output = ()>,
) -> Result<(), BrowserError> {
    runtime.takeover().await?;
    // 由宿主回调开放输入权限，等待用户完成操作，再撤销权限。
    viewer_session.await;
    runtime.handback()
}
```

## 使用原子桌面工具

注册 `ComputerCapability`，用 `with_mounts` 绑定[挂载目录](./environments)。供应商协商出的能力、挂载上限和当前授权共同决定可用工具。一次运行可以只提供桌面工具。多个挂载可见但没有默认项时，先选别名再发起观测。

| 操作       | 工具和使用方式                                                                                                              |
| ---------- | --------------------------------------------------------------------------------------------------------------------------- |
| 检查或截图 | `computer_describe` 查看桌面，`computer_observe` 获取截图，`computer_zoom` 放大观测区域。                                   |
| 指针操作   | `computer_click`、`computer_move`、`computer_drag`、`computer_scroll` 使用当前 `observation_id`。普通桌面默认使用像素坐标。 |
| 键盘       | `computer_type_text` 和 `computer_press_keys` 使用选中挂载的输入授权。                                                      |
| 剪贴板     | `computer_read_clipboard` 和 `computer_write_clipboard` 分别授权。                                                          |
| 无障碍     | `computer_accessibility_*` 读取原生无障碍树；支持的平台可通过 `computer_ax`、`computer_uia`、`computer_atspi` 执行动作。    |

点击前先调用 `computer_observe`，从图片识别目标，再用返回的 `observation_id` 和像素坐标调用 `computer_click`。窗口或显示几何发生变化时，先重新截图。需要确认无障碍操作带来的界面变化时，设置 `readback: true`，并授予相应的检查操作。

### 恢复远程桌面操作

`EnvdEnvironmentSource` 打开获准的 EIP v1 设备与会话。派发后载体断开时，用原恢复证据和 `Acquire::Exact` 重连原会话，然后向原执行源查询该操作。根据得到的回执决定后续动作；独立完成并确认原生输入清理后，再确认终态回执并退役查询记录。

```rust
use owlagent::harness::environment::{Result, envd::EnvdEnvironmentSource};
use owlagent::{
    core::OperationId,
    envd_client::{protocol::Receipt, session::ReadySession},
};

async fn lookup(
    source: &EnvdEnvironmentSource,
    session: &ReadySession,
    operation: &OperationId,
) -> Result<Receipt> {
    source.reconcile_computer_receipt(session, operation).await
}
fn retire_after_verified_cleanup(
    source: &EnvdEnvironmentSource,
    session: &ReadySession,
    terminal: &Receipt,
) -> Result<()> {
    source.acknowledge_computer_cleanup(session, terminal)
}
```

## 驱动实时语音与桌面会话

将 `OpenAiRealtime` 绑定到获准的 WebSocket 端点和双工模型配置。调用 `agent.live(input, live_model)` 开始构造运行；需要桌面时添加 `.desktop(config)`，最后使用 `.host(bindings)`。纯语音可直接进入 `.host(bindings)`。一个任务持续轮询 `LiveSession`，另一个任务持有克隆的 `LiveHandle`，负责麦克风输入、推帧、中断和关闭。

| 模式                   | 配置                                                                            | 用户获得的体验                                   |
| ---------------------- | ------------------------------------------------------------------------------- | ------------------------------------------------ |
| `DesktopMode::Guide`   | 宿主推送 JPEG 或使用获准的原生共享，也可暂不提供画面                            | 视觉引导及叠加层；能否读取原生桌面取决于共享权限 |
| `DesktopMode::Control` | 注册 `ComputerCapability`，绑定 `native_share(DesktopShare, Arc<DesktopGrant>)` | 通过逐项输入授权和经过验证的显示几何执行原生控制 |

`DesktopShare` 指向精确的挂载实例和显示设备。授权针对该共享上的单项操作。若从宿主自己的采集管线推送 JPEG，调用 `offer_frame` 时传入实际尺寸。返回 `true` 表示帧已进入本地队列；Control 模式应以已交付的原生观测为坐标依据。

```rust
use bytes::Bytes;
use owlagent::harness::{
    realtime::{DesktopError, LiveDesktopConfig, LiveHandle, LiveSession},
    run::StreamTruncated,
};
use owlagent::{Agent, RealtimeInput, RealtimeModel, RunBindings, RunInput, RunResult, SafeFailure};
use std::sync::Arc;

fn start_session(
    agent: &Agent,
    bindings: RunBindings<'_>,
    input: RunInput,
    model: Arc<dyn RealtimeModel>,
    config: LiveDesktopConfig,
) -> (LiveSession<String>, LiveHandle) {
    let session = agent.live(input, model).desktop(config).host(bindings);
    let handle = session.handle();
    (session, handle)
}
async fn drive(session: LiveSession<String>) -> Result<RunResult<String>, StreamTruncated> {
    session.collect().await
}
async fn utterance(handle: &LiveHandle, pcm16: Bytes) -> Result<(), SafeFailure> {
    handle.send(RealtimeInput::Audio(pcm16)).await?;
    handle.send(RealtimeInput::Commit).await?;
    handle.create_response().await?;
    Ok(())
}
fn offer_preview(
    handle: &LiveHandle,
    jpeg: Bytes,
    width: u32,
    height: u32,
) -> Result<bool, DesktopError> {
    handle.desktop().map_or(Ok(false), |desktop| {
        desktop.offer_frame(jpeg, width, height)
    })
}
```

音频块采用 24 kHz 单声道、小端 PCM16。用户一句话结束时发送 `Commit`，再调用 `create_response`。播放音频和呈现转写时应消费输出事件。用户退出时调用 `handle.close()`，继续轮询到终态。启用 `stream-protocol` 后，可通过 [AG-UI](./stream-and-display) 渲染 `owlagent.desktop.overlay` 更新。

Live Control 使用 `normalized_1000` 坐标。`observation_id: "live"` 选中当前响应使用的已确认原生帧。输入清理结果不明确时，会话暂停接纳新输入。确认原操作并释放仍按住的输入后，通过 `DesktopController` 调用 `reconcile_input()` 与 `resume_control()`。等待当前控制 epoch 中新的原生帧交付，或重新调用 `computer_observe`。如果原执行方已丢失，结束会话并重新建立获准的共享。

OpenAI 使用 `OpenAiRealtime`；Gemini Live（Google AI 或 Vertex AI）使用携带限域凭据的 `GoogleRealtime`。二者均实现 `RealtimeModel`，可以共用同一个会话驱动逻辑。提交输入后，逐次明确接纳新的响应。`ResultDelivery::Unconfirmed` 表示 Gemini Live 已发出结果但没有提供方确认；重连时不会重复发送这条结果。直接配置 `RealtimeSession` 时，用 `ReconnectPolicy` 和 `RealtimeTruncation` 限定恢复及截断策略。

## 给 CodeAct 提供桌面回调

任务需要在脚本中组合少量观测或操作时，注册 `CodeActCapability::new([CodeActRunner::Inline])`，再通过 `with_codeact_runtime` 绑定解释器。解释器提供一个受限的宿主入口，通过 `CodeActRequest.callbacks` 调用同一套原子工具，并把结构化结果或截图引用交给脚本。Harness 沿用挂载、审查和实时控制检查；运行时负责沙箱限额与退出清理。

```rust
use owlagent::{SafeFailure, harness::capability::codeact::CodeActRequest};

async fn observe_in_script(request: &CodeActRequest) -> Result<serde_json::Value, SafeFailure> {
    request
        .callbacks
        .call("computer_observe".into(), serde_json::json!({}))
        .await
}
```
