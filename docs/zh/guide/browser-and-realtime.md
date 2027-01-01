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

### 弹窗审批、脚本返回信封、CDP 白名单与标签页失效恢复

- **JavaScript 弹窗（`browser_dialog`）：** 存在待处理弹窗时会返回有界单行摘要，调用 `browser_dialog`（`action: "inspect"`）可读取完整详情。两者均先经过本地审批，并在披露内容前重新校验精确的弹窗身份。
- **显式脚本与协议返回信封：** `browser_js` 与 `browser_cdp` 统一返回 `{"ok": true, "value": ...}`（JavaScript `undefined` 映射为 JSON `null`）或 `{"ok": false, "dispatch": ..., "error": ...}`。命令发送后若因弹出对话框而中断，错误信封会标记 `dispatch: "dispatched"` 与 `dialog_pending: true`。
- **15 域 `browser_cdp` 白名单：** 原始 CDP 命令仅放行 `Accessibility`、`Animation`、`CSS`、`DOM`、`DOMDebugger`、`DOMSnapshot`、`Debugger`、`Emulation`、`Input`、`Log`、`Network`、`Overlay`、`Page`、`Performance` 与 `Runtime`。目标/会话覆写及文件绕过或禁用类方法（`DOM.setFileInputFiles`、`DOM.getFileInfo`、`Page.setDownloadBehavior`、`Page.disable`、`Runtime.disable`）均会被拒绝。
- **可恢复的标签页失效状态：** 当选中的标签页关闭或分离时，页面选择进入可恢复的 `Invalidated` 状态。调用 `browser_tabs` 重新选择或新建标签页，再执行 `browser_observe` 即可继续操作。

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

用获准的端点和双工模型配置构造 `OpenAiRealtime` 或 `GoogleRealtime`。将同一个 `Arc` 分别传给 `ModelBinding::from_realtime` 和 `agent.live(input, model)`。从已关闭的检查点恢复时，确认权限后，用新一轮的宿主绑定调用 `agent.resume_live(cut, model)`。仅支持实时会话的绑定不能用于 `agent.run(...)`。

在 `LiveRunBuilder` 上设置 `output_mode`、`input_audio`、`input_transcription`、`truncation` 和 `reconnect`，再调用 `.host(bindings)`。只有共享桌面时才加 `.desktop(config)`。一个任务持续轮询 `LiveSession`，另一个任务通过克隆的 `LiveHandle` 发送输入、中断响应或关闭会话。

| 模式                   | 配置                                                                            | 用户获得的体验                                   |
| ---------------------- | ------------------------------------------------------------------------------- | ------------------------------------------------ |
| `DesktopMode::Guide`   | 宿主推送 JPEG 或使用获准的原生共享，也可暂不提供画面                            | 视觉引导及叠加层；能否读取原生桌面取决于共享权限 |
| `DesktopMode::Control` | 注册 `ComputerCapability`，绑定 `native_share(DesktopShare, Arc<DesktopGrant>)` | 通过逐项输入授权和经过验证的显示几何执行原生控制 |

`DesktopShare` 指向精确的挂载实例和显示设备。授权针对该共享上的单项操作。若从宿主自己的采集管线推送 JPEG，调用 `offer_frame` 时传入实际尺寸。返回 `true` 表示帧已进入本地队列；Control 模式应以已交付的原生观测为坐标依据。

```rust
use bytes::Bytes;
use owlagent::{
    Agent, CancellationToken, LiveDesktopConfig, LiveHandle, LiveSession, ModelBinding,
    OutputMode, RealtimeAudioFormat, RealtimeInput, RealtimeModel, RealtimeTruncation,
    ReconnectPolicy, RunAuthority, RunBindings, RunIdentity, RunInput, RunResult, SafeFailure,
    harness::{checkpoint::RestoreRequest, realtime::DesktopError, run::StreamTruncated},
};
use std::sync::Arc;

fn start_session(
    agent: &Agent,
    identity: RunIdentity,
    authority: Arc<RunAuthority>,
    input: RunInput,
    model: Arc<dyn RealtimeModel>,
    config: LiveDesktopConfig,
) -> (LiveSession<String>, LiveHandle) {
    let bindings = RunBindings::new(
        identity, ModelBinding::from_realtime(model.clone()), authority, CancellationToken::new(),
    );
    let session = agent.live(input, model)
        .output_mode(OutputMode::Audio)
        .input_audio(RealtimeAudioFormat::Pcm16Mono { sample_rate_hz: 24_000 })
        .input_transcription(false)
        .truncation(RealtimeTruncation::Auto)
        .reconnect(ReconnectPolicy::default())
        .desktop(config)
        .host(bindings);
    let handle = session.handle();
    (session, handle)
}
fn resume_session(
    agent: &Agent,
    cut: RestoreRequest,
    model: Arc<dyn RealtimeModel>,
    successor: RunBindings<'_>,
) -> LiveSession<String> {
    agent.resume_live(cut, model).output_mode(OutputMode::Text).host(successor)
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

`input_audio` 应与单声道小端 PCM16 音频块一致：OpenAI 使用 24 kHz，Gemini Live 支持 16 或 24 kHz。用户一句话结束时发送 `Commit`，再调用 `create_response`。播放音频和呈现转写时应消费输出事件。用户退出时调用 `handle.close()`，继续轮询到终态。启用 `stream-protocol` 后，可通过 [AG-UI](./stream-and-display) 渲染 `owlagent.desktop.overlay` 更新。

Live Control 使用 `normalized_1000` 坐标。`observation_id: "live"` 选中当前响应使用的已确认原生帧。输入清理结果不明确时，会话暂停接纳新输入。确认原操作并释放仍按住的输入后，通过 `DesktopController` 调用 `reconcile_input()` 与 `resume_control()`。等待当前控制 epoch 中新的原生帧交付，或重新调用 `computer_observe`。如果原执行方已丢失，结束会话并重新建立获准的共享。

Gemini Live（Google AI 或 Vertex AI）发送工具结果后，如果提供方没有确认，会返回 `ResultDelivery::Unconfirmed`。重连不会重发这些结果或未确认的输入。先检查关闭报告，再决定是否需要用户重复输入。

### 实时会话支持哪些能力？

使用未指定角色的指令和获准直接调用的函数工具。各轮声明必须保持一致。Harness 接受 `EnvironmentContext` 数据块，并从获准的挂载生成别名列表。其他类型的 `ContextBlock`（包括 `RuntimeContextCapability` 生成的运行信息和工作状态提醒）与实时会话不兼容。图模式专用能力（包括 `HandoffCapability`）会在进入实时历史处理前直接被前置拒绝，与图驱动动作开关无关。手动发送的图像帧在发送前需满足已绑定的媒体策略，桌面帧继续通过 `offer_frame` 提交。

绑定的 `FileMemory` 在建连前冻结开场投影，待连接建立后再提交游标与依赖。实时会话中未决的工具审批直接返回原生失败工具结果，不会挂起会话。

两条路线都支持 `ModelSettingsPatch::max_output_tokens`，受模型配置上限约束（OpenAI 允许 1–4096）。Gemini Live 还支持 0 到 2 的 `temperature`。OpenAI Realtime GA 和普通单次请求会拒绝 `temperature`。实时路径不支持其余显式请求设置，包括 `tool_choice`、`parallel_tools` 和 `reasoning`。

## 给 CodeAct 提供桌面回调

任务需要在脚本中组合少量观测或操作时，注册 `CodeActCapability::new([CodeActRunner::Inline])`，再通过 `with_codeact_runtime` 绑定解释器。解释器提供一个受限的宿主入口，通过 `CodeActRequest.callbacks` 调用同一套原子工具，并把结构化结果或截图引用交给脚本。Harness 沿用挂载、审查和实时控制检查；运行时负责沙箱限额与退出清理。在实时会话中，CodeAct 运行器作为顺序派发屏障执行；在普通图响应中，CodeAct 运行器必须是该轮唯一的工具调用。

```rust
use owlagent::{SafeFailure, harness::capability::codeact::CodeActRequest};

async fn observe_in_script(request: &CodeActRequest) -> Result<serde_json::Value, SafeFailure> {
    request
        .callbacks
        .call("computer_observe".into(), serde_json::json!({}))
        .await
}
```
