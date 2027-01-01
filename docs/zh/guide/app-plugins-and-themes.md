---
title: 前端 ESM 插件（DeskBot）与主题定制
description: 安装官方 DeskBot 桌宠插件，编写零构建 ES2022 WebUI 插件，使用安全模式恢复，以及通过 CSS 变量定制主题。
---

# 前端 ESM 插件（DeskBot）与主题定制

OwlAgent 保持核心二进制轻量克制，采用所有者专属的 ES2022 前端插件宿主与 CSS 主题机制，并提供官方 **DeskBot** 桌宠参考插件（`app/examples/plugins/desktop-pet`）。插件无需任何构建工具链，浏览器直接加载运行。

## 安全边界与安全模式恢复

插件与自定义主题分别存放在 `owlagent.yaml` 同级的 `plugins/<id>/` 与 `themes/` 目录中。可通过 `webui.plugins.enabled`（可选白名单）与 `webui.plugins.disabled`（黑名单）控制启停，通过 `webui.theme` 指定默认主题。

- **隔离边界：** 每个插件插槽挂载在独立的开放 Shadow DOM 根节点（`data-plugin`、`data-slot`）内，外层由 React 错误边界保护并设置 10 秒模块导入超时。Shadow DOM 负责隔离样式，JavaScript 代码以受信任的所有者界面代码身份执行，请仅安装可信的本地插件。
- **访客隔离：** 访客分享页与登录页均不加载插件或所有者扩展。
- **安全模式参数：** 在地址栏追加 `?plugins=off` 可跳过全部 ESM 插件进入恢复模式；追加 `?theme=core` 可忽略自定义主题样式表，立即切回内置核心主题。

## 安装与使用 DeskBot 桌宠

官方示例插件位于 [`app/examples/plugins/desktop-pet`](https://github.com/owlfoundry/owlagent/tree/main/app/examples/plugins/desktop-pet)，仅包含 4 个原生文件，零构建即可使用：

- `plugin.toml` — 插件清单，声明 `name`、`version`、`entry` 与 `slots`
- `index.js` — 零构建 ES2022 模块，导出 `mount(container, sdk)`
- `style.css` — Shadow 作用域样式表，通过 `sdk.assetUrl('style.css')` 加载
- `README.md` — 使用说明

将目录复制到配置目录下并刷新所有者 WebUI：

```bash
mkdir -p ~/.owlagent/plugins
cp -r app/examples/plugins/desktop-pet ~/.owlagent/plugins/desktop-pet
```

加载后，DeskBot 会同时挂载到 `overlay-companion` 与 `status-bar` 两个插槽：

- **拖拽定位：** 拖动面罩即可调整位置，坐标自动持久化到插件命名空间存储中。
- **状态与通知：** 单击面罩查看当前守护进程状态（空闲 `idle`、工作中 `busy`、等待处理 `waiting`、离线 `stale`）；有前台通知时点击可直接跳转到对应 `/threads/<id>` 或 `/inbox`。
- **右键菜单：** 右键面罩可快速执行**重置位置**或打开**插件设置**。
- **侧栏开关：** 通过侧栏底部的状态栏按钮执行**显示/隐藏桌宠**与**重置**。窄屏设备（`<= 600px`）默认隐藏以留出阅读空间，视线跟随效果自动尊重系统的 `prefers-reduced-motion` 设置。

## 开发自定义 ESM 插件

在 `~/.owlagent/plugins/<id>/` 下创建 `plugin.toml` 清单与 ES2022 入口脚本：

```toml
name = "Quick Notes"
version = "1.0.0"
entry = "index.js"
slots = ["composer-action", "dock-panel"]
```

### 支持的挂载插槽

| 插槽名称            | 页面位置                              | `sdk.slotContext` 字段                   |
| ------------------- | ------------------------------------- | ---------------------------------------- |
| `composer-action`   | 会话输入框操作栏                      | `{ slot, threadId, insertText(value) }`  |
| `dock-panel`        | 右侧 Dock 面板 `6` 之后的独立扩展标签 | `{ slot, threadId, pluginId }`           |
| `message-renderer`  | 对话条目内联渲染区                    | `{ slot, threadId, message }`            |
| `status-bar`        | 左侧栏底部状态区                      | `{ slot }`                               |
| `overlay-companion` | 工作台全局悬浮层                      | `{ slot }`                               |

### `mount(container, sdk)` 生命周期契约

入口模块导出同步或异步的 `mount(container, sdk)` 函数，并可返回一个在卸载或重载时调用的清理回调：

```js
export function mount(container, sdk) {
  const button = document.createElement("button");
  button.textContent = sdk.t("Insert checklist", "插入检查清单");
  button.addEventListener(
    "click",
    () => {
      if (sdk.slotContext.slot === "composer-action") {
        sdk.slotContext.insertText("- [ ] Review diff\n- [ ] Run checks\n");
      }
    },
    { signal: sdk.signal },
  );
  container.append(button);
  return () => button.remove();
}
```

### Plugin SDK v1 接口参考

| 成员                                                                 | 说明                                                                          |
| -------------------------------------------------------------------- | ----------------------------------------------------------------------------- |
| `sdkVersion`、`signal`、`slot`、`slotContext`                        | 协议版本（`1`）、生命周期 `AbortSignal`、当前插槽名与只读上下文对象           |
| `getEnvironment()`、`subscribeEnvironment(fn)`                       | 读取并订阅 `{ theme, locale, reducedMotion }` 环境状态                        |
| `getActivity()`、`subscribeActivity(fn)`                             | 读取并订阅 `{ state, threadId?, notice? }`（`idle`/`busy`/`waiting`/`stale`） |
| `getSettings()`、`subscribeSettings(fn)`、`updateSettings(v)`        | 读取及按版本乐观锁更新存储在 SQLite 中的 Schema 校验插件配置                  |
| `storage.get(key)`、`storage.set(key, value)`、`storage.remove(key)` | 按 `owl.plugin.<id>.` 前缀隔离的 `localStorage`                               |
| `assetUrl(file)`                                                     | 生成 `/api/v1/plugins/<id>/assets?path=<encoded>` 用于加载样式或静态资源      |
| `t(en, zh?)`                                                         | 界面语言为 `zh-CN` 时返回中文文案，否则返回英文                               |
| `actions.navigate(path)`                                             | 客户端跳转到受允许的所有者路由（禁止外部源与 `/share` 路径）                  |
| `actions.openPluginSettings()`、`actions.toast(msg)`                 | 打开 `/settings/plugins?plugin=<id>` 或弹出临时提示条                         |

若插件声明了配置 Schema，所有者可在**设置 → 插件与主题**（`/settings/plugins`）中直接编辑 JSON 配置，守护进程按 Schema 摘要与 SQLite 版本号校验提交。

## 主题定制

在**设置 → 偏好设置**（`/settings`）中可切换内置浅色（`core:light`）、深色（`core:dark`）或跟随系统。如需自定义外观，直接将样式表放在 `~/.owlagent/themes/<id>.css`（守护进程直接扫描 `themes/*.css`，无需额外清单文件），再在 `webui.theme` 或偏好设置中选中：

- 自定义主题通过覆写 CSS 自定义属性调整色彩、层次与字体排印。
- 主题样式表禁止加载外部网络资源。
- 任何时候访问 `/?theme=core` 均可跳过自定义主题样式表，立即恢复内置外观。

继续阅读[运维、运行诊断与签名原子升级](./app-operations-and-upgrades)，了解系统服务托管、运行指标监控与可回滚升级事务。
