<script setup lang="ts">
import { ref } from "vue";
import ArchitectureDiagram from "./ArchitectureDiagram.vue";
import CopyButton from "./CopyButton.vue";
import FeaturePicker from "./FeaturePicker.vue";
import HeroShowcase from "./HeroShowcase.vue";
import "./home.css";

const { zh = false } = defineProps<{ zh?: boolean }>();
const guide = zh ? "/zh/guide/" : "/guide/";

const installMode = ref<"app" | "sdk">("app");
const appInstall = "curl -fsSL https://dl.owlfoundry.org/owlagent/install.sh | sh\nowlagent";
const sdkInstall = "cargo add owlagent@0.4\ncargo add tokio --features rt,macros";

const appSpecs = [
  ["BSD-3-Clause", "BSD-3-Clause"],
  ["50/60 MiB stripped budget", "50/60 MiB 剥离体积预算"],
  ["Embedded Brotli WebUI", "内嵌 Brotli WebUI"],
  ["SQLite WAL + CAS", "SQLite WAL + CAS"],
  ["5 OAuth Pools", "5 厂商 OAuth 订阅池"],
  ["Ed25519 Atomic Upgrades", "Ed25519 签名原子升级"],
];

const appGuides = [
  [
    "app-quickstart",
    "Install & workbench",
    "安装与日常工作台",
    "Bootstrap with install.sh or install.ps1, run the zero-config /setup wizard, and pool five OAuth subscription providers.",
    "通过 install.sh 或 install.ps1 安装，经零配置 /setup 启动 TUI 与 WebUI，统一管理 5 厂商 OAuth 订阅池与加权组。",
    "M4 5h16v14H4zM8 10l2.5 2L8 14m4.5 0H16",
  ],
  [
    "app-collaboration",
    "Sessions, Goals & Agents",
    "会话、目标与多智能体协作",
    "Combine Native and ACP agents, automatic tool handoff, editable Goals, cross-Project Coordinators, Side Chat, Schedules, and CRDT drafts.",
    "融合 Native 与 ACP 智能体、自动工具交接、可修订 Goal、跨 Project 协调器、Side Chat、定时任务与 CRDT 共享草稿。",
    "M6 5h4v4H6zM14 5h4v4h-4zM10 15h4v4h-4zM8 9v3l4 3m4-6v3l-4 3",
  ],
  [
    "app-host-and-sharing",
    "Host, Live Computer & Sharing",
    "宿主能力、实时电脑与分享",
    "Work across six Dock panels, Live Computer, separate-origin MCP Apps, Codex segmented dictation, and revocable Guest shares.",
    "覆盖 6 大工作台 Dock、实时电脑、独立源 MCP Apps 沙箱、Codex 分段听写与可实时降权撤销的访客共享。",
    "M3 4h18v12H3zM8 20h8M12 16v4",
  ],
  [
    "app-plugins-and-themes",
    "DeskBot Plugin & Themes",
    "DeskBot 桌宠插件与主题",
    "Extend the owner WebUI with zero-build ES2022 modules, install the official DeskBot companion, and customize CSS variables safely.",
    "使用零构建 ES2022 插件扩展所有者 WebUI，启用官方 DeskBot 桌宠，并通过 CSS 变量安全定制外观。",
    "M12 3l8 4.5v9L12 21l-8-4.5v-9zM12 12l8-4.5M12 12v9M12 12L4 7.5",
  ],
  [
    "app-operations-and-upgrades",
    "Services, Diagnostics & Upgrades",
    "运维、诊断与原子升级",
    "Supervise with systemd, launchd, or Windows Task Scheduler; inspect live WAL metrics; upgrade with Ed25519 verification and rollback.",
    "接入 systemd、launchd 与 Windows 任务计划，监控进程与 WAL 指标，使用 Ed25519 验签与 VACUUM INTO 试运行原子升级。",
    "M4 10a8 8 0 1 1 1 7M4 4v6h6m2-3v5l3 2",
  ],
];

const capabilities = [
  ["capabilities", "Capabilities & hooks", "能力与钩子", "Compose built-in policies, typed tools, and per-Run hooks in one Agent.", "在同一个智能体中组合内置策略、类型化工具和运行钩子。", "M7 4H4v16h3m10-16h3v16h-3M8 9l4-2 4 2v6l-4 2-4-2zM8 9l4 2 4-2m-4 2v6"],
  ["models-and-testing", "Models & offline tests", "多供应商与离线测试", "Switch between OpenAI, Anthropic and Google. Inspect the same requests in local tests.", "切换 OpenAI、Anthropic 和 Google，在本地测试中逐条核对模型请求。", "M3 7l9-4 9 4-9 4zM3 12l9 4 9-4M3 17l9 4 9-4"],
  ["human-in-the-loop-and-steering", "Checkpoints & steering", "检查点与即时引导", "Steer a generation in flight or resume from a committed checkpoint after approval.", "生成过程中随时补充指令。等待审批时保存检查点，获批后接着执行。", "M4 10a8 8 0 1 1 1 7M4 4v6h6m2-3v5l3 2"],
  ["environments", "Sandboxes & browser CDP", "多挂载沙箱与浏览器 CDP", "Route files across mounts with POSIX group cleanup and bind an authorized browser session.", "按挂载别名读写文件与清理进程组，为当前任务绑定已授权的浏览器会话。", "M3 4h18v16H3zM3 9h18M7 6.5h.1M7 13l2 2-2 2m5 0h4"],
  ["usage-and-pricing", "Usage & pricing", "用量与计价", "Track tokens per generation and pin a PriceCache snapshot for cost estimates.", "按次记录生成用量，固定 PriceCache 快照，估算本次运行的费用。", "M4 3v17h17M8 16v-4m5 4V9m5 7V5"],
  ["stream-and-display", "Resumable AG-UI 1.0", "可恢复的 AG-UI 1.0 事件流", "Restore from shared snapshot pages and replay events after the last cursor.", "复用已封存的快照页，按游标补齐断线期间错过的事件。", "M2 12h4l3-8 5 16 3-8h5M19 9l3 3-3 3"],
];

const apps = [
  ["app-cli-agent", zh ? "命令行应用" : "CLI APPLICATION", "Local coding assistant", "本地 CLI 编码助手", "Inspect a workspace, stream tool progress to the terminal and print the cost at exit.", "读取工作区，向终端输出工具进度，退出时汇总费用。", "EmbeddedHost", "prices-refresh"],
  ["app-hosted-service", zh ? "生产级服务" : "PRODUCTION SERVICE", "Multi-tenant service", "多租户生产服务", "Share an agent across tenants, commit checkpoints in a transaction and resume over HTTP.", "多租户共用智能体定义，在事务中提交检查点，通过 HTTP 恢复审批。", "RunBindings", "prices-refresh, stream-protocol"],
  ["browser-and-realtime", zh ? "多模态与桌面" : "MULTIMODAL", "Desktop & browser copilot", "桌面与浏览器副驾驶", "Bind a CDP page and share a desktop with OpenAI Realtime or Gemini Live.", "绑定 CDP 页面，为 OpenAI Realtime 或 Gemini Live 共享桌面。", "RunBindings", "browser, realtime"],
  ["stream-and-display", zh ? "事件流界面" : "DISPLAY STREAM", "Reconnectable web UI", "支持断线重连的 Web 界面", "Resume a live event stream in a new tab.", "在新标签页中接续实时事件流。", "RunBindings", "stream-protocol"],
];
</script>

<template>
  <main class="oa-home">
    <section class="intro">
      <div>
        <p class="badge">OWLAGENT // {{ zh ? '单二进制应用与 RUST SDK' : 'RUST SDK & SINGLE-BINARY APP' }}</p>
        <h1>{{ zh ? '本地工作台，' : 'Run locally.' }}<br><span>{{ zh ? '可嵌入框架。' : 'Embed in Rust.' }}</span></h1>
        <p class="lead">{{ zh ? '开箱即用的单个 BSD-3-Clause 二进制应用，集成守护进程、TUI、内嵌 WebUI、OAuth 订阅池与多智能体协作；底层是零宿主数据库假设的 Rust SDK 与执行框架。' : 'A single BSD-3-Clause binary shipping a local daemon, TUI, embedded WebUI, OAuth pools, and multi-agent collaboration—powered by an embeddable Rust SDK and execution harness with zero database assumptions.' }}</p>
        <div class="actions">
          <a class="action primary" :href="guide + 'app-quickstart'">{{ zh ? '使用 OwlAgent 应用' : 'Install OwlAgent App' }} <span aria-hidden="true">→</span></a>
          <a class="action" :href="guide + 'getting-started'">{{ zh ? '嵌入 Rust SDK' : 'Embed Rust SDK' }}</a>
        </div>
        <div class="install-switch" role="tablist" :aria-label="zh ? '安装方式' : 'Install target'">
          <button type="button" role="tab" :aria-selected="installMode === 'app'" @click="installMode = 'app'">{{ zh ? '应用 CLI' : 'App binary' }}</button>
          <button type="button" role="tab" :aria-selected="installMode === 'sdk'" @click="installMode = 'sdk'">{{ zh ? 'Rust SDK' : 'Rust SDK' }}</button>
        </div>
        <div class="install">
          <code>{{ installMode === 'app' ? appInstall : sdkInstall }}</code>
          <CopyButton :zh="zh" :text="installMode === 'app' ? appInstall : sdkInstall" :label="zh ? '复制' : 'Copy'" />
        </div>
      </div>
      <HeroShowcase :zh="zh" />
    </section>

    <section class="band">
      <p class="eyebrow">01 // {{ zh ? 'OWLAGENT 应用' : 'OWLAGENT APPLICATION' }}</p>
      <h2>{{ zh ? '单个可执行文件，完整本地工作台' : 'One binary, complete local workbench' }}</h2>
      <ul class="spec-strip" :aria-label="zh ? '应用规格摘要' : 'Application specifications'">
        <li v-for="([en, cn]) in appSpecs" :key="en">{{ zh ? cn : en }}</li>
      </ul>
      <div class="topics app-guides">
        <a v-for="([slug, en, cn, detail, summary, icon], i) in appGuides" :key="slug" :href="guide + slug">
          <div class="index" aria-hidden="true">
            APP-0{{ i + 1 }}
            <svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.6" stroke-linecap="round" stroke-linejoin="round"><path :d="icon" /></svg>
            <span>→</span>
          </div>
          <h3>{{ zh ? cn : en }}</h3><p>{{ zh ? summary : detail }}</p>
        </a>
      </div>
    </section>

    <section class="band">
      <p class="eyebrow">02 // {{ zh ? 'SDK 核心能力' : 'SDK CAPABILITIES' }}</p>
      <h2>{{ zh ? '从工具调用到运行恢复' : 'From tool call to recovery' }}</h2>
      <div class="topics">
        <a v-for="([slug, en, cn, detail, summary, icon], i) in capabilities" :key="slug" :href="guide + slug">
          <div class="index" aria-hidden="true">
            0{{ i + 1 }}
            <svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.6" stroke-linecap="round" stroke-linejoin="round"><path :d="icon" /></svg>
            <span>→</span>
          </div>
          <h3>{{ zh ? cn : en }}</h3><p>{{ zh ? summary : detail }}</p>
        </a>
      </div>
    </section>

    <section class="band">
      <p class="eyebrow">03 // {{ zh ? '应用蓝图' : 'BLUEPRINTS' }}</p>
      <h2>{{ zh ? '用 SDK 构建自定义宿主' : 'Build custom hosts with the SDK' }}</h2>
      <div class="topics apps">
        <a v-for="([slug, label, en, cn, detail, summary, host, features], i) in apps" :key="slug" :href="guide + slug">
          <div class="index">BP-0{{ i + 1 }} // {{ label }}<span aria-hidden="true">→</span></div>
          <h3>{{ zh ? cn : en }}</h3><p>{{ zh ? summary : detail }}</p>
          <div class="specs"><code>HOST: {{ host }}</code><code>FEAT: {{ features }}</code></div>
        </a>
      </div>
    </section>

    <FeaturePicker :zh="zh" />

    <section class="band">
      <p class="eyebrow">05 // {{ zh ? '运行架构' : 'ARCHITECTURE' }}</p>
      <h2>{{ zh ? '嵌入宿主的两层核心' : 'Two layers inside your host' }}</h2>
      <ArchitectureDiagram :zh="zh" />
      <nav class="pathways" :aria-label="zh ? '深入阅读' : 'Explore further'">
        <a :href="guide + 'app-quickstart'">{{ zh ? 'OwlAgent 应用指南' : 'OwlAgent Application' }} →</a>
        <a :href="guide + 'core-concepts'">{{ zh ? '核心概念' : 'Core concepts' }} →</a>
        <a :href="guide + 'architecture'">{{ zh ? '架构详解' : 'Inside the architecture' }} →</a>
        <a :href="guide + 'host-runs'">{{ zh ? '管理运行与恢复' : 'Runs and recovery' }} →</a>
      </nav>
    </section>
  </main>
</template>
