<script setup lang="ts">
import ArchitectureDiagram from "./ArchitectureDiagram.vue";
import CopyButton from "./CopyButton.vue";
import FeaturePicker from "./FeaturePicker.vue";
import HeroShowcase from "./HeroShowcase.vue";
import "./home.css";

const { zh = false } = defineProps<{ zh?: boolean }>();
const guide = zh ? "/zh/guide/" : "/guide/";
const install = "cargo add owlagent@0.3\ncargo add tokio --features rt,macros";
const capabilities = [
  ["capabilities", "Capability 2.0", "Capability 2.0", "Compose built-in policies, typed tools, and per-Run hooks in one Agent.", "在同一个智能体中组合内置策略、类型化工具和运行钩子。", "M7 4H4v16h3m10-16h3v16h-3M8 9l4-2 4 2v6l-4 2-4-2zM8 9l4 2 4-2m-4 2v6"],
  ["models-and-testing", "Models & offline tests", "多供应商与离线测试", "Switch between OpenAI, Anthropic and Google. Inspect the same requests in local tests.", "切换 OpenAI、Anthropic 和 Google，在本地测试中逐条核对模型请求。", "M3 7l9-4 9 4-9 4zM3 12l9 4 9-4M3 17l9 4 9-4"],
  ["human-in-the-loop-and-steering", "Checkpoints & steering", "检查点与即时引导", "Steer a generation in flight or resume from a committed checkpoint after approval.", "生成过程中随时补充指令。等待审批时保存检查点，获批后接着执行。", "M4 10a8 8 0 1 1 1 7M4 4v6h6m2-3v5l3 2"],
  ["environments", "Sandboxes & browser CDP", "多挂载沙箱与浏览器 CDP", "Route files across mounts and bind an authorized browser session for a task.", "按挂载别名读写文件，为当前任务绑定已授权的浏览器会话。", "M3 4h18v16H3zM3 9h18M7 6.5h.1M7 13l2 2-2 2m5 0h4"],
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
        <p class="badge">OWLAGENT <span>v0.3</span> // RUST SDK &amp; HARNESS</p>
        <h1>{{ zh ? '用 Rust 构建' : 'Build agents' }}<br><span>{{ zh ? '可恢复的智能体' : 'that resume.' }}</span></h1>
        <p class="lead">{{ zh ? '从类型化工具和结构化输出，到支持审批、沙箱和检查点恢复的多租户服务。OwlAgent 在你的 Rust 进程里运行，权限和数据由应用掌握。' : 'From typed tools and structured outputs to multi-tenant services with approvals, sandboxes, and checkpoint recovery. OwlAgent runs in your Rust process, with your permissions and storage.' }}</p>
        <div class="actions">
          <a class="action primary" :href="guide + 'getting-started'">{{ zh ? '快速入门' : 'Get started' }} <span aria-hidden="true">→</span></a>
          <a class="action" href="#features">{{ zh ? '选择功能' : 'Choose features' }}</a>
        </div>
        <div class="install"><code>{{ install }}</code><CopyButton :zh="zh" :text="install" :label="zh ? '复制' : 'Copy'" /></div>
      </div>
      <HeroShowcase :zh="zh" />
    </section>
    <section class="band">
      <p class="eyebrow">01 // {{ zh ? '核心能力' : 'CAPABILITIES' }}</p>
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
      <p class="eyebrow">02 // {{ zh ? '应用蓝图' : 'BLUEPRINTS' }}</p>
      <h2>{{ zh ? '用 OwlAgent 构建真实应用' : 'What you can build' }}</h2>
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
      <p class="eyebrow">04 // {{ zh ? '运行架构' : 'ARCHITECTURE' }}</p>
      <h2>{{ zh ? '嵌入宿主的两层核心' : 'Two layers inside your host' }}</h2>
      <ArchitectureDiagram :zh="zh" />
      <nav class="pathways" :aria-label="zh ? '深入阅读' : 'Explore further'">
        <a :href="guide + 'core-concepts'">{{ zh ? '核心概念' : 'Core concepts' }} →</a>
        <a :href="guide + 'architecture'">{{ zh ? '架构详解' : 'Inside the architecture' }} →</a>
        <a :href="guide + 'host-runs'">{{ zh ? '管理运行与恢复' : 'Runs and recovery' }} →</a>
      </nav>
    </section>
  </main>
</template>
