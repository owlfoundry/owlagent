<script setup lang="ts">
import { computed, ref } from "vue";
import ArchitectureDiagram from "./ArchitectureDiagram.vue";
import CopyButton from "./CopyButton.vue";
import FeaturePicker from "./FeaturePicker.vue";
import program from "./quickstart.txt?raw";
import "./home.css";

const { zh = false } = defineProps<{ zh?: boolean }>();
const guide = zh ? "/zh/guide/" : "/guide/";
const repo = "https://github.com/owlfoundry/owlagent";
const expanded = ref(false);
const excerpt = program
  .slice(program.indexOf("    let agent"), program.indexOf("    Ok(())"))
  .trimEnd().replace(/^    /gm, "");
const pieces = computed(() => (expanded.value ? program.trimEnd() : excerpt)
  .split(/("[^"]*"|\b(?:async|fn|let|use|await)\b|\b[A-Z]\w*\b)/g));
const groups = [
  ["models-and-testing", "Models & testing", "模型与测试", "Replay provider responses or test with a local model.", "用本地模型测试，或回放供应商响应。"],
  ["tools-and-connectors", "Tools & connectors", "工具与连接器", "Register Rust tools, connect MCP, or bind CodeAct.", "注册 Rust 工具、连接 MCP 或绑定 CodeAct。"],
  ["environments", "Mounts & browsers", "挂载与浏览器", "Route a file by alias and grant access to a CDP page.", "按别名选择文件挂载，授予浏览器页面访问权限。"],
  ["memory-objects-media", "Memory & media", "记忆与媒体", "Recall records and send images by object reference.", "检索记忆记录，通过对象引用传递图片。"],
  ["subagents", "Delegation & recovery", "委派与恢复", "Scope child runs and reconcile work after a restart.", "限定子任务权限，重启后核对执行结果。"],
  ["stream-and-display", "Usage & display", "用量与展示", "Meter generations and restore an AG-UI view.", "记录每次生成的用量，恢复 AG-UI 视图。"],
];
</script>

<template>
  <main class="oa-home">
    <section class="intro">
      <div>
        <p class="eyebrow">{{ zh ? 'OwlAgent / 进程内 Rust 核心' : 'OwlAgent / In-process Rust' }}</p>
        <h1>{{ zh ? '在 Rust 应用里运行智能体。' : 'Run agents inside your Rust app.' }}</h1>
        <p class="lead">{{ zh ? '用类型化 Agent SDK 定义行为，由进程内的生产级执行框架调用模型和工具。你的应用负责授权、提交检查点。' : 'Define behavior with a typed agent SDK. The production execution harness coordinates model calls and tools in your process. Your app grants access and commits checkpoints.' }}</p>
        <div class="actions">
          <a class="action primary" :href="guide + 'getting-started'">{{ zh ? '快速入门' : 'Get started' }} <span aria-hidden="true">→</span></a>
          <a class="action" href="#features">{{ zh ? '选择功能' : 'Choose features' }}</a>
        </div>
      </div>
      <div class="code-panel sample">
        <div class="bar">
          <strong>main.rs</strong>
          <CopyButton :zh="zh" :text="program" :label="zh ? '复制完整程序' : 'Copy full program'" />
        </div>
        <pre id="example" tabindex="0"><code><span v-for="(part, i) in pieces" :key="i" :class="i % 2 ? (part.startsWith('&quot;') ? 'literal' : 'symbol') : ''">{{ part }}</span></code></pre>
        <button type="button" class="expand" aria-controls="example" :aria-expanded="expanded" @click="expanded = !expanded">
          <span aria-hidden="true">{{ expanded ? '−' : '+' }}</span>
          {{ expanded ? (zh ? '收起程序' : 'Show excerpt') : (zh ? '展开完整程序' : 'Show full program') }}
        </button>
        <a class="setup" :href="guide + 'getting-started'">{{ zh ? '离线配置' : 'Offline setup' }} ↗</a>
        <div class="output"><span>{{ zh ? '预期输出' : 'Output' }}</span> <code>Hello from OwlAgent</code></div>
      </div>
    </section>

    <FeaturePicker :zh="zh" />

    <section class="band">
      <p class="eyebrow">{{ zh ? '运行架构' : 'Architecture' }}</p>
      <h2>{{ zh ? '嵌入宿主的两层核心' : 'Two layers inside your host' }}</h2>
      <ArchitectureDiagram :zh="zh" />
      <ul class="flow">
        <li>
          <h3>{{ zh ? 'SDK 定义行为' : 'The SDK defines behavior' }}</h3>
          <p>{{ zh ? '组合工具集，为多次运行复用同一个类型化定义。' : 'Compose toolsets and reuse one typed definition across runs.' }}</p>
          <a :href="guide + 'architecture'">{{ zh ? '查看分层架构' : 'Explore the architecture' }} →</a>
        </li>
        <li>
          <h3>{{ zh ? '宿主授权并提交' : 'The host controls access' }}</h3>
          <p>{{ zh ? '执行框架在授权范围内运行，将候选检查点交给宿主提交。' : 'The harness works within each grant and returns checkpoints for the host to commit.' }}</p>
          <a :href="guide + 'host-runs'">{{ zh ? '管理运行与恢复' : 'Manage runs and recovery' }} →</a>
        </li>
        <li>
          <h3>{{ zh ? '展示层恢复视图' : 'The display restores a view' }}</h3>
          <p>{{ zh ? '重放受众可见的事件即可恢复界面，无需再次调用模型。' : 'Replay visible events for a viewer without calling the model again.' }}</p>
          <a :href="guide + 'stream-and-display'">{{ zh ? '接入 AG-UI' : 'Connect AG-UI' }} →</a>
        </li>
      </ul>
    </section>

    <section class="band">
      <p class="eyebrow">{{ zh ? '集成指南' : 'Integration guides' }}</p>
      <h2>{{ zh ? '接入应用所需的能力' : 'Connect your runtime' }}</h2>
      <div class="topics">
        <a v-for="[slug, en, cn, detail, summary] in groups" :key="slug" :href="guide + slug">
          <h3>{{ zh ? cn : en }} <span aria-hidden="true">↗</span></h3>
          <p>{{ zh ? summary : detail }}</p>
        </a>
      </div>
    </section>
    <nav class="pathways" :aria-label="zh ? '快速链接' : 'Quick links'">
      <a :href="guide + 'getting-started'">{{ zh ? '快速入门' : 'Getting started' }}</a>
      <a :href="guide + 'architecture'">{{ zh ? '架构' : 'Architecture' }}</a>
      <a :href="repo + '/tree/main/spec'">{{ zh ? '规范' : 'Spec' }} ↗</a>
      <a :href="repo">GitHub ↗</a>
    </nav>
  </main>
</template>
