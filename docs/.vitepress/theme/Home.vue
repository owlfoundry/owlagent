<script setup lang="ts">
import { computed, ref } from "vue";
import CopyButton from "./CopyButton.vue";
import FeaturePicker from "./FeaturePicker.vue";
import program from "./quickstart.txt?raw";
import "./home.css";

const { zh = false } = defineProps<{ zh?: boolean }>();
const guide = zh ? "/zh/guide/" : "/guide/";
const repo = "https://github.com/owlfoundry/owlagent";
const expanded = ref(false);
const excerpt = program.split("async fn main() {\n")[1].split("\n}")[0].replace(/^    /gm, "");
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
        <p class="eyebrow">{{ zh ? 'OwlAgent / Rust 智能体 SDK' : 'OwlAgent / Rust SDK' }}</p>
        <h1>{{ zh ? '在 Rust 应用里运行智能体。' : 'Run agents inside your Rust app.' }}</h1>
        <p class="lead">{{ zh ? '你的应用决定谁能做什么、哪些状态需要持久化。OwlAgent 在进程内调用模型、执行工具，并从检查点续跑。' : 'Your app controls permissions and persists state. OwlAgent calls models, runs tools, and resumes from checkpoints in the same process.' }}</p>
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
        <a class="setup" :href="guide + 'getting-started'">testing + Tokio ↗</a>
        <div class="output"><span>{{ zh ? '预期输出' : 'Output' }}</span> <code>Hello from OwlAgent</code></div>
      </div>
    </section>

    <FeaturePicker :zh="zh" />

    <section class="band">
      <p class="eyebrow">{{ zh ? '运行架构' : 'Architecture' }}</p>
      <h2>{{ zh ? '一次运行，三层分工' : 'Who owns each step?' }}</h2>
      <ol class="flow">
        <li>
          <h3>{{ zh ? '宿主授权' : 'Host authority' }}</h3>
          <p>{{ zh ? '核对身份、权限和预算。' : 'Check identity, permissions, and budget.' }}</p>
          <strong>{{ zh ? '限定范围的绑定' : 'Scoped bindings' }} <span aria-hidden="true">→</span></strong>
        </li>
        <li>
          <h3>{{ zh ? '执行框架' : 'Harness execution' }}</h3>
          <p>{{ zh ? '调度模型、工具和子任务。' : 'Drive models, tools, and child runs.' }}</p>
          <strong>{{ zh ? '运行观测事件' : 'Observations' }} <span aria-hidden="true">→</span></strong>
        </li>
        <li>
          <h3>{{ zh ? 'AG-UI 展示（可选）' : 'AG-UI display (optional)' }}</h3>
          <p>{{ zh ? '按受众筛选事件，重建视图。' : 'Filter events for an audience and rebuild the view.' }}</p>
          <a :href="guide + 'stream-and-display'">{{ zh ? '恢复展示' : 'Resume a view' }} ↗</a>
        </li>
      </ol>
      <a class="commit-path" :href="guide + 'host-runs'">{{ zh ? '候选检查点 → 宿主提交' : 'Checkpoint candidate → Host commit' }}</a>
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
