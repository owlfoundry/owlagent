<script setup lang="ts">
import { computed, ref } from "vue";

const { zh } = defineProps<{ zh: boolean }>();
const guideBase = computed(() => (zh ? "/zh/guide/" : "/guide/"));

interface HostKind {
  label: string;
  icon: string;
}

interface ArchTab {
  id: string;
  label: string;
  icon: string;
  summary: string;
  pills: string[];
  guideSlug: string;
  guideLabel: string;
}

const hostKinds = computed<HostKind[]>(() => [
  {
    label: zh ? "后端服务" : "Services",
    icon: "M3 5h18v4H3zM3 15h18v4H3zM6 7h.01M6 17h.01",
  },
  {
    label: "CLI / TUI",
    icon: "M4 5h16v14H4zM8 10l2.5 2L8 14m4.5 0H16",
  },
  {
    label: zh ? "桌面助手" : "Desktop",
    icon: "M3 4h18v12H3zM8 20h8M12 16v4",
  },
  {
    label: "OwlSpace Flow",
    icon: "M6 6h4v4H6zM14 6h4v4h-4zM10 14h4v4h-4zM10 8h4M8 10v3l2 2m6-5v3l-2 2",
  },
]);

const sdkTabs = computed<ArchTab[]>(() => [
  {
    id: "typed-agents",
    label: zh ? "类型化定义" : "Typed Agents",
    icon: "M12 3l8 4.5v9L12 21l-8-4.5v-9zM12 12l8-4.5M12 12v9M12 12L4 7.5",
    summary: zh
      ? "在可复用的智能体定义中冻结指令、依赖类型 D 与经校验的结构化输出 O。"
      : "Freeze instructions, dependency type D, and validated structured output O in one reusable definition.",
    pills: ["Agent<D, O>", "output_json::<T>", "AgentDefinition"],
    guideSlug: "agents-and-outputs",
    guideLabel: zh ? "智能体与输出" : "Agents & outputs",
  },
  {
    id: "capabilities-hooks",
    label: zh ? "能力与钩子" : "Capabilities & Hooks",
    icon: "M7 4H4v16h3m10-16h3v16h-3M8 9l4-2 4 2v6l-4 2-4-2z",
    summary: zh
      ? "按需挂载内置策略、包装运行生命周期阶段，并在每一步收窄可见工具清单。"
      : "Attach opt-in policies, wrap individual run phases, and narrow the visible tool inventory per step.",
    pills: ["Capability", "BoundCapability", "ToolsetLayer"],
    guideSlug: "capabilities",
    guideLabel: zh ? "能力与钩子" : "Capabilities",
  },
  {
    id: "model-transports",
    label: zh ? "模型传输" : "Model Transports",
    icon: "M3 7l9-4 9 4-9 4zM3 12l9 4 9-4M3 17l9 4 9-4",
    summary: zh
      ? "将统一对话历史投影到 OpenAI、Anthropic 与 Google 的流式生成或双工实时会话。"
      : "Project canonical conversation history across OpenAI, Anthropic, and Google unary or duplex sessions.",
    pills: ["OpenAiResponses", "AnthropicMessages", "GoogleGenerateContent"],
    guideSlug: "models-and-testing",
    guideLabel: zh ? "模型与测试" : "Models & testing",
  },
  {
    id: "testing-pricing",
    label: zh ? "测试与计价" : "Testing & Pricing",
    icon: "M4 3v17h17M8 16v-4m5 4V9m5 7V5",
    summary: zh
      ? "在离线测试中重放确定性请求，并基于固定的价格目录或宿主费率核算每次生成。"
      : "Run deterministic offline assertions and value per-generation usage against pinned price catalogs.",
    pills: ["TestModel", "TestHost", "PriceCache"],
    guideSlug: "usage-and-pricing",
    guideLabel: zh ? "用量与计价" : "Usage & pricing",
  },
]);

const harnessTabs = computed<ArchTab[]>(() => [
  {
    id: "checkpoints-steering",
    label: zh ? "检查点与引导" : "Checkpoints & Steering",
    icon: "M4 10a8 8 0 1 1 1 7M4 4v6h6m2-3v5l3 2",
    summary: zh
      ? "在模型生成途中即时注入引导，暂停等待人工审批，并从宿主提交的检查点精确恢复。"
      : "Steer active generations in flight, pause batches for human approval, and resume from host-committed cuts.",
    pills: ["CheckpointCandidate", "SteeringHandle", "EffectGate"],
    guideSlug: "human-in-the-loop-and-steering",
    guideLabel: zh ? "人工审批与引导" : "Review & steering",
  },
  {
    id: "sandboxes-files",
    label: zh ? "沙箱与挂载" : "Sandboxes & Files",
    icon: "M3 4h18v16H3zM3 9h18M7 13l2 2-2 2m5 0h4",
    summary: zh
      ? "按挂载别名将文件与命令路由到本地目录、Docker、E2B 沙箱或 Envd EIP v1 会话。"
      : "Route files and commands by mount alias across local directories, Docker, E2B, and Envd EIP v1 sessions.",
    pills: ["MountCatalog", "EnvdEnvironmentSource", "StateBlobStore"],
    guideSlug: "environments",
    guideLabel: zh ? "执行环境" : "Environments",
  },
  {
    id: "browser-live",
    label: zh ? "浏览器与实时桌面" : "Browser & Live",
    icon: "M3 5h18v14H3zM3 9h18M11 13l5 2-2 1-1 2z",
    summary: zh
      ? "绑定支持人工接管的 Chromium CDP 页面，或向 OpenAI Realtime 与 Gemini Live 共享实时桌面。"
      : "Bind Chromium CDP pages with human takeover, or share a live desktop with duplex voice and video models.",
    pills: ["BrowserRuntime", "LiveSession", "EnvdBrowserSource"],
    guideSlug: "browser-and-realtime",
    guideLabel: zh ? "浏览器与实时桌面" : "Browser & Live Desktop",
  },
  {
    id: "mcp-codeact",
    label: zh ? "MCP 与 CodeAct" : "MCP & CodeAct",
    icon: "M8 8l-4 4 4 4m8-8l4 4-4 4M13.5 6l-3 12",
    summary: zh
      ? "接入经定义权限门控的 MCP 服务端，并在宿主提供的受限运行时中编排多步 CodeAct 调用。"
      : "Connect authority-gated MCP servers and run multi-step tool scripts inside a host-supplied sandbox.",
    pills: ["McpCapability", "CodeActRuntime", "LocalToolExecutionRuntime"],
    guideSlug: "tools-and-connectors",
    guideLabel: zh ? "工具与连接器" : "Tools & connectors",
  },
  {
    id: "subagents-otel",
    label: zh ? "子智能体与观测" : "Subagents & OTel",
    icon: "M6 5h4v4H6zM14 5h4v4h-4zM10 15h4v4h-4zM8 9v3l4 3m4-6v3l-4 3",
    summary: zh
      ? "向内联、异步或外部 ACP 子智能体委派子任务，并输出宿主绑定的 OpenTelemetry 链路与后台压缩。"
      : "Delegate to inline, async, or external ACP agents with host-bound OpenTelemetry traces and compaction.",
    pills: ["SubagentOperator", "CompactionOperator", "OtelConfig"],
    guideSlug: "subagents",
    guideLabel: zh ? "子智能体" : "Subagents",
  },
]);

const activeSdk = ref(0);
const activeHarness = ref(0);

const currentSdk = computed(() => sdkTabs.value[activeSdk.value]);
const currentHarness = computed(() => harnessTabs.value[activeHarness.value]);

function navigateTabs(layer: "sdk" | "harness", event: KeyboardEvent) {
  const list = layer === "sdk" ? sdkTabs.value : harnessTabs.value;
  const current = layer === "sdk" ? activeSdk : activeHarness;
  const count = list.length;
  const map: Record<string, number> = {
    ArrowLeft: (current.value + count - 1) % count,
    ArrowRight: (current.value + 1) % count,
    Home: 0,
    End: count - 1,
  };
  const next = map[event.key];
  if (next === undefined) return;
  event.preventDefault();
  current.value = next;
  document.getElementById(`arch-${layer}-tab-${next}`)?.focus();
}
</script>

<template>
  <div
    class="architecture"
    role="region"
    :aria-label="zh ? 'OwlAgent 进程内架构与宿主边界' : 'OwlAgent in-process architecture and host boundaries'"
  >
    <!-- Tier 1: Host applications -->
    <div class="tier-host">
      <div class="host-copy">
        <div class="tier-title">{{ zh ? "宿主应用" : "Host applications" }}</div>
        <p class="host-owns">
          {{ zh ? "身份 · 权限 · 持久化存储 · 用户界面" : "Identity · Permissions · Storage · UI" }}
        </p>
      </div>
      <ul class="host-pills" :aria-label="zh ? '宿主应用形态' : 'Host application forms'">
        <li v-for="item in hostKinds" :key="item.label" class="host-pill">
          <svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">
            <path :d="item.icon" />
          </svg>
          <span>{{ item.label }}</span>
        </li>
      </ul>
    </div>

    <!-- Boundary Connector Strip -->
    <div class="boundary-strip">
      <div class="connector-lane">
        <svg class="connector-arrow" width="16" height="22" viewBox="0 0 16 22" fill="none" aria-hidden="true">
          <path d="M8 1v19m-4.5-4.5L8 20l4.5-4.5" stroke="currentColor" stroke-width="1.7" stroke-linecap="square" />
        </svg>
        <div class="connector-body">
          <span class="connector-label">{{ zh ? "按授权范围绑定资源" : "Scoped bindings" }}</span>
          <code class="connector-code">RunBindings</code>
        </div>
      </div>
      <div class="connector-lane connector-up">
        <svg class="connector-arrow" width="16" height="22" viewBox="0 0 16 22" fill="none" aria-hidden="true">
          <path d="M8 21V2M3.5 6.5L8 2l4.5 4.5" stroke="currentColor" stroke-width="1.7" stroke-linecap="square" />
        </svg>
        <div class="connector-body">
          <span class="connector-label">{{ zh ? "候选检查点 → 宿主提交" : "Checkpoint candidate → Host commit" }}</span>
          <code class="connector-code">BoundarySink</code>
        </div>
      </div>
    </div>

    <!-- Tier 2: In-process Rust Core -->
    <div class="tier-core">
      <div class="core-beam">
        <span>{{ zh ? "OWLAGENT // 进程内 RUST 核心" : "OWLAGENT // IN-PROCESS RUST CORE" }}</span>
      </div>

      <!-- Layer 01: Typed Agent SDK -->
      <section class="core-layer" :aria-labelledby="'arch-layer-01'">
        <div class="layer-head">
          <div class="layer-heading">
            <span class="layer-num">01</span>
            <h3 id="arch-layer-01">{{ zh ? "类型化 Agent SDK" : "Typed Agent SDK" }}</h3>
          </div>
          <code class="layer-sig">Agent&lt;D, O&gt; · Capability · Toolset</code>
        </div>

        <div
          class="arch-tabs"
          role="tablist"
          :aria-label="zh ? '类型化 Agent SDK 功能域' : 'Typed Agent SDK domains'"
          @keydown="navigateTabs('sdk', $event)"
        >
          <button
            v-for="(tab, i) in sdkTabs"
            :id="`arch-sdk-tab-${i}`"
            :key="tab.id"
            type="button"
            role="tab"
            class="arch-tab"
            aria-controls="arch-sdk-panel"
            :tabindex="activeSdk === i ? 0 : -1"
            :aria-selected="activeSdk === i"
            @click="activeSdk = i"
          >
            <svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.75" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">
              <path :d="tab.icon" />
            </svg>
            <span>{{ tab.label }}</span>
          </button>
        </div>

        <div
          id="arch-sdk-panel"
          class="arch-panel"
          role="tabpanel"
          :aria-labelledby="`arch-sdk-tab-${activeSdk}`"
          tabindex="0"
        >
          <p class="panel-summary">{{ currentSdk.summary }}</p>
          <div class="panel-meta">
            <div class="api-pills">
              <code v-for="pill in currentSdk.pills" :key="pill">{{ pill }}</code>
            </div>
            <a class="panel-link" :href="guideBase + currentSdk.guideSlug">
              {{ currentSdk.guideLabel }} <span aria-hidden="true">→</span>
            </a>
          </div>
        </div>
      </section>

      <!-- Layer 02: Production Execution Harness -->
      <section class="core-layer core-layer-second" :aria-labelledby="'arch-layer-02'">
        <div class="layer-head">
          <div class="layer-heading">
            <span class="layer-num">02</span>
            <h3 id="arch-layer-02">{{ zh ? "生产级执行框架" : "Production Execution Harness" }}</h3>
          </div>
          <code class="layer-sig">RunBindings · BoundarySink</code>
        </div>

        <div
          class="arch-tabs arch-tabs-five"
          role="tablist"
          :aria-label="zh ? '生产级执行框架功能域' : 'Production Execution Harness domains'"
          @keydown="navigateTabs('harness', $event)"
        >
          <button
            v-for="(tab, i) in harnessTabs"
            :id="`arch-harness-tab-${i}`"
            :key="tab.id"
            type="button"
            role="tab"
            class="arch-tab"
            aria-controls="arch-harness-panel"
            :tabindex="activeHarness === i ? 0 : -1"
            :aria-selected="activeHarness === i"
            @click="activeHarness = i"
          >
            <svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.75" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">
              <path :d="tab.icon" />
            </svg>
            <span>{{ tab.label }}</span>
          </button>
        </div>

        <div
          id="arch-harness-panel"
          class="arch-panel"
          role="tabpanel"
          :aria-labelledby="`arch-harness-tab-${activeHarness}`"
          tabindex="0"
        >
          <p class="panel-summary">{{ currentHarness.summary }}</p>
          <div class="panel-meta">
            <div class="api-pills">
              <code v-for="pill in currentHarness.pills" :key="pill">{{ pill }}</code>
            </div>
            <a class="panel-link" :href="guideBase + currentHarness.guideSlug">
              {{ currentHarness.guideLabel }} <span aria-hidden="true">→</span>
            </a>
          </div>
        </div>
      </section>
    </div>

    <!-- Tier 3: Outbound Connectors + External Targets -->
    <div class="tier-targets">
      <div class="target-column">
        <div class="outbound-connector">
          <svg width="16" height="22" viewBox="0 0 16 22" fill="none" aria-hidden="true">
            <path d="M8 0v20m-4.5-4.5L8 20l4.5-4.5" stroke="currentColor" stroke-width="1.7" stroke-linecap="square" />
          </svg>
          <span>{{ zh ? "执行框架出站调用" : "Authorized model & runtime calls" }}</span>
        </div>
        <div class="target-card">
          <div class="tier-title">{{ zh ? "外部模型与运行环境" : "External models & runtimes" }}</div>
          <div class="target-rows">
            <div class="target-row">
              <span class="target-tag">
                <svg width="13" height="13" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">
                  <path d="M12 3l2.4 6.6L21 12l-6.6 2.4L12 21l-2.4-6.6L3 12l6.6-2.4z" />
                </svg>
                {{ zh ? "模型" : "MODELS" }}
              </span>
              <span class="target-items">OpenAI · Anthropic · Google · Realtime</span>
            </div>
            <div class="target-row">
              <span class="target-tag">
                <svg width="13" height="13" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">
                  <path d="M3 4h18v16H3zM3 9h18M7 14h4" />
                </svg>
                {{ zh ? "环境" : "RUNTIMES" }}
              </span>
              <span class="target-items">{{ zh ? "本地 · Docker · E2B · Envd · CDP · MCP" : "Local · Docker · E2B · Envd · CDP · MCP" }}</span>
            </div>
          </div>
        </div>
      </div>

      <div class="target-column target-optional">
        <div class="outbound-connector outbound-optional">
          <svg width="16" height="22" viewBox="0 0 16 22" fill="none" aria-hidden="true">
            <path d="M8 0v18" stroke="currentColor" stroke-width="1.7" stroke-dasharray="3.5 2.5" />
            <path d="M3.5 15.5L8 20l4.5-4.5" stroke="currentColor" stroke-width="1.7" stroke-linecap="square" />
          </svg>
          <span>{{ zh ? "执行框架可选事件观察" : "Optional downstream observer" }}</span>
        </div>
        <div class="target-card target-card-optional">
          <div class="target-head">
            <div class="tier-title">{{ zh ? "可选 AG-UI 1.0 展示层" : "Optional AG-UI 1.0 display" }}</div>
            <code class="stream-crate">owlagent-stream-protocol</code>
          </div>
          <p class="target-desc">
            {{ zh ? "按受众筛选公开事件，并通过封存快照页与 DisplayFold 断点续接界面。" : "Audience-filtered events & sealed-page DisplayFold." }}
          </p>
        </div>
      </div>
    </div>
  </div>
</template>

<style scoped>
.architecture {
  margin-bottom: 28px;
  padding: clamp(14px, 2.2vw, 26px);
  border: 1px solid var(--vp-c-divider);
  border-top: 2px solid var(--vp-c-text-1);
  background: var(--vp-c-bg-alt);
}

/* Tier 1: Host band */
.tier-host {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  justify-content: space-between;
  gap: 12px 20px;
  padding: 14px 18px;
  background: var(--vp-c-bg);
  border: 1px solid var(--vp-c-border);
  border-radius: var(--oa-radius-sm);
}
.host-copy {
  display: flex;
  flex-wrap: wrap;
  align-items: baseline;
  gap: 4px 14px;
}
.tier-title {
  font-size: 17px;
  font-weight: 650;
  line-height: 1.3;
  color: var(--vp-c-text-1);
  letter-spacing: -0.01em;
}
.host-owns {
  margin: 0;
  font-size: 14px;
  color: var(--vp-c-text-2);
}
.host-pills {
  display: flex;
  flex-wrap: wrap;
  gap: 6px;
  margin: 0;
  padding: 0;
  list-style: none;
}
.host-pill {
  display: inline-flex;
  align-items: center;
  gap: 6px;
  padding: 4px 10px;
  background: var(--vp-c-bg-alt);
  border: 1px solid var(--vp-c-divider);
  border-radius: var(--oa-radius-sm);
  font-size: 12.5px;
  font-weight: 600;
  line-height: 1.4;
  color: var(--vp-c-text-1);
}
.host-pill svg {
  flex: none;
  color: var(--vp-c-brand-1);
}

/* Boundary connectors between Host and Core */
.boundary-strip {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 12px 24px;
  padding: 8px 18px;
}
.connector-lane {
  display: inline-flex;
  align-items: center;
  gap: 8px;
  min-width: 0;
  color: var(--vp-c-brand-1);
}
.connector-body {
  display: inline-flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 4px 8px;
  min-width: 0;
}
.connector-up {
  margin-left: auto;
}
.connector-arrow {
  flex: none;
}
.connector-label {
  font-size: 13px;
  font-weight: 600;
  line-height: 1.35;
  color: var(--vp-c-brand-1);
}
.connector-code {
  padding: 1px 6px;
  background: var(--vp-c-bg);
  border: 1px solid var(--vp-c-divider);
  border-radius: var(--oa-radius-sm);
  font: 500 12px/1.5 var(--vp-font-family-mono);
  color: var(--vp-c-text-1);
  white-space: nowrap;
}

/* Tier 2: In-process Rust Core */
.tier-core {
  border: 1.5px solid var(--vp-c-brand-1);
  border-radius: var(--oa-radius-sm);
  background: var(--vp-c-bg);
  overflow: hidden;
}
.core-beam {
  padding: 7px 18px;
  background: var(--vp-c-brand-soft);
  border-bottom: 1px solid var(--vp-c-divider);
  color: var(--vp-c-brand-1);
  font: 600 12.5px/1.4 var(--vp-font-family-mono);
  letter-spacing: 0.055em;
}
.core-layer-second {
  border-top: 1px solid var(--vp-c-border);
}
.layer-head {
  display: flex;
  flex-wrap: wrap;
  align-items: baseline;
  justify-content: space-between;
  gap: 4px 16px;
  padding: 13px 18px 11px;
  background: var(--vp-c-bg);
}
.layer-heading {
  display: inline-flex;
  align-items: baseline;
  gap: 10px;
}
.layer-num {
  color: var(--vp-c-brand-1);
  font: 600 13px/1 var(--vp-font-family-mono);
  font-variant-numeric: tabular-nums;
}
.layer-heading h3 {
  margin: 0;
  font-size: 18px;
  font-weight: 650;
  line-height: 1.3;
  color: var(--vp-c-text-1);
}
.layer-sig {
  font: 500 12.5px/1.4 var(--vp-font-family-mono);
  color: var(--vp-c-text-3);
}

/* Icon Tab Strip — overrides generic .oa-home [role=tab] cleanly */
.architecture .arch-tabs {
  display: grid;
  grid-template-columns: repeat(4, minmax(0, 1fr));
  background: var(--vp-c-bg-alt);
  border-top: 1px solid var(--vp-c-divider);
}
.architecture .arch-tabs-five {
  grid-template-columns: repeat(5, minmax(0, 1fr));
}
.architecture .arch-tab {
  display: inline-flex;
  align-items: center;
  justify-content: center;
  gap: 7px;
  min-height: 42px;
  padding: 7px 10px;
  border: 0;
  border-bottom: 1px solid var(--vp-c-divider);
  background: transparent;
  color: var(--vp-c-text-2);
  font: 600 13px/1.25 var(--vp-font-family-base);
  text-align: start;
  cursor: pointer;
}
.architecture .arch-tab + .arch-tab {
  border-left: 1px solid var(--vp-c-divider);
}
.architecture .arch-tab svg {
  flex: none;
  color: var(--vp-c-text-3);
}
.architecture .arch-tab:hover {
  background: var(--vp-c-bg-soft);
  color: var(--vp-c-text-1);
}
.architecture .arch-tab:hover svg {
  color: var(--vp-c-brand-1);
}
.architecture .arch-tab[aria-selected="true"] {
  background: var(--vp-c-bg);
  color: var(--vp-c-text-1);
  border-bottom-color: transparent;
  box-shadow: inset 0 2px 0 var(--vp-c-brand-1);
}
.architecture .arch-tab[aria-selected="true"] svg {
  color: var(--vp-c-brand-1);
}
.architecture :is(.arch-tab, .arch-panel, .panel-link):focus-visible {
  outline: 2px solid var(--vp-c-brand-1);
  outline-offset: -2px;
}

/* Active Tab Panel */
.arch-panel {
  padding: 14px 18px 16px;
  background: var(--vp-c-bg);
}
.panel-summary {
  margin: 0 0 11px;
  font-size: 14.5px;
  line-height: 1.55;
  color: var(--vp-c-text-2);
}
.panel-meta {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  justify-content: space-between;
  gap: 10px 16px;
}
.api-pills {
  display: flex;
  flex-wrap: wrap;
  gap: 6px;
}
.api-pills code {
  padding: 2px 8px;
  background: var(--vp-c-bg-alt);
  border: 1px solid var(--vp-c-divider);
  border-radius: var(--oa-radius-sm);
  font: 500 12px/1.55 var(--vp-font-family-mono);
  color: var(--vp-c-text-1);
}
.panel-link {
  margin-left: auto;
  color: var(--vp-c-brand-1);
  font-size: 13.5px;
  font-weight: 600;
  white-space: nowrap;
}
.panel-link:hover {
  color: var(--vp-c-brand-2);
  text-decoration: underline;
  text-underline-offset: 4px;
}

/* Tier 3: Outbound Connectors + External Targets */
.tier-targets {
  display: grid;
  grid-template-columns: minmax(0, 1.25fr) minmax(0, 1fr);
  gap: 16px;
}
.target-column {
  display: flex;
  flex-direction: column;
  min-width: 0;
}
.outbound-connector {
  display: inline-flex;
  align-items: center;
  gap: 7px;
  padding: 7px 14px;
  color: var(--vp-c-brand-1);
  font-size: 12.5px;
  font-weight: 600;
}
.outbound-optional {
  color: var(--oa-steel);
}
.target-card {
  flex: 1;
  display: flex;
  flex-direction: column;
  justify-content: flex-start;
  gap: 10px;
  padding: 14px 18px;
  background: var(--vp-c-bg);
  border: 1px solid var(--vp-c-border);
  border-radius: var(--oa-radius-sm);
}
.target-card-optional {
  border: 1.5px dashed var(--oa-steel);
}
.target-rows {
  display: flex;
  flex-direction: column;
  gap: 7px;
}
.target-row {
  display: grid;
  grid-template-columns: auto minmax(0, 1fr);
  align-items: center;
  gap: 10px;
}
.target-tag {
  display: inline-flex;
  align-items: center;
  gap: 5px;
  min-width: 88px;
  padding: 2px 7px;
  background: var(--vp-c-bg-alt);
  border: 1px solid var(--vp-c-divider);
  border-radius: var(--oa-radius-sm);
  font: 600 11px/1.5 var(--vp-font-family-mono);
  letter-spacing: 0.04em;
  color: var(--vp-c-text-2);
}
.target-tag svg {
  flex: none;
  color: var(--vp-c-brand-1);
}
.target-items {
  font-size: 13.5px;
  color: var(--vp-c-text-2);
}
.target-head {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  justify-content: space-between;
  gap: 6px 10px;
}
.stream-crate {
  padding: 2px 7px;
  background: var(--oa-steel-soft);
  border: 1px solid color-mix(in srgb, var(--oa-steel) 32%, var(--vp-c-divider));
  border-radius: var(--oa-radius-sm);
  font: 500 12px/1.5 var(--vp-font-family-mono);
  color: var(--oa-steel);
}
.target-desc {
  margin: 0;
  font-size: 13.5px;
  line-height: 1.5;
  color: var(--vp-c-text-2);
}

@media (forced-colors: active) {
  .architecture .arch-tab[aria-selected="true"] {
    border-bottom: 2px solid Highlight;
  }
}

@media (max-width: 1100px) {
  .architecture .arch-tab {
    font-size: 12px;
    padding-inline: 8px;
    gap: 5px;
  }
}

@media (max-width: 959px) {
  .boundary-strip {
    flex-wrap: wrap;
    padding-inline: 10px;
  }
  .architecture .arch-tabs-five {
    grid-template-columns: repeat(6, minmax(0, 1fr));
  }
  .architecture .arch-tabs-five .arch-tab:nth-child(-n+3) {
    grid-column: span 2;
    border-bottom-color: var(--vp-c-divider);
  }
  .architecture .arch-tabs-five .arch-tab:nth-child(n+4) {
    grid-column: span 3;
  }
  .architecture .arch-tabs-five .arch-tab:nth-child(4) {
    border-left: 0;
  }
  .tier-targets {
    grid-template-columns: minmax(0, 1fr);
    gap: 6px;
  }
}

@media (max-width: 639px) {
  .tier-host,
  .layer-head,
  .arch-panel,
  .target-card {
    padding-inline: 13px;
  }
  .core-beam {
    padding-inline: 13px;
    font-size: 11.5px;
  }
  .boundary-strip {
    flex-direction: column;
    align-items: flex-start;
    gap: 6px;
    padding: 8px 6px;
  }
  .connector-up {
    margin-left: 0;
  }
  .connector-lane {
    align-items: flex-start;
    gap: 7px;
  }
  .connector-arrow {
    margin-top: 1px;
  }
  .connector-label {
    font-size: 12.5px;
  }
  .architecture .arch-tabs,
  .architecture .arch-tabs-five {
    grid-template-columns: repeat(2, minmax(0, 1fr));
  }
  .architecture .arch-tabs-five .arch-tab:nth-child(-n+5) {
    grid-column: span 1;
  }
  .architecture .arch-tabs .arch-tab:nth-child(odd),
  .architecture .arch-tabs-five .arch-tab:nth-child(odd) {
    border-left: 0;
  }
  .architecture .arch-tabs-five .arch-tab:nth-child(even) {
    border-left: 1px solid var(--vp-c-divider);
  }
  .architecture .arch-tabs .arch-tab:nth-child(-n+2),
  .architecture .arch-tabs-five .arch-tab:nth-child(-n+4) {
    border-bottom-color: var(--vp-c-divider);
  }
  .architecture .arch-tabs-five .arch-tab:last-child {
    grid-column: 1 / -1;
  }
  .architecture .arch-tab {
    justify-content: flex-start;
    padding-inline: 11px;
  }
  .target-row {
    align-items: baseline;
  }
  .target-tag {
    min-width: 76px;
  }
  .outbound-connector {
    padding-inline: 6px;
  }
}
</style>
