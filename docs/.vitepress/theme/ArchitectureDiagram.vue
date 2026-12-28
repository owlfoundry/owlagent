<script setup lang="ts">
import { computed, onBeforeUnmount, onMounted, ref, watch } from "vue";

const { zh } = defineProps<{ zh: boolean }>();
const guideBase = computed(() => (zh ? "/zh/guide/" : "/guide/"));

type NodeId = "host" | "sdk" | "harness" | "external" | "agui";
type WireId = "bind" | "sdk-harness" | "commit" | "external" | "external-duplex" | "agui";

interface HostKind {
  label: string;
  icon: string;
}

interface GuideLink {
  label: string;
  slug: string;
  icon: string;
}

interface TraceStep {
  code: string;
  badge: string;
  summary: string;
  nodes: NodeId[];
  wires: WireId[];
  tone?: "brand" | "steel";
}

interface Scenario {
  id: string;
  label: string;
  icon: string;
  steps: TraceStep[];
}

const hostKinds = computed<HostKind[]>(() => [
  {
    label: zh ? "后端服务" : "Services",
    icon: "M3 5h18v5H3zM3 14h18v5H3zM7 7.5h.01M7 16.5h.01",
  },
  {
    label: "CLI/TUI",
    icon: "M4 5h16v14H4zM8 10l2.5 2L8 14m4.5 0H16",
  },
  {
    label: zh ? "桌面应用" : "Desktop",
    icon: "M3 4h18v12H3zM8 20h8M12 16v4",
  },
  {
    label: "OwlSpace Flow",
    icon: "M6 6h4v4H6zM14 6h4v4h-4zM10 14h4v4h-4zM10 8h4M8 10v3l2 2m6-5v3l-2 2",
  },
]);

const sdkLinks = computed<GuideLink[]>(() => [
  {
    label: zh ? "智能体" : "Agents",
    slug: "agents-and-outputs",
    icon: "M12 3l8 4.5v9L12 21l-8-4.5v-9zM12 12l8-4.5M12 12v9M12 12L4 7.5",
  },
  {
    label: zh ? "能力" : "Capabilities",
    slug: "capabilities",
    icon: "M7 4H4v16h3m10-16h3v16h-3M8 9l4-2 4 2v6l-4 2-4-2z",
  },
  {
    label: zh ? "模型" : "Models",
    slug: "models-and-testing",
    icon: "M3 7l9-4 9 4-9 4zM3 12l9 4 9-4M3 17l9 4 9-4",
  },
  {
    label: zh ? "计价" : "Pricing",
    slug: "usage-and-pricing",
    icon: "M4 3v17h17M8 16v-4m5 4V9m5 7V5",
  },
]);

const harnessLinks = computed<GuideLink[]>(() => [
  {
    label: zh ? "检查点" : "Checkpoints",
    slug: "human-in-the-loop-and-steering",
    icon: "M4 10a8 8 0 1 1 1 7M4 4v6h6m2-3v5l3 2",
  },
  {
    label: zh ? "沙箱" : "Sandboxes",
    slug: "environments",
    icon: "M3 4h18v16H3zM3 9h18M7 13l2 2-2 2m5 0h4",
  },
  {
    label: zh ? "浏览器与实时" : "Browser & Live",
    slug: "browser-and-realtime",
    icon: "M3 5h18v14H3zM3 9h18M11 13l5 2-2 1-1 2z",
  },
  {
    label: zh ? "MCP 与子智能体" : "MCP & Subagents",
    slug: "tools-and-connectors",
    icon: "M6 5h4v4H6zM14 5h4v4h-4zM10 15h4v4h-4zM8 9v3l4 3m4-6v3l-4 3",
  },
]);

const scenarios = computed<Scenario[]>(() => [
  {
    id: "tool-turn",
    label: zh ? "工具调用" : "Tool turn",
    icon: "M13 3L4 14h7l-1 7 9-11h-7l1-7z",
    steps: [
      {
        code: "01",
        badge: "RunBindings",
        summary: zh
          ? "宿主为不可变的 Agent<D, O> 绑定调用身份、模型路由与按范围授权的挂载。"
          : "Host binds principal, model route, and scoped mounts to an immutable Agent<D, O>.",
        nodes: ["host", "sdk"],
        wires: ["bind"],
      },
      {
        code: "02",
        badge: "AttemptProjection",
        summary: zh
          ? "各能力在步骤冻结前投影动态指令，并按当前上下文收窄可见工具清单。"
          : "Capabilities project instructions and narrow the tool inventory before the step freezes.",
        nodes: ["sdk", "harness"],
        wires: ["sdk-harness"],
      },
      {
        code: "03",
        badge: "RunDriver",
        summary: zh
          ? "执行框架流式接收模型响应，并在已授权的沙箱或环境中执行获准工具。"
          : "Harness streams the model response and executes approved tools in the authorized sandbox.",
        nodes: ["harness", "external"],
        wires: ["external"],
      },
      {
        code: "04",
        badge: "BoundarySink · DisplayFold",
        summary: zh
          ? "宿主原子提交 CheckpointCandidate；可选 AG-UI 观察器同步投射封存展示页。"
          : "Host commits the atomic CheckpointCandidate; an optional AG-UI observer projects sealed display pages.",
        nodes: ["harness", "host", "agui"],
        wires: ["commit", "agui"],
      },
    ],
  },
  {
    id: "approval-resume",
    label: zh ? "审批暂停与恢复" : "Approval & resume",
    icon: "M12 21a9 9 0 1 0 0-18 9 9 0 0 0 0 18zM10 9v6m4-6v6",
    steps: [
      {
        code: "01",
        badge: "PermissionMode::Review",
        summary: zh
          ? "模型发起敏感工具调用；执行框架在产生任何外部副作用前拦截该批次。"
          : "Model proposes a sensitive tool call; Harness intercepts it before any side effect.",
        nodes: ["harness", "external"],
        wires: ["external"],
      },
      {
        code: "02",
        badge: "EffectGate · BoundarySink",
        summary: zh
          ? "执行框架安全挂起并将 CheckpointCandidate 交由宿主落库，释放连接与事务锁。"
          : "Harness suspends cleanly and hands a CheckpointCandidate to the Host, releasing sockets and locks.",
        nodes: ["harness", "host"],
        wires: ["commit"],
      },
      {
        code: "03",
        badge: "Agent::resume",
        summary: zh
          ? "人工审批通过后，宿主重新绑定当前权限凭据，从已提交的检查点恢复运行。"
          : "After human approval, the Host rebinds current grants and resumes from the committed cut.",
        nodes: ["host", "sdk"],
        wires: ["bind"],
      },
      {
        code: "04",
        badge: "EffectEvidence",
        summary: zh
          ? "执行框架核验冻结参数与审批凭证，确保获批工具精确执行一次并记录证据。"
          : "Harness verifies frozen arguments and approval feedback, then executes the tool once.",
        nodes: ["harness", "external"],
        wires: ["external"],
      },
    ],
  },
  {
    id: "midflight-steering",
    label: zh ? "生成中即时引导" : "Mid-flight steering",
    icon: "M15 10l5 5-5 5M4 4v7a4 4 0 0 0 4 4h12",
    steps: [
      {
        code: "01",
        badge: "RunStream",
        summary: zh
          ? "活跃运行正从模型供应商流式接收生成片段，宿主同步消费实时进度。"
          : "Active generation streams tokens from the provider while the Host consumes live progress.",
        nodes: ["harness", "external"],
        wires: ["external"],
      },
      {
        code: "02",
        badge: "SteeringHandle",
        summary: zh
          ? "用户在生成途中发送纠偏指令；执行框架按严格准入序接收并排队该引导。"
          : "User sends a course correction mid-flight; Harness queues it behind strict admission.",
        nodes: ["host", "harness"],
        wires: ["bind"],
      },
      {
        code: "03",
        badge: "HistoryPatch",
        summary: zh
          ? "到达下一个安全边界时，驱动器将引导并入历史并重新投影能力上下文。"
          : "At the next safe boundary, the driver incorporates the input and re-projects capabilities.",
        nodes: ["sdk", "harness"],
        wires: ["sdk-harness"],
      },
      {
        code: "04",
        badge: "AguiObserver",
        summary: zh
          ? "可恢复的 AG-UI 1.0 事件流按序推送界面更新，无重复帧或丢帧。"
          : "Resumable AG-UI 1.0 display stream emits ordered updates with no duplicated or dropped frames.",
        nodes: ["harness", "agui"],
        wires: ["agui"],
        tone: "steel",
      },
    ],
  },
  {
    id: "live-desktop",
    label: zh ? "实时桌面协同" : "Live desktop",
    icon: "M3 4h18v12H3zM8 20h8M12 16v4M7 10h2.5l1.5-2.5 2 5 1.5-2.5H17",
    steps: [
      {
        code: "01",
        badge: "ModelBinding::from_realtime",
        summary: zh
          ? "宿主绑定双工实时模型与经授权的 EnvdBrowserSource 远程桌面会话。"
          : "Host binds a duplex realtime model and an authorized EnvdBrowserSource desktop session.",
        nodes: ["host", "sdk"],
        wires: ["bind"],
      },
      {
        code: "02",
        badge: "LiveSession",
        summary: zh
          ? "执行框架通过 WebSocket 与 OpenAI Realtime 或 Gemini Live 双向流式传输音视频帧。"
          : "Harness streams 16/24 kHz audio and desktop frames over WebSocket with OpenAI Realtime or Gemini Live.",
        nodes: ["harness", "external"],
        wires: ["external-duplex"],
      },
      {
        code: "03",
        badge: "DesktopController",
        summary: zh
          ? "人工接管或断线时，执行框架切换 Control → Guide，后台折叠上下文并提交检查点。"
          : "On handover or disconnect, Harness shifts Control → Guide, folds context, and checkpoints history.",
        nodes: ["harness", "host"],
        wires: ["commit"],
      },
      {
        code: "04",
        badge: "DisplayFold",
        summary: zh
          ? "重连的界面观察端从已封存的快照页恢复状态，无缝接续实时进度。"
          : "UI viewers reconnect from sealed snapshot pages and resume live progress seamlessly.",
        nodes: ["harness", "agui"],
        wires: ["agui"],
        tone: "steel",
      },
    ],
  },
]);

const scenarioIndex = ref(0);
const stepIndex = ref(0);
const autoPlay = ref(false);

const currentScenario = computed(() => scenarios.value[scenarioIndex.value]);
const currentStep = computed(() => currentScenario.value.steps[stepIndex.value]);

function isNodeActive(node: NodeId): boolean {
  return currentStep.value.nodes.includes(node);
}

function hasWire(wire: WireId): boolean {
  return currentStep.value.wires.includes(wire);
}

const isExternalWireActive = computed(
  () => hasWire("external") || hasWire("external-duplex"),
);
const isExternalDuplex = computed(() => hasWire("external-duplex"));

let timerId: ReturnType<typeof setInterval> | null = null;
let reducedMotionQuery: MediaQueryList | null = null;

function clearTimer() {
  if (timerId !== null) {
    clearInterval(timerId);
    timerId = null;
  }
}

function startTimer() {
  clearTimer();
  if (!autoPlay.value) return;
  timerId = setInterval(() => {
    stepIndex.value = (stepIndex.value + 1) % currentScenario.value.steps.length;
  }, 3200);
}

function pauseAutoPlay() {
  if (autoPlay.value) {
    autoPlay.value = false;
  }
}

function toggleAutoPlay() {
  autoPlay.value = !autoPlay.value;
}

watch(autoPlay, (playing) => {
  if (playing) startTimer();
  else clearTimer();
});

function selectScenario(index: number) {
  scenarioIndex.value = index;
  stepIndex.value = 0;
  if (autoPlay.value) startTimer();
}

function selectStep(index: number) {
  pauseAutoPlay();
  stepIndex.value = index;
}

function selectNode(node: NodeId) {
  pauseAutoPlay();
  const steps = currentScenario.value.steps;
  if (!steps[stepIndex.value].nodes.includes(node)) {
    const primaryIdx = steps.findIndex((s) => s.nodes[0] === node);
    const firstIdx = primaryIdx !== -1 ? primaryIdx : steps.findIndex((s) => s.nodes.includes(node));
    if (firstIdx !== -1) {
      stepIndex.value = firstIdx;
      return;
    }
  } else {
    for (let offset = 1; offset <= steps.length; offset++) {
      const candidate = (stepIndex.value + offset) % steps.length;
      if (steps[candidate].nodes.includes(node)) {
        stepIndex.value = candidate;
        return;
      }
    }
  }
  for (let s = 0; s < scenarios.value.length; s++) {
    const idx = scenarios.value[s].steps.findIndex((st) => st.nodes.includes(node));
    if (idx !== -1) {
      scenarioIndex.value = s;
      stepIndex.value = idx;
      return;
    }
  }
}

function navigateScenarios(event: KeyboardEvent) {
  const count = scenarios.value.length;
  const map: Record<string, number> = {
    ArrowLeft: (scenarioIndex.value + count - 1) % count,
    ArrowRight: (scenarioIndex.value + 1) % count,
    Home: 0,
    End: count - 1,
  };
  const next = map[event.key];
  if (next === undefined) return;
  event.preventDefault();
  selectScenario(next);
  document.getElementById(`trace-tab-${next}`)?.focus();
}

function navigateSteps(event: KeyboardEvent) {
  const count = currentScenario.value.steps.length;
  const map: Record<string, number> = {
    ArrowLeft: (stepIndex.value + count - 1) % count,
    ArrowRight: (stepIndex.value + 1) % count,
    Home: 0,
    End: count - 1,
  };
  const next = map[event.key];
  if (next === undefined) return;
  event.preventDefault();
  selectStep(next);
  document.getElementById(`trace-step-${next}`)?.focus();
}

function handleMotionChange(event: MediaQueryListEvent) {
  if (event.matches) {
    pauseAutoPlay();
  }
}

onMounted(() => {
  reducedMotionQuery = window.matchMedia("(prefers-reduced-motion: reduce)");
  reducedMotionQuery.addEventListener("change", handleMotionChange);
  if (!reducedMotionQuery.matches) {
    autoPlay.value = true;
  }
});

onBeforeUnmount(() => {
  clearTimer();
  reducedMotionQuery?.removeEventListener("change", handleMotionChange);
});
</script>

<template>
  <div
    class="architecture"
    role="region"
    :aria-label="zh ? 'OwlAgent 进程内架构与信号追踪' : 'OwlAgent in-process architecture and run tracer'"
  >
    <!-- 1. Top Control Bar -->
    <div class="trace-bar">
      <div class="trace-left">
        <span class="trace-prefix">{{ zh ? "追踪 //" : "TRACE //" }}</span>
        <div
          class="trace-tabs"
          role="tablist"
          :aria-label="zh ? '运行边界追踪场景' : 'Run boundary trace scenarios'"
          @keydown="navigateScenarios"
        >
          <button
            v-for="(item, i) in scenarios"
            :id="`trace-tab-${i}`"
            :key="item.id"
            type="button"
            role="tab"
            class="trace-tab"
            aria-controls="arch-trace-stage"
            :tabindex="scenarioIndex === i ? 0 : -1"
            :aria-selected="scenarioIndex === i"
            @click="selectScenario(i)"
          >
            <svg
              width="14"
              height="14"
              viewBox="0 0 24 24"
              fill="none"
              stroke="currentColor"
              stroke-width="1.85"
              stroke-linecap="round"
              stroke-linejoin="round"
              aria-hidden="true"
            >
              <path :d="item.icon" />
            </svg>
            <span>{{ item.label }}</span>
          </button>
        </div>
      </div>

      <button
        type="button"
        class="trace-auto"
        :aria-pressed="autoPlay"
        :title="zh ? (autoPlay ? '暂停自动步进' : '自动循环步骤') : (autoPlay ? 'Pause step cycle' : 'Auto-cycle steps')"
        @click="toggleAutoPlay"
      >
        <svg
          v-if="autoPlay"
          width="13"
          height="13"
          viewBox="0 0 24 24"
          fill="none"
          stroke="currentColor"
          stroke-width="2"
          stroke-linecap="round"
          aria-hidden="true"
        >
          <path d="M9 6v12M15 6v12" />
        </svg>
        <svg
          v-else
          width="13"
          height="13"
          viewBox="0 0 24 24"
          fill="currentColor"
          aria-hidden="true"
        >
          <path d="M8 5.5v13l10.5-6.5z" />
        </svg>
        <span>{{ zh ? "自动" : "Auto" }}</span>
      </button>
    </div>

    <!-- Stage (Schematic + Readout) controlled by active scenario tab -->
    <div
      id="arch-trace-stage"
      role="tabpanel"
      :aria-labelledby="`trace-tab-${scenarioIndex}`"
    >
      <!-- 2. Middle Canvas: 4-Tier Architectural Topology -->
      <div
        class="schematic"
        @mouseenter="pauseAutoPlay"
        @focusin="pauseAutoPlay"
      >
        <!-- Tier 1: Node host -->
        <div
          class="arch-node tier-host"
          :class="{ 'is-active': isNodeActive('host') }"
          role="button"
          tabindex="0"
          @click="selectNode('host')"
          @keydown.enter.prevent="selectNode('host')"
          @keydown.space.prevent="selectNode('host')"
        >
          <div class="host-main">
            <h3 class="node-title">{{ zh ? "宿主应用" : "Host applications" }}</h3>
            <p class="node-tagline">
              {{ zh ? "身份 · 权限 · 持久化存储 · 界面" : "Identity · Permissions · Storage · UI" }}
            </p>
          </div>
          <ul class="host-kinds" :aria-label="zh ? '宿主应用形态' : 'Host application forms'">
            <li v-for="item in hostKinds" :key="item.label" class="host-kind">
              <svg
                width="13"
                height="13"
                viewBox="0 0 24 24"
                fill="none"
                stroke="currentColor"
                stroke-width="1.8"
                stroke-linecap="round"
                stroke-linejoin="round"
                aria-hidden="true"
              >
                <path :d="item.icon" />
              </svg>
              <span>{{ item.label }}</span>
            </li>
          </ul>
        </div>

        <!-- SVG Signal Bridge 1: Host <-> Core (44px tall) -->
        <div class="signal-bridge" aria-hidden="true">
          <div class="bridge-lane lane-left" :class="{ 'is-lit': hasWire('bind') }">
            <svg class="wire-svg" width="18" height="44" viewBox="0 0 18 44" fill="none">
              <circle class="wire-dot" cx="9" cy="2" r="2" />
              <line class="wire-track" x1="9" y1="2" x2="9" y2="41" />
              <line v-if="hasWire('bind')" class="wire-pulse pulse-down" x1="9" y1="2" x2="9" y2="40" />
              <path class="wire-head" d="M4.5 36.5L9 41.5L13.5 36.5" />
            </svg>
            <div class="wire-caption">
              <span class="wire-label">{{ zh ? "按范围绑定" : "Scoped bindings" }}</span>
              <code class="wire-code">RunBindings</code>
            </div>
          </div>

          <div class="bridge-lane lane-right" :class="{ 'is-lit': hasWire('commit') }">
            <svg class="wire-svg" width="18" height="44" viewBox="0 0 18 44" fill="none">
              <circle class="wire-dot" cx="9" cy="42" r="2" />
              <line class="wire-track" x1="9" y1="42" x2="9" y2="3" />
              <line v-if="hasWire('commit')" class="wire-pulse pulse-up" x1="9" y1="42" x2="9" y2="4" />
              <path class="wire-head" d="M4.5 7.5L9 2.5L13.5 7.5" />
            </svg>
            <div class="wire-caption">
              <span class="wire-label">{{ zh ? "检查点提交" : "Checkpoint commit" }}</span>
              <code class="wire-code">BoundarySink</code>
            </div>
          </div>
        </div>

        <!-- Tier 2: Core Frame (OWLAGENT // IN-PROCESS RUST CORE) -->
        <div class="tier-core">
          <div class="core-header">
            <span>{{ zh ? "OWLAGENT // 进程内 RUST 核心" : "OWLAGENT // IN-PROCESS RUST CORE" }}</span>
          </div>

          <!-- Row 01: Node sdk -->
          <div
            class="core-row"
            :class="{ 'is-active': isNodeActive('sdk') }"
            @click="selectNode('sdk')"
          >
            <button
              type="button"
              class="row-trigger"
              @click.stop="selectNode('sdk')"
            >
              <span class="row-heading">
                <span class="row-num">01</span>
                <span class="node-title">{{ zh ? "类型化 Agent SDK" : "Typed Agent SDK" }}</span>
              </span>
              <span class="row-tagline">
                {{ zh ? "定义智能体、能力与结构化输出" : "Define agents, capabilities & outputs" }}
              </span>
            </button>

            <nav class="row-links" :aria-label="zh ? 'Agent SDK 指南' : 'Agent SDK guides'">
              <a
                v-for="link in sdkLinks"
                :key="link.slug"
                class="guide-pill"
                :href="guideBase + link.slug"
                @click.stop
              >
                <svg
                  width="15"
                  height="15"
                  viewBox="0 0 24 24"
                  fill="none"
                  stroke="currentColor"
                  stroke-width="1.75"
                  stroke-linecap="round"
                  stroke-linejoin="round"
                  aria-hidden="true"
                >
                  <path :d="link.icon" />
                </svg>
                <span>{{ link.label }}</span>
              </a>
            </nav>
          </div>

          <!-- Internal Core Hairline + Centered Downward Handoff Chevron -->
          <div
            class="core-divider"
            :class="{ 'is-lit': hasWire('sdk-harness') }"
            aria-hidden="true"
          >
            <span class="core-handoff">
              <svg
                width="14"
                height="14"
                viewBox="0 0 24 24"
                fill="none"
                stroke="currentColor"
                stroke-width="2"
                stroke-linecap="round"
                stroke-linejoin="round"
              >
                <path d="M12 4v15m-5-5l5 5 5-5" />
              </svg>
            </span>
          </div>

          <!-- Row 02: Node harness -->
          <div
            class="core-row"
            :class="{ 'is-active': isNodeActive('harness') }"
            @click="selectNode('harness')"
          >
            <button
              type="button"
              class="row-trigger"
              @click.stop="selectNode('harness')"
            >
              <span class="row-heading">
                <span class="row-num">02</span>
                <span class="node-title">{{ zh ? "生产级执行框架" : "Production Execution Harness" }}</span>
              </span>
              <span class="row-tagline">
                {{ zh ? "驱动执行、检查点、引导与隔离" : "Run, checkpoint, steer & isolate" }}
              </span>
            </button>

            <nav class="row-links" :aria-label="zh ? '执行框架指南' : 'Execution Harness guides'">
              <a
                v-for="link in harnessLinks"
                :key="link.slug"
                class="guide-pill"
                :href="guideBase + link.slug"
                @click.stop
              >
                <svg
                  width="15"
                  height="15"
                  viewBox="0 0 24 24"
                  fill="none"
                  stroke="currentColor"
                  stroke-width="1.75"
                  stroke-linecap="round"
                  stroke-linejoin="round"
                  aria-hidden="true"
                >
                  <path :d="link.icon" />
                </svg>
                <span>{{ link.label }}</span>
              </a>
            </nav>
          </div>
        </div>

        <!-- Tier 3 + SVG Signal Bridge 2 (44px tall, aligned with the 2 downstream cards) -->
        <div class="tier-downstream">
          <!-- Column 1: Bridge wire + Node external -->
          <div class="downstream-col">
            <div
              class="bridge-lane lane-left"
              :class="{ 'is-lit': isExternalWireActive }"
              aria-hidden="true"
            >
              <svg class="wire-svg" width="18" height="44" viewBox="0 0 18 44" fill="none">
                <circle v-if="!isExternalDuplex" class="wire-dot" cx="9" cy="2" r="2" />
                <line
                  class="wire-track"
                  x1="9"
                  :y1="isExternalDuplex ? 3 : 2"
                  x2="9"
                  y2="41"
                />
                <line
                  v-if="isExternalWireActive"
                  class="wire-pulse"
                  :class="isExternalDuplex ? 'pulse-duplex' : 'pulse-down'"
                  x1="9"
                  y1="3"
                  x2="9"
                  y2="40"
                />
                <path
                  v-if="isExternalDuplex"
                  class="wire-head"
                  d="M4.5 7.5L9 2.5L13.5 7.5"
                />
                <path class="wire-head" d="M4.5 36.5L9 41.5L13.5 36.5" />
              </svg>
              <div class="wire-caption">
                <span class="wire-label">{{ zh ? "模型与环境" : "Models & runtimes" }}</span>
              </div>
            </div>

            <div
              class="arch-node node-external"
              :class="{ 'is-active': isNodeActive('external') }"
              role="button"
              tabindex="0"
              @click="selectNode('external')"
              @keydown.enter.prevent="selectNode('external')"
              @keydown.space.prevent="selectNode('external')"
            >
              <h3 class="node-title">{{ zh ? "外部模型与运行环境" : "External models & runtimes" }}</h3>
              <p class="downstream-line">OpenAI · Anthropic · Google · Realtime</p>
              <p class="downstream-line">DirectLocal · Docker · E2B · Envd · CDP · MCP</p>
            </div>
          </div>

          <!-- Column 2: Dashed Bridge wire + Node agui -->
          <div class="downstream-col downstream-col-optional">
            <div
              class="bridge-lane lane-right lane-steel"
              :class="{ 'is-lit': hasWire('agui') }"
              aria-hidden="true"
            >
              <svg class="wire-svg" width="18" height="44" viewBox="0 0 18 44" fill="none">
                <circle class="wire-dot" cx="9" cy="2" r="2" />
                <line class="wire-track wire-dashed" x1="9" y1="3" x2="9" y2="41" />
                <line v-if="hasWire('agui')" class="wire-pulse pulse-down" x1="9" y1="3" x2="9" y2="40" />
                <path class="wire-head" d="M4.5 36.5L9 41.5L13.5 36.5" />
              </svg>
              <div class="wire-caption">
                <span class="wire-label">
                  <span class="mobile-origin">{{ zh ? "核心 ⇢ " : "Core ⇢ " }}</span>{{ zh ? "可选事件流" : "Optional stream" }}
                </span>
              </div>
            </div>

            <div
              class="arch-node node-agui"
              :class="{ 'is-active': isNodeActive('agui') }"
              role="button"
              tabindex="0"
              @click="selectNode('agui')"
              @keydown.enter.prevent="selectNode('agui')"
              @keydown.space.prevent="selectNode('agui')"
            >
              <div class="agui-head">
                <h3 class="node-title">{{ zh ? "可选 AG-UI 1.0 展示层" : "Optional AG-UI 1.0 display" }}</h3>
                <code class="agui-crate">owlagent-stream-protocol</code>
              </div>
              <p class="downstream-line">
                {{
                  zh
                    ? "按受众筛选事件，复用封存页恢复 DisplayFold"
                    : "Audience-filtered events & sealed-page DisplayFold"
                }}
              </p>
            </div>
          </div>
        </div>
      </div>

      <!-- 3. Bottom Oscilloscope Readout Bar -->
      <div class="readout-bar">
        <div
          class="step-pills"
          role="group"
          :aria-label="zh ? '追踪步骤' : 'Trace steps'"
          @keydown="navigateSteps"
        >
          <button
            v-for="(step, i) in currentScenario.steps"
            :id="`trace-step-${i}`"
            :key="step.code"
            type="button"
            class="step-pill"
            :class="{
              'is-active': stepIndex === i,
              'is-steel': stepIndex === i && step.tone === 'steel',
            }"
            :aria-current="stepIndex === i ? 'step' : undefined"
            :aria-label="
              zh
                ? `步骤 ${step.code}：${step.badge}`
                : `Step ${step.code}: ${step.badge}`
            "
            @click="selectStep(i)"
          >
            {{ step.code }}
          </button>
        </div>

        <div
          class="readout-copy"
          :aria-live="autoPlay ? 'off' : 'polite'"
          aria-atomic="true"
        >
          <code
            class="readout-badge"
            :class="{ 'is-steel': currentStep.tone === 'steel' }"
          >{{ currentStep.badge }}</code>
          <p class="readout-text">{{ currentStep.summary }}</p>
        </div>
      </div>
    </div>
  </div>
</template>

<style scoped>
.architecture {
  margin-bottom: 26px;
  border: 1px solid var(--vp-c-divider);
  border-top: 2px solid var(--vp-c-text-1);
  background: var(--vp-c-bg-alt);
}

/* 1. Top Control Bar (.trace-bar) */
.architecture .trace-bar {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 12px;
  min-height: 46px;
  padding: 0 18px;
  background: var(--vp-c-bg);
  border-bottom: 1px solid var(--vp-c-divider);
}

.architecture .trace-left {
  display: flex;
  align-items: center;
  gap: 6px;
  min-width: 0;
  flex-wrap: wrap;
}

.architecture .trace-prefix {
  margin-right: 6px;
  color: var(--vp-c-brand-1);
  font: 600 12px/1 var(--vp-font-family-mono);
  letter-spacing: 0.06em;
  white-space: nowrap;
}

.architecture .trace-tabs {
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 2px;
}

/* High specificity to cleanly override .oa-home [role=tab] rules in home.css */
.architecture .trace-bar .trace-tab {
  flex: none;
  display: inline-flex;
  align-items: center;
  gap: 6px;
  min-height: 46px;
  padding: 0 12px;
  border: 0;
  border-bottom: 2px solid transparent;
  background: transparent;
  box-shadow: none;
  color: var(--vp-c-text-2);
  font: 600 13px/1.25 var(--vp-font-family-base);
  white-space: nowrap;
  cursor: pointer;
}

.architecture .trace-bar .trace-tab + .trace-tab {
  border-left: 0;
}

.architecture .trace-bar .trace-tab svg {
  flex: none;
  color: var(--vp-c-text-3);
}

.architecture .trace-bar .trace-tab:hover {
  background: var(--vp-c-bg-alt);
  color: var(--vp-c-text-1);
}

.architecture .trace-bar .trace-tab:hover svg {
  color: var(--vp-c-brand-1);
}

.architecture .trace-bar .trace-tab[aria-selected="true"] {
  background: transparent;
  color: var(--vp-c-text-1);
  border-bottom-color: var(--vp-c-brand-1);
  box-shadow: none;
}

.architecture .trace-bar .trace-tab[aria-selected="true"] svg {
  color: var(--vp-c-brand-1);
}

.architecture .trace-auto {
  flex: none;
  display: inline-flex;
  align-items: center;
  gap: 5px;
  min-height: 30px;
  padding: 0 9px;
  border: 0;
  border-radius: var(--oa-radius-sm);
  background: transparent;
  color: var(--vp-c-text-3);
  font: 600 11.5px/1 var(--vp-font-family-mono);
  letter-spacing: 0.04em;
  text-transform: uppercase;
  cursor: pointer;
}

.architecture .trace-auto:hover {
  background: var(--vp-c-bg-alt);
  color: var(--vp-c-text-1);
}

.architecture .trace-auto[aria-pressed="true"] {
  background: var(--vp-c-brand-soft);
  color: var(--vp-c-brand-1);
}

/* 2. Middle Canvas (.schematic) */
.schematic {
  padding: clamp(18px, 2.4vw, 28px);
  background: var(--vp-c-bg-alt);
}

.arch-node {
  background: var(--vp-c-bg);
  border: 1px solid var(--vp-c-divider);
  border-radius: var(--oa-radius-sm);
  opacity: 0.58;
  cursor: pointer;
}

.arch-node:hover,
.arch-node:focus-visible {
  opacity: 1;
  border-color: var(--vp-c-border);
}

.arch-node.is-active {
  opacity: 1;
  border-color: var(--vp-c-brand-1);
  box-shadow: inset 3px 0 0 var(--vp-c-brand-1);
}

.node-title {
  margin: 0;
  font-size: 16.5px;
  font-weight: 650;
  line-height: 1.3;
  letter-spacing: -0.01em;
  color: var(--vp-c-text-1);
}

.node-tagline {
  margin: 0;
  font-size: 13.5px;
  line-height: 1.45;
  color: var(--vp-c-text-2);
}

/* Tier 1: Host applications */
.tier-host {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  justify-content: space-between;
  gap: 10px 24px;
  padding: 15px 20px;
}

.host-main {
  display: flex;
  flex-wrap: wrap;
  align-items: baseline;
  gap: 4px 14px;
}

.host-kinds {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 6px 16px;
  margin: 0;
  padding: 0;
  list-style: none;
}

.host-kind {
  display: inline-flex;
  align-items: center;
  gap: 5px;
  font-size: 12.5px;
  font-weight: 500;
  line-height: 1.35;
  color: var(--vp-c-text-3);
  white-space: nowrap;
}

.host-kind svg {
  flex: none;
  color: var(--vp-c-text-3);
}

.tier-host.is-active .host-kind {
  color: var(--vp-c-text-2);
}

.tier-host.is-active .host-kind svg {
  color: var(--vp-c-brand-1);
}

/* SVG Signal Bridges (44px tall, aligned vertical plumb lines at ~24% & ~76%) */
.signal-bridge {
  display: grid;
  grid-template-columns: repeat(2, minmax(0, 1fr));
  gap: 0 18px;
  height: 44px;
}

.bridge-lane {
  display: flex;
  align-items: center;
  gap: 9px;
  height: 44px;
  min-width: 0;
  color: var(--vp-c-border);
}

.lane-left {
  padding-left: 44%;
}

.lane-right {
  padding-left: 47%;
}

.wire-svg {
  flex: none;
  display: block;
  height: 44px;
}

.wire-dot {
  fill: currentColor;
  opacity: 0.45;
}

.wire-track {
  stroke: currentColor;
  stroke-width: 1.5;
  opacity: 0.5;
}

.wire-dashed {
  stroke-dasharray: 3.5 3;
}

.wire-head {
  stroke: currentColor;
  stroke-width: 1.5;
  stroke-linecap: round;
  stroke-linejoin: round;
  opacity: 0.55;
}

.wire-caption {
  display: flex;
  flex-wrap: wrap;
  align-items: baseline;
  gap: 1px 7px;
  min-width: 0;
}

.wire-label {
  font-size: 12.5px;
  font-weight: 550;
  line-height: 1.25;
  color: var(--vp-c-text-3);
}

.mobile-origin {
  display: none;
}

.wire-code {
  padding: 0;
  border: 0;
  background: transparent;
  font: 500 11.5px/1.25 var(--vp-font-family-mono);
  color: var(--vp-c-text-3);
}

.bridge-lane.is-lit {
  color: var(--vp-c-brand-1);
}

.bridge-lane.lane-steel.is-lit {
  color: var(--oa-steel);
}

.bridge-lane.is-lit .wire-dot,
.bridge-lane.is-lit .wire-track,
.bridge-lane.is-lit .wire-head {
  opacity: 1;
}

.bridge-lane.is-lit .wire-track,
.bridge-lane.is-lit .wire-head {
  stroke-width: 1.85;
}

.bridge-lane.is-lit .wire-label {
  color: var(--vp-c-brand-1);
  font-weight: 650;
}

.bridge-lane.lane-steel.is-lit .wire-label {
  color: var(--oa-steel);
}

.bridge-lane.is-lit .wire-code {
  color: var(--vp-c-text-1);
}

.wire-pulse {
  stroke: currentColor;
  stroke-width: 2.8;
  stroke-linecap: round;
  stroke-dasharray: 8 36;
}

.pulse-down {
  animation: oa-wire-down 1.15s linear infinite;
}

.pulse-up {
  animation: oa-wire-up 1.15s linear infinite;
}

.pulse-duplex {
  stroke-dasharray: 6 16;
  animation: oa-wire-duplex 1.4s ease-in-out infinite alternate;
}

@keyframes oa-wire-down {
  from {
    stroke-dashoffset: 44;
  }
  to {
    stroke-dashoffset: 0;
  }
}

@keyframes oa-wire-up {
  from {
    stroke-dashoffset: 0;
  }
  to {
    stroke-dashoffset: 44;
  }
}

@keyframes oa-wire-duplex {
  from {
    stroke-dashoffset: 22;
  }
  to {
    stroke-dashoffset: -22;
  }
}

/* Tier 2: In-process Rust Core */
.tier-core {
  border: 1px solid color-mix(in srgb, var(--vp-c-brand-1) 52%, var(--vp-c-border));
  border-radius: var(--oa-radius-sm);
  background: var(--vp-c-bg);
  overflow: hidden;
}

.core-header {
  padding: 6px 20px;
  background: var(--vp-c-brand-soft);
  border-bottom: 1px solid color-mix(in srgb, var(--vp-c-brand-1) 20%, var(--vp-c-divider));
  color: var(--vp-c-brand-1);
  font: 600 12px/1.4 var(--vp-font-family-mono);
  letter-spacing: 0.055em;
}

.core-row {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  justify-content: space-between;
  gap: 12px 20px;
  padding: 17px 20px;
  background: var(--vp-c-bg);
  opacity: 0.58;
  cursor: pointer;
}

.core-row:hover,
.core-row:focus-within {
  opacity: 1;
}

.core-row.is-active {
  opacity: 1;
  box-shadow: inset 3px 0 0 var(--vp-c-brand-1);
  background: color-mix(in srgb, var(--vp-c-brand-soft) 20%, var(--vp-c-bg));
}

.row-trigger {
  display: flex;
  flex-direction: column;
  align-items: flex-start;
  gap: 2px;
  padding: 0;
  border: 0;
  background: transparent;
  text-align: start;
  cursor: pointer;
}

.row-heading {
  display: inline-flex;
  align-items: baseline;
  gap: 10px;
}

.row-num {
  color: var(--vp-c-brand-1);
  font: 600 12.5px/1 var(--vp-font-family-mono);
  font-variant-numeric: tabular-nums;
}

.row-tagline {
  padding-left: 25px;
  font-size: 13.5px;
  line-height: 1.45;
  color: var(--vp-c-text-2);
}

.row-links {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 4px;
}

.guide-pill {
  display: inline-flex;
  align-items: center;
  gap: 6px;
  padding: 5px 10px;
  border-radius: var(--oa-radius-sm);
  background: transparent;
  color: var(--vp-c-text-2);
  font-size: 13px;
  font-weight: 550;
  line-height: 1.3;
  text-decoration: none;
  white-space: nowrap;
}

.guide-pill svg {
  flex: none;
  color: var(--vp-c-brand-1);
  opacity: 0.82;
}

.guide-pill:hover {
  background: var(--vp-c-brand-soft);
  color: var(--vp-c-brand-1);
  text-decoration: none;
}

.guide-pill:hover svg {
  opacity: 1;
}

/* Internal Core Divider + Centered Downward Handoff Chevron */
.core-divider {
  position: relative;
  z-index: 1;
  display: flex;
  align-items: center;
  gap: 8px;
  height: 0;
}

.core-divider::before,
.core-divider::after {
  content: "";
  flex: 1;
  height: 1px;
  background: var(--vp-c-divider);
}

.core-handoff {
  display: inline-flex;
  align-items: center;
  justify-content: center;
  color: var(--vp-c-text-3);
  opacity: 0.65;
}

.core-divider.is-lit::before,
.core-divider.is-lit::after {
  background: color-mix(in srgb, var(--vp-c-brand-1) 52%, var(--vp-c-divider));
}

.core-divider.is-lit .core-handoff {
  color: var(--vp-c-brand-1);
  opacity: 1;
}

.core-divider.is-lit .core-handoff svg {
  animation: oa-handoff-nudge 1.15s ease-in-out infinite;
}

@keyframes oa-handoff-nudge {
  0%,
  100% {
    transform: translateY(-1px);
  }
  50% {
    transform: translateY(2px);
  }
}

/* Tier 3: Downstream Targets */
.tier-downstream {
  display: grid;
  grid-template-columns: repeat(2, minmax(0, 1fr));
  gap: 0 18px;
}

.downstream-col {
  display: flex;
  flex-direction: column;
  min-width: 0;
}

.node-external,
.node-agui {
  flex: 1;
  display: flex;
  flex-direction: column;
  justify-content: center;
  gap: 5px;
  padding: 15px 20px;
}

.node-agui {
  border: 1.5px dashed color-mix(in srgb, var(--oa-steel) 50%, var(--vp-c-divider));
}

.node-agui:hover,
.node-agui:focus-visible {
  border-color: var(--oa-steel);
}

.node-agui.is-active {
  border-color: var(--oa-steel);
  box-shadow: inset 3px 0 0 var(--oa-steel);
  background: color-mix(in srgb, var(--oa-steel-soft) 32%, var(--vp-c-bg));
}

.agui-head {
  display: flex;
  flex-wrap: wrap;
  align-items: baseline;
  justify-content: space-between;
  gap: 4px 12px;
}

.agui-crate {
  padding: 0;
  border: 0;
  background: transparent;
  color: var(--oa-steel);
  font: 500 12px/1.4 var(--vp-font-family-mono);
}

.downstream-line {
  margin: 0;
  font-size: 13.5px;
  line-height: 1.48;
  color: var(--vp-c-text-2);
}

/* 3. Bottom Oscilloscope Readout Bar (.readout-bar) */
.readout-bar {
  display: flex;
  align-items: center;
  gap: 16px;
  min-height: 54px;
  padding: 10px 18px;
  background: var(--vp-c-bg);
  border-top: 1px solid var(--vp-c-divider);
}

.step-pills {
  flex: none;
  display: inline-flex;
  align-items: center;
  gap: 4px;
}

.step-pill {
  display: inline-flex;
  align-items: center;
  justify-content: center;
  min-width: 32px;
  height: 28px;
  padding: 0 7px;
  border: 0;
  border-radius: var(--oa-radius-sm);
  background: transparent;
  color: var(--vp-c-text-3);
  font: 600 12px/1 var(--vp-font-family-mono);
  font-variant-numeric: tabular-nums;
  cursor: pointer;
}

.step-pill:hover {
  background: var(--vp-c-bg-alt);
  color: var(--vp-c-text-1);
}

.step-pill.is-active {
  background: var(--vp-c-brand-soft);
  color: var(--vp-c-brand-1);
  box-shadow: inset 0 -2px 0 var(--vp-c-brand-1);
}

.step-pill.is-active.is-steel {
  background: var(--oa-steel-soft);
  color: var(--oa-steel);
  box-shadow: inset 0 -2px 0 var(--oa-steel);
}

.readout-copy {
  display: flex;
  flex-wrap: wrap;
  align-items: baseline;
  gap: 4px 12px;
  min-width: 0;
}

.readout-badge {
  flex: none;
  padding: 2px 7px;
  border: 0;
  border-radius: var(--oa-radius-sm);
  background: var(--vp-c-bg-alt);
  color: var(--vp-c-brand-1);
  font: 600 12.5px/1.45 var(--vp-font-family-mono);
  white-space: nowrap;
}

.readout-badge.is-steel {
  color: var(--oa-steel);
}

.readout-text {
  margin: 0;
  font-size: 14px;
  line-height: 1.5;
  color: var(--vp-c-text-1);
}

.architecture :is(.trace-tab, .trace-auto, .arch-node, .row-trigger, .guide-pill, .step-pill):focus-visible {
  outline: 2px solid var(--vp-c-brand-1);
  outline-offset: -2px;
}

@media (prefers-reduced-motion: reduce) {
  .wire-pulse {
    animation: none;
    display: none;
  }
  .core-divider.is-lit .core-handoff svg {
    animation: none;
  }
}

@media (forced-colors: active) {
  .architecture .trace-bar .trace-tab[aria-selected="true"],
  .step-pill.is-active {
    border-bottom: 2px solid Highlight;
  }
  .arch-node.is-active,
  .core-row.is-active {
    outline: 2px solid Highlight;
  }
}

@media (max-width: 1080px) {
  .lane-left {
    padding-left: 24%;
  }
  .lane-right {
    padding-left: 26%;
  }
  .readout-bar {
    min-height: 68px;
  }
}

@media (max-width: 959px) {
  .architecture .trace-bar {
    padding: 6px 14px;
    align-items: flex-start;
  }
  .architecture .trace-bar .trace-tab {
    min-height: 38px;
    padding: 0 9px;
    font-size: 12.5px;
  }
  .architecture .trace-auto {
    margin-top: 4px;
  }
  .lane-left,
  .lane-right {
    padding-left: 14px;
  }
  .readout-bar {
    align-items: flex-start;
    flex-direction: column;
    gap: 8px;
    min-height: 88px;
    padding: 12px 16px;
  }
}

@media (max-width: 719px) {
  .architecture .trace-bar {
    position: relative;
    flex-direction: column;
    align-items: stretch;
    gap: 4px;
    padding: 8px 12px 6px;
  }
  .architecture .trace-left {
    flex-direction: column;
    align-items: stretch;
    gap: 4px;
  }
  .architecture .trace-prefix {
    line-height: 24px;
  }
  .architecture .trace-auto {
    position: absolute;
    top: 6px;
    right: 10px;
    margin-top: 0;
    min-height: 26px;
  }
  .architecture .trace-tabs {
    display: grid;
    grid-template-columns: repeat(2, minmax(0, 1fr));
    gap: 2px 6px;
  }
  .architecture .trace-bar .trace-tab {
    justify-content: flex-start;
    min-height: 34px;
    padding: 0 6px;
    font-size: 12px;
  }
  .schematic {
    padding: 14px;
  }
  .tier-host,
  .core-row,
  .node-external,
  .node-agui {
    padding: 13px 14px;
  }
  .core-header {
    padding: 6px 14px;
    font-size: 11px;
  }
  .row-tagline {
    padding-left: 0;
  }
  .row-links {
    margin-left: -6px;
  }
  .guide-pill {
    padding: 4px 7px;
    font-size: 12.5px;
  }
  .signal-bridge {
    gap: 0 8px;
  }
  .lane-left,
  .lane-right {
    padding-left: 6px;
    gap: 6px;
  }
  .wire-label {
    font-size: 11.5px;
  }
  .wire-code {
    font-size: 10.5px;
  }
  .tier-downstream {
    grid-template-columns: minmax(0, 1fr);
  }
  .downstream-col-optional {
    margin-top: 4px;
  }
  .mobile-origin {
    display: inline;
  }
  .readout-bar {
    min-height: 106px;
    padding: 12px 14px;
  }
  .readout-badge {
    white-space: normal;
    overflow-wrap: anywhere;
  }
  .readout-text {
    font-size: 13.5px;
  }
}
</style>
