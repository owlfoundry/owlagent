<script setup lang="ts">
const { zh } = defineProps<{ zh: boolean }>();
const layers = [
  {
    title: zh ? "类型化 Agent SDK" : "Typed Agent SDK",
    crates: "Agent<D, O> · Toolset · Capability",
    lines: zh ? [
      "组合类型化 Agent · 结构化输出",
      "能力与工具集 · 离线测试",
      "多供应商传输 · 估价与宿主精确费率",
    ] : [
      "Typed Agent composition · Structured output",
      "Capabilities & toolsets · Offline tests",
      "Provider transports · Estimates & exact rates",
    ],
  },
  {
    title: zh ? "生产级执行框架" : "Production Execution Harness",
    crates: "RunBindings · BoundarySink",
    lines: zh ? [
      "运行生命周期与检查点 · 严格即时引导",
      "多挂载沙箱 · CDP 浏览器",
      "原子级计算机操作 · 实时桌面",
      "MCP · CodeAct · 子智能体 · ACP · OTel",
    ] : [
      "Run lifecycle & checkpoints · Browser CDP",
      "Strict Immediate Steering · Live Desktop",
      "Multi-mount sandboxes · Atomic Computer Use",
      "MCP · CodeAct · Subagents · ACP · OTel",
    ],
  },
];
</script>

<template>
  <div class="architecture">
    <svg v-for="compact in [false, true]" :key="String(compact)" role="img"
      :class="compact ? 'compact' : 'wide'" :viewBox="compact ? '0 0 350 846' : '0 0 1120 614'">
      <title>{{ zh ? 'OwlAgent 进程内架构与宿主边界' : 'OwlAgent in-process architecture and host boundaries' }}</title>
      <desc>{{ zh ? '宿主绑定资源。SDK 定义行为，执行框架调用模型和工具，宿主提交检查点。可选的 AG-UI 展示层按受众恢复视图。' : 'The host scopes access. The SDK defines behavior, the harness calls models and tools, and the host commits checkpoints. An optional AG-UI display restores each audience’s view.' }}</desc>

      <rect x="1" y="1" :width="compact ? 348 : 1118" :height="compact ? 106 : 90" rx="2" />
      <text class="heading" :x="compact ? 18 : 30" :y="compact ? 29 : 39">{{ zh ? '宿主应用' : 'Host applications' }}</text>
      <text :x="compact ? 18 : 30" :y="compact ? 92 : 67">{{ zh ? '身份 · 权限 · 持久化存储 · 用户界面' : 'Identity · Permissions · Durable storage · UI' }}</text>
      <text class="accent" :x="compact ? 18 : 1090" :y="compact ? 50 : 52" :text-anchor="compact ? 'start' : 'end'">
        {{ zh ? '服务 · CLI/TUI · 桌面助手' : 'Services · CLI/TUI · Desktop' }}<tspan :x="compact ? 18 : undefined" :dy="compact ? 19 : 0">{{ compact ? '' : ' · ' }}OwlSpace Hosted Flow</tspan>
      </text>

      <g :transform="compact ? 'translate(0 107)' : 'translate(0 91)'" class="accent">
        <path :d="compact ? 'M18 1v64m-5 -6 5 6 5 -6 M332 68V4m-5 6 5 -6 5 6' : 'M152 1v56m-6 -7 6 7 6 -7 M968 60V4m-6 7 6 -7 6 7'" />
        <text :x="compact ? 32 : 172" :y="compact ? 23 : 36">{{ zh ? '按授权范围绑定资源' : 'Scoped bindings' }}</text>
        <text :x="compact ? 318 : 948" :y="compact ? 52 : 36" text-anchor="end">{{ zh ? '候选检查点 → 宿主提交' : 'Checkpoint candidate → Host commit' }}</text>
      </g>

      <g :transform="compact ? 'translate(0 176)' : 'translate(0 152)'">
        <rect class="core" x="1" :width="compact ? 348 : 1118" :height="compact ? 386 : 294" rx="2" />
        <rect class="beam" x="1.5" y="1.5" :width="compact ? 347 : 1117" height="32" rx="0" />
        <path class="rule" :d="compact ? 'M1.5 33.5H348.5' : 'M1.5 33.5H1118.5'" />
        <text class="accent mono" :x="compact ? 18 : 30" y="22">{{ zh ? 'OWLAGENT // 进程内 RUST 核心' : 'OWLAGENT // IN-PROCESS RUST CORE' }}</text>
        <g v-for="(layer, i) in layers" :key="layer.title"
          :transform="`translate(0 ${compact ? 42 + i * 153 : 49 + i * 109})`">
          <path v-if="i" class="rule" :d="compact ? 'M18 0H332' : 'M30 0H1090'" />
          <text class="accent mono" :x="compact ? 18 : 30" :y="compact ? 28 : 47 + i * 13">0{{ i + 1 }}</text>
          <text class="heading" :x="compact ? 46 : 72" :y="compact ? 28 : 47 + i * 13">{{ layer.title }}</text>
          <text class="mono" :x="compact ? 18 : 72" :y="compact ? 52 : 76 + i * 13">{{ layer.crates }}</text>
          <text v-for="(line, j) in layer.lines" :key="line"
            :x="compact ? 18 : 478" :y="(compact ? 81 : 35) + j * 24">{{ line }}</text>
        </g>
      </g>

      <g :transform="compact ? 'translate(0 562)' : 'translate(0 446)'">
        <path :d="compact ? 'M164 0v31m-5 -6 5 6 5 -6' : 'M308 0v44m-6 -7 6 7 6 -7'" />
        <path class="optional" :d="compact ? 'M338 0v217h-15' : 'M888 0v44'" />
        <path class="arrow" :d="compact ? 'M329 212l-6 5 6 5' : 'M882 37l6 7 6 -7'" />
        <g :transform="compact ? 'translate(1 35)' : 'translate(1 48)'">
          <rect :width="compact ? 318 : 620" :height="compact ? 106 : 119" rx="2" />
          <text class="heading" :x="compact ? 17 : 29" y="32">{{ zh ? '外部模型与运行环境' : 'External models & runtimes' }}</text>
          <text :x="compact ? 17 : 29" y="61">OpenAI · Anthropic · Google · Realtime</text>
          <text :x="compact ? 17 : 29" y="86">{{ zh ? '本地 · Docker · E2B · Envd EIP · CDP · MCP' : 'Local · Docker · E2B · Envd EIP · CDP · MCP' }}</text>
        </g>
        <g :transform="compact ? 'translate(1 157)' : 'translate(649 48)'">
          <rect class="optional" :width="compact ? 318 : 470" :height="compact ? 126 : 119" rx="2" />
          <text class="heading" :x="compact ? 17 : 29" y="32">{{ zh ? '可选 AG-UI 1.0 展示层' : 'Optional AG-UI 1.0 display' }}</text>
          <text class="mono" :x="compact ? 17 : 29" y="58">stream-protocol</text>
          <text :x="compact ? 17 : 29" :y="compact ? 83 : 91">{{ zh ? '按受众筛选事件' : 'Audience-filtered events' }}<tspan :x="compact ? 17 : undefined" :dy="compact ? 23 : 0">{{ compact ? '' : ' · ' }}{{ zh ? '可恢复的 DisplayFold' : 'Resumable DisplayFold' }}</tspan></text>
        </g>
      </g>
    </svg>
  </div>
</template>

<style scoped>
.architecture {
  margin-bottom: 28px;
  padding: clamp(10px, 2vw, 28px);
  border: 1px solid var(--vp-c-divider);
  border-top: 2px solid var(--vp-c-text-1);
  background: var(--vp-c-bg-alt);
}
svg { display: block; width: 100%; font-size: 17px; fill: var(--vp-c-text-2); }
rect, path { stroke-width: 1.5; stroke-linejoin: miter; vector-effect: non-scaling-stroke; }
rect { fill: var(--vp-c-bg); stroke: var(--vp-c-border); }
.core { stroke: var(--vp-c-brand-1); }
.beam { fill: var(--vp-c-brand-soft); stroke: none; }
path { fill: none; stroke: var(--vp-c-brand-1); }
.rule { stroke: var(--vp-c-divider); stroke-width: 1; }
.optional { stroke: var(--oa-steel); stroke-dasharray: 5 3; }
.arrow { stroke: var(--oa-steel); }
.heading { fill: var(--vp-c-text-1); font-size: 22px; font-weight: 650; }
.mono { font: 15px var(--vp-font-family-mono); }
.accent { fill: var(--vp-c-brand-1); font-weight: 600; }
.compact { display: none; max-width: 440px; margin-inline: auto; font-size: 13px; }
.compact .heading { font-size: 17px; }
.compact .mono { font-size: 13px; }
@media (max-width: 959px) {
  .wide { display: none; }
  .compact { display: block; }
}
</style>
