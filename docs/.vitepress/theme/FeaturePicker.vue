<script setup lang="ts">
import { computed, ref } from "vue";
import CopyButton from "./CopyButton.vue";

const { zh } = defineProps<{ zh: boolean }>();
const presets = [
  {
    name: zh ? "最小核心" : "Minimal Core",
    features: [],
    host: zh ? "运行身份、模型和权限检查" : "Run identity, model, and permission check",
  },
  {
    name: zh ? "在线服务" : "Hosted UI",
    features: ["stream-protocol"],
    host: zh ? "模型、检查点存储和事件日志" : "Model, checkpoint store and event journal",
  },
  {
    name: zh ? "多挂载与浏览器" : "Multi-Mount & Browser",
    features: ["browser", "envd-client"],
    host: zh ? "挂载目录、浏览器授权和 Envd 会话" : "Mount catalog, browser grants, and Envd session",
  },
  {
    name: zh ? "完整运行时" : "Full Runtime",
    features: ["full"],
    host: zh ? "各项集成的凭据、授权和后端" : "Credentials, grants, and backends for each integration",
  },
];
const selected = ref(0);
const prices = ref(false);
const refresh = ref(false);
const testing = ref(false);
const features = computed(() => {
  const list = [...presets[selected.value].features];
  if (refresh.value) list.push("prices-refresh");
  else if (prices.value) list.push("prices");
  if (testing.value) list.push("testing");
  return list;
});
const toml = computed(() => {
  const names = features.value.map(name => `"${name}"`).join(", ");
  const options = names ? `\nfeatures = [${names}]` : "";
  return `[dependencies.owlagent]\nversion = "0.4"\ndefault-features = false${options}`;
});

function fullExample() {
  selected.value = 3;
  prices.value = testing.value = true;
  refresh.value = false;
}
</script>

<template>
  <section id="features" class="band">
    <p class="eyebrow">04 // CARGO.TOML</p>
    <h2>{{ zh ? '选择要编译的功能' : 'Choose your features' }}</h2>
    <div class="picker">
      <div>
        <fieldset>
          <legend>{{ zh ? '运行场景' : 'Runtime preset' }}</legend>
          <div class="presets">
            <label v-for="(preset, i) in presets" :key="preset.name" :class="{ chosen: selected === i }">
              <input v-model="selected" type="radio" name="runtime" :value="i" />{{ preset.name }}
            </label>
          </div>
        </fieldset>
        <fieldset class="extras">
          <legend>{{ zh ? '独立选项' : 'Add-ons' }}</legend>
          <label><input type="checkbox" :disabled="refresh" :checked="refresh || prices" @change="prices = !prices" />{{ zh ? '离线价格' : 'Offline prices' }}</label>
          <label><input v-model="refresh" type="checkbox" />{{ zh ? 'HTTP 刷新（含离线价格）' : 'HTTP refresh (includes offline prices)' }}</label>
          <label><input v-model="testing" type="checkbox" />{{ zh ? '确定性测试' : 'Deterministic testing' }}</label>
        </fieldset>
        <button class="example-link" type="button" @click="fullExample">{{ zh ? '套用完整运行时 + 离线价格与测试' : 'Apply Full + Prices & Testing' }} →</button>
      </div>
      <div>
        <div class="code-panel">
          <div class="bar">
            <strong>Cargo.toml</strong>
            <CopyButton :zh="zh" :text="toml" :label="zh ? '复制 TOML' : 'Copy TOML'" />
          </div>
          <pre tabindex="0"><code>{{ toml }}</code></pre>
        </div>
        <div class="details" aria-live="polite" aria-atomic="true">
          <div>
            <h3>{{ zh ? '编译后可用' : 'Compiled in' }}</h3>
            <ul>
              <li>{{ zh ? '模型、工具、本地挂载和检查点接口' : 'Models, tools, local mounts, and checkpoint APIs' }}</li>
              <li v-if="selected === 1">AG-UI 1.0 + DisplayFold</li>
              <li v-if="selected === 2">{{ zh ? 'CDP 浏览器与 EIP v1 客户端' : 'CDP browser and EIP v1 client' }}</li>
              <li v-if="selected === 3">{{ zh ? '全部 12 项运行时集成' : 'All 12 runtime integrations' }}</li>
              <li v-if="prices || refresh">{{ zh ? '内置价格目录' : 'Bundled catalog' }}{{ refresh ? ' + PriceCache' : '' }}</li>
              <li v-if="testing">TestHost + TestModel</li>
            </ul>
          </div>
          <div>
            <h3>{{ zh ? '由宿主提供' : 'Your host provides' }}</h3>
            <ul>
              <li>{{ presets[selected].host }}</li>
              <li v-if="prices || refresh">{{ zh ? '价格版本与计价策略' : 'Catalog revision and cost policy' }}</li>
              <li v-if="refresh">{{ zh ? '刷新计划和网络策略' : 'Refresh schedule and network policy' }}</li>
              <li v-if="testing">{{ zh ? '测试输入与预期结果' : 'Test inputs and expectations' }}</li>
            </ul>
          </div>
        </div>
        <a :href="zh ? '/zh/guide/features' : '/guide/features'">{{ zh ? '查看完整功能矩阵' : 'See the feature matrix' }} →</a>
      </div>
    </div>
  </section>
</template>
