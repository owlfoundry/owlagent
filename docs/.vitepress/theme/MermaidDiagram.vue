<script setup lang="ts">
import { useData } from "vitepress";
import { computed, onMounted, ref, useId, watch } from "vue";

import { renderMermaid } from "./mermaid";

const props = defineProps<{ encoded: string }>();
const id = `owlagent-mermaid-${useId()}`;
const { lang, isDark } = useData();
const chinese = computed(() => lang.value.startsWith("zh"));
const svg = ref("");
const failed = ref(false);

onMounted(() => {
  watch(isDark, async (dark, _, onCleanup) => {
    let current = true;
    onCleanup(() => { current = false; });
    try {
      const rendered = await renderMermaid(id, decodeURIComponent(props.encoded), dark);
      if (current) svg.value = rendered;
    } catch {
      if (current) failed.value = true;
    }
  }, { immediate: true });
});
</script>

<template>
  <div
    class="owlagent-mermaid"
    role="img"
    :aria-label="chinese ? '架构图' : 'Architecture diagram'"
    :aria-busy="!svg && !failed"
  >
    <div v-if="svg" v-html="svg"></div>
    <span v-else-if="failed">{{ chinese ? '无法渲染架构图。' : 'Diagram could not be rendered.' }}</span>
    <span v-else>{{ chinese ? '正在加载架构图…' : 'Loading diagram…' }}</span>
  </div>
</template>

<style scoped>
.owlagent-mermaid {
  margin: 24px 0;
  min-height: 48px;
  overflow-x: auto;
  text-align: center;
}

.owlagent-mermaid :deep(svg) {
  display: block;
  margin-inline: auto;
  height: auto;
  max-width: 100%;
  min-width: 34rem;
}
</style>
