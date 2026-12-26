<script setup lang="ts">
import { useData } from "vitepress";
import { computed, onMounted, ref, useId, watch } from "vue";
import { renderMermaid } from "./mermaid";

const props = defineProps<{ encoded: string; caption: string }>();
const id = `owlagent-mermaid-${useId()}`;
const { lang, isDark } = useData();
const zh = computed(() => lang.value.startsWith("zh"));
const figure = ref<HTMLElement>();
const headingId = ref<string>();
const svg = ref("");
const failed = ref(false);

onMounted(() => {
  if (!props.caption) {
    let previous = figure.value?.previousElementSibling;
    while (previous && !previous.matches("h1[id], h2[id], h3[id], h4[id]")) {
      previous = previous.previousElementSibling;
    }
    headingId.value = previous?.id;
  }
  watch([isDark, () => props.encoded], async ([dark, encoded], _, onCleanup) => {
    let current = true;
    onCleanup(() => { current = false; });
    failed.value = false;
    svg.value = "";
    try {
      const rendered = await renderMermaid(id, decodeURIComponent(encoded), dark);
      if (current) svg.value = rendered;
    } catch {
      if (current) failed.value = true;
    }
  }, { immediate: true });
});
</script>

<template>
  <figure ref="figure" class="owlagent-mermaid">
    <div v-if="svg" class="diagram" role="region" tabindex="0"
      :aria-label="caption || undefined" :aria-labelledby="headingId" v-html="svg"></div>
    <span v-else-if="failed">{{ zh ? '图表加载失败。' : 'Unable to render diagram.' }}</span>
    <span v-else aria-busy="true">{{ zh ? '正在加载图表…' : 'Loading diagram…' }}</span>
    <figcaption v-if="caption">{{ caption }}</figcaption>
  </figure>
</template>

<style scoped>
figure { margin: 28px 0; text-align: center; color: var(--vp-c-text-2); font-size: 14px; }
.diagram {
  overflow-x: auto;
  padding: 20px 16px;
  border: 1px solid var(--vp-c-divider);
  border-radius: var(--oa-radius-sm);
  background: var(--vp-c-bg-alt);
}
.diagram :deep(.node rect), .diagram :deep(.cluster rect) { rx: 2px; ry: 2px; }
.diagram :deep(svg) { display: block; margin-inline: auto; max-width: none; }
figcaption { margin-top: 8px; line-height: 1.6; }
</style>
