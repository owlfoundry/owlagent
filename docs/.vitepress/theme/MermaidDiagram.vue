<script setup lang="ts">
import { useData } from "vitepress";
import { computed, onMounted, ref, useId, watch } from "vue";
import { renderMermaid } from "./mermaid";

const props = defineProps<{ encoded: string; caption: string }>();
const id = `owlagent-mermaid-${useId()}`;
const { lang, isDark } = useData();
const zh = computed(() => lang.value.startsWith("zh"));
const svg = ref("");
const failed = ref(false);

onMounted(() => {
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
  <figure class="owlagent-mermaid">
    <div v-if="svg" class="diagram" role="img" tabindex="0" :aria-label="caption" v-html="svg"></div>
    <span v-else-if="failed">{{ zh ? '图表加载失败。' : 'Unable to render diagram.' }}</span>
    <span v-else aria-busy="true">{{ zh ? '正在加载图表…' : 'Loading diagram…' }}</span>
    <figcaption>{{ caption }}</figcaption>
  </figure>
</template>

<style scoped>
figure { margin: 28px 0; text-align: center; color: var(--vp-c-text-2); font-size: 14px; }
.diagram { overflow-x: auto; padding: 12px 0; }
.diagram :deep(svg) { display: block; margin-inline: auto; max-width: none; }
figcaption { margin-top: 8px; line-height: 1.6; }
</style>
