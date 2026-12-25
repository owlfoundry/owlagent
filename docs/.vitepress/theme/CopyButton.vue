<script setup lang="ts">
import { onUnmounted, ref, watch } from "vue";

const props = defineProps<{ text: string; label: string; zh: boolean }>();
const message = ref("");
let timer: ReturnType<typeof setTimeout>;
watch(() => props.text, () => { message.value = ""; });
onUnmounted(() => clearTimeout(timer));

async function copy() {
  const value = props.text;
  try {
    await navigator.clipboard.writeText(value);
    if (props.text === value) message.value = props.zh ? "已复制" : "Copied";
  } catch {
    message.value = props.zh ? "请手动复制" : "Copy manually";
  }
  clearTimeout(timer);
  timer = setTimeout(() => { message.value = ""; }, 2600);
}
</script>

<template>
  <button type="button" class="copy-action" @click="copy">
    <svg width="16" height="16" viewBox="0 0 20 20" fill="none" stroke="currentColor" stroke-width="1.5" aria-hidden="true">
      <rect x="7" y="7" width="10" height="11" rx="2" />
      <path d="M5 13H4a2 2 0 0 1-2-2V4a2 2 0 0 1 2-2h7a2 2 0 0 1 2 2v1" />
    </svg>
    <span aria-live="polite">{{ message || label }}</span>
  </button>
</template>
