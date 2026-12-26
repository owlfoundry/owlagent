import { defineAsyncComponent, onMounted, watch } from "vue";
import DefaultTheme from "vitepress/theme-without-fonts";
import { useData, type Theme } from "vitepress";

import "./custom.css";

export default {
  extends: DefaultTheme,
  setup() {
    const { isDark, page } = useData();
    onMounted(() => {
      // VitePress restores the static head tags after client-side navigation.
      watch([isDark, page], () => {
        const color = getComputedStyle(document.documentElement).getPropertyValue("--vp-c-bg").trim();
        document.head.querySelectorAll<HTMLMetaElement>('meta[name="theme-color"]').forEach(meta => {
          meta.content = color;
        });
      }, { immediate: true, flush: "post" });
    });
  },
  enhanceApp({ app }) {
    app.component("MermaidDiagram", defineAsyncComponent(() => import("./MermaidDiagram.vue")));
  },
} satisfies Theme;
