import { defineConfig, type HeadConfig } from "vitepress";

const origin = "https://owlagent-docs.owlfoundry.org";
const github = "https://github.com/owlfoundry/owlagent";
const en = [
  { text: "Getting started", link: "/guide/getting-started" },
  { text: "Architecture", link: "/guide/architecture" },
];
const zh = [
  { text: "快速入门", link: "/zh/guide/getting-started" },
  { text: "架构", link: "/zh/guide/architecture" },
];

export default defineConfig({
  title: "OwlAgent",
  description: "An embeddable Rust agent SDK and harness",
  cleanUrls: true,
  lastUpdated: true,
  sitemap: {
    hostname: origin,
    transformItems(items) {
      return items.map((item) => {
        const english = item.links?.find(({ lang }) => lang === "en-US");
        // VitePress already pairs the English and Chinese sitemap entries.
        return english && item.links
          ? { ...item, links: [...item.links, { lang: "x-default", url: english.url }] }
          : item;
      });
    },
  },
  head: [["link", { rel: "icon", type: "image/svg+xml", href: "/favicon.svg" }]],
  transformHead({ page, siteData, title, description }) {
    if (page === "404.md") return [];

    const route = page.replace(/(^|\/)index\.md$/, "$1").replace(/\.md$/, "");
    const canonical = new URL(route, origin).href;
    const englishRoute = route.replace(/^zh\//, "");
    const english = new URL(englishRoute, origin).href;
    const chinese = new URL(`zh/${englishRoute}`, origin).href;
    const alternates: HeadConfig[] = Object.entries({
      "en-US": english,
      "zh-CN": chinese,
      "x-default": english,
    }).map(([hreflang, href]) => ["link", { rel: "alternate", hreflang, href }]);

    return [
      ["link", { rel: "canonical", href: canonical }],
      ...alternates,
      ["meta", { property: "og:site_name", content: siteData.title }],
      ["meta", { property: "og:type", content: englishRoute ? "article" : "website" }],
      ["meta", { property: "og:title", content: title }],
      ["meta", { property: "og:description", content: description }],
      ["meta", { property: "og:url", content: canonical }],
    ];
  },
  vite: {
    build: {
      // Mermaid is lazy-loaded on diagram pages only.
      chunkSizeWarningLimit: 750,
    },
  },
  markdown: {
    config(markdown) {
      const fence = markdown.renderer.rules.fence;
      markdown.renderer.rules.fence = (tokens, index, options, env, renderer) => {
        const token = tokens[index];
        if (token.info.trim().split(/\s+/, 1)[0] === "mermaid") {
          return `<MermaidDiagram encoded="${encodeURIComponent(token.content)}"></MermaidDiagram>`;
        }
        return fence?.(tokens, index, options, env, renderer) ?? "";
      };
    },
  },
  locales: {
    root: { label: "English", lang: "en-US" },
    zh: {
      label: "简体中文",
      lang: "zh-CN",
      link: "/zh/",
      description: "可嵌入 Rust 应用的智能体 SDK 与执行框架",
      themeConfig: {
        nav: zh,
        sidebar: [{ text: "指南", items: zh }],
        outline: { label: "页面导航" },
        docFooter: { prev: "上一页", next: "下一页" },
        lastUpdated: { text: "最后更新" },
        returnToTopLabel: "返回顶部",
        sidebarMenuLabel: "菜单",
        darkModeSwitchLabel: "外观",
        lightModeSwitchTitle: "切换到浅色模式",
        darkModeSwitchTitle: "切换到深色模式",
        langMenuLabel: "切换语言",
        skipToContentLabel: "跳转到正文",
        notFound: {
          title: "页面未找到",
          quote: "请检查网址，或返回首页继续浏览。",
          linkLabel: "返回文档首页",
          linkText: "返回首页",
        },
        footer: {
          message: "本项目采用 BSD 3-Clause 许可证。",
          copyright: "版权所有 © 2026 OwlFoundry",
        },
      },
    },
  },
  themeConfig: {
    logo: "/favicon.svg",
    nav: en,
    sidebar: [{ text: "Guide", items: en }],
    lastUpdated: { text: "Last updated" },
    socialLinks: [{ icon: "github", link: github }],
    search: {
      provider: "local",
      options: {
        locales: {
          zh: {
            translations: {
              button: { buttonText: "搜索文档", buttonAriaLabel: "搜索文档" },
              modal: {
                displayDetails: "显示详情",
                resetButtonTitle: "清空搜索",
                backButtonTitle: "关闭搜索",
                noResultsText: "没有找到结果",
                footer: {
                  selectText: "打开",
                  selectKeyAriaLabel: "回车键",
                  navigateText: "切换结果",
                  navigateUpKeyAriaLabel: "向上箭头键",
                  navigateDownKeyAriaLabel: "向下箭头键",
                  closeText: "关闭",
                  closeKeyAriaLabel: "Esc 键",
                },
              },
            },
          },
        },
      },
    },
    footer: {
      message: "Released under the BSD 3-Clause License.",
      copyright: "Copyright © 2026 OwlFoundry",
    },
  },
});
