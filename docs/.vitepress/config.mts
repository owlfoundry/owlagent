import { defineConfig, type HeadConfig } from "vitepress";
import { datasheet } from "./theme/shiki";

const origin = "https://owlagent-docs.owlfoundry.org";
const github = "https://github.com/owlfoundry/owlagent";
type Locale = "en" | "zh";
type Label = Record<Locale, string>;

const guideGroups: { title: Label; pages: { slug: string; title: Label }[] }[] = [
  {
    title: { en: "OwlAgent Application", zh: "OwlAgent 应用" },
    pages: [
      { slug: "app-quickstart", title: { en: "Install & workbench", zh: "安装与日常工作台" } },
      { slug: "app-collaboration", title: { en: "Sessions, Goals & Agents", zh: "会话、目标与多智能体协作" } },
      { slug: "app-host-and-sharing", title: { en: "Host, Live Computer & Sharing", zh: "宿主控制、实时电脑与分享" } },
      { slug: "app-plugins-and-themes", title: { en: "ESM plugins (DeskBot) & themes", zh: "ESM 插件（DeskBot）与主题" } },
      { slug: "app-operations-and-upgrades", title: { en: "Services, diagnostics & upgrades", zh: "运维、诊断与签名原子升级" } },
    ],
  },
  {
    title: { en: "Start here (Rust SDK)", zh: "开始使用（Rust SDK）" },
    pages: [
      { slug: "getting-started", title: { en: "Getting started", zh: "快速入门" } },
      { slug: "core-concepts", title: { en: "Core concepts", zh: "核心概念" } },
      { slug: "architecture", title: { en: "Architecture", zh: "架构" } },
      { slug: "features", title: { en: "Feature matrix", zh: "Cargo 功能矩阵" } },
    ],
  },
  {
    title: { en: "Building agents", zh: "构建智能体" },
    pages: [
      { slug: "agents-and-outputs", title: { en: "Agents and outputs", zh: "智能体与输出" } },
      { slug: "capabilities", title: { en: "Capabilities", zh: "能力" } },
      { slug: "tools-and-connectors", title: { en: "Tools and connectors", zh: "工具与连接器" } },
      { slug: "models-and-testing", title: { en: "Models and testing", zh: "模型与测试" } },
      { slug: "human-in-the-loop-and-steering", title: { en: "Human review and steering", zh: "人工审批与即时引导" } },
    ],
  },
  {
    title: { en: "Embedding & runtimes", zh: "宿主嵌入与运行时" },
    pages: [
      { slug: "host-runs", title: { en: "Host runs", zh: "宿主运行" } },
      { slug: "compaction", title: { en: "Context and compaction", zh: "上下文与压缩" } },
      { slug: "environments", title: { en: "Environments", zh: "执行环境" } },
      { slug: "browser-and-realtime", title: { en: "Browser and Live Desktop", zh: "浏览器与实时桌面" } },
      { slug: "memory-objects-media", title: { en: "Memory, objects, and media", zh: "记忆、对象与媒体" } },
      { slug: "subagents", title: { en: "Subagents", zh: "子智能体" } },
    ],
  },
  {
    title: { en: "Observing & operating", zh: "观测与运营" },
    pages: [
      { slug: "usage-and-pricing", title: { en: "Usage and pricing", zh: "用量与计价" } },
      { slug: "observability", title: { en: "Observability", zh: "可观测性" } },
      { slug: "stream-and-display", title: { en: "Stream and display", zh: "流与展示" } },
    ],
  },
  {
    title: { en: "Building applications", zh: "下游应用实战" },
    pages: [
      { slug: "app-cli-agent", title: { en: "Local coding assistant", zh: "本地编码助手" } },
      { slug: "app-hosted-service", title: { en: "Multi-tenant service", zh: "多租户服务" } },
    ],
  },
];

function guideNavigation(locale: Locale) {
  const prefix = locale === "zh" ? "/zh/guide/" : "/guide/";
  return guideGroups.map(({ title, pages }) => ({
    text: title[locale],
    items: pages.map(({ slug, title }) => ({ text: title[locale], link: prefix + slug })),
  }));
}

const en = guideNavigation("en");
const zh = guideNavigation("zh");

export default defineConfig({
  title: "OwlAgent",
  description: "A single-binary local agent workbench and embeddable Rust SDK and harness",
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
  head: [
    ["link", { rel: "icon", type: "image/svg+xml", href: "/favicon.svg" }],
    ["meta", { name: "theme-color", media: "(prefers-color-scheme: light)", content: "#FBFBF9" }],
    ["meta", { name: "theme-color", media: "(prefers-color-scheme: dark)", content: "#15171A" }],
  ],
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
    theme: { light: datasheet("light"), dark: datasheet("dark") },
    config(markdown) {
      const fence = markdown.renderer.rules.fence;
      markdown.renderer.rules.fence = (tokens, index, options, env, renderer) => {
        const token = tokens[index];
        if (token.info.trim().split(/\s+/, 1)[0] === "mermaid") {
          const caption = markdown.utils.escapeHtml(token.info.trim().slice("mermaid".length).trim());
          return `<MermaidDiagram caption="${caption}" encoded="${encodeURIComponent(token.content)}"></MermaidDiagram>`;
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
      description: "单二进制本地智能体工作台与可嵌入 Rust 应用的智能体 SDK 与执行框架",
      themeConfig: {
        nav: [
          { text: "应用指南", link: "/zh/guide/app-quickstart" },
          { text: "SDK 指南", link: "/zh/guide/getting-started" },
          { text: "功能选配", link: "/zh/#features" },
          { text: "规范", link: `${github}/tree/main/spec` },
        ],
        sidebar: zh,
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
    nav: [
      { text: "App", link: "/guide/app-quickstart" },
      { text: "SDK", link: "/guide/getting-started" },
      { text: "Features", link: "/#features" },
      { text: "Spec", link: `${github}/tree/main/spec` },
    ],
    sidebar: en,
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
