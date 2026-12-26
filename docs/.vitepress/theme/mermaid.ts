import type { Mermaid } from "mermaid";

let mermaidPromise: Promise<Mermaid> | undefined;

export async function renderMermaid(id: string, graph: string, dark: boolean): Promise<string> {
  mermaidPromise ??= import("mermaid").then(({ default: mermaid }) => {
    mermaid.initialize({ startOnLoad: false, securityLevel: "strict" });
    return mermaid;
  });
  const mermaid = await mermaidPromise;
  const styles = getComputedStyle(document.documentElement);
  const color = (token: string) => styles.getPropertyValue(`--vp-c-${token}`).trim();
  const variables = {
    darkMode: dark,
    background: color("bg"),
    primaryColor: color("brand-soft"),
    clusterBkg: color("bg-soft"),
    clusterBorder: color("border"),
    primaryBorderColor: color("brand-1"),
    primaryTextColor: color("text-1"),
    textColor: color("text-1"),
    lineColor: color("text-2"),
    edgeLabelBackground: color("bg"),
    fontFamily: styles.getPropertyValue("--vp-font-family-base").trim(),
    fontSize: "14px",
  };
  // JSON is valid YAML and quotes hexadecimal values that would otherwise be comments.
  const config = {
    theme: "base",
    themeVariables: variables,
    flowchart: { useMaxWidth: false, minNodeWidth: 0, padding: 9, nodeSpacing: 24, rankSpacing: 32 },
  };
  const header = `---\nconfig: ${JSON.stringify(config)}\n---\n`;
  return (await mermaid.render(`${id}-${dark ? "dark" : "light"}`, header + graph)).svg;
}
