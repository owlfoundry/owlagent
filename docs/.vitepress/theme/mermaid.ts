import type { Mermaid } from "mermaid";

let mermaidPromise: Promise<Mermaid> | undefined;

export async function renderMermaid(id: string, graph: string, dark: boolean): Promise<string> {
  mermaidPromise ??= import("mermaid").then(({ default: mermaid }) => {
    mermaid.initialize({ startOnLoad: false, securityLevel: "strict", theme: "neutral" });
    return mermaid;
  });
  const mermaid = await mermaidPromise;
  const theme = `---\nconfig:\n  theme: ${dark ? "dark" : "neutral"}\n---\n`;
  return (await mermaid.render(`${id}-${dark ? "dark" : "light"}`, theme + graph)).svg;
}
