import mermaid from "@mermaid-js/mermaid-base";
import { useEffect, useState, type ReactNode } from "react";
mermaid.initialize({ startOnLoad: false, securityLevel: "strict" });
const ready = mermaid.registerPlugins([
  { id: "flowchart", loader: () => import("@mermaid-js/diagram-flowchart") },
  { id: "sequence", loader: () => import("@mermaid-js/diagram-sequence") },
]);
export default function Diagram({
  source,
  fallback,
}: {
  source: string;
  fallback: ReactNode;
}) {
  const [image, show] = useState("");
  useEffect(() => {
    let disposed = false;
    ready
      .then(() => mermaid.render(`diagram-${crypto.randomUUID()}`, source))
      .then(({ svg }) => {
        if (!disposed)
          show(`data:image/svg+xml;charset=utf-8,${encodeURIComponent(svg)}`);
      })
      .catch(() => {
        if (!disposed) show("");
      });
    return () => {
      disposed = true;
    };
  }, [source]);
  return image ? <img alt="Mermaid diagram" src={image} /> : fallback;
}
