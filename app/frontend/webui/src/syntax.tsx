import { createLowlight, common } from "lowlight";
import type { ReactNode } from "react";
const lowlight = createLowlight(common);
type Token = {
  type: string;
  value?: string;
  properties?: { className?: unknown };
  children?: Token[];
};
function paint(token: Token, index: number): ReactNode {
  return token.type === "text" ? (
    token.value
  ) : (
    <span
      key={index}
      className={String(token.properties?.className ?? "").replaceAll(",", " ")}
    >
      {token.children?.map(paint)}
    </span>
  );
}
export default function Code({
  source,
  language,
}: {
  source: string;
  language: string;
}) {
  return (
    <code>
      {source.length < 200000 && lowlight.registered(language)
        ? lowlight.highlight(language, source).children.map(paint)
        : source}
    </code>
  );
}
