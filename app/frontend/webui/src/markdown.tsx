import Markdown from "react-markdown";
import gfm from "remark-gfm";
import cjk from "remark-cjk-friendly";
import { lazy, Suspense } from "react";
const Code = lazy(() => import("./syntax"));
export default function Prose({ text }: { text: string }) {
  return (
    <Markdown
      remarkPlugins={[cjk, gfm]}
      skipHtml
      components={{
        a: (props) => (
          <a {...props} target="_blank" rel="noreferrer noopener" />
        ),
        img: ({ alt }) => <span>{alt}</span>,
        code: ({ className, children }) =>
          className?.startsWith("language-") ? (
            <Suspense fallback={<code>{children}</code>}>
              <Code source={String(children)} language={className.slice(9)} />
            </Suspense>
          ) : (
            <code>{children}</code>
          ),
      }}
    >
      {text}
    </Markdown>
  );
}
