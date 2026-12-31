import Markdown, { type Components } from "react-markdown";
import gfm from "remark-gfm";
import cjk from "remark-cjk-friendly";
import { createContext, lazy, Suspense, useContext, useState } from "react";
import { Action, useLanguage } from "./ui";
import { goalMarker } from "./transport/display";
const Code = lazy(() => import("./syntax"));
const Diagram = lazy(() => import("./diagram"));
const Complete = createContext(false);

function previewDocument(source: string) {
  const doc = document.implementation.createHTMLDocument("");
  doc.documentElement.innerHTML = source;
  doc
    .querySelectorAll(
      "script,iframe,frame,frameset,object,embed,base,meta,link,portal,animate,animateMotion,animateTransform,set,template",
    )
    .forEach((el) => el.remove());
  for (const el of doc.querySelectorAll("*")) {
    for (let i = el.attributes.length - 1; i >= 0; i--) {
      const attr = el.attributes[i];
      const name = attr.localName.toLowerCase();
      if (
        name.startsWith("on") ||
        [
          "action",
          "formaction",
          "ping",
          "srcdoc",
          "srcset",
          "target",
          "autofocus",
        ].includes(name) ||
        (name === "href" && !attr.value.startsWith("#"))
      )
        el.removeAttributeNode(attr);
    }
  }
  const policy = doc.createElement("meta");
  policy.httpEquiv = "Content-Security-Policy";
  policy.content =
    "default-src 'none'; style-src 'unsafe-inline'; img-src data:; form-action 'none'; base-uri 'none'";
  doc.head.prepend(policy);
  if (!/<(?:!doctype|html|body)\b/i.test(source)) {
    const style = doc.createElement("style");
    style.textContent = `:root{color-scheme:${getComputedStyle(document.documentElement).colorScheme}}body{font:16px/1.5 system-ui;margin:16px}`;
    policy.after(style);
  }
  return "<!DOCTYPE html>" + doc.documentElement.outerHTML;
}
function Block({ source, language }: { source: string; language: string }) {
  const complete = useContext(Complete),
    t = useLanguage();
  const [preview, toggle] = useState(false),
    [copied, copy] = useState(false);
  const html = complete && language === "html",
    large = html && new TextEncoder().encode(source).length > 200000;
  const diagram = complete && language === "mermaid";
  const code = (
    <pre>
      <Suspense fallback={<code>{source}</code>}>
        <Code source={source} language={language} />
      </Suspense>
    </pre>
  );
  return (
    <div className="fence">
      <div className="row code-bar">
        <small className="grow">{language || "text"}</small>
        {large ? (
          <small>Preview limit: 200 KB</small>
        ) : (
          html && (
            <button aria-pressed={preview} onClick={() => toggle(!preview)}>
              {preview ? t("Source", "源码") : t("Preview", "预览")}
            </button>
          )
        )}
        <Action
          run={async () => {
            await navigator.clipboard.writeText(source);
            copy(true);
          }}
        >
          {copied ? t("Copied", "已复制") : t("Copy", "复制")}
        </Action>
      </div>
      {preview && html && !large ? (
        <iframe
          title="HTML preview"
          sandbox=""
          referrerPolicy="no-referrer"
          srcDoc={previewDocument(source)}
        />
      ) : diagram ? (
        <Suspense fallback={code}>
          <Diagram source={source} fallback={code} />
        </Suspense>
      ) : (
        code
      )}
    </div>
  );
}
const components: Components = {
  a: ({ href, children }) => (
    <a href={href} target="_blank" rel="noreferrer noopener">
      {children}
    </a>
  ),
  img: ({ alt }) => <span>{alt}</span>,
  pre: ({ node, children }) => {
    const code = node?.children[0];
    if (code?.type !== "element" || code.children[0]?.type !== "text")
      return <pre>{children}</pre>;
    const language =
      String(code.properties.className ?? "")
        .match(/language-([^,\s]+)/)?.[1]
        ?.toLowerCase() ?? "";
    const source = code.children[0].value.replace(/\n$/, "");
    return <Block key={source} source={source} language={language} />;
  },
};
export default function Prose({
  text,
  complete = false,
}: {
  text: string;
  complete?: boolean;
}) {
  const reply = complete ? goalMarker(text) : { text, status: undefined },
    t = useLanguage();
  return (
    <Complete.Provider value={complete}>
      <Markdown remarkPlugins={[cjk, gfm]} skipHtml components={components}>
        {reply.text}
      </Markdown>
      {reply.status && (
        <span
          className={`goal-pill ${reply.status === "VERIFIED" ? "add" : "remove"}`}
        >
          {reply.status === "VERIFIED"
            ? t("Agent reported verified", "助手报告已验证")
            : t("Agent reported blocked", "助手报告受阻")}
        </span>
      )}
    </Complete.Provider>
  );
}
