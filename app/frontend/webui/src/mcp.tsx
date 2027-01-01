import { useEffect, useRef, useState } from "react";
import { api, notice, quote, useData } from "./transport/owner";
import { idPath, object, result } from "./transport/wire";
import type { Api } from "./transport/wire";
import { Action, useLanguage } from "./ui";
type Open = Api["McpAppOpen"] & { app_id: string };
export function McpAppCard({ id }: { id: string }) {
  const t = useLanguage();
  const list = useData(`thread:apps:${id}`, () =>
    api.GET("/api/v1/threads/{id}/apps", { params: idPath(id) }),
  );
  const [open, set] = useState<Open>();
  if (!list.data?.enabled || !list.data.apps.length) return null;
  return (
    <section className="group">
      {list.data.apps.map((a) => (
        <Action
          key={a.app_id}
          run={async () => {
            const info = await result(
              api.POST("/api/v1/threads/{id}/apps/{app_id}/open", {
                params: { path: { id, app_id: a.app_id } },
              }),
            );
            if (
              info.origin === location.origin ||
              new URL(info.url).origin !== info.origin
            )
              throw Error(
                t("Separate app origin required", "应用必须使用独立来源"),
              );
            set({ ...info, app_id: a.app_id });
          }}
        >
          {a.title || a.tool_name}
        </Action>
      ))}
      {open && (
        <>
          <button onClick={() => set(undefined)}>{t("Close", "关闭")}</button>
          <Sandbox key={open.url} id={id} open={open} />
        </>
      )}
    </section>
  );
}
function Sandbox({ id, open }: { id: string; open: Open }) {
  const t = useLanguage();
  const frame = useRef<HTMLIFrameElement>(null);
  const [pending, update] = useState<
    {
      key: string;
      method: string;
      params: unknown;
      decide: (yes: boolean) => Promise<void>;
    }[]
  >([]);
  useEffect(() => {
    const target = frame.current!,
      path = { id, app_id: open.app_id },
      scope = new AbortController(),
      signal = scope.signal;
    target.setAttribute("credentialless", "");
    target.src = open.url;
    const send = (v: object) => {
      if (!signal.aborted)
        target.contentWindow?.postMessage(
          { jsonrpc: "2.0", ...v },
          open.origin,
        );
    };
    const rpc = (method: string, params: unknown, request_key?: string) =>
      result(
        api.POST("/api/v1/threads/{id}/apps/{app_id}/rpc", {
          params: { path },
          body: { method, params, request_key },
          signal,
        }),
      );
    const requests = new Map<string | number, string>();
    addEventListener(
      "message",
      async (event) => {
        const v = event.data;
        if (
          event.source !== target.contentWindow ||
          event.origin !== open.origin ||
          v?.jsonrpc !== "2.0" ||
          typeof v.method !== "string"
        )
          return;
        const reject = (message: string) =>
            send({ id: v.id, error: { code: -32000, message } }),
          reply = (result: unknown) => send({ id: v.id, result });
        try {
          if (v.method === "owlagent/sandbox-ready") {
            send({ method: "owlagent/sandbox-start" });
            return;
          }
          if (v.method === "ui/notifications/initialized") {
            for (const item of ["tool-input", "tool-result"])
              send({
                method: `ui/notifications/${item}`,
                params: await rpc(`ui/${item}`, {}),
              });
            return;
          }
          if (!["string", "number"].includes(typeof v.id)) return;
          if (requests.has(v.id)) return;
          if (
            requests.size >= 128 ||
            JSON.stringify(v.params ?? {}).length > 65536
          )
            throw Error("Request limit exceeded");
          const key = crypto.randomUUID();
          requests.set(v.id, key);
          const answer = await rpc(v.method, v.params ?? {}, key),
            value = object(answer);
          const settle = (out: Record<string, unknown>) => {
            if (out.state === "settled" && !out.error) reply(out.result);
            else reject(String(out.error ?? "Request did not settle"));
          };
          if (value.state === "pending" || value.state === "attach_candidate") {
            const decide = async (approve: boolean) => {
              try {
                if (value.state === "attach_candidate") {
                  if (approve)
                    quote(
                      typeof value.context === "string"
                        ? value.context
                        : JSON.stringify(value.context),
                    );
                  reply({ accepted: approve });
                } else {
                  const out = await result(
                    api.POST(
                      "/api/v1/threads/{id}/apps/{app_id}/requests/{key}",
                      {
                        params: { path: { ...path, key } },
                        body: { approve },
                        signal,
                      },
                    ),
                  );
                  settle(out);
                  if (approve && v.method === "ui/open-link") {
                    const url = String(object(out.result).url);
                    if (/^https?:\/\//.test(url))
                      window.open(url, "_blank", "noopener,noreferrer");
                  }
                }
              } catch (e) {
                reject(String(e));
                notice.set(String(e));
              } finally {
                update((items) => items.filter((i) => i.key !== key));
              }
            };
            update((items) => [
              ...items,
              { key, method: v.method, params: v.params, decide },
            ]);
          } else if (value.state) settle(value);
          else reply(answer);
        } catch (e) {
          reject(String(e));
        }
      },
      { signal },
    );
    return () => scope.abort();
  }, [id, open]);
  return (
    <>
      <iframe
        title={t("MCP App", "MCP 应用")}
        sandbox="allow-scripts allow-same-origin"
        referrerPolicy="no-referrer"
        ref={frame}
      />
      {pending.map((p) => (
        <div key={p.key}>
          <strong>{p.method}</strong>
          <pre>{JSON.stringify(p.params, null, 2)}</pre>
          <Action run={() => p.decide(false)}>{t("Deny", "拒绝")}</Action>
          <Action run={() => p.decide(true)}>
            {t("Allow once", "仅允许本次")}
          </Action>
        </div>
      ))}
    </>
  );
}
