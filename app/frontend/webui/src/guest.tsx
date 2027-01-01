import { lazy, Suspense, useEffect, useRef, useState } from "react";
import {
  QueryClient,
  QueryClientProvider,
  useQuery,
} from "@tanstack/react-query";
import createClient from "openapi-fetch";
import type { DraftRoomClient } from "./transport/draft";
import type { paths } from "./transport/api.generated";
import { enc, csrf, result, socket } from "./transport/wire";
import type { Api } from "./transport/wire";
import { Action, Presence, State, useLanguage, statusLabel } from "./ui";
import { PendingPromptCard, type RestorePrompt } from "./pending-prompt";
const Editor = lazy(() => import("./editor")),
  Prose = lazy(() => import("./markdown"));
const share_id = location.pathname.split("/")[2] ?? "";
const scope = { path: { share_id } };
const base = `/api/v1/guest/${enc(share_id)}`;
type GuestPaths = Pick<paths, Extract<keyof paths, `/api/v1/guest/${string}`>>;
const guestTransport = createClient<GuestPaths>({
  headers: csrf,
  cache: "no-store",
  credentials: "same-origin",
});
const cache = new QueryClient({
  defaultOptions: { queries: { retry: false } },
});
export default function GuestApp({
  initialKey,
}: {
  initialKey: string | null;
}) {
  const t = useLanguage();
  const [connected, set] = useState(false),
    [error, fail] = useState<"invalid" | "unavailable">();
  useEffect(() => {
    document.documentElement.dataset.theme = matchMedia(
      "(prefers-color-scheme: dark)",
    ).matches
      ? "core:dark"
      : "core:light";
    if (!share_id || !/^[\w-]+$/.test(share_id)) {
      fail("invalid");
      return;
    }
    const login = async () => {
      if (initialKey) {
        cache.clear();
        await result(
          guestTransport.POST("/api/v1/guest/{share_id}/session", {
            params: scope,
            body: { key: initialKey },
          }),
        );
      }
      set(true);
    };
    void login().catch(() => fail("unavailable"));
  }, [initialKey]);
  return (
    <QueryClientProvider client={cache}>
      {connected ? (
        <Shared
          onEnd={() => {
            set(false);
            cache.clear();
            fail("unavailable");
          }}
        />
      ) : (
        <main className="center">
          {error === "invalid"
            ? t("Invalid share", "共享链接无效")
            : error === "unavailable"
              ? t("Share unavailable", "共享不可用")
              : t("Connecting…", "正在连接…")}
        </main>
      )}
    </QueryClientProvider>
  );
}
function Shared({ onEnd }: { onEnd: () => void }) {
  const t = useLanguage();
  const access = useQuery({
    queryKey: ["access"],
    queryFn: () =>
      result(
        guestTransport.GET("/api/v1/guest/{share_id}/access", {
          params: scope,
        }),
      ),
    refetchInterval: 5000,
    refetchIntervalInBackground: true,
  });
  const threads = useQuery({
    queryKey: ["threads"],
    queryFn: () =>
      result(
        guestTransport.GET("/api/v1/guest/{share_id}/threads", {
          params: scope,
        }),
      ),
    enabled: !!access.data,
  });
  const [replicas] = useState(() => new Map<string, DraftRoomClient>());
  const [selected, select] = useState(""),
    id = selected || threads.data?.[0]?.thread_id || "",
    grant = access.data?.grant;
  useEffect(() => {
    if (access.error || threads.error) onEnd();
  }, [access.error, threads.error, onEnd]);
  useEffect(() => {
    if (grant?.permission !== "prompt") {
      for (const room of replicas.values()) room.destroy();
      replicas.clear();
      cache.removeQueries({ queryKey: ["run"] });
    }
  }, [grant?.permission, replicas]);
  if (!grant || access.error)
    return (
      <main className="center">{t("Checking access…", "正在检查权限…")}</main>
    );
  const prompt = grant.permission === "prompt";
  return (
    <main className="guest">
      <header className="row">
        <strong>
          {access.data?.title || t("Shared conversation", "共享对话")}
        </strong>
        <small>
          {prompt ? t("Can prompt", "可提问") : t("View only", "只读")}
        </small>
        <span className="spacer" />
        {id && <Presence id={id} path={`${base}/ws/presence/${enc(id)}`} />}
        <Action
          run={async () => {
            await result(
              guestTransport.POST("/api/v1/guest/{share_id}/logout", {
                params: scope,
              }),
            );
            onEnd();
          }}
        >
          {t("Leave", "离开")}
        </Action>
      </header>
      <State query={threads}>
        <div className="row reading">
          {(threads.data?.length ?? 0) > 1 && (
            <select
              aria-label={t("Conversation", "对话")}
              value={id}
              onChange={(e) => select(e.target.value)}
            >
              {threads.data?.map((row) => (
                <option key={row.thread_id} value={row.thread_id}>
                  {row.title || row.thread_id}
                </option>
              ))}
            </select>
          )}
          {prompt && grant.scope === "project" && (
            <Action
              run={async () => {
                const next = await result(
                  guestTransport.POST("/api/v1/guest/{share_id}/threads", {
                    params: scope,
                    body: {},
                  }),
                );
                await threads.refetch();
                select(next.thread_id);
              }}
            >
              {t("New", "新建")}
            </Action>
          )}
        </div>
        {id ? (
          <GuestChat key={id} id={id} prompt={prompt} replicas={replicas} />
        ) : (
          <p className="reading">
            {t("No shared conversations", "没有共享对话")}
          </p>
        )}
      </State>
    </main>
  );
}
const check = () => void cache.invalidateQueries({ queryKey: ["access"] });
function GuestChat({
  id,
  prompt,
  replicas,
}: {
  id: string;
  prompt: boolean;
  replicas: Map<string, DraftRoomClient>;
}) {
  const t = useLanguage();
  const [display, set] = useState<Api["GuestDisplay"]>(),
    [run, active] = useState("");
  const path = { share_id, id };
  const restoreRef = useRef<RestorePrompt | null>(null);
  const detail = useQuery({
    queryKey: ["thread", id],
    enabled: prompt,
    queryFn: () =>
      result(
        guestTransport.GET("/api/v1/guest/{share_id}/threads/{id}", {
          params: { path },
        }),
      ),
  });
  useEffect(() => {
    let ended = false,
      timer = 0,
      ws: WebSocket;
    const connect = () => {
      ws = socket(`${base}/ws/threads/${enc(id)}`);
      ws.onmessage = (e) => {
        if (ended) return;
        const f = JSON.parse(e.data);
        if (f.display) {
          set(f.display);
          void cache.invalidateQueries({ queryKey: ["thread", id] });
        }
      };
      ws.onclose = () => {
        if (!ended) {
          check();
          timer = window.setTimeout(connect, 2000);
        }
      };
    };
    connect();
    return () => {
      ended = true;
      clearTimeout(timer);
      ws.close();
    };
  }, [id]);
  const latest = run || display?.runs[0]?.run_id;
  const status = useQuery({
    queryKey: ["run", id, latest],
    enabled: !!latest && prompt,
    queryFn: () =>
      result(
        guestTransport.GET("/api/v1/guest/{share_id}/threads/{id}/runs/{run}", {
          params: { path: { ...path, run: latest! } },
        }),
      ),
  });
  useEffect(() => {
    if (latest && prompt)
      void cache.invalidateQueries({
        queryKey: ["run", id, latest],
        exact: true,
      });
  }, [id, latest, prompt, display]);
  const steering = status.data?.status === "running";
  return (
    <Suspense>
      <div className="timeline">
        <div className="reading">
          {display?.runs
            .slice()
            .reverse()
            .map((r) =>
              r.items.map((i) =>
                i.kind === "tool" ? (
                  <small key={i.ordinal}>
                    {i.tool} · {statusLabel(i.status, t)}
                  </small>
                ) : (
                  <div className={`message ${i.role}`} key={i.ordinal}>
                    <Prose text={i.text} complete={i.role === "assistant"} />
                    {i.attachments?.map((a) => (
                      <a
                        key={a.attachment_id}
                        href={`${base}/threads/${enc(id)}/attachments/${enc(a.attachment_id)}`}
                      >
                        {a.filename}
                      </a>
                    ))}
                  </div>
                ),
              ),
            )}
          {prompt && detail.data?.pending_prompt && (
            <PendingPromptCard
              prompt={detail.data.pending_prompt}
              restore={(pending) => restoreRef.current?.(pending) ?? false}
            />
          )}
        </div>
      </div>
      {prompt && display && (
        <div className="reading bottom">
          <Editor
            path={`${base}/ws/drafts/${enc(id)}`}
            guest
            restoreRef={restoreRef}
            onClose={check}
            replicas={replicas}
            upload={async (file) =>
              (await import("./editor")).uploadFile(
                `${base}/threads/${enc(id)}/attachments`,
                file,
              )
            }
            send={async (room) => {
              const capture = room.capture(false);
              if (steering)
                await result(
                  guestTransport.POST(
                    "/api/v1/guest/{share_id}/threads/{id}/runs/{run}/steer",
                    {
                      params: { path: { ...path, run: latest! } },
                      body: {
                        ...capture,
                        mode: "best_effort_preempt",
                        input_id: crypto.randomUUID(),
                        submission_id: crypto.randomUUID(),
                      },
                    },
                  ),
                );
              else
                active(
                  (
                    await result(
                      guestTransport.POST(
                        "/api/v1/guest/{share_id}/threads/{id}/runs",
                        { params: { path }, body: capture },
                      ),
                    )
                  ).run_id,
                );
            }}
          />
        </div>
      )}
    </Suspense>
  );
}
