import { fold, hasReference, type LiveRun } from "./display";
import createClient from "openapi-fetch";
import { QueryClient, useQuery } from "@tanstack/react-query";
import type { paths } from "./api.generated";
import { csrf, result, Store, object, socket, idPath } from "./wire";
import type { Api } from "./wire";
export const api = createClient<paths>({
  headers: csrf,
  credentials: "same-origin",
  cache: "no-store",
});
export const authLost = new Store(false);
api.use({
  onResponse: ({ request, response }) => {
    if (response.status === 401 && !request.url.endsWith("/auth/session"))
      authLost.set(true);
  },
});
export const queries = new QueryClient({
  defaultOptions: {
    queries: { retry: false, staleTime: 30000, refetchOnWindowFocus: true },
  },
});
export function useData<T>(
  key: string,
  request: () => Promise<{ response: Response; data?: T; error?: unknown }>,
  enabled = true,
) {
  return useQuery({
    queryKey: [key],
    queryFn: () => result(request()),
    enabled,
  });
}
export function refresh(...prefixes: string[]) {
  return queries.invalidateQueries({
    predicate: (q) =>
      prefixes.some((key) => String(q.queryKey[0]).startsWith(key)),
  });
}
const theme = new URLSearchParams(location.search).get("theme");
export const appearance = new Store(
  theme === "core"
    ? "core:light"
    : theme || localStorage.getItem("ownerTheme") || "",
);
export const notice = new Store("");
export function act(task: () => Promise<unknown>) {
  return async () => {
    try {
      await task();
    } catch (error) {
      notice.set(String(error));
    }
  };
}
export function useThreads() {
  return useData("threads", () =>
    api.GET("/api/v1/threads", { params: { query: { limit: 100 } } }),
  );
}
export function useThread(id: string) {
  return useData(
    `thread:${id}`,
    () => api.GET("/api/v1/threads/{id}", { params: idPath(id) }),
    !!id,
  );
}
export function useSelectors() {
  return useData("selectors", () => api.GET("/api/v1/selectors"));
}
export function useWorkspace(id: string) {
  const thread = useThread(id).data,
    project = useSelectors().data?.projects.find(
      (p) => p.project_id === thread?.project_id,
    );
  const roots = useData("host:roots", () => api.GET("/api/v1/host/files"));
  const configured = thread?.config?.workspace_roots;
  const authorized = new Set(roots.data?.entries.map((e) => e.path));
  const root = (configured?.length ? configured : project?.roots)?.find(
    (path) => authorized.has(path),
  );
  return { root, roots };
}
export function useDrafts() {
  return useData("drafts", () => api.GET("/api/v1/drafts"));
}
export function useRuns() {
  return useData("runs", () =>
    api.GET("/api/v1/runs", { params: { query: { active: true } } }),
  );
}
const pluginsEnabled =
  new URLSearchParams(location.search).get("plugins") !== "off";
export function usePlugins() {
  return useData("plugins", () => api.GET("/api/v1/plugins"), pluginsEnabled);
}
export const head = (t: Api["Thread"]) => ({
  writer_epoch: t.writer_epoch ?? 0,
  expected_cut_id: t.selected_cut_id,
  history_revision: t.history_revision,
});
export const compact = async (t: Api["Thread"]) => {
  await result(
    api.POST("/api/v1/threads/{id}/compact", {
      params: idPath(t.thread_id),
      body: {
        writer_epoch: t.writer_epoch,
        expected_cut_id: t.selected_cut_id,
      },
    }),
  );
  await refresh("runs");
};
// Only the mounted owner composer may accept a contextual action. Never carry
// a quotation through navigation into a different conversation.
export const attachment = new Store<((file: File) => Promise<void>) | null>(
  null,
);
export const composer = new Store<((text: string) => void) | null>(null);
export const quote = (text: string) => {
  const insert = composer.read();
  if (!insert) {
    notice.set("Open a chat to insert this selection");
    return;
  }
  insert(text);
};
export const palette = new Store(false);
type Focus = Extract<
  Api["Frame"],
  { op: "focus.approval_state" | "focus.snapshot" }
>;
export class RealtimeStore extends Store<{
  online: boolean;
  focus?: Focus;
  live?: LiveRun;
  id?: string;
}> {
  private pages = new Map<string, Api["DisplayPage"]>();
  private pageEpoch = 0;
  private cursor?: string;
  private replaying = false;
  clearSession() {
    this.pageEpoch++;
    this.pages.clear();
    this.focus("");
  }
  constructor() {
    super({ online: false });
  }
  async page(id: string, digest: string) {
    const key = `${id}:${digest}`,
      epoch = this.pageEpoch;
    const page =
      this.pages.get(key) ??
      (await result(
        api.GET("/api/v1/threads/{id}/display/pages/{digest}", {
          params: { path: { id, digest } },
        }),
      ));
    if (epoch !== this.pageEpoch) return page;
    this.pages.delete(key);
    this.pages.set(key, page);
    if (this.pages.size > 128)
      this.pages.delete(this.pages.keys().next().value!);
    return page;
  }
  async display(id: string, before?: number, history_revision?: number) {
    const window = await result(
      api.GET("/api/v1/threads/{id}/display", {
        params: {
          path: { id },
          query: { view: "raw", before, history_revision },
        },
      }),
    );
    for (const run of window.runs) {
      const pages = await Promise.all(
        run.sealed_page_digests.map((digest) => this.page(id, digest)),
      );
      run.items = [...pages.flatMap((p) => p.items), ...run.active_tail];
    }
    if (window.runs.some((r) => r.items?.some(hasReference))) {
      // ContentRef IDs are opaque. Request the daemon's authorized projection,
      // never a URL or object key supplied by the display item.
      const snapshot = await result(
        api.GET("/api/v1/threads/{id}/display", {
          params: {
            path: { id },
            query: {
              view: "conversation",
              before,
              history_revision: window.history_revision,
            },
          },
        }),
      );
      return snapshot;
    }
    return window;
  }
  private ws?: WebSocket;
  private channel = "";
  private serial = 0;
  private subscribeFocus(after?: string) {
    const id = this.read().id;
    if (!id || this.ws?.readyState !== 1) return;
    this.channel = `focus-${++this.serial}`;
    this.ws.send(
      JSON.stringify({
        op: "subscribe",
        stream: "focus",
        channel: this.channel,
        thread_id: id,
        after,
      }),
    );
  }
  focus(id: string) {
    if (this.channel && this.ws?.readyState === 1)
      this.ws.send(
        JSON.stringify({ op: "unsubscribe", channel: this.channel }),
      );
    this.channel = "";
    this.cursor = undefined;
    this.replaying = false;
    this.set({ online: this.read().online, id });
    this.subscribeFocus();
  }
  connect() {
    let stopped = false,
      timer = 0,
      after: string | undefined;
    const start = () => {
      const ws = socket("/api/v1/realtime/ws");
      this.ws = ws;
      const summary = () =>
        ws.send(
          JSON.stringify({
            op: "subscribe",
            stream: "summary",
            channel: "global",
            after,
          }),
        );
      ws.onopen = () => {
        summary();
        this.subscribeFocus();
      };
      ws.onclose = () => {
        if (stopped || ws !== this.ws) return;
        this.channel = "";
        this.cursor = undefined;
        this.replaying = false;
        this.set({ id: this.read().id, online: false });
        void refresh(`display:${this.read().id ?? ""}`);
        timer = window.setTimeout(start, 2000);
      };
      ws.onmessage = ({ data }) => {
        if (stopped || ws !== this.ws) return;
        const frame: Api["Frame"] = JSON.parse(data);
        const state = this.read(),
          id = state.id ?? "";
        if (frame.channel !== "global" && frame.channel !== this.channel)
          return;
        switch (frame.op) {
          case "summary.open":
            after = frame.cursor;
            this.set({ ...state, online: true });
            break;
          case "summary.reset":
            after = undefined;
            summary();
            void refresh("");
            break;
          case "focus.reset": {
            this.channel = "";
            if (frame.reason === "lagged" && this.cursor) {
              this.replaying = true;
              this.subscribeFocus(this.cursor);
            } else {
              this.set({ id, online: state.online });
              if (this.replaying) this.subscribeFocus();
              this.replaying = false;
              this.cursor = undefined;
              void refresh(`display:${id}`, "thread", "bot");
            }
            break;
          }
          case "summary.invalidation": {
            after = frame.cursor;
            const meta = object(frame.metadata);
            if (meta.counts)
              queries.setQueryData(["summary"], { counts: meta.counts });
            if (frame.kind === "memory") void refresh("memory");
            else if (frame.kind === "draft") void refresh("drafts");
            else if (frame.kind === "inbox") {
              void refresh("inbox");
              if (meta.title) notice.set(String(meta.title));
            } else if (frame.kind === "schedule") void refresh("schedules");
            else if (frame.kind === "mcp") void refresh("mcp", "selectors");
            else if (frame.kind === "account")
              void refresh("accounts", "selectors", "controls");
            else if (frame.kind === "config")
              void refresh(
                "config",
                "selectors",
                "controls",
                "projects",
                "themes",
                "plugins",
                "mcp",
              );
            else void refresh("thread", "runs", "bot", "work", "links");
            break;
          }
          case "focus.snapshot": {
            this.cursor = frame.resume_cursor;
            this.replaying = false;
            const head = object(frame.display);
            queries.setQueryData([`thread:${id}`], frame.thread);
            this.set({
              id,
              online: true,
              focus: frame,
              live:
                typeof head.run_id === "string" &&
                Array.isArray(head.active_tail)
                  ? {
                      run_id: head.run_id,
                      watermark: Number(head.watermark),
                      items: head.active_tail,
                    }
                  : undefined,
            });
            void refresh(`display:${id}`);
            break;
          }
          case "focus.ready":
            this.cursor = frame.resume_cursor;
            this.replaying = false;
            break;
          case "focus.approval_state":
            this.set({ ...state, focus: frame });
            void refresh(`display:${id}`, "thread", "runs", "bot");
            break;
          case "focus.frame": {
            this.cursor = frame.resume_cursor;
            const type = object(frame.event).type;
            const live = fold(state.live, frame);
            this.set({ ...state, live });
            if (type === "RUN_FINISHED" || type === "RUN_ERROR") {
              const channel = this.channel;
              void refresh(`display:${id}`, "thread", "runs", "bot").then(
                () => {
                  const current = this.read();
                  if (this.channel === channel && current.live === live)
                    this.set({ ...current, live: undefined });
                },
              );
            } else if (type === "RUN_STARTED") {
              void refresh(`display:${id}`, "thread", "runs", "bot");
            }
            break;
          }
        }
      };
    };
    start();
    return () => {
      stopped = true;
      clearTimeout(timer);
      this.ws?.close();
      this.ws = undefined;
      this.channel = "";
      this.cursor = undefined;
      this.replaying = false;
      this.set({ online: false });
    };
  }
}
export const realtime = new RealtimeStore();
