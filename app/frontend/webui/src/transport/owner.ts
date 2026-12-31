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
  delta?: string;
}> {
  private pages = new Map<string, Api["DisplayPage"]>();
  constructor() {
    super({ online: false });
  }
  async page(id: string, digest: string) {
    const key = `${id}:${digest}`;
    const page =
      this.pages.get(key) ??
      (await result(
        api.GET("/api/v1/threads/{id}/display/pages/{digest}", {
          params: { path: { id, digest } },
        }),
      ));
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
    return window;
  }
  connect(id: string) {
    let stopped = false,
      ws: WebSocket,
      timer = 0,
      after: string | undefined;
    this.set({ online: false });
    const start = () => {
      ws = socket("/api/v1/realtime/ws");
      const subscribe = () => {
        ws.send(
          JSON.stringify({
            op: "subscribe",
            stream: "summary",
            channel: "global",
            after,
          }),
        );
        if (id)
          ws.send(
            JSON.stringify({
              op: "subscribe",
              stream: "focus",
              channel: "focus",
              thread_id: id,
            }),
          );
      };
      ws.onopen = subscribe;
      ws.onclose = () => {
        if (!stopped) {
          this.set({ ...this.read(), online: false });
          timer = window.setTimeout(start, 2000);
        }
      };
      ws.onmessage = ({ data }) => {
        if (stopped) return;
        const frame: Api["Frame"] = JSON.parse(data);
        switch (frame.op) {
          case "summary.open":
            after = frame.cursor;
            this.set({ ...this.read(), online: true });
            break;
          case "summary.reset":
          case "focus.reset":
            after = undefined;
            ws.close();
            void refresh("");
            break;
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
            else void refresh("thread", "runs", "bot", "work", "links");
            break;
          }
          case "focus.snapshot":
            queries.setQueryData([`thread:${id}`], frame.thread);
            this.set({ online: true, focus: frame });
            void refresh(`display:${id}`);
            break;
          case "focus.approval_state":
            this.set({ online: true, focus: frame });
            void refresh(`display:${id}`, "thread", "runs", "bot");
            break;
          case "focus.frame": {
            const ev = object(frame.event);
            if (
              ev.type === "RUN_STARTED" ||
              ev.type === "RUN_FINISHED" ||
              ev.type === "RUN_ERROR"
            ) {
              this.set({ ...this.read(), delta: undefined });
              void refresh(`display:${id}`, "thread", "runs", "bot");
            }
            if (ev.type === "TEXT_MESSAGE_CONTENT")
              this.set({
                ...this.read(),
                delta: (this.read().delta ?? "") + String(ev.delta),
              });
            break;
          }
        }
      };
    };
    start();
    return () => {
      stopped = true;
      clearTimeout(timer);
      ws.close();
    };
  }
}
export const realtime = new RealtimeStore();
