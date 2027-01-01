import { Component, useEffect, useRef, useState } from "react";
import type { ReactNode } from "react";
import { useNavigate } from "react-router";
import { api, notice, usePlugins } from "../transport/owner";
import { enc, idPath, result, Store } from "../transport/wire";
import type { Api } from "../transport/wire";
import { locale } from "../ui";
export type SlotContext =
  | {
      slot: "composer-action";
      threadId: string;
      insertText: (value: string) => void;
    }
  | { slot: "dock-panel"; threadId: string; pluginId: string }
  | { slot: "message-renderer"; threadId: string; message: unknown }
  | { slot: "status-bar" | "overlay-companion" };
export const environment = new Store({
  theme: "core:light",
  locale: "en",
  reducedMotion: false,
});
export const activity = new Store<{
  state: "idle" | "busy" | "waiting" | "stale";
  threadId?: string;
  notice?: string;
}>({ state: "stale" });
const configs = new Map<string, Store<Api["PluginSettings"]>>();
export function clearPluginConfigs() {
  configs.clear();
}
export function prunePluginConfigs(plugins: Api["PluginSummary"][]) {
  const installed = new Set(plugins.map((plugin) => plugin.id));
  for (const id of configs.keys()) if (!installed.has(id)) configs.delete(id);
}
function observable<T>(store: Store<T>, signal: AbortSignal) {
  return (listener: (value: T) => void) => {
    if (signal.aborted) return () => {};
    const off = store.subscribe(() => {
      try {
        listener(store.read());
      } catch {
        off();
        notice.set("Plugin listener stopped");
      }
    });
    signal.addEventListener("abort", off, { once: true });
    return off;
  };
}
function createSDK(
  plugin: Api["PluginSummary"],
  ctx: SlotContext,
  signal: AbortSignal,
  navigate: (path: string) => void,
) {
  const id = plugin.id,
    prefix = `owl.plugin.${id}.`,
    params = idPath(id);
  const settings =
    configs.get(id) ??
    new Store<Api["PluginSettings"]>({ revision: 0, settings: {}, schema: {} });
  configs.set(id, settings);
  return Object.freeze({
    sdkVersion: 1 as const,
    signal,
    slot: ctx.slot,
    slotContext: Object.freeze(ctx),
    getEnvironment: environment.read,
    subscribeEnvironment: observable(environment, signal),
    getActivity: activity.read,
    subscribeActivity: observable(activity, signal),
    getSettings: () => settings.read().settings,
    subscribeSettings: (fn: (s: unknown) => void) =>
      observable(settings, signal)((s) => fn(s.settings)),
    updateSettings: async (value: unknown) => {
      if (!plugin.has_settings) throw Error("No settings schema");
      const state = settings.read();
      const update = await result(
        api.PUT("/api/v1/plugins/{id}/settings", {
          params,
          body: { settings: value, expected_revision: state.revision },
          signal,
        }),
      );
      settings.set({ ...state, settings: value, revision: update.revision });
    },
    storage: {
      get: (key: string) => localStorage.getItem(prefix + key),
      set: (key: string, value: string) =>
        localStorage.setItem(prefix + key, value),
      remove: (key: string) => localStorage.removeItem(prefix + key),
    },
    assetUrl: (file: string) =>
      `/api/v1/plugins/${enc(id)}/assets?path=${enc(file)}`,
    t: (en: string, zh?: string) => (locale.read() === "zh-CN" && zh ? zh : en),
    actions: {
      navigate: (path: string) => {
        if (/^\/(?!\/|share(?:\/|$))/.test(path)) navigate(path);
      },
      openPluginSettings: () => navigate(`/settings/plugins?plugin=${enc(id)}`),
      toast: notice.set,
    },
  });
}
export type PluginSDK = ReturnType<typeof createSDK>;
class Boundary extends Component<{ children: ReactNode }, { failed: boolean }> {
  state = { failed: false };
  static getDerivedStateFromError() {
    return { failed: true };
  }
  render() {
    return this.state.failed ? null : this.props.children;
  }
}
function Island({
  plugin,
  ctx,
}: {
  plugin: Api["PluginSummary"];
  ctx: SlotContext;
}) {
  const ref = useRef<HTMLDivElement>(null),
    nav = useNavigate(),
    latest = useRef(ctx);
  latest.current = ctx;
  const [error, fail] = useState(false);
  const thread = "threadId" in ctx ? ctx.threadId : "";
  // A new query can return a structurally identical message. Only remount a
  // renderer when its serialized display item actually changes.
  const revision =
    ctx.slot === "message-renderer" ? JSON.stringify(ctx.message) : undefined;
  useEffect(() => {
    const owner = ref.current!,
      root = owner.shadowRoot ?? owner.attachShadow({ mode: "open" }),
      container = document.createElement("div");
    root.replaceChildren(container);
    const lifecycle = new AbortController(),
      signal = lifecycle.signal;
    let unmount: (() => void) | undefined,
      timer = 0;
    const cleanup = () => {
      if (signal.aborted) return;
      lifecycle.abort();
      clearTimeout(timer);
      try {
        unmount?.();
      } catch {
        notice.set(`${plugin.name}: cleanup failed`);
      }
      container.remove();
    };
    async function start() {
      const sdk = createSDK(plugin, latest.current, signal, nav);
      if (plugin.has_settings) {
        const value = await result(
          api.GET("/api/v1/plugins/{id}/settings", {
            params: idPath(plugin.id),
            signal,
          }),
        );
        configs.get(plugin.id)?.set(value);
      }
      if (signal.aborted) return;
      const module = await Promise.race([
        import(/* @vite-ignore */ plugin.entry_url),
        new Promise<never>((_, reject) => {
          timer = window.setTimeout(
            () => reject(Error("Import timed out")),
            10000,
          );
        }),
      ]);
      clearTimeout(timer);
      if (signal.aborted) return;
      const dispose = await module.mount(container, sdk);
      if (typeof dispose === "function") {
        if (signal.aborted) dispose();
        else unmount = dispose;
      }
    }
    void start().catch(() => {
      if (!signal.aborted) {
        cleanup();
        fail(true);
      }
    });
    return cleanup;
  }, [plugin.entry_url, thread, revision]);
  return error ? (
    <small role="status">{plugin.name} unavailable</small>
  ) : (
    <div ref={ref} data-plugin={plugin.id} data-slot={ctx.slot} />
  );
}
export function Slot(ctx: SlotContext) {
  const { data } = usePlugins();
  return data?.plugins
    .filter(
      (p) =>
        p.slots.includes(ctx.slot) &&
        (ctx.slot !== "dock-panel" || p.id === ctx.pluginId),
    )
    .map((plugin) => (
      <Boundary key={plugin.entry_url}>
        <Island plugin={plugin} ctx={ctx} />
      </Boundary>
    ));
}
