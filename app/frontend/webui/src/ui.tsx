import { useEffect, useState, useSyncExternalStore } from "react";
import type { ReactNode, ButtonHTMLAttributes } from "react";
import { Store, socket } from "./transport/wire";
export const locale = new Store(
  navigator.language.toLowerCase().startsWith("zh") ? "zh-CN" : "en",
);
export function useLanguage() {
  const lang = useSyncExternalStore(locale.subscribe, locale.read);
  return (en: string, zh: string) => (lang === "zh-CN" ? zh : en);
}
export function IconButton({
  label,
  children,
  ...props
}: ButtonHTMLAttributes<HTMLButtonElement> & { label: string }) {
  return (
    <button
      type="button"
      className="icon"
      title={label}
      aria-label={label}
      {...props}
    >
      {children}
    </button>
  );
}
export function Action({
  run,
  children,
  disabled,
  ...props
}: Omit<ButtonHTMLAttributes<HTMLButtonElement>, "onClick"> & {
  run: () => Promise<unknown>;
}) {
  const [busy, set] = useState(false),
    [error, fail] = useState("");
  return (
    <>
      <button
        type="button"
        {...props}
        disabled={disabled || busy}
        aria-busy={busy}
        onClick={async () => {
          set(true);
          fail("");
          try {
            await run();
          } catch (e) {
            fail(String(e));
          } finally {
            set(false);
          }
        }}
      >
        {children}
      </button>
      {error && <span role="alert">{error}</span>}
    </>
  );
}
export function State({
  query,
  children,
}: {
  query: { isPending: boolean; error: Error | null; refetch: () => unknown };
  children: ReactNode;
}) {
  const t = useLanguage();
  return query.error ? (
    <p role="alert">
      {query.error.message}{" "}
      <button onClick={() => query.refetch()}>{t("Retry", "重试")}</button>
    </p>
  ) : query.isPending ? (
    <p className="quiet">{t("Loading…", "正在加载…")}</p>
  ) : (
    children
  );
}
export class PresenceClient extends Store<string[]> {
  constructor() {
    super([]);
  }
  connect(id: string, base: string) {
    const ws = socket(base),
      update = () => {
        if (ws.readyState === 1)
          ws.send(
            JSON.stringify({
              name: "Web",
              color: "#6476b5",
              foreground: !document.hidden,
              page: id ? { kind: "thread", id } : { kind: "workbench" },
            }),
          );
      };
    ws.onopen = update;
    ws.onmessage = (e) => {
      const frame = JSON.parse(e.data);
      this.set(
        frame.same_page
          .filter(
            (p: { participant_id: string }) =>
              p.participant_id !== frame.participant_id,
          )
          .map((p: { name: string }) => p.name),
      );
    };
    const timer = setInterval(update, 15000);
    document.addEventListener("visibilitychange", update);
    return () => {
      clearInterval(timer);
      document.removeEventListener("visibilitychange", update);
      ws.close();
    };
  }
}
export function Presence({ id, path }: { id: string; path: string }) {
  const [client] = useState(() => new PresenceClient());
  useEffect(() => client.connect(id, path), [client, id, path]);
  const peers = useSyncExternalStore(client.subscribe, client.read),
    t = useLanguage();
  return peers.length ? (
    <small title={peers.join(", ")}>
      {peers.length} {t("online", "人在线")}
    </small>
  ) : null;
}
