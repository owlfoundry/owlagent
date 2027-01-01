import { useEffect, useState, useSyncExternalStore } from "react";
import type { PointerEvent, KeyboardEvent, WheelEvent } from "react";
import { api, useData } from "../transport/owner";
import { enc, socket, Store } from "../transport/wire";
import { State, useLanguage, statusLabel } from "../ui";
type View = {
  image?: string;
  epoch?: number;
  tabs?: { id: string; title: string; url: string }[];
  target?: string;
  status: string;
};
class BrowserViewerClient extends Store<View> {
  private ws?: WebSocket;
  constructor() {
    super({ status: "" });
  }
  connect(id: string) {
    if (!id) {
      this.set({ status: "" });
      return;
    }
    let retry = 0,
      delay = 500,
      image = "";
    const open = () => {
      const ws = socket(`/api/v1/browsers/${enc(id)}/viewer/ws`);
      this.ws = ws;
      this.set({ status: "Connecting…" });
      ws.onopen = () => {
        if (this.ws === ws) this.set({ status: "Viewing" });
      };
      ws.onclose = () => {
        if (ws !== this.ws) return;
        URL.revokeObjectURL(image);
        this.set({ status: "reconnecting" });
        retry = window.setTimeout(open, delay);
        delay = Math.min(delay * 2, 15000);
      };
      ws.onmessage = (e) => {
        if (ws !== this.ws) return;
        delay = 500;
        const state = this.read();
        if (e.data instanceof Blob) {
          URL.revokeObjectURL(image);
          image = URL.createObjectURL(
            new Blob([e.data], { type: "image/jpeg" }),
          );
          this.set({ ...state, image });
          return;
        }
        const f = JSON.parse(e.data);
        if (f.type === "control")
          this.set({
            ...state,
            epoch: f.epoch,
            status: f.epoch != null ? "in_control" : "viewing",
          });
        if (f.type === "state")
          this.set({ ...state, tabs: f.tabs, target: f.target });
        if (f.type === "error") this.set({ ...state, status: f.code });
      };
    };
    open();
    const timer = setInterval(() => {
      if (!document.hidden && this.read().epoch != null)
        this.send({ type: "renew" });
    }, 120000);
    return () => {
      clearInterval(timer);
      URL.revokeObjectURL(image);
      clearTimeout(retry);
      const ws = this.ws;
      this.ws = undefined;
      ws?.close();
    };
  }
  send(message: object) {
    if (this.ws?.readyState === 1)
      this.ws.send(
        JSON.stringify({ ...message, epoch: this.read().epoch ?? undefined }),
      );
  }
}
const modifiers = (e: PointerEvent | WheelEvent | KeyboardEvent) =>
  +e.altKey | (+e.ctrlKey << 1) | (+e.metaKey << 2) | (+e.shiftKey << 3);
export default function BrowserViewer() {
  const [id, set] = useState(""),
    [note, type] = useState(""),
    [client] = useState(() => new BrowserViewerClient()),
    view = useSyncExternalStore(client.subscribe, client.read),
    t = useLanguage();
  const inventory = useData("browsers", () => api.GET("/api/v1/browsers"));
  useEffect(() => client.connect(id), [client, id]);
  const pointer = (
    e: PointerEvent<HTMLImageElement> | WheelEvent<HTMLImageElement>,
    event: string,
  ) => {
    if (view.epoch == null) return;
    const box = e.currentTarget.getBoundingClientRect();
    const clamp = (n: number) => Math.max(0, Math.min(n, 1));
    client.send({
      type: "pointer",
      event,
      x: clamp((e.clientX - box.left) / box.width),
      y: clamp((e.clientY - box.top) / box.height),
      button: ["left", "middle", "right"][e.button] ?? null,
      buttons: e.buttons & 7,
      modifiers: modifiers(e),
      wheel: "deltaY" in e ? e.deltaY : null,
    });
  };
  const key = (e: KeyboardEvent, down: boolean) => {
    if (view.epoch == null || e.key === "Tab" || e.key === "Escape") return;
    e.preventDefault();
    client.send({
      type: "key",
      down,
      key: e.key,
      code: e.code,
      modifiers: modifiers(e),
    });
  };
  return (
    <State query={inventory}>
      <select
        aria-label={t("Browser", "浏览器")}
        value={id}
        onChange={(e) => set(e.target.value)}
      >
        <option value="">{t("Select browser", "选择浏览器")}</option>
        {inventory.data?.browsers.map((b) => (
          <option key={b.browser_id}>{b.browser_id}</option>
        ))}
      </select>
      {id && (
        <>
          <div className="row">
            <small>{statusLabel(view.status, t)}</small>
            {view.epoch == null ? (
              <button onClick={() => client.send({ type: "takeover" })}>
                {t("Take control", "接管")}
              </button>
            ) : (
              <>
                <input
                  placeholder={t("Handback note", "交还说明")}
                  value={note}
                  onChange={(e) => type(e.target.value)}
                />
                <button
                  onClick={() =>
                    client.send({ type: "handback", note: note || null })
                  }
                >
                  {t("Hand back", "交还")}
                </button>
              </>
            )}
          </div>
          {view.tabs && (
            <select
              aria-label={t("Tab", "标签页")}
              value={view.target}
              disabled={view.epoch == null}
              onChange={(e) =>
                client.send({ type: "select", target: e.target.value })
              }
            >
              {view.tabs.map((tab) => (
                <option key={tab.id} value={tab.id}>
                  {tab.title || tab.url}
                </option>
              ))}
            </select>
          )}
          {view.image && (
            <img
              src={view.image}
              draggable={false}
              tabIndex={0}
              alt={t("Live browser", "实时浏览器")}
              onPointerDown={(e) => {
                e.currentTarget.focus();
                e.currentTarget.setPointerCapture(e.pointerId);
                pointer(e, "down");
              }}
              onPointerUp={(e) => pointer(e, "up")}
              onPointerMove={(e) => pointer(e, "move")}
              onWheel={(e) => pointer(e, "wheel")}
              onContextMenu={(e) => e.preventDefault()}
              onKeyDown={(e) => key(e, true)}
              onKeyUp={(e) => key(e, false)}
            />
          )}
        </>
      )}
    </State>
  );
}
