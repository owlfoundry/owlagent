import { useEffect, useRef, useState, useSyncExternalStore } from "react";
import { Terminal } from "@xterm/xterm";
import { FitAddon } from "@xterm/addon-fit";
import { SearchAddon } from "@xterm/addon-search";
import { WebLinksAddon } from "@xterm/addon-web-links";
import "@xterm/xterm/css/xterm.css";
import { Store, socket, enc, result, idPath } from "../transport/wire";
import type { Api } from "../transport/wire";
import { api, refresh, useData, useWorkspace } from "../transport/owner";
import { Action, useLanguage } from "../ui";
class TerminalClient extends Store<{ epoch?: number; status: string }> {
  private ws?: WebSocket;
  private offset = 0;
  constructor() {
    super({ status: "Connecting…" });
  }
  send = (value: Api["PtyCommand"]) => {
    if (this.ws?.readyState === 1) this.ws.send(JSON.stringify(value));
  };
  attach(id: string, terminal: Terminal) {
    let disposed = false,
      timer = 0,
      buffer = "";
    const decoder = new TextDecoder();
    const connect = () => {
      const ws = socket(
        `/api/v1/host/pty/${enc(id)}/ws?after_offset=${this.offset}`,
      );
      this.ws = ws;
      ws.onclose = () => {
        if (!disposed) {
          this.set({ status: "Disconnected" });
          timer = window.setTimeout(connect, 2000);
        }
      };
      ws.onmessage = (e) => {
        const f: Api["PtyEvent"] = JSON.parse(e.data);
        switch (f.type) {
          case "state":
            this.set({
              epoch: f.controlling ? f.control_epoch : undefined,
              status:
                f.exit_code != null
                  ? `Exited (${f.exit_code})`
                  : f.controlling
                    ? "In control"
                    : "Read only",
            });
            if (f.exit_code != null) disposed = true;
            break;
          case "error":
            this.set({ status: f.code });
            break;
          case "gap":
            terminal.writeln("[Earlier output no longer retained]");
            buffer = "";
            break;
          case "output":
            this.offset = f.end;
            buffer += decoder.decode(
              Uint8Array.from(atob(f.data), (c) => c.charCodeAt(0)),
              { stream: true },
            );
            if (
              buffer.lastIndexOf("\x1b[?2026h") <=
                buffer.lastIndexOf("\x1b[?2026l") ||
              buffer.length > 1024 * 1024
            ) {
              terminal.write(buffer);
              buffer = "";
            }
            break;
        }
      };
    };
    connect();
    return () => {
      disposed = true;
      clearTimeout(timer);
      this.ws?.close();
    };
  }
}
export default function TerminalPane({ thread }: { thread: string }) {
  const [id, set] = useState(""),
    [chosen, choose] = useState<string>(),
    sessions = useData("pty", () => api.GET("/api/v1/host/pty")),
    { roots, root } = useWorkspace(thread),
    cwd = chosen ?? root ?? "",
    t = useLanguage();
  return (
    <>
      <div className="row">
        <select
          aria-label="Working directory"
          value={cwd}
          onChange={(e) => choose(e.target.value)}
        >
          <option value="">{t("Workspace", "工作区")}</option>
          {roots.data?.entries.map((e) => (
            <option key={e.path}>{e.path}</option>
          ))}
        </select>
        <Action
          disabled={!cwd}
          run={async () => {
            const s = await result(
              api.POST("/api/v1/host/pty", {
                body: { cwd, cols: 80, rows: 24 },
              }),
            );
            set(s.id);
            await refresh("pty");
          }}
        >
          {t("New terminal", "新建终端")}
        </Action>
      </div>
      {sessions.data?.map((s) => (
        <button key={s.id} aria-pressed={s.id === id} onClick={() => set(s.id)}>
          {s.cwd.split("/").pop()} · {s.id.slice(-6)}
        </button>
      ))}
      {id && <Session key={id} id={id} close={() => set("")} />}
    </>
  );
}
function Session({ id, close }: { id: string; close: () => void }) {
  const ref = useRef<HTMLDivElement>(null),
    [client] = useState(() => new TerminalClient()),
    state = useSyncExternalStore(client.subscribe, client.read),
    [search] = useState(() => new SearchAddon()),
    t = useLanguage();
  useEffect(() => {
    const host = ref.current!,
      terminal = new Terminal({
        fontSize: 13,
        fontFamily: "ui-monospace,monospace",
        theme: { background: "#171719", foreground: "#ededed" },
        cursorBlink: true,
      }),
      fit = new FitAddon();
    terminal.loadAddon(fit);
    terminal.loadAddon(search);
    terminal.loadAddon(new WebLinksAddon());
    terminal.open(host);
    fit.fit();
    const off = client.attach(id, terminal);
    terminal.onData((text) => {
      const epoch = client.read().epoch;
      if (epoch != null)
        client.send({ type: "input", control_epoch: epoch, text });
    });
    const resize = () => {
      fit.fit();
      const epoch = client.read().epoch;
      if (epoch != null)
        client.send({
          type: "resize",
          control_epoch: epoch,
          rows: terminal.rows,
          cols: terminal.cols,
        });
    };
    const observer = new ResizeObserver(resize);
    observer.observe(host);
    const unsubscribe = client.subscribe(() => {
      if (client.read().epoch != null) {
        resize();
        terminal.focus();
      }
    });
    return () => {
      unsubscribe();
      off();
      observer.disconnect();
      terminal.dispose();
    };
  }, [id, client, search]);
  return (
    <>
      <div className="row">
        <small>
          {t(
            state.status,
            (
              {
                "In control": "已接管",
                "Read only": "只读",
                Disconnected: "已断开",
                "Connecting…": "正在连接…",
              } as Record<string, string>
            )[state.status] ?? state.status,
          )}
        </small>
        <button onClick={() => client.send({ type: "control" })}>
          {t("Take control", "接管")}
        </button>
        <Action
          run={async () => {
            await result(
              api.DELETE("/api/v1/host/pty/{id}", { params: idPath(id) }),
            );
            close();
            await refresh("pty");
          }}
        >
          {t("End", "结束")}
        </Action>
      </div>
      <div ref={ref} className="terminal" />
      <input
        type="search"
        placeholder={t("Search output", "搜索输出")}
        onChange={(e) => search.findNext(e.target.value)}
      />
    </>
  );
}
