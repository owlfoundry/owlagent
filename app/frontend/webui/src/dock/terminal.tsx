import { useEffect, useRef, useState, useSyncExternalStore } from "react";
import { Terminal } from "@xterm/xterm";
import { FitAddon } from "@xterm/addon-fit";
import { SearchAddon } from "@xterm/addon-search";
import { WebLinksAddon } from "@xterm/addon-web-links";
import "@xterm/xterm/css/xterm.css";
import { Store, socket, enc, result, idPath } from "../transport/wire";
import type { Api } from "../transport/wire";
import { api, refresh, useData, useWorkspace } from "../transport/owner";
import { Action, IconButton, useLanguage } from "../ui";
type NoticeKind = "connection" | "runtime" | "action";
type TerminalNotice =
  | { type: "disconnected" | "reconnecting" | "gap" }
  | { type: "exit"; code: number }
  | { type: "error"; code: string };
function noticeLabel(notice: TerminalNotice, t: ReturnType<typeof useLanguage>) {
  switch (notice.type) {
    case "disconnected":
      return t("Terminal is disconnected", "终端连接已断开");
    case "reconnecting":
      return t("Reconnecting to terminal…", "正在重新连接终端…");
    case "gap":
      return t("Earlier output no longer retained", "较早的输出已被清理");
    case "exit":
      return t(`Exited (${notice.code})`, `已退出（${notice.code}）`);
    case "error":
      return notice.code;
  }
}
class TerminalClient extends Store<{
  epoch?: number;
  connected?: boolean;
  exit?: number;
  notices: Partial<Record<NoticeKind, TerminalNotice>>;
}> {
  private ws?: WebSocket;
  private offset = 0;
  constructor() {
    super({ notices: {} });
  }
  notice(kind: NoticeKind, message?: TerminalNotice) {
    const state = this.read();
    if (state.notices[kind] !== message)
      this.set({ ...state, notices: { ...state.notices, [kind]: message } });
  }
  send = (value: Api["PtyCommand"]) => {
    if (this.ws?.readyState === 1) this.ws.send(JSON.stringify(value));
    else if (value.type === "control")
      this.notice("action", { type: "disconnected" });
  };
  attach(id: string, terminal: Terminal) {
    let disposed = false,
      exited = false,
      retry = 0,
      offline = 0,
      buffer = "";
    let decoder = new TextDecoder();
    const connect = () => {
      const ws = socket(
        `/api/v1/host/pty/${enc(id)}/ws?after_offset=${this.offset}`,
      );
      this.ws = ws;
      ws.onclose = () => {
        if (disposed || exited || ws !== this.ws) return;
        this.set({ ...this.read(), connected: false, epoch: undefined });
        // A short transport interruption should not flash a reconnect banner.
        if (!offline)
          offline = window.setTimeout(() => {
            offline = 0;
            this.notice("connection", { type: "reconnecting" });
          }, 2400);
        retry = window.setTimeout(connect, 1000);
      };
      ws.onmessage = (e) => {
        if (disposed || exited || ws !== this.ws) return;
        const f: Api["PtyEvent"] = JSON.parse(e.data);
        switch (f.type) {
          case "state": {
            clearTimeout(offline);
            offline = 0;
            this.notice("connection");
            const state = this.read();
            if (f.exit_code != null) {
              exited = true;
              const tail = buffer + decoder.decode();
              if (tail) terminal.write(tail);
              buffer = "";
              this.set({
                ...state,
                connected: false,
                epoch: undefined,
                exit: f.exit_code,
              });
              this.notice("runtime", { type: "exit", code: f.exit_code });
              ws.close();
              void refresh("pty");
            } else if (
              !state.connected ||
              state.epoch !== (f.controlling ? f.control_epoch : undefined)
            ) {
              this.set({
                ...state,
                connected: true,
                epoch: f.controlling ? f.control_epoch : undefined,
              });
            }
            break;
          }
          case "error":
            this.notice("action", { type: "error", code: f.code });
            break;
          case "gap":
            this.notice("runtime", { type: "gap" });
            buffer = "";
            decoder = new TextDecoder();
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
      clearTimeout(retry);
      clearTimeout(offline);
      buffer = "";
      if (this.ws) {
        this.ws.onmessage = null;
        this.ws.onclose = null;
        this.ws.close();
        this.ws = undefined;
      }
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
  const [closeError, setCloseError] = useState("");
  async function closeTerminal(session: Api["PtySession"]) {
    if (
      session.exit_code == null &&
      !confirm(t("Close this running terminal?", "关闭这个运行中的终端？"))
    )
      return;
    try {
      const request = await api.DELETE("/api/v1/host/pty/{id}", {
        params: idPath(session.id),
      });
      if (request.response.status !== 404)
        await result(Promise.resolve(request));
      set((current) => (current === session.id ? "" : current));
      await refresh("pty");
    } catch (error) {
      setCloseError(String(error));
    }
  }
  return (
    <>
      <div className="row">
        <select
          aria-label={t("Working directory", "工作目录")}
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
      <div className="row wrap" aria-label={t("Terminal sessions", "终端会话")}>
        {sessions.data?.map((session) => (
          <div
            className="terminal-tab"
            key={session.id}
            onMouseDown={(event) => {
              if (event.button === 1) event.preventDefault();
            }}
            onAuxClick={(event) => {
              if (event.button === 1) void closeTerminal(session);
            }}
          >
            <button
              aria-pressed={session.id === id}
              onClick={() => {
                setCloseError("");
                set(session.id);
              }}
            >
              {session.cwd.split(/[\\/]/).pop()} · {session.id.slice(-6)}
            </button>
            <IconButton
              label={t(
                `Close terminal ${session.id.slice(-6)}`,
                `关闭终端 ${session.id.slice(-6)}`,
              )}
              onClick={() => void closeTerminal(session)}
            >
              ×
            </IconButton>
          </div>
        ))}
      </div>
      {id ? (
        <Session
          key={id}
          id={id}
          closeError={closeError}
          dismissClose={() => setCloseError("")}
        />
      ) : (
        closeError && (
          <button className="terminal-notice" onClick={() => setCloseError("")}>
            {closeError} ×
          </button>
        )
      )}
    </>
  );
}
function Session({
  id,
  closeError,
  dismissClose,
}: {
  id: string;
  closeError: string;
  dismissClose: () => void;
}) {
  const ref = useRef<HTMLDivElement>(null),
    input = useRef<HTMLTextAreaElement | undefined>(undefined),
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
    input.current = terminal.textarea;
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
  const inputLabel = t("Terminal input", "终端输入");
  useEffect(() => {
    input.current?.setAttribute("aria-label", inputLabel);
  }, [id, inputLabel]);
  return (
    <>
      <div className="row">
        <small>
          {state.exit != null
            ? t("Exited", "已退出")
            : state.epoch != null
              ? t("In control", "已接管")
              : state.connected
                ? t("Read only", "只读")
                : t("Connecting…", "正在连接…")}
        </small>
        <button
          disabled={!state.connected || state.epoch != null}
          onClick={() => client.send({ type: "control" })}
        >
          {t("Take control", "接管")}
        </button>
      </div>
      <div className="terminal-viewport">
        <div ref={ref} className="terminal" />
        <div className="terminal-notices" aria-live="polite">
          {Object.entries(state.notices).map(
            ([kind, message]) =>
              message && (
                <button
                  key={kind}
                  className="terminal-notice"
                  onClick={() => client.notice(kind as NoticeKind)}
                >
                  {noticeLabel(message, t)} ×
                </button>
              ),
          )}
          {closeError && (
            <button className="terminal-notice" onClick={dismissClose}>
              {closeError} ×
            </button>
          )}
        </div>
      </div>
      <input
        type="search"
        placeholder={t("Search output", "搜索输出")}
        onChange={(e) => search.findNext(e.target.value)}
      />
    </>
  );
}
