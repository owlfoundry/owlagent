import { Dialog } from "@base-ui/react/dialog";
import { useEffect, useRef, useState } from "react";
import { api } from "./transport/owner";
import { csrf, enc, idPath, result } from "./transport/wire";
import type { Api } from "./transport/wire";
import { useLanguage } from "./ui";
import { sideCancellation } from "./side-cancel";

type Turn = { id: string; question: string; answer: string; status?: string };

export async function* sideEvents(body: ReadableStream<Uint8Array>) {
  const reader = body.getReader();
  const decoder = new TextDecoder();
  let rest = "";
  try {
    for (;;) {
      const { value, done } = await reader.read();
      if (done) break;
      rest += decoder.decode(value, { stream: true });
      for (;;) {
        const end = /\r?\n\r?\n/.exec(rest);
        if (!end) break;
        const data = rest
          .slice(0, end.index)
          .split(/\r?\n/)
          .filter((line) => line.startsWith("data:"))
          .map((line) => line.slice(5).replace(/^ /, ""))
          .join("\n");
        rest = rest.slice(end.index + end[0].length);
        if (data) yield JSON.parse(data) as Api["SideEvent"];
      }
    }
  } finally {
    await reader.cancel().catch(() => {});
    reader.releaseLock();
  }
}

export function useSideConversation(id: string) {
  const t = useLanguage();
  const [open, setOpen] = useState(false);
  const [draft, edit] = useState("");
  const [turns, setTurns] = useState<Turn[]>([]);
  const [side, setSide] = useState<Api["SideAdmission"]>();
  const [working, setWorking] = useState(false);
  const [stopping, setStopping] = useState(false);
  const [error, setError] = useState("");
  const request = useRef<{
    controller: AbortController;
    id: string;
    active?: Api["SideAdmission"];
  } | null>(null);
  useEffect(() => () => request.current?.controller.abort(), []);

  const stopFirst = t(
    "Stop the active side turn before asking a new question.",
    "请先停止当前旁聊回复，再提问。",
  );

  async function ask(question: string, sideId?: string) {
    if (request.current) return;
    const controller = new AbortController();
    const turn = crypto.randomUUID();
    const pending = {
      controller,
      id: turn,
      active: undefined as Api["SideAdmission"] | undefined,
    };
    request.current = pending;
    setWorking(true);
    setError("");
    let ended = false;
    const update = (change: (row: Turn) => Turn) =>
      setTurns((rows) =>
        rows.map((row) => (row.id === turn ? change(row) : row)),
      );
    try {
      const response = await fetch(`/api/v1/threads/${enc(id)}/side`, {
        method: "POST",
        headers: {
          ...csrf,
          Accept: "text/event-stream",
          "Content-Type": "application/json",
        },
        body: JSON.stringify({
          question,
          side_id: sideId,
          request_id: turn,
        } satisfies Api["SidePrompt"]),
        signal: controller.signal,
      });
      if (!response.ok) {
        const error = (await response.json().catch(() => null)) as {
          code?: string;
        } | null;
        if (sideId && response.status === 404) setSide(undefined);
        throw Error(
          error?.code === "side_turn_conflict"
            ? stopFirst
            : error?.code || `Side chat (${response.status})`,
        );
      }
      if (!response.body)
        throw Error(t("Side stream is empty", "旁聊连接为空"));
      for await (const event of sideEvents(response.body)) {
        switch (event.kind) {
          case "admission": {
            if (!event.accepted)
              throw Error(t("Side turn was not accepted", "旁聊请求未受理"));
            setSide(event);
            if (event.turn_id) pending.active = event;
            const next = question ? [{ id: turn, question, answer: "" }] : [];
            setTurns((rows) => (sideId ? [...rows, ...next] : next));
            if (question)
              edit((text) => (text.trim() === question ? "" : text));
            break;
          }
          case "text":
            update((row) => ({ ...row, answer: row.answer + event.delta }));
            break;
          case "cancelled":
            update((row) => ({ ...row, status: t("Stopped", "已停止") }));
            ended = true;
            break;
          case "failed":
            throw Error(event.message);
          case "done":
            ended = true;
            break;
        }
      }
      if (!ended) throw Error(t("Side stream ended early", "旁聊连接提前关闭"));
    } catch (e) {
      if (!controller.signal.aborted) setError(String(e));
    } finally {
      request.current = null;
      setWorking(false);
    }
  }

  function show(question?: string) {
    setOpen(true);
    if (question) {
      edit(question);
      if (request.current) setError(stopFirst);
      else void ask(question);
    } else if (!side) void ask("");
  }

  async function stop() {
    const pending = request.current;
    if (!pending || stopping) return;
    const body = sideCancellation(pending);
    setStopping(true);
    try {
      const cancel = api.POST("/api/v1/threads/{id}/side/cancel", {
        params: idPath(id),
        body,
      });
      if (!body.side_id) pending.controller.abort();
      await result(cancel);
    } catch (e) {
      setError(String(e));
    } finally {
      setStopping(false);
    }
  }

  return {
    show,
    drawer: (
      <Dialog.Root open={open} onOpenChange={setOpen}>
        <Dialog.Portal>
          <Dialog.Backdrop className="shade" />
          <Dialog.Popup className="dialog chat-drawer">
            <header className="row">
              <Dialog.Title>{t("Side chat", "旁聊")}</Dialog.Title>
              <span className="spacer" />
              <Dialog.Close className="button">
                {t("Close", "关闭")}
              </Dialog.Close>
            </header>
            <Dialog.Description>
              {t(
                "Uses a snapshot of this conversation without changing it.",
                "基于本对话的快照，不修改主对话。",
              )}
            </Dialog.Description>
            <div
              className="side-turns"
              aria-label={t("Side transcript", "旁聊记录")}
            >
              {turns.map((row) => (
                <section key={row.id}>
                  <strong>{row.question}</strong>
                  <p>{row.answer}</p>
                  {row.status && <small>{row.status}</small>}
                </section>
              ))}
            </div>
            {error && <p role="alert">{error}</p>}
            <form
              onSubmit={(e) => {
                e.preventDefault();
                if (draft.trim()) void ask(draft.trim(), side?.side_id);
              }}
            >
              <textarea
                aria-label={t("Side question", "旁聊问题")}
                value={draft}
                onChange={(e) => edit(e.target.value)}
              />
              <div className="row wrap">
                <button
                  type="button"
                  disabled={working}
                  onClick={() => void ask("")}
                >
                  {t("New side chat", "新建旁聊")}
                </button>
                <span className="spacer" />
                {working && (
                  <button
                    type="button"
                    disabled={stopping}
                    onClick={() => void stop()}
                  >
                    {t("Stop side turn", "停止旁聊回复")}
                  </button>
                )}
                <button type="submit" disabled={working || !draft.trim()}>
                  {t("Ask", "提问")}
                </button>
              </div>
            </form>
          </Dialog.Popup>
        </Dialog.Portal>
      </Dialog.Root>
    ),
  };
}
