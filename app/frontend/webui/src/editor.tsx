import { useEffect, useRef, useState, useSyncExternalStore } from "react";
import type { ReactNode } from "react";
import {
  ArrowUpIcon,
  PaperclipIcon,
  MicrophoneIcon,
  StopIcon,
  XIcon,
} from "@phosphor-icons/react";
import { DraftRoomClient, longPaste } from "./transport/draft";
import { csrf, toBase64 } from "./transport/wire";
import type { Api } from "./transport/wire";
import { IconButton, useLanguage } from "./ui";

type Props = {
  guest?: boolean;
  registerUpload?: (attach: ((file: File) => Promise<void>) | null) => void;
  path: string;
  promote?: (id: string) => void;
  send: (room: DraftRoomClient) => Promise<void>;
  upload: (
    file: File,
    room: DraftRoomClient,
  ) => Promise<Api["Attachment"] | void>;
  transfer?: File;
  replicas?: Map<string, DraftRoomClient>;
  onClose?: () => void;
  before?: ReactNode;
  actions?: (room: DraftRoomClient) => ReactNode;
  dictate?: (wav: string) => Promise<string>;
  commands?: {
    name: string;
    label: string;
    args?: boolean;
    run: (room: DraftRoomClient, arg: string) => void;
  }[];
  peerCommands?: boolean;
  extras?: (room: DraftRoomClient) => ReactNode;
  stop?: () => Promise<unknown>;
};
export async function uploadFile(path: string, file: File) {
  if (file.size > 10 * 1024 * 1024) throw Error("Maximum file size: 10 MiB");
  const query = new URLSearchParams({
    filename: file.name,
    media_type: file.type || "application/octet-stream",
  });
  const res = await fetch(`${path}?${query}`, {
    method: "POST",
    headers: { ...csrf, "Content-Type": "application/octet-stream" },
    body: file,
  });
  if (!res.ok) throw Error(`Upload failed (${res.status})`);
  return (await res.json()) as Api["Attachment"];
}
// In-memory only: no owner draft or options ever enter browser storage. A
// returning room reconciles its unacknowledged operations by state vector.
const recovering = new Map<string, DraftRoomClient>();
export default function Editor(props: Props) {
  const replicas = props.replicas ?? recovering;
  const [room] = useState(
      () => replicas.get(props.path) ?? new DraftRoomClient(),
    ),
    [pending, setPending] = useState(false),
    [failure, fail] = useState(""),
    [dismiss, hide] = useState("");
  const input = useRef<HTMLTextAreaElement>(null),
    file = useRef<HTMLInputElement>(null),
    current = useRef(props);
  current.current = props;
  const t = useLanguage(),
    state = useSyncExternalStore(room.subscribe, room.read);
  useEffect(() => {
    replicas.delete(props.path);
    const close = room.connect(
      props.path,
      (id) => current.current.promote?.(id),
      () => current.current.onClose?.(),
    );
    return () => {
      close();
      if (room.dirty && !room.read().error) replicas.set(props.path, room);
      else room.destroy();
    };
  }, [room, props.path, replicas]);
  const ghost =
    !state.text && !state.attachments.length && state.prediction !== dismiss
      ? state.prediction
      : "";
  const ready = state.phase === "Ready",
    empty = !state.text.trim() && !state.attachments.length;
  const locked =
    pending || ["Syncing", "Rejected", "Detached"].includes(state.phase);
  async function action(fn: () => Promise<unknown>) {
    if (pending) return;
    setPending(true);
    fail("");
    try {
      await fn();
    } catch (e) {
      fail(String(e));
    } finally {
      setPending(false);
    }
  }
  const slash =
    !state.attachments.length &&
    /^\/([\w-]*)(?:[ \t]+([^\n]*))?$/.exec(state.text);
  const suggestions =
    slash &&
    props.commands?.filter(
      (item) =>
        slash[2] ? item.args && item.name === slash[1] : item.name.startsWith(slash[1]),
    );
  function choose(command: NonNullable<Props["commands"]>[number], arg = "") {
    room.edit("");
    command.run(room, arg);
    input.current?.focus();
  }
  function submit(peer = false) {
    if (!ready || empty) return;
    if (!peer && slash) {
      const local = props.commands?.find(
        (item) => item.name === slash[1] && (!slash[2] || item.args),
      );
      if (local) {
        choose(local, slash[2]?.trim());
        return;
      }
    }
    void action(() => props.send(room));
  }
  function accept() {
    room.edit(ghost);
    input.current?.focus();
  }
  const attach = (f: File) =>
    action(async () => {
      if (state.attachments.length >= 8)
        throw Error(t("Eight attachments maximum", "最多可添加八个附件"));
      const data = await props.upload(f, room);
      if (data) {
        room.attach(data.attachment_id);
        names.current.set(data.attachment_id, f.name);
      }
    });
  const latestAttach = useRef(attach);
  latestAttach.current = attach;
  useEffect(() => {
    if (ready && !pending)
      props.registerUpload?.((file) => latestAttach.current(file));
    return () => props.registerUpload?.(null);
  }, [ready, pending, props.registerUpload]);
  const names = useRef(new Map<string, string>());
  const transferred = useRef(false);
  useEffect(() => {
    if (ready && props.transfer && !transferred.current) {
      transferred.current = true;
      void attach(props.transfer);
    }
  }, [ready, props.transfer]);
  return (
    <div className="composer">
      {props.before}
      {props.extras?.(room)}
      {state.error || failure ? (
        <p role="alert">{state.error || failure}</p>
      ) : null}
      {state.phase === "Rejected" && (
        <button
          onClick={() =>
            void action(async () => {
              if (state.text) await navigator.clipboard.writeText(state.text);
              location.reload();
            })
          }
        >
          {t("Copy text and reopen", "复制文本并重新打开")}
        </button>
      )}
      <div className="chips">
        {state.attachments.map((a) => (
          <button key={a.key} onClick={() => room.remove(a.key)}>
            <PaperclipIcon />
            <span className="truncate">
              {names.current.get(a.id) ?? a.id.slice(0, 16)}
            </span>
            <XIcon />
          </button>
        ))}
      </div>
      {suggestions && suggestions.length > 0 && (
        <div
          className="composer-commands"
          role="group"
          aria-label={t("Harness commands", "宿主命令")}
        >
          {suggestions.map((item) => (
            <button
              type="button"
              key={item.name}
              disabled={!ready || locked}
              onClick={() => choose(item, slash ? slash[2]?.trim() : undefined)}
            >
              /{item.name} · {item.label} <small>Harness</small>
            </button>
          ))}
          {props.peerCommands && slash?.[1] && (
            <button
              type="button"
              disabled={!ready || locked}
              onClick={() => submit(true)}
            >
              {t("Send as ACP peer command", "发送给 ACP 对端")}
            </button>
          )}
        </div>
      )}
      <textarea
        aria-label={t("Message", "消息")}
        ref={input}
        rows={1}
        value={state.text}
        readOnly={locked}
        placeholder={
          ghost ||
          (props.guest
            ? t("Ask anything", "输入消息")
            : t(
                "Ask anything, @ for files, $ for skills",
                "输入消息，@ 选择文件，$ 选择技能",
              ))
        }
        style={{
          minHeight: ghost
            ? `${Math.min(8, Math.ceil(ghost.length / 50) + 1) * 24}px`
            : undefined,
        }}
        onChange={(e) => room.edit(e.target.value)}
        onKeyDown={(e) => {
          if (locked || e.nativeEvent.isComposing) return;
          if (ghost && e.key === "Tab" && !e.shiftKey) {
            e.preventDefault();
            accept();
          }
          if (ghost && e.key === "Escape") {
            e.stopPropagation();
            hide(ghost);
          }
          if (
            e.key === "Enter" &&
            !e.shiftKey &&
            !matchMedia("(pointer:coarse)").matches
          ) {
            e.preventDefault();
            submit();
          }
        }}
        onPaste={(e) => {
          const f = e.clipboardData.files[0],
            text = e.clipboardData.getData("text/plain");
          if (f || longPaste(text)) {
            e.preventDefault();
            void attach(
              f ?? new File([text], "paste.txt", { type: "text/plain" }),
            );
          }
        }}
      />
      {ghost && (
        <div className="row quiet">
          <button onClick={accept}>
            {matchMedia("(pointer:coarse)").matches
              ? t("Use suggestion", "采用建议")
              : "Tab"}
          </button>
          <button onClick={() => hide(ghost)}>{t("Dismiss", "忽略")}</button>
        </div>
      )}
      <div className="row tools">
        <input
          hidden
          type="file"
          ref={file}
          onChange={(e) => {
            const f = e.target.files?.[0];
            if (f) void attach(f);
            e.target.value = "";
          }}
        />
        <IconButton
          label={t("Attach file", "添加附件")}
          disabled={locked}
          onClick={() => file.current?.click()}
        >
          <PaperclipIcon />
        </IconButton>
        {props.actions?.(room)}
        <span className="spacer" />
        {props.dictate && navigator.mediaDevices && (
          <Mic
            disabled={locked}
            finish={(wav) =>
              action(async () => {
                room.edit(room.read().text + (await props.dictate!(wav)));
              })
            }
            fail={fail}
          />
        )}
        {props.stop && (
          <IconButton
            label={t("Stop", "停止")}
            onClick={() => action(props.stop!)}
          >
            <StopIcon weight="fill" />
          </IconButton>
        )}
        <IconButton
          label={t("Send", "发送")}
          className="icon send primary"
          disabled={pending || !ready || empty}
          onClick={() => submit()}
        >
          <ArrowUpIcon weight="bold" />
        </IconButton>
      </div>
      {["Detached", "Rejected"].includes(state.phase) && (
        <small role="status">{t("Draft disconnected", "草稿已断开")}</small>
      )}
    </div>
  );
}
function Mic({
  finish,
  fail,
  disabled,
}: {
  finish: (wav: string) => void;
  fail: (message: string) => void;
  disabled: boolean;
}) {
  const t = useLanguage();
  const [active, set] = useState(false),
    stop = useRef<((save: boolean) => void) | null>(null);
  useEffect(() => () => stop.current?.(false), []);
  async function start() {
    if (active) {
      stop.current?.(true);
      return;
    }
    let context: AudioContext | undefined, stream: MediaStream | undefined;
    try {
      stream = await navigator.mediaDevices.getUserMedia({ audio: true });
      context = new AudioContext({ sampleRate: 16000 });
      await context.audioWorklet.addModule("/dictation-recorder.js");
      const worklet = new AudioWorkletNode(context, "owl-dictation");
      const source = context.createMediaStreamSource(stream);
      const samples: number[] = [];
      worklet.port.onmessage = (e) => {
        if (samples.length < 16000 * 120) samples.push(...e.data);
      };
      source.connect(worklet);
      worklet.connect(context.destination);
      set(true);
      stop.current = (save) => {
        source.disconnect();
        worklet.disconnect();
        stream?.getTracks().forEach((t) => t.stop());
        void context?.close();
        stop.current = null;
        set(false);
        if (save) finish(wav16(samples));
      };
    } catch (error) {
      stream?.getTracks().forEach((t) => t.stop());
      void context?.close();
      fail(String(error));
    }
  }
  return (
    <>
      {active && (
        <button onClick={() => stop.current?.(false)}>
          {t("Cancel", "取消")}
        </button>
      )}
      <IconButton
        label={
          active ? t("Stop dictation", "停止听写") : t("Dictate", "语音听写")
        }
        disabled={disabled}
        aria-pressed={active}
        onClick={start}
      >
        {active ? <StopIcon /> : <MicrophoneIcon />}
      </IconButton>
    </>
  );
}
function wav16(samples: number[]) {
  const bytes = new Uint8Array(44 + samples.length * 2),
    v = new DataView(bytes.buffer);
  const label = (pos: number, text: string) =>
    bytes.set(new TextEncoder().encode(text), pos);
  label(0, "RIFF");
  v.setUint32(4, bytes.length - 8, true);
  label(8, "WAVEfmt ");
  v.setUint32(16, 16, true);
  v.setUint16(20, 1, true);
  v.setUint16(22, 1, true);
  v.setUint32(24, 16000, true);
  v.setUint32(28, 32000, true);
  v.setUint16(32, 2, true);
  v.setUint16(34, 16, true);
  label(36, "data");
  v.setUint32(40, bytes.length - 44, true);
  samples.forEach((s, i) =>
    v.setInt16(44 + i * 2, Math.max(-1, Math.min(s, 1)) * 32767, true),
  );
  return toBase64(bytes);
}
