import * as Y from "yjs";
import * as sync from "y-protocols/sync";
import * as encode from "lib0/encoding";
import * as decode from "lib0/decoding";
import { Store, object, socket, toBase64 } from "./wire.ts";
import type { Api } from "./wire.ts";

const marker = /\uFFFC(inline-[a-f0-9-]{36})\uFFFC/g;
export const longPaste = (value: string) =>
  value.length > 4000 || value.split(/\r?\n/).length > 80;
export function draftParts(
  text: string,
  attachments: Pick<Map<string, string>, "get">,
) {
  const parts: (string | { attachment_id: string })[] = [];
  let cursor = 0;
  for (const token of text.matchAll(marker)) {
    if (cursor < token.index) parts.push(text.slice(cursor, token.index));
    const id = attachments.get(token[1]);
    if (!id || id === "pending" || id === "failed")
      throw Error("Attachment is not ready");
    parts.push({ attachment_id: id });
    cursor = token.index + token[0].length;
  }
  if (cursor < text.length) parts.push(text.slice(cursor));
  return parts;
}
export function packet(
  kind: number,
  seq: number,
  write: (out: encode.Encoder) => void,
) {
  const out = encode.createEncoder();
  encode.writeUint8(out, kind);
  encode.writeVarUint(out, seq);
  encode.writeVarUint(out, 0);
  write(out);
  return encode.toUint8Array(out);
}
export function replaceText(target: Y.Text, value: string) {
  const raw = target.toString(),
    old = raw.replace(marker, "");
  let start = 0,
    end = 0;
  while (
    start < Math.min(old.length, value.length) &&
    old[start] === value[start]
  )
    start++;
  if (start && /[\uD800-\uDBFF]/.test(old[start - 1])) start--;
  while (
    end < Math.min(old.length, value.length) - start &&
    old.at(-1 - end) === value.at(-1 - end)
  )
    end++;
  if (end && /[\uDC00-\uDFFF]/.test(old.at(-end)!)) end--;
  replaceRange(
    target,
    start,
    old.length - end,
    value.slice(start, value.length - end),
  );
}

function rawOffset(raw: string, visible: number, afterAttachments: boolean) {
  let at = visible;
  for (const token of raw.matchAll(marker)) {
    if (token.index > at || (!afterAttachments && token.index === at)) break;
    at += token[0].length;
  }
  return at;
}

function replaceRange(
  target: Y.Text,
  start: number,
  end: number,
  value: string,
) {
  const raw = target.toString();
  // The textarea projects visible UTF-16 text only. Preserve inline tokens,
  // including their CRDT identity, even for a selection spanning attachments.
  const insertion = rawOffset(raw, start, true);
  let removed = 0;
  const ranges: Array<[number, number]> = [];
  let cursor = 0;
  for (const match of raw.matchAll(marker)) {
    const at = match.index - removed;
    const left = Math.max(cursor, start),
      right = Math.min(at, end);
    if (right > left) ranges.push([left + removed, right - left]);
    cursor = at;
    removed += match[0].length;
  }
  const left = Math.max(cursor, start);
  if (left < end) ranges.push([left + removed, end - left]);
  for (const [offset, length] of ranges.reverse())
    target.delete(offset, length);
  if (value) target.insert(insertion, value);
}

export function relativeSelection(target: Y.Text, start: number, end: number) {
  const raw = target.toString();
  const from = Y.createRelativePositionFromTypeIndex(
    target,
    rawOffset(raw, start, true),
  );
  const to =
    start === end
      ? from
      : Y.createRelativePositionFromTypeIndex(
          target,
          rawOffset(raw, end, false),
          -1,
        );
  return { from, to };
}

export function insertSelection(
  target: Y.Text,
  selection: ReturnType<typeof relativeSelection>,
  value: string,
) {
  const doc = target.doc!;
  const from = Y.createAbsolutePositionFromRelativePosition(
    selection.from,
    doc,
  );
  const to = Y.createAbsolutePositionFromRelativePosition(selection.to, doc);
  if (!from || !to || from.type !== target || to.type !== target) return false;
  const raw = target.toString();
  const start = raw.slice(0, from.index).replace(marker, "").length;
  const end = raw.slice(0, to.index).replace(marker, "").length;
  doc.transact(() => replaceRange(target, start, Math.max(start, end), value));
  return true;
}

type Phase =
  "Detached" | "Syncing" | "Ready" | "Dirty" | "AwaitAck" | "Rejected";
type Snapshot = {
  phase: Phase;
  text: string;
  mode: Api["RunMode"];
  attachments: { key: string; id: string }[];
  prediction: string;
  error?: string;
};
export class DraftRoomClient extends Store<Snapshot> {
  private docs = [new Y.Doc(), new Y.Doc()];
  private text = this.docs[0].getText("text");
  private attachments = this.docs[0].getMap<string>("attachments");
  private options = this.docs[1].getMap("options");
  private seq = 0;
  private pending = new Set<number>();
  private waiting = new Set<number>();
  private channel?: WebSocket;
  private guestPrediction = "";
  private error = "";
  private owner = false;
  private uncommitted = false;
  private restored?: {
    draft: string;
    parts: string;
    skills: Api["SkillMention"][];
  };
  get dirty() {
    return this.uncommitted;
  }
  destroy() {
    this.docs.forEach((doc) => doc.destroy());
  }
  id = "";
  constructor() {
    super({
      text: "",
      mode: "normal",
      attachments: [],
      phase: "Detached",
      prediction: "",
    });
    this.listen();
  }
  private listen() {
    this.docs.forEach((doc, kind) =>
      doc.on("update", (delta: Uint8Array, origin: unknown) => {
        if (origin !== this) {
          this.uncommitted = true;
          this.publish("Dirty");
          this.send(kind, (out) => sync.writeUpdate(out, delta), true);
        }
        this.publish();
      }),
    );
  }
  private publish(phase?: Phase) {
    const raw = this.text.toString();
    const status =
      phase ??
      (this.error
        ? "Rejected"
        : this.channel?.readyState !== 1
          ? "Detached"
          : this.waiting.size
            ? "Syncing"
            : this.pending.size
              ? "AwaitAck"
              : "Ready");
    if (status === "Ready") this.uncommitted = false;
    this.set({
      phase: status,
      text: raw.replace(marker, ""),
      attachments: Array.from(raw.matchAll(marker), (m) => ({
        key: m[1],
        id: this.attachments.get(m[1]) ?? "pending",
      })),
      mode: (this.options.get("mode") as Api["RunMode"]) ?? "normal",
      prediction: String(
        object(this.options.get("prediction")).text ?? this.guestPrediction,
      ),
      error: this.error,
    });
  }
  private send(
    kind: number,
    write: (out: encode.Encoder) => void,
    ack = false,
  ) {
    if (this.channel?.readyState !== 1) return;
    const seq = ++this.seq;
    if (ack) this.pending.add(seq);
    this.channel.send(packet(kind, seq, write));
  }
  connect(
    path: string,
    onPromotion: (id: string) => void,
    onDisconnect: () => void,
  ) {
    let stopped = false,
      timer = 0;
    const open = () => {
      const ws = socket(path);
      this.channel = ws;
      ws.binaryType = "arraybuffer";
      this.publish("Syncing");
      ws.onclose = () => {
        if (!stopped) {
          this.publish();
          onDisconnect();
          if (!this.error) timer = window.setTimeout(open, 1800);
        }
      };
      ws.onmessage = ({ data }) => {
        if (stopped || this.channel !== ws) return;
        if (typeof data === "string") {
          const f: Api["DraftFrame"] = JSON.parse(data);
          if (f.op === "hello") {
            if (this.id && f.draft_id !== this.id) {
              if (this.uncommitted || this.text.length) {
                this.error = "Draft changed. Copy unsent text and reopen.";
                ws.close();
                this.publish();
                return;
              }
              // An empty replica can still contain tombstones and mode state.
              this.destroy();
              this.docs = [new Y.Doc(), new Y.Doc()];
              this.text = this.docs[0].getText("text");
              this.attachments = this.docs[0].getMap<string>("attachments");
              this.options = this.docs[1].getMap("options");
              this.listen();
            }
            this.id = f.draft_id;
            this.owner = f.docs.includes(1);
            this.pending.clear();
            this.waiting = new Set(f.docs);
            this.guestPrediction = String(object(f.prediction).text ?? "");
            for (const kind of f.docs)
              this.send(kind, (out) =>
                sync.writeSyncStep1(out, this.docs[kind]),
              );
          } else if (f.op === "ack") this.pending.delete(f.seq);
          else if (f.op === "reject") {
            this.error = f.code;
            ws.close();
          } else if (f.op === "promoted") {
            stopped = true;
            this.uncommitted = false;
            ws.close();
            onPromotion(f.thread_id);
          } else if (f.op === "prediction.changed")
            this.guestPrediction = f.prediction?.text ?? "";
        } else {
          const input = decode.createDecoder(new Uint8Array(data));
          const kind = decode.readUint8(input);
          decode.readVarUint(input);
          if (
            (kind !== 0 && !(this.owner && kind === 1)) ||
            decode.readVarUint(input) !== 0
          ) {
            ws.close();
            return;
          }
          const reply = encode.createEncoder();
          const type = sync.readSyncMessage(
            input,
            reply,
            this.docs[kind],
            this,
          );
          if (type === sync.messageYjsSyncStep2) this.waiting.delete(kind);
          if (encode.length(reply))
            this.send(
              kind,
              (out) => encode.writeUint8Array(out, encode.toUint8Array(reply)),
              true,
            );
        }
        this.publish();
      };
    };
    open();
    return () => {
      stopped = true;
      clearTimeout(timer);
      this.channel?.close();
      this.channel = undefined;
    };
  }
  restore(prompt: Api["PendingPrompt"]) {
    if (this.read().phase !== "Ready")
      throw Error("Waiting for draft synchronization");
    let raw = "";
    const attachments: [string, string][] = [];
    const merged: Api["PromptPart"][] = [];
    const remap = new Map<number, { part: number; offset: number }>();
    prompt.parts.forEach((part, index) => {
      if (typeof part === "string") {
        const last = merged.at(-1);
        if (typeof last === "string") {
          const offset = new TextEncoder().encode(last + "\n").length;
          remap.set(index, { part: merged.length - 1, offset });
          merged[merged.length - 1] += "\n" + part;
          raw += "\n" + part;
        } else {
          remap.set(index, { part: merged.length, offset: 0 });
          merged.push(part);
          raw += part;
        }
      } else {
        const key = `inline-${crypto.randomUUID()}`;
        attachments.push([key, part.attachment_id]);
        raw += `\uFFFC${key}\uFFFC`;
        merged.push(part);
      }
    });
    const skills = prompt.skill_mentions.flatMap((skill) => {
      const at = remap.get(skill.part);
      return at
        ? [
            {
              ...skill,
              part: at.part,
              start: skill.start + at.offset,
              end: skill.end + at.offset,
            },
          ]
        : [];
    });
    this.docs[0].transact(() => {
      this.text.delete(0, this.text.length);
      this.attachments.clear();
      for (const [key, value] of attachments) this.attachments.set(key, value);
      this.text.insert(0, raw);
    });
    this.mode(prompt.mode);
    this.restored = { draft: this.id, parts: JSON.stringify(merged), skills };
  }
  restoredSkills(parts: Api["PromptPart"][]) {
    const restored = this.restored;
    if (restored?.draft === this.id && restored.parts === JSON.stringify(parts))
      return restored.skills;
  }
  captureSelection(start: number, end: number) {
    const doc = this.docs[0],
      id = this.id;
    const selection = relativeSelection(this.text, start, end);
    return (value: string) => {
      if (
        doc !== this.docs[0] ||
        id !== this.id ||
        !["Ready", "Dirty", "AwaitAck"].includes(this.read().phase)
      )
        throw Error("The draft changed during dictation");
      if (!insertSelection(this.text, selection, value))
        throw Error("The dictation selection is no longer available");
    };
  }
  edit(value: string) {
    this.docs[0].transact(() => replaceText(this.text, value));
  }
  attach(id: string) {
    if (this.read().attachments.length >= 8)
      throw Error("A draft can contain up to eight attachments");
    const key = `inline-${crypto.randomUUID()}`;
    this.docs[0].transact(() => {
      this.attachments.set(key, id);
      this.text.insert(this.text.length, `\uFFFC${key}\uFFFC`);
    });
  }
  remove(key: string) {
    const i = this.text.toString().indexOf(`\uFFFC${key}\uFFFC`);
    if (i >= 0)
      this.docs[0].transact(() => {
        this.text.delete(i, key.length + 2);
        if (!this.text.toString().includes(`\uFFFC${key}\uFFFC`))
          this.attachments.delete(key);
      });
  }
  mode(value: Api["RunMode"]) {
    if (this.owner) this.options.set("mode", value);
  }
  capture(includeOptions: boolean) {
    if (this.read().phase !== "Ready")
      throw Error("Waiting for draft synchronization");
    const draft: Api["DraftCapture"] = {
      draft_id: this.id,
      update_base64: toBase64(Y.encodeStateAsUpdate(this.docs[0])),
    };
    if (this.owner && includeOptions)
      draft.options_update_base64 = toBase64(
        Y.encodeStateAsUpdate(this.docs[1]),
      );
    return { draft, parts: draftParts(this.text.toString(), this.attachments) };
  }
}
