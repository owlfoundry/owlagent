import assert from "node:assert/strict";
import test from "node:test";
import * as Y from "yjs";
import {
  queueClips,
  sampleRate,
  segmentAudio,
  wav16,
} from "../src/dictation-audio.ts";
import { insertSelection, relativeSelection } from "../src/transport/draft.ts";
import {
  clearRecovery,
  recovering,
  retainDraft,
} from "../src/transport/draft-recovery.ts";

const tick = () => new Promise((resolve) => setImmediate(resolve));

test("VAD cuts at a pause; silence does not make a WAV request", () => {
  const clips = [];
  const input = segmentAudio((clip) => clips.push(clip));
  const silent = new Float32Array(sampleRate / 10);
  const speech = new Float32Array(sampleRate / 10).fill(0.2);
  for (let i = 0; i < 30; i++) input.push(silent);
  assert.equal(clips.length, 0);
  input.push(speech);
  for (let i = 0; i < 7; i++) input.push(silent);
  assert.equal(clips.length, 1);
  const bytes = Buffer.from(wav16(clips[0]), "base64");
  assert.equal(bytes.subarray(0, 4).toString(), "RIFF");
  assert.equal(bytes.readUInt32LE(24), sampleRate);
  assert.equal(bytes.readUInt32LE(40), bytes.length - 44);
  input.flush();
  assert.equal(clips.length, 1);
});

test("clips are two-wide, render a contiguous prefix, and retry in order", async () => {
  const sends = [],
    updates = [];
  const signal = new AbortController();
  const queue = queueClips(
    signal.signal,
    (wav, signal) =>
      new Promise((resolve, reject) =>
        sends.push({ wav, signal, resolve, reject }),
      ),
    (preview) => updates.push(preview),
  );
  for (let clip = 1; clip <= 3; clip++)
    queue.add([new Float32Array([clip / 5])]);
  assert.equal(sends.length, 2);
  sends[1].resolve("第二");
  await tick();
  assert.equal(sends.length, 3);
  assert.equal(queue.snapshot().text, "");
  sends[0].reject(Error("transient"));
  sends[2].resolve("第三");
  await tick();
  assert.deepEqual(queue.snapshot(), { text: "", busy: false, failed: true });
  queue.retry();
  assert.equal(sends[3].wav, sends[0].wav);
  sends[3].resolve("第一");
  await tick();
  assert.deepEqual(queue.snapshot(), {
    text: "第一第二第三",
    busy: false,
    failed: false,
  });
  const before = updates.length;
  queue.add([new Float32Array([0.2])]);
  signal.abort();
  sends[4].resolve("too late");
  await tick();
  assert.equal(updates.length, before + 1);
  assert.equal(queue.snapshot().text, "");
});

test("dictation replaces the captured CRDT selection after other edits", () => {
  const local = new Y.Doc(),
    remote = new Y.Doc();
  const l = local.getText("text"),
    r = remote.getText("text");
  l.insert(0, "left replace right");
  const selected = relativeSelection(l, 5, 12);
  Y.applyUpdate(remote, Y.encodeStateAsUpdate(local));
  r.insert(0, "remote ");
  r.insert(r.length, " keep");
  Y.applyUpdate(local, Y.encodeStateAsUpdate(remote));
  assert.equal(insertSelection(l, selected, "dictated"), true);
  assert.equal(l.toString(), "remote left dictated right keep");
  local.destroy();
  remote.destroy();
});

test("draft recovery evicts oldest replicas and destroys remaining ones on logout", () => {
  const destroyed = [];
  for (let i = 0; i < 10; i++)
    retainDraft(recovering, `${i}`, { destroy: () => destroyed.push(i) });
  assert.equal(recovering.size, 8);
  assert.deepEqual(destroyed, [0, 1]);
  clearRecovery();
  assert.equal(recovering.size, 0);
  assert.equal(destroyed.length, 10);
});
