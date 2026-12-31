import test from "node:test";
import assert from "node:assert/strict";
import { boot } from "../src/transport/wire.ts";
import {
  DraftRoomClient,
  packet,
  replaceText,
  longPaste,
  draftParts,
} from "../src/transport/draft.ts";
import * as Y from "yjs";
import * as sync from "y-protocols/sync";
import * as dec from "lib0/decoding";
import * as enc from "lib0/encoding";

test("a share never exchanges owner fragments and vice versa", () => {
  for (const [path, shared, key] of [
    ["/share/a", "yes", "guest"],
    ["/share/a/threads/t", "yes", "guest"],
    ["/", "no", "owner"],
  ]) {
    const url = new URL(
      `https://example.test${path}?theme=core#api_key=owner&key=guest`,
    );
    assert.deepEqual(boot(url), {
      shared: shared === "yes",
      key,
      path: `${path}?theme=core`,
    });
    assert.equal(url.hash, "");
  }
  assert.equal(
    boot(new URL("https://example.test/share/b#api_key=owner")).key,
    null,
  );
});
test("UTF-16 edits preserve adjacent surrogate pairs and converge through framed v1 updates", () => {
  const local = new Y.Doc(),
    remote = new Y.Doc(),
    text = local.getText("text");
  replaceText(text, "a𐐀字");
  replaceText(text, "a𐐁字");
  assert.equal(text.toString(), "a𐐁字");
  const frame = packet(0, 321, (out) =>
    sync.writeUpdate(out, Y.encodeStateAsUpdate(local)),
  );
  assert.deepEqual([...frame.slice(0, 5)], [0, 193, 2, 0, 2]);
  const input = dec.createDecoder(frame.slice(4));
  sync.readSyncMessage(input, enc.createEncoder(), remote, null);
  assert.equal(remote.getText("text").toString(), text.toString());
});
test("capture uses exact ordered attachment parts and rejects incomplete uploads", () => {
  const key = "inline-12345678-0000-0000-0000-123456789abc",
    text = `A\uFFFC${key}\uFFFCB`,
    entries = new Map([[key, "pending"]]);
  assert.throws(() => draftParts(text, entries));
  entries.set(key, "file-id");
  assert.deepEqual(draftParts(text, entries), [
    "A",
    { attachment_id: "file-id" },
    "B",
  ]);
  assert.equal(longPaste("x".repeat(4000)), false);
  assert.equal(longPaste("x".repeat(4001)), true);
  assert.equal(longPaste("\n".repeat(79)), false);
  assert.equal(longPaste("\n".repeat(80)), true);
});

test("edits preserve inline attachment order, including across UTF-16 range replacement", () => {
  const doc = new Y.Doc(),
    text = doc.getText("text");
  const key = "inline-12345678-0000-0000-0000-123456789abc",
    token = `\uFFFC${key}\uFFFC`,
    map = new Map([[key, "file"]]);
  text.insert(0, `A${token}𐐀B`);
  replaceText(text, "A𐐀B!");
  assert.deepEqual(draftParts(text.toString(), map), [
    "A",
    { attachment_id: "file" },
    "𐐀B!",
  ]);
  replaceText(text, "A𐐁B!");
  assert.equal(text.toString(), `A${token}𐐁B!`);
  replaceText(text, "C!");
  assert.equal(text.toString(), `C${token}!`);
  replaceText(text, "");
  assert.equal(text.toString(), token);
});

test("two replicas editing around an attachment keep one original token", () => {
  const key = "inline-12345678-0000-0000-0000-123456789abc";
  const original = new Y.Doc();
  original.getText("text").insert(0, `A\uFFFC${key}\uFFFCB`);
  const peer = new Y.Doc();
  Y.applyUpdate(peer, Y.encodeStateAsUpdate(original));
  replaceText(original.getText("text"), "ABC");
  replaceText(peer.getText("text"), "XAB");
  Y.applyUpdate(peer, Y.encodeStateAsUpdate(original));
  Y.applyUpdate(original, Y.encodeStateAsUpdate(peer));
  const text = original.getText("text").toString();
  assert.equal(text, peer.getText("text").toString());
  assert.deepEqual(draftParts(text, new Map([[key, "att_1"]])), [
    "XA",
    { attachment_id: "att_1" },
    "BC",
  ]);
});

function roomFixture(t) {
  const globals = {
    WebSocket: globalThis.WebSocket,
    location: globalThis.location,
  };
  t.after(() => {
    Object.assign(globalThis, globals);
  });
  let channel;
  globalThis.location = { origin: "http://127.0.0.1" };
  globalThis.WebSocket = class {
    constructor() {
      channel = this;
    }
    readyState = 1;
    sent = [];
    send(frame) {
      this.sent.push(frame);
    }
    close() {
      this.readyState = 3;
    }
    frame(value) {
      this.onmessage({ data: JSON.stringify(value) });
    }
    open(docs) {
      this.frame({ op: "hello", draft_id: "draft-one", docs });
      for (const kind of docs) {
        const remote = new Y.Doc();
        this.onmessage({
          data: packet(kind, 0, (out) => sync.writeSyncStep2(out, remote))
            .buffer,
        });
      }
    }
  };
  const room = new DraftRoomClient();
  const connect = () => {
    const close = room.connect(
      "/room",
      () => {},
      () => {},
    );
    t.after(close);
    return channel;
  };
  return { room, connect };
}

test("a content-only grant cannot publish owner options; capture waits for the matching ack", (t) => {
  const { room, connect } = roomFixture(t),
    ws = connect();
  ws.open([0]);
  assert.equal(room.read().phase, "Ready");
  room.mode("worktree");
  assert.equal(ws.sent.length, 1);
  room.edit("send me");
  assert.equal(room.read().phase, "AwaitAck");
  assert.throws(() => room.capture(true));
  ws.frame({ op: "ack", seq: 1 });
  assert.equal(room.dirty, true);
  ws.frame({ op: "ack", seq: 2 });
  assert.equal(room.dirty, false);
  const { parts, draft } = room.capture(true);
  assert.deepEqual(parts, ["send me"]);
  assert.equal(draft.options_update_base64, undefined);
  for (let i = 0; i < 8; i++) room.attach(`attachment-${i}`);
  assert.throws(() => room.attach("ninth"));
  assert.equal(room.read().attachments.length, 8);
});

test("a new incarnation cannot absorb unacknowledged changes from a previous draft", (t) => {
  const { room, connect } = roomFixture(t),
    first = connect();
  first.open([0, 1]);
  assert.ok(room.capture(true).draft.options_update_base64);
  room.edit("not acknowledged");
  const next = connect();
  next.frame({ op: "hello", draft_id: "draft-two", docs: [0, 1] });
  assert.equal(next.sent.length, 0);
  assert.equal(room.read().phase, "Rejected");
  assert.equal(room.read().text, "not acknowledged");
  assert.throws(() => room.capture(true));
});

test("a clean empty draft adopts a fresh document without replaying old options", (t) => {
  const { room, connect } = roomFixture(t),
    first = connect();
  first.open([0, 1]);
  room.mode("goal");
  first.frame({ op: "ack", seq: 3 });
  assert.equal(room.dirty, false);
  const next = connect();
  next.frame({ op: "hello", draft_id: "draft-two", docs: [0, 1] });
  assert.equal(room.id, "draft-two");
  assert.equal(room.read().phase, "Syncing");
  assert.equal(room.read().mode, "normal");
  assert.equal(next.sent.length, 2);
});
