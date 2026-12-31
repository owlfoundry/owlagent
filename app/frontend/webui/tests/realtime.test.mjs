import assert from "node:assert/strict";
import { registerHooks } from "node:module";
import test from "node:test";

class Socket {
  static current;
  readyState = 1;
  sent = [];
  constructor() {
    Socket.current = this;
  }
  send(raw) {
    this.sent.push(JSON.parse(raw));
  }
  frame(value) {
    this.onmessage({ data: JSON.stringify(value) });
  }
  close() {
    this.readyState = 3;
    this.onclose?.();
  }
}

globalThis.location = new URL("http://localhost/");
globalThis.localStorage = { getItem: () => null };
globalThis.window = globalThis;
globalThis.WebSocket = Socket;
const hooks = registerHooks({
  resolve(specifier, context, next) {
    const ownerModule = context.parentURL?.endsWith("/src/transport/owner.ts");
    if (ownerModule && ["./display", "./wire"].includes(specifier))
      return next(`${specifier}.ts`, context);
    return next(specifier, context);
  },
});
const { queries, RealtimeStore } = await import("../src/transport/owner.ts");
hooks.deregister();

function snapshot(ws, thread, cursor) {
  const { channel } = ws.sent.at(-1);
  ws.frame({
    op: "focus.snapshot",
    channel,
    resume_cursor: cursor,
    thread: { thread_id: thread },
    display: { run_id: thread, active_tail: [thread], watermark: 1 },
  });
  return channel;
}

test("a focus switch drops the previous live display and resume cursor", () => {
  const realtime = new RealtimeStore();
  const stop = realtime.connect();
  const socket = Socket.current;
  try {
    socket.onopen();
    realtime.focus("alpha");
    const alpha = snapshot(socket, "alpha", "cursor-alpha");
    assert.deepEqual(realtime.read().live.items, ["alpha"]);
    realtime.focus("bravo");
    const bravo = socket.sent.at(-1);
    assert.deepEqual(socket.sent.at(-2), { op: "unsubscribe", channel: alpha });
    assert.equal(bravo.thread_id, "bravo");
    assert.equal(bravo.after, undefined);
    assert.equal(realtime.read().live, undefined);
    const before = socket.sent.length;
    socket.frame({
      op: "focus.reset",
      reason: "lagged",
      channel: bravo.channel,
    });
    assert.equal(
      socket.sent.length,
      before,
      "must not resume bravo with alpha's cursor",
    );
  } finally {
    stop();
    queries.clear();
  }
});

test("terminal refetch and disconnect both discard the live tail", async () => {
  const realtime = new RealtimeStore();
  const stop = realtime.connect();
  const socket = Socket.current;
  try {
    socket.onopen();
    realtime.focus("alpha");
    const alpha = snapshot(socket, "alpha", "cursor-alpha");
    socket.frame({
      op: "focus.frame",
      channel: alpha,
      resume_cursor: "done",
      run_id: "alpha",
      position: { durable: 2 },
      event: { type: "RUN_FINISHED" },
    });
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(realtime.read().live, undefined);
    snapshot(socket, "alpha", "new-cursor");
    assert.notEqual(realtime.read().live, undefined);
    socket.close();
    assert.deepEqual(realtime.read(), { id: "alpha", online: false });
  } finally {
    stop();
    queries.clear();
  }
});


test("settings invalidations refresh capabilities and active MCP login status", () => {
  const realtime = new RealtimeStore();
  const stop = realtime.connect();
  const socket = Socket.current;
  try {
    socket.onopen();
    const keys = [
      "accounts", "selectors", "controls:thread", "config", "projects",
      "themes", "plugins", "mcp", "mcp-login:fixture", "thread:unrelated",
    ];
    for (const [kind, expected] of [
      ["account", ["accounts", "selectors", "controls:thread"]],
      ["config", ["selectors", "controls:thread", "config", "projects", "themes", "plugins", "mcp", "mcp-login:fixture"]],
      ["mcp", ["selectors", "mcp", "mcp-login:fixture"]],
    ]) {
      for (const key of keys) queries.setQueryData([key], { ready: true });
      socket.frame({ op: "summary.invalidation", channel: "global", kind });
      assert.deepEqual(
        keys.filter((key) => queries.getQueryState([key]).isInvalidated),
        expected,
      );
    }
  } finally {
    stop();
    queries.clear();
  }
});
