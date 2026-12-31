import test from "node:test";
import assert from "node:assert/strict";
import {
  approvalArgs,
  editedArgs,
  fold,
  goalMarker,
  groupItems,
  hasReference,
  mergeItems,
  valueText,
} from "../src/transport/display.ts";
const inline = (value) => ({ kind: "inline", value });
const id = (kind, id) => ({ kind, id });
const open = (id, field) => ({
  operation: "create",
  item: { id, data: { [field]: inline("") }, status: "in_progress" },
});
const change = (id, append) => ({ operation: "update", id, append });
const frame = (durable, ...changes) => ({
  run_id: "one",
  position: { durable },
  patch: { changes },
});
test("durable AG-UI patches fold interleaved messages, reasoning and tool output once", () => {
  const a = id("text_message", "a"),
    b = id("text_message", "b"),
    r = id("reasoning_message", "r"),
    call = id("tool_call", "a");
  const base = fold(
    undefined,
    frame(
      1,
      open(a, "content"),
      open(r, "content"),
      open(call, "args"),
      open(b, "content"),
    ),
  );
  const next = frame(
    2,
    change(a, { content: "first" }),
    change(b, { content: "other" }),
    change(call, { args: "{}" }),
    change(r, { content: "check" }),
  );
  const stream = fold(base, next);
  assert.equal(fold(stream, next), stream);
  const end = fold(
    stream,
    frame(
      3,
      { ...change(call), set: { result: inline("done") } },
      { ...change(a), fields: { status: "completed" } },
    ),
  );
  const messages = mergeItems(base, end);
  assert.deepEqual(
    messages.map((i) => i.data.content?.value),
    ["first", "check", undefined, "other"],
  );
  assert.equal(messages[0].status, "completed");
  assert.equal(messages[2].data.args.value, "{}");
  assert.equal(messages[2].data.result.value, "done");
  assert.equal(groupItems(messages)[1].steps.length, 2);
  assert.equal(mergeItems(end, stream), end.items);
  assert.equal(fold(end, { ...frame(1), run_id: "two" }).items.length, 0);
});
test("value projections and terminal markers keep data separate from prose", () => {
  const field = { kind: "reference", value: { id: "opaque" } };
  assert.ok(hasReference({ data: { content: field } }));
  assert.match(valueText(field), /unavailable/);
  assert.equal(
    valueText({ kind: "json", value: [{ text: "A" }, { text: "B" }] }),
    "A\nB",
  );
  assert.equal(
    goalMarker("Both checks passed.\n[GOAL_VERIFIED]\n").status,
    "VERIFIED",
  );
  assert.equal(goalMarker(" [GOAL_BLOCKED] ").status, "BLOCKED");
  assert.equal(goalMarker("Mention [GOAL_VERIFIED]").status, undefined);
});
test("trusted Host receipts and completion are activity without changing peer tool output", () => {
  const observation = (id, value) => ({
    id: { kind: "observation", id },
    data: { event: inline({ type: "CUSTOM", name: "owlagent.tool_execution", value }) },
  });
  const receipt = { type: "tool_execution_receipt", header: "Host tool handed off", tool_name: "run_code", execution_id: "exec-test", status: "running" };
  const nativePeerTool = { id: { kind: "tool_call", id: "peer" }, data: { result: inline(receipt) } };
  const groups = groupItems([
    observation("handoff", receipt),
    nativePeerTool,
    observation("completion", { text: "Tool notification · run_code · execution_id=exec-test · succeeded" }),
  ]);
  assert.equal(groups[0].activity, "Host tool handed off · run_code · execution_id=exec-test · running");
  assert.deepEqual(groups[1].steps, [nativePeerTool]);
  assert.equal(groups[2].activity, "Tool notification · run_code · execution_id=exec-test · succeeded");
  assert.ok(groups.every((group) => !("message" in group)));
});

test("approval edits preserve normalization and the override fence", () => {
  const request = {
    kind: { approval: { requested: { x: 1 }, normalized: { x: 2 } } },
  };
  assert.equal(approvalArgs(request), '{\n  "x": 2\n}');
  assert.equal(editedArgs(request, '{"x":2}'), undefined);
  assert.deepEqual(editedArgs(request, '{"x":3}'), { x: 3 });
  assert.equal(
    editedArgs({ ...request, override_allowed: false }, '{"x":3}'),
    undefined,
  );
  assert.throws(() => editedArgs(request, "{"));
});
