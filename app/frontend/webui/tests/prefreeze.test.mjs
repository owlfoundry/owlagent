import assert from "node:assert/strict";
import test from "node:test";
import { sideCancellation } from "../src/side-cancel.ts";
import { acpPermission } from "../src/transport/display.ts";
import { configField, configSourceExists } from "../src/views/config-fields.ts";
import { afterScheduleChange } from "../src/views/schedule-cursors.ts";

test("ACP permission displays the peer's choices and submits an exact option without native overrides", () => {
  const approval = acpPermission({
    kind: "acp_permission",
    target: "file update",
    title: "Edit report.md",
    options: [
      { id: "allow_once", name: "Only this update", kind: "allow_once" },
      { id: "reject_once", name: "Do not edit", kind: "reject_once" },
    ],
  });
  assert.equal(approval.title, "Edit report.md");
  assert.deepEqual(approval.options, [
    {
      id: "allow_once",
      name: "Only this update",
      body: { decision: { answer: "allow_once" } },
    },
    {
      id: "reject_once",
      name: "Do not edit",
      body: { decision: { answer: "reject_once" } },
    },
  ]);
  assert.equal(acpPermission({ kind: { approval: {} } }), undefined);
});

test("fresh setup skips the source read until owlagent.yaml exists", () => {
  assert.equal(configSourceExists(undefined), false);
  assert.equal(configSourceExists(["providers.yaml"]), false);
  assert.equal(configSourceExists(["owlagent.yaml"]), true);
});

test("clearing a structured setting removes the key and preserves its peers", () => {
  const base = {
    endpoint: "https://example.test",
    backend: "oss",
    auth: { env: "MEM0_KEY" },
  };
  const withoutBackend = configField(base, "backend", "");
  assert.deepEqual(withoutBackend, {
    endpoint: base.endpoint,
    auth: base.auth,
  });
  assert.deepEqual(
    configField(withoutBackend, "auth", { key_ref: "mem0" }).auth,
    { key_ref: "mem0" },
  );
  assert.equal(configField({ model: "model" }, "model", ""), undefined);
  assert.equal(base.backend, "oss");
});

test("schedule mutations restart sorted pages or leave a nonempty page selected", () => {
  const deep = ["page-2", "page-3"];
  assert.deepEqual(afterScheduleChange(deep, "created", 15), []);
  assert.deepEqual(afterScheduleChange(deep, "enabled-changed", 1), []);
  assert.deepEqual(afterScheduleChange(deep, "deleted", 1), ["page-2"]);
  assert.strictEqual(afterScheduleChange(deep, "deleted", 2), deep);
  assert.deepEqual(afterScheduleChange([], "deleted", 1), []);
});

test("side cancellation fences by request before admission and by turn afterward", () => {
  assert.deepEqual(sideCancellation({ id: "request" }), { turn_id: "request" });
  assert.deepEqual(
    sideCancellation({
      id: "request",
      active: { side_id: "side", turn_id: "turn" },
    }),
    {
      side_id: "side",
      turn_id: "turn",
    },
  );
});
