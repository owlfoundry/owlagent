import { object } from "./wire.ts";
import type { Api } from "./wire.ts";

export function itemKey(item: unknown) {
  const id = object(object(item).id);
  return `${id.kind}:${id.id}`;
}
export function valueText(field: unknown): string {
  const { kind, value } = object(field);
  if (kind === "omitted") return "Content omitted";
  if (kind === "reference") return "Referenced content unavailable";
  if (value == null) return "";
  if (typeof value === "string") return value;
  if (Array.isArray(value))
    return value.map((part) => valueText({ value: part })).join("\n");
  const { text, content } = object(value);
  if (typeof text === "string") return text;
  if (typeof content === "string") return content;
  return JSON.stringify(value, null, 2);
}
export const hasReference = (item: unknown) =>
  Object.values(object(object(item).data)).some(
    (field) =>
      object(field).kind === "reference" &&
      !object(object(field).value).unavailable,
  );

// Durable AG-UI frames carry the SDK's ordered ItemPatch. Its item IDs handle
// interleaving, normalized tool calls and resumed reasoning across snapshots.
export type LiveRun = { run_id: string; watermark: number; items: unknown[] };
export function fold(
  previous: LiveRun | undefined,
  frame: Extract<Api["Frame"], { op: "focus.frame" }>,
) {
  if (frame.position === "transient") return previous;
  const watermark = frame.position.durable,
    run_id = frame.run_id;
  const prior = previous?.run_id === run_id ? previous : undefined;
  if (prior && prior.watermark >= watermark) return prior;
  const items = [...(prior?.items ?? [])];
  const changes = object(frame.patch).changes;
  if (Array.isArray(changes))
    for (const change of changes) {
      if (change.operation === "create") {
        items.push(change.item);
        continue;
      }
      const index = items.findIndex((i) => itemKey(i) === itemKey(change));
      if (index < 0) continue;
      const item = object(items[index]),
        data = { ...object(item.data), ...change.set };
      for (const key of change.unset ?? []) delete data[key];
      for (const [key, delta] of Object.entries(object(change.append))) {
        const field = object(data[key]);
        if (field.kind === "inline" && typeof delta === "string")
          data[key] = { kind: "inline", value: valueText(field) + delta };
      }
      const { bind_parent_message_id, ...fields } = object(change.fields);
      const next = { ...item, data };
      for (const [key, value] of Object.entries(fields))
        if (value != null) Object.assign(next, { [key]: value });
      if (bind_parent_message_id)
        Object.assign(next, {
          shape: {
            ...object(item.shape),
            parent_message_id: bind_parent_message_id,
          },
        });
      items[index] = next;
    }
  return { run_id, watermark, items };
}
export function mergeItems(run: LiveRun, live?: LiveRun) {
  if (!live || run.run_id !== live.run_id || live.watermark <= run.watermark)
    return run.items;
  const items = new Map(run.items.map((i) => [itemKey(i), i]));
  for (const item of live.items) items.set(itemKey(item), item);
  return [...items.values()];
}
export function hostToolActivity(item: unknown): string | undefined {
  const event = object(object(object(object(item).data).event).value);
  if (event.type !== "CUSTOM" || event.name !== "owlagent.tool_execution")
    return undefined;
  const value = object(event.value);
  if (value.type === "tool_execution_receipt") {
    const { header, tool_name, execution_id, status } = value;
    if (
      [header, tool_name, execution_id, status].every(
        (part) => typeof part === "string",
      )
    )
      return `${header} · ${tool_name} · execution_id=${execution_id} · ${status}`;
  }
  return typeof value.text === "string" ? value.text : undefined;
}
export function groupItems(items: unknown[]) {
  const groups: (
    | { message: unknown }
    | { steps: unknown[] }
    | { activity: string; key: string }
  )[] = [];
  for (const raw of items) {
    const item = object(raw),
      kind = object(item.id).kind;
    if (object(object(item.data).visible).value === false) continue;
    if (kind === "reasoning_message" || kind === "tool_call") {
      const last = groups.at(-1);
      if (last && "steps" in last) last.steps.push(raw);
      else groups.push({ steps: [raw] });
    } else if (kind === "text_message") groups.push({ message: raw });
    else if (kind === "observation") {
      const activity = hostToolActivity(raw);
      if (activity) groups.push({ activity, key: itemKey(raw) });
    }
  }
  return groups;
}
export function goalMarker(text: string) {
  const match = /(?:^|\n)[ \t]*\[GOAL_(VERIFIED|BLOCKED)\]\s*$/.exec(text);
  return match
    ? { text: text.slice(0, match.index), status: match[1] }
    : { text, status: undefined };
}
export function approvalArgs(request: Record<string, unknown>) {
  const proposal = object(object(request.kind).approval);
  return JSON.stringify(
    "normalized" in proposal ? proposal.normalized : proposal.requested,
    null,
    2,
  );
}
export function editedArgs(request: Record<string, unknown>, draft?: string) {
  const original = approvalArgs(request);
  if (
    request.override_allowed === false ||
    draft === undefined ||
    original === undefined ||
    original === draft
  )
    return undefined;
  const value = JSON.parse(draft);
  return JSON.stringify(value, null, 2) === original ? undefined : value;
}

export function acpPermission(value: unknown) {
  const request = object(value);
  if (request.kind !== "acp_permission") return undefined;
  const options = (Array.isArray(request.options) ? request.options : [])
    .map(object)
    .flatMap(({ id, name }) =>
      typeof id === "string" && typeof name === "string"
        ? [
            {
              id,
              name,
              body: { decision: { answer: id } } satisfies Partial<
                Api["Approval"]
              >,
            },
          ]
        : [],
    );
  return { title: String(request.title ?? request.target ?? ""), options };
}
