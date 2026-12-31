import { useQuery } from "@tanstack/react-query";
import {
  lazy,
  Suspense,
  useEffect,
  useRef,
  useState,
  useSyncExternalStore,
} from "react";
import { Link, useNavigate, useSearchParams } from "react-router";
import {
  GitBranchIcon,
  SlidersHorizontalIcon,
  CaretDownIcon,
  CopyIcon,
  PencilSimpleIcon,
  XIcon,
} from "@phosphor-icons/react";
import {
  act,
  api,
  compact,
  notice,
  palette,
  composer,
  quote,
  realtime,
  refresh,
  useData,
  useRuns,
  useSelectors,
  useThread,
} from "./transport/owner";
import { enc, idPath, object, result } from "./transport/wire";
import type { Api } from "./transport/wire";
import type { DraftRoomClient } from "./transport/draft";
import { Action, IconButton, locale, State, useLanguage } from "./ui";
import Editor, { uploadFile } from "./editor";
import { Slot } from "./plugins/host";
import { McpAppCard } from "./mcp";
const Prose = lazy(() => import("./markdown"));
function mentions(parts: unknown[], skills: Api["SkillInfo"][]) {
  const bytes = (s: string) => new TextEncoder().encode(s).length;
  return parts.flatMap((part, i) =>
    typeof part !== "string"
      ? []
      : Array.from(part.matchAll(/(?<!\S)\$([\w.-]+)/g)).flatMap((match) => {
          const item = skills.find((s) => s.id === match[1]);
          if (!item) return [];
          const start = bytes(part.slice(0, match.index));
          return [
            {
              part: i,
              start,
              end: start + bytes(match[0]),
              id: item.id,
              source: item.source,
              revision: item.revision,
            },
          ];
        }),
  );
}
export default function Chat({
  id,
  bot,
  panel,
}: {
  id: string;
  bot: boolean;
  panel: (i: number) => void;
}) {
  const t = useLanguage(),
    nav = useNavigate(),
    [params] = useSearchParams(),
    project = params.get("project") || "",
    thread = useThread(id),
    tr = thread.data,
    selectors = useSelectors(),
    runs = useRuns(),
    active = runs.data?.find((r) => r.thread_id === id);
  const [model, choose] = useState(""),
    [options, show] = useState(false),
    [details, toggle] = useState(false);
  const live = useSyncExternalStore(realtime.subscribe, realtime.read);
  const skills = useData(
    `skills:${id}`,
    () => api.GET("/api/v1/skills", { params: { query: { thread_id: id } } }),
    !!id && !bot,
  );
  const scope = id ? `thread:${id}` : `new:${project}`;
  const open = (target: string) => nav(`/threads/${target}`);
  const restore = tr?.retryable_run_id;
  const botStatus = useData("bot", () => api.GET("/api/v1/bot"), bot);
  const [transfer] = useState(() => transfers.get(id));
  async function send(room: DraftRoomClient) {
    const captured = room.capture(!bot && !active),
      mode = room.read().mode;
    if (bot) {
      await result(api.POST("/api/v1/bot/messages", { body: captured }));
      await refresh("bot");
      return;
    }
    let target = id;
    if (!target) {
      const created = await result(
        api.POST("/api/v1/threads", {
          body: {
            project_id: project || null,
            title: room.read().text.trim().slice(0, 70) || null,
            consume_draft_scope: { scope_key: scope, draft_id: room.id },
          },
        }),
      );
      target = created.thread_id;
      open(target);
      void refresh("threads");
    }
    try {
      if (active) {
        const receipt = await result(
          api.POST("/api/v1/threads/{id}/runs/{run_id}/steer", {
            params: { path: { id: target, run_id: active.run_id } },
            body: {
              ...captured,
              mode: "best_effort_preempt",
              input_id: crypto.randomUUID(),
              submission_id: crypto.randomUUID(),
            },
          }),
        );
        notice.set(String(object(receipt).state ?? "Steering submitted"));
      } else {
        const list =
          skills.data ??
          (await result(
            api.GET("/api/v1/skills", {
              params: { query: { thread_id: target } },
            }),
          ));
        const refs = mentions(captured.parts, list);
        await result(
          api.POST("/api/v1/threads/{id}/runs", {
            params: idPath(target),
            body: {
              ...captured,
              mode,
              run_model_id: model || undefined,
              skill_mentions: refs.length ? refs : undefined,
            },
          }),
        );
      }
      await refresh("thread", "runs", "drafts");
    } catch (e) {
      if (!id) notice.set(String(e));
      else throw e;
    }
  }
  useEffect(() => {
    if (tr?.unread && document.visibilityState === "visible")
      void act(async () => {
        await result(
          api.POST("/api/v1/threads/{id}/read", {
            params: idPath(id),
            body: {
              completion_version: tr.completion_version ?? 0,
              read_state_version: tr.read_state_version ?? 0,
            },
          }),
        );
        await refresh("thread");
      })();
  }, [id, tr?.completion_version]);
  const upload = async (file: File, room: DraftRoomClient) => {
    if (!id) {
      if (room.read().phase !== "Ready")
        throw Error("Waiting for draft synchronization");
      // The promotion frame can beat the POST response. Publish the handoff
      // before starting the request, keyed by this create's proposed ID.
      const target = `thread_${crypto.randomUUID().replaceAll("-", "")}`;
      transfers.set(target, file);
      try {
        const created = await result(
          api.POST("/api/v1/threads", {
            body: {
              thread_id: target,
              project_id: project || null,
              consume_draft_scope: { scope_key: scope, draft_id: room.id },
            },
          }),
        );
        open(created.thread_id);
        void refresh("threads", "drafts");
      } catch (error) {
        transfers.delete(target);
        throw error;
      }
      return;
    }
    const item = await uploadFile(
      `/api/v1/threads/${enc(id)}/attachments`,
      file,
    );
    if (transfers.get(id) === file) transfers.delete(id);
    return item;
  };
  const targetModel =
    model ||
    tr?.config?.default_model_id ||
    selectors.data?.default_model_id ||
    t("Model", "模型");
  return (
    <div className={`chat ${id ? "" : "new"}`}>
      {id && (
        <div className="timeline">
          <div className="reading">
            {bot ? (
              <BotHistory />
            ) : (
              <State query={thread}>
                <History id={id} />
                <McpAppCard id={id} />
              </State>
            )}
            {live.delta && <div className="message">{live.delta}</div>}
            {active && <small>{active.status}</small>}
            {live.focus?.pending_interactions.map((raw) => {
              const request = object(raw);
              return (
                <Interaction
                  key={String(request.interaction_id)}
                  id={id}
                  request={request}
                />
              );
            })}
            {id && live.focus && (
              <Decisions
                id={id}
                key={JSON.stringify(live.focus.pending_approvals)}
                focus={live.focus}
              />
            )}
            {restore && (
              <div className="row">
                <Action
                  run={async () => {
                    await result(
                      api.POST("/api/v1/threads/{id}/runs/{run_id}/retry", {
                        params: { path: { id, run_id: restore } },
                      }),
                    );
                    await refresh("runs");
                  }}
                >
                  {t("Retry", "重试")}
                </Action>
                <button onClick={() => quote(tr?.latest_input_excerpt ?? "")}>
                  {t("Restore to composer", "恢复到输入框")}
                </button>
              </div>
            )}
          </div>
        </div>
      )}
      <div className="reading bottom">
        {!id && (
          <div className="welcome">
            <h1>{t("New chat", "新对话")}</h1>
            <select
              aria-label={t("Project", "项目")}
              value={project}
              onChange={(e) => nav(`/?project=${enc(e.target.value)}`)}
            >
              <option value="">{t("Personal", "个人")}</option>
              {selectors.data?.projects.map((p) => (
                <option key={p.project_id} value={p.project_id}>
                  {p.name || p.project_id}
                </option>
              ))}
            </select>
          </div>
        )}
        {bot && (
          <div className="row">
            <Link to="/settings/bot">{t("Bot settings", "助手设置")}</Link>
            <button onClick={() => toggle(!details)}>
              {t("Notes", "笔记")}
            </button>
            <span className="spacer" />
            {botStatus.data?.enabled ? (
              <Action
                run={async () => {
                  await result(
                    api.POST(
                      botStatus.data?.paused
                        ? "/api/v1/bot/resume"
                        : "/api/v1/bot/pause",
                    ),
                  );
                  await refresh("bot");
                }}
              >
                {botStatus.data?.paused ? "Resume" : "Pause"}
              </Action>
            ) : (
              <small>{t("Disabled", "已停用")}</small>
            )}
          </div>
        )}
        {bot && details && <BotNotes />}
        {tr && !bot && (
          <div className="row inspect">
            <button onClick={() => panel(1)}>
              {t("Tasks & notes", "任务与笔记")}
            </button>
            {tr.role !== "ordinary" && <small>{tr.role}</small>}
            <span className="spacer" />
            <button onClick={() => panel(6)}>
              <span
                className="ring"
                style={{
                  background: `conic-gradient(var(--signal) ${tr.context_limit ? (100 * (tr.last_primary_input_tokens ?? 0)) / tr.context_limit : 0}%,var(--line) 0)`,
                }}
              />
              {tr.last_primary_input_tokens?.toLocaleString() ??
                t("Context", "上下文")}
            </button>
            <button onClick={act(() => compact(tr))}>
              {t("Compact", "压缩")}
            </button>
          </div>
        )}
        {options && (
          <ModelPicker id={id} thread={tr} model={model} choose={choose} />
        )}
        <Editor
          key={scope}
          path={`/api/v1/ws/drafts/${enc(scope)}`}
          promote={open}
          send={send}
          upload={upload}
          transfer={transfer}
          command={() => palette.set(true)}
          stop={
            active
              ? () =>
                  result(
                    api.POST("/api/v1/threads/{id}/runs/{run_id}/cancel", {
                      params: { path: { id, run_id: active.run_id } },
                    }),
                  )
              : undefined
          }
          dictate={async (wav) =>
            (
              await result(
                api.POST("/api/v1/dictation", {
                  body: {
                    wav_base64: wav,
                    locale: locale.read(),
                    thread_id: id || undefined,
                    project_id: project || undefined,
                  },
                }),
              )
            ).text
          }
          extras={(room) => (
            <>
              <Quotation room={room} />
              <Picker
                room={room}
                skills={skills.data ?? []}
                roots={tr?.config?.workspace_roots ?? []}
              />
            </>
          )}
          actions={(room) => (
            <>
              {!bot && (
                <IconButton
                  label={t("Worktree", "工作树")}
                  aria-pressed={room.read().mode === "worktree"}
                  onClick={() =>
                    room.mode(
                      room.read().mode === "worktree" ? "normal" : "worktree",
                    )
                  }
                >
                  <GitBranchIcon />
                </IconButton>
              )}
              <Slot
                slot="composer-action"
                threadId={id}
                insertText={(v) => room.edit(room.read().text + v)}
              />
              <button id="model" onClick={() => show(!options)}>
                <SlidersHorizontalIcon />
                <span className="truncate">{targetModel}</span>
                <CaretDownIcon />
              </button>
            </>
          )}
        />
      </div>
    </div>
  );
}
const transfers = new Map<string, File>();
function Quotation({ room }: { room: DraftRoomClient }) {
  const [chip, set] = useState("");
  const t = useLanguage();
  useEffect(() => {
    composer.set((text) => {
      const draft = room.read();
      if (!["Ready", "AwaitAck"].includes(draft.phase)) {
        notice.set(t("Draft not ready", "草稿尚未同步"));
        return;
      }
      const snippet = (draft.text ? "\n\n" : "") + text;
      room.edit(draft.text + snippet);
      set(snippet);
    });
    return () => composer.set(null);
  }, [room]);
  if (!chip || !room.read().text.includes(chip)) return null;
  return (
    <div className="chips">
      <button
        title={t("Remove quotation", "移除引用")}
        onClick={() => {
          const text = room.read().text;
          const start = text.lastIndexOf(chip);
          if (start >= 0)
            room.edit(text.slice(0, start) + text.slice(start + chip.length));
          set("");
        }}
      >
        <span className="truncate">{chip.trim().split("\n")[0]}</span>
        <XIcon />
      </button>
    </div>
  );
}
function Picker({
  room,
  skills,
  roots,
}: {
  room: DraftRoomClient;
  skills: Api["SkillInfo"][];
  roots: string[];
}) {
  const text = room.read().text,
    match = text.match(/(?:^|\s)([$@])([^\s]*)$/),
    file = match?.[1] === "@",
    prefix = match?.[2] ?? "";
  const folder = prefix.includes("/")
    ? prefix.slice(0, prefix.lastIndexOf("/") + 1)
    : roots[0];
  const files = useData(
    `host:${folder}`,
    () =>
      api.GET("/api/v1/host/files", { params: { query: { path: folder } } }),
    file,
  );
  if (!match) return null;
  const items = file
    ? files.data?.entries.map(
        (e) => e.path + (e.kind === "directory" ? "/" : ""),
      )
    : skills.map((s) => s.id);
  return (
    <nav className="picker">
      {items
        ?.filter((s) => s.includes(prefix))
        .slice(0, 8)
        .map((s) => (
          <button
            key={s}
            onClick={() =>
              room.edit(
                text.slice(0, text.length - prefix.length) +
                  s +
                  (s.endsWith("/") ? "" : " "),
              )
            }
          >
            {s}
          </button>
        ))}
    </nav>
  );
}
function ModelPicker({
  id,
  thread,
  model,
  choose,
}: {
  id: string;
  thread?: Api["Thread"];
  model: string;
  choose: (s: string) => void;
}) {
  const selectors = useSelectors(),
    controls = useData(
      `controls:${id}`,
      () =>
        api.GET("/api/v1/models/controls", {
          params: { query: { thread_id: id, model_id: model || undefined } },
        }),
      !!id,
    );
  async function patch(value: Partial<Api["ConfigPatch"]>) {
    if (thread) {
      await result(
        api.PATCH("/api/v1/threads/{id}/config", {
          params: idPath(id),
          body: { expected_config_version: thread.config_version, ...value },
        }),
      );
      await refresh("thread", "controls");
    }
  }
  return (
    <div className="group options">
      {thread && (
        <label>
          Agent
          <select
            value={thread.config?.agent_id}
            onChange={(e) => act(() => patch({ agent_id: e.target.value }))()}
          >
            {selectors.data?.agents.map((a) => (
              <option key={a.id} value={a.id}>
                {a.name || a.id}
              </option>
            ))}
          </select>
        </label>
      )}
      <label>
        Model
        <select
          value={model || thread?.config?.default_model_id || ""}
          onChange={(e) => {
            const v = e.target.value;
            if (id)
              void act(() =>
                patch(
                  v ? { default_model_id: v } : { clear_default_model: true },
                ),
              )();
            else choose(v);
          }}
        >
          <option value="">Default</option>
          {selectors.data?.model_presets.map((m) => (
            <option key={m.id} value={m.id}>
              {m.name || m.id}
            </option>
          ))}
        </select>
      </label>
      {thread &&
        Object.entries(controls.data?.controls ?? {}).map(([axis, c]) => (
          <label key={axis}>
            {axis}
            <select
              value={c.value ?? "default"}
              disabled={!c.available}
              onChange={(e) =>
                act(() =>
                  patch({
                    model_controls: {
                      service_tier:
                        thread.config?.model_controls?.service_tier ?? null,
                      [axis]: e.target.value,
                    },
                  }),
                )()
              }
            >
              <option value="default">Default</option>
              {c.choices.map((v) => (
                <option key={v}>{v}</option>
              ))}
            </select>
          </label>
        ))}
    </div>
  );
}
function History({ id }: { id: string }) {
  const [older, append] = useState<Api["DisplayHead"][]>([]),
    nav = useNavigate(),
    t = useLanguage(),
    bottom = useRef<HTMLDivElement>(null);
  const display = useQuery({
    queryKey: [`display:${id}`],
    queryFn: () => realtime.display(id),
  });
  const [exhausted, finish] = useState(false);
  useEffect(() => {
    append([]);
    finish(false);
  }, [display.data?.history_revision]);
  const branch = useData(`thread:branch:${id}`, () =>
    api.GET("/api/v1/threads/{id}/branch-points", { params: idPath(id) }),
  );
  useEffect(() => {
    bottom.current?.scrollIntoView({ block: "end" });
  }, [display.data?.runs[0]?.run_id]);
  const runs = [
    ...new Map(
      [...(display.data?.runs ?? []), ...older].map((r) => [r.run_id, r]),
    ).values(),
  ].reverse();
  return (
    <State query={display}>
      {!exhausted && runs.length >= 10 && (
        <Action
          run={async () => {
            const page = await realtime.display(
              id,
              runs[0].run_ordinal,
              display.data?.history_revision,
            );
            finish(page.runs.length < 10);
            append([...older, ...page.runs]);
          }}
        >
          {t("Earlier messages", "更早的消息")}
        </Action>
      )}
      {runs.map((r) => (
        <section key={r.run_id}>
          {r.items?.map((raw, index) => {
            const item = object(raw),
              shape = object(item.shape),
              data = object(item.data),
              role = String(shape.role ?? ""),
              text = String(
                object(data.content).value ?? object(data.text).value ?? "",
              );
            const metadata = object(
              data["metadata.owlagent.attachments"],
            ).value;
            const files = Array.isArray(metadata)
              ? metadata.map((raw) => object(object(raw).attachment))
              : [];
            const point = branch.data?.points.find(
              (p) => p.input_run_id === r.run_id,
            );
            if (!role && data.event) return null;
            if (!role)
              return (
                <details key={index}>
                  <summary>
                    {String(
                      shape.name ??
                        shape.kind ??
                        object(item.id).kind ??
                        "Worked",
                    )}
                  </summary>
                  <pre>{JSON.stringify(data, null, 2)}</pre>
                </details>
              );
            return (
              <div className={`message ${role}`} key={index}>
                {role === "user" ? (
                  text
                ) : (
                  <Suspense fallback={text}>
                    <Prose text={text} />
                  </Suspense>
                )}
                {files.length > 0 && (
                  <div className="chips">
                    {files.map((file, i) => (
                      <a
                        key={i}
                        href={`/api/v1/threads/${enc(id)}/attachments/${enc(String(file.attachment_id))}`}
                      >
                        {String(file.filename)}
                      </a>
                    ))}
                  </div>
                )}
                <Slot slot="message-renderer" threadId={id} message={raw} />
                <div className="row message-actions">
                  <IconButton
                    label={t("Copy", "复制")}
                    onClick={act(() => navigator.clipboard.writeText(text))}
                  >
                    <CopyIcon />
                  </IconButton>
                  {role === "user" && point?.editable && (
                    <IconButton
                      label={t("Edit and rewind", "编辑并回退")}
                      onClick={act(async () => {
                        const edit = prompt(
                          "Replace this turn and rewind later messages",
                          text,
                        );
                        if (edit) {
                          await result(
                            api.POST("/api/v1/threads/{id}/edit-message", {
                              params: idPath(id),
                              body: {
                                head: branch.data!.head,
                                turn_key: point.turn_key,
                                parts: [
                                  edit,
                                  ...files.map((file) => ({
                                    attachment_id: String(file.attachment_id),
                                  })),
                                ],
                              },
                            }),
                          );
                          await refresh("display", "thread");
                        }
                      })}
                    >
                      <PencilSimpleIcon />
                    </IconButton>
                  )}
                  {point?.forkable && (
                    <IconButton
                      label={t("Fork", "分支对话")}
                      onClick={act(async () => {
                        const fork = await result(
                          api.POST("/api/v1/threads/{id}/fork", {
                            params: idPath(id),
                            body: {
                              head: branch.data!.head,
                              from_cut_id: point.from_cut_id,
                            },
                          }),
                        );
                        nav(`/threads/${fork.thread_id}`);
                        await refresh("threads");
                      })}
                    >
                      <GitBranchIcon />
                    </IconButton>
                  )}
                </div>
              </div>
            );
          })}
          {r.items?.some((item) => object(object(item).data).event) && (
            <details className="trace">
              <summary>{t("Run details", "运行详情")}</summary>
              {r.items.map((raw, i) => {
                const event = object(object(object(raw).data).event).value;
                return event ? (
                  <details key={i}>
                    <summary>
                      {String(object(event).name ?? object(event).type).replace(
                        "owlagent.harness.",
                        "",
                      )}
                    </summary>
                    <pre>{JSON.stringify(event, null, 2)}</pre>
                  </details>
                ) : null;
              })}
            </details>
          )}
        </section>
      ))}
      <div ref={bottom} />
    </State>
  );
}
function BotHistory() {
  const data = useData("bot:messages", () => api.GET("/api/v1/bot/messages"));
  return (
    <State query={data}>
      {data.data?.messages
        .slice()
        .reverse()
        .map((m) => (
          <div key={m.message_id} className={`message ${m.role}`}>
            {m.text}
            {m.attachments?.map((a) => (
              <a
                key={a.attachment_id}
                href={`/api/v1/threads/thread_bot/attachments/${a.attachment_id}`}
              >
                {a.filename}
              </a>
            ))}
          </div>
        ))}
    </State>
  );
}
function BotNotes() {
  const notes = useData("bot:notes", () => api.GET("/api/v1/bot/notes"));
  return (
    <div className="group">
      <Link to="/settings/source?path=bot/HEARTBEAT.md">HEARTBEAT.md</Link> ·{" "}
      <Link to="/settings/source?path=bot/AGENTS.md">AGENTS.md</Link>
      {notes.data?.map((n) => (
        <p key={n.thread_id}>{n.text}</p>
      ))}
    </div>
  );
}
type Focus = Extract<
  Api["Frame"],
  { op: "focus.snapshot" | "focus.approval_state" }
>;
function Interaction({
  id,
  request,
}: {
  id: string;
  request: Record<string, unknown>;
}) {
  const t = useLanguage(),
    [text, edit] = useState("{}"),
    prompt = object(request.prompt);
  const respond = async (action: Api["InteractionAction"]) => {
    await result(
      api.POST("/api/v1/threads/{id}/interactions/{interaction_id}/respond", {
        params: {
          path: { id, interaction_id: String(request.interaction_id) },
        },
        body: {
          action,
          content:
            action === "accept" && prompt.kind === "form"
              ? JSON.parse(text)
              : undefined,
        },
      }),
    );
  };
  return (
    <div className="group approval">
      <strong>{String(request.message)}</strong>
      {prompt.kind === "form" ? (
        <>
          <pre>{JSON.stringify(prompt.schema, null, 2)}</pre>
          <textarea
            aria-label="Response"
            value={text}
            onChange={(e) => edit(e.target.value)}
          />
        </>
      ) : typeof prompt.url === "string" && /^https?:\/\//.test(prompt.url) ? (
        <a href={prompt.url} target="_blank" rel="noreferrer">
          {prompt.url}
        </a>
      ) : null}
      <div className="row">
        <Action run={() => respond("decline")}>{t("Decline", "拒绝")}</Action>
        <Action className="primary" run={() => respond("accept")}>
          {t("Submit", "提交")}
        </Action>
      </div>
    </div>
  );
}
function Decisions({ id, focus }: { id: string; focus: Focus }) {
  const run = focus.op === "focus.snapshot" ? focus.active_run : focus;
  const [now, tick] = useState(Date.now()),
    [reason, setReason] = useState(""),
    [edited, edit] = useState<Record<string, string>>({}),
    [choices, select] = useState<string[]>([]),
    [answer, type] = useState("");
  const t = useLanguage(),
    requests = focus.pending_approvals.map(object);
  useEffect(() => {
    if (requests.length) {
      const timer = setInterval(() => tick(Date.now()), 1000);
      return () => clearInterval(timer);
    }
  }, [requests.length]);
  if (!run || !requests.length) return null;
  const end = run.approval_soft_deadline,
    remaining = end
      ? Math.ceil((end * (end < 1e12 ? 1000 : 1) - now) / 1000)
      : null;
  const send = async (body: Partial<Api["Approval"]>) => {
    await result(
      api.POST("/api/v1/threads/{id}/runs/{run_id}/approvals", {
        params: { path: { id, run_id: run.run_id } },
        body: {
          expected_approval_revision: run.approval_revision,
          expected_cut_id: run.latest_cut_id,
          ...body,
        },
      }),
    );
    await refresh("runs");
  };
  const q = object(object(object(requests[0].kind).external_result).arguments);
  const decide = (decision: "approve" | "deny") =>
    send({
      entries: requests.map((item) => ({
        request_id: String(item.request_id),
        decision,
        edited_arguments:
          decision === "approve" && edited[String(item.request_id)]
            ? JSON.parse(edited[String(item.request_id)])
            : undefined,
        deny_reason: decision === "deny" ? reason || undefined : undefined,
      })),
    });
  return (
    <div className="group approval">
      <div className="row">
        <strong>{t("Response needed", "需要回复")}</strong>
        <span className="spacer" />
        {remaining !== null && <small>{Math.max(0, remaining)}s</small>}
        {[120, 300].map((n) => (
          <Action key={n} run={() => send({ extend_seconds: n })}>
            +{n / 60}m
          </Action>
        ))}
      </div>
      {typeof q.question === "string" ? (
        <>
          <p>{q.question}</p>
          {Array.isArray(q.options) &&
            q.options.map((s) => (
              <button
                key={s}
                aria-pressed={choices.includes(s)}
                onClick={() =>
                  select(
                    choices.includes(s)
                      ? choices.filter((v) => v !== s)
                      : [...choices, s].slice(-Number(q.max_selections ?? 1)),
                  )
                }
              >
                {s}
              </button>
            ))}
          {!!q.allow_free_form && (
            <input
              aria-label="Answer"
              value={answer}
              onChange={(e) => type(e.target.value)}
            />
          )}
          <Action
            disabled={
              choices.length < Number(q.min_selections ?? 0) ||
              (!choices.length && !answer.trim()) ||
              Array.from(answer).length > 4096
            }
            run={() =>
              send({
                decision: { answer: { choices, text: answer || undefined } },
              })
            }
          >
            {t("Submit", "提交")}
          </Action>
        </>
      ) : (
        <>
          {requests.map((r) => (
            <details key={String(r.request_id)} open>
              <summary>
                {String(r.target ?? r.tool_name ?? r.request_id)}
              </summary>
              <pre>{JSON.stringify(r.kind, null, 2)}</pre>
              <textarea
                placeholder="Edit arguments (JSON)"
                value={edited[String(r.request_id)] ?? ""}
                onChange={(e) =>
                  edit({ ...edited, [String(r.request_id)]: e.target.value })
                }
              />
            </details>
          ))}
          <input
            placeholder="Reason for denying"
            value={reason}
            onChange={(e) => setReason(e.target.value)}
          />
          <div className="row">
            <Action run={() => decide("deny")}>{t("Deny", "拒绝")}</Action>
            <Action className="primary" run={() => decide("approve")}>
              {t("Approve", "允许")}
            </Action>
          </div>
        </>
      )}
    </div>
  );
}
