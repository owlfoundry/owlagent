import {
  acpPermission,
  approvalArgs,
  editedArgs,
  groupItems,
  itemKey,
  mergeItems,
  valueText,
} from "./transport/display";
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
  composer,
  attachment,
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
import {
  Action,
  IconButton,
  locale,
  State,
  useLanguage,
  statusLabel,
} from "./ui";
import Editor, { uploadFile } from "./editor";
import GoalDrawer from "./goal";
import { useSideConversation } from "./side";
import { Slot } from "./plugins/host";
import { McpAppCard } from "./mcp";
import { PendingPromptCard, type RestorePrompt } from "./pending-prompt";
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
  const [initial, choose] = useState<Api["InitialConfig"]>({}),
    [iterations, setIterations] = useState("5"),
    [options, show] = useState(false),
    [details, toggle] = useState(false),
    [goalOpen, setGoalOpen] = useState(false);
  const side = useSideConversation(id);
  const state = useSyncExternalStore(realtime.subscribe, realtime.read);
  const focus = state.id === id ? state.focus : undefined;
  const goal = tr?.goal;
  const ongoing = goal?.status === "running" || goal?.status === "waiting";
  const goalHeadEnabled = !!id && !!ongoing && !active;
  const display = useQuery({
    queryKey: ["goal-head", id],
    queryFn: () =>
      result(
        api.GET("/api/v1/threads/{id}/display", {
          params: { ...idPath(id), query: { limit: 1 } },
        }),
      ),
    enabled: goalHeadEnabled,
  });
  useEffect(() => {
    if (goalHeadEnabled) void display.refetch();
  }, [goalHeadEnabled, id, goal?.iteration, tr?.writer_epoch]);
  const goalRun = active?.run_id ?? display.data?.runs[0]?.run_id;
  const config_patch = Object.keys(initial).length ? initial : undefined;
  const skills = useData(
    `skills:${id}`,
    () => api.GET("/api/v1/skills", { params: { query: { thread_id: id } } }),
    !!id && !bot,
  );
  const scope = id ? `thread:${id}` : `new:${project}`;
  const open = (target: string) => nav(`/threads/${target}`);
  const restoreRef = useRef<RestorePrompt | null>(null);
  const pending = tr?.pending_prompt;
  const legacyRetry = !pending && tr?.retryable_run_id;
  const botStatus = useData("bot", () => api.GET("/api/v1/bot"), bot);
  const [transfer, setTransfer] = useState<File>();
  useEffect(() => {
    if (id && pendingTransfer?.target === id) {
      setTransfer(pendingTransfer.file);
      pendingTransfer = undefined;
    }
    return () => {
      if (
        pendingTransfer &&
        location.pathname !== `/threads/${pendingTransfer.target}`
      )
        pendingTransfer = undefined;
    };
  }, [id]);
  async function send(room: DraftRoomClient) {
    const captured = room.capture(!bot && !active),
      mode = room.read().mode;
    if (
      !active &&
      mode === "goal" &&
      (!Number.isInteger(Number(iterations)) ||
        Number(iterations) < 2 ||
        Number(iterations) > 20)
    )
      throw Error(
        t(
          t("Goal requires 2–20 iterations", "目标需要 2 至 20 次迭代"),
          "目标需要 2 至 20 次迭代",
        ),
      );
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
            config_patch,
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
        notice.set(
          String(
            object(receipt).state ?? t("Steering submitted", "引导消息已提交"),
          ),
        );
      } else {
        const list =
          skills.data ??
          (await result(
            api.GET("/api/v1/skills", {
              params: { query: { thread_id: target } },
            }),
          ));
        const refs =
          room.restoredSkills(captured.parts) ?? mentions(captured.parts, list);
        await result(
          api.POST("/api/v1/threads/{id}/runs", {
            params: idPath(target),
            body: {
              ...captured,
              mode,
              max_iterations: mode === "goal" ? Number(iterations) : undefined,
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
    if (!bot && tr?.unread && document.visibilityState === "visible")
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
        throw Error(
          t(
            t("Waiting for draft synchronization", "正在等待草稿同步"),
            "正在等待草稿同步",
          ),
        );
      // The promotion frame can beat the POST response. Publish the handoff
      // before starting the request, keyed by this create's proposed ID.
      const target = `thread_${crypto.randomUUID().replaceAll("-", "")}`;
      pendingTransfer = { target, file };
      try {
        const created = await result(
          api.POST("/api/v1/threads", {
            body: {
              thread_id: target,
              project_id: project || null,
              config_patch,
              consume_draft_scope: { scope_key: scope, draft_id: room.id },
            },
          }),
        );
        open(created.thread_id);
        void refresh("threads", "drafts");
      } catch (error) {
        if (pendingTransfer?.target === target) pendingTransfer = undefined;
        throw error;
      }
      return;
    }
    const item = await uploadFile(
      `/api/v1/threads/${enc(id)}/attachments`,
      file,
    );
    if (transfer === file) setTransfer(undefined);
    return item;
  };
  const targetModel =
    initial.default_model_id ||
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
            {active && <small>{statusLabel(active.status, t)}</small>}
            {focus?.pending_interactions.map((raw) => {
              const request = object(raw);
              return (
                <Interaction
                  key={String(request.interaction_id)}
                  id={id}
                  request={request}
                />
              );
            })}
            {id && focus && (
              <Decisions
                id={id}
                key={JSON.stringify(focus.pending_approvals)}
                focus={focus}
              />
            )}
            {pending && (
              <PendingPromptCard
                prompt={pending}
                restore={(prompt) => {
                  if (!restoreRef.current?.(prompt)) return false;
                  if (prompt.max_iterations != null)
                    setIterations(String(prompt.max_iterations));
                  return true;
                }}
                retry={async () => {
                  await result(
                    api.POST("/api/v1/threads/{id}/pending-prompt/retry", {
                      params: idPath(id),
                      body: { retry_of: pending.execution_id },
                    }),
                  );
                  await refresh(`thread:${id}`, "runs");
                }}
              />
            )}
            {legacyRetry && (
              <div className="row">
                <Action
                  run={async () => {
                    await result(
                      api.POST("/api/v1/threads/{id}/runs/{run_id}/retry", {
                        params: { path: { id, run_id: legacyRetry } },
                      }),
                    );
                    await refresh("runs");
                  }}
                >
                  {t("Retry", "重试")}
                </Action>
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
                {botStatus.data?.paused
                  ? t("Resume", "恢复")
                  : t("Pause", "暂停")}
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
            {tr.side_available && (
              <button onClick={() => side.show()}>
                {t("Side chat", "旁聊")}
              </button>
            )}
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
        {goal && tr && !bot && (
          <>
            <button
              className="goal-bar row"
              onClick={() => setGoalOpen(true)}
              aria-haspopup="dialog"
            >
              <strong>
                {t("Goal", "目标")} · {goal.iteration}/{goal.max_iterations}
              </strong>
              <span className="grow truncate" title={goal.objective}>
                {goal.status === "waiting" && !!tr.active_worker_count
                  ? t("Waiting for workers", "等待工作线程")
                  : goal.objective}
              </span>
              <small>{statusLabel(goal.status, t)}</small>
            </button>
            {goalOpen && (
              <GoalDrawer
                key={goal.goal_id ?? "legacy"}
                thread={tr}
                goal={goal}
                close={() => setGoalOpen(false)}
                continuation={tr.selected_cut_id ?? goalRun}
              />
            )}
          </>
        )}
        {tr?.side_available && !bot && side.drawer}
        {options && (
          <ModelPicker
            id={id}
            thread={tr}
            initial={initial}
            choose={choose}
            project={project}
          />
        )}
        <Editor
          key={scope}
          path={`/api/v1/ws/drafts/${enc(scope)}`}
          promote={open}
          send={send}
          upload={upload}
          transfer={transfer}
          registerUpload={attachment.set}
          restoreRef={restoreRef}
          commands={
            bot
              ? undefined
              : [
                  {
                    name: "goal",
                    label: ongoing
                      ? t("Inspect the current Goal", "查看当前目标")
                      : t("Stage Goal mode", "切换到目标模式"),
                    run: (room) => {
                      if (ongoing) setGoalOpen(true);
                      else room.mode("goal");
                    },
                  },
                  {
                    name: "worktree",
                    label: ongoing
                      ? t("Unavailable during a Goal", "目标进行时不可用")
                      : t("Stage Worktree mode", "切换到工作树模式"),
                    run: (room) => {
                      if (!ongoing) room.mode("worktree");
                    },
                  },
                  {
                    name: "normal",
                    label: t("Stage Normal mode", "切换到普通模式"),
                    run: (room) => room.mode("normal"),
                  },
                  ...(tr?.side_available
                    ? [
                        {
                          name: "btw",
                          label: t("Open side chat", "打开旁聊"),
                          args: true,
                          run: (_room: DraftRoomClient, question: string) =>
                            side.show(question),
                        },
                      ]
                    : []),
                ]
          }
          peerCommands={
            tr?.config?.agent_runtime === "acp" ||
            (!id &&
              selectors.data?.agents.find((a) => a.id === initial.agent_id)
                ?.runtime === "acp")
          }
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
          dictationTitle={tr?.title ?? undefined}
          dictate={{
            transcribe: (wav, reference, signal) =>
              result(
                api.POST("/api/v1/dictation", {
                  signal,
                  body: {
                    ...reference,
                    wav_base64: wav,
                    locale: locale.read(),
                    thread_id: id || undefined,
                    project_id: !id ? project || undefined : undefined,
                  },
                }),
              ),
            incremental: selectors.data?.dictation_incremental
              ? {
                  chunk: async (wav, signal) =>
                    (
                      await result(
                        api.POST("/api/v1/dictation/chunk", {
                          signal,
                          body: {
                            wav_base64: wav,
                            thread_id: id || undefined,
                            project_id: !id ? project || undefined : undefined,
                          },
                        }),
                      )
                    ).text,
                  finalize: (text, reference, signal) =>
                    result(
                      api.POST("/api/v1/dictation/finalize", {
                        signal,
                        body: {
                          ...reference,
                          transcript: text,
                          locale: locale.read(),
                          thread_id: id || undefined,
                          project_id: !id ? project || undefined : undefined,
                        },
                      }),
                    ),
                }
              : undefined,
          }}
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
                  disabled={ongoing}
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
              {!bot && !active && !ongoing && (
                <>
                  <button
                    type="button"
                    aria-pressed={room.read().mode === "goal"}
                    onClick={() =>
                      room.mode(room.read().mode === "goal" ? "normal" : "goal")
                    }
                  >
                    {t("Goal", "目标")}
                  </button>
                  {room.read().mode === "goal" && (
                    <label className="iterations">
                      <input
                        aria-label={t("Max iterations", "最大迭代次数")}
                        title={t("Max iterations", "最大迭代次数")}
                        type="number"
                        min={2}
                        max={20}
                        value={iterations}
                        onChange={(e) => setIterations(e.target.value)}
                      />
                      {t("turns", "轮")}
                    </label>
                  )}
                </>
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
let pendingTransfer: { target: string; file: File } | undefined;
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
  initial,
  choose,
  project,
}: {
  id: string;
  thread?: Api["Thread"];
  initial: Api["InitialConfig"];
  choose: (next: Api["InitialConfig"]) => void;
  project: string;
}) {
  const t = useLanguage();
  const selectors = useSelectors(),
    model = thread?.config?.default_model_id ?? initial.default_model_id ?? "",
    agent = thread?.config?.agent_id ?? initial.agent_id ?? "";
  const controls = useData(`controls:${id}:${project}:${agent}:${model}`, () =>
    api.GET("/api/v1/models/controls", {
      params: {
        query: {
          thread_id: id || undefined,
          model_id: model || undefined,
          agent_id: agent || undefined,
          project_id: id ? undefined : project,
        },
      },
    }),
  );
  async function patch(value: Api["InitialConfig"]) {
    if (!id) {
      if (value.model_controls) {
        const next = { ...initial.model_controls, ...value.model_controls };
        if (value.model_controls.fast) delete next.service_tier;
        if (value.model_controls.service_tier) delete next.fast;
        choose({ ...initial, model_controls: next });
      } else choose({ ...initial, ...value, model_controls: undefined });
      return;
    }
    if (!thread) return;
    await result(
      api.PATCH("/api/v1/threads/{id}/config", {
        params: idPath(id),
        body: {
          expected_config_version: thread.config_version,
          ...value,
          clear_default_model: value.default_model_id === null,
        },
      }),
    );
    await refresh("thread", "controls");
  }
  return (
    <div className="group options">
      <label>
        {t("Agent", "智能体")}
        <select
          value={agent}
          onChange={(e) =>
            act(() => patch({ agent_id: e.target.value || null }))()
          }
        >
          {!id && <option value="">{t("Default", "默认")}</option>}
          {selectors.data?.agents.map((a) => (
            <option key={a.id} value={a.id}>
              {a.name || a.id}
            </option>
          ))}
        </select>
      </label>
      <label>
        {t("Model", "模型")}
        <select
          value={model}
          onChange={(e) =>
            act(() => patch({ default_model_id: e.target.value || null }))()
          }
        >
          <option value="">{t("Default", "默认")}</option>
          {selectors.data?.model_presets.map((m) => (
            <option key={m.id} value={m.id}>
              {m.name || m.id}
            </option>
          ))}
        </select>
      </label>
      {controls.error && <small role="alert">{String(controls.error)}</small>}
      {Object.entries(controls.data?.controls ?? {}).map(([axis, c]) => {
        const draft = initial.model_controls;
        const current =
          draft && axis in draft
            ? draft[axis as keyof Api["ModelControls"]]
            : c.value;
        return (
          <label key={axis}>
            {axis}
            <select
              disabled={!c.available}
              title={c.reason ?? undefined}
              value={current ?? "default"}
              onChange={(e) => {
                const value = e.target.value;
                void act(() =>
                  patch({
                    model_controls: {
                      [axis]: value === "default" ? null : value,
                    },
                  }),
                )();
              }}
            >
              <option value="default">{t("Default", "默认")}</option>
              {c.choices.map((v) => (
                <option key={v}>{v}</option>
              ))}
            </select>
          </label>
        );
      })}
    </div>
  );
}
function formatted(field: unknown) {
  const text = valueText(field);
  if (!/^[{[]/.test(text.trim())) return text;
  try {
    const parsed = JSON.parse(text);
    const body = object(object(parsed).data).content;
    if (
      typeof parsed?.source === "string" &&
      Array.isArray(body) &&
      body.every((part) => typeof object(part).text === "string")
    )
      return body.map((part) => part.text).join("\n");
    return JSON.stringify(parsed, null, 2);
  } catch {
    return text;
  }
}
function Worked({ steps }: { steps: unknown[] }) {
  const t = useLanguage();
  return (
    <details className="worked">
      <summary>
        {t("Worked", "执行过程")} · {steps.length}{" "}
        {t(steps.length === 1 ? "step" : "steps", "步")}
      </summary>
      {steps.map((raw) => {
        const item = object(raw),
          data = object(item.data),
          tool = object(item.shape).name;
        return (
          <section key={itemKey(item)}>
            <strong>
              {typeof tool === "string" ? tool : t("Reasoning", "思考")}
            </strong>
            {data.content != null && (
              <Suspense fallback={valueText(data.content)}>
                <Prose text={valueText(data.content)} />
              </Suspense>
            )}
            {data.args != null && (
              <>
                <small>{t("Arguments", "参数")}</small>
                <pre>{formatted(data.args) || t("No arguments", "无参数")}</pre>
              </>
            )}
            {data.result != null && (
              <>
                <small>{t("Output", "结果")}</small>
                <pre>{formatted(data.result)}</pre>
              </>
            )}
          </section>
        );
      })}
    </details>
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
  const state = useSyncExternalStore(realtime.subscribe, realtime.read);
  const live = state.id === id ? state.live : undefined;
  const runs = [
    ...new Map(
      [...(display.data?.runs ?? []), ...older].map((r) => [r.run_id, r]),
    ).values(),
  ].reverse();
  const active = useRuns().data?.find((run) => run.thread_id === id);
  if (
    live &&
    active?.run_id === live.run_id &&
    !runs.some((r) => r.run_id === live.run_id) &&
    live.items.length
  )
    runs.push({
      run_id: live.run_id,
      items: live.items,
      watermark: live.watermark,
      run_ordinal: 0,
      history_revision: display.data?.history_revision ?? 0,
      active_tail: [],
      sealed_page_digests: [],
    });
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
          {groupItems(mergeItems({ ...r, items: r.items ?? [] }, live)).map(
            (group) => {
              if ("steps" in group)
                return (
                  <Worked key={itemKey(group.steps[0])} steps={group.steps} />
                );
              if ("activity" in group)
                return (
                  <div className="tool-activity" key={group.key}>
                    {group.activity}
                  </div>
                );
              const raw = group.message;
              const item = object(raw),
                shape = object(item.shape),
                data = object(item.data),
                role = String(shape.role ?? ""),
                text = valueText(data.content ?? data.text);
              const metadata = object(
                data["metadata.owlagent.attachments"],
              ).value;
              const files = Array.isArray(metadata)
                ? metadata.map((raw) => object(object(raw).attachment))
                : [];
              const point = branch.data?.points.find(
                (p) => p.input_run_id === r.run_id,
              );
              if (!role || (!text && !files.length)) return null;
              return (
                <div className={`message ${role}`} key={itemKey(item)}>
                  {role === "user" ? (
                    text
                  ) : (
                    <Suspense fallback={text}>
                      <Prose
                        text={text}
                        complete={
                          item.status === "completed" && role === "assistant"
                        }
                      />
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
                            t(
                              "Replace this turn and rewind later messages",
                              "替换本轮消息并回退后续消息",
                            ),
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
            },
          )}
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
  const newest = data.data?.messages[0]?.message_id;
  useEffect(() => {
    if (!data.data) return;
    const mark = () => {
      if (!document.hidden)
        void act(async () => {
          await result(api.POST("/api/v1/bot/read"));
          await refresh("summary");
        })();
    };
    mark();
    document.addEventListener("visibilitychange", mark);
    return () => document.removeEventListener("visibilitychange", mark);
  }, [newest, !!data.data]);
  return (
    <State query={data}>
      {data.data?.messages
        .slice()
        .reverse()
        .map((m) => (
          <div key={m.message_id} className={`message ${m.role}`}>
            {m.role === "assistant" ? (
              <Suspense fallback={m.text}>
                <Prose text={m.text} complete />
              </Suspense>
            ) : (
              m.text
            )}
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
            aria-label={t("Response", "回复")}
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
  const permission = acpPermission(requests[0]);
  const decide = (decision: "approve" | "deny") =>
    send({
      entries: requests.map((item) => ({
        request_id: String(item.request_id),
        decision,
        edited_arguments:
          decision === "approve"
            ? editedArgs(item, edited[String(item.request_id)])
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
      {permission ? (
        <>
          <strong>{permission.title}</strong>
          <div className="row wrap">
            {permission.options.map(({ id, name, body }) => (
              <Action key={id} run={() => send(body)}>
                {name}
              </Action>
            ))}
            <Action run={() => send({ decision: "cancel" })}>
              {t("Cancel", "取消")}
            </Action>
          </div>
        </>
      ) : typeof q.question === "string" ? (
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
                      : q.max_selections == null
                        ? [...choices, s]
                        : [...choices, s].slice(-Number(q.max_selections)),
                  )
                }
              >
                {s}
              </button>
            ))}
          {!!q.allow_free_form && (
            <input
              aria-label={t("Answer", "回答")}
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
              <details>
                <summary>{t("Request details", "请求详情")}</summary>
                <pre>{JSON.stringify(r.kind ?? r.target, null, 2)}</pre>
              </details>
              <textarea
                placeholder={t("Edit arguments (JSON)", "编辑参数（JSON）")}
                aria-label={t("Edit arguments (JSON)", "编辑参数（JSON）")}
                disabled={
                  r.override_allowed === false || approvalArgs(r) === undefined
                }
                value={edited[String(r.request_id)] ?? approvalArgs(r) ?? ""}
                onChange={(e) =>
                  edit({ ...edited, [String(r.request_id)]: e.target.value })
                }
              />
            </details>
          ))}
          <input
            placeholder={t("Reason for denying", "拒绝原因")}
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
