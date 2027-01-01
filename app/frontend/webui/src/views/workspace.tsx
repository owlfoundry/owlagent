import { useState } from "react";
import { Link, useSearchParams } from "react-router";
import { diffLines } from "diff";
import {
  api,
  refresh,
  useData,
  useDrafts,
  useThreads,
} from "../transport/owner";
import { enc, idPath, result } from "../transport/wire";
import type { Api } from "../transport/wire";
import { Action, State, useLanguage, statusLabel } from "../ui";
import { afterScheduleChange } from "./schedule-cursors";
import type { ScheduleMutation } from "./schedule-cursors";
export default function Workspace({ page }: { page: string }) {
  const t = useLanguage();
  return (
    <div className="scroll grow">
      <section className="page">
        {page === "inbox" ? (
          <Inbox />
        ) : page === "drafts" ? (
          <Drafts />
        ) : page === "memory" ? (
          <Memory />
        ) : page === "schedules" ? (
          <Schedules />
        ) : page === "usage" ? (
          <Usage />
        ) : (
          <Link to="/">{t("Open workbench", "打开工作台")}</Link>
        )}
      </section>
    </div>
  );
}
function Inbox() {
  const [filter, choose] = useState<"needs_human" | "updates" | "done">(
      "needs_human",
    ),
    [params] = useSearchParams(),
    t = useLanguage(),
    done = filter === "done";
  const list = useData(`inbox:${filter}`, () =>
    api.GET("/api/v1/inbox", {
      params: {
        query: {
          state: done ? "done" : "open",
          section: done ? undefined : filter,
        },
      },
    }),
  );
  const selected = params.get("inbox");
  return (
    <>
      <h1>{t("Inbox", "收件箱")}</h1>
      <div className="row wrap">
        {(["needs_human", "updates", "done"] as const).map((v, i) => (
          <button key={v} aria-pressed={filter === v} onClick={() => choose(v)}>
            {
              [
                t("Needs you", "待处理"),
                t("Updates", "更新"),
                t("Done", "已完成"),
              ][i]
            }
          </button>
        ))}
        <span className="spacer" />
        {!done && (
          <Action
            run={async () => {
              await result(
                api.POST("/api/v1/inbox/done-all", {
                  body: { section: filter },
                }),
              );
              await refresh("inbox", "summary");
            }}
          >
            {t("Mark all done", "全部完成")}
          </Action>
        )}
      </div>
      <State query={list}>
        {list.data?.items.map((item) => {
          const path = { item_id: item.item_id };
          return (
            <section
              className="item"
              key={item.item_id}
              data-selected={selected === item.item_id}
            >
              <div className="row">
                {!item.read_at && <i className="dot" />}
                <Link to={`/threads/${item.thread_id}?inbox=${item.item_id}`}>
                  {item.title}
                </Link>
                <small>{new Date(item.created_at).toLocaleString()}</small>
              </div>
              <p>{item.message}</p>
              <div className="row">
                <Action
                  run={async () => {
                    await result(
                      api.POST(
                        done
                          ? "/api/v1/inbox/{item_id}/reopen"
                          : "/api/v1/inbox/{item_id}/done",
                        { params: { path } },
                      ),
                    );
                    await refresh("inbox", "summary");
                  }}
                >
                  {done ? t("Reopen", "重新打开") : t("Done", "完成")}
                </Action>
                <Action
                  run={async () => {
                    await result(
                      api.POST(
                        item.read_at
                          ? "/api/v1/inbox/{item_id}/unread"
                          : "/api/v1/inbox/{item_id}/read",
                        { params: { path } },
                      ),
                    );
                    await refresh("inbox", "summary");
                  }}
                >
                  {item.read_at
                    ? t("Mark unread", "标为未读")
                    : t("Mark read", "标为已读")}
                </Action>
              </div>
            </section>
          );
        })}
        {!list.data?.items.length && (
          <p className="empty">
            {t("No messages in this section.", "此分组暂无消息。")}
          </p>
        )}
      </State>
    </>
  );
}
function Drafts() {
  const drafts = useDrafts(),
    t = useLanguage();
  return (
    <>
      <h1>{t("Drafts", "草稿")}</h1>
      <State query={drafts}>
        {drafts.data?.map((d) => (
          <div className="item row" key={d.draft_id}>
            <Link
              className="grow"
              to={
                d.thread_id === "thread_bot"
                  ? "/bot"
                  : d.thread_id
                    ? `/threads/${d.thread_id}`
                    : `/?project=${enc(d.scope_key.slice(4))}`
              }
            >
              {d.preview_text ||
                t(
                  `${d.attachment_count} attachments`,
                  `${d.attachment_count} 个附件`,
                )}
            </Link>
            <Action
              run={async () => {
                if (confirm(t("Discard draft?", "丢弃草稿？"))) {
                  await result(
                    api.DELETE("/api/v1/drafts/{scope_key}", {
                      params: {
                        path: { scope_key: d.scope_key },
                        query: { draft_id: d.draft_id },
                      },
                    }),
                  );
                  await refresh("drafts");
                }
              }}
            >
              {t("Discard", "丢弃")}
            </Action>
          </div>
        ))}
        {!drafts.data?.length && (
          <p className="empty">
            {t("No unsent drafts.", "没有未发送的草稿。")}
          </p>
        )}
      </State>
    </>
  );
}
function Schedules() {
  const [cursors, setCursors] = useState<string[]>([]),
    [newForm, open] = useState(false),
    cursor = cursors.at(-1),
    list = useData(`schedules:list:${cursor ?? "first"}`, () =>
      api.GET("/api/v1/schedules", { params: { query: { cursor } } }),
    ),
    t = useLanguage();
  function changed(mutation: ScheduleMutation) {
    const pageSize = list.data?.schedules.length ?? 0;
    setCursors((pages) => afterScheduleChange(pages, mutation, pageSize));
  }
  return (
    <>
      <div className="row">
        <h1>{t("Schedules", "计划任务")}</h1>
        <span className="spacer" />
        <button className="primary" onClick={() => open(!newForm)}>
          {newForm ? t("Cancel", "取消") : t("New schedule", "新建计划")}
        </button>
      </div>
      {newForm && (
        <ScheduleForm
          created={() => {
            changed("created");
            open(false);
          }}
        />
      )}
      <State query={list}>
        {list.data?.schedules.map((s) => (
          <ScheduleRow key={s.schedule_id} schedule={s} changed={changed} />
        ))}
        {!list.data?.schedules.length && !newForm && (
          <p className="empty">
            {t("No schedules on this page.", "本页没有计划任务。")}
          </p>
        )}
        <div className="row">
          <button
            disabled={!cursor}
            onClick={() => setCursors((pages) => pages.slice(0, -1))}
          >
            {t("Previous page", "上一页")}
          </button>
          <button
            disabled={!list.data?.next_cursor}
            onClick={() => {
              const next = list.data?.next_cursor;
              if (next) setCursors((pages) => [...pages, next]);
            }}
          >
            {t("Next page", "下一页")}
          </button>
        </div>
      </State>
    </>
  );
}
function ScheduleRow({
  schedule: summary,
  changed,
}: {
  schedule: Api["ScheduleSummary"];
  changed: (mutation: ScheduleMutation) => void;
}) {
  const [open, setOpen] = useState(false),
    t = useLanguage(),
    detail = useData(
      `schedules:detail:${summary.schedule_id}`,
      () =>
        api.GET("/api/v1/schedules/{id}", {
          params: idPath(summary.schedule_id),
        }),
      open,
    );
  return (
    <details
      className="item"
      onToggle={(event) => setOpen(event.currentTarget.open)}
    >
      <summary>
        {summary.name} ·{" "}
        {summary.enabled ? t("Enabled", "已启用") : t("Paused", "已暂停")}
      </summary>
      {open && (
        <State query={detail}>
          {detail.data && (
            <Occurrence schedule={detail.data} changed={changed} />
          )}
        </State>
      )}
    </details>
  );
}
function ScheduleForm({ created }: { created: () => void }) {
  const [name, set] = useState(""),
    [prompt, type] = useState(""),
    [expression, cron] = useState("0 9 * * 1-5"),
    [timezone, zone] = useState(
      Intl.DateTimeFormat().resolvedOptions().timeZone,
    ),
    [id, target] = useState(""),
    [times, preview] = useState<number[]>([]),
    threads = useThreads(),
    t = useLanguage();
  const rule: Api["ScheduleRule"] = { kind: "cron", timezone, expression };
  return (
    <div className="group form">
      <label>
        {t("Name", "名称")}
        <input value={name} onChange={(e) => set(e.target.value)} />
      </label>
      <label>
        {t("Prompt", "提示词")}
        <textarea value={prompt} onChange={(e) => type(e.target.value)} />
      </label>
      <label>
        {t("Conversation", "对话")}
        <select value={id} onChange={(e) => target(e.target.value)}>
          <option value="">{t("New chat", "新对话")}</option>
          {threads.data?.map((a) => (
            <option key={a.thread_id} value={a.thread_id}>
              {a.title || a.thread_id}
            </option>
          ))}
        </select>
      </label>
      <label>
        {t("Cron", "Cron 表达式")}
        <input
          value={expression}
          onChange={(e) => {
            cron(e.target.value);
            preview([]);
          }}
        />
      </label>
      <label>
        {t("Time zone", "时区")}
        <input
          value={timezone}
          onChange={(e) => {
            zone(e.target.value);
            preview([]);
          }}
        />
      </label>
      <div className="row">
        <Action
          run={async () =>
            preview(
              await result(
                api.POST("/api/v1/schedules/preview", { body: { rule } }),
              ),
            )
          }
        >
          {t("Preview", "预览")}
        </Action>
        <Action
          className="primary"
          disabled={!name || !prompt}
          run={async () => {
            await result(
              api.POST("/api/v1/schedules", {
                body: {
                  name,
                  prompt,
                  rule,
                  target: id
                    ? { mode: "thread", thread_id: id }
                    : { mode: "new_thread" },
                },
              }),
            );
            created();
            await refresh("schedules");
          }}
        >
          {t("Create", "创建")}
        </Action>
      </div>
      {times.map((time) => (
        <small key={time}>
          {new Date(time * 1000).toLocaleString(undefined, {
            timeZone: timezone,
          })}
        </small>
      ))}
    </div>
  );
}
function Occurrence({
  schedule: s,
  changed,
}: {
  schedule: Api["Schedule"];
  changed: (mutation: ScheduleMutation) => void;
}) {
  const [cursors, setCursors] = useState<string[]>([]);
  const [draft, setDraft] = useState<{
    name: string;
    prompt: string;
    version: number;
  }>();
  const cursor = cursors.at(-1),
    t = useLanguage();
  const params = idPath(s.schedule_id),
    list = useData(`schedules:${s.schedule_id}:${cursor ?? "first"}`, () =>
      api.GET("/api/v1/schedules/{id}/occurrences", {
        params: { ...params, query: { cursor, limit: 30 } },
      }),
    );
  return (
    <>
      {draft ? (
        <div className="form">
          <label>
            {t("Name", "名称")}
            <input
              value={draft.name}
              onChange={(event) =>
                setDraft({ ...draft, name: event.target.value })
              }
            />
          </label>
          <label>
            {t("Prompt", "提示词")}
            <textarea
              value={draft.prompt}
              onChange={(event) =>
                setDraft({ ...draft, prompt: event.target.value })
              }
            />
          </label>
          <div className="row">
            <button onClick={() => setDraft(undefined)}>
              {t("Cancel", "取消")}
            </button>
            <Action
              disabled={!draft.name.trim() || !draft.prompt.trim()}
              run={async () => {
                await result(
                  api.PUT("/api/v1/schedules/{id}", {
                    params,
                    body: {
                      version: draft.version,
                      schedule: {
                        ...s.schedule,
                        name: draft.name,
                        prompt: draft.prompt,
                      },
                    },
                  }),
                );
                setDraft(undefined);
                await refresh("schedules");
              }}
            >
              {t("Save", "保存")}
            </Action>
          </div>
        </div>
      ) : (
        <p>{s.schedule.prompt}</p>
      )}
      <div className="row wrap">
        {!draft && (
          <button
            onClick={() =>
              setDraft({
                name: s.schedule.name,
                prompt: s.schedule.prompt,
                version: s.version,
              })
            }
          >
            {t("Edit", "编辑")}
          </button>
        )}
        <Action
          run={async () => {
            await result(
              api.PUT("/api/v1/schedules/{id}", {
                params,
                body: {
                  schedule: { ...s.schedule, enabled: !s.schedule.enabled },
                  version: s.version,
                },
              }),
            );
            changed("enabled-changed");
            await refresh("schedules");
          }}
        >
          {s.schedule.enabled ? t("Pause", "暂停") : t("Resume", "恢复")}
        </Action>
        <Action
          run={async () => {
            await result(api.POST("/api/v1/schedules/{id}/run", { params }));
            await refresh("schedules");
          }}
        >
          {t("Run now", "立即运行")}
        </Action>
        <Action
          run={async () => {
            if (confirm(t("Delete this schedule?", "删除这个计划任务？"))) {
              await result(api.DELETE("/api/v1/schedules/{id}", { params }));
              changed("deleted");
              await refresh("schedules");
            }
          }}
        >
          {t("Delete", "删除")}
        </Action>
      </div>
      {list.data?.items.map((o) => (
        <div key={o.occurrence_id}>
          {new Date(o.scheduled_at * 1000).toLocaleString()} ·{" "}
          {o.thread_id ? (
            <Link to={`/threads/${o.thread_id}`}>
              {statusLabel(o.status, t)}
            </Link>
          ) : (
            statusLabel(o.status, t)
          )}
        </div>
      ))}
      {list.error && <p role="alert">{String(list.error)}</p>}
      <div className="row">
        <button
          disabled={!cursor}
          onClick={() => setCursors((pages) => pages.slice(0, -1))}
        >
          {t("Newer runs", "较新的运行")}
        </button>
        <button
          disabled={!list.data?.next_cursor}
          onClick={() => {
            const next = list.data?.next_cursor;
            if (next) setCursors((pages) => [...pages, next]);
          }}
        >
          {t("Older runs", "较早的运行")}
        </button>
      </div>
    </>
  );
}
function Memory() {
  const t = useLanguage(),
    scopes = useData("memory:scopes", () => api.GET("/api/v1/memory/scopes")),
    [selected, select] = useState(""),
    scope = selected || scopes.data?.[0]?.scope || "";
  return (
    <>
      <h1>{t("Memory", "记忆")}</h1>
      <State query={scopes}>
        {scope ? (
          <>
            <select
              aria-label={t("Memory scope", "记忆范围")}
              value={scope}
              onChange={(e) => select(e.target.value)}
            >
              {scopes.data?.map((s) => (
                <option key={s.scope}>{s.scope}</option>
              ))}
            </select>
            <MemoryScope key={scope} scope={scope} />
          </>
        ) : (
          <Link to="/settings/memory">{t("Configure memory", "配置记忆")}</Link>
        )}
      </State>
    </>
  );
}
function MemoryScope({ scope }: { scope: string }) {
  const t = useLanguage(),
    path = { scope },
    files = useData(`memory:${scope}`, () =>
      api.GET("/api/v1/memory/{scope}/files", { params: { path } }),
    ),
    [selected, set] = useState(""),
    name =
      selected ||
      files.data?.find((f) => f.path === "MEMORY.md")?.path ||
      files.data?.[0]?.path ||
      "",
    [next, create] = useState("");
  return (
    <>
      <nav>
        {files.data?.map((f) => (
          <button
            key={f.path}
            aria-pressed={name === f.path}
            onClick={() => set(f.path)}
          >
            {f.path}
          </button>
        ))}
      </nav>
      <div className="row">
        <input
          placeholder={t("New file path", "新文件路径")}
          value={next}
          onChange={(e) => create(e.target.value)}
        />
        <button disabled={!next} onClick={() => set(next)}>
          {t("New file", "新建文件")}
        </button>
      </div>
      {name && (
        <MemoryEditor
          key={name}
          scope={scope}
          name={name}
          exists={!!files.data?.some((f) => f.path === name)}
        />
      )}
    </>
  );
}
function MemoryEditor({
  scope,
  name,
  exists,
}: {
  scope: string;
  name: string;
  exists: boolean;
}) {
  const params = { path: { scope }, query: { path: name } },
    [draft, edit] = useState<{ value: string; version?: string }>(),
    [rev, select] = useState<Api["MemoryRevision"]>();
  const file = useData(
      `memory:${scope}:${name}`,
      () => api.GET("/api/v1/memory/{scope}/files", { params }),
      exists,
    ),
    history = useData(
      `memory:${scope}:${name}:revisions`,
      () => api.GET("/api/v1/memory/{scope}/revisions", { params }),
      exists,
    );
  const current = file.data?.[0],
    value = draft?.value ?? current?.text ?? "",
    t = useLanguage();
  return (
    <>
      <h3>{name}</h3>
      <textarea
        className="code"
        rows={14}
        aria-label={t("File memory", "文件记忆")}
        value={value}
        onChange={(e) =>
          edit({
            value: e.target.value,
            version: draft?.version ?? current?.version,
          })
        }
      />
      <div className="row">
        <Action
          className="primary"
          disabled={!draft}
          run={async () => {
            await result(
              api.PUT("/api/v1/memory/{scope}/files", {
                params: { path: { scope } },
                body: {
                  path: name,
                  text: value,
                  expected_version: draft?.version,
                },
              }),
            );
            await refresh("memory");
            edit(undefined);
          }}
        >
          {t("Save", "保存")}
        </Action>
        {history.data?.items.map((r) => (
          <button key={r.seq} onClick={() => select(r)}>
            #{r.seq} {r.operation}
          </button>
        ))}
      </div>
      {rev && (
        <>
          <pre>
            {diffLines(value, rev.content ?? "").map((part, i) => (
              <span
                key={i}
                className={part.added ? "add" : part.removed ? "remove" : ""}
              >
                {part.value}
              </span>
            ))}
          </pre>
          <Action
            disabled={!!draft}
            run={async () => {
              await result(
                api.POST("/api/v1/memory/{scope}/restore", {
                  params: { path: { scope } },
                  body: {
                    path: name,
                    expected_version: current?.version,
                    revision: rev.seq,
                  },
                }),
              );
              select(undefined);
              await refresh("memory");
            }}
          >
            {t("Restore revision", "恢复此版本")}
          </Action>
        </>
      )}
    </>
  );
}
function Usage() {
  const t = useLanguage(),
    [days, choose] = useState(30),
    ledger = useData(`usage:${days}`, () =>
      api.GET("/api/v1/usage", { params: { query: { days } } }),
    ),
    rows = ledger.data?.daily ?? [],
    max = Math.max(
      1,
      ...rows.map(
        (r) => (r.totals.input_tokens ?? 0) + (r.totals.output_tokens ?? 0),
      ),
    );
  return (
    <>
      <div className="row">
        <h1>{t("Usage", "用量")}</h1>
        <span className="spacer" />
        {[7, 30, 90].map((n) => (
          <button key={n} aria-pressed={days === n} onClick={() => choose(n)}>
            {n}d
          </button>
        ))}
      </div>
      <State query={ledger}>
        <h3>{t("Daily tokens · UTC", "每日令牌 · UTC")}</h3>
        {rows.some(
          (row) =>
            row.totals.input_tokens != null || row.totals.output_tokens != null,
        ) ? (
          <figure className="usage-figure">
            <svg
              className="chart"
              role="img"
              aria-label={t(
                "Daily input and output tokens",
                "每日输入和输出令牌",
              )}
            >
              {[0, 0.5, 1].map((f) => (
                <g key={f}>
                  <line
                    x1="52"
                    x2="100%"
                    y1={166 - f * 146}
                    y2={166 - f * 146}
                    stroke="var(--line)"
                  />
                  <text x="44" textAnchor="end" y={170 - f * 146}>
                    {Intl.NumberFormat(undefined, {
                      notation: "compact",
                      maximumFractionDigits: 1,
                    }).format(max * f)}
                  </text>
                </g>
              ))}
              <svg
                x="52"
                width="calc(100% - 52px)"
                height="200"
                className="chart-plot"
              >
                {rows.map((r, i) => {
                  const input = ((r.totals.input_tokens ?? 0) * 146) / max,
                    output = ((r.totals.output_tokens ?? 0) * 146) / max;
                  const x = `${(100 * (i + 0.14)) / rows.length}%`,
                    width = `${72 / rows.length}%`;
                  return (
                    <g key={r.day_utc}>
                      <title>
                        {r.day_utc}: {r.totals.input_tokens ?? "—"} /{" "}
                        {r.totals.output_tokens ?? "—"}
                      </title>
                      <rect
                        x={x}
                        width={width}
                        y={166 - input}
                        height={input}
                        fill="var(--signal)"
                      />
                      <rect
                        x={x}
                        width={width}
                        y={166 - input - output}
                        height={output}
                        fill="var(--secondary)"
                      />
                      {(i === 0 ||
                        i === rows.length - 1 ||
                        i === Math.floor(rows.length / 2)) && (
                        <text
                          x={`${(100 * (i + 0.5)) / rows.length}%`}
                          y="188"
                          textAnchor={
                            i === 0
                              ? "start"
                              : i === rows.length - 1
                                ? "end"
                                : "middle"
                          }
                        >
                          {r.day_utc.slice(5)}
                        </text>
                      )}
                    </g>
                  );
                })}
              </svg>
            </svg>
            <figcaption>
              <span>{t("Input", "输入")}</span>
              <span>{t("Output", "输出")}</span>
            </figcaption>
          </figure>
        ) : (
          <p className="empty">{t("No measured usage.", "暂无用量记录。")}</p>
        )}
        {ledger.data && (
          <div className="group">
            {(["root", "subagent", "totals"] as const).map((k) => {
              const v = ledger.data![k];
              return (
                <div className="item row" key={k}>
                  <strong className="grow">
                    {
                      {
                        root: t("Root", "主智能体"),
                        subagent: t("Subagents", "子智能体"),
                        totals: t("Total", "合计"),
                      }[k]
                    }
                  </strong>
                  <span>
                    {t("In", "输入")} {v.input_tokens?.toLocaleString() ?? "—"}
                  </span>
                  <span>
                    {t("Out", "输出")}{" "}
                    {v.output_tokens?.toLocaleString() ?? "—"}
                  </span>
                  {Object.entries(v.currency_totals).map(([currency, n]) => (
                    <span key={currency}>
                      {n} {currency}
                    </span>
                  ))}
                </div>
              );
            })}
          </div>
        )}
      </State>
      <Quotas />
    </>
  );
}
export function Quotas() {
  const data = useData("quotas", () => api.GET("/api/v1/auth/quotas")),
    t = useLanguage();
  return (
    <>
      <h3>{t("Subscription quotas", "订阅配额")}</h3>
      {data.data?.items.map((item, i) => (
        <div className="item" key={i}>
          {item.source} · {statusLabel(item.status, t)}
          {item.snapshot?.buckets.map((b) => (
            <div className="row" key={b.name}>
              <span
                className="ring"
                style={{
                  background: `conic-gradient(var(--signal) ${(b.remaining_fraction ?? 0) * 100}%,var(--line) 0)`,
                }}
              />
              {b.name}{" "}
              {b.unlimited
                ? t("Unlimited", "不限")
                : b.remaining_fraction != null
                  ? `${Math.round(b.remaining_fraction * 100)}%`
                  : "—"}
            </div>
          ))}
        </div>
      ))}
      {!data.data?.items.length && (
        <small>{t("No connected accounts", "尚未连接账号")}</small>
      )}
      <Action
        run={async () => {
          await result(api.POST("/api/v1/auth/quotas/refresh"));
          await refresh("quotas");
        }}
      >
        {t("Refresh", "刷新")}
      </Action>
    </>
  );
}
