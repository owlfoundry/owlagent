import { lazy, Suspense, useEffect, useState } from "react";
import {
  ListChecksIcon,
  FolderIcon,
  GitDiffIcon,
  TerminalWindowIcon,
  BrowserIcon,
  InfoIcon,
  XIcon,
} from "@phosphor-icons/react";
import {
  api,
  refresh,
  useData,
  usePlugins,
  useThread,
} from "../transport/owner";
import { enc, idPath, result } from "../transport/wire";
import { Action, IconButton, State, useLanguage, statusLabel } from "../ui";
import { Slot } from "../plugins/host";
import type { MouseEvent } from "react";
const Files = lazy(() => import("./files")),
  Terminal = lazy(() => import("./terminal")),
  BrowserViewer = lazy(() => import("./browser"));
const tabs = [
  ["Work", "工作", ListChecksIcon],
  ["Host files", "主机文件", FolderIcon],
  ["Git changes", "Git 更改", GitDiffIcon],
  ["Terminal", "终端", TerminalWindowIcon],
  ["Browser", "浏览器", BrowserIcon],
  ["Context & shares", "上下文与共享", InfoIcon],
] as const;
export default function Dock({
  id,
  tab,
  change,
}: {
  id: string;
  tab: number;
  change: (i: number) => void;
}) {
  const t = useLanguage(),
    plugins =
      usePlugins().data?.plugins.filter((p) =>
        p.slots.includes("dock-panel"),
      ) ?? [],
    active = plugins[tab - 7];
  const [visited, visit] = useState<number[]>([]);
  useEffect(() => {
    if (tab === 2 || tab === 3)
      visit((current) => (current.includes(tab) ? current : [...current, tab]));
  }, [tab]);
  const middle = (event: MouseEvent) => {
    if (event.button === 1) event.preventDefault();
  };
  const hideTab = (event: MouseEvent, selected: number) => {
    if (event.button === 1 && selected === tab) {
      event.preventDefault();
      change(0);
    }
  };
  return (
    <aside className="dock" hidden={!tab}>
      <header className="row">
        <div className="row tabs">
          {tabs.map(([en, zh, Icon], i) => (
            <IconButton
              key={en}
              label={t(en, zh)}
              aria-pressed={tab === i + 1}
              onClick={() => change(i + 1)}
              onMouseDown={middle}
              onAuxClick={(event) => hideTab(event, i + 1)}
            >
              <Icon />
            </IconButton>
          ))}
          {plugins.map((p, i) => (
            <button
              key={p.id}
              aria-pressed={p === active}
              onClick={() => change(i + 7)}
              onMouseDown={middle}
              onAuxClick={(event) => hideTab(event, i + 7)}
            >
              {p.name}
            </button>
          ))}
        </div>
        <span className="spacer" />
        <IconButton label={t("Close", "关闭")} onClick={() => change(0)}>
          <XIcon />
        </IconButton>
      </header>
      <div className="scroll grow dock-body">
        <h2>
          {active?.name ||
            (tabs[tab - 1] && t(tabs[tab - 1][0], tabs[tab - 1][1]))}
        </h2>
        <Suspense fallback={<small>{t("Loading…", "正在加载…")}</small>}>
          {[2, 3]
            .filter((item) => tab === item || visited.includes(item))
            .map((item) => (
              <div key={`${id}:${item}`} hidden={tab !== item}>
                <Files id={id} git={item === 3} />
              </div>
            ))}
          {!tab ? null : active ? (
            <Slot slot="dock-panel" threadId={id} pluginId={active.id} />
          ) : !id && (tab === 1 || tab === 6) ? (
            <p className="quiet">
              {t("Open a conversation first.", "请先打开对话。")}
            </p>
          ) : tab === 1 ? (
            <Work id={id} />
          ) : tab === 2 || tab === 3 ? null : tab === 4 ? (
            <Terminal key={id} thread={id} />
          ) : tab === 5 ? (
            <BrowserViewer />
          ) : (
            <Context key={id} id={id} />
          )}
        </Suspense>
      </div>
    </aside>
  );
}
function Work({ id }: { id: string }) {
  const params = idPath(id),
    work = useData(`work:${id}`, () =>
      api.GET("/api/v1/threads/{id}/work", { params }),
    ),
    links = useData(`links:${id}`, () =>
      api.GET("/api/v1/threads/{id}/links", { params }),
    ),
    t = useLanguage();
  const [target, set] = useState("");
  return (
    <State query={work}>
      <h3>{t("Tasks", "任务")}</h3>
      {Object.values(work.data?.tasks ?? {}).map((task, i) => (
        <details key={i}>
          <summary>
            {task.subject} · {statusLabel(task.status, t)}
          </summary>
          {task.description}
        </details>
      ))}
      {!Object.keys(work.data?.tasks ?? {}).length && (
        <small>{t("No tasks", "暂无任务")}</small>
      )}
      <h3>{t("Notes", "笔记")}</h3>
      {Object.entries(work.data?.notes ?? {}).map(([key, text]) => (
        <details key={key}>
          <summary>{key}</summary>
          <pre>{text}</pre>
        </details>
      ))}
      {!Object.keys(work.data?.notes ?? {}).length && (
        <small>{t("No notes", "暂无笔记")}</small>
      )}
      <State query={links}>
        {(["worktree", "url"] as const).map((kind) => (
          <section key={kind}>
            <h3>
              {kind === "url" ? t("Links", "链接") : t("Worktrees", "工作树")}
            </h3>
            {links.data?.links
              .filter((l) => l.kind === kind)
              .map((l) => (
                <div key={l.target} className="row">
                  {kind === "url" ? (
                    <a href={l.target} rel="noreferrer" target="_blank">
                      {l.label || l.target}
                    </a>
                  ) : (
                    l.target
                  )}
                  <Action
                    run={async () => {
                      await result(
                        api.DELETE("/api/v1/threads/{id}/links", {
                          params,
                          body: { target: l.target, kind },
                        }),
                      );
                      await refresh("links");
                    }}
                  >
                    {t("Remove", "移除")}
                  </Action>
                </div>
              ))}
          </section>
        ))}
        <div className="row">
          <input
            placeholder={t("URL or worktree path", "网址或工作树路径")}
            value={target}
            onChange={(e) => set(e.target.value)}
          />
          <Action
            disabled={!target}
            run={async () => {
              await result(
                api.POST("/api/v1/threads/{id}/links", {
                  params,
                  body: {
                    target,
                    kind: /^https?:/.test(target) ? "url" : "worktree",
                  },
                }),
              );
              set("");
              await refresh("links");
            }}
          >
            {t("Add", "添加")}
          </Action>
        </div>
      </State>
    </State>
  );
}
function Context({ id }: { id: string }) {
  const params = idPath(id),
    thread = useThread(id),
    t = useLanguage(),
    [project, scope] = useState(false),
    [permission, set] = useState<"prompt" | "view">("view"),
    [url, share] = useState("");
  const context = useData(`thread:context:${id}`, () =>
      api.GET("/api/v1/threads/{id}/context", { params }),
    ),
    subs = useData(`thread:subagents:${id}`, () =>
      api.GET("/api/v1/threads/{id}/subagents", { params }),
    ),
    exec = useData(`thread:exec:${id}`, () =>
      api.GET("/api/v1/threads/{id}/executions", { params }),
    );
  const target_id = project ? (thread.data?.project_id ?? id) : id,
    kind = project ? "project" : "thread";
  const list = useData(
    `shares:${target_id}`,
    () =>
      api.GET("/api/v1/shares", {
        params: { query: { scope: kind, target_id } },
      }),
    id !== "thread_bot",
  );
  return (
    <>
      <State query={context}>
        <div className="group">
          <div className="row">
            {t("Input tokens", "输入令牌")}
            <b>{context.data?.input_tokens?.toLocaleString() ?? "—"}</b>
          </div>
          {context.data?.groups.map((g) => (
            <details key={g.key}>
              <summary>
                {g.key} · {g.characters.toLocaleString()}
              </summary>
              <pre>{JSON.stringify(g.items, null, 2)}</pre>
            </details>
          ))}
        </div>
      </State>
      <h3>{t("Subagents", "子智能体")}</h3>
      {subs.data?.items.map((s) => (
        <p key={s.thread_id}>
          {s.role_label} · {statusLabel(s.status, t)}
        </p>
      ))}
      {!subs.data?.items.length && (
        <small>{t("No subagents", "暂无子智能体")}</small>
      )}
      <h3>{t("Executions", "执行记录")}</h3>
      {exec.data?.map((s, i) => (
        <details key={i}>
          <summary>{statusLabel(s.status, t)}</summary>
          <pre>{JSON.stringify(s.execution, null, 2)}</pre>
        </details>
      ))}
      {id !== "thread_bot" && (
        <>
          <h3>{t("Shares", "共享")}</h3>
          <State query={list}>
            {thread.data?.project_id && (
              <label>
                <input
                  type="checkbox"
                  checked={project}
                  onChange={(e) => {
                    scope(e.target.checked);
                    share("");
                  }}
                />
                {t("Entire project", "整个项目")}
              </label>
            )}
            <div className="row">
              <select
                aria-label={t("Permission", "权限")}
                value={permission}
                onChange={(e) =>
                  set(e.target.value === "view" ? "view" : "prompt")
                }
              >
                <option value="view">{t("View", "只读")}</option>
                <option value="prompt">{t("Prompt", "可提问")}</option>
              </select>
              <Action
                run={async () => {
                  const v = await result(
                    api.POST("/api/v1/shares", {
                      body: {
                        target_id,
                        scope: kind,
                        permission,
                        lifetime_hours: 24,
                      },
                    }),
                  );
                  share(
                    `${location.origin}/share/${enc(v.grant.share_id)}#key=${enc(v.key)}`,
                  );
                  await refresh("shares");
                }}
              >
                {t("Create link · 24h", "生成链接 · 24 小时")}
              </Action>
            </div>
            {url && (
              <Action run={() => navigator.clipboard.writeText(url)}>
                {t("Copy private link", "复制私密链接")}
              </Action>
            )}
            {list.data?.map((g) => (
              <div className="row" key={g.share_id}>
                <span className="grow truncate">{g.share_id}</span>
                <Action
                  run={async () => {
                    await result(
                      api.PATCH("/api/v1/shares/{share_id}", {
                        params: { path: { share_id: g.share_id } },
                        body: {
                          permission:
                            g.permission === "view" ? "prompt" : "view",
                        },
                      }),
                    );
                    await refresh("shares");
                  }}
                >
                  {g.permission === "view"
                    ? t("View → Prompt", "查看 → 提问")
                    : t("Prompt → View", "提问 → 查看")}
                </Action>
                <Action
                  run={async () => {
                    await result(
                      api.DELETE("/api/v1/shares/{share_id}", {
                        params: { path: { share_id: g.share_id } },
                      }),
                    );
                    share("");
                    await refresh("shares");
                  }}
                >
                  {t("Revoke", "撤销")}
                </Action>
              </div>
            ))}
          </State>
        </>
      )}
    </>
  );
}
