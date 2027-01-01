import {
  lazy,
  Suspense,
  useEffect,
  useRef,
  useState,
  useSyncExternalStore,
} from "react";
import {
  BrowserRouter,
  Link,
  NavLink,
  useLocation,
  useNavigate,
} from "react-router";
import { QueryClientProvider } from "@tanstack/react-query";
import { Dialog } from "@base-ui/react/dialog";
import { Menu } from "@base-ui/react/menu";
import type { RefObject } from "react";
import {
  SidebarSimpleIcon,
  PlusIcon,
  MagnifyingGlassIcon,
  TrayIcon,
  FilesIcon,
  RobotIcon,
  CalendarIcon,
  BookOpenIcon,
  ChartLineIcon,
  DesktopIcon,
  GearIcon,
  FolderIcon,
  PushPinIcon,
  CaretRightIcon,
  DotsThreeIcon,
  GitBranchIcon,
  StarIcon,
  ArrowSquareOutIcon,
  XIcon,
  SignOutIcon,
  ChatCircleIcon,
} from "@phosphor-icons/react";
import clsx from "clsx";
import {
  act,
  api,
  authLost,
  compact,
  head,
  notice,
  appearance,
  palette,
  queries,
  realtime,
  refresh,
  useData,
  useDrafts,
  usePlugins,
  useRuns,
  useThread,
  useThreads,
} from "./transport/owner";
import { csrf, enc, idPath, result } from "./transport/wire";
import type { Api } from "./transport/wire";
import {
  IconButton,
  locale,
  Presence,
  State,
  statusLabel,
  useLanguage,
} from "./ui";
import {
  Slot,
  activity,
  environment,
  clearPluginConfigs,
  prunePluginConfigs,
} from "./plugins/host";
import { clearRecovery } from "./transport/draft-recovery";
import { sections } from "./sections";
const Chat = lazy(() => import("./chat")),
  Dock = lazy(() => import("./dock/index")),
  Workspace = lazy(() => import("./views/workspace")),
  Settings = lazy(() => import("./views/settings")),
  Computer = lazy(() => import("./views/computer"));
async function login(key: string) {
  await result(
    api.POST("/api/v1/auth/session", {
      params: { header: { ...csrf, Origin: location.origin } },
      body: { api_key: key },
    }),
  );
}
function clearOwnerSession() {
  realtime.clearSession();
  clearRecovery();
  clearPluginConfigs();
  queries.clear();
}
async function logout() {
  await result(api.POST("/api/v1/auth/logout"));
  clearOwnerSession();
  location.reload();
}
export default function OwnerApp({
  initialKey,
}: {
  initialKey: string | null;
}) {
  const [status, set] = useState<"checking" | "login" | "ready">("checking"),
    [error, fail] = useState("");
  useEffect(() => {
    const start = async () => {
      if (initialKey) {
        queries.clear();
        await login(initialKey);
      }
      await result(api.GET("/api/v1/status"));
      set("ready");
    };
    void start().catch((e) => {
      if (initialKey) fail(String(e));
      set("login");
    });
  }, [initialKey]);
  useEffect(
    () =>
      authLost.subscribe(() => {
        if (!authLost.read()) return;
        clearOwnerSession();
        set("login");
      }),
    [],
  );
  const t = useLanguage();
  if (status !== "ready")
    return (
      <main className="center">
        {status === "checking" ? (
          t("Connecting…", "正在连接…")
        ) : (
          <form
            className="login"
            onSubmit={async (e) => {
              e.preventDefault();
              const field = e.currentTarget.elements.namedItem(
                "key",
              ) as HTMLInputElement;
              try {
                await login(field.value);
                field.value = "";
                authLost.set(false);
                set("ready");
              } catch (e) {
                fail(String(e));
              }
            }}
          >
            <h1>OwlAgent</h1>
            <label>
              {t("API key", "API 密钥")}
              <input
                autoFocus
                name="key"
                required
                type="password"
                autoComplete="off"
              />
            </label>
            {error && <p role="alert">{error}</p>}
            <button className="primary">{t("Sign in", "登录")}</button>
          </form>
        )}
      </main>
    );
  return (
    <QueryClientProvider client={queries}>
      <BrowserRouter>
        <Shell />
      </BrowserRouter>
    </QueryClientProvider>
  );
}
const pages = [
  ["inbox", "Inbox", "收件箱", TrayIcon],
  ["drafts", "Drafts", "草稿", FilesIcon],
  ["bot", "Bot", "助手", RobotIcon],
  ["schedules", "Schedules", "计划任务", CalendarIcon],
  ["memory", "Memory", "记忆", BookOpenIcon],
  ["usage", "Usage", "用量", ChartLineIcon],
  ["computer", "Computer", "电脑", DesktopIcon],
] as const;
function Shell() {
  const location = useLocation(),
    navigate = useNavigate(),
    [, route, segment] = location.pathname.split("/"),
    bot = useData("bot", () => api.GET("/api/v1/bot"), route === "bot"),
    id =
      route === "threads"
        ? segment
        : route === "bot" && bot.data?.enabled
          ? "thread_bot"
          : "";
  const [drawer, toggle] = useState(false),
    [dock, panel] = useState(route === "control" ? 2 : 0),
    [dockVisited, rememberDock] = useState(false),
    [hidden, collapse] = useState(false),
    [search, find] = useState("");
  const thread = useThread(id),
    summary = useData("summary", () => api.GET("/api/v1/summary")),
    drafts = useDrafts(),
    runs = useRuns(),
    themes = useData("themes", () => api.GET("/api/v1/themes"));
  const alert = useSyncExternalStore(notice.subscribe, notice.read),
    live = useSyncExternalStore(realtime.subscribe, realtime.read),
    show = useSyncExternalStore(palette.subscribe, palette.read),
    t = useLanguage();
  const theme = useSyncExternalStore(appearance.subscribe, appearance.read),
    language = locale.read();
  const chat =
    !route ||
    ["threads", "control"].includes(route) ||
    (route === "bot" && !!id);
  const title =
    thread.data?.title ||
    thread.data?.latest_input_excerpt ||
    pages.find((x) => x[0] === route)?.[locale.read() === "en" ? 1 : 2] ||
    (route === "settings"
      ? t("Settings", "设置")
      : route === "setup"
        ? t("Setup", "初始化")
        : t("New chat", "新对话"));
  useEffect(() => {
    document.title = `${title.slice(0, 65)} · OwlAgent`;
  }, [title]);
  useEffect(() => realtime.connect(), []);
  useEffect(() => {
    if (dock) rememberDock(true);
  }, [dock]);
  const plugins = usePlugins().data?.plugins;
  useEffect(() => {
    if (plugins) prunePluginConfigs(plugins);
  }, [plugins]);
  useEffect(() => realtime.focus(id), [id]);
  useEffect(() => {
    toggle(false);
    if (!chat || innerWidth <= 800) panel(0);
  }, [location.pathname]);
  useEffect(() => {
    const lang = localStorage.getItem("ownerLanguage") ?? locale.read();
    locale.set(lang);
    document.documentElement.lang = lang;
    const mq = matchMedia("(prefers-color-scheme: dark)"),
      motion = matchMedia("(prefers-reduced-motion: reduce)");
    const style = document.createElement("link");
    style.rel = "stylesheet";
    const apply = () => {
      const chosen =
        theme ||
        themes.data?.default ||
        `core:${mq.matches ? "dark" : "light"}`;
      const item = themes.data?.themes.find((v) => v.id === chosen);
      document.documentElement.dataset.theme = chosen;
      if (item?.stylesheet) {
        style.href = item.stylesheet;
        document.head.append(style);
      }
      environment.set({
        theme: chosen,
        locale: lang,
        reducedMotion: motion.matches,
      });
    };
    apply();
    mq.addEventListener("change", apply);
    motion.addEventListener("change", apply);
    return () => {
      style.remove();
      mq.removeEventListener("change", apply);
      motion.removeEventListener("change", apply);
    };
  }, [themes.data, theme, language]);
  useEffect(() => {
    const waiting = runs.data?.find(
      (r) => r.status.includes("waiting") || r.status.includes("approval"),
    );
    activity.set({
      state: !live.online
        ? "stale"
        : waiting
          ? "waiting"
          : runs.data?.length
            ? "busy"
            : "idle",
      threadId: waiting?.thread_id ?? runs.data?.[0]?.thread_id,
      notice: alert,
    });
  }, [runs.data, live.online, alert]);
  useEffect(() => {
    if (alert) {
      const timer = setTimeout(() => notice.set(""), 6000);
      return () => clearTimeout(timer);
    }
  }, [alert]);
  useEffect(() => {
    const key = (e: KeyboardEvent) => {
      if (e.isComposing || e.repeat || !e.isTrusted) return;
      if (e.key === "Escape") {
        toggle(false);
        if (!show) panel(0);
      }
      if (!(e.metaKey || e.ctrlKey) || e.altKey) return;
      const k = e.key.toLowerCase();
      if (k === "k") {
        e.preventDefault();
        palette.set(!show);
      } else if (chat && k === "b") {
        e.preventDefault();
        panel(dock ? 0 : 1);
      } else if (chat && /^[1-6]$/.test(k)) {
        e.preventDefault();
        panel(Number(k));
      }
    };
    addEventListener("keydown", key);
    return () => removeEventListener("keydown", key);
  }, [show, dock, chat]);
  const openSearch = () => {
    find("");
    palette.set(true);
  };
  const nav = (label: string) =>
    label === "inbox"
      ? summary.data?.counts.inbox_unread
      : label === "drafts"
        ? drafts.data?.filter((d) => d.thread_id !== id).length
        : 0;
  return (
    <div className={clsx("shell", { drawer, hiddenNav: hidden })}>
      {drawer && (
        <button
          className="veil"
          aria-label={t("Close sidebar", "关闭侧栏")}
          onClick={() => toggle(false)}
        />
      )}
      <aside className="sidebar" aria-label={t("Sidebar", "侧栏")}>
        <header className="row">
          <ChatCircleIcon weight="fill" size={20} />
          <strong>OwlAgent</strong>
          <span className="spacer" />
          <IconButton
            label={t("Hide sidebar", "收起侧栏")}
            onClick={() => {
              toggle(false);
              if (innerWidth > 800) collapse(true);
            }}
          >
            <SidebarSimpleIcon />
          </IconButton>
        </header>
        <nav>
          <NavLink end to="/">
            <PlusIcon />
            {t("New", "新建")}
          </NavLink>
          <button onClick={openSearch}>
            <MagnifyingGlassIcon />
            {t("Search", "搜索")}
            <kbd>
              {/Mac|iPhone|iPad/.test(navigator.platform) ? "⌘ K" : "Ctrl K"}
            </kbd>
          </button>
          {pages.slice(0, 2).map(
            ([path, en, zh, Icon]) =>
              (path !== "drafts" || route === "drafts" || !!nav(path)) && (
                <NavLink key={path} to={`/${path}`}>
                  <Icon />
                  {t(en, zh)}
                  <small>{nav(path) || ""}</small>
                </NavLink>
              ),
          )}
        </nav>
        <div className="scroll grow">
          {route === "settings" ? (
            <nav className="settings-nav">
              <Link to="/">{t("Back to chats", "返回对话")}</Link>
              {sections.map(([key, en, zh]) => (
                <NavLink
                  key={key}
                  end
                  to={key ? `/settings/${key}` : "/settings"}
                >
                  {t(en, zh)}
                </NavLink>
              ))}
            </nav>
          ) : (
            <ThreadList />
          )}
        </div>
        <nav>
          {pages.slice(2).map(([path, en, zh, Icon]) => (
            <NavLink key={path} to={`/${path}`}>
              <Icon />
              {t(en, zh)}
            </NavLink>
          ))}
          <div className="row">
            <NavLink className="grow" to="/settings">
              <GearIcon />
              {t("Settings", "设置")}
            </NavLink>
            <IconButton label={t("Sign out", "退出登录")} onClick={act(logout)}>
              <SignOutIcon />
            </IconButton>
          </div>
        </nav>
        <Slot slot="status-bar" />
      </aside>
      <main className="workbench">
        <header className="row bar">
          <IconButton
            className="icon reveal"
            label={t("Show sidebar", "展开侧栏")}
            onClick={() => {
              if (innerWidth <= 800) toggle(true);
              else {
                if (innerWidth <= 1100) panel(0);
                collapse(false);
              }
            }}
          >
            <SidebarSimpleIcon />
          </IconButton>
          {thread.data?.project_id && (
            <small className="breadcrumb">{thread.data.project_id} /</small>
          )}
          <strong className="truncate" title={title}>
            {title}
          </strong>
          <span className="spacer" />
          {!live.online && <small>{t("Connecting…", "正在连接…")}</small>}
          {live.online && <Presence id={id} path="/api/v1/ws/presence" />}
          {chat && (
            <IconButton
              label={t("Toggle dock", "切换面板")}
              aria-pressed={!!dock}
              onClick={() => panel(dock ? 0 : 1)}
            >
              <SidebarSimpleIcon style={{ transform: "scaleX(-1)" }} />
            </IconButton>
          )}
        </header>
        <Suspense
          fallback={<div className="center">{t("Loading…", "正在加载…")}</div>}
        >
          {chat ? (
            <Chat
              key={id || location.search}
              id={id}
              bot={route === "bot"}
              panel={panel}
            />
          ) : route === "bot" ? (
            <State query={bot}>
              <section className="page">
                <h1>{t("Bot", "助手")}</h1>
                <div className="group">
                  <p>{t("The workspace bot is off.", "工作区助手已关闭。")}</p>
                  <Link to="/settings/bot">
                    {t("Bot settings", "助手设置")}
                  </Link>
                </div>
              </section>
            </State>
          ) : route === "settings" || route === "setup" ? (
            <Settings
              key={location.pathname + location.search}
              section={route === "setup" ? "setup" : segment || ""}
            />
          ) : route === "computer" ? (
            <Computer />
          ) : (
            <Workspace key={route} page={route} />
          )}
        </Suspense>
      </main>
      {chat && (!!dock || dockVisited) && (
        <Suspense>
          <Dock id={id} tab={dock} change={panel} />
        </Suspense>
      )}
      {alert && (
        <button className="toast" role="status" onClick={() => notice.set("")}>
          {alert}
          <XIcon />
        </button>
      )}
      <Slot slot="overlay-companion" />
      <Dialog.Root
        open={show}
        onOpenChange={(open) => {
          palette.set(open);
          if (!open) find("");
        }}
      >
        <Dialog.Portal>
          <Dialog.Backdrop className="shade" />
          <Dialog.Popup
            className="dialog"
            onKeyDown={(e) => {
              if (e.nativeEvent.isComposing) return;
              const buttons = Array.from(
                e.currentTarget.querySelectorAll<HTMLButtonElement>(
                  "nav button",
                ),
              );
              const index = buttons.indexOf(
                document.activeElement as HTMLButtonElement,
              );
              if (e.key === "ArrowDown" || e.key === "ArrowUp") {
                e.preventDefault();
                buttons[
                  (index +
                    (e.key === "ArrowDown" ? 1 : index === -1 ? 0 : -1) +
                    buttons.length) %
                    buttons.length
                ]?.focus();
              }
              if (e.key === "Enter" && index === -1) {
                e.preventDefault();
                buttons[0]?.click();
              }
            }}
          >
            <Dialog.Title>
              {t("Commands and conversations", "命令与对话")}
            </Dialog.Title>
            <input
              autoFocus
              aria-label={t("Search", "搜索")}
              value={search}
              onChange={(e) => find(e.target.value)}
              placeholder={t("Find a chat or command", "搜索对话或命令")}
            />
            <Commands
              filter={search}
              thread={thread.data}
              panel={panel}
              go={navigate}
            />
          </Dialog.Popup>
        </Dialog.Portal>
      </Dialog.Root>
    </div>
  );
}
function ThreadDialog({
  title,
  label,
  initial,
  description,
  danger = false,
  submit,
  close,
  trigger,
  open,
}: {
  title: string;
  label: string;
  initial?: string;
  description?: string;
  danger?: boolean;
  submit: (value: string) => Promise<unknown>;
  close: () => void;
  trigger: RefObject<HTMLButtonElement | null>;
  open: boolean;
}) {
  const t = useLanguage();
  const [value, type] = useState(initial ?? ""),
    [pending, busy] = useState(false),
    [error, fail] = useState("");
  return (
    <Dialog.Root
      open={open}
      onOpenChange={(next) => {
        if (!next && !pending) close();
      }}
    >
      <Dialog.Portal>
        <Dialog.Backdrop className="shade" />
        <Dialog.Popup className="dialog" finalFocus={trigger}>
          <form
            className="form"
            onSubmit={async (e) => {
              e.preventDefault();
              if (pending || (!danger && !value.trim())) return;
              busy(true);
              try {
                await submit(value.trim());
                close();
              } catch (e) {
                fail(String(e));
              } finally {
                busy(false);
              }
            }}
          >
            <Dialog.Title>{title}</Dialog.Title>
            {description && (
              <Dialog.Description>{description}</Dialog.Description>
            )}
            {!danger &&
              (initial === undefined ? (
                <textarea
                  rows={4}
                  aria-label={title}
                  value={value}
                  onChange={(e) => type(e.target.value)}
                />
              ) : (
                <input
                  aria-label={title}
                  value={value}
                  onChange={(e) => type(e.target.value)}
                />
              ))}
            {error && <p role="alert">{error}</p>}
            <div className="row">
              <span className="spacer" />
              <Dialog.Close type="button">{t("Cancel", "取消")}</Dialog.Close>
              <button
                type="submit"
                className={danger ? "danger" : "primary"}
                disabled={pending || (!danger && !value.trim())}
              >
                {label}
              </button>
            </div>
          </form>
        </Dialog.Popup>
      </Dialog.Portal>
    </Dialog.Root>
  );
}
function ThreadActions({
  thread,
  title,
  child,
  workers,
}: {
  thread: Api["Thread"];
  title: string;
  child: boolean;
  workers: number;
}) {
  const t = useLanguage(),
    navigate = useNavigate();
  const trigger = useRef<HTMLButtonElement>(null);
  const [dialog, setDialog] = useState<"rename" | "worker" | "delete">();
  const [open, setOpen] = useState(false);
  const [invocation, nextInvocation] = useState(0);
  const choose = (next: typeof dialog) => {
    setDialog(next);
    nextInvocation((value) => value + 1);
    setOpen(true);
  };
  const close = () => setOpen(false);
  const { thread_id: id, metadata_version: version } = thread;
  const params = idPath(id);
  const patch = async (value: Partial<Api["MetadataPatch"]>) => {
    await result(
      api.PATCH("/api/v1/threads/{id}/metadata", {
        params,
        body: { expected_metadata_version: version, ...value },
      }),
    );
    await refresh("thread");
  };
  const rename = t("Rename", "重命名"),
    worker = t("New worker", "新建工作线程"),
    remove = t("Stop and delete", "停止并删除");
  return (
    <>
      <Menu.Root>
        <Menu.Trigger
          ref={trigger}
          className="icon more"
          aria-label={t("Chat actions", "对话操作")}
        >
          <DotsThreeIcon />
        </Menu.Trigger>
        <Menu.Portal>
          <Menu.Positioner
            align="end"
            sideOffset={4}
            className="thread-menu-positioner"
          >
            <Menu.Popup
              className="thread-menu"
              finalFocus={() => (open ? false : trigger.current)}
            >
              <Menu.Item onClick={act(() => patch({ pinned: !thread.pinned }))}>
                {thread.pinned ? t("Unpin", "取消置顶") : t("Pin", "置顶")}
              </Menu.Item>
              <Menu.Item
                onClick={act(() => patch({ starred: !thread.starred }))}
              >
                {thread.starred ? t("Unstar", "取消星标") : t("Star", "星标")}
              </Menu.Item>
              <Menu.Item onClick={() => choose("rename")}>{rename}</Menu.Item>
              {!child &&
                (thread.role === "coordinator" ? (
                  <Menu.Item onClick={() => choose("worker")}>
                    {worker}
                  </Menu.Item>
                ) : (
                  <Menu.Item
                    onClick={act(async () => {
                      await result(
                        api.PATCH("/api/v1/threads/{id}", {
                          params,
                          body: {
                            role: "coordinator",
                            expected_metadata_version: version,
                          },
                        }),
                      );
                      await refresh("thread");
                    })}
                  >
                    {t("Make coordinator", "设为协调线程")}
                  </Menu.Item>
                ))}
              <Menu.Item onClick={act(() => patch({ archived: true }))}>
                {t("Archive", "归档")}
              </Menu.Item>
              <Menu.Item className="danger" onClick={() => choose("delete")}>
                {remove}
              </Menu.Item>
            </Menu.Popup>
          </Menu.Positioner>
        </Menu.Portal>
      </Menu.Root>
      {dialog && (
        <ThreadDialog
          key={invocation}
          open={open}
          close={close}
          trigger={trigger}
          title={
            dialog === "rename"
              ? t("Rename chat", "重命名对话")
              : dialog === "worker"
                ? t("Worker assignment", "工作任务")
                : t("Delete chat?", "删除对话？")
          }
          label={
            dialog === "rename" ? rename : dialog === "worker" ? worker : remove
          }
          initial={dialog === "rename" ? title : undefined}
          danger={dialog === "delete"}
          description={
            dialog === "delete"
              ? `${title} · ${workers} ${t("workers", "工作线程")}`
              : undefined
          }
          submit={async (value) => {
            if (dialog === "rename") return patch({ title: value });
            if (dialog === "worker") {
              const created = await result(
                api.POST("/api/v1/threads/{id}/workers", {
                  params,
                  body: { prompt: value, expected_metadata_version: version },
                }),
              );
              navigate(`/threads/${created.thread_id}`);
            } else {
              await result(
                api.DELETE("/api/v1/threads/{id}", {
                  params: {
                    ...params,
                    query: {
                      expected_metadata_version: version,
                      stop_active: true,
                      cascade_workers: true,
                    },
                  },
                }),
              );
              navigate("/");
            }
            await refresh("thread");
          }}
        />
      )}
    </>
  );
}
function ThreadList() {
  const t = useLanguage(),
    threads = useThreads(),
    projects = useData("projects", () => api.GET("/api/v1/projects")),
    runs = useRuns();
  const [order, sort] = useState<string[]>(() =>
      JSON.parse(localStorage.getItem("ownerOrder") ?? "[]"),
    ),
    [group, groupBy] = useState(true),
    [fold, close] = useState<string[]>([]);
  const all = threads.data ?? [],
    roots = all
      .filter((r) => !r.coordinator_thread_id && r.kind === "root")
      .sort(
        (a, b) =>
          (order.indexOf(a.thread_id) + 1 || Infinity) -
          (order.indexOf(b.thread_id) + 1 || Infinity),
      );
  const toggle = (key: string) =>
    close(fold.includes(key) ? fold.filter((k) => k !== key) : [...fold, key]);
  const move = (from: string, to: string) => {
    const next = roots.map((v) => v.thread_id).filter((k) => k !== from);
    if (!roots.some((v) => v.thread_id === from)) return;
    next.splice(next.indexOf(to), 0, from);
    sort(next);
    localStorage.setItem("ownerOrder", JSON.stringify(next));
  };
  const row = (thread: Api["Thread"], child = false): React.ReactNode => {
    const { thread_id: id } = thread,
      workers = all.filter((w) => w.coordinator_thread_id === id),
      title =
        thread.title || thread.latest_input_excerpt || t("Untitled", "未命名");
    const run = runs.data?.find((r) => r.thread_id === id);
    return (
      <div key={id} className={child ? "child" : ""}>
        <div
          className="thread-row"
          draggable={!child}
          onDragStart={(e) => e.dataTransfer.setData("text/plain", id)}
          onDragOver={(e) => e.preventDefault()}
          onDrop={(e) => move(e.dataTransfer.getData("text/plain"), id)}
        >
          {!!workers.length && (
            <IconButton
              label={t("Workers", "工作线程")}
              onClick={() => toggle(id)}
            >
              <CaretRightIcon className={fold.includes(id) ? "" : "open"} />
            </IconButton>
          )}
          <NavLink to={`/threads/${id}`} title={title}>
            {!workers.length && (thread.pinned ? <PushPinIcon /> : <i />)}
            <div className="truncate grow">
              {title}
              {(thread.git_branch ||
                thread.link_badges?.link_count ||
                thread.config?.default_mount_alias) && (
                <div className="meta truncate">
                  {thread.config?.default_mount_alias}{" "}
                  {thread.git_branch && (
                    <>
                      <GitBranchIcon />
                      {thread.git_branch.branch}
                    </>
                  )}{" "}
                  {!!thread.link_badges?.link_count && (
                    <>
                      <ArrowSquareOutIcon />
                      {thread.link_badges.pull_request_count ||
                        thread.link_badges.link_count}
                    </>
                  )}
                </div>
              )}
            </div>
            <span className="mark">
              {run ? (
                <span className="dot live" title={statusLabel(run.status, t)} />
              ) : (
                thread.active_worker_count ||
                (thread.unread ? (
                  <span className="dot" aria-label={t("Unread", "未读")} />
                ) : thread.starred ? (
                  <StarIcon weight="fill" />
                ) : null)
              )}
            </span>
          </NavLink>
          <ThreadActions
            thread={thread}
            title={title}
            child={child}
            workers={workers.length}
          />
        </div>
        {!fold.includes(id) && workers.map((w) => row(w, true))}
      </div>
    );
  };
  const unpinned = roots.filter((r) => !r.pinned),
    pinned = roots.filter((r) => r.pinned);
  const timeGroup = (time = "") => {
    const today = new Date();
    today.setHours(0, 0, 0, 0);
    const days = Math.ceil((today.getTime() - Date.parse(time)) / 86400000);
    return days <= 0
      ? t("Today", "今天")
      : days === 1
        ? t("Yesterday", "昨天")
        : days <= 7
          ? t("Previous 7 days", "近七天")
          : t("Earlier", "更早");
  };
  const groups = group
    ? [
        ...new Set([
          ...(projects.data ?? []).map((p) => p.project_id),
          ...unpinned.map((r) => r.project_id ?? ""),
        ]),
      ]
    : [...new Set(unpinned.map((r) => timeGroup(r.touched_at)))];
  return (
    <State query={threads}>
      {!!pinned.length && (
        <>
          <h3>{t("Pinned", "已置顶")}</h3>
          {pinned.map((v) => row(v))}
        </>
      )}
      <h3>
        <button onClick={() => groupBy(!group)}>
          {group ? t("Projects", "项目") : t("Recent", "最近")}
        </button>
        <Link
          aria-label={t("New project", "新建项目")}
          to="/settings/environments?tab=projects"
        >
          <PlusIcon />
        </Link>
      </h3>
      {groups.map((key) => (
        <section key={key}>
          {!group && <h3>{key}</h3>}
          {group && (
            <div className="row folder">
              <button className="grow" onClick={() => toggle(`p:${key}`)}>
                <FolderIcon />
                {projects.data?.find((p) => p.project_id === key)?.name ||
                  key ||
                  t("Personal", "个人")}
              </button>
              <Link
                aria-label={t("New chat", "新对话")}
                to={`/?project=${enc(key)}`}
              >
                <PlusIcon />
              </Link>
            </div>
          )}
          {!fold.includes(`p:${key}`) &&
            unpinned
              .filter(
                (r) =>
                  (group ? (r.project_id ?? "") : timeGroup(r.touched_at)) ===
                  key,
              )
              .map((r) => row(r))}
        </section>
      ))}
    </State>
  );
}
const commands = [
  "new",
  "retry",
  "read",
  "unread",
  "threads",
  "projects",
  "model",
  "thinking",
  "fast",
  "pro",
  "agent",
  "mcp",
  "env",
  "auth",
  "fork",
  "clear",
  "compact",
  "context",
  "webui",
  "attach",
  "mouse",
  "notes",
  "status",
  "executions",
  "usage",
  "ps",
  "rejoin",
  "quit",
];
function Commands({
  filter,
  thread,
  panel,
  go,
}: {
  filter: string;
  thread?: Api["Thread"];
  panel: (i: number) => void;
  go: (path: string) => void;
}) {
  const chats = useThreads(),
    [list, mode] = useState(false),
    q = filter.toLowerCase().replace(/^\//, "");
  async function execute(cmd: string) {
    if (cmd === "threads") {
      mode(true);
      return;
    }
    palette.set(false);
    const routes: Record<string, string> = {
      new: "/",
      projects: "/settings/environments?tab=projects",
      mcp: "/settings/connections",
      env: "/settings/environments",
      auth: "/settings/accounts",
      status: "/settings/diagnostics",
      usage: "/usage",
      webui: location.pathname,
    };
    if (routes[cmd]) {
      go(routes[cmd]);
      return;
    }
    if (cmd === "quit") {
      await logout();
      return;
    }
    if (
      ["attach", "model", "thinking", "fast", "pro", "agent", "mouse"].includes(
        cmd,
      ) &&
      !document.querySelector(".composer")
    )
      throw Error("Open a chat first");
    if (cmd === "attach") {
      document
        .querySelector<HTMLInputElement>(".composer input[type=file]")
        ?.click();
      return;
    }
    if (cmd === "mouse") {
      panel(4);
      return;
    }
    if (["model", "thinking", "fast", "pro", "agent"].includes(cmd)) {
      document.querySelector<HTMLButtonElement>("#model")?.click();
      return;
    }
    if (cmd === "rejoin") {
      const text =
        document.querySelector<HTMLTextAreaElement>(
          ".composer textarea",
        )?.value;
      if (text) await navigator.clipboard.writeText(text);
      location.reload();
      return;
    }
    if (!thread) throw Error("Open a conversation first");
    const id = thread.thread_id,
      params = idPath(id);
    if (cmd === "notes") panel(1);
    if (["context", "executions", "ps"].includes(cmd)) panel(6);
    if (cmd === "compact") await compact(thread);
    if (cmd === "clear" && confirm("Clear context?"))
      await result(
        api.POST("/api/v1/threads/{id}/clear-context", {
          params,
          body: head(thread),
        }),
      );
    if (cmd === "fork") {
      const fork = await result(
        api.POST("/api/v1/threads/{id}/fork", {
          params,
          body: { head: head(thread) },
        }),
      );
      go(`/threads/${fork.thread_id}`);
    }
    if (cmd === "retry") {
      if (thread.pending_prompt?.can_retry)
        await result(
          api.POST("/api/v1/threads/{id}/pending-prompt/retry", {
            params,
            body: { retry_of: thread.pending_prompt.execution_id },
          }),
        );
      else if (!thread.pending_prompt && thread.retryable_run_id)
        await result(
          api.POST("/api/v1/threads/{id}/runs/{run_id}/retry", {
            params: { path: { id, run_id: thread.retryable_run_id } },
          }),
        );
    }
    if (cmd === "read" || cmd === "unread")
      await result(
        api.POST(
          cmd === "read"
            ? "/api/v1/threads/{id}/read"
            : "/api/v1/threads/{id}/unread",
          {
            params,
            body: {
              completion_version: thread.completion_version ?? 0,
              read_state_version: thread.read_state_version ?? 0,
            },
          },
        ),
      );
    await refresh("thread", "runs");
  }
  return (
    <nav className="scroll">
      {!list &&
        commands
          .filter((c) => c.includes(q))
          .map((c) => (
            <button key={c} onClick={act(() => execute(c))}>
              /{c}
            </button>
          ))}
      {chats.data
        ?.filter((r) => r.title?.toLowerCase().includes(q) || list)
        .map((r) => (
          <button
            key={r.thread_id}
            onClick={() => {
              palette.set(false);
              go(`/threads/${r.thread_id}`);
            }}
          >
            {r.title || r.thread_id}
          </button>
        ))}
    </nav>
  );
}
