import { configField, configSourceExists } from "./config-fields";
import Resources, { structured } from "./resources";
import { useSyncExternalStore, useEffect, useState } from "react";
import { Link, NavLink, useSearchParams } from "react-router";
import { parse, parseDocument, stringify } from "yaml";
import {
  api,
  notice,
  appearance,
  refresh,
  useData,
  usePlugins,
  useSelectors,
} from "../transport/owner";
import { enc, HttpError, idPath, object, result } from "../transport/wire";
import type { Api } from "../transport/wire";
import { Action, locale, State, useLanguage } from "../ui";
import { groups, sections } from "../sections";
import { Quotas } from "./workspace";
const labels: Record<string, string> = {
  auto_chat_title: "Chat titles",
  input_prediction: "Input prediction",
  security: "Shell review",
  retention: "Retention",
  dictation: "Dictation",
  "webui.schedules": "Schedules",
  "webui.bot": "Bot",
  computer: "Computer",
  memory: "File memory",
  "capabilities.record_memory": "Mem0",
  "capabilities.documents": "Documents",
  "capabilities.media": "Media",
  "webui.allowed_origins": "Sharing origins",
  agents: "Agents",
  subagents: "Subagents",
  capabilities: "Policies & execution",
  tools: "Tools",
  models: "Presets",
  providers: "Providers",
  auto_prompt_cache: "Prompt caching",
  subscription_groups: "Account groups",
  mcp: "MCP servers",
  "webui.mcp_apps": "MCP Apps",
  "capabilities.web": "Web providers",
  content_plugins: "Content plugins",
  envd: "Local runtime",
  devices: "Devices",
  projects: "Projects & profiles",
  browser: "Host browser",
  "webui.plugins": "Plugins",
  "webui.theme": "Theme",
  defaults: "Defaults",
};
const zhLabels: Record<string, string> = {
  auto_chat_title: "对话标题",
  input_prediction: "输入预测",
  security: "命令审核",
  retention: "保留策略",
  dictation: "语音听写",
  "webui.schedules": "计划任务",
  "webui.bot": "助手",
  computer: "电脑",
  memory: "文件记忆",
  agents: "智能体",
  subagents: "子智能体",
  capabilities: "策略与执行",
  tools: "工具",
  models: "模型预设",
  providers: "服务商",
  auto_prompt_cache: "提示缓存",
  "capabilities.record_memory": "Mem0",
  "capabilities.documents": "文档",
  "capabilities.media": "媒体",
  "webui.allowed_origins": "共享来源",
  subscription_groups: "账号组",
  mcp: "MCP 服务器",
  "webui.mcp_apps": "MCP 应用",
  "capabilities.web": "网络服务",
  content_plugins: "内容插件",
  envd: "本地运行时",
  devices: "设备",
  projects: "项目与配置",
  browser: "主机浏览器",
  "webui.plugins": "插件",
  "webui.theme": "主题",
  defaults: "默认选项",
  enabled: "启用",
  heartbeat_enabled: "定时唤醒",
  files_enabled: "文件",
  computer_enabled: "电脑",
  shell_enabled: "命令行",
  agent: "智能体",
  model: "模型",
  project: "项目",
  environment_profile: "环境配置",
  compaction_model: "压缩模型",
  default_mode: "默认模式",
  cleanup_model: "整理模型",
  backend: "后端",
  include_workers: "包含工作线程",
  endpoint: "服务地址",
  pid: "进程 ID",
  uptime_seconds: "运行时长（秒）",
  rss_bytes: "常驻内存（字节）",
  virtual_bytes: "虚拟内存（字节）",
  swap_bytes: "交换空间（字节）",
  os_threads: "系统线程",
  file: "文件",
  socket: "套接字",
  pipe: "管道",
  anon_inode: "匿名索引节点",
  other: "其他",
  realtime_focus_channels: "实时会话频道",
  realtime_focus_subscribers: "实时会话订阅者",
  realtime_summary_replay: "实时摘要重放记录",
  active_runs: "运行中的任务",
  side_sessions: "旁聊会话",
  side_acp_peers: "旁聊 ACP 进程",
  acp_idle_peers: "空闲 ACP 进程",
  acp_retiring_peers: "正在退出的 ACP 进程",
  envd_online_devices: "在线 envd 设备",
  envd_direct_mounts: "envd 直接挂载",
  browser_slots: "浏览器槽位",
  pty_active: "活动伪终端",
  pty_exited: "已退出伪终端",
  display_cache_pages: "显示缓存页数",
  display_cache_bytes: "显示缓存（字节）",
  cas_active_leases: "有效内容存储租约",
  mcp_cached_servers: "缓存的 MCP 服务器",
  mcp_pending_interactions: "待处理 MCP 交互",
  draft_rooms: "草稿房间",
  presence_participants: "在线参与者",
  db_bytes: "数据库（字节）",
  wal_bytes: "预写日志（字节）",
  shm_bytes: "共享内存（字节）",
  page_count: "页数",
  freelist_count: "空闲页数",
  ESTABLISHED: "已建立",
  SYN_SENT: "已发送 SYN",
  SYN_RECV: "已接收 SYN",
  FIN_WAIT1: "等待关闭确认（第一阶段）",
  FIN_WAIT2: "等待对端关闭（第二阶段）",
  TIME_WAIT: "关闭后等待",
  CLOSE: "已关闭",
  CLOSE_WAIT: "等待本地关闭",
  LAST_ACK: "等待最后确认",
  LISTEN: "监听中",
  CLOSING: "关闭中",
  NEW_SYN_RECV: "新收到 SYN",
  OTHER: "其他",
};
function label(field: string) {
  return (
    (locale.read() === "zh-CN" && zhLabels[field]) ||
    labels[field] ||
    field.replaceAll("_", " ")
  );
}
export default function Settings({ section }: { section: string }) {
  const [params] = useSearchParams(),
    t = useLanguage(),
    options = groups[section] ?? [],
    [tab, select] = useState(
      options.find((k) => k === params.get("tab")) ?? options[0],
    ),
    row = sections.find((s) => s[0] === section);
  useEffect(() => {
    const current = document.querySelector<HTMLElement>(
      ".settings-strip .active",
    );
    current?.scrollIntoView({ block: "nearest", inline: "center" });
  }, [section]);
  const files = useData("sources", () => api.GET("/api/v1/config/sources")),
    source =
      section === "source"
        ? params.get("path") || "owlagent.yaml"
        : "owlagent.yaml";
  const title = row
    ? t(row[1], row[2])
    : section === "setup"
      ? t("Set up OwlAgent", "设置 OwlAgent")
      : source;
  return (
    <div className="settings scroll grow">
      <nav
        className="settings-strip"
        aria-label={t("Settings sections", "设置分类")}
      >
        {sections.map(([key, en, zh]) => (
          <NavLink end key={key} to={key ? `/settings/${key}` : "/settings"}>
            {t(en, zh)}
          </NavLink>
        ))}
      </nav>
      <section className="page">
        <div className="row sticky">
          <h1>{title}</h1>
          <span className="spacer" />
          {section === "source" && (
            <Link to="/settings/resources">{t("Files", "文件")}</Link>
          )}
        </div>
        {section === "" ||
        section === "appearance" ||
        section === "notifications" ? (
          <Preferences />
        ) : section === "setup" ? (
          <Setup />
        ) : section === "diagnostics" ? (
          <Diagnostics />
        ) : section === "resources" ? (
          <State query={files}>
            <nav className="group">
              {files.data?.map((path) => (
                <SourceLink key={path} path={path} />
              ))}
            </nav>
          </State>
        ) : (
          <>
            {section === "accounts" && <Accounts />}

            {section === "environments" && tab !== "projects" && (
              <Environments />
            )}
            {section === "connections" && tab !== "mcp" && <Connections />}
            {section === "plugins" && <Plugins />}
            {section === "agents" && <Agents />}
            {section === "bot" && (
              <div className="group">
                <SourceLink path="bot/HEARTBEAT.md" />
                <SourceLink path="bot/AGENTS.md" />
                <Action run={() => result(api.POST("/api/v1/bot/heartbeat"))}>
                  {t("Run heartbeat", "立即唤醒")}
                </Action>
              </div>
            )}
            {section === "computer" && <SourceLink path="computer/AGENTS.md" />}
            {section === "chats" && (
              <details>
                <summary>{t("Shortcuts", "快捷键")}</summary>
                <p>
                  {t("⌘ / Ctrl + K · Commands", "⌘ / Ctrl + K · 命令")}
                  <br />
                  {t("⌘ / Ctrl + B · Dock", "⌘ / Ctrl + B · 侧栏")}
                  <br />
                  {t("⌘ / Ctrl + 1–6 · Panels", "⌘ / Ctrl + 1–6 · 面板")}
                  <br />
                  {t("Tab · Accept suggestion", "Tab · 接受建议")}
                  <br />
                  {t("Esc · Dismiss", "Esc · 关闭")}
                </p>
              </details>
            )}
            {options.length > 1 && (
              <div className="row wrap settings-tabs">
                {options.map((k) => (
                  <button
                    key={k}
                    aria-pressed={tab === k}
                    onClick={() => select(k)}
                  >
                    {label(k)}
                  </button>
                ))}
              </div>
            )}
            <State query={files}>
              <ConfigEditor
                key={source}
                path={source}
                exists={!!files.data?.includes(source)}
                field={tab}
              />
            </State>
            {section === "connections" && tab === "mcp" && <Connections />}
            {section === "models" && <ModelTools />}
          </>
        )}
      </section>
    </div>
  );
}
function SourceLink({ path }: { path: string }) {
  return <Link to={`/settings/source?path=${enc(path)}`}>{path}</Link>;
}
function ConfigEditor({
  path,
  exists,
  field,
}: {
  path: string;
  exists: boolean;
  field?: string;
}) {
  const params = { query: { path } },
    source = useData(
      `source:${path}`,
      () => api.GET("/api/v1/config/sources/file", { params }),
      exists,
    ),
    [draft, set] = useState<{
      base: Api["Source"];
      values: Record<string, string>;
    }>(),
    [authMode, setAuthMode] = useState<"env" | "key_ref">(),
    t = useLanguage();
  const base = draft?.base ?? source.data ?? { content: "", digest: "" },
    key = field ?? "source",
    doc = parseDocument(field ? base.content : "{}"),
    current = field ? doc.getIn(field.split(".")) : null;
  const original = field
      ? current === undefined
        ? ""
        : stringify(current)
      : base.content,
    value = draft?.values[key] ?? original;
  function edit(text: string) {
    set({ base, values: { ...draft?.values, [key]: text } });
  }
  async function save() {
    if (!draft) return;
    const updated = parseDocument(field ? base.content || "{}" : "{}");
    if (field) {
      if (updated.errors.length) throw updated.errors[0];
      for (const [name, raw] of Object.entries(draft.values)) {
        if (raw.trim()) updated.setIn(name.split("."), parse(raw));
        else updated.deleteIn(name.split("."));
      }
    }
    await result(
      api.PUT("/api/v1/config/sources/file", {
        params,
        body: {
          content: field ? updated.toString() : value,
          expected_source_digest: base.digest || undefined,
        },
      }),
    );
    set(undefined);
    await refresh(
      "source",
      "selectors",
      "config",
      "plugins",
      "themes",
      "bot",
      "computer",
      "mcp",
      "devices",
      "projects",
    );
    if (draft.values["webui.plugins"] !== undefined) {
      location.reload();
      return;
    }
    notice.set(t("Saved", "已保存"));
  }
  if (exists && !source.data) return <State query={source}>{null}</State>;
  const toggles: Record<string, string[]> = {
    "webui.bot": [
      "enabled",
      "heartbeat_enabled",
      "files_enabled",
      "computer_enabled",
      "shell_enabled",
    ],
    computer: ["enabled", "files_enabled", "shell_enabled"],
    memory: ["enabled"],
    input_prediction: ["enabled", "include_workers"],
    "webui.mcp_apps": ["enabled"],
    "capabilities.web": ["enabled"],
  };
  const textFields: Record<string, string[]> = {
    defaults: ["model", "agent", "project", "environment_profile"],
    "webui.bot": ["agent", "model"],
    computer: ["model", "compaction_model", "default_mode"],
    dictation: ["backend", "model", "cleanup_model"],
    input_prediction: ["model"],
    "capabilities.record_memory": ["endpoint", "backend"],
  };
  let record: Record<string, unknown> = {};
  let valid = true;
  try {
    if (field) record = object(parse(value));
  } catch {
    valid = false;
  }
  const auth = object(record.auth);
  const authRef = authMode ?? ("key_ref" in auth ? "key_ref" : "env");
  function setField(name: string, value: unknown) {
    const next = configField(record, name, value);
    edit(next ? stringify(next) : "");
  }
  return (
    <>
      <div className="row savebar">
        <strong>{field ? label(field) : path}</strong>
        <span className="spacer" />
        {draft && (
          <button onClick={() => set(undefined)}>{t("Discard", "放弃")}</button>
        )}
        <Action className="primary" disabled={!draft || !valid} run={save}>
          {t("Save", "保存")}
        </Action>
      </div>
      {valid && key === "webui.plugins" && (
        <PluginToggles record={record} set={edit} />
      )}
      {valid && key === "subscription_groups" && (
        <GroupControls record={record} set={edit} />
      )}
      {valid && key === "memory" && (
        <label className="setting">
          {t("Organize automatically", "自动整理")}
          <input
            type="checkbox"
            checked={object(record.auto_organize).enabled === true}
            onChange={(e) =>
              edit(
                stringify({
                  ...record,
                  auto_organize: {
                    ...object(record.auto_organize),
                    enabled: e.target.checked,
                  },
                }),
              )
            }
          />
        </label>
      )}
      {valid &&
        [
          "auto_chat_title",
          "capabilities.documents",
          "auto_prompt_cache",
        ].includes(key) && (
          <label className="setting">
            {t("Enabled", "启用")}
            <input
              type="checkbox"
              checked={value.trim() !== "false"}
              onChange={(e) => edit(String(e.target.checked))}
            />
          </label>
        )}
      {valid && (toggles[key] || textFields[key]) && (
        <div className="group">
          {toggles[key]?.map((k) => (
            <label className="setting" key={k}>
              {label(k)}
              <input
                type="checkbox"
                checked={
                  record[k] === true ||
                  (record[k] === undefined &&
                    [
                      "memory:enabled",
                      "webui.bot:heartbeat_enabled",
                      "computer:files_enabled",
                      "computer:shell_enabled",
                      "capabilities.web:enabled",
                    ].includes(`${key}:${k}`))
                }
                onChange={(e) =>
                  edit(stringify({ ...record, [k]: e.target.checked }))
                }
              />
            </label>
          ))}
          {textFields[key]?.map((k) => (
            <label className="setting" key={k}>
              {label(k)}
              <input
                value={String(record[k] ?? "")}
                onChange={(e) => setField(k, e.target.value)}
              />
            </label>
          ))}
          {key === "capabilities.record_memory" && (
            <>
              <label className="setting">
                {t("Authentication", "认证方式")}
                <select
                  value={authRef}
                  onChange={(e) => {
                    const mode =
                      e.target.value === "key_ref" ? "key_ref" : "env";
                    setAuthMode(mode);
                    setField("auth", undefined);
                  }}
                >
                  <option value="env">
                    {t("Environment variable", "环境变量")}
                  </option>
                  <option value="key_ref">
                    {t("Key reference", "密钥引用")}
                  </option>
                </select>
              </label>
              <label className="setting">
                {authRef === "env"
                  ? t("API key environment variable", "API 密钥环境变量")
                  : t("Key reference", "密钥引用")}
                <input
                  value={String(auth[authRef] ?? "")}
                  onChange={(e) =>
                    setField(
                      "auth",
                      e.target.value
                        ? { [authRef]: e.target.value }
                        : undefined,
                    )
                  }
                />
              </label>
            </>
          )}
        </div>
      )}
      {valid && structured(key) && (
        <Resources
          key={`${key}:${base.digest}`}
          field={key}
          record={record}
          edit={edit}
        />
      )}
      <details open={!field || !valid || !structured(key)}>
        <summary>
          {field ? `${t("Advanced", "高级")} · owlagent.yaml · ${field}` : path}
        </summary>
        <textarea
          className="code"
          rows={field ? 10 : 22}
          aria-label={field || path}
          value={value}
          onChange={(e) => edit(e.target.value)}
          spellCheck={false}
          placeholder={t("YAML", "YAML 配置")}
        />
        {!valid && <p role="alert">{t("Invalid YAML", "YAML 格式无效")}</p>}
      </details>
    </>
  );
}
type SectionControls = {
  record: Record<string, unknown>;
  set: (s: string) => void;
};
function PluginToggles({ record, set }: SectionControls) {
  const t = useLanguage(),
    plugins = usePlugins(),
    disabled = Array.isArray(record.disabled)
      ? record.disabled.map(String)
      : [],
    allow = Array.isArray(record.enabled)
      ? record.enabled.map(String)
      : undefined;
  const ids = new Set([
    ...(plugins.data?.plugins.map((p) => p.id) ?? []),
    ...disabled,
    ...(allow ?? []),
  ]);
  if (!ids.size) return null;
  return (
    <div className="group">
      {Array.from(ids, (id) => (
        <label key={id} className="setting">
          {id}
          <input
            type="checkbox"
            aria-label={`${t("Enable", "启用")} ${id}`}
            checked={!disabled.includes(id) && (!allow || allow.includes(id))}
            onChange={(e) =>
              set(
                stringify({
                  ...record,
                  disabled: e.target.checked
                    ? disabled.filter((d) => d !== id)
                    : [...disabled, id],
                  ...(allow && e.target.checked
                    ? { enabled: [...new Set([...allow, id])] }
                    : {}),
                }),
              )
            }
          />
        </label>
      ))}
    </div>
  );
}
function GroupControls({ record, set }: SectionControls) {
  const t = useLanguage(),
    [name, rename] = useState("");
  const edit = (id: string, value: Record<string, unknown>) =>
    set(stringify({ ...record, [id]: { ...object(record[id]), ...value } }));
  return (
    <>
      <div className="row">
        <input
          placeholder={t("Group identifier", "账号组标识")}
          value={name}
          onChange={(e) => rename(e.target.value)}
        />
        <button
          disabled={!name || Object.hasOwn(record, name)}
          onClick={() => {
            edit(name, {
              provider: "codex",
              strategy: "ordered",
              accounts: [],
              allow_credits: false,
            });
            rename("");
          }}
        >
          {t("Add group", "添加账号组")}
        </button>
      </div>
      {Object.entries(record).map(([id, r]) => {
        const group = object(r);
        return (
          <div key={id} className="group">
            <strong>{id}</strong>
            <div className="row wrap">
              {Object.entries({
                provider: ["codex", "grok"],
                strategy: ["ordered", "weighted"],
              }).map(([key, values]) => (
                <select
                  key={key}
                  aria-label={key}
                  value={String(group[key] ?? values[0])}
                  onChange={(e) => edit(id, { [key]: e.target.value })}
                >
                  {values.map((v) => (
                    <option key={v}>{v}</option>
                  ))}
                </select>
              ))}
              <label className="setting">
                {t("Allow credits", "允许使用点数")}
                <input
                  type="checkbox"
                  checked={group.allow_credits === true}
                  onChange={(e) =>
                    edit(id, { allow_credits: e.target.checked })
                  }
                />
              </label>
            </div>
            <small>
              {t(
                "Set each account and its weight in the list below.",
                "在下方列表中设置账号与权重。",
              )}
            </small>
          </div>
        );
      })}
    </>
  );
}
function ModelTools() {
  const t = useLanguage(),
    [provider, choose] = useState(""),
    [models, set] = useState<Api["DiscoveredModel"][]>([]);
  const body = { provider_id: provider };
  return (
    <>
      <div className="row wrap">
        <input
          placeholder={t("Provider ID", "服务商标识")}
          value={provider}
          onChange={(e) => {
            choose(e.target.value);
            set([]);
          }}
        />
        <Action
          disabled={!provider}
          run={async () => {
            const probe = await result(
              api.POST("/api/v1/models/probe", { body }),
            );
            notice.set(
              probe.ok
                ? t("Connected", "连接成功")
                : t("Unavailable", "不可用"),
            );
          }}
        >
          {t("Probe", "测试连接")}
        </Action>
        <Action
          disabled={!provider}
          run={async () =>
            set(
              (await result(api.POST("/api/v1/models/discover", { body })))
                .models,
            )
          }
        >
          {t("Discover models", "发现模型")}
        </Action>
      </div>
      {models.map((m) => (
        <div className="setting" key={m.id}>
          <code>{m.id}</code>
          {m.display_name}
        </div>
      ))}
    </>
  );
}
function Preferences() {
  const themes = useData("themes", () => api.GET("/api/v1/themes")),
    t = useLanguage();
  const current = useSyncExternalStore(appearance.subscribe, appearance.read);
  function change(key: string, value: string) {
    localStorage.setItem(key, value);
    if (key === "ownerLanguage") locale.set(value);
    else {
      const url = new URL(location.href);
      url.searchParams.delete("theme");
      history.replaceState(history.state, "", url);
      appearance.set(value);
    }
  }
  return (
    <>
      <h3>{t("Appearance & theme", "外观与主题")}</h3>
      <div className="group">
        <label className="setting">
          {t("Theme", "主题")}
          <select
            value={current}
            onChange={(e) => change("ownerTheme", e.target.value)}
          >
            <option value="">{t("System", "跟随系统")}</option>
            {themes.data?.themes.map((theme) => (
              <option key={theme.id} value={theme.id}>
                {theme.id === "core:light"
                  ? t("Light", "浅色")
                  : theme.id === "core:dark"
                    ? t("Dark", "深色")
                    : theme.id}
              </option>
            ))}
          </select>
        </label>
        <label className="setting">
          {t("Language", "语言")}
          <select
            value={locale.read()}
            onChange={(e) => change("ownerLanguage", e.target.value)}
          >
            <option value="en">English</option>
            <option value="zh-CN">简体中文</option>
          </select>
        </label>
      </div>
      <Push />
    </>
  );
}
function Push() {
  const [id, set] = useState(localStorage.getItem("pushSubscription") || ""),
    t = useLanguage();
  const available =
    "serviceWorker" in navigator &&
    "PushManager" in window &&
    "Notification" in window;
  async function subscribe() {
    if ((await Notification.requestPermission()) !== "granted")
      throw Error(t("Notification permission required", "需要通知权限"));
    await navigator.serviceWorker.register("/sw.js");
    const reg = await navigator.serviceWorker.ready;
    const { public_key } = await result(api.GET("/api/v1/push/configuration"));
    const sub =
      (await reg.pushManager.getSubscription()) ??
      (await reg.pushManager.subscribe({
        userVisibleOnly: true,
        applicationServerKey: public_key,
      }));
    const { keys } = sub.toJSON();
    if (!keys) throw Error(t("Subscription keys missing", "缺少订阅密钥"));
    const browser_id = localStorage.getItem("browserId") || crypto.randomUUID();
    localStorage.setItem("browserId", browser_id);
    const { subscription_id } = await result(
      api.PUT("/api/v1/push/subscription", {
        body: {
          auth: keys.auth,
          p256dh: keys.p256dh,
          endpoint: sub.endpoint,
          browser_id,
          locale: locale.read() === "en" ? "en" : "zh-CN",
          scope: "all",
        },
      }),
    );
    localStorage.setItem("pushSubscription", subscription_id);
    set(subscription_id);
  }
  return (
    <>
      <h3>{t("Notifications", "通知")}</h3>
      <div className="group">
        <div className="setting">
          {t("Web Push", "网页推送")}
          {id ? (
            <div className="row">
              <Action
                run={() =>
                  result(
                    api.POST("/api/v1/push/subscriptions/{id}/test", {
                      params: idPath(id),
                    }),
                  )
                }
              >
                {t("Test", "测试")}
              </Action>
              <Action
                run={async () => {
                  await result(
                    api.DELETE("/api/v1/push/subscriptions/{id}", {
                      params: idPath(id),
                    }),
                  );
                  localStorage.removeItem("pushSubscription");
                  set("");
                }}
              >
                {t("Disable", "停用")}
              </Action>
            </div>
          ) : (
            <Action disabled={!available} run={subscribe}>
              {t("Enable", "启用")}
            </Action>
          )}
        </div>
        <p className="quiet">
          {t(
            "On iPhone or iPad, add OwlAgent to your Home Screen, then open it there.",
            "在 iPhone 或 iPad 上，请先将 OwlAgent 添加到主屏幕，再从主屏幕打开。",
          )}
        </p>
      </div>
    </>
  );
}
function CopilotSources() {
  const t = useLanguage(),
    list = useData("copilot", () =>
      api.GET("/api/v1/auth/accounts/copilot/sources"),
    );
  return (
    <details>
      <summary>Copilot CLI</summary>
      <State query={list}>
        {list.data?.accounts.map((row) => (
          <div key={row.account_id + row.source} className="setting">
            {row.login} · {row.source}
            <Action
              disabled={
                !row.available ||
                (list.data?.selection?.account_id === row.account_id &&
                  list.data?.selection.source === row.source)
              }
              run={async () => {
                await result(
                  api.PUT("/api/v1/auth/accounts/copilot/selection", {
                    body: { account_id: row.account_id, source: row.source },
                  }),
                );
                await refresh("copilot", "accounts");
              }}
            >
              {t("Select", "选择")}
            </Action>
          </div>
        ))}
        {!list.data?.accounts.length && (
          <p>{t("No Copilot accounts found.", "未找到 Copilot 账号。")}</p>
        )}
        {list.data?.selection && (
          <Action
            run={async () => {
              await result(
                api.DELETE("/api/v1/auth/accounts/copilot/selection"),
              );
              await refresh("copilot", "accounts");
            }}
          >
            {t("Clear selection", "清除选择")}
          </Action>
        )}
      </State>
    </details>
  );
}
function Accounts() {
  const list = useData("accounts", () => api.GET("/api/v1/auth/accounts")),
    [provider, choose] = useState("codex"),
    [clientId, identify] = useState(""),
    [secretRef, reference] = useState(""),
    [login, set] = useState<Api["LoginChallenge"]>(),
    [key, name] = useState(""),
    [secret, input] = useState(""),
    t = useLanguage();
  return (
    <>
      <h3>{t("Subscription accounts", "订阅账号")}</h3>
      <div className="group">
        {list.data?.accounts.map((a) => (
          <div className="setting" key={a.account_id}>
            {a.label || a.provider} · {a.health}
            <Action
              run={async () => {
                await result(
                  api.PATCH("/api/v1/auth/accounts/{account_id}", {
                    params: { path: { account_id: a.account_id } },
                    body: { enabled: !a.enabled },
                  }),
                );
                await refresh("accounts");
              }}
            >
              {a.enabled ? t("Pause", "暂停") : t("Resume", "恢复")}
            </Action>
          </div>
        ))}
        <div className="row wrap">
          <select
            aria-label={t("Provider", "服务商")}
            value={provider}
            onChange={(e) => choose(e.target.value)}
          >
            {["codex", "copilot", "grok", "chatgpt", "google_ai_plan"].map(
              (p) => (
                <option key={p}>{p}</option>
              ),
            )}
          </select>
          {provider === "google_ai_plan" && (
            <>
              <input
                placeholder={t("Client ID", "客户端标识")}
                value={clientId}
                onChange={(e) => identify(e.target.value)}
              />
              <input
                placeholder={t("Client secret reference", "客户端密钥引用")}
                value={secretRef}
                onChange={(e) => reference(e.target.value)}
              />
            </>
          )}
          <Action
            disabled={
              provider === "google_ai_plan" && (!clientId || !secretRef)
            }
            run={async () =>
              set(
                await result(
                  api.POST("/api/v1/auth/login/{provider}", {
                    params: { path: { provider } },
                    body: {
                      ...(provider === "google_ai_plan"
                        ? { client_id: clientId, client_secret_ref: secretRef }
                        : {}),
                      flow: ["codex", "copilot", "grok"].includes(provider)
                        ? "device_code"
                        : "loopback",
                    },
                  }),
                ),
              )
            }
          >
            {t("Sign in", "登录")}
          </Action>
        </div>
        {login && (
          <div className="row">
            <a
              href={
                login.authorization_url ||
                login.verification_uri_complete ||
                login.verification_uri ||
                ""
              }
              target="_blank"
              rel="noreferrer"
            >
              {t("Continue", "继续")}
              {login.user_code ? ` ${login.user_code}` : ""}
            </a>
            <Action
              run={async () => {
                const s = await result(
                  api.GET("/api/v1/auth/login/sessions/{id}", {
                    params: idPath(login.session_id),
                  }),
                );
                notice.set(s.status);
                await refresh("accounts");
              }}
            >
              {t("Check status", "检查状态")}
            </Action>
          </div>
        )}
      </div>
      <CopilotSources />
      <h3>{t("API keys", "API 密钥")}</h3>
      <div className="group">
        {list.data?.keys.map((k) => (
          <div key={k} className="setting">
            {k}
            <Action
              run={async () => {
                if (confirm(t(`Remove key ${k}?`, `移除密钥 ${k}？`))) {
                  await result(
                    api.DELETE("/api/v1/auth/keys/{key}", {
                      params: { path: { key: k } },
                    }),
                  );
                  await refresh("accounts");
                }
              }}
            >
              {t("Remove", "移除")}
            </Action>
          </div>
        ))}
        <div className="row wrap">
          <input
            placeholder={t("Key reference", "密钥引用")}
            value={key}
            onChange={(e) => name(e.target.value)}
          />
          <input
            type="password"
            placeholder={t("API key", "API 密钥")}
            value={secret}
            onChange={(e) => input(e.target.value)}
          />
          <Action
            disabled={!key || !secret}
            run={async () => {
              await result(
                api.PUT("/api/v1/auth/keys/{key}", {
                  params: { path: { key } },
                  body: { api_key: secret },
                }),
              );
              input("");
              await refresh("accounts");
            }}
          >
            {t("Save key", "保存密钥")}
          </Action>
        </div>
      </div>
      <Quotas />
    </>
  );
}
function Environments() {
  const t = useLanguage(),
    env = useData("envd", () => api.GET("/api/v1/envd")),
    devices = useData("devices", () => api.GET("/api/v1/devices")),
    metrics = useData("monitoring", () =>
      api.GET("/api/v1/monitoring/environments"),
    ),
    pair = useData("pair", () => api.GET("/api/v1/envd/pair"));
  return (
    <>
      <h3>{t("Local runtime", "本地运行时")}</h3>
      <div className="group">
        <p>
          {env.data?.running ? t("Running", "运行中") : t("Stopped", "已停止")}{" "}
          · {env.data?.installed_version ?? t("Not installed", "未安装")}
        </p>
        <div className="row wrap">
          <Action
            run={async () => {
              await result(
                api.POST(
                  env.data?.running
                    ? "/api/v1/envd/stop"
                    : "/api/v1/envd/start",
                ),
              );
              await refresh("envd");
            }}
          >
            {env.data?.running ? t("Stop", "停止") : t("Start", "启动")}
          </Action>
          <Action
            run={async () => {
              await result(api.POST("/api/v1/envd/reinstall"));
              await refresh("envd");
            }}
          >
            {t("Update envd", "更新 envd")}
          </Action>
          <Action
            run={async () =>
              notice.set(
                JSON.stringify(
                  await result(
                    api.POST("/api/v1/envd/sandbox/check", { body: {} }),
                  ),
                ),
              )
            }
          >
            {t("Check sandbox", "检查沙盒")}
          </Action>
        </div>
      </div>
      <h3>{t("Devices", "设备")}</h3>
      <Action run={() => refresh("pair", "devices", "monitoring")}>
        {t("Refresh pairing requests", "刷新配对请求")}
      </Action>
      {pair.data?.pending.map((d) => (
        <div key={d.device_id} className="setting">
          {d.name} · {d.device_id}
          <Action
            run={async () => {
              const verification_code = prompt(
                t(
                  "Enter the code shown on the device",
                  "输入设备上显示的验证码",
                ),
              );
              if (!verification_code) return;
              await result(
                api.POST("/api/v1/envd/pair/{id}/approve", {
                  params: idPath(d.device_id),
                  body: { verification_code },
                }),
              );
              await refresh("pair", "devices");
            }}
          >
            {t("Pair", "配对")}
          </Action>
        </div>
      ))}
      {devices.data?.devices.map((d) => (
        <div className="setting" key={d.id}>
          {d.name} · {d.online ? t("Online", "在线") : t("Offline", "离线")}
          <Action
            run={async () => {
              if (confirm(t("Revoke this device?", "撤销此设备的权限？"))) {
                await result(
                  api.POST("/api/v1/devices/{id}/revoke", {
                    params: idPath(d.id),
                  }),
                );
                await refresh("devices");
              }
            }}
          >
            {t("Revoke", "撤销权限")}
          </Action>
        </div>
      ))}
      <details>
        <summary>{t("Pairing & metrics", "配对与指标")}</summary>
        <pre>
          {JSON.stringify(
            { pairing: pair.data?.pending, metrics: metrics.data },
            null,
            2,
          )}
        </pre>
      </details>
    </>
  );
}
function Connections() {
  const t = useLanguage(),
    mcp = useData("mcp", () => api.GET("/api/v1/mcp")),
    status = useData("status", () => api.GET("/api/v1/status")),
    plugins = useData("content-plugins", () =>
      api.GET("/api/v1/content-plugins"),
    ),
    [repo, type] = useState(""),
    [consent, setConsent] = useState<{
      server: string;
      session: string;
      url: string;
    }>();
  const servers = mcp.data,
    session = consent?.session ?? "",
    login = useData(
      `mcp-login:${session}`,
      () =>
        api.GET("/api/v1/auth/login/sessions/{id}", {
          params: idPath(session),
        }),
      !!session,
    );
  useEffect(() => {
    if (!consent) return;
    const expired =
      login.error instanceof HttpError && login.error.status === 404;
    if (
      expired ||
      (login.data && login.data.status !== "pending") ||
      (servers &&
        !servers.some(
          (s) => s.id === consent.server && s.oauth === "login_required",
        ))
    )
      setConsent(undefined);
  }, [consent, login.data, login.error, servers]);
  return (
    <>
      <h3>{t("MCP servers", "MCP 服务器")}</h3>
      {servers?.map((s) => (
        <div className="setting" key={s.id}>
          {s.name || s.id} · {s.health}
          {s.oauth === "login_required" && (
            <Action
              run={async () => {
                const challenge = await result(
                  api.POST("/api/v1/mcp/{id}/oauth/login", {
                    params: idPath(s.id),
                    body: { flow: "web" },
                  }),
                );
                if (challenge.authorization_url)
                  setConsent({
                    server: s.id,
                    session: challenge.session_id,
                    url: challenge.authorization_url,
                  });
              }}
            >
              {t("Sign in", "登录")}
            </Action>
          )}
          {s.oauth === "login_required" && consent?.server === s.id && (
            <a href={consent.url} target="_blank" rel="noopener noreferrer">
              {t("Open consent page", "打开授权页面")}
            </a>
          )}
          {s.oauth === "authorized" && (
            <Action
              run={async () => {
                await result(
                  api.DELETE("/api/v1/mcp/{id}/oauth", {
                    params: idPath(s.id),
                  }),
                );
                setConsent((current) =>
                  current?.server === s.id ? undefined : current,
                );
                await refresh("mcp");
              }}
            >
              {t("Sign out", "退出登录")}
            </Action>
          )}
          <Action
            run={async () => {
              const answer = await result(
                api.POST("/api/v1/mcp/{id}/probe", { params: idPath(s.id) }),
              );
              notice.set(
                answer.ok ? t("Connected", "连接成功") : t("Unavailable", "不可用"),
              );
            }}
          >
            {t("Probe", "探测")}
          </Action>
        </div>
      ))}
      <h3>
        {t("Inbound MCP ·", "入站 MCP ·")}{" "}
        {status.data?.inbound_mcp_enabled
          ? t("Enabled", "已启用")
          : t("Disabled", "已停用")}
      </h3>
      <code>{location.origin}/api/v1/automation/mcp</code>
      <h3>{t("Content plugins", "内容插件")}</h3>
      {plugins.data?.map((p) => (
        <div key={p.id} className="setting">
          {p.id}
          <Action
            run={async () => {
              await result(
                api.DELETE("/api/v1/content-plugins/{id}", {
                  params: idPath(p.id),
                }),
              );
              await refresh("content-plugins");
            }}
          >
            {t("Remove", "移除")}
          </Action>
        </div>
      ))}
      <div className="row">
        <input
          placeholder={t("Repository URL", "仓库网址")}
          value={repo}
          onChange={(e) => type(e.target.value)}
        />
        <Action
          disabled={!repo}
          run={async () => {
            await result(
              api.POST("/api/v1/content-plugins/install", {
                body: { repository: repo },
              }),
            );
            await refresh("content-plugins");
          }}
        >
          {t("Install", "安装")}
        </Action>
      </div>
    </>
  );
}
function Agents() {
  const t = useLanguage(),
    selectors = useSelectors(),
    [product, choose] = useState<Api["ImportProduct"]>("markdown"),
    [preview, set] = useState<Api["SubagentImportPreview"]>();
  const source = { scope: "user" as const, product };
  return (
    <>
      <h3>{t("Configured agents", "已配置的智能体")}</h3>
      {selectors.data?.agents.map((a) => (
        <div className="setting" key={a.id}>
          {a.name || a.id}
          <small>{a.runtime}</small>
          {a.runtime === "acp" && (
            <Action
              run={async () => {
                const probe = await result(
                  api.POST("/api/v1/agents/{id}/acp/probe", {
                    params: idPath(a.id),
                  }),
                );
                notice.set(
                  probe.available
                    ? t("Available", "可用")
                    : t("Unavailable", "不可用"),
                );
              }}
            >
              {t("Probe", "测试连接")}
            </Action>
          )}
        </div>
      ))}
      <div className="row">
        <select
          value={product}
          onChange={(e) => {
            choose(e.target.value as Api["ImportProduct"]);
            set(undefined);
          }}
        >
          {["markdown", "cursor", "claude-code", "codex"].map((s) => (
            <option key={s}>{s}</option>
          ))}
        </select>
        <Action
          run={async () =>
            set(
              await result(
                api.POST("/api/v1/subagents/import/preview", { body: source }),
              ),
            )
          }
        >
          {t("Preview import", "预览导入")}
        </Action>
      </div>
      {preview && (
        <>
          <pre>{JSON.stringify(preview.items, null, 2)}</pre>
          <Action
            run={async () => {
              await result(
                api.POST("/api/v1/subagents/import/apply", {
                  body: { preview_digest: preview.preview_digest, source },
                }),
              );
              await refresh("selectors");
              set(undefined);
            }}
          >
            {t("Import", "导入")}
          </Action>
        </>
      )}
    </>
  );
}
function Plugins() {
  const list = usePlugins();
  return (
    <>
      {list.data?.plugins.map((p) => (
        <div key={p.id} className="group">
          <strong>
            {p.name} · {p.version}
          </strong>
          <p>{p.slots.join(", ")}</p>
          {p.has_settings && <PluginSettings id={p.id} />}
        </div>
      ))}
    </>
  );
}
function PluginSettings({ id }: { id: string }) {
  const t = useLanguage();
  const params = idPath(id),
    s = useData(`plugin:${id}`, () =>
      api.GET("/api/v1/plugins/{id}/settings", { params }),
    ),
    [draft, edit] = useState<{ revision: number; text: string }>();
  if (!s.data) return <State query={s}>{null}</State>;
  return (
    <>
      <details>
        <summary>{t("Settings schema", "设置结构")}</summary>
        <pre>{JSON.stringify(s.data?.schema, null, 2)}</pre>
      </details>
      <textarea
        aria-label={t("Plugin settings", "插件设置")}
        value={draft?.text ?? JSON.stringify(s.data?.settings, null, 2)}
        onChange={(e) =>
          edit({
            revision: draft?.revision ?? s.data!.revision,
            text: e.target.value,
          })
        }
      />
      <Action
        disabled={!draft}
        run={async () => {
          await result(
            api.PUT("/api/v1/plugins/{id}/settings", {
              params,
              body: {
                expected_revision: draft!.revision,
                settings: JSON.parse(draft!.text),
              },
            }),
          );
          location.reload();
        }}
      >
        {t("Save and reload", "保存并重新加载")}
      </Action>
    </>
  );
}
function Diagnostics() {
  const status = useData("status", () => api.GET("/api/v1/status")),
    config = useData("config", () => api.GET("/api/v1/config/status")),
    runtime = useData("runtime-diagnostics", () =>
      api.GET("/api/v1/diagnostics/runtime"),
    ),
    t = useLanguage(),
    [update, set] = useState<Api["UpdateCheck"]>();
  return (
    <>
      <div className="group">
        <div className="setting">
          {t("Daemon", "守护进程")}
          <small>{status.data?.binary_version}</small>
        </div>
        <div className="setting">
          {t("Active runs", "进行中的运行")}
          <small>{status.data?.active_runs}</small>
        </div>
        <div className="setting">
          {t("Protocol", "协议")}
          <small>{status.data?.protocol_version}</small>
        </div>
        {config.data?.diagnostics.map((item) => (
          <p key={item}>{item}</p>
        ))}
      </div>
      <section aria-labelledby="runtime-diagnostics">
        <div className="row wrap">
          <h2 id="runtime-diagnostics">
            {t("Runtime diagnostics", "运行时诊断")}
          </h2>
          <Action disabled={runtime.isFetching} run={() => runtime.refetch()}>
            {t("Refresh", "刷新")}
          </Action>
        </div>
        <State query={runtime}>
          {runtime.data && (
            <div className="runtime-metrics">
              <Metrics
                title={t("Process memory", "进程内存")}
                metrics={runtime.data.process}
              />
              <Metrics
                title={t("File descriptors", "文件描述符")}
                metrics={runtime.data.process.fd_counts}
              />
              <Metrics
                title={t("TCP states", "TCP 状态")}
                metrics={runtime.data.process.tcp_states}
              />
              <Metrics
                title={t("Daemon components", "守护进程组件")}
                metrics={runtime.data.components}
              />
              <Metrics
                title={t("SQLite and WAL", "SQLite 与 WAL")}
                metrics={runtime.data.sqlite}
              />
            </div>
          )}
        </State>
      </section>
      <Action run={async () => set(await result(api.GET("/api/v1/update")))}>
        {t("Check for updates", "检查更新")}
      </Action>
      {update &&
        (update.available && !update.check_only ? (
          <Action
            run={async () => {
              if (
                confirm(
                  t("Upgrade and restart the daemon?", "升级并重启守护进程？"),
                )
              ) {
                const transaction = await result(
                  api.POST("/api/v1/update", {
                    body: {
                      version: update.version,
                      expected_instance_id: status.data!.instance_id,
                      confirm: true,
                    },
                  }),
                );
                notice.set(transaction.txn_id);
              }
            }}
          >
            {t(`Upgrade to ${update.version}`, `升级到 ${update.version}`)}
          </Action>
        ) : (
          <small>{update.version}</small>
        ))}
    </>
  );
}
function Metrics({
  title,
  metrics,
}: {
  title: string;
  metrics?: object | null;
}) {
  const t = useLanguage();
  const entries = Object.entries(metrics ?? {}).filter(
    ([, value]) => value == null || typeof value === "number",
  );
  return (
    <section className="group" aria-label={title}>
      <h3>{title}</h3>
      {entries.length ? (
        <dl>
          {entries
            .filter(([key]) => key !== "fd_counts" && key !== "tcp_states")
            .map(([key, value]) => (
              <div key={key}>
                <dt>{label(key)}</dt>
                <dd>
                  {value == null
                    ? "—"
                    : typeof value === "number"
                      ? value.toLocaleString(locale.read())
                      : "—"}
                </dd>
              </div>
            ))}
        </dl>
      ) : (
        <small>{metrics ? t("None", "无") : t("Unavailable", "不可用")}</small>
      )}
    </section>
  );
}
function Setup() {
  const [step, go] = useState(0),
    t = useLanguage(),
    selectors = useSelectors(),
    files = useData("sources", () => api.GET("/api/v1/config/sources"));
  useEffect(() => {
    document.title = t("Setup · OwlAgent", "初始设置 · OwlAgent");
  }, [t]);
  return (
    <>
      <p>{step + 1} / 3</p>
      {step === 0 ? (
        <Accounts />
      ) : step === 1 ? (
        <>
          <h2>{t("Choose defaults", "选择默认项")}</h2>
          <State query={files}>
            <ConfigEditor
              path="owlagent.yaml"
              exists={configSourceExists(files.data)}
              field="defaults"
            />
          </State>
        </>
      ) : (
        <>
          <h2>
            {selectors.data?.default_model_id ||
              t("No default model", "未设置默认模型")}
          </h2>
          <Link to="/">{t("Open workbench", "打开工作台")}</Link>
        </>
      )}
      <div className="row">
        <button disabled={!step} onClick={() => go(step - 1)}>
          {t("Back", "返回")}
        </button>
        {step < 2 && (
          <button className="primary" onClick={() => go(step + 1)}>
            {t("Continue", "继续")}
          </button>
        )}
      </div>
    </>
  );
}
