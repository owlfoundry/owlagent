import { useState } from "react";
import { stringify } from "yaml";
import { object } from "../transport/wire";
import { useSelectors } from "../transport/owner";
import { useLanguage } from "../ui";

const names: Record<string, [string, string]> = {
  projects: ["project", "项目"],
  models: ["model", "模型"],
  providers: ["provider", "服务商"],
  mcp: ["MCP server", "MCP 服务器"],
};
export function structured(key: string) {
  return Object.hasOwn(names, key);
}
type RecordMap = Record<string, unknown>;
const rows = (value: unknown) => (Array.isArray(value) ? value : []);
export default function Resources({
  field,
  record,
  edit,
}: {
  field: string;
  record: RecordMap;
  edit: (next: string) => void;
}) {
  const t = useLanguage(),
    name = t(...names[field]);
  const [selected, select] = useState("");
  const [creating, create] = useState("");
  const id = selected || creating;
  const draft = object(record[id]);
  const selectors = useSelectors().data;
  const bindings = rows(draft.environment_bindings ?? draft.remote_roots).map(
    object,
  );
  function update(change: RecordMap) {
    if (!id) return;
    const next = { ...draft, ...change };
    if ("environment_bindings" in change) delete next.remote_roots;
    for (const k of Object.keys(change))
      if ((change[k] === "" && k !== "command") || change[k] === undefined)
        delete next[k];
    edit(stringify({ ...record, [id]: next }));
  }
  function text(key: string, label: string, placeholder = "", type = "text") {
    return (
      <label>
        {label}
        <input
          type={type}
          value={String(draft[key] ?? "")}
          placeholder={placeholder}
          onChange={(e) =>
            update({
              [key]:
                e.target.value && type === "number"
                  ? Number(e.target.value)
                  : e.target.value,
            })
          }
        />
      </label>
    );
  }
  function list(key: string, label: string, placeholder = "") {
    return (
      <label>
        {label}
        <textarea
          rows={3}
          value={rows(draft[key]).join("\n")}
          placeholder={placeholder}
          onChange={(e) => update({ [key]: e.target.value.split("\n") })}
          onBlur={(e) =>
            update({ [key]: e.target.value.split("\n").filter(Boolean) })
          }
        />
      </label>
    );
  }
  function choices(key: string, label: string, ids: string[]) {
    const current = String(draft[key] ?? "");
    return (
      <label>
        {label}
        <select
          value={current}
          onChange={(e) => update({ [key]: e.target.value })}
        >
          <option value="">{t("Default", "默认")}</option>
          {[...new Set([current, ...ids])].filter(Boolean).map((v) => (
            <option key={v}>{v}</option>
          ))}
        </select>
      </label>
    );
  }
  const providers = [
    "openai",
    "openai_compatible",
    "anthropic",
    "google",
    "openrouter",
  ];
  const pools = ["codex", "chatgpt", "copilot", "grok", "google_ai_plan"];
  const auth = object(draft.auth),
    ref = "key_ref" in auth ? "key_ref" : "env";
  return (
    <div className="form resource-form">
      <label>
        {t(`Create or edit ${name}`, `创建或编辑${name}`)}
        <select
          value={selected}
          onChange={(e) => {
            select(e.target.value);
            create("");
          }}
        >
          <option value="">{t(`New ${name}`, `新建${name}`)}</option>
          {Object.keys(record)
            .filter((k) => k !== creating)
            .map((k) => (
              <option key={k}>{k}</option>
            ))}
        </select>
      </label>
      {!selected && (
        <label>
          {t(`${name} ID`, `${name}标识`)}
          <input
            value={creating}
            placeholder={field === "projects" ? "my-project" : "name"}
            onChange={(e) => {
              const next = e.target.value.trim();
              if (next && Object.hasOwn(record, next) && next !== creating)
                return;
              if (creating && Object.hasOwn(record, creating)) {
                if (!next) return;
                const copy = { ...record, [next]: draft };
                delete copy[creating];
                edit(stringify(copy));
              }
              create(next);
            }}
          />
        </label>
      )}
      <fieldset className="form" disabled={!id}>
        {field === "projects" && (
          <>
            {text("name", t("Project name", "项目名称"))}
            {list(
              "roots",
              t("Workspace roots · one per line", "工作区根目录 · 每行一个"),
              "/path/to/workspace",
            )}
            <div className="row">
              <strong className="grow">
                {t("Environment bindings", "环境绑定")}
              </strong>
              <button
                onClick={() =>
                  update({
                    environment_bindings: [
                      ...bindings,
                      { device_id: "", working_directory: "" },
                    ],
                  })
                }
              >
                {t("Add binding", "添加绑定")}
              </button>
            </div>
            {bindings.map((binding, i) => (
              <div className="group form" key={i}>
                {["device_id", "working_directory", "alias"].map((k) => (
                  <label key={k}>
                    {k.replace("_", " ")}
                    <input
                      value={String(binding[k] ?? "")}
                      onChange={(e) =>
                        update({
                          environment_bindings: bindings.map((b, n) =>
                            i === n
                              ? { ...b, [k]: e.target.value || undefined }
                              : b,
                          ),
                        })
                      }
                    />
                  </label>
                ))}
                <button
                  onClick={() =>
                    update({
                      environment_bindings: bindings.filter((_, n) => i !== n),
                    })
                  }
                >
                  {t("Remove", "移除")}
                </button>
              </div>
            ))}
            {choices(
              "agent",
              t("Agent", "智能体"),
              selectors?.agents.map((a) => a.id) ?? [],
            )}
            {choices(
              "model",
              t("Model", "模型"),
              selectors?.model_presets.map((m) => m.id) ?? [],
            )}
            {choices(
              "environment_profile",
              t("Environment", "环境"),
              selectors?.environment_profiles ?? [],
            )}
          </>
        )}
        {field === "models" && (
          <>
            {text("display_name", t("Display name", "显示名称"))}
            {text("route", t("Model route", "模型路由"), "provider/model")}
            {text("description", t("Description", "说明"))}
            {text(
              "max_output_tokens",
              t("Max output tokens", "最大输出令牌数"),
              "",
              "number",
            )}
            {text(
              "context_window",
              t("Context window", "上下文窗口"),
              "",
              "number",
            )}
          </>
        )}
        {field === "providers" && (
          <>
            {choices("kind", t("Provider kind", "服务商类型"), [
              ...providers,
              ...pools,
            ])}
            {pools.includes(String(draft.kind)) ? (
              list(
                "accounts",
                t("Account IDs · one per line", "账户标识 · 每行一个"),
              )
            ) : (
              <>
                {text("base_url", t("Base URL", "基础地址"), "https://…")}
                {choices("api", "API", ["responses", "chat_completions"])}
                <label>
                  {ref === "env"
                    ? t("API key environment variable", "API 密钥环境变量")
                    : t("Key reference", "密钥引用")}
                  <input
                    value={String(auth[ref] ?? "")}
                    placeholder={ref === "env" ? "PROVIDER_API_KEY" : "key id"}
                    onChange={(e) =>
                      update({
                        auth: e.target.value
                          ? { [ref]: e.target.value }
                          : undefined,
                      })
                    }
                  />
                </label>
              </>
            )}
          </>
        )}
        {field === "mcp" && (
          <>
            {text("name", t("Server name", "服务器名称"))}
            <label>
              {t("Transport", "传输方式")}
              <select
                value={"command" in draft ? "stdio" : "http"}
                onChange={(e) =>
                  update(
                    e.target.value === "stdio"
                      ? { command: "", url: undefined }
                      : { command: undefined, args: undefined, cwd: undefined },
                  )
                }
              >
                <option value="http">HTTP</option>
                <option value="stdio">stdio</option>
              </select>
            </label>
            {"command" in draft ? (
              <>
                {text("command", t("Command", "命令"))}
                {list("args", t("Arguments · one per line", "参数 · 每行一个"))}
                {text("cwd", t("Working directory", "工作目录"))}
              </>
            ) : (
              text("url", "URL", "https://…/mcp")
            )}
            {text("tool_prefix", t("Tool prefix", "工具前缀"))}
          </>
        )}
      </fieldset>
      {selected && (
        <button
          className="danger"
          onClick={() => {
            const next = { ...record };
            delete next[selected];
            edit(stringify(next));
            select("");
          }}
        >
          {t(`Remove ${name} from draft`, `从草稿中移除${name}`)}
        </button>
      )}
    </div>
  );
}
