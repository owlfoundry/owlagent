import { useEffect, useRef, useState, useSyncExternalStore } from "react";
import { FolderIcon, FileIcon, ArrowLeftIcon } from "@phosphor-icons/react";
import {
  api,
  attachment,
  notice,
  quote,
  refresh,
  useData,
  useWorkspace,
} from "../transport/owner";
import { csrf, result } from "../transport/wire";
import type { Api } from "../transport/wire";
import { Action, IconButton, State, useLanguage } from "../ui";
export default function Files({ id, git }: { id: string; git: boolean }) {
  const { root, roots } = useWorkspace(id);
  const [location, go] = useState<string[]>(),
    [selection, select] = useState<string>(),
    [hidden, showHidden] = useState(false),
    stack = location ?? (!git && root ? [root] : []),
    path = selection ?? (git ? (root ?? "") : ""),
    [offset, more] = useState(0),
    t = useLanguage();
  const folder = stack.at(-1);
  const children = useData(
    `host:${folder}:${offset}`,
    () =>
      api.GET("/api/v1/host/files", {
        params: { query: { path: folder, offset, limit: 100 } },
      }),
    !!folder,
  );
  const list = folder ? children : roots;
  function visit(next: string[]) {
    go(next);
    select("");
    more(0);
  }
  if (git)
    return (
      <State query={list}>
        <select
          aria-label={t("Repository", "仓库")}
          value={path}
          onChange={(e) => select(e.target.value)}
        >
          <option value="">{t("Choose a workspace", "选择工作区")}</option>
          {list.data?.entries.map((e) => (
            <option key={e.path}>{e.path}</option>
          ))}
        </select>
        {path && <Changes key={path} root={path} />}
      </State>
    );
  return (
    <>
      <div className="row">
        {folder && (
          <IconButton
            label={t("Back", "返回")}
            onClick={() => visit(stack.slice(0, -1))}
          >
            <ArrowLeftIcon />
          </IconButton>
        )}
        <span className="grow truncate" title={folder}>
          {folder || t("Shared roots", "共享根目录")}
        </span>
        {folder && (
          <button aria-pressed={hidden} onClick={() => showHidden(!hidden)}>
            {hidden ? t("Hide .git", "隐藏 .git") : t("Show .git", "显示 .git")}
          </button>
        )}
      </div>
      <State query={list}>
        <nav className="tree">
          {list.data?.entries
            .filter((e) => hidden || !e.path.match(/(?:^|[\\/])\.git$/))
            .map((e) => (
              <button
                key={e.path}
                title={e.path}
                aria-pressed={e.path === path}
                onClick={() =>
                  e.kind === "directory"
                    ? visit([...stack, e.path])
                    : select(e.path)
                }
              >
                {e.kind === "directory" ? <FolderIcon /> : <FileIcon />}
                <span className="truncate">
                  {e.path.split(/[/\\]/).pop() || e.path}
                </span>
              </button>
            ))}
          {!list.data?.entries.length && (
            <small>{t("No shared files", "没有共享文件")}</small>
          )}
        </nav>
        <div className="row">
          {!!offset && (
            <button onClick={() => more(Math.max(0, offset - 100))}>
              {t("Previous", "上一页")}
            </button>
          )}
          {list.data?.next_offset != null && (
            <button onClick={() => more(list.data!.next_offset!)}>
              {t("Next", "下一页")}
            </button>
          )}
        </div>
      </State>
      {path && <FileView key={path} path={path} />}
      {folder && (
        <details>
          <summary>{t("Upload a file", "上传文件")}</summary>
          <Upload folder={folder} />
        </details>
      )}
    </>
  );
}
function Upload({ folder }: { folder: string }) {
  const t = useLanguage(),
    [file, set] = useState<File>();
  return (
    <>
      <input type="file" onChange={(e) => set(e.target.files?.[0])} />
      <Action
        disabled={!file}
        run={async () => {
          if (!file) return;
          const { url } = await result(
            api.POST("/api/v1/host/files/upload", {
              body: { path: folder + "/" + file.name, expected_revision: null },
            }),
          );
          const saved = await fetch(url, {
            method: "PUT",
            headers: csrf,
            body: file,
          });
          if (!saved.ok)
            throw Error(
              t(
                `Upload failed (${saved.status})`,
                `上传失败（${saved.status}）`,
              ),
            );
          await refresh("host:");
        }}
      >
        {t("Upload", "上传")}
      </Action>
    </>
  );
}
function FileView({ path }: { path: string }) {
  const t = useLanguage(),
    media = /\.(png|jpe?g|webp|gif|pdf|mp4|mp3|ogg|wav)$/i.test(path),
    [blob, set] = useState(""),
    [error, fail] = useState("");
  const file = useData(
    `file:${path}`,
    () =>
      api.GET("/api/v1/host/files/content", { params: { query: { path } } }),
    !media,
  );
  useEffect(() => {
    if (!media) return;
    const c = new AbortController();
    let url = "";
    const load = async () => {
      const ticket = await result(
        api.POST("/api/v1/host/files/download", {
          body: { path },
          signal: c.signal,
        }),
      );
      const res = await fetch(ticket.url, { signal: c.signal });
      if (!res.ok) throw Error(res.statusText);
      const data = await res.blob();
      if (c.signal.aborted) return;
      url = URL.createObjectURL(data);
      set(url);
    };
    void load().catch((e) => {
      if (!c.signal.aborted) fail(String(e));
    });
    return () => {
      c.abort();
      URL.revokeObjectURL(url);
    };
  }, [path, media]);
  return (
    <section>
      <h3>{path.split(/[/\\]/).pop()}</h3>
      {error && <p role="alert">{error}</p>}
      {media ? (
        blob && (
          <>
            {/\.pdf$/i.test(path) ? (
              <iframe title={t("PDF preview", "PDF 预览")} src={blob} />
            ) : /\.(mp3|mp4|wav|ogg)$/i.test(path) ? (
              <video src={blob} controls />
            ) : (
              <Annotator src={blob} />
            )}
            <a download={path.split("/").pop()} href={blob}>
              {t("Download", "下载")}
            </a>
          </>
        )
      ) : (
        <State query={file}>
          {file.data && <LightweightCodeEditor file={file.data} path={path} />}
        </State>
      )}
    </section>
  );
}
function LightweightCodeEditor({
  file,
  path,
}: {
  file: Api["HostFile"];
  path: string;
}) {
  const [value, set] = useState(file.text),
    [revision, rev] = useState(file.revision),
    ref = useRef<HTMLTextAreaElement>(null),
    t = useLanguage();
  return (
    <>
      <textarea
        ref={ref}
        className="code"
        wrap="off"
        rows={18}
        spellCheck={false}
        aria-label={t("File content", "文件内容")}
        value={value}
        onChange={(e) => set(e.target.value)}
        onKeyDown={(e) => {
          if (e.key === "Tab") {
            e.preventDefault();
            e.currentTarget.setRangeText(
              "  ",
              e.currentTarget.selectionStart,
              e.currentTarget.selectionEnd,
              "end",
            );
            set(e.currentTarget.value);
          }
        }}
      />
      <div className="row">
        <button
          onClick={() => {
            const area = ref.current!;
            quote(
              `${path}\n\n${value.slice(area.selectionStart, area.selectionEnd) || value}`,
            );
          }}
        >
          {t("Add to chat", "添加到对话")}
        </button>
        <Action
          className="primary"
          disabled={file.text === value}
          run={async () => {
            const saved = await result(
              api.PUT("/api/v1/host/files/content", {
                body: { path, text: value, expected_revision: revision },
              }),
            );
            rev(saved.revision);
            await refresh("file:");
            notice.set(t("Saved", "已保存"));
          }}
        >
          {t("Save", "保存")}
        </Action>
      </div>
    </>
  );
}
function Annotator({ src }: { src: string }) {
  const t = useLanguage(),
    attach = useSyncExternalStore(attachment.subscribe, attachment.read),
    canvas = useRef<HTMLCanvasElement>(null),
    [color, choose] = useState("#e24b40"),
    [reset, clear] = useState(0);
  useEffect(() => {
    const image = new Image();
    image.onload = () => {
      const c = canvas.current;
      if (!c) return;
      c.width = image.naturalWidth;
      c.height = image.naturalHeight;
      c.getContext("2d")?.drawImage(image, 0, 0);
    };
    image.src = src;
    return () => {
      image.onload = null;
    };
  }, [src, reset]);
  function paint(event: React.PointerEvent<HTMLCanvasElement>, start = false) {
    const c = event.currentTarget;
    if (!start && !c.hasPointerCapture(event.pointerId)) return;
    const r = c.getBoundingClientRect(),
      scale = c.width / r.width,
      x = (event.clientX - r.left) * scale,
      y = (event.clientY - r.top) * scale,
      ctx = c.getContext("2d")!;
    if (start) {
      c.setPointerCapture(event.pointerId);
      ctx.beginPath();
      ctx.moveTo(x, y);
      ctx.strokeStyle = color;
      ctx.lineCap = "round";
      ctx.lineWidth = 3 * scale;
    }
    ctx.lineTo(x, y);
    ctx.stroke();
  }
  return (
    <>
      <canvas
        aria-label={t("Annotate image", "标注图片")}
        className="annotate"
        ref={canvas}
        onPointerDown={(e) => paint(e, true)}
        onPointerMove={(e) => paint(e)}
      />
      <div className="row">
        <input
          aria-label={t("Pen color", "画笔颜色")}
          type="color"
          value={color}
          onChange={(e) => choose(e.target.value)}
        />
        <button onClick={() => clear(reset + 1)}>{t("Reset", "重置")}</button>
        <button
          onClick={() => {
            const a = document.createElement("a");
            a.href = canvas.current!.toDataURL();
            a.download = "annotated.png";
            a.click();
          }}
        >
          {t("Export PNG", "导出 PNG")}
        </button>
        <Action
          disabled={!attach}
          run={async () => {
            const data = await new Promise<Blob | null>((resolve) =>
              canvas.current!.toBlob(resolve, "image/png"),
            );
            if (!attach || attachment.read() !== attach || !data)
              throw Error(t("Draft unavailable", "草稿不可用"));
            await attach(
              new File([data], "annotated.png", { type: "image/png" }),
            );
          }}
        >
          {t("Add to chat", "添加到对话")}
        </Action>
      </div>
    </>
  );
}
function Changes({ root }: { root: string }) {
  const [axis, choose] = useState<Api["GitDiffAxis"]>("unstaged"),
    [selection, set] = useState(""),
    [base, from] = useState(""),
    [msg, type] = useState(""),
    t = useLanguage();
  const status = useData(`git:status:${root}`, () =>
    api.GET("/api/v1/host/git/status", { params: { query: { root } } }),
  );
  const changes = status.data?.changes.filter(({ flags }) =>
    axis === "untracked"
      ? flags === "??"
      : axis !== "committed" &&
        ![".", "?"].includes(flags[axis === "staged" ? 0 : 1]),
  );
  const path = changes?.some((c) => c.path === selection) ? selection : "";
  const diff = useData(
    `git:diff:${root}:${axis}:${path}:${base}`,
    () =>
      api.GET("/api/v1/host/git/diff", {
        params: {
          query: {
            root,
            axis,
            path: path || undefined,
            base: base || undefined,
          },
        },
      }),
    !!status.data && (axis === "committed" || !!path),
  );
  const mutate = async (action: Api["GitAction"]) => {
    if (
      action === "discard" &&
      !confirm(t(`Discard changes to ${path}?`, `放弃对 ${path} 的更改？`))
    )
      return;
    await result(
      api.POST("/api/v1/host/git/mutate", {
        body: {
          action,
          root,
          expected_revision: status.data!.revision,
          paths: action === "commit" ? [] : [path],
          confirm: action === "discard",
          message: action === "commit" ? msg : undefined,
        },
      }),
    );
    await refresh("git:");
  };
  return (
    <State query={status}>
      <p>
        {status.data?.branch} · {status.data?.head_oid?.slice(0, 10)}
      </p>
      <div className="row wrap">
        {(["unstaged", "staged", "untracked", "committed"] as const).map(
          (k) => (
            <button
              key={k}
              aria-pressed={axis === k}
              onClick={() => {
                choose(k);
                set("");
              }}
            >
              {t(
                k,
                {
                  unstaged: "未暂存",
                  staged: "已暂存",
                  untracked: "未跟踪",
                  committed: "已提交",
                }[k],
              )}
            </button>
          ),
        )}
      </div>
      {axis === "committed" ? (
        <input
          placeholder={t("Base revision", "基线版本")}
          value={base}
          onChange={(e) => from(e.target.value)}
        />
      ) : (
        <nav>
          {changes?.map((c) => (
            <button
              key={c.path}
              aria-pressed={path === c.path}
              onClick={() => set(c.path)}
            >
              {c.flags} {c.path}
            </button>
          ))}
        </nav>
      )}
      {(path || axis === "committed") && (
        <State query={diff}>
          <pre className="patch">
            {diff.data?.text.split("\n").map((line, i) => (
              <div
                key={i}
                className={
                  line.startsWith("+")
                    ? "add"
                    : line.startsWith("-")
                      ? "remove"
                      : ""
                }
              >
                {line}
              </div>
            ))}
          </pre>
          <button
            onClick={() =>
              quote(
                `${path || root}\n${getSelection()?.toString() || diff.data?.text}`,
              )
            }
          >
            {t("Add to chat", "添加到对话")}
          </button>
        </State>
      )}
      {path && axis !== "committed" && (
        <div className="row">
          <Action run={() => mutate(axis === "staged" ? "unstage" : "stage")}>
            {axis === "staged" ? t("Unstage", "取消暂存") : t("Stage", "暂存")}
          </Action>
          {axis === "unstaged" && (
            <Action run={() => mutate("discard")}>
              {t("Discard", "放弃更改")}
            </Action>
          )}
        </div>
      )}
      {axis === "staged" && (
        <div className="row">
          <input
            placeholder={t("Commit message", "提交说明")}
            value={msg}
            onChange={(e) => type(e.target.value)}
          />
          <Action disabled={!msg} run={() => mutate("commit")}>
            {t("Commit", "提交")}
          </Action>
        </div>
      )}
    </State>
  );
}
