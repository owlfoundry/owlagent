import type { Api } from "./transport/wire";
import { Action, statusLabel, useLanguage } from "./ui";

const modes: Record<Api["RunMode"], [string, string]> = {
  normal: ["Normal", "普通"],
  goal: ["Goal", "目标"],
  worktree: ["Worktree", "工作树"],
};

export type RestorePrompt = (pending: Api["PendingPrompt"]) => boolean;

export function PendingPromptCard({
  prompt,
  restore,
  retry,
}: {
  prompt: Api["PendingPrompt"];
  restore: RestorePrompt;
  retry?: () => Promise<unknown>;
}) {
  const t = useLanguage();
  if (
    ["preparing", "running", "waiting_approval", "provider_suspended"].includes(
      prompt.status,
    )
  )
    return null;
  const attachments = prompt.parts.filter(
    (part) => typeof part !== "string",
  ).length;
  return (
    <section
      className="pending-prompt"
      aria-label={t("Pending prompt recovery", "恢复待处理提示词")}
    >
      <strong>{t("Recover unsaved prompt", "恢复未写入历史的提示词")}</strong>
      <small>
        {statusLabel(prompt.status, t)} · {t(...modes[prompt.mode])}
        {attachments > 0 && ` · ${attachments} ${t("attachments", "个附件")}`}
      </small>
      <div className="row">
        <Action run={async () => restore(prompt)}>
          {t("Restore to composer", "恢复到输入框")}
        </Action>
        {prompt.can_retry && retry && (
          <Action run={retry}>{t("Retry", "重试")}</Action>
        )}
      </div>
    </section>
  );
}
