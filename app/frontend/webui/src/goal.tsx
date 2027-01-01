import { Dialog } from "@base-ui/react/dialog";
import { useEffect, useState } from "react";
import { api, refresh } from "./transport/owner";
import { idPath, result } from "./transport/wire";
import type { Api } from "./transport/wire";
import { Action, statusLabel, useLanguage } from "./ui";

export default function GoalDrawer({
  thread,
  goal,
  close,
  continuation,
}: {
  thread: Api["Thread"];
  goal: Api["GoalView"];
  close: () => void;
  continuation?: string | null;
}) {
  const t = useLanguage();
  const [baseline, setBaseline] = useState(goal);
  const [objective, setObjective] = useState(goal.objective);
  const [conflict, setConflict] = useState<Api["GoalEditResult"]>();
  const params = idPath(thread.thread_id);
  const editable =
    !thread.archived &&
    !goal.prompt_run_id &&
    !!baseline.goal_id &&
    (goal.status === "running" || goal.status === "waiting");
  const waiting = goal.status === "waiting" && !goal.prompt_run_id;
  const notify = waiting && thread.role === "coordinator";
  const dirty = objective !== baseline.objective;
  const canSave = dirty && !!objective.trim() && !conflict;
  useEffect(() => {
    if (!dirty && !conflict && (goal.revision ?? 1) > (baseline.revision ?? 1)) {
      setBaseline(goal);
      setObjective(goal.objective);
    }
  }, [baseline.revision, conflict, dirty, goal]);
  const save = async (notify: boolean) => {
    if (!baseline.goal_id) return;
    const update = await api.PATCH("/api/v1/threads/{id}/goal", {
      params,
      body: {
        objective,
        expected_goal_id: baseline.goal_id,
        expected_revision: baseline.revision,
        notify,
      },
    });
    if (update.response.status === 409) {
      setConflict(update.error);
      await refresh("thread");
      return;
    }
    const saved = await result(Promise.resolve(update));
    if (saved.goal) {
      setBaseline(saved.goal);
      setObjective(saved.goal.objective);
    }
    setConflict(undefined);
    await refresh("thread", "runs");
  };
  return (
    <Dialog.Root
      open
      onOpenChange={(open) => {
        if (!open) close();
      }}
    >
      <Dialog.Portal>
        <Dialog.Backdrop className="shade" />
        <Dialog.Popup className="dialog chat-drawer">
          <header className="row">
            <Dialog.Title>{t("Goal", "目标")}</Dialog.Title>
            <span className="spacer" />
            <Dialog.Close className="button">{t("Close", "关闭")}</Dialog.Close>
          </header>
          <Dialog.Description>
            {t("Host outcome", "宿主判定")} · {statusLabel(goal.status, t)}
          </Dialog.Description>
          <dl>
            <dt>{t("Goal ID", "目标 ID")}</dt>
            <dd>{baseline.goal_id || "—"}</dd>
            <dt>{t("Revision", "修订版本")}</dt>
            <dd>{baseline.revision ?? 1}</dd>
            <dt>{t("Turns", "轮次")}</dt>
            <dd>
              {goal.iteration}/{goal.max_iterations}
            </dd>
            <dt>{t("Input / output tokens", "输入 / 输出令牌")}</dt>
            <dd>
              {goal.input_tokens ?? 0} / {goal.output_tokens ?? 0}
            </dd>
          </dl>
          <label>
            {t("Objective", "目标内容")}
            <textarea
              value={objective}
              readOnly={!editable}
              onChange={(e) => setObjective(e.target.value)}
              rows={7}
            />
          </label>
          {conflict && (
            <section role="alert">
              <p>
                {conflict.code === "goal_revision_conflict"
                  ? t(
                      "The Goal changed since you opened it.",
                      "该目标已被更新。",
                    )
                  : t(
                      "This Goal can no longer be edited.",
                      "该目标已不可编辑。",
                    )}
              </p>
              {conflict.goal && (
                <>
                  <p className="side-excerpt">{conflict.goal.objective}</p>
                  <div className="row wrap">
                    <button
                      onClick={() => {
                        setBaseline(conflict.goal!);
                        setObjective(conflict.goal!.objective);
                        setConflict(undefined);
                      }}
                    >
                      {t("Load latest", "载入最新版")}
                    </button>
                    {conflict.goal.goal_id === baseline.goal_id && (
                      <button
                        onClick={() => {
                          setBaseline(conflict.goal!);
                          setConflict(undefined);
                        }}
                      >
                        {t("Keep my draft", "保留我的草稿")}
                      </button>
                    )}
                  </div>
                </>
              )}
            </section>
          )}
          <div className="row wrap">
            {waiting && continuation && !thread.archived && (
              <Action
                run={async () => {
                  await result(
                    api.POST("/api/v1/threads/{id}/cancel-goal", {
                      params,
                      body: { expected_continuation_id: continuation },
                    }),
                  );
                  await refresh("thread", "runs");
                }}
              >
                {t("End Goal", "结束目标")}
              </Action>
            )}
            <span className="spacer" />
            {editable && (
              <Action
                className={notify ? undefined : "primary"}
                disabled={!canSave}
                run={() => save(false)}
              >
                {t("Save", "保存")}
              </Action>
            )}
            {editable && notify && (
              <Action
                className="primary"
                disabled={!canSave}
                run={() => save(true)}
              >
                {t("Save & notify", "保存并通知")}
              </Action>
            )}
          </div>
        </Dialog.Popup>
      </Dialog.Portal>
    </Dialog.Root>
  );
}
