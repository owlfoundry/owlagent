//! Goal state advances at an outer Run boundary, not at each model request.
use crate::{
    http::{ApiResult, Shared, fail, require},
    threads,
};
use anyhow::Result;
use axum::{
    Json,
    extract::{Path, State},
    http::StatusCode as Code,
};
use owlagent_protocol::{
    CancelGoal, EditGoal, GoalEditResult, GoalStatus, GoalView, Thread, ThreadRole,
};
use rusqlite::{Connection, OptionalExtension, params};
use std::{io::Write, path::PathBuf};

pub fn start(objective: Option<String>, limit: Option<u32>) -> Result<GoalView> {
    let objective = objective
        .filter(|text| !text.trim().is_empty())
        .ok_or_else(|| fail(Code::BAD_REQUEST))?;
    let max_iterations = limit.unwrap_or(5);
    require((2..=20).contains(&max_iterations), Code::BAD_REQUEST)?;
    Ok(GoalView {
        prompt_run_id: None,
        objective,
        goal_id: Some(threads::new_id("goal")),
        revision: 1,
        delivered_revision: None,
        diff_baseline: None,
        input_tokens: 0,
        output_tokens: 0,
        iteration: 1,
        max_iterations,
        status: GoalStatus::Running,
        needs_restore_audit: false,
    })
}

pub fn active(goal: &GoalView) -> bool {
    matches!(goal.status, GoalStatus::Running | GoalStatus::Waiting)
}

pub fn carry(thread: &Thread) -> Option<GoalView> {
    let mut goal = thread.goal.clone().filter(active)?;
    goal.status = GoalStatus::Running;
    Some(goal)
}

pub fn next(db: &Connection, thread: &Thread) -> Result<Option<GoalView>> {
    let Some(mut goal) = thread.goal.clone().filter(active) else {
        return Ok(None);
    };
    if thread.role == ThreadRole::Coordinator && threads::active_workers(db, &thread.thread_id)? {
        return Ok(None);
    }
    if !goal.needs_restore_audit && !undelivered_edit(&goal) {
        if goal.iteration >= goal.max_iterations {
            return Ok(None);
        }
        goal.iteration += 1;
    }
    goal.status = GoalStatus::Running;
    Ok(Some(goal))
}

/// The prompt can only advance the exact completed head of its own Goal.
pub fn prompt_head(db: &Connection, thread: &Thread, predecessor: &str) -> Result<bool> {
    waiting_head(db, thread, predecessor, true)
}

pub fn waiting_head(
    db: &Connection,
    thread: &Thread,
    predecessor: &str,
    prompt_owned: bool,
) -> Result<bool> {
    if !thread.goal.as_ref().is_some_and(|goal| {
        goal.prompt_run_id.is_some() == prompt_owned && goal.status == GoalStatus::Waiting
    }) {
        return Ok(false);
    }
    Ok(db.query_row(
        "SELECT EXISTS(SELECT 1 FROM runs WHERE run_id = ?1 AND status='completed' AND ended_at IS NOT NULL
         AND run_id=(SELECT run_id FROM runs WHERE thread_id=?2 AND history_revision=?3 ORDER BY rowid DESC LIMIT 1))",
        params![predecessor, thread.thread_id, thread.history_revision],
        |row| row.get(0),
    )?)
}

/// At the iteration limit a Coordinator still waits for its Workers. Once
/// they settle, close the wait without admitting an unbounded verification turn.
pub fn close_exhausted_wait(db: &Connection, id: &str) -> Result<bool> {
    let run = db
        .query_row(
            "SELECT r.run_id,r.goal_json FROM runs r JOIN threads t USING(thread_id)
             WHERE r.thread_id=? AND r.history_revision=t.history_revision AND r.purpose!='manual_compact' ORDER BY r.rowid DESC LIMIT 1",
            [id],
            |r| Ok((r.get::<_, String>(0)?, r.get::<_, Option<String>>(1)?)),
        )
        .optional()?;
    let Some((run, Some(raw))) = run else {
        return Ok(false);
    };
    let goal: GoalView = serde_json::from_str(&raw)?;
    if goal.status != GoalStatus::Waiting
        || goal.needs_restore_audit
        || undelivered_edit(&goal)
        || goal.iteration < goal.max_iterations
        || threads::active_workers(db, id)?
    {
        return Ok(false);
    }
    Ok(db.execute("UPDATE runs SET goal_json=json_set(goal_json,'$.status','unverified_stop') WHERE run_id=? AND ended_at IS NOT NULL", [run])? == 1)
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Marker {
    Blocked,
    Verified,
}

impl Marker {
    pub fn parse(text: &str) -> Option<Self> {
        match text.trim_end().lines().last()?.trim() {
            "[GOAL_BLOCKED]" => Some(Self::Blocked),
            "[GOAL_VERIFIED]" => Some(Self::Verified),
            _ => None,
        }
    }
}

/// Retain only a possible marker line, independently of the display excerpt.
#[derive(Default)]
pub struct Tail {
    line: String,
    last: Option<Marker>,
    overflow: bool,
}

impl Tail {
    pub fn push(&mut self, chunk: &str) {
        for ch in chunk.chars() {
            if ch == '\n' {
                if self.overflow || !self.line.trim().is_empty() {
                    self.last = (!self.overflow)
                        .then(|| Marker::parse(&self.line))
                        .flatten();
                }
                self.line.clear();
                self.overflow = false;
            } else if !self.overflow && (!self.line.is_empty() || !ch.is_whitespace()) {
                if self.line.len() < 128 {
                    self.line.push(ch);
                } else {
                    self.line.truncate(self.line.trim_end().len());
                    if !ch.is_whitespace() || self.line.len() == 128 {
                        self.overflow = true;
                    }
                }
            }
        }
    }

    pub fn marker(&self) -> Option<Marker> {
        if self.overflow {
            None
        } else if self.line.trim().is_empty() {
            self.last
        } else {
            Marker::parse(&self.line)
        }
    }
}

pub fn settle(
    db: &Connection,
    thread: &str,
    run: &str,
    status: &str,
    marker: Option<Marker>,
) -> Result<()> {
    let raw: Option<String> =
        db.query_row("SELECT goal_json FROM runs WHERE run_id=?", [run], |r| {
            r.get(0)
        })?;
    let Some(raw) = raw else {
        return Ok(());
    };
    let mut goal: GoalView = serde_json::from_str(&raw)?;
    if let Some(goal_id) = &goal.goal_id {
        (goal.input_tokens, goal.output_tokens) = db.query_row("SELECT coalesce(sum(u.input_tokens),0),coalesce(sum(u.output_tokens),0)
            FROM runs r JOIN usage_facts u ON u.writer_run=r.run_id WHERE r.thread_id=?1 AND json_extract(r.goal_json,'$.goal_id')=?2 AND u.kind='chat'",
            params![thread,goal_id],|row| Ok((row.get(0)?,row.get(1)?)))?;
    }
    let marker = marker.filter(|_| goal.delivered_revision == Some(goal.revision));
    goal.status = match status {
        "waiting_approval" => GoalStatus::Waiting,
        "completed" if threads::active_workers(db, thread)? => GoalStatus::Waiting,
        "completed" if marker == Some(Marker::Blocked) => GoalStatus::Blocked,
        "completed" if goal.iteration > 1 && marker == Some(Marker::Verified) => {
            GoalStatus::Verified
        }
        "completed" if goal.iteration < goal.max_iterations || undelivered_edit(&goal) => {
            GoalStatus::Waiting
        }
        _ => GoalStatus::UnverifiedStop,
    };
    db.execute(
        "UPDATE runs SET goal_json=? WHERE run_id=?",
        params![serde_json::to_string(&goal)?, run],
    )?;
    Ok(())
}

fn undelivered_edit(goal: &GoalView) -> bool {
    goal.revision > 1 && goal.delivered_revision != Some(goal.revision)
}

fn latest(db: &Connection, thread: &Thread) -> Result<Option<(String, GoalView)>> {
    let head: Option<(String, Option<String>)> = db
        .query_row(
            "SELECT run_id,goal_json FROM runs WHERE thread_id=?1 AND history_revision=?2
        AND purpose!='manual_compact' ORDER BY writer_epoch DESC LIMIT 1",
            params![thread.thread_id, thread.history_revision],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    head.and_then(|(run, raw)| raw.map(|raw| (run, raw)))
        .map(|(run, raw)| Ok::<_, anyhow::Error>((run, serde_json::from_str(&raw)?)))
        .transpose()
}

fn update(db: &Connection, run: &str, goal: &GoalView) -> Result<()> {
    db.execute(
        "UPDATE runs SET goal_json=?1 WHERE run_id=?2",
        params![serde_json::to_string(goal)?, run],
    )?;
    Ok(())
}

pub(crate) async fn edit(
    State(app): State<Shared>,
    Path(id): Path<String>,
    Json(input): Json<EditGoal>,
) -> ApiResult<(Code, Json<GoalEditResult>)> {
    require(
        !input.objective.trim().is_empty() && input.objective.len() <= 64 * 1024,
        Code::UNPROCESSABLE_ENTITY,
    )?;
    let gate = app.thread_bus.lock(&id).await;
    let key = id.clone();
    let state = app.clone();
    let outcome = app.db.write(move |db| {
        let thread = threads::find_visible(db,&key)?;
        let conflict = |goal, code: &str| GoalEditResult {goal,code:Some(code.into()),notified:false};
        let Some((run,mut goal)) = latest(db,&thread)? else { return Ok(conflict(None,"goal_unavailable")); };
        if thread.archived || state.thread_bus.closing(&key) || !active(&goal) || goal.prompt_run_id.is_some() {
            return Ok(conflict(Some(goal),"goal_unavailable"));
        }
        if goal.goal_id.as_deref()!=Some(&input.expected_goal_id) || input.expected_revision.is_some_and(|r| r!=goal.revision) {
            return Ok(conflict(Some(goal),"goal_revision_conflict"));
        }
        if goal.objective == input.objective {
            return Ok(GoalEditResult {goal:Some(goal),code:None,notified:false});
        }
        goal.revision = goal.revision.checked_add(1).ok_or_else(||fail(Code::CONFLICT))?;
        goal.objective = input.objective;
        let notify = input.notify.unwrap_or(true) && thread.role == ThreadRole::Coordinator && goal.status == GoalStatus::Waiting;
        update(db,&run,&goal)?;
        if notify { crate::thread_bus::insert(db,&key,None,"task","The owner updated the active Goal objective. Review the new revision before continuing.")?; }
        Ok(GoalEditResult {goal:Some(goal), code:None,notified:notify})
    }).await?;
    drop(gate);
    if outcome.code.is_some() {
        return Ok((Code::CONFLICT, Json(outcome)));
    }
    app.hub.invalidate("thread", &id);
    if let Some(goal) = &outcome.goal {
        let _ = project(&app, &id, goal).await;
    }
    if outcome.notified {
        let state = app.clone();
        app.tasks.spawn(async move {
            if let Err(error) = crate::thread_bus::ThreadBus::drain(&state, &id, true).await {
                eprintln!("owlagent: Goal notification pending: {error}");
            }
        });
    }
    Ok((Code::OK, Json(outcome)))
}

pub(crate) async fn cancel(
    State(app): State<Shared>,
    Path(id): Path<String>,
    Json(input): Json<CancelGoal>,
) -> ApiResult<Json<GoalView>> {
    let _gate = app.thread_bus.lock(&id).await;
    let key = id.clone();
    let goal = app
        .db
        .write(move |db| {
            let thread = threads::find_visible(db, &key)?;
            let (run, mut goal) = latest(db, &thread)?.ok_or_else(|| fail(Code::CONFLICT))?;
            require(
                !thread.archived
                    && goal.prompt_run_id.is_none()
                    && goal.status == GoalStatus::Waiting
                    && thread.selected_cut_id.as_deref().unwrap_or(&run)
                        == input.expected_continuation_id,
                Code::CONFLICT,
            )?;
            threads::idle(db, &key)?;
            goal.status = GoalStatus::UnverifiedStop;
            update(db, &run, &goal)?;
            Ok(goal)
        })
        .await?;
    app.hub.invalidate("thread", &id);
    Ok(Json(goal))
}

// Stage and sync outside SQLite. The writer publishes only the matching committed
// snapshot and serializes the final rename with any subsequent objective edits.
async fn project(app: &Shared, thread: &str, goal: &GoalView) -> Result<Option<PathBuf>> {
    if goal.goal_id.is_none() {
        return Ok(None);
    }
    let key = thread.to_owned();
    let parent = app.root.join("threads").join(thread).join("attachments");
    let objective = goal.objective.clone();
    let path = parent.join("goal.md");
    let existing = path.clone();
    let staged = tokio::task::spawn_blocking(move || -> Result<_> {
        if std::fs::read(&existing).is_ok_and(|bytes| bytes == objective.as_bytes()) {
            return Ok(None);
        }
        std::fs::create_dir_all(&parent)?;
        let mut staged = tempfile::NamedTempFile::new_in(parent)?;
        staged.write_all(objective.as_bytes())?;
        staged.as_file().sync_all()?;
        Ok(Some(staged))
    })
    .await??;
    let expected = goal.clone();
    let destination = path.clone();
    let (tx, rx) = tokio::sync::oneshot::channel();
    app.db
        .publish(
            move |db| {
                let thread = threads::find(db, &key)?;
                Ok(thread.goal.is_some_and(|goal| {
                    goal.goal_id == expected.goal_id
                        && goal.revision == expected.revision
                        && goal.objective == expected.objective
                }))
            },
            move |matches| {
                let ready =
                    *matches && staged.is_none_or(|file| file.persist(&destination).is_ok());
                let _ = tx.send(ready);
            },
        )
        .await?;
    Ok(rx.await?.then_some(path))
}

/// The goal snapshot sent with one generation, independent of later owner edits.
pub(crate) type PendingDelivery = std::sync::Arc<std::sync::Mutex<Option<GoalView>>>;

pub(crate) struct Guidance {
    pub text: String,
    pub offered: GoalView,
}

pub(crate) async fn offer(
    app: &Shared,
    thread: &str,
    run: &str,
    readable: bool,
) -> Result<Option<Guidance>> {
    let reader_run = run.to_owned();
    let goal: Option<GoalView> = app
        .db
        .read(move |db| {
            let raw: Option<String> = db.query_row(
                "SELECT goal_json FROM runs WHERE run_id=? AND ended_at IS NULL",
                [reader_run],
                |row| row.get(0),
            )?;
            Ok(raw.map(|raw| serde_json::from_str(&raw)).transpose()?)
        })
        .await?;
    let Some(goal) = goal.filter(active) else {
        return Ok(None);
    };
    let path = project(app, thread, &goal)
        .await
        .unwrap_or_default()
        .filter(|_| readable);
    Ok(Some(Guidance {
        text: instruction(&goal, path.as_deref()),
        offered: goal,
    }))
}

pub(crate) fn record_delivery(db: &Connection, run: &str, offered: GoalView) -> Result<()> {
    let raw: Option<String> = db
        .query_row(
            "SELECT goal_json FROM runs WHERE run_id=? AND ended_at IS NULL",
            [run],
            |row| row.get(0),
        )
        .optional()?
        .flatten();
    let Some(raw) = raw else {
        return Ok(());
    };
    let mut current: GoalView = serde_json::from_str(&raw)?;
    if current.goal_id != offered.goal_id || !active(&current) {
        return Ok(());
    }
    current.delivered_revision = Some(offered.revision);
    current.diff_baseline = Some(offered.objective);
    if offered.needs_restore_audit && current.revision == offered.revision {
        current.needs_restore_audit = false;
    }
    update(db, run, &current)
}

/// Roll delivery and accounting back to the selected boundary, keeping the owner's later edit.
pub(crate) fn restore_goal_boundaries(db: &Connection) -> Result<()> {
    let rows = db.prepare("SELECT run_id,goal_boundary_json,goal_json FROM runs
        WHERE ended_at IS NULL AND status IN ('running','preparing') AND goal_boundary_json IS NOT NULL AND goal_json IS NOT NULL")?
        .query_map([], |row| Ok((row.get::<_, String>(0)?,row.get::<_, String>(1)?,row.get::<_, String>(2)?)))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for (run, boundary, current) in rows {
        let mut boundary: GoalView = serde_json::from_str(&boundary)?;
        let current: GoalView = serde_json::from_str(&current)?;
        if boundary.goal_id != current.goal_id || !active(&current) {
            continue;
        }
        if current.revision > boundary.revision {
            boundary.revision = current.revision;
            boundary.objective = current.objective;
        }
        update(db, &run, &boundary)?;
    }
    Ok(())
}

fn instruction(goal: &GoalView, path: Option<&std::path::Path>) -> String {
    let audit = if goal.needs_restore_audit {
        " Audit saved history and retained work before repeating any action."
    } else {
        ""
    };
    let objective = serde_json::to_string(&goal.objective).expect("serialize string");
    let mut body = if let Some(path) = path {
        if goal.objective.len() > 4096 || goal.needs_restore_audit {
            format!("Read the current objective in {}.", path.display())
        } else {
            format!(
                "Work toward this objective: {objective}. The Goal document is {}.",
                path.display()
            )
        }
    } else {
        format!("Work toward this objective: {objective}")
    };
    if undelivered_edit(goal)
        && !goal.needs_restore_audit
        && let Some(baseline) = &goal.diff_baseline
        && let Some(delta) = delta(baseline, &goal.objective)
    {
        body = format!(
            "<goal-updated revision=\"{}\">\n{delta}\n{}</goal-updated>",
            goal.revision,
            path.map_or_else(String::new, |p| format!(
                "Full objective: {}.\n",
                p.display()
            ))
        );
    }
    format!(
        "<goal iteration=\"{}\" max_iterations=\"{}\" revision=\"{}\">\n{body}\nOn a verification turn, check the objective against concrete evidence; end with [GOAL_VERIFIED] only when verified. End with [GOAL_BLOCKED] only for a real blocker you cannot resolve. If managed workers are still active, let them settle before verifying.{audit}\n</goal>",
        goal.iteration, goal.max_iterations, goal.revision
    )
}

fn delta(before: &str, after: &str) -> Option<String> {
    let a: Vec<_> = before.lines().collect();
    let b: Vec<_> = after.lines().collect();
    let first = a.iter().zip(&b).take_while(|(x, y)| x == y).count();
    let last = a[first..]
        .iter()
        .rev()
        .zip(b[first..].iter().rev())
        .take_while(|(x, y)| x == y)
        .count();
    let (a, b) = (&a[first..a.len() - last], &b[first..b.len() - last]);
    let diff = format!(
        "@@ line {} @@\n-{}\n+{}",
        first + 1,
        a.join("\n-"),
        b.join("\n+")
    );
    (!a.is_empty() || !b.is_empty())
        .then_some(diff)
        .filter(|diff| diff.len() < after.len())
}

#[test]
fn split_goal_marker_is_read_after_the_display_excerpt() {
    let mut tail = Tail::default();
    tail.push(&"x".repeat(16_000));
    tail.push("\n [GOAL_");
    tail.push("VERIFIED] \n\n");
    assert!(tail.marker() == Some(Marker::Verified));
    tail.push("another line");
    assert!(tail.marker().is_none());
}
