//! Goal state advances at an outer Run boundary, not at each model request.
use crate::{
    http::{fail, require},
    threads,
};
use anyhow::Result;
use axum::http::StatusCode as Code;
use owlagent_protocol::{GoalStatus, GoalView, Thread, ThreadRole};
use rusqlite::{Connection, OptionalExtension, params};

pub fn start(objective: Option<String>, limit: Option<u32>) -> Result<GoalView> {
    let objective = objective
        .filter(|text| !text.trim().is_empty())
        .ok_or_else(|| fail(Code::BAD_REQUEST))?;
    let max_iterations = limit.unwrap_or(5);
    require((2..=20).contains(&max_iterations), Code::BAD_REQUEST)?;
    Ok(GoalView {
        prompt_run_id: None,
        objective,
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
    if !goal.needs_restore_audit {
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
    goal.needs_restore_audit = false;
    goal.status = match status {
        "waiting_approval" => GoalStatus::Waiting,
        "completed" if threads::active_workers(db, thread)? => GoalStatus::Waiting,
        "completed" if marker == Some(Marker::Blocked) => GoalStatus::Blocked,
        "completed" if goal.iteration > 1 && marker == Some(Marker::Verified) => {
            GoalStatus::Verified
        }
        "completed" if goal.iteration < goal.max_iterations => GoalStatus::Waiting,
        _ => GoalStatus::UnverifiedStop,
    };
    db.execute(
        "UPDATE runs SET goal_json=? WHERE run_id=?",
        params![serde_json::to_string(&goal)?, run],
    )?;
    Ok(())
}

pub fn instruction(goal: &GoalView) -> String {
    let audit = if goal.needs_restore_audit {
        " Audit saved history and retained work before repeating any action."
    } else {
        ""
    };
    format!(
        "<goal iteration=\"{}\" max_iterations=\"{}\">\nWork toward this objective: {}\nOn a verification turn, check the objective against concrete evidence; end with [GOAL_VERIFIED] only when verified. End with [GOAL_BLOCKED] only for a real blocker you cannot resolve. If managed workers are still active, let them settle before verifying.{audit}\n</goal>",
        goal.iteration,
        goal.max_iterations,
        serde_json::to_string(&goal.objective).expect("serialize string")
    )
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
