//! Durable occurrence claims and the daemon's event-driven schedule driver.
mod capability;
mod cron;
pub(crate) use capability::{
    Caller, ScheduleCapability, eligible, execute as tool_call, specs as tool_specs,
};
mod routes;
pub(crate) use routes::routes;

use crate::{
    http::{Shared, fail, require},
    threads,
};
use anyhow::Result;
use axum::http::StatusCode as Code;
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use owlagent_protocol::{
    CreateThread, Run, Steer, SteerMode, SteeringOutcome, SteeringReceipt,
    automation::{
        Schedule, ScheduleInput, ScheduleListQuery, ScheduleOccurrence, SchedulePage, ScheduleRule,
        ScheduleRunPage, ScheduleRunQuery, ScheduleSummary, ScheduleTarget,
    },
};
use rusqlite::{Connection, OptionalExtension, Row, params};
use std::{collections::BTreeSet, sync::Mutex, time::Duration};

pub(crate) fn timestamp() -> i64 {
    time::OffsetDateTime::now_utc().unix_timestamp()
}

#[derive(Clone)]
pub(crate) struct Origin {
    pub schedule: String,
    pub occurrence: String,
    pub name: String,
}

const FIELDS: &str = "schedule_id,version,name,prompt,target_mode,target_thread_id,target_project_id,rule_json,enabled,expires_at,max_runs,max_lateness_seconds,next_at,run_count,created_by_thread_id,paused_reason,target_agent_id,target_model_id";
const OCC_FIELDS: &str =
    "occurrence_id,schedule_id,scheduled_at,status,outcome,thread_id,run_id,unread";
const SCHEDULE_LIMIT: u32 = 50;

const PAGE_BYTES: usize = 24 * 1024;

fn summary_fields() -> String {
    // Optional target overrides are hints here. Keep exceptional IDs in detail
    // rather than emitting an invalid truncated ID or blocking cursor progress.
    FIELDS
        .replace(",prompt,", ",substr(prompt,1,256),")
        .replace(
            "target_project_id",
            "CASE WHEN length(CAST(target_project_id AS BLOB))<=256 THEN target_project_id END",
        )
        .replace(
            "target_agent_id",
            "CASE WHEN length(CAST(target_agent_id AS BLOB))<=256 THEN target_agent_id END",
        )
        .replace(
            "target_model_id",
            "CASE WHEN length(CAST(target_model_id AS BLOB))<=256 THEN target_model_id END",
        )
}

fn summary(item: Schedule) -> ScheduleSummary {
    let input = item.schedule;
    ScheduleSummary {
        schedule_id: item.schedule_id,
        version: item.version,
        name: input.name.trim().to_owned(),
        enabled: input.enabled,
        rule: input.rule,
        target: input.target,
        next_run_at: item.next_at,
        prompt_preview: input.prompt[..input.prompt.floor_char_boundary(256)].to_owned(),
    }
}

pub(crate) const OWNER_PAGE_RANGES: [&str; 3] = [
    "enabled=?1 AND created_at=?2 AND schedule_id>?3",
    "enabled=?1 AND created_at<?2",
    "enabled=0",
];

pub(crate) fn owner_page_sql(range: &str) -> String {
    let fields = summary_fields();
    format!(
        "SELECT {fields},created_at FROM schedules WHERE delete_requested_at IS NULL AND {range}
        ORDER BY enabled DESC,created_at DESC,schedule_id ASC LIMIT ?4"
    )
}

fn owner_page(db: &Connection, query: &ScheduleListQuery) -> Result<SchedulePage> {
    let limit = query.limit.unwrap_or(20);
    require((1..=50).contains(&limit), Code::BAD_REQUEST)?;
    let (enabled, created, id) = if let Some(cursor) = &query.cursor {
        require(cursor.len() <= 160, Code::BAD_REQUEST)?;
        let raw = URL_SAFE_NO_PAD
            .decode(cursor)
            .map_err(|_| fail(Code::BAD_REQUEST))?;
        serde_json::from_slice::<(bool, i64, String)>(&raw).map_err(|_| fail(Code::BAD_REQUEST))?
    } else {
        (true, i64::MAX, String::new())
    };
    let mut schedules = Vec::new();
    let mut last = None;
    let mut bytes = 256;
    // These disjoint ranges follow the mixed-direction index order. Let SQLite
    // seek each range rather than filtering a scan over earlier pages.
    for range in &OWNER_PAGE_RANGES[..2 + usize::from(enabled)] {
        let mut statement = db.prepare_cached(&owner_page_sql(range))?;
        let remaining = limit as usize + 1 - schedules.len();
        let mut rows = statement.query(params![enabled, created, id, remaining])?;
        while let Some(record) = rows.next()? {
            let item = summary(row(record)?);
            bytes += serde_json::to_vec(&item)?.len() + 1;
            if schedules.len() == limit as usize || bytes > PAGE_BYTES {
                require(last.is_some(), Code::UNPROCESSABLE_ENTITY)?;
                return Ok(SchedulePage {
                    schedules,
                    next_cursor: last,
                });
            }
            last = Some(URL_SAFE_NO_PAD.encode(serde_json::to_vec(&(
                item.enabled,
                record.get::<_, i64>(18)?,
                &item.schedule_id,
            ))?));
            schedules.push(item);
        }
    }
    Ok(SchedulePage {
        schedules,
        next_cursor: None,
    })
}

fn decode_error(index: usize, e: serde_json::Error) -> rusqlite::Error {
    rusqlite::Error::FromSqlConversionFailure(index, rusqlite::types::Type::Text, Box::new(e))
}
fn row(r: &Row<'_>) -> rusqlite::Result<Schedule> {
    let target = if r.get::<_, String>(4)? == "thread" {
        ScheduleTarget::Thread {
            thread_id: r.get(5)?,
        }
    } else {
        ScheduleTarget::NewThread {
            project_id: r.get(6)?,
            agent_id: r.get(16)?,
            model_id: r.get(17)?,
        }
    };
    Ok(Schedule {
        schedule_id: r.get(0)?,
        version: r.get(1)?,
        schedule: ScheduleInput {
            name: r.get(2)?,
            prompt: r.get(3)?,
            target,
            rule: serde_json::from_str(&r.get::<_, String>(7)?).map_err(|e| decode_error(7, e))?,
            enabled: r.get(8)?,
            expires_at: r.get(9)?,
            max_runs: r.get(10)?,
            max_lateness_seconds: r.get(11)?,
        },
        next_at: r.get(12)?,
        run_count: r.get(13)?,
        created_by_thread_id: r.get(14)?,
        paused_reason: r.get(15)?,
    })
}
fn occurrence_row(r: &Row<'_>) -> rusqlite::Result<ScheduleOccurrence> {
    Ok(ScheduleOccurrence {
        occurrence_id: r.get(0)?,
        schedule_id: r.get(1)?,
        scheduled_at: r.get(2)?,
        status: serde_json::from_value(serde_json::Value::String(r.get(3)?))
            .map_err(|e| decode_error(3, e))?,
        outcome: r.get(4)?,
        thread_id: r.get(5)?,
        run_id: r.get(6)?,
        unread: r.get(7)?,
    })
}
fn find(db: &Connection, id: &str) -> Result<Schedule> {
    db.query_row(
        &format!(
            "SELECT {FIELDS} FROM schedules WHERE schedule_id=? AND delete_requested_at IS NULL"
        ),
        [id],
        row,
    )
    .optional()?
    .ok_or_else(|| fail(Code::NOT_FOUND))
}
fn occurrence(db: &Connection, id: &str, occ: &str) -> Result<ScheduleOccurrence> {
    db.query_row(
        &format!("SELECT {OCC_FIELDS} FROM schedule_runs WHERE schedule_id=? AND occurrence_id=?"),
        [id, occ],
        occurrence_row,
    )
    .optional()?
    .ok_or_else(|| fail(Code::NOT_FOUND))
}

fn occurrence_page(db: &Connection, id: &str, query: &ScheduleRunQuery) -> Result<ScheduleRunPage> {
    find(db, id)?;
    let limit = query.limit.unwrap_or(20);
    require((1..=100).contains(&limit), Code::BAD_REQUEST)?;
    let (before, occurrence) = query
        .cursor
        .as_deref()
        .map(|cursor| {
            require(cursor.len() <= 180, Code::BAD_REQUEST)?;
            let bytes = URL_SAFE_NO_PAD
                .decode(cursor)
                .map_err(|_| fail(Code::BAD_REQUEST))?;
            let (schedule, time, occurrence): (String, i64, String) =
                serde_json::from_slice(&bytes).map_err(|_| fail(Code::BAD_REQUEST))?;
            require(schedule == id, Code::BAD_REQUEST)?;
            Ok::<_, anyhow::Error>((time, occurrence))
        })
        .transpose()?
        .unzip();
    let mut items = db.prepare_cached(&format!("SELECT {OCC_FIELDS} FROM schedule_runs WHERE schedule_id=?1
        AND (?2 IS NULL OR (scheduled_at,occurrence_id)<(?2,?3)) ORDER BY scheduled_at DESC,occurrence_id DESC LIMIT ?4"))?
        .query_map(params![id,before,occurrence,limit+1],occurrence_row)?.collect::<rusqlite::Result<Vec<_>>>()?;
    let next_cursor = if items.len() > limit as usize {
        items.pop();
        items.last().map(|item| {
            URL_SAFE_NO_PAD
                .encode(serde_json::json!([id, item.scheduled_at, item.occurrence_id]).to_string())
        })
    } else {
        None
    };
    Ok(ScheduleRunPage { items, next_cursor })
}

fn next(rule: &ScheduleRule, after: i64) -> Result<Option<i64>> {
    require(
        jiff::Timestamp::from_second(after).is_ok(),
        Code::BAD_REQUEST,
    )?;
    match rule {
        ScheduleRule::Cron {
            expression,
            timezone,
        } => cron::Cron::parse(expression, timezone)
            .and_then(|cron| cron.next(after))
            .map_err(|_| fail(Code::UNPROCESSABLE_ENTITY)),
        ScheduleRule::Interval { seconds } => {
            require(*seconds >= 60, Code::UNPROCESSABLE_ENTITY)?;
            Ok(after.checked_add(i64::from(*seconds)))
        }
        ScheduleRule::Once { at } => {
            require(
                jiff::Timestamp::from_second(*at).is_ok(),
                Code::UNPROCESSABLE_ENTITY,
            )?;
            Ok((*at > after).then_some(*at))
        }
    }
}

fn write_limits(db: &Connection, id: &str, target: Option<&str>) -> Result<()> {
    let (total, attached): (u32, u32) = db.query_row(
        "SELECT count(*),count(CASE WHEN coalesce(target_thread_id,created_by_thread_id)=?1 THEN 1 END)
        FROM schedules WHERE enabled=1 AND schedule_id!=?2", params![target,id], |r| Ok((r.get(0)?,r.get(1)?)))?;
    require(total < SCHEDULE_LIMIT && attached < 10, Code::CONFLICT)
}

#[expect(
    clippy::too_many_lines,
    reason = "keep schedule target authority, versions and write limits in one transaction"
)]
async fn put(
    app: &Shared,
    id: String,
    version: Option<u64>,
    input: ScheduleInput,
    creator: Option<capability::Caller>,
) -> Result<Schedule> {
    require(
        (1..=160).contains(&input.name.trim().len())
            && (1..=64 * 1024).contains(&input.prompt.trim().len())
            && input.max_runs != Some(0),
        Code::UNPROCESSABLE_ENTITY,
    )?;
    let now = timestamp();
    let next_at = next(&input.rule, now)?;
    require(
        !input.enabled || (next_at.is_some() && input.expires_at.is_none_or(|t| t > now)),
        Code::UNPROCESSABLE_ENTITY,
    )?;
    let kind = match input.rule {
        ScheduleRule::Cron { .. } => "cron",
        ScheduleRule::Interval { .. } => "interval",
        ScheduleRule::Once { .. } => "once",
    };
    let (mode, target, project, agent, model) = match &input.target {
        ScheduleTarget::Thread { thread_id } => {
            ("thread", Some(thread_id.as_str()), None, None, None)
        }
        ScheduleTarget::NewThread {
            project_id,
            agent_id,
            model_id,
        } => (
            "new_thread",
            None,
            project_id.as_deref(),
            agent_id.as_deref(),
            model_id.as_deref(),
        ),
    };
    let config = app.config.borrow().clone();
    let root = &config.resolved.root;
    let project_config = project
        .map(|id| root.projects.get(id).ok_or_else(|| fail(Code::NOT_FOUND)))
        .transpose()?;
    if mode == "new_thread" {
        let agent = agent
            .or_else(|| project_config.and_then(|p| p.agent.as_deref()))
            .unwrap_or(&root.defaults.agent);
        let runtime = root
            .agents
            .get(agent)
            .ok_or_else(|| fail(Code::UNPROCESSABLE_ENTITY))?
            .runtime();
        require(
            model.is_none_or(|id| {
                runtime == owlagent_protocol::AgentRuntime::Native && root.route(id).is_ok()
            }),
            Code::UNPROCESSABLE_ENTITY,
        )?;
    }
    let (target, project, agent, model) = (
        target.map(str::to_owned),
        project.map(str::to_owned),
        agent.map(str::to_owned),
        model.map(str::to_owned),
    );
    let state = app.clone();
    let notify = app.clone();
    app.db.publish(move |tx| {
        if let Some(caller) = &creator { caller.authorize(tx)?; }
        let prior = version.map(|_| find(tx, &id)).transpose()?;
        if let Some(prior) = &prior {
            if Some(prior.version) != version {
                return Err(crate::http::ApiError(Code::CONFLICT, Some("schedule_version_conflict")).into());
            }
            if matches!(prior.schedule.target, ScheduleTarget::Thread {..}) != (mode == "thread") {
                return Err(crate::http::ApiError(Code::CONFLICT, Some("schedule_target_mode_immutable")).into());
            }
        }
        if creator.is_some() && matches!(input.rule, ScheduleRule::Interval { .. })
            && input.max_runs.is_none() && input.expires_at.is_none()
            && (input.enabled || prior.as_ref().is_none_or(|p| p.schedule.rule != input.rule)) {
            return Err(fail(Code::UNPROCESSABLE_ENTITY));
        }
        let actor = creator.as_ref().map(|caller| caller.thread.as_str());
        if let Some(thread) = &target {
            if thread == crate::bot::ID {
                require(state.config.borrow().resolved.root.webui.bot.enabled && threads::find(tx, thread).is_ok(), Code::NOT_FOUND)?;
            } else if creator.is_some() {
                require(eligible(tx, thread)?, Code::FORBIDDEN)?;
            } else {
                threads::require_root(tx,thread)?;
                require(!input.enabled || !threads::find(tx,thread)?.archived, Code::CONFLICT)?;
            }
        }
        let rule = serde_json::to_string(&input.rule)?;
        if let Some(prior) = prior {
            if input.enabled { write_limits(tx,&id,target.as_deref().or(prior.created_by_thread_id.as_deref()))?; }
            require(!input.enabled || input.max_runs.is_none_or(|n| n > prior.run_count), Code::CONFLICT)?;
            tx.execute("UPDATE schedules SET name=?2,prompt=?3,target_mode=?4,target_thread_id=?5,target_project_id=?6,
                rule_kind=?7,rule_json=?8,enabled=?9,next_at=?10,expires_at=?11,max_runs=?12,max_lateness_seconds=?13,
                version=version+1,paused_reason=NULL,updated_at=?14,target_agent_id=?15,target_model_id=?16 WHERE schedule_id=?1",
                params![id,input.name,input.prompt,mode,target,project,kind,rule,input.enabled,next_at,input.expires_at,input.max_runs,input.max_lateness_seconds,now,agent,model])?;
        } else {
            if input.enabled { write_limits(tx,&id,target.as_deref().or(actor))?; }
            tx.execute("INSERT INTO schedules(schedule_id,name,prompt,target_mode,target_thread_id,target_project_id,
                rule_kind,rule_json,enabled,next_at,expires_at,max_runs,max_lateness_seconds,created_at,updated_at,created_by_thread_id,target_agent_id,target_model_id)
                VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?14,?15,?16,?17)",
                params![id,input.name,input.prompt,mode,target,project,kind,rule,input.enabled,next_at,input.expires_at,input.max_runs,input.max_lateness_seconds,now,actor,agent,model])?;
        }
        find(tx,&id)
    }, move |schedule| changed(&notify,&schedule.schedule_id)).await
}

pub(crate) fn pause_on_archive(db: &Connection, thread: &str) -> Result<()> {
    db.execute("UPDATE schedules SET enabled=0,version=version+1,paused_reason='target_archived',updated_at=?2
        WHERE target_thread_id=?1 AND enabled=1", params![thread,timestamp()])?;
    Ok(())
}
/// Deleting an owning Thread cascades through its schedules. An occurrence
/// outside the deletion family (or still resolving its target) must survive.
pub(crate) fn blocks_family_delete(db: &Connection, ids: &[String]) -> Result<bool> {
    let members = serde_json::to_string(ids)?;
    Ok(db.prepare_cached("WITH members AS (SELECT value AS id FROM json_each(?1))
        SELECT EXISTS(SELECT 1 FROM schedule_runs o WHERE o.ended_at IS NULL
          AND o.schedule_id IN (
            SELECT schedule_id FROM schedules WHERE target_thread_id IN (SELECT id FROM members)
            UNION SELECT schedule_id FROM schedules WHERE created_by_thread_id IN (SELECT id FROM members)
          ) AND (o.thread_id IS NULL OR o.thread_id NOT IN (SELECT id FROM members)))")?
        .query_row([members], |row| row.get(0))?)
}

#[derive(Default)]
pub(crate) struct Scheduler {
    wake: tokio::sync::Notify,
    dirty: Mutex<BTreeSet<String>>,
}

impl Scheduler {
    pub(crate) fn notify_one(&self) {
        self.wake.notify_one();
    }
}

pub(crate) fn changed(app: &Shared, id: &str) {
    app.scheduler.dirty.lock().unwrap().insert(id.to_owned());
    app.scheduler.notify_one();
    app.hub.invalidate("schedule", id);
}

fn claim(db: &Connection, schedule: Schedule, manual: bool, now: i64) -> Result<Claim> {
    let id = &schedule.schedule_id;
    let (enabled, count, at) = (
        schedule.schedule.enabled,
        schedule.run_count,
        schedule.next_at.unwrap_or(now),
    );
    let input = &schedule.schedule;
    require(
        input.expires_at.is_none_or(|limit| limit > now)
            && input.max_runs.is_none_or(|max| count < max),
        Code::CONFLICT,
    )?;
    let active: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM schedule_runs WHERE schedule_id=? AND ended_at IS NULL)",
        [id],
        |r| r.get(0),
    )?;
    require(!manual || !active, Code::CONFLICT)?;
    let late = !manual && now.saturating_sub(at) > i64::from(input.max_lateness_seconds);
    let skip = if active {
        Some("occurrence_active")
    } else if late {
        Some("too_late")
    } else {
        None
    };
    let next_at = if manual {
        schedule.next_at
    } else {
        next(&input.rule, now)?
    };
    let increment = u32::from(skip.is_none());
    let enabled =
        enabled && next_at.is_some() && input.max_runs.is_none_or(|max| count + increment < max);
    db.execute("UPDATE schedules SET next_at=?2,enabled=?3,run_count=run_count+?4,updated_at=?5 WHERE schedule_id=?1",
        params![id,next_at,enabled,increment,now])?;
    let occ = threads::new_id("occ");
    let scheduled_at = if manual { now } else { at };
    db.execute("INSERT INTO schedule_runs(occurrence_id,schedule_id,trigger,scheduled_at,status,outcome,created_at,ended_at,unread)
        VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9)", params![occ,id,if manual {"manual"} else {"timer"},scheduled_at,
        if skip.is_some() {"skipped"} else {"dispatching"},skip,now,skip.map(|_|now),skip.is_some()])?;
    let value = occurrence(db, id, &occ)?;
    Ok(Claim {
        schedule,
        occurrence: value,
        dispatch: skip.is_none(),
    })
}

struct Claim {
    schedule: Schedule,
    occurrence: ScheduleOccurrence,
    dispatch: bool,
}

async fn dispatch(app: &Shared, claim: Claim) -> Result<()> {
    if !claim.dispatch {
        return Ok(());
    }
    let occ = claim.occurrence.occurrence_id;
    let origin = Origin {
        schedule: claim.schedule.schedule_id.clone(),
        occurrence: occ.clone(),
        name: claim.schedule.schedule.name,
    };
    let result = dispatch_run(
        app,
        origin,
        claim.schedule.schedule.target,
        claim.schedule.schedule.prompt,
    )
    .await;
    if let Err(e) = result {
        let crate::http::ApiError(code, detail) = crate::http::ApiError::from(e);
        let (state, reason) = if detail == Some(crate::bot::NOT_DISPATCHABLE) {
            ("skipped", crate::bot::NOT_DISPATCHABLE)
        } else if code == Code::CONFLICT {
            ("skipped", "target_busy")
        } else {
            ("failed", "admission_failed")
        };
        let id = claim.schedule.schedule_id;
        let app2 = app.clone();
        app.db.publish(move |db| {
            db.execute("UPDATE schedule_runs SET status=?2,outcome=?3,ended_at=?4,unread=1 WHERE occurrence_id=?1 AND status='dispatching'", params![occ,state,reason,timestamp()])?;
            Ok(id)
        }, move |id|changed(&app2,id)).await?;
    }
    Ok(())
}

async fn dispatch_run(
    app: &Shared,
    origin: Origin,
    target: ScheduleTarget,
    prompt: String,
) -> Result<()> {
    let id = match target {
        ScheduleTarget::Thread { thread_id } => thread_id,
        ScheduleTarget::NewThread {
            project_id,
            agent_id,
            model_id,
        } => {
            threads::create_root_origin(
                app,
                CreateThread {
                    title: Some(origin.name.clone()),
                    project_id,
                    config_patch: Some(owlagent_protocol::InitialConfig {
                        default_model_id: model_id,
                        ..Default::default()
                    }),
                    ..Default::default()
                },
                None,
                None,
                Some(origin.clone()),
                agent_id,
                threads::RootProject::Explicit,
            )
            .await?
            .0
            .thread_id
        }
    };
    if id == crate::bot::ID {
        let state = app.clone();
        let active=app.db.read(move |db| {
            crate::bot::require_dispatchable(&state, db)?;
            Ok(db.query_row("SELECT run_id FROM runs WHERE thread_id=? AND status='running' AND ended_at IS NULL",[crate::bot::ID],|r|r.get::<_,String>(0)).optional()?)
        }).await?;
        if let Some(run) = active {
            require(
                !crate::automation_wait::human_needed(app, &run).await?,
                Code::CONFLICT,
            )?;
            let submission = threads::new_id("input");
            let evidence: SteeringReceipt = serde_json::from_value(
                crate::runs::steer_scheduled_bot(
                    app,
                    run.clone(),
                    Steer {
                        submission_id: submission.clone(),
                        input_id: submission,
                        mode: SteerMode::Queued,
                        parts: vec![serde_json::json!(prompt)],
                        draft: None,
                    },
                )
                .await?,
            )?;
            require(
                evidence.outcome() == SteeringOutcome::Accepted,
                Code::CONFLICT,
            )?;
            let occ = origin.occurrence;
            app.db.write(move |db| {
                db.execute("UPDATE schedule_runs SET status='succeeded',outcome='steered',thread_id=?2,run_id=?3,ended_at=?4,unread=1 WHERE occurrence_id=?1 AND status='dispatching'",params![occ,id,run,timestamp()])?;
                Ok(())
            }).await?;
            changed(app, &origin.schedule);
            return Ok(());
        }
    }
    let _: Run = crate::runs::start_automation(
        app,
        id,
        vec![serde_json::Value::String(prompt)],
        Some(origin),
        None,
    )
    .await?;
    Ok(())
}

/// Attach the exact Run in the same transaction as its admission.
pub(crate) fn attach(db: &Connection, origin: &Origin, thread: &str, run: &str) -> Result<()> {
    let n=db.execute("UPDATE schedule_runs SET status='running',thread_id=?2,run_id=?3 WHERE occurrence_id=?1 AND ended_at IS NULL",params![origin.occurrence,thread,run])?;
    require(n == 1, Code::CONFLICT)
}

pub(crate) fn settle(db: &Connection, run: &str, status: &str) -> Result<Option<String>> {
    let state = match status {
        "completed" => "succeeded",
        "cancelled" => "cancelled",
        "failed" => "failed",
        "interrupted" | "provider_suspended" => "interrupted",
        _ => return Ok(None),
    };
    Ok(db.query_row("UPDATE schedule_runs SET status=?2,outcome=?3,ended_at=?4,unread=1 WHERE run_id=?1 AND ended_at IS NULL RETURNING schedule_id",
        params![run,state,status,timestamp()],|r|r.get(0)).optional()?)
}

/// Clearing or replacing the selected cut ends an occurrence that still owns
/// the abandoned failed Run. A live successor has already attached itself.
pub(crate) fn abandon_handoff(db: &Connection, run: &str) -> Result<Option<String>> {
    Ok(db.query_row("UPDATE schedule_runs AS o SET status='interrupted',outcome='recovery_abandoned',ended_at=?2,unread=1
        WHERE o.run_id=?1 AND o.ended_at IS NULL AND EXISTS(SELECT 1 FROM runs r WHERE r.run_id=?1
        AND r.schedule_occurrence_id=o.occurrence_id AND r.thread_id=o.thread_id AND r.status='failed' AND r.ended_at IS NOT NULL)
        RETURNING schedule_id", params![run,timestamp()], |r| r.get(0)).optional()?)
}

/// A failed approval successor can leave the preceding selected cut current.
pub(crate) fn restore_approval(db: &Connection, old: &str, successor: &str) -> Result<()> {
    db.execute(
        "UPDATE schedule_runs SET run_id=?1 WHERE run_id=?2 AND ended_at IS NULL
        AND occurrence_id=(SELECT schedule_occurrence_id FROM runs WHERE run_id=?1)",
        params![old, successor],
    )?;
    Ok(())
}

pub(crate) async fn recover(app: &Shared) -> Result<()> {
    let instance = app.status.instance_id.clone();
    app.db.write(move |db| reconcile(db, &instance)).await?;
    retain_all(app, retention_limit(app)).await
}

fn reconcile(db: &rusqlite::Transaction<'_>, instance: &str) -> Result<()> {
    // Rebind the selected approval or restart cut when the last successor died
    // before publishing its own cut. Never replace a live successor's binding.
    db.execute("UPDATE schedule_runs AS o SET run_id=r.run_id,thread_id=r.thread_id,status='running'
            FROM runs r JOIN threads t ON t.thread_id=r.thread_id
            WHERE o.ended_at IS NULL AND r.schedule_occurrence_id=o.occurrence_id
            AND r.latest_cut_id=t.selected_cut_id
            AND ((r.ended_at IS NULL AND r.status='waiting_approval') OR
                (r.status='failed' AND EXISTS(SELECT 1 FROM restart_handoffs h WHERE h.run_id=r.run_id AND h.state='ready')))
            AND NOT EXISTS(SELECT 1 FROM runs a WHERE a.run_id=o.run_id AND a.thread_id=r.thread_id
                AND a.schedule_occurrence_id=o.occurrence_id AND a.instance_id=?1 AND a.writer_epoch=t.writer_epoch AND a.ended_at IS NULL)", [instance])?;
    let active=db.prepare("SELECT o.occurrence_id,o.run_id,r.status,r.ended_at,
        coalesce(json_extract(r.safe_failure_json,'$.code')='daemon_restarted',false) FROM schedule_runs o
        LEFT JOIN runs r ON r.run_id=o.run_id AND r.schedule_occurrence_id=o.occurrence_id AND r.thread_id=o.thread_id
        LEFT JOIN threads t ON t.thread_id=r.thread_id
        WHERE o.ended_at IS NULL AND NOT coalesce(
            (r.ended_at IS NULL AND (r.instance_id=?1 AND r.writer_epoch=t.writer_epoch
             OR (r.status='waiting_approval' AND r.latest_cut_id=t.selected_cut_id)))
            OR (r.status='failed' AND r.latest_cut_id=t.selected_cut_id AND EXISTS(SELECT 1 FROM restart_handoffs h WHERE h.run_id=r.run_id AND h.state='ready')),false)")?
            .query_map([instance],|r|Ok((r.get::<_,String>(0)?,r.get::<_,Option<String>>(1)?,r.get::<_,Option<String>>(2)?,r.get::<_,Option<String>>(3)?,r.get::<_,bool>(4)?)))?.collect::<rusqlite::Result<Vec<_>>>()?;
    for (occ, run, state, ended, restarted) in active {
        if let (Some(run), Some(state), Some(_), false) = (run, state, ended, restarted)
            && settle(db, &run, &state)?.is_some()
        {
            continue;
        }
        db.execute("UPDATE schedule_runs SET status='interrupted',outcome='daemon_restart',ended_at=?2,unread=1 WHERE occurrence_id=?1",params![occ,timestamp()])?;
    }
    Ok(())
}

fn retention_limit(app: &Shared) -> u16 {
    app.config
        .borrow()
        .resolved
        .root
        .webui
        .schedules
        .retention_limit
        .max(200)
}

pub(crate) const PRUNE_SETTLED: &str = "DELETE FROM schedule_runs WHERE occurrence_id IN (
    SELECT occurrence_id FROM schedule_runs WHERE schedule_id=?1 AND ended_at IS NOT NULL
    ORDER BY created_at DESC,occurrence_id DESC LIMIT 64 OFFSET ?2)";

async fn retain_schedule(app: &Shared, id: String, limit: u16) -> Result<()> {
    while !app.stop.is_cancelled() {
        let schedule = id.clone();
        let pruned = app.db.write(move |db| {
            db.execute("DELETE FROM schedules WHERE schedule_id=?1 AND delete_requested_at IS NOT NULL
                AND NOT EXISTS(SELECT 1 FROM schedule_runs WHERE schedule_id=?1 AND ended_at IS NULL)", [&schedule])?;
            Ok(db.execute(PRUNE_SETTLED, params![schedule, limit])?)
        }).await?;
        if pruned < 64 {
            break;
        }
    }
    Ok(())
}

async fn retain_all(app: &Shared, limit: u16) -> Result<()> {
    let mut after = String::new();
    while !app.stop.is_cancelled() {
        let schedules = app
            .db
            .read(move |db| {
                Ok(db
                    .prepare_cached(
                        "SELECT schedule_id FROM schedules WHERE schedule_id>?1
                ORDER BY schedule_id LIMIT 64",
                    )?
                    .query_map([after], |r| r.get::<_, String>(0))?
                    .collect::<rusqlite::Result<Vec<_>>>()?)
            })
            .await?;
        let Some(last) = schedules.last() else { break };
        after = last.clone();
        for id in schedules {
            retain_schedule(app, id, limit).await?;
        }
    }
    Ok(())
}

async fn retain_changed(app: &Shared, limit: u16) -> Result<()> {
    let mut dirty = std::mem::take(&mut *app.scheduler.dirty.lock().unwrap());
    while let Some(id) = dirty.pop_first() {
        if let Err(error) = retain_schedule(app, id.clone(), limit).await {
            dirty.insert(id);
            app.scheduler.dirty.lock().unwrap().append(&mut dirty);
            return Err(error);
        }
    }
    Ok(())
}

pub(crate) fn outside_generated_cap(db: &Connection, id: &str, limit: u16) -> Result<bool> {
    Ok(db.prepare_cached("SELECT EXISTS(SELECT 1 FROM threads t JOIN schedules s USING(schedule_id)
        WHERE t.thread_id=?1 AND EXISTS(SELECT 1 FROM threads newer
          WHERE newer.schedule_id=t.schedule_id AND (newer.touched_at,newer.thread_id)>(t.touched_at,t.thread_id)
          ORDER BY newer.touched_at DESC,newer.thread_id DESC LIMIT 1 OFFSET ?2))")?
        .query_row(params![id,limit.saturating_sub(1)], |r| r.get(0))?)
}

pub(crate) async fn prune_generated(app: &Shared) -> Result<()> {
    let limit = app
        .config
        .borrow()
        .resolved
        .root
        .webui
        .schedules
        .retention_limit;
    let mut after = String::new();
    while !app.stop.is_cancelled() {
        let schedules = app.db.read(move |db| {
            Ok(db.prepare_cached("SELECT s.schedule_id FROM schedules s WHERE s.schedule_id>?1
                AND EXISTS(SELECT 1 FROM threads t WHERE t.schedule_id=s.schedule_id LIMIT 1 OFFSET ?2)
                ORDER BY s.schedule_id LIMIT 64")?.query_map(params![after,limit], |r| r.get::<_,String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?)
        }).await?;
        let Some(last) = schedules.last() else { break };
        after = last.clone();
        for schedule in schedules {
            prune_generated_schedule(app, &schedule, limit).await?;
        }
    }
    Ok(())
}

async fn prune_generated_schedule(app: &Shared, schedule: &str, limit: u16) -> Result<()> {
    let mut after = None;
    while !app.stop.is_cancelled() {
        let schedule = schedule.to_owned();
        let page = app.db.read(move |db| {
            let row = |r: &rusqlite::Row<'_>| Ok((r.get::<_,String>(0)?, r.get::<_,u64>(1)?, r.get::<_,String>(2)?));
            let items = if let Some((touched, id)) = after {
                db.prepare_cached("SELECT thread_id,metadata_version,touched_at FROM threads
                    WHERE schedule_id=?1 AND (touched_at,thread_id)<(?2,?3)
                    ORDER BY touched_at DESC,thread_id DESC LIMIT 64")?
                    .query_map(params![schedule,touched,id], row)?.collect::<rusqlite::Result<Vec<_>>>()?
            } else {
                db.prepare_cached("SELECT thread_id,metadata_version,touched_at FROM threads WHERE schedule_id=?1
                    ORDER BY touched_at DESC,thread_id DESC LIMIT 64 OFFSET ?2")?
                    .query_map(params![schedule,limit], row)?.collect::<rusqlite::Result<Vec<_>>>()?
            };
            Ok(items)
        }).await?;
        let Some((id, _, touched)) = page.last() else {
            break;
        };
        after = Some((touched.clone(), id.clone()));
        for (id, version, _) in page {
            if app.stop.is_cancelled() {
                return Ok(());
            }
            crate::retention::prune_scheduled(app, id, version).await;
        }
        tokio::task::yield_now().await;
    }
    Ok(())
}

async fn tick(app: &Shared) -> Result<Option<i64>> {
    let now = timestamp();
    let (due,wake)=app.db.write(move |db| {
        db.execute("UPDATE schedules SET enabled=0,version=version+1,paused_reason='expired',updated_at=?1 WHERE enabled=1 AND expires_at<=?1",[now])?;
        let due=db.prepare(&format!("SELECT {FIELDS} FROM schedules WHERE enabled=1 AND next_at<=?1 ORDER BY next_at,schedule_id"))?
            .query_map([now],row)?.collect::<rusqlite::Result<Vec<_>>>()?;
        let claims=due.into_iter().map(|schedule|claim(db,schedule,false,now)).collect::<Result<Vec<_>>>()?;
        let wake=db.query_row("SELECT min(next) FROM (SELECT min(next_at) next FROM schedules WHERE enabled=1 AND next_at IS NOT NULL
            UNION ALL SELECT min(expires_at) FROM schedules WHERE enabled=1 AND expires_at IS NOT NULL)",[],|r|r.get::<_,Option<i64>>(0))?;
        Ok((claims,wake))
    }).await?;
    for claim in due {
        if claim.dispatch {
            app.hub.invalidate("schedule", &claim.schedule.schedule_id);
        } else {
            changed(app, &claim.schedule.schedule_id);
        }
        let state = app.clone();
        app.tasks.spawn(async move {
            if let Err(e) = dispatch(&state, claim).await {
                eprintln!("owlagent: schedule dispatch accounting: {e}");
            }
        });
    }
    retain_changed(app, retention_limit(app)).await?;
    Ok(wake)
}

pub(crate) async fn drive(app: Shared) {
    let mut config = app.config.clone();
    let mut limit = retention_limit(&app);
    while !app.stop.is_cancelled() {
        let current = retention_limit(&app);
        if current != limit {
            match retain_all(&app, current).await {
                Ok(()) => limit = current,
                Err(e) => eprintln!("owlagent: schedule retention: {e}"),
            }
        }
        let wake = match tick(&app).await {
            Ok(wake) => wake,
            Err(e) => {
                eprintln!("owlagent: schedule driver: {e}");
                Some(timestamp() + 30)
            }
        };
        let timer = async move {
            if let Some(at) = wake {
                tokio::time::sleep(Duration::from_secs(
                    u64::try_from(at.saturating_sub(timestamp())).unwrap_or(0),
                ))
                .await;
            } else {
                std::future::pending::<()>().await;
            }
        };
        tokio::select! {
            ()=app.stop.cancelled()=>break,
            ()=app.scheduler.wake.notified()=>{},
            ()=timer=>{},
            change=config.changed()=>{ if change.is_err() { break; } }
        }
    }
}

#[test]
fn timer_coalesces_missed_slots_and_restart_does_not_replay_the_claim() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut db = Connection::open(dir.path().join("schedule.db"))?;
    crate::migrations::apply(&mut db)?;
    let id = threads::new_id("sch");
    db.execute("INSERT INTO schedules(schedule_id,name,prompt,target_mode,rule_kind,rule_json,enabled,next_at,max_lateness_seconds,created_at,updated_at)
        VALUES(?1,'test','work','new_thread','interval',?2,1,100,600,1,1)", params![id,serde_json::to_string(&ScheduleRule::Interval {seconds:60})?])?;
    let claimed = {
        let tx = db.transaction()?;
        let result = claim(&tx, find(&tx, &id)?, false, 400)?;
        tx.commit()?;
        result
    };
    assert!(claimed.dispatch);
    assert_eq!(claimed.occurrence.scheduled_at, 100);
    assert_eq!(find(&db, &id)?.next_at, Some(460));
    assert_eq!(find(&db, &id)?.run_count, 1);
    let skipped = claim(&db, find(&db, &id)?, false, 460)?;
    assert!(!skipped.dispatch);
    assert_eq!(
        skipped.occurrence.outcome.as_deref(),
        Some("occurrence_active")
    );
    assert_eq!(find(&db, &id)?.next_at, Some(520));
    {
        let tx = db.transaction()?;
        reconcile(&tx, "current")?;
        tx.commit()?;
    }
    let recovered = occurrence(&db, &id, &claimed.occurrence.occurrence_id)?;
    assert_eq!(recovered.outcome.as_deref(), Some("daemon_restart"));
    assert_eq!(find(&db, &id)?.next_at, Some(520));
    assert_eq!(
        db.query_row(
            "SELECT count(*) FROM schedule_runs WHERE schedule_id=?",
            [&id],
            |row| row.get::<_, usize>(0)
        )?,
        2
    );
    let next = claim(&db, find(&db, &id)?, false, 520)?;
    assert!(next.dispatch);
    assert_eq!(next.occurrence.scheduled_at, 520);
    Ok(())
}
