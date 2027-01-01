//! Scheduled family lifecycle and post-commit cleanup. Projects are not owned by Threads.
mod gc;
#[cfg(test)]
pub(crate) use gc::{BLOB_PIN_ROOT, cas_root_sql, retire_blobs};
#[cfg(test)]
mod tests;

use crate::{
    executions,
    http::{ApiError, Shared, fail, require},
    threads,
};
use anyhow::{Result, ensure};
use axum::http::StatusCode as Code;
use rusqlite::{Connection, OptionalExtension, Transaction, params};
use std::{num::NonZeroU32, time::Duration};
use time::{OffsetDateTime, format_description::well_known::Rfc3339};
use tokio::sync::OwnedMutexGuard;

const ADMISSION_BUSY: ApiError = ApiError(Code::CONFLICT, Some("thread_admission_busy"));
const BATCH: usize = 64;
const INTERVAL: Duration = Duration::from_hours(1);

pub(crate) const BUSY: &str = "SELECT EXISTS(
    SELECT 1 FROM schedule_runs WHERE thread_id=?1 AND ended_at IS NULL
    UNION ALL SELECT 1 FROM runs WHERE thread_id=?1 AND (ended_at IS NULL OR status='provider_suspended')
    UNION ALL SELECT 1 FROM runs r JOIN generation_admissions g USING(run_id)
      WHERE r.thread_id=?1 AND g.state IN ('held','suspended','uncertain')
    UNION ALL SELECT 1 FROM effects WHERE thread_id=?1 AND
      (evidence_json IS NULL OR json_extract(evidence_json,'$[0]')='unknown_effect')
    UNION ALL SELECT 1 FROM runs r JOIN restart_handoffs h USING(run_id)
      WHERE r.thread_id=?1 AND h.state!='consumed'
    UNION ALL SELECT 1 FROM runs r JOIN steering_submissions s USING(run_id)
      WHERE r.thread_id=?1 AND s.state='pending'
    UNION ALL SELECT 1 FROM pending_interactions WHERE thread_id=?1
    UNION ALL SELECT 1 FROM retained_executions WHERE thread_id=?1 AND (
      status IN ('foreground','admitting','runtime','admission_unknown','unowned','admitted','running')
      OR (status='lost' AND json_extract(target_json,'$.terminal_disposition') IS NULL)
      OR json_extract(target_json,'$.terminal_disposition')='unknown_effect'))";

const PROTECTED: &str = "SELECT EXISTS(
    SELECT 1 FROM threads WHERE thread_id=?1 AND (starred OR pinned_at IS NOT NULL)
    UNION ALL SELECT 1 FROM runs r WHERE r.run_id=(SELECT head.run_id FROM runs head
      JOIN threads t USING(thread_id) WHERE head.thread_id=?1 AND head.history_revision=t.history_revision
      AND head.purpose!='manual_compact' ORDER BY head.writer_epoch DESC LIMIT 1) AND json_extract(r.goal_json,'$.status') IN ('running','waiting')
    UNION ALL SELECT 1 FROM thread_mailbox JOIN threads ON threads.thread_id=to_thread_id
      WHERE to_thread_id=?1 AND delivered_at IS NULL
      AND (recipient_lineage_id IS NULL OR recipient_lineage_id=threads.lineage_id)
    UNION ALL SELECT 1 FROM composer_drafts WHERE thread_id=?1
      AND unsent_since IS NOT NULL
    UNION ALL SELECT 1 FROM inbox_items WHERE thread_id=?1 AND done_at IS NULL)";

// Explicit deletion may discard historical unresolved evidence. Still refuse
// to delete a Thread while its Run or an admitted execution can act on it.
fn active(db: &Connection, id: &str) -> Result<bool> {
    Ok(db
        .prepare_cached(
            "SELECT EXISTS(
        SELECT 1 FROM runs WHERE thread_id=?1 AND ended_at IS NULL
        UNION ALL SELECT 1 FROM schedule_runs WHERE thread_id=?1 AND ended_at IS NULL
        UNION ALL SELECT 1 FROM retained_executions WHERE thread_id=?1 AND kind='mcp_task'
          AND status IN ('admitted','running'))",
        )?
        .query_row([id], |row| row.get(0))?)
}

pub(crate) fn busy(db: &Connection, id: &str) -> Result<bool> {
    Ok(db.prepare_cached(BUSY)?.query_row([id], |r| r.get(0))?)
}

fn protected(db: &Connection, id: &str) -> Result<bool> {
    Ok(db
        .prepare_cached(PROTECTED)?
        .query_row([id], |r| r.get(0))?)
}

fn family(db: &Connection, id: &str) -> Result<Vec<String>> {
    Ok(db
        .prepare_cached(
            "WITH RECURSIVE family(id) AS (
         SELECT thread_id FROM threads WHERE thread_id=?1 AND kind IN ('root','async_child')
         UNION ALL SELECT t.thread_id FROM threads t JOIN family f ON t.parent_thread_id=f.id
         UNION ALL SELECT t.thread_id FROM threads t JOIN family f ON t.coordinator_thread_id=f.id
       ) SELECT id FROM family ORDER BY id",
        )?
        .query_map([id], |row| row.get(0))?
        .collect::<rusqlite::Result<_>>()?)
}

fn ancestors(db: &Connection, id: &str) -> Result<Vec<String>> {
    Ok(db
        .prepare_cached(
            "WITH RECURSIVE ancestors(id) AS (
        SELECT parent_thread_id FROM threads WHERE thread_id=? AND parent_thread_id IS NOT NULL
        UNION ALL SELECT t.parent_thread_id FROM threads t JOIN ancestors a ON t.thread_id=a.id
        WHERE t.parent_thread_id IS NOT NULL
    ) SELECT id FROM ancestors ORDER BY id",
        )?
        .query_map([id], |row| row.get(0))?
        .collect::<rusqlite::Result<_>>()?)
}

fn gates(app: &Shared, ids: &[String]) -> Option<Vec<OwnedMutexGuard<()>>> {
    ids.iter().map(|id| app.thread_bus.try_lock(id)).collect()
}

async fn outside_busy(app: &Shared, ids: &[String]) -> bool {
    for id in ids {
        if app.thread_bus.busy(id) || app.stop.is_cancelled() {
            return true;
        }
        let Ok(caller) = executions::caller(app, id.clone(), false).await else {
            return true;
        };
        if !app
            .executions
            .pending(&caller, 1)
            .await
            .is_ok_and(|pending| pending.is_empty())
        {
            return true;
        }
    }
    false
}

pub(crate) fn retire_pin(db: &Connection, id: &str, next: Option<&str>) -> Result<()> {
    db.execute("INSERT OR IGNORE INTO blob_pin_retirements(pin_id)
        SELECT selected_state_pin_id FROM threads WHERE thread_id=?1 AND selected_state_pin_id IS NOT NULL
        AND selected_state_pin_id IS NOT ?2", params![id, next])?;
    Ok(())
}

pub(crate) fn retire_turn_cuts(tx: &Transaction<'_>, id: &str) -> Result<()> {
    tx.execute(
        "INSERT OR IGNORE INTO blob_pin_retirements(pin_id)
        SELECT pin_id FROM turn_cuts WHERE thread_id=? AND pin_id IS NOT NULL",
        [id],
    )?;
    tx.execute("DELETE FROM turn_cuts WHERE thread_id=?", [id])?;
    Ok(())
}

fn delete_rows(tx: &Transaction<'_>, ids: &[String]) -> Result<()> {
    require(
        !crate::schedules::blocks_family_delete(tx, ids)?,
        Code::CONFLICT,
    )?;
    for id in ids {
        retire_pin(tx, id, None)?;
        retire_turn_cuts(tx, id)?;
        // A lifecycle row belongs to its recipient and can describe several Workers.
        // The representative sender does not own or invalidate this aggregate.
        tx.execute(
            "DELETE FROM thread_mailbox WHERE from_thread_id=? AND delivered_at IS NULL AND kind!='lifecycle'",
            [id],
        )?;
        tx.execute(
            "INSERT OR IGNORE INTO thread_cleanup(thread_id) VALUES(?)",
            [id],
        )?;
    }
    // Workers own child trees through CASCADE. Their Coordinator uses RESTRICT.
    for id in ids {
        tx.execute(
            "DELETE FROM threads WHERE thread_id=? AND role='worker'",
            [id],
        )?;
    }
    for id in ids {
        tx.execute("DELETE FROM threads WHERE thread_id=?", [id])?;
    }
    Ok(())
}

pub(crate) async fn remove(
    app: &Shared,
    id: String,
    version: u64,
    stop_active: bool,
    cascade_workers: bool,
) -> Result<()> {
    let state = app.clone();
    app.tasks
        .spawn(async move {
            remove_owned(&state, id, version, stop_active, cascade_workers, false).await
        })
        .await?
}

fn check_family(
    db: &Connection,
    id: &str,
    ids: &[String],
    version: u64,
    cascade_workers: bool,
) -> Result<()> {
    require(family(db, id)? == ids, Code::CONFLICT)?;
    require(
        !crate::schedules::blocks_family_delete(db, ids)?,
        Code::CONFLICT,
    )?;
    require(db.query_row("SELECT EXISTS(SELECT 1 FROM threads WHERE thread_id=?1 AND kind='root'
        AND metadata_version=?2 AND (?3 OR NOT EXISTS(SELECT 1 FROM threads w WHERE w.coordinator_thread_id=?1)))",
        params![id,version,cascade_workers],|r|r.get(0))?,Code::CONFLICT)
}

pub(crate) async fn prune_scheduled(app: &Shared, id: String, version: u64) {
    let _ = remove_owned(app, id, version, false, false, true).await;
}

async fn remove_owned(
    app: &Shared,
    id: String,
    version: u64,
    stop_active: bool,
    cascade_workers: bool,
    scheduled: bool,
) -> Result<()> {
    let key = id.clone();
    let ids = app
        .db
        .read(move |db| {
            if scheduled {
                require(db.query_row("SELECT EXISTS(SELECT 1 FROM threads WHERE thread_id=? AND schedule_id IS NOT NULL)",[&key],|r|r.get(0))?,Code::NOT_FOUND)?;
            } else { threads::require_root(db, &key)?; }
            family(db, &key)
        })
        .await?;
    let gates_first = gates(app, &ids).ok_or(ADMISSION_BUSY)?;
    let closing = app.thread_bus.close_family(&ids)?;
    let (key, members) = (id.clone(), ids.clone());
    // A writer that entered before the closing fence must be observed before
    // cancelling anything. No new Run or child can enter this family afterward.
    app.db
        .write(move |tx| check_family(tx, &key, &members, version, cascade_workers))
        .await?;
    let held = if stop_active {
        drop(gates_first);
        tokio::time::timeout(Duration::from_secs(15), stop_family(app, &ids))
            .await
            .map_err(|_| fail(Code::CONFLICT))??;
        let mut held = Vec::with_capacity(ids.len());
        for member in &ids {
            held.push(app.thread_bus.lock(member).await);
        }
        held
    } else {
        gates_first
    };
    require(!outside_busy(app, &ids).await, Code::CONFLICT)?;
    let state = app.clone();
    let key = ids.clone();
    let config = app.config.clone();
    app.db
        .publish(
            move |tx| {
                check_family(tx, &id, &key, version, cascade_workers)?;
                if scheduled {
                    let limit = config
                        .borrow()
                        .resolved
                        .root
                        .webui
                        .schedules
                        .retention_limit;
                    require(
                        crate::schedules::outside_generated_cap(tx, &id, limit)?,
                        Code::CONFLICT,
                    )?;
                }
                let mut drafts = Vec::new();
                for member in &key {
                    let blocked = if scheduled {
                        busy(tx, member)? || protected(tx, member)?
                    } else {
                        active(tx, member)?
                    };
                    require(!blocked, Code::CONFLICT)?;
                    if let Some(draft) = tx
                        .query_row(
                            "SELECT draft_id FROM composer_drafts WHERE thread_id=?",
                            [member],
                            |r| r.get::<_, String>(0),
                        )
                        .optional()?
                    {
                        drafts.push(draft);
                    }
                }
                delete_rows(tx, &key)?;
                Ok((key, drafts, crate::inbox::summary(tx)?))
            },
            move |(members, drafts, counts)| {
                for draft in drafts {
                    state.hub.drafts.thread_deleted(draft);
                }
                for member in members {
                    state.credentials.forget_thread(member);
                    state.auxiliary.cancel_before(member, u64::MAX);
                    state.auxiliary.cancel_title(member);
                    state.hub.focus(
                        member,
                        serde_json::json!({"op":"focus.reset","reason":"thread_deleted"}),
                    );
                    state
                        .hub
                        .invalidate_with("thread", member, Some(serde_json::json!(counts)));
                }
            },
        )
        .await?;
    drop((held, closing));
    for member in ids {
        if let Err(error) = cleanup(app, member).await {
            eprintln!("owlagent: thread cleanup deferred: {error}");
        }
    }
    Ok(())
}

async fn stop_family(app: &Shared, ids: &[String]) -> Result<()> {
    for id in ids {
        app.auxiliary.cancel_before(id, u64::MAX);
        app.auxiliary.cancel_title(id);
        app.side.cleanup(app, id).await;
        crate::executions::stop_for_delete(app, id).await?;
    }
    loop {
        require(!app.stop.is_cancelled(), Code::SERVICE_UNAVAILABLE)?;
        let members = ids.to_vec();
        let running = app
            .db
            .read(move |db| {
                let mut running = Vec::new();
                for member in members {
                    if let Some(run) = db
                        .query_row(
                            "SELECT run_id FROM runs WHERE thread_id=? AND ended_at IS NULL",
                            [&member],
                            |r| r.get::<_, String>(0),
                        )
                        .optional()?
                    {
                        running.push((member, run));
                    }
                }
                Ok(running)
            })
            .await?;
        if running.is_empty() {
            for member in ids {
                crate::executions::stop_for_delete(app, member).await?;
            }
            if !outside_busy(app, ids).await {
                let mut clean = true;
                for member in ids {
                    clean &= app.acp.cleanup_thread(member).await;
                }
                if clean {
                    return Ok(());
                }
            }
        }
        for (member, run) in running {
            crate::runs::stop_for_delete(app, &member, run).await?;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

async fn cleanup(app: &Shared, id: String) -> Result<()> {
    ensure!(
        id.strip_prefix("thread_").is_some_and(
            |suffix| suffix.len() == 32 && suffix.bytes().all(|b| b.is_ascii_hexdigit())
        ),
        "invalid cleanup thread identity"
    );
    // An explicit delete and the periodic sweep may see the same tombstone.
    let _cleanup = app.thread_bus.lock(&id).await;
    let key = id.clone();
    let pending = app
        .db
        .read(move |db| {
            Ok(db.query_row(
                "SELECT EXISTS(SELECT 1 FROM thread_cleanup WHERE thread_id=?1)
                    AND NOT EXISTS(SELECT 1 FROM threads WHERE thread_id=?1)",
                [key],
                |r| r.get::<_, bool>(0),
            )?)
        })
        .await?;
    if !pending {
        return Ok(());
    }
    app.side.cleanup(app, &id).await;
    ensure!(
        app.acp.cleanup_thread(&id).await,
        "ACP peer cleanup still pending"
    );
    app.objects.remove_deleted(&app.root, &id).await?;
    for base in ["threads", "acp_tmp"] {
        match tokio::fs::remove_dir_all(app.root.join(base).join(&id)).await {
            Ok(()) => (),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => (),
            Err(error) => return Err(error.into()),
        }
    }
    app.db
        .write(move |tx| {
            tx.execute("DELETE FROM thread_cleanup WHERE thread_id=?", [id])?;
            Ok(())
        })
        .await
}

#[derive(Clone)]
struct Policy {
    now: String,
    archive: Option<String>,
    delete: Option<String>,
    detail: Option<String>,
}

impl Policy {
    fn at(app: &Shared, now: OffsetDateTime) -> Result<Self> {
        let cutoff = |days: Option<NonZeroU32>| -> Result<Option<String>> {
            Ok(days
                .and_then(|days| now.checked_sub(time::Duration::days(i64::from(days.get()))))
                .map(|date| date.format(&Rfc3339))
                .transpose()?)
        };
        let current = app.config.borrow();
        let config = &current.resolved.root.retention;
        Ok(Self {
            now: now.format(&Rfc3339)?,
            archive: cutoff(config.inactivity_archive_days)?,
            delete: cutoff(config.archived_delete_days)?,
            detail: cutoff(config.subagent_detail_retention_days)?,
        })
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Transition {
    Archive,
    Delete,
}

fn transition(db: &Connection, ids: &[String], policy: &Policy) -> Result<Option<Transition>> {
    if ids.is_empty() {
        return Ok(None);
    }
    let mut archive = policy.archive.is_some();
    let mut delete = policy.delete.is_some();
    let mut changed = false;
    for id in ids {
        if busy(db, id)? || protected(db, id)? {
            return Ok(None);
        }
        let (archived, inactive, elapsed) = db
            .prepare_cached(
                "SELECT archived,
            max(julianday(created_at),julianday(touched_at),julianday(activity_at),
                coalesce(julianday(restored_at),julianday(created_at))) <= julianday(?2),
            coalesce(julianday(archived_at) <= julianday(?3),0)
            FROM threads WHERE thread_id=?1",
            )?
            .query_row(params![id, policy.archive, policy.delete], |row| {
                Ok((
                    row.get::<_, bool>(0)?,
                    row.get::<_, Option<bool>>(1)?,
                    row.get::<_, bool>(2)?,
                ))
            })?;
        archive &= inactive == Some(true);
        delete &= archived && elapsed;
        changed |= !archived;
    }
    Ok(if delete {
        Some(Transition::Delete)
    } else if archive && changed {
        Some(Transition::Archive)
    } else {
        None
    })
}

async fn apply_family(app: &Shared, root: String, policy: Policy) -> Result<()> {
    let key = root.clone();
    let check = policy.clone();
    let Some(ids) = app
        .db
        .read(move |db| {
            let ids = family(db, &key)?;
            Ok(transition(db, &ids, &check)?.map(|_| ids))
        })
        .await?
    else {
        return Ok(());
    };
    let Some(_gates) = gates(app, &ids) else {
        return Ok(());
    };
    if outside_busy(app, &ids).await {
        return Ok(());
    }
    let state = app.clone();
    app.db
        .publish(move |tx| {
            if family(tx, &root)? != ids {
                return Ok(None);
            }
            match transition(tx, &ids, &policy)? {
                Some(Transition::Delete) => {
                    if crate::schedules::blocks_family_delete(tx, &ids)? {
                        return Ok(None);
                    }
                    delete_rows(tx, &ids)?;
                }
                Some(Transition::Archive) => {
                    for id in &ids {
                        tx.execute(
                            "UPDATE threads SET archived=1,archived_at=?2,updated_at=?2,
                    metadata_version=metadata_version+1,prediction_generation=prediction_generation+1 WHERE thread_id=?1 AND archived=0",
                            params![id, policy.now],
                        )?;
                        crate::schedules::pause_on_archive(tx,id)?;
                    }
                }
                None => return Ok(None),
            }
            Ok(Some((ids, crate::inbox::summary(tx)?)))
        }, move |change| {
            if let Some((ids, counts)) = change {
                state.scheduler.notify_one();
                for id in ids {
                    state.auxiliary.cancel_before(id, u64::MAX);
                    state.auxiliary.cancel_title(id);
                    state.hub.invalidate_with("thread", id, Some(serde_json::json!(counts)));
                }
            }
        })
        .await?;
    Ok(())
}

fn safe_detail(db: &Connection, tree: &[String], parents: &[String], cutoff: &str) -> Result<bool> {
    for id in parents.iter().chain(tree) {
        if busy(db, id)? {
            return Ok(false);
        }
    }
    for id in tree {
        let settled = db
            .prepare_cached(
                "SELECT NOT EXISTS(SELECT 1 FROM runs WHERE thread_id=?1
            AND (ended_at IS NULL OR julianday(ended_at)>julianday(?2)))",
            )?
            .query_row(params![id, cutoff], |r| r.get::<_, bool>(0))?;
        if !settled {
            return Ok(false);
        }
    }
    Ok(!tree.is_empty() && !parents.is_empty())
}

fn trim_detail(tx: &Transaction<'_>, tree: &[String], now: &str) -> Result<()> {
    for child in tree {
        tx.execute(
            "UPDATE subagent_executions SET detail_expired_at=?2 WHERE child_thread_id=?1
                AND detail_expired_at IS NULL",
            params![child, now],
        )?;
        tx.execute("DELETE FROM display_runs WHERE thread_id=?", [child])?;
        tx.execute("DELETE FROM mcp_app_references WHERE thread_id=?", [child])?;
        tx.execute(
            "UPDATE runs SET input_json=NULL, latest_checkpoint_digest=NULL WHERE thread_id=?",
            [child],
        )?;
        retire_pin(tx, child, None)?;
        retire_turn_cuts(tx, child)?;
        tx.execute("UPDATE threads SET selected_cut_id=NULL, selected_checkpoint_digest=NULL,
                selected_state_pin_id=NULL,last_primary_input_tokens=NULL,context_limit=NULL WHERE thread_id=?", [child])?;
        tx.execute("DELETE FROM acp_sessions WHERE thread_id=?", [child])?;
    }
    Ok(())
}

async fn expire_detail(app: &Shared, id: String, cutoff: String, now: String) -> Result<()> {
    let key = id.clone();
    let check = cutoff.clone();
    let Some((tree, parents)) = app
        .db
        .read(move |db| {
            let tree = family(db, &key)?;
            let parents = ancestors(db, &key)?;
            Ok(safe_detail(db, &tree, &parents, &check)?.then_some((tree, parents)))
        })
        .await?
    else {
        return Ok(());
    };
    let mut guarded: Vec<_> = tree.iter().chain(&parents).cloned().collect();
    guarded.sort_unstable();
    let Some(_gates) = gates(app, &guarded) else {
        return Ok(());
    };
    if outside_busy(app, &guarded).await {
        return Ok(());
    }
    let expired = app
        .db
        .write(move |tx| {
            if family(tx, &id)? != tree
                || ancestors(tx, &id)? != parents
                || !safe_detail(tx, &tree, &parents, &cutoff)?
            {
                return Ok(Vec::new());
            }
            trim_detail(tx, &tree, &now)?;
            Ok(tree)
        })
        .await?;
    for id in expired {
        app.acp.clear(&id).await;
        app.hub.invalidate("thread", &id);
    }
    Ok(())
}

async fn page(app: &Shared, sql: &'static str, cursor: &str) -> Result<Vec<String>> {
    let after = cursor.to_owned();
    app.db
        .read(move |db| {
            Ok(db
                .prepare_cached(sql)?
                .query_map(params![after, BATCH], |r| r.get(0))?
                .collect::<rusqlite::Result<_>>()?)
        })
        .await
}

async fn maintain(app: &Shared, collector: &mut gc::Collector, now: OffsetDateTime) -> Result<()> {
    // The shared upgrade lock keeps the snapshot/decision from racing a destructive sweep.
    let _upgrade = if let Some(deployment) = &app.deployment {
        let Ok(lock) = deployment.install.maintenance_lock() else {
            return Ok(());
        };
        if deployment.install.active()?.is_some() {
            return Ok(());
        }
        Some(lock)
    } else {
        None
    };
    let unix = now.unix_timestamp();
    app.db
        .write(move |db| crate::push::expire(db, unix))
        .await?;
    crate::schedules::prune_generated(app).await?;
    let policy = Policy::at(app, now)?;
    if policy.archive.is_some() || policy.delete.is_some() {
        let mut after = String::new();
        while !app.stop.is_cancelled() {
            let roots = page(
                app,
                "SELECT thread_id FROM threads WHERE thread_id>?1 AND kind='root'
                   AND coordinator_thread_id IS NULL AND memory_scope IS NULL
                   AND (schedule_id IS NULL OR NOT EXISTS(
                     SELECT 1 FROM schedules s WHERE s.schedule_id=threads.schedule_id))
                 ORDER BY thread_id LIMIT ?2",
                &after,
            )
            .await?;
            for id in &roots {
                if app.stop.is_cancelled() {
                    return Ok(());
                }
                apply_family(app, id.clone(), policy.clone()).await?;
            }
            let Some(last) = roots.into_iter().last() else {
                break;
            };
            after = last;
            tokio::task::yield_now().await;
        }
    }
    if let Some(cutoff) = policy.detail {
        let mut after = String::new();
        while !app.stop.is_cancelled() {
            let children = page(app, "SELECT thread_id FROM threads WHERE thread_id>?1 AND kind='async_child'
                AND EXISTS (SELECT 1 FROM subagent_executions e WHERE e.child_thread_id=threads.thread_id
                    AND e.detail_expired_at IS NULL) ORDER BY thread_id LIMIT ?2", &after).await?;
            for id in &children {
                if app.stop.is_cancelled() {
                    return Ok(());
                }
                expire_detail(app, id.clone(), cutoff.clone(), policy.now.clone()).await?;
            }
            let Some(last) = children.into_iter().last() else {
                break;
            };
            after = last;
            tokio::task::yield_now().await;
        }
    }
    let mut after = String::new();
    while !app.stop.is_cancelled() {
        let tombstones = page(
            app,
            "SELECT thread_id FROM thread_cleanup WHERE thread_id>?1 ORDER BY thread_id LIMIT ?2",
            &after,
        )
        .await?;
        for id in &tombstones {
            if app.stop.is_cancelled() {
                return Ok(());
            }
            if let Err(error) = cleanup(app, id.clone()).await {
                eprintln!("owlagent: thread cleanup deferred: {error}");
            }
        }
        let Some(last) = tombstones.into_iter().last() else {
            break;
        };
        after = last;
    }
    if !app.stop.is_cancelled() {
        gc::prune_checkpoints(app).await?;
        collector.sweep(app, now).await?;
        gc::retire_blobs(app).await?;
        app.db.idle_maintenance()?;
    }
    Ok(())
}

pub(crate) async fn maintain_live(app: Shared) {
    let mut timer = tokio::time::interval(Duration::from_mins(1));
    timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            biased;
            () = app.stop.cancelled() => break,
            _ = timer.tick() => {
                app.envd.prune_direct();
                app.host.reap_terminals();
                app.browsers.sweep(&app);
                app.interactions.prune().await;
                app.side.expire(&app).await;
            }
        }
    }
}

pub(crate) async fn run(app: Shared) {
    let mut collector = gc::Collector::default();
    let mut timer = tokio::time::interval(INTERVAL);
    timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            biased;
            () = app.stop.cancelled() => break,
            _ = timer.tick() => {
                if let Err(error) = maintain(&app, &mut collector, OffsetDateTime::now_utc()).await {
                    eprintln!("owlagent: retention sweep deferred: {error}");
                }
            }
        }
    }
}

#[test]
fn deleting_a_representative_worker_preserves_the_recipients_lifecycle_outcomes() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut db = Connection::open(dir.path().join("state.db"))?;
    crate::migrations::apply(&mut db)?;
    let tx = db.transaction()?;
    for (id, role, owner) in [
        ("coord", "coordinator", None),
        ("one", "worker", Some("coord")),
        ("two", "worker", Some("coord")),
    ] {
        tx.execute("INSERT INTO threads(thread_id,lineage_id,kind,role,coordinator_thread_id,created_at,updated_at,activity_at,touched_at)
            VALUES(?1,?1,'root',?2,?3,'now','now','now','now')", params![id,role,owner])?;
    }
    crate::thread_bus::worker_settled(&tx, "one", "first", "failed", "now")?;
    crate::thread_bus::worker_settled(&tx, "two", "second", "failed", "now")?;
    tx.execute(
        "INSERT INTO thread_mailbox(message_id,to_thread_id,from_thread_id,kind,body,created_at)
        VALUES('outbound','coord','two','task','ordinary authored message','now')",
        [],
    )?;
    delete_rows(&tx, &["two".into()])?;
    let pending = crate::thread_bus::pending(&tx, "coord")?;
    assert_eq!(pending.len(), 1);
    let message: serde_json::Value = serde_json::from_str(&pending[0].text())?;
    assert_eq!(message["from_thread_id"], "two");
    assert_eq!(message["meta"]["one"]["run_id"], "first");
    assert_eq!(message["meta"]["two"]["run_id"], "second");
    tx.commit()?;
    Ok(())
}

#[tokio::test]
async fn stale_pending_mail_does_not_protect_a_thread_and_clear_discards_it() -> Result<()> {
    use crate::tests::{Server, data};
    use serde_json::json;
    let dir = tempfile::tempdir()?;
    let (server, app) = Server::inspected(dir.path()).await;
    let thread = data(server.post("threads", &json!({}))).await;
    let id = thread["thread_id"].as_str().unwrap().to_owned();
    let target = id.clone();
    app.db.write(move |db| {
        db.execute("INSERT INTO thread_mailbox(message_id,to_thread_id,kind,body,created_at,recipient_lineage_id)
            VALUES('stale',?1,'subagent_progress','fixture',?2,'old-lineage')",
            params![target, crate::now()?])?;
        assert_eq!(crate::threads::find(db, &target)?.pending_mailbox_count, 0);
        assert!(!protected(db, &target)?);
        db.execute("INSERT INTO thread_mailbox(message_id,to_thread_id,kind,body,created_at,recipient_lineage_id)
            SELECT 'pending',thread_id,'subagent_terminal','fixture',?2,lineage_id FROM threads WHERE thread_id=?1",
            params![target, crate::now()?])?;
        assert_eq!(crate::threads::find(db, &target)?.pending_mailbox_count, 1);
        assert!(protected(db, &target)?);
        Ok(())
    }).await?;
    let cleared = data(server.post(
        &format!("threads/{id}/clear-context"),
        &json!({"expected_cut_id":null,"writer_epoch":thread["writer_epoch"]}),
    ))
    .await;
    assert_eq!(cleared["pending_mailbox_count"], 0);
    assert_eq!(
        app.db
            .read(move |db| Ok(db.query_row(
                "SELECT count(*) FROM thread_mailbox WHERE to_thread_id=?",
                [id],
                |row| row.get::<_, u64>(0)
            )?))
            .await?,
        0
    );
    drop(app);
    server.stop().await;
    Ok(())
}

#[tokio::test]
async fn fresh_store_sweeps_without_mcp_app_references() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let (server, app) = crate::tests::Server::inspected(dir.path()).await;
    let kind = crate::cas::Kind::Computer;
    let bytes = b"unreachable fixture blob";
    let lease = app.db.cas.store(kind, bytes)?;
    let path = app
        .db
        .cas
        .directory(kind)
        .join(format!("{}.json", lease.digest()));
    drop(lease);
    assert!(path.exists());
    assert!(app.db.cas.directory(crate::cas::Kind::McpApp).is_dir());
    let mut collector = gc::Collector::default();
    let now = OffsetDateTime::now_utc();
    maintain(&app, &mut collector, now).await?;
    maintain(&app, &mut collector, now + time::Duration::hours(2)).await?;
    assert!(!path.exists());
    drop(app);
    server.stop().await;
    Ok(())
}
