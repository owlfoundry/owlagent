//! Durable collaboration shared by the Native and ACP tool surfaces.
use crate::{
    http::{ApiResult, Shared, fail, require},
    now, runs,
    threads::{self, new_id},
};
use anyhow::Result;
use axum::{
    Json, Router,
    extract::{Path, State},
    http::StatusCode as Code,
    routing::post,
};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use owlagent_protocol::{
    CreateThread, GoalStatus, MailboxDelivery, MailboxMode, Thread, ThreadKind, ThreadRole,
};
use rusqlite::{Connection, OptionalExtension, params};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex, Weak},
};
use tokio::sync::{Mutex as AsyncMutex, OwnedMutexGuard};

pub(crate) fn discard_stale_mail(tx: &Connection, thread: &str) -> Result<()> {
    tx.execute(
        "DELETE FROM thread_mailbox WHERE to_thread_id=?1 AND delivered_at IS NULL
         AND recipient_lineage_id<>(SELECT lineage_id FROM threads WHERE thread_id=?1)",
        [thread],
    )?;
    Ok(())
}

#[derive(Default)]
pub struct ThreadBus {
    gates: Mutex<HashMap<String, Weak<AsyncMutex<()>>>>,
    activities: Arc<Mutex<HashMap<String, usize>>>,
    closing: Arc<Mutex<std::collections::HashSet<String>>>,
}

pub(crate) struct ClosingFamily {
    ids: Vec<String>,
    closing: Arc<Mutex<std::collections::HashSet<String>>>,
}
impl Drop for ClosingFamily {
    fn drop(&mut self) {
        let mut closing = self.closing.lock().unwrap();
        for id in &self.ids {
            closing.remove(id);
        }
    }
}

pub(crate) struct Activity {
    id: String,
    activities: Arc<Mutex<HashMap<String, usize>>>,
}

impl Drop for Activity {
    fn drop(&mut self) {
        let mut state = self.activities.lock().unwrap();
        let count = state.get_mut(&self.id).expect("registered activity");
        *count -= 1;
        if *count == 0 {
            state.remove(&self.id);
        }
    }
}

#[derive(Clone)]
pub struct Source {
    pub thread: String,
    pub run: String,
}

impl Source {
    pub fn authorize(&self, db: &Connection) -> Result<Thread> {
        let thread = ordinary_root(db, &self.thread)?;
        require(!thread.archived, Code::FORBIDDEN)?;
        require(
            db.query_row(
                "SELECT EXISTS(SELECT 1 FROM runs WHERE thread_id=? AND run_id=?
            AND writer_epoch=? AND ended_at IS NULL AND status IN ('running','waiting_approval'))",
                params![self.thread, self.run, thread.writer_epoch],
                |r| r.get(0),
            )?,
            Code::FORBIDDEN,
        )?;
        Ok(thread)
    }
}

#[derive(Default, Deserialize)]
pub struct ThreadFilter {
    project_id: Option<String>,
    #[serde(default)]
    projectless: bool,
    coordinator_thread_id: Option<String>,
    active_only: Option<bool>,
    query: Option<String>,
    #[serde(default)]
    include_archived: bool,
    limit: Option<u32>,
    cursor: Option<String>,
}

pub struct CreateChat {
    pub worker: bool,
    pub coordinator: bool,
    pub project: Option<String>,
    pub explicit_project: bool,
    pub title: Option<String>,
    pub agent: Option<String>,
    pub model: Option<String>,
    pub task: Option<String>,
}

pub(crate) fn ordinary_root(db: &Connection, id: &str) -> Result<Thread> {
    require(
        db.query_row(
            "SELECT EXISTS(SELECT 1 FROM ordinary_visible_roots WHERE thread_id=?)",
            [id],
            |r| r.get(0),
        )?,
        Code::NOT_FOUND,
    )?;
    threads::find(db, id)
}

fn visible(source: &Thread, target: &Thread) -> bool {
    if source.kind != ThreadKind::Root || target.kind != ThreadKind::Root {
        return false;
    }
    match source.role {
        ThreadRole::Worker => {
            target.thread_id == source.thread_id
                || source.coordinator_thread_id.as_deref() == Some(&target.thread_id)
        }
        ThreadRole::Coordinator | ThreadRole::Ordinary => {
            target.role != ThreadRole::Worker
                || source.role == ThreadRole::Coordinator
                    && target.coordinator_thread_id.as_deref() == Some(&source.thread_id)
        }
    }
}

impl ThreadBus {
    pub(crate) fn closing(&self, id: &str) -> bool {
        self.closing.lock().unwrap().contains(id)
    }

    // Caller holds all sorted family admission gates until the closing fence is installed.
    pub(crate) fn close_family(&self, ids: &[String]) -> Result<ClosingFamily> {
        let mut closing = self.closing.lock().unwrap();
        require(ids.iter().all(|id| !closing.contains(id)), Code::CONFLICT)?;
        closing.extend(ids.iter().cloned());
        Ok(ClosingFamily {
            ids: ids.to_vec(),
            closing: self.closing.clone(),
        })
    }
    fn gate(&self, id: &str) -> Arc<AsyncMutex<()>> {
        let mut gates = self.gates.lock().unwrap();
        if let Some(gate) = gates.get(id).and_then(Weak::upgrade) {
            gate
        } else {
            gates.retain(|_, gate| gate.strong_count() != 0);
            let gate = Arc::new(AsyncMutex::new(()));
            gates.insert(id.to_owned(), Arc::downgrade(&gate));
            gate
        }
    }

    pub async fn lock(&self, id: &str) -> OwnedMutexGuard<()> {
        self.gate(id).lock_owned().await
    }

    pub(crate) fn try_lock(&self, id: &str) -> Option<OwnedMutexGuard<()>> {
        self.gate(id).try_lock_owned().ok()
    }

    pub(crate) fn activity(&self, id: &str) -> Activity {
        *self
            .activities
            .lock()
            .unwrap()
            .entry(id.to_owned())
            .or_default() += 1;
        Activity {
            id: id.to_owned(),
            activities: self.activities.clone(),
        }
    }

    pub(crate) fn busy(&self, id: &str) -> bool {
        self.activities.lock().unwrap().contains_key(id)
    }

    pub async fn list(app: &Shared, source: Source, filter: ThreadFilter) -> Result<Value> {
        require(
            !(filter.projectless && filter.project_id.is_some()),
            Code::BAD_REQUEST,
        )?;
        let limit = filter.limit.unwrap_or(20);
        require((1..=100).contains(&limit), Code::BAD_REQUEST)?;
        let (time, id) = filter
            .cursor
            .as_deref()
            .map(|token| {
                require(token.len() <= 512, Code::BAD_REQUEST)?;
                let bytes = URL_SAFE_NO_PAD
                    .decode(token)
                    .map_err(|_| fail(Code::BAD_REQUEST))?;
                serde_json::from_slice::<(String, String)>(&bytes)
                    .map_err(|_| fail(Code::BAD_REQUEST))
            })
            .transpose()?
            .unzip();
        let rows = app.db.read(move |db| {
            let own = source.authorize(db)?;
            let mut statement = db.prepare_cached(&format!("{} WHERE
                CASE ?1 WHEN 'worker' THEN thread_id IN (?2,?3)
                    WHEN 'coordinator' THEN role!='worker' OR coordinator_thread_id=?2
                    ELSE role!='worker' END
                AND (?4 IS NULL OR project_id=?4) AND (NOT ?5 OR project_id IS NULL)
                AND (?6 IS NULL OR coordinator_thread_id=?6) AND (?7 OR NOT archived)
                AND (?8 IS NULL OR EXISTS(SELECT 1 FROM runs r WHERE r.thread_id=threads.thread_id AND r.ended_at IS NULL)=?8)
                AND (?9 IS NULL OR instr(lower(coalesce(title,'')||' '||coalesce(latest_input_excerpt,'')),lower(?9))>0)
                AND (?10 IS NULL OR (touched_at,thread_id)<(?10,?11))
                ORDER BY touched_at DESC,thread_id DESC LIMIT ?12", threads::ordinary_select()))?;
            Ok(statement.query_map(params![own.role.as_str(),own.thread_id,own.coordinator_thread_id,
                filter.project_id,filter.projectless,filter.coordinator_thread_id,filter.include_archived,
                filter.active_only,filter.query,time,id,limit+1], threads::row)?.collect::<rusqlite::Result<Vec<_>>>()?)
        }).await?;
        let mut rows = rows;
        let next_cursor = if rows.len() > limit as usize {
            rows.pop();
            rows.last().map(|row| {
                URL_SAFE_NO_PAD.encode(json!([row.touched_at, row.thread_id]).to_string())
            })
        } else {
            None
        };
        Ok(json!({"threads":rows,"next_cursor":next_cursor}))
    }

    pub async fn get(app: &Shared, source: Source, id: String) -> Result<Value> {
        app.db.read(move |db| {
            let own = source.authorize(db)?;
            let target = ordinary_root(db, &id)?;
            require(visible(&own, &target), Code::NOT_FOUND)?;
            let activity = db.query_row("SELECT run_id,status FROM runs WHERE thread_id=? AND ended_at IS NULL ORDER BY segment_index DESC LIMIT 1", [&id], |r| {
                Ok(json!({"receipt_id":r.get::<_,String>(0)?,"state":r.get::<_,String>(1)?}))
            }).optional()?;
            let mut value = serde_json::to_value(target)?;
            value["root_activity"] = activity.unwrap_or_else(|| json!({"state":"inactive"}));
            Ok(value)
        }).await
    }

    pub async fn stop(app: &Shared, source: Source, id: String, receipt: String) -> Result<Value> {
        let _gate = app.thread_bus.lock(&id).await;
        let key = id.clone();
        let expected = receipt.clone();
        app.db.read(move |db| {
            let own = source.authorize(db)?;
            require(own.role != ThreadRole::Worker && own.thread_id != key, Code::FORBIDDEN)?;
            let target = ordinary_root(db, &key)?;
            require(visible(&own, &target) && !target.archived, Code::NOT_FOUND)?;
            require(db.query_row("SELECT EXISTS(SELECT 1 FROM runs WHERE thread_id=?1 AND run_id=?2 AND ended_at IS NULL)", params![key,expected], |r|r.get(0))?, Code::CONFLICT)
        }).await?;
        runs::require_prompt_owner(app, &id, &receipt, false).await?;
        runs::cancel_exact(app.clone(), id.clone(), receipt.clone(), None, false).await?;
        Ok(json!({"thread_id":id,"receipt_id":receipt,"stop_requested":true}))
    }

    pub async fn create(app: &Shared, source: Source, args: CreateChat) -> Result<Value> {
        let (created, message) = threads::create_root(
            app,
            CreateThread {
                title: args.title,
                project_id: args.project,
                ..Default::default()
            },
            Some(threads::Spawn {
                owner: threads::SpawnOwner::Active(source),
                worker: args.worker,
                independent_coordinator: args.coordinator,
                explicit_project: args.explicit_project,
                agent: args.agent,
                model: args.model,
                task: args.task,
            }),
        )
        .await?;
        let id = created.thread_id;
        let mut result = json!({"ok":true,"thread_id":id,"thread_url":format!("/threads/{id}"),"admitted":false});
        if let Some(message) = message {
            match Self::delivery(app, id, message).await {
                Ok(delivery) => {
                    result["admitted"] = delivery.run_id.is_some().into();
                    if delivery.run_id.is_none() {
                        result["admission_error"] = "initial_prompt_pending_in_mailbox".into();
                    }
                    result["admission"] = serde_json::to_value(delivery)?;
                }
                Err(error) => {
                    eprintln!("owlagent: initial mailbox delivery unavailable: {error}");
                    result["admission_error"] = "initial_admission_unavailable".into();
                }
            }
        }
        Ok(result)
    }

    pub async fn post_to_inbox(
        app: &Shared,
        source: Source,
        call: String,
        entry: owlagent_protocol::PostInbox,
    ) -> Result<owlagent_protocol::InboxItem> {
        crate::inbox::publish(app, source.thread.clone(), Some((source, call)), entry).await
    }

    pub async fn link_thread_resource(
        app: &Shared,
        source: Source,
        resource: owlagent_protocol::LinkResource,
    ) -> Result<owlagent_protocol::ThreadLink> {
        crate::inbox::put_link(app, source.thread.clone(), Some(source), resource).await
    }

    pub async fn unlink_thread_resource(
        app: &Shared,
        source: Source,
        resource: owlagent_protocol::LinkResource,
    ) -> Result<bool> {
        crate::inbox::remove_link(app, source.thread.clone(), Some(source), resource).await
    }

    pub async fn send(
        app: &Shared,
        source: Source,
        id: String,
        kind: &str,
        body: String,
    ) -> Result<MailboxDelivery> {
        let kind = match kind {
            "task" => "task",
            "report" => "report",
            _ => return Err(fail(Code::BAD_REQUEST)),
        };
        let target = id.clone();
        let state = app.clone();
        let message = app
            .db
            .write(move |tx| {
                let own = source.authorize(tx)?;
                let recipient = ordinary_root(tx, &target)?;
                require(
                    visible(&own, &recipient) && !recipient.archived,
                    Code::NOT_FOUND,
                )?;
                require(
                    own.role != ThreadRole::Worker
                        || own.coordinator_thread_id.as_deref() == Some(target.as_str()),
                    Code::FORBIDDEN,
                )?;
                require(
                    !state.thread_bus.closing(&target) && !state.thread_bus.closing(&source.thread),
                    Code::CONFLICT,
                )?;
                insert(tx, &target, Some(&source), kind, &body)
            })
            .await?;
        Self::delivery(app, id, message).await
    }

    async fn delivery(app: &Shared, id: String, message: String) -> Result<MailboxDelivery> {
        app.hub.invalidate("thread", &id);
        let state = app.clone();
        let target = id.clone();
        // Enqueue is the durable acceptance boundary. A losing admission leaves the row pending.
        let outcome = app
            .tasks
            .spawn(async move { Self::drain(&state, &target, false).await })
            .await;
        if let Ok(Err(error)) = outcome {
            eprintln!("owlagent: mailbox drain deferred: {error}");
        }
        app.db.read(move |db| {
            let sent: Option<String> = db.query_row("SELECT delivered_run_id FROM thread_mailbox WHERE message_id=?", [&message], |r| r.get(0))?;
            let mode = match sent.as_ref() {
                None => MailboxMode::Queued,
                Some(run) => {
                    if db.query_row("SELECT EXISTS(SELECT 1 FROM steering_submissions WHERE run_id=?1 AND submission_id='mailbox:'||?2 AND state='accepted')", params![run, message], |r| r.get::<_, bool>(0))? {
                        MailboxMode::Steered
                    } else { MailboxMode::Run }
                }
            };
            Ok(MailboxDelivery { mode, run_id: sent })
        }).await
    }

    #[expect(
        clippy::too_many_lines,
        reason = "one Thread gate orders cleanup, steering, and mailbox admission"
    )]
    pub fn drain<'a>(
        app: &'a Shared,
        id: &'a str,
        explicit: bool,
    ) -> owlagent::BoxFuture<'a, Result<MailboxDelivery>> {
        Box::pin(async move {
            let queued = MailboxDelivery {
                mode: MailboxMode::Queued,
                run_id: None,
            };
            let _gate = app.thread_bus.lock(id).await;
            if app.thread_bus.closing(id) {
                return Ok(queued);
            }
            let key = id.to_owned();
            let Some((thread, active, mut next_goal)) = app
                .db
                .read(move |db| {
                    if explicit {
                        threads::require_root(db, &key)?;
                    }
                    let active = db
                        .query_row(
                            "SELECT run_id,status FROM runs WHERE thread_id=? AND ended_at IS NULL",
                            [&key],
                            |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)),
                        )
                        .optional()?;
                    let thread = threads::find(db, &key)?;
                    if thread.kind != ThreadKind::Root || thread.archived {
                        return Ok(None);
                    }
                    let goal = if active.is_some()
                        || thread
                            .goal
                            .as_ref()
                            .is_some_and(|g| g.prompt_run_id.is_some())
                    {
                        None
                    } else {
                        crate::goal::next(db, &thread)?
                    };
                    Ok(Some((thread, active, goal)))
                })
                .await?
            else {
                return Ok(queued);
            };
            if let Some(root) = thread
                .goal
                .as_ref()
                .filter(|g| crate::goal::active(g))
                .and_then(|g| g.prompt_run_id.as_deref())
                && !app.hub.owns_goal(id, root)
            {
                runs::stop_orphaned_goal(
                    app,
                    &thread,
                    active.as_ref().map(|(run, _)| run.as_str()),
                )
                .await?;
                return Ok(queued);
            }
            if let Some((run, status)) = active {
                if status != "running" || !runs::native_steering(app, id, &run) {
                    return Ok(queued);
                }
                let key = id.to_owned();
                let messages = app
                    .db
                    .read(move |db| pending_batch(db, &key, Batch::Steering))
                    .await?;
                let mut steered = false;
                for message in &messages {
                    if runs::steer_mailbox(app, id, &run, message).await.is_err() {
                        break;
                    }
                    steered = true;
                }
                return Ok(if steered {
                    MailboxDelivery {
                        mode: MailboxMode::Steered,
                        run_id: Some(run),
                    }
                } else {
                    queued
                });
            }
            // A waiting Coordinator can consume explicit input or tool results
            // without spending a Goal iteration while its Workers are active.
            let mut carry_goal = false;
            if next_goal.is_none() && thread.goal.as_ref().is_some_and(crate::goal::active) {
                let key = id.to_owned();
                if app
                    .db
                    .write(move |tx| crate::goal::close_exhausted_wait(tx, &key))
                    .await?
                {
                    app.hub.invalidate("thread", id);
                } else if thread.role == ThreadRole::Coordinator
                    && thread
                        .goal
                        .as_ref()
                        .is_some_and(|goal| goal.status == GoalStatus::Waiting)
                {
                    next_goal = crate::goal::carry(&thread);
                    carry_goal = true;
                } else {
                    return Ok(queued);
                }
            }
            let key = id.to_owned();
            let choose_when_no_followup = !explicit && !thread.auto_followup && next_goal.is_none();
            let only_tools = !explicit
                && (carry_goal
                    || (choose_when_no_followup && !thread.config.workspace_roots.is_empty()));
            let messages = app
                .db
                .read(move |db| {
                    let batch = if only_tools
                        || (choose_when_no_followup && !has_pending_steering(db, &key)?)
                    {
                        Batch::ToolExecution
                    } else {
                        Batch::All
                    };
                    pending_batch(db, &key, batch)
                })
                .await?;
            if messages.is_empty() && (next_goal.is_none() || carry_goal) {
                return Ok(queued);
            }
            let run =
                runs::start_mailbox(app.clone(), id.to_owned(), messages, next_goal, carry_goal)
                    .await?;
            Ok(MailboxDelivery {
                mode: MailboxMode::Run,
                run_id: Some(run.run_id),
            })
        })
    }

    pub async fn recover(app: &Shared, planned: bool) -> Result<()> {
        let inbox = app.db.read(move |db| {
            Ok(db.prepare("SELECT to_thread_id FROM thread_mailbox WHERE delivered_at IS NULL
                UNION SELECT t.thread_id FROM threads t WHERE (SELECT json_extract(r.goal_json,'$.status')
                FROM runs r WHERE r.thread_id=t.thread_id AND r.history_revision=t.history_revision AND r.purpose!='manual_compact' ORDER BY r.rowid DESC LIMIT 1) IN ('running','waiting')")?
                .query_map([], |r| r.get::<_, String>(0))?.collect::<rusqlite::Result<Vec<_>>>()?)
        }).await?;
        for id in inbox {
            let key = id.clone();
            let thread = app.db.read(move |db| threads::find(db, &key)).await?;
            app.hub.invalidate("thread", &id);
            if planned
                || thread
                    .goal
                    .is_some_and(|g| matches!(g.status, GoalStatus::Running | GoalStatus::Waiting))
            {
                Self::schedule(app, id);
            }
        }
        Ok(())
    }

    pub fn schedule(app: &Shared, id: String) {
        if app.stop.is_cancelled() || app.thread_bus.closing(&id) {
            return;
        }
        let state = app.clone();
        app.tasks.spawn(async move {
            if let Err(error) = Self::drain(&state, &id, false).await {
                eprintln!("owlagent: mailbox drain deferred: {error}");
            }
        });
    }
}

const QUEUE_ROWS: usize = 128;
const QUEUE_BYTES: usize = 2 * 1024 * 1024;
const BATCH_ROWS: usize = 16;
const BATCH_BYTES: usize = 512 * 1024;

pub fn insert(
    db: &Connection,
    id: &str,
    source: Option<&Source>,
    kind: &str,
    body: &str,
) -> Result<String> {
    check_message(body)?;
    // Charge serialized bodies plus metadata and envelope overhead. The count
    // and byte budgets are evaluated in the same writer as admission.
    let (count, bytes): (usize, usize) = db
        .prepare_cached(
            "SELECT count(*), coalesce(sum(
        length(CAST(json_quote(body) AS BLOB)) + length(CAST(meta_json AS BLOB))
        + coalesce(length(from_thread_id),0) + coalesce(length(from_run_id),0) + 128),0)
        FROM thread_mailbox WHERE to_thread_id=? AND delivered_at IS NULL",
        )?
        .query_row([id], |row| Ok((row.get(0)?, row.get(1)?)))?;
    let size =
        serde_json::to_vec(body)?.len() + 130 + source.map_or(0, |s| s.thread.len() + s.run.len());
    if count >= QUEUE_ROWS || bytes.saturating_add(size) > QUEUE_BYTES {
        return Err(crate::http::ApiError(Code::TOO_MANY_REQUESTS, Some("mailbox_full")).into());
    }
    let message = new_id("message");
    db.execute("INSERT INTO thread_mailbox(message_id,to_thread_id,from_thread_id,from_run_id,kind,body,created_at)
        VALUES(?,?,?,?,?,?,?)", params![message, id, source.map(|s| &s.thread), source.map(|s| &s.run), kind, body, now()?])?;
    Ok(message)
}

fn check_message(body: &str) -> Result<()> {
    require(
        !body.trim().is_empty() && body.len() <= 16_384,
        Code::BAD_REQUEST,
    )
}

pub struct Pending {
    pub id: String,
    kind: String,
    from: Option<String>,
    run: Option<String>,
    body: String,
    meta: Value,
}

impl Pending {
    pub fn tool_activity(&self) -> Option<Value> {
        (self.kind == "tool_execution").then(|| {
            json!({
                "text": self.body, "_meta": self.meta,
            })
        })
    }

    pub fn text(&self) -> String {
        json!({"kind": self.kind, "from_thread_id": self.from, "from_run_id": self.run,
            "body": self.body, "meta": self.meta})
        .to_string()
    }
}

const PENDING_ROWS: &str = "FROM thread_mailbox WHERE to_thread_id=?1 AND delivered_at IS NULL
    AND (recipient_lineage_id IS NULL OR recipient_lineage_id=(SELECT lineage_id FROM threads WHERE thread_id=?1))";
const STEERABLE: &str = "kind NOT IN ('lifecycle','tool_execution')";

#[derive(Clone, Copy)]
enum Batch {
    All,
    Steering,
    ToolExecution,
}

fn has_pending_steering(db: &Connection, id: &str) -> Result<bool> {
    Ok(db
        .prepare_cached(&format!(
            "SELECT EXISTS(SELECT 1 {PENDING_ROWS} AND {STEERABLE})"
        ))?
        .query_row([id], |row| row.get(0))?)
}

pub fn pending(db: &Connection, id: &str) -> Result<Vec<Pending>> {
    pending_batch(db, id, Batch::All)
}

fn pending_batch(db: &Connection, id: &str, batch: Batch) -> Result<Vec<Pending>> {
    let kind = match batch {
        Batch::All => "1",
        Batch::Steering => STEERABLE,
        Batch::ToolExecution => "kind='tool_execution'",
    };
    let mut query = db.prepare_cached(&format!(
        "SELECT message_id,kind,from_thread_id,from_run_id,body,meta_json
        {PENDING_ROWS} AND {kind} ORDER BY created_at,rowid LIMIT ?2"
    ))?;
    let mut rows = query.query(params![id, BATCH_ROWS])?;
    let mut pending = vec![];
    let mut bytes = 32;
    while let Some(r) = rows.next()? {
        let message = Pending {
            id: r.get(0)?,
            kind: r.get(1)?,
            from: r.get(2)?,
            run: r.get(3)?,
            body: r.get(4)?,
            meta: serde_json::from_str(&r.get::<_, String>(5)?)?,
        };
        bytes += message.text().len() + 1;
        if bytes > BATCH_BYTES {
            break;
        }
        pending.push(message);
    }
    Ok(pending)
}

pub fn message_block(messages: &[Pending]) -> String {
    format!(
        "<thread-mailbox>\n{}\n</thread-mailbox>",
        messages
            .iter()
            .map(Pending::text)
            .collect::<Vec<_>>()
            .join("\n")
    )
}

pub fn delivered(
    db: &Connection,
    thread: &str,
    run: &str,
    message: &str,
    at: &str,
) -> Result<usize> {
    Ok(db.execute(
        "UPDATE thread_mailbox SET delivered_at=?, delivered_run_id=?
        WHERE to_thread_id=? AND message_id=? AND delivered_at IS NULL",
        params![at, run, thread, message],
    )?)
}

pub fn claim(db: &Connection, thread: &str, run: &str, message: &Pending, at: &str) -> Result<()> {
    // Worker settlement can coalesce new information into an existing lifecycle
    // row while a Run is preparing. Admit only the snapshot actually prompted.
    let changed = db.execute(
        "UPDATE thread_mailbox SET delivered_at=?, delivered_run_id=?
        WHERE to_thread_id=? AND message_id=? AND delivered_at IS NULL AND meta_json=?",
        params![at, run, thread, message.id, message.meta.to_string()],
    )?;
    require(changed == 1, Code::CONFLICT)
}

const MAILBOX_CLAIMS: &str =
    "SELECT m.message_id,m.to_thread_id,m.kind,m.meta_json FROM thread_mailbox m
    JOIN runs r ON r.run_id=m.delivered_run_id WHERE r.dispatched=0";
const PRE_DISPATCH_ORDER: &str = " AND NOT EXISTS(SELECT 1 FROM steering_submissions s WHERE s.run_id=r.run_id
    AND s.submission_id='mailbox:'||m.message_id AND s.state='accepted') ORDER BY m.created_at DESC,m.rowid DESC";

pub(crate) fn release_claims_sql(single_run: bool) -> String {
    let selector = if single_run {
        " AND m.delivered_run_id=?1"
    } else {
        " AND r.safe_failure_json=json_object('code','daemon_restarted')"
    };
    format!("{MAILBOX_CLAIMS}{selector}{PRE_DISPATCH_ORDER}")
}

pub fn release_before_dispatch(db: &Connection, run: Option<&str>) -> Result<usize> {
    // A consolidated Run can fail between claiming and its first dispatch.
    // Live steering receipts have their own durable acceptance evidence.
    let claims = db
        .prepare_cached(&release_claims_sql(run.is_some()))?
        .query_map(rusqlite::params_from_iter(run), |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for (id, thread, kind, metadata) in &claims {
        if kind == "lifecycle"
            && db.execute(
                "UPDATE thread_mailbox SET meta_json=json_patch(?1,meta_json)
            WHERE to_thread_id=?2 AND kind='lifecycle' AND delivered_at IS NULL",
                params![metadata, thread],
            )? != 0
        {
            db.execute("DELETE FROM thread_mailbox WHERE message_id=?", [id])?;
        } else {
            db.execute("UPDATE thread_mailbox SET delivered_at=NULL,delivered_run_id=NULL WHERE message_id=?", [id])?;
        }
    }
    Ok(claims.len())
}

pub fn worker_settled(
    db: &Connection,
    worker: &str,
    run: &str,
    status: &str,
    at: &str,
) -> Result<Option<String>> {
    let coordinator: Option<String> = db
        .query_row(
            "SELECT coordinator_thread_id FROM threads WHERE thread_id=? AND role='worker'",
            [worker],
            |r| r.get(0),
        )
        .optional()?
        .flatten();
    let Some(coordinator) = coordinator else {
        return Ok(None);
    };
    let reported: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM thread_mailbox WHERE from_thread_id=? AND from_run_id=? AND kind='report')", params![worker, run], |r| r.get(0))?;
    let existing: Option<(String,String)> = db.query_row("SELECT message_id,meta_json FROM thread_mailbox WHERE to_thread_id=? AND kind='lifecycle' AND delivered_at IS NULL", [&coordinator], |r| Ok((r.get(0)?,r.get(1)?))).optional()?;
    if status == "completed" && reported {
        if let Some((id, raw)) = existing {
            let mut metadata: serde_json::Map<String, Value> = serde_json::from_str(&raw)?;
            if metadata.remove(worker).is_some() {
                if let Some((other, outcome)) = metadata.iter().next() {
                    db.execute("UPDATE thread_mailbox SET from_thread_id=?, from_run_id=?, meta_json=? WHERE message_id=?",
                        params![other, outcome["run_id"].as_str(), serde_json::to_string(&metadata)?, id])?;
                } else {
                    db.execute("DELETE FROM thread_mailbox WHERE message_id=?", [id])?;
                }
            }
        }
        return Ok(Some(coordinator));
    }
    let update = json!({"run_id":run,"status":status});
    if let Some((id, raw)) = existing {
        let mut metadata: Value = serde_json::from_str(&raw)?;
        metadata[worker] = update;
        db.execute("UPDATE thread_mailbox SET from_thread_id=?, from_run_id=?, meta_json=? WHERE message_id=?", params![worker, run, metadata.to_string(), id])?;
    } else {
        db.execute("INSERT INTO thread_mailbox(message_id,to_thread_id,from_thread_id,from_run_id,kind,body,meta_json,created_at)
            VALUES(?,?,?,?,'lifecycle','Managed worker run settled',?,?)", params![new_id("message"), coordinator, worker, run, json!({worker:update}).to_string(), at])?;
    }
    Ok(Some(coordinator))
}

pub fn routes() -> Router<Shared> {
    Router::new().route("/threads/{id}/mailbox/drain", post(drain_http))
}

async fn drain_http(
    State(app): State<Shared>,
    Path(id): Path<String>,
) -> ApiResult<Json<MailboxDelivery>> {
    Ok(Json(ThreadBus::drain(&app, &id, true).await?))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn state() -> (tempfile::TempDir, Connection) {
        let dir = tempfile::tempdir().unwrap();
        let mut db = Connection::open(dir.path().join("state.db")).unwrap();
        crate::migrations::apply(&mut db).unwrap();
        for (id, kind, role, owner) in [
            ("root", "root", "ordinary", None),
            ("coord", "root", "coordinator", None),
            ("other", "root", "coordinator", None),
            ("one", "root", "worker", Some("coord")),
            ("two", "root", "worker", Some("coord")),
            ("child", "async_child", "ordinary", None),
        ] {
            db.execute("INSERT INTO threads(thread_id,lineage_id,kind,role,coordinator_thread_id,parent_thread_id,created_at,updated_at,activity_at,touched_at,auto_followup)
                VALUES(?1,?1,?2,?3,?4,?5,'now','now','now','now',?2='root')", params![id,kind,role,owner,(kind == "async_child").then_some("root")]).unwrap();
            db.execute("INSERT INTO thread_configs(thread_id,agent_id,environment_profile_id) VALUES(?,'default','local')", [id]).unwrap();
        }
        (dir, db)
    }

    #[test]
    fn active_approval_does_not_revoke_sibling_tool_authority() {
        let (_dir, db) = state();
        db.execute("INSERT INTO runs(run_id,thread_id,instance_id,writer_epoch,composition_digest,status,started_at)
            VALUES('acp','coord','daemon',0,'fixture','waiting_approval','now')", []).unwrap();
        let source = Source {
            thread: "coord".into(),
            run: "acp".into(),
        };
        assert_eq!(source.authorize(&db).unwrap().role, ThreadRole::Coordinator);
        db.execute(
            "UPDATE threads SET writer_epoch=1 WHERE thread_id='coord'",
            [],
        )
        .unwrap();
        assert!(source.authorize(&db).is_err());
    }

    #[test]
    fn visibility_is_role_scoped() {
        let (_dir, db) = state();
        for (from, allowed) in [
            ("root", &["root", "coord", "other"][..]),
            ("coord", &["root", "coord", "other", "one", "two"]),
            ("other", &["root", "coord", "other"]),
            ("one", &["coord", "one"]),
            ("two", &["coord", "two"]),
            ("child", &[]),
        ] {
            let source = threads::find(&db, from).unwrap();
            for to in ["root", "coord", "other", "one", "two", "child"] {
                assert_eq!(
                    visible(&source, &threads::find(&db, to).unwrap()),
                    allowed.contains(&to),
                    "{from} -> {to}"
                );
            }
        }
    }

    #[test]
    fn reports_suppress_success_wakes_and_failures_coalesce_with_fenced_claims() {
        let (_dir, db) = state();
        let report = insert(
            &db,
            "coord",
            Some(&Source {
                thread: "one".into(),
                run: "reported".into(),
            }),
            "report",
            "done",
        )
        .unwrap();
        delivered(&db, "coord", "received", &report, "now").unwrap();
        worker_settled(&db, "one", "reported", "completed", "now").unwrap();
        assert!(pending(&db, "coord").unwrap().is_empty());
        worker_settled(&db, "two", "silent", "completed", "now").unwrap();
        let old = pending(&db, "coord").unwrap();
        worker_settled(&db, "one", "reported", "failed", "now").unwrap();
        assert!(claim(&db, "coord", "wake", &old[0], "now").is_err());
        let current = pending(&db, "coord").unwrap();
        assert_eq!(current.len(), 1);
        assert_eq!(old[0].id, current[0].id);
        assert_eq!(current[0].meta["one"]["status"], "failed");
        assert_eq!(current[0].meta["two"]["status"], "completed");
        claim(&db, "coord", "wake", &current[0], "now").unwrap();
        assert!(pending(&db, "coord").unwrap().is_empty());
    }

    #[test]
    fn reported_success_clears_all_stale_lifecycle_states_for_only_that_worker() {
        let (_dir, db) = state();
        let report = insert(
            &db,
            "coord",
            Some(&Source {
                thread: "one".into(),
                run: "reported".into(),
            }),
            "report",
            "done",
        )
        .unwrap();
        delivered(&db, "coord", "received", &report, "now").unwrap();
        worker_settled(&db, "one", "unreported", "completed", "now").unwrap();
        worker_settled(&db, "one", "reported", "completed", "now").unwrap();
        assert!(pending(&db, "coord").unwrap().is_empty());

        worker_settled(&db, "two", "other", "failed", "now").unwrap();
        for status in ["failed", "cancelled", "provider_suspended", "completed"] {
            worker_settled(&db, "one", "stale", status, "now").unwrap();
            worker_settled(&db, "one", "reported", "completed", "now").unwrap();
            let queue = pending(&db, "coord").unwrap();
            assert_eq!(queue.len(), 1);
            assert_eq!(queue[0].from.as_deref(), Some("two"));
            assert_eq!(queue[0].run.as_deref(), Some("other"));
            assert_eq!(
                queue[0].meta,
                json!({"two":{"status":"failed","run_id":"other"}})
            );
        }
    }

    #[test]
    fn goal_waits_for_a_worker_before_closing_an_exhausted_iteration() {
        let (_dir, db) = state();
        let mut goal = crate::goal::start(Some("objective".into()), Some(2)).unwrap();
        goal.iteration = goal.max_iterations;
        db.execute("INSERT INTO runs(run_id,thread_id,instance_id,writer_epoch,composition_digest,status,started_at,goal_json)
            VALUES('goal','coord','daemon',0,'fixture','completed','now',?)", [serde_json::to_string(&goal).unwrap()]).unwrap();
        db.execute("INSERT INTO runs(run_id,thread_id,instance_id,writer_epoch,composition_digest,status,started_at)
            VALUES('work','one','daemon',0,'fixture','running','now')", []).unwrap();
        crate::goal::settle(&db, "coord", "goal", "completed", None).unwrap();
        db.execute("UPDATE runs SET ended_at='now' WHERE run_id='goal'", [])
            .unwrap();
        assert!(!crate::goal::close_exhausted_wait(&db, "coord").unwrap());
        assert_eq!(
            threads::find(&db, "coord").unwrap().goal.unwrap().status,
            GoalStatus::Waiting
        );
        db.execute(
            "UPDATE runs SET status='completed',ended_at='now' WHERE run_id='work'",
            [],
        )
        .unwrap();
        assert!(crate::goal::close_exhausted_wait(&db, "coord").unwrap());
        assert_eq!(
            threads::find(&db, "coord").unwrap().goal.unwrap().status,
            GoalStatus::UnverifiedStop
        );
    }

    #[test]
    fn bounded_batches_keep_tool_notifications_reachable_behind_authored_rows() {
        let (_dir, db) = state();
        let tasks = (0..128)
            .map(|n| insert(&db, "coord", None, "task", &format!("task {n}")).unwrap())
            .collect::<Vec<_>>();
        let err = insert(&db, "coord", None, "task", "overflow").unwrap_err();
        assert_eq!(crate::http::ApiError::from(err).1, Some("mailbox_full"));
        db.execute(
            "INSERT INTO thread_mailbox(message_id,to_thread_id,kind,body,created_at)
            VALUES('tool','coord','tool_execution','Done','9999')",
            [],
        )
        .unwrap();
        let first = pending(&db, "coord").unwrap();
        assert_eq!(
            first.into_iter().map(|row| row.id).collect::<Vec<_>>(),
            tasks[..16]
        );
        assert!(has_pending_steering(&db, "coord").unwrap());
        let tools = pending_batch(&db, "coord", Batch::ToolExecution).unwrap();
        assert_eq!(
            tools.into_iter().map(|row| row.id).collect::<Vec<_>>(),
            ["tool"]
        );
    }

    #[test]
    fn an_undispatched_claim_rejoins_the_pending_queue() {
        let (_dir, db) = state();
        db.execute("INSERT INTO runs(run_id,thread_id,instance_id,writer_epoch,composition_digest,status,started_at,ended_at)
            VALUES('wake','coord','daemon',0,'fixture','failed','now','now')", []).unwrap();
        let task = insert(&db, "coord", None, "task", "durable task").unwrap();
        worker_settled(&db, "one", "old", "cancelled", "now").unwrap();
        for message in pending(&db, "coord").unwrap() {
            claim(&db, "coord", "wake", &message, "now").unwrap();
        }
        worker_settled(&db, "two", "new", "failed", "later").unwrap();
        assert_eq!(release_before_dispatch(&db, Some("wake")).unwrap(), 2);
        let pending = pending(&db, "coord").unwrap();
        assert_eq!(pending.len(), 2);
        assert_eq!(pending[0].id, task);
        assert_eq!(pending[1].meta["one"]["run_id"], "old");
        assert_eq!(pending[1].meta["two"]["run_id"], "new");
    }
}
