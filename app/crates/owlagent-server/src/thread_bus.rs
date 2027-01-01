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
    write_message(db, id, source, kind, body)
}

// Runtime notifications are already authorized and bounded by their producer.
// A full external queue must not discard a one-shot internal event.
pub(crate) fn insert_system_task(db: &Connection, id: &str, body: &str) -> Result<()> {
    write_message(db, id, None, "task", body)?;
    Ok(())
}

fn write_message(
    db: &Connection,
    id: &str,
    source: Option<&Source>,
    kind: &str,
    body: &str,
) -> Result<String> {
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
    stored_meta: String,
    remainder: Option<Value>,
}

impl Pending {
    fn from_row(r: &rusqlite::Row<'_>) -> Result<Self> {
        let stored_meta: String = r.get(5)?;
        Ok(Self {
            id: r.get(0)?,
            kind: r.get(1)?,
            from: r.get(2)?,
            run: r.get(3)?,
            body: r.get(4)?,
            meta: serde_json::from_str(&stored_meta)?,
            stored_meta,
            remainder: None,
        })
    }

    // The map contains one fixed-size outcome per Worker. Keep its stable
    // key order, and split between outcomes without truncating an event.
    fn split_lifecycle(&mut self, budget: usize) -> Result<Value> {
        require(self.kind == "lifecycle", Code::UNPROCESSABLE_ENTITY)?;
        let Value::Object(outcomes) = std::mem::replace(&mut self.meta, json!({})) else {
            return Err(fail(Code::UNPROCESSABLE_ENTITY));
        };
        let mut bytes = self.text().len();
        let mut first = serde_json::Map::new();
        let mut rest = serde_json::Map::new();
        for (worker, outcome) in outcomes
            .into_iter()
            .collect::<std::collections::BTreeMap<_, _>>()
        {
            bytes += serde_json::to_vec(&worker)?.len() + serde_json::to_vec(&outcome)?.len() + 2;
            if bytes > budget {
                rest.insert(worker, outcome);
            } else {
                first.insert(worker, outcome);
            }
        }
        require(!first.is_empty(), Code::UNPROCESSABLE_ENTITY)?;
        self.meta = first.into();
        let (worker, run) = lifecycle_source(&self.meta)?;
        self.from = Some(worker.into());
        self.run = Some(run.into());
        Ok(rest.into())
    }
    pub fn tool_activity(&self) -> Option<Value> {
        (self.kind == "tool_execution").then(|| {
            json!({
                "text": self.body, "_meta": self.meta,
            })
        })
    }

    fn view(&self) -> Value {
        json!({"kind": self.kind, "from_thread_id": self.from, "from_run_id": self.run,
            "body": self.body, "meta": self.meta})
    }

    pub fn text(&self) -> String {
        self.view().to_string()
    }
}

fn lifecycle_source(meta: &Value) -> Result<(&str, &str)> {
    meta.as_object()
        .and_then(|map| map.iter().next())
        .and_then(|(worker, outcome)| Some((worker.as_str(), outcome["run_id"].as_str()?)))
        .ok_or_else(|| fail(Code::UNPROCESSABLE_ENTITY))
}

const PENDING_FIELDS: &str = "message_id,kind,from_thread_id,from_run_id,body,meta_json";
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
        "SELECT {PENDING_FIELDS} {PENDING_ROWS} AND {kind} ORDER BY created_at,rowid LIMIT ?2"
    ))?;
    let mut rows = query.query(params![id, BATCH_ROWS])?;
    let mut pending = vec![];
    let mut bytes = 32;
    while let Some(r) = rows.next()? {
        let mut message = Pending::from_row(r)?;
        bytes += message.text().len() + 1;
        if bytes > BATCH_BYTES {
            if pending.is_empty() && message.kind == "lifecycle" {
                // Leave headroom for the envelope and representative source.
                message.remainder = Some(message.split_lifecycle(BATCH_BYTES - 256)?);
                pending.push(message);
            }
            break;
        }
        pending.push(message);
    }
    Ok(pending)
}

pub(crate) const INSPECT_LIMIT: usize = 50;
// Leave room below the default MCP frame limit (256 KiB).
const INSPECT_WIRE_BYTES: usize = 240 * 1024;
const INSPECT_FRAGMENT_BYTES: usize = 64 * 1024;

fn inspect_wire_cost(value: &Value) -> Result<usize> {
    // MCP sends both structuredContent and a text copy of the same JSON.
    let json = serde_json::to_string(value)?;
    Ok(json.len() + serde_json::to_vec(&json)?.len() + 2)
}
// The optional Worker key is only used to continue an oversized lifecycle row.
type MailboxCursor = (String, i64, Option<String>);

pub(crate) fn inspect_pending(
    db: &Connection,
    id: &str,
    limit: usize,
    cursor: Option<&str>,
) -> Result<Value> {
    require((1..=INSPECT_LIMIT).contains(&limit), Code::BAD_REQUEST)?;
    let (at, rowid, after_worker): MailboxCursor = if let Some(cursor) = cursor {
        require(cursor.len() <= 256, Code::BAD_REQUEST)?;
        let raw = URL_SAFE_NO_PAD
            .decode(cursor)
            .map_err(|_| fail(Code::BAD_REQUEST))?;
        serde_json::from_slice(&raw).map_err(|_| fail(Code::BAD_REQUEST))?
    } else {
        (String::new(), i64::MIN, None)
    };
    let mut query = db.prepare_cached(&format!(
        "SELECT {PENDING_FIELDS},created_at,rowid
        {PENDING_ROWS} AND (created_at,rowid)>=(?2,?3) ORDER BY created_at,rowid LIMIT ?4"
    ))?;
    let mut rows = query.query(params![id, at, rowid, limit + 2])?;
    let mut messages = Vec::new();
    let mut bytes = 1024;
    let mut last = None;
    let mut next = None;
    while let Some(row) = rows.next()? {
        let (created, key): (String, i64) = (row.get(6)?, row.get(7)?);
        let same = created == at && key == rowid;
        if same && after_worker.is_none() {
            continue;
        }
        let mut item = Pending::from_row(row)?;
        if same && let Some(after) = &after_worker {
            let Some(outcomes) = item.meta.as_object_mut() else {
                continue;
            };
            outcomes.retain(|worker, _| worker > after);
            if outcomes.is_empty() {
                continue;
            }
            let (worker, run) = lifecycle_source(&item.meta)?;
            item.from = Some(worker.into());
            item.run = Some(run.into());
        }
        let mut message = item.view();
        message["message_id"] = json!(item.id);
        if same {
            message["meta_partial"] = true.into();
        }
        let size = inspect_wire_cost(&message)?;
        if messages.len() == limit || bytes + size > INSPECT_WIRE_BYTES {
            if messages.is_empty() {
                item.split_lifecycle(INSPECT_FRAGMENT_BYTES)?;
                let final_worker = item
                    .meta
                    .as_object()
                    .and_then(|map| map.keys().max())
                    .ok_or_else(|| fail(Code::UNPROCESSABLE_ENTITY))?;
                let mut fragment = item.view();
                fragment["message_id"] = json!(item.id);
                fragment["meta_partial"] = true.into();
                messages.push(fragment);
                next = Some((created, key, Some(final_worker.clone())));
            } else {
                next = last;
            }
            break;
        }
        bytes += size;
        messages.push(message);
        last = Some((created, key, None));
    }
    let next_cursor = next
        .map(|key| serde_json::to_vec(&key).map(|raw| URL_SAFE_NO_PAD.encode(raw)))
        .transpose()?;
    Ok(json!({"ok":true,"messages":messages,"next_cursor":next_cursor}))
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
    if let Some(remainder) = &message.remainder {
        let (worker, source_run) = lifecycle_source(remainder)?;
        let changed = db.execute(
            "UPDATE thread_mailbox SET from_thread_id=?1,from_run_id=?2,meta_json=?3
            WHERE to_thread_id=?4 AND message_id=?5 AND delivered_at IS NULL AND meta_json=?6",
            params![
                worker,
                source_run,
                remainder.to_string(),
                thread,
                message.id,
                message.stored_meta
            ],
        )?;
        require(changed == 1, Code::CONFLICT)?;
        // Keep the remainder on the original FIFO key. The delivered fragment
        // uses the same recovery path as any other lifecycle claim.
        db.execute("INSERT INTO thread_mailbox(message_id,to_thread_id,from_thread_id,from_run_id,kind,body,meta_json,
            created_at,delivered_at,delivered_run_id,recipient_lineage_id)
            SELECT ?1,to_thread_id,?2,?3,kind,body,?4,created_at,?5,?6,recipient_lineage_id
            FROM thread_mailbox WHERE message_id=?7",
            params![new_id("message"), message.from, message.run, message.meta.to_string(), at, run, message.id])?;
        return Ok(());
    }
    let changed = db.execute(
        "UPDATE thread_mailbox SET delivered_at=?, delivered_run_id=?
        WHERE to_thread_id=? AND message_id=? AND delivered_at IS NULL AND meta_json=?",
        params![at, run, thread, message.id, message.stored_meta],
    )?;
    require(changed == 1, Code::CONFLICT)
}

const MAILBOX_CLAIMS: &str = "SELECT m.message_id,m.kind,m.meta_json FROM thread_mailbox m
    JOIN runs r ON r.run_id=m.delivered_run_id WHERE r.dispatched=0";
const UNACCEPTED_MAILBOX_CLAIM: &str =
    "NOT EXISTS(SELECT 1 FROM steering_submissions s WHERE s.run_id=r.run_id
    AND s.submission_id='mailbox:'||m.message_id AND s.state='accepted')";

pub(crate) fn release_claims_sql(single_run: bool) -> String {
    let selector = if single_run {
        " AND m.delivered_run_id=?1"
    } else {
        " AND r.safe_failure_json=json_object('code','daemon_restarted')"
    };
    format!(
        "{MAILBOX_CLAIMS}{selector} AND {UNACCEPTED_MAILBOX_CLAIM} ORDER BY m.created_at DESC,m.rowid DESC"
    )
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
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for (id, kind, metadata) in &claims {
        if kind == "lifecycle" {
            release_lifecycle(db, id, metadata)?;
        } else {
            db.execute("UPDATE thread_mailbox SET delivered_at=NULL,delivered_run_id=NULL WHERE message_id=?", [id])?;
        }
    }
    Ok(claims.len())
}

// Compaction and parked approval segments do not settle chat work. An older
// report cannot supersede a newer claim, even if the wall clock moved backwards.
const LATEST_REPORTED: &str = "SELECT r.status='completed'
    AND r.writer_epoch>=coalesce((SELECT writer_epoch FROM runs WHERE run_id=?2),r.writer_epoch)
    AND EXISTS(SELECT 1 FROM thread_mailbox m
        WHERE m.from_run_id=r.run_id AND m.from_thread_id=r.thread_id AND m.kind='report')
    FROM runs r WHERE r.thread_id=?1 AND r.ended_at IS NOT NULL
        AND r.purpose='chat' AND r.status!='waiting_approval'
    ORDER BY r.writer_epoch DESC LIMIT 1";

fn release_lifecycle(db: &Connection, id: &str, metadata: &str) -> Result<()> {
    let pending: Option<(String, String, bool)> = db
        .query_row(
            "SELECT p.message_id,p.meta_json,(p.created_at,p.rowid)<(c.created_at,c.rowid)
        FROM thread_mailbox c JOIN thread_mailbox p ON p.to_thread_id=c.to_thread_id
        WHERE c.message_id=? AND p.kind='lifecycle' AND p.delivered_at IS NULL",
            [id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()?;
    let mut outcomes: serde_json::Map<String, Value> = pending
        .as_ref()
        .map(|(_, raw, _)| serde_json::from_str(raw))
        .transpose()?
        .unwrap_or_default();
    let mut latest_reported = db.prepare_cached(LATEST_REPORTED)?;
    // Pending outcomes take precedence; a successfully reported Worker might
    // instead have been removed from the pending aggregate while this was claimed.
    let mut restored = false;
    for (worker, outcome) in serde_json::from_str::<serde_json::Map<String, Value>>(metadata)? {
        if !outcomes.contains_key(&worker)
            && !latest_reported
                .query_row(params![worker, outcome["run_id"].as_str()], |r| {
                    r.get::<_, bool>(0)
                })
                .optional()?
                .unwrap_or(false)
        {
            outcomes.insert(worker, outcome);
            restored = true;
        }
    }
    if !restored {
        db.execute("DELETE FROM thread_mailbox WHERE message_id=?", [id])?;
        return Ok(());
    }
    // Delete the later row first so restoring the earlier one respects the
    // unique pending lifecycle index without moving it behind later messages.
    let target = if let Some((existing, _, earlier)) = &pending {
        let (keep, remove) = if *earlier {
            (existing.as_str(), id)
        } else {
            (id, existing.as_str())
        };
        db.execute("DELETE FROM thread_mailbox WHERE message_id=?", [remove])?;
        keep
    } else {
        id
    };
    let merged = Value::Object(outcomes);
    let (worker, run) = lifecycle_source(&merged)?;
    db.execute(
        "UPDATE thread_mailbox SET from_thread_id=?1,from_run_id=?2,meta_json=?3,
        delivered_at=NULL,delivered_run_id=NULL WHERE message_id=?4",
        params![worker, run, merged.to_string(), target],
    )?;
    Ok(())
}

fn reported_lifecycle_rows_sql() -> String {
    // Pending lifecycle is a single indexed row. Claims are bounded by the
    // Coordinator's one active segment; settled Runs reconcile claims before
    // another writer can observe them. Preserve live steering acceptance.
    format!(
        "SELECT message_id,meta_json,0 FROM thread_mailbox
        WHERE to_thread_id=?1 AND kind='lifecycle' AND delivered_at IS NULL
        UNION ALL SELECT m.message_id,m.meta_json,1 FROM runs r
        JOIN thread_mailbox m ON m.delivered_run_id=r.run_id
        WHERE r.thread_id=?1 AND r.ended_at IS NULL AND m.to_thread_id=r.thread_id
            AND m.kind='lifecycle' AND m.delivered_at IS NOT NULL AND {UNACCEPTED_MAILBOX_CLAIM}"
    )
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
    if status == "completed" && reported {
        // Prune releasable outcomes before Worker deletion can remove report
        // evidence. An active ACP Run can still clear its dispatch marker.
        let rows = db
            .prepare_cached(&reported_lifecycle_rows_sql())?
            .query_map([&coordinator], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, bool>(2)?,
                ))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        for (id, raw, claimed) in rows {
            let mut metadata: serde_json::Map<String, Value> = serde_json::from_str(&raw)?;
            if metadata.remove(worker).is_some() {
                if let Some((other, outcome)) = metadata.iter().next() {
                    db.execute("UPDATE thread_mailbox SET from_thread_id=?, from_run_id=?, meta_json=? WHERE message_id=?",
                        params![other, outcome["run_id"].as_str(), serde_json::to_string(&metadata)?, id])?;
                } else if claimed {
                    // A formed Offer may still dispatch. Keep the mailbox-input
                    // fence for history edits; release deletes an empty claim.
                    db.execute("UPDATE thread_mailbox SET from_thread_id=NULL,from_run_id=NULL,meta_json='{}' WHERE message_id=?", [id])?;
                } else {
                    db.execute("DELETE FROM thread_mailbox WHERE message_id=?", [id])?;
                }
            }
        }
        return Ok(Some(coordinator));
    }
    let existing: Option<(String,String)> = db.query_row("SELECT message_id,meta_json FROM thread_mailbox WHERE to_thread_id=? AND kind='lifecycle' AND delivered_at IS NULL", [&coordinator], |r| Ok((r.get(0)?,r.get(1)?))).optional()?;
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
    fn oversized_lifecycle_is_inspectable_and_claims_split_without_losing_outcomes() {
        let (_dir, mut db) = state();
        let outcomes: serde_json::Map<_, _> = (0..8000)
            .map(|n| {
                (
                    format!("thread_{n:032x}"),
                    json!({"run_id":format!("run_{n:032x}"),"status":"failed"}),
                )
            })
            .collect();
        let raw = serde_json::to_string(&outcomes).unwrap();
        assert!(raw.len() > INSPECT_WIRE_BYTES);
        db.execute("INSERT INTO thread_mailbox(message_id,to_thread_id,from_thread_id,from_run_id,kind,body,meta_json,created_at)
            VALUES('large','coord','thread_first','run_first','lifecycle','Managed worker run settled',?,'0000')", [&raw]).unwrap();
        let task = insert(&db, "coord", None, "task", "Run after lifecycle").unwrap();
        let mut cursor = None;
        let mut inspected = serde_json::Map::new();
        let mut found_task = false;
        for _ in 0..32 {
            let page = inspect_pending(&db, "coord", 1, cursor.as_deref()).unwrap();
            assert!(inspect_wire_cost(&page).unwrap() <= INSPECT_WIRE_BYTES);
            let message = &page["messages"][0];
            if message["message_id"] == "large" {
                assert_eq!(message["meta_partial"], true);
                for (worker, outcome) in message["meta"].as_object().unwrap() {
                    assert!(inspected.insert(worker.clone(), outcome.clone()).is_none());
                }
            } else {
                assert_eq!(message["message_id"], task);
                found_task = true;
            }
            cursor = page["next_cursor"].as_str().map(str::to_owned);
            if cursor.is_none() {
                break;
            }
        }
        assert!(found_task && cursor.is_none());
        assert_eq!(inspected, outcomes);
        let unchanged: String = db.query_row("SELECT meta_json FROM thread_mailbox WHERE message_id='large' AND delivered_at IS NULL", [], |row| row.get(0)).unwrap();
        assert_eq!(unchanged, raw);

        let first = pending(&db, "coord").unwrap();
        assert_eq!(first.len(), 1);
        assert!(first[0].remainder.is_some());
        assert!(message_block(&first).len() <= BATCH_BYTES);
        let tx = db.transaction().unwrap();
        tx.execute("INSERT INTO runs(run_id,thread_id,instance_id,writer_epoch,composition_digest,status,started_at,ended_at)
            VALUES('rejected','coord','daemon',0,'fixture','failed','now','now')", []).unwrap();
        claim(&tx, "coord", "rejected", &first[0], "now").unwrap();
        assert_eq!(release_before_dispatch(&tx, Some("rejected")).unwrap(), 1);
        tx.commit().unwrap();

        let mut delivered = serde_json::Map::new();
        let mut task_delivered = false;
        for _ in 0..8 {
            let batch = pending(&db, "coord").unwrap();
            if batch.is_empty() {
                break;
            }
            assert!(message_block(&batch).len() <= BATCH_BYTES);
            let tx = db.transaction().unwrap();
            for item in &batch {
                if item.id == task {
                    assert_eq!(delivered.len(), outcomes.len());
                    task_delivered = true;
                } else {
                    for (worker, outcome) in item.meta.as_object().unwrap() {
                        assert!(delivered.insert(worker.clone(), outcome.clone()).is_none());
                    }
                }
                claim(&tx, "coord", "dispatched", item, "now").unwrap();
            }
            tx.commit().unwrap();
        }
        assert!(pending(&db, "coord").unwrap().is_empty());
        assert!(task_delivered);
        assert_eq!(outcomes, delivered);
    }

    fn record_worker_run(
        tx: &Connection,
        worker: &str,
        run: &str,
        status: &str,
        at: &str,
    ) -> Result<()> {
        tx.execute("INSERT INTO runs(run_id,thread_id,instance_id,writer_epoch,composition_digest,status,started_at,ended_at)
            VALUES(?1,?2,'daemon',(SELECT coalesce(max(writer_epoch)+1,1) FROM runs WHERE thread_id=?2),
                'fixture',?3,?4,?4)", params![run, worker, status, at])?;
        Ok(())
    }

    fn settle_worker(
        tx: &Connection,
        worker: &str,
        run: &str,
        status: &str,
        at: &str,
    ) -> Result<()> {
        record_worker_run(tx, worker, run, status, at)?;
        worker_settled(tx, worker, run, status, at)?;
        Ok(())
    }

    #[test]
    fn lifecycle_release_preserves_fifo_and_filters_reported_outcomes() -> Result<()> {
        let (_dir, mut db) = state();
        db.execute("INSERT INTO threads(thread_id,lineage_id,kind,role,coordinator_thread_id,created_at,updated_at,activity_at,touched_at)
            VALUES('three','three','root','worker','coord','now','now','now','now'),
                  ('four','four','root','worker','coord','now','now','now','now')", [])?;
        let tx = db.transaction()?;
        settle_worker(&tx, "one", "one-old", "failed", "01")?;
        // Recovery can emit a failure for interrupted maintenance; an earlier
        // successful chat report must not suppress that newer claimed outcome.
        tx.execute("INSERT INTO runs(run_id,thread_id,instance_id,writer_epoch,composition_digest,status,started_at,ended_at)
            VALUES('three-report','three','daemon',0,'fixture','completed','00','00')", [])?;
        tx.execute("INSERT INTO thread_mailbox(message_id,to_thread_id,from_thread_id,from_run_id,kind,body,created_at,delivered_at)
            VALUES('prior-report','coord','three','three-report','report','Done','00','00')", [])?;
        settle_worker(&tx, "three", "three-old", "failed", "01")?;
        tx.execute(
            "UPDATE runs SET purpose='manual_compact' WHERE run_id='three-old'",
            [],
        )?;
        settle_worker(&tx, "two", "two-old", "failed", "01")?;
        let task = insert(&tx, "coord", None, "task", "Waiting behind the lifecycle")?;
        tx.execute(
            "UPDATE thread_mailbox SET created_at='02' WHERE message_id=?",
            [&task],
        )?;
        tx.execute("INSERT INTO runs(run_id,thread_id,instance_id,writer_epoch,composition_digest,status,started_at)
            VALUES('wake','coord','daemon',0,'fixture','preparing','03')", [])?;
        // Claim a small fragment; the large-batch test exercises the size cutoff.
        let mut first = pending(&tx, "coord")?.remove(0);
        first.remainder =
            Some(json!({"two":first.meta.as_object_mut().unwrap().remove("two").unwrap()}));
        first.from = Some("one".into());
        first.run = Some("one-old".into());
        claim(&tx, "coord", "wake", &first, "03")?;
        let claimed: (String, i64) = tx.query_row(
            "SELECT message_id,rowid FROM thread_mailbox WHERE delivered_run_id='wake'",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        tx.commit()?;

        let tx = db.transaction()?;
        for (worker, run) in [("one", "one-report"), ("two", "two-report")] {
            insert(
                &tx,
                "coord",
                Some(&Source {
                    thread: worker.into(),
                    run: run.into(),
                }),
                "report",
                "Done",
            )?;
            record_worker_run(&tx, worker, run, "completed", "04")?;
            // Leave one's claim intact to exercise release's historical fallback.
            if worker == "two" {
                worker_settled(&tx, worker, run, "completed", "04")?;
            }
        }
        tx.execute("INSERT INTO runs(run_id,thread_id,instance_id,writer_epoch,composition_digest,status,purpose,started_at,ended_at)
            VALUES('one-compact','one','daemon',2,'fixture','completed','manual_compact','041','041'),
                  ('one-approval','one','daemon',3,'fixture','waiting_approval','chat','042','043')", [])?;
        assert!(
            pending(&tx, "coord")?
                .iter()
                .all(|row| row.kind != "lifecycle")
        );
        settle_worker(&tx, "four", "four-new", "failed", "05")?;
        tx.commit()?;

        let tx = db.transaction()?;
        tx.execute(
            "UPDATE runs SET status='cancelled',ended_at='06' WHERE run_id='wake'",
            [],
        )?;
        assert_eq!(release_before_dispatch(&tx, Some("wake"))?, 1);
        tx.commit()?;
        let restored = pending(&db, "coord")?;
        assert_eq!(restored[0].id, claimed.0);
        assert_eq!(restored[1].id, task);
        let key: (String, i64) = db.query_row(
            "SELECT created_at,rowid FROM thread_mailbox WHERE message_id=?",
            [&restored[0].id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        assert_eq!(key, ("01".into(), claimed.1));
        assert_eq!(
            restored[0].meta,
            json!({
                "four":{"run_id":"four-new","status":"failed"},
                "three":{"run_id":"three-old","status":"failed"}
            })
        );
        let (worker, run) = lifecycle_source(&restored[0].meta)?;
        assert_eq!(restored[0].from.as_deref(), Some(worker));
        assert_eq!(restored[0].run.as_deref(), Some(run));
        assert_eq!(
            restored
                .iter()
                .filter(|row| row.kind == "lifecycle")
                .count(),
            1
        );
        Ok(())
    }

    #[test]
    fn lifecycle_release_uses_writer_epoch_instead_of_timestamp_order() -> Result<()> {
        let (_dir, mut db) = state();
        let tx = db.transaction()?;
        settle_worker(&tx, "one", "failed", "failed", "2027-01-01T00:00:00.1Z")?;
        tx.execute("INSERT INTO runs(run_id,thread_id,instance_id,writer_epoch,composition_digest,status,started_at,ended_at)
            VALUES('wake','coord','daemon',0,'fixture','cancelled','now','now')", [])?;
        claim(&tx, "coord", "wake", &pending(&tx, "coord")?[0], "now")?;
        tx.commit()?;

        let tx = db.transaction()?;
        // Seed the report as historical evidence without compacting the claim.
        record_worker_run(
            &tx,
            "one",
            "reported",
            "completed",
            "2027-01-01T00:00:00.15Z",
        )?;
        let report = insert(
            &tx,
            "coord",
            Some(&Source {
                thread: "one".into(),
                run: "reported".into(),
            }),
            "report",
            "Done",
        )?;
        tx.commit()?;
        let plan = db
            .prepare(&format!("EXPLAIN QUERY PLAN {LATEST_REPORTED}"))?
            .query_map(["one", "failed"], |r| r.get::<_, String>(3))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        assert!(
            plan.iter().any(|step| step.contains("idx_runs_epoch")),
            "{plan:?}"
        );
        assert!(
            plan.iter().all(|step| !step.contains("TEMP B-TREE")),
            "{plan:?}"
        );

        let tx = db.transaction()?;
        assert_eq!(release_before_dispatch(&tx, Some("wake"))?, 1);
        let queue = pending(&tx, "coord")?;
        assert_eq!(queue.len(), 1);
        assert_eq!(queue[0].id, report);
        tx.commit()?;
        Ok(())
    }

    #[tokio::test]
    async fn deleting_a_reported_worker_cannot_revive_a_claimed_outcome() -> Result<()> {
        for dispatched in [false, true] {
            verify_reported_worker_deletion(dispatched).await?;
        }
        Ok(())
    }

    async fn verify_reported_worker_deletion(dispatched: bool) -> Result<()> {
        let dir = tempfile::tempdir()?;
        let (server, app) = crate::tests::Server::inspected(dir.path()).await;
        let (claimed, task) = app.db.write(move |tx| {
            let plan = tx.prepare(&format!("EXPLAIN QUERY PLAN {}", reported_lifecycle_rows_sql()))?
                .query_map(["coord"], |r| r.get::<_, String>(3))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            assert!(plan.iter().any(|step| step.contains("idx_thread_mailbox_delivered_run")), "{plan:?}");
            assert!(plan.iter().any(|step| step.contains("active_segment")), "{plan:?}");
            assert!(plan.iter().any(|step| step.contains("idx_mailbox_pending_lifecycle")), "{plan:?}");
            assert!(!plan.iter().any(|step| step.starts_with("SCAN") || step.contains("idx_mailbox_thread")), "{plan:?}");
            tx.execute("INSERT INTO threads(thread_id,lineage_id,kind,role,coordinator_thread_id,created_at,updated_at,activity_at,touched_at)
                VALUES('coord','coord','root','coordinator',NULL,'01','01','01','01'),
                      ('one','one','root','worker','coord','01','01','01','01'),
                      ('three','three','root','worker','coord','01','01','01','01'),
                      ('four','four','root','worker','coord','01','01','01','01')", [])?;
            settle_worker(tx, "three", "three-old", "failed", "01")?;
            settle_worker(tx, "one", "one-old", "failed", "01")?;
            let task = insert(tx, "coord", None, "task", "Wait after the lifecycle")?;
            tx.execute("UPDATE thread_mailbox SET created_at='02' WHERE message_id=?", [&task])?;
            tx.execute("INSERT INTO runs(run_id,thread_id,instance_id,writer_epoch,composition_digest,status,started_at)
                VALUES('wake','coord','daemon',0,'fixture','preparing','03')", [])?;
            let first = pending(tx, "coord")?.remove(0);
            claim(tx, "coord", "wake", &first, "03")?;
            tx.execute("INSERT INTO thread_mailbox(message_id,to_thread_id,from_thread_id,from_run_id,kind,body,meta_json,created_at,delivered_at,delivered_run_id)
                SELECT 'accepted',to_thread_id,from_thread_id,from_run_id,kind,body,meta_json,created_at,delivered_at,delivered_run_id
                FROM thread_mailbox WHERE message_id=?", [&first.id])?;
            tx.execute("INSERT INTO steering_submissions(run_id,submission_id,request_digest,state,receipt_json)
                VALUES('wake','mailbox:accepted','fixture','accepted','{}')", [])?;
            tx.execute("INSERT INTO thread_mailbox(message_id,to_thread_id,from_thread_id,from_run_id,kind,body,meta_json,created_at,delivered_at,delivered_run_id)
                VALUES('emptied','coord','one','one-old','lifecycle','Managed worker run settled',?,'01','03','wake')",
                [json!({"one":first.meta["one"]}).to_string()])?;
            tx.execute("UPDATE runs SET dispatched=? WHERE run_id='wake'", [dispatched])?;
            Ok((first.id, task))
        }).await?;
        app.db
            .write(|tx| {
                insert(
                    tx,
                    "coord",
                    Some(&Source {
                        thread: "one".into(),
                        run: "one-report".into(),
                    }),
                    "report",
                    "Done",
                )?;
                settle_worker(tx, "one", "one-report", "completed", "04")?;
                settle_worker(tx, "four", "four-new", "failed", "05")?;
                Ok(())
            })
            .await?;

        crate::retention::remove(&app, "one".into(), 1, false, false).await?;
        app.db.write(move |tx| {
            let evidence: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM runs WHERE thread_id='one')
                OR EXISTS(SELECT 1 FROM thread_mailbox WHERE kind='report' AND from_thread_id='one')", [], |r| r.get(0))?;
            assert!(!evidence);
            let from: String = tx.query_row("SELECT from_thread_id FROM thread_mailbox WHERE message_id=?", [&claimed], |r| r.get(0))?;
            assert_eq!(from, "three");
            let marked: bool = tx.query_row("SELECT dispatched FROM runs WHERE run_id='wake'", [], |r| r.get(0))?;
            assert_eq!(marked, dispatched);
            // The already-formed Offer still carries mailbox input, even when
            // no current outcome remains to replay from this claim.
            let kept_fence: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM thread_mailbox WHERE message_id='emptied'
                AND delivered_run_id='wake' AND delivered_at='03' AND meta_json='{}' AND from_thread_id IS NULL AND from_run_id IS NULL)", [], |r| r.get(0))?;
            assert!(kept_fence);
            // ACP clears the provisional marker after proving no prompt was sent.
            tx.execute("UPDATE runs SET dispatched=0 WHERE run_id='wake' AND ended_at IS NULL", [])?;
            tx.execute("UPDATE runs SET status='cancelled',ended_at='06' WHERE run_id='wake'", [])?;
            assert_eq!(release_before_dispatch(tx, Some("wake"))?, 2);
            let accepted: String = tx.query_row("SELECT from_thread_id FROM thread_mailbox WHERE message_id='accepted' AND delivered_run_id='wake'", [], |r| r.get(0))?;
            assert_eq!(accepted, "one");
            let kept_after_release: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM thread_mailbox WHERE message_id='emptied')", [], |r| r.get(0))?;
            assert!(!kept_after_release);
            let queue = pending(tx, "coord")?;
            assert_eq!(queue.len(), 2);
            assert_eq!((&queue[0].id, &queue[1].id), (&claimed, &task));
            assert_eq!(queue[0].meta, json!({
                "three":{"run_id":"three-old","status":"failed"},
                "four":{"run_id":"four-new","status":"failed"}
            }));
            Ok(())
        }).await?;
        drop(app);
        server.stop().await;
        Ok(())
    }

    #[test]
    fn an_undispatched_claim_rejoins_the_pending_queue() {
        let (_dir, db) = state();
        db.execute("INSERT INTO runs(run_id,thread_id,instance_id,writer_epoch,composition_digest,status,started_at,ended_at)
            VALUES('wake','coord','daemon',0,'fixture','failed','now','now')", []).unwrap();
        let task = insert(&db, "coord", None, "task", "durable task").unwrap();
        worker_settled(&db, "one", "old", "cancelled", "now").unwrap();
        worker_settled(&db, "two", "superseded", "cancelled", "now").unwrap();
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
