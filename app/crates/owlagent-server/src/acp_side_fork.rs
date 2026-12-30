//! Adapt only session creation on the dedicated side connection. The SDK owns
//! ACP initialization, authentication, prompt streaming, and cancellation.
use crate::{config::Config, db::Db, http::Shared};
use anyhow::{Result, ensure};
use owlagent_protocol::Thread;
use rusqlite::{OptionalExtension, params};
use serde_json::Value;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

#[derive(Clone, PartialEq, Eq)]
struct Fence {
    thread: String,
    run: Option<String>,
    session: String,
    config: i64,
    revision: u64,
    epoch: u64,
}

impl Fence {
    async fn read(db: &Db, thread: &str, digest: &str) -> Result<Option<Self>> {
        let thread = thread.to_owned();
        let digest = digest.to_owned();
        db.read(move |db| Self::read_tx(db, &thread, &digest)).await
    }

    fn read_tx(db: &rusqlite::Connection, thread: &str, digest: &str) -> Result<Option<Self>> {
        Ok(db.query_row(
            "SELECT r.run_id,a.peer_session_id,c.config_version,t.history_revision,t.writer_epoch
             FROM threads t JOIN thread_configs c USING(thread_id) JOIN acp_sessions a USING(thread_id)
             LEFT JOIN runs r ON r.run_id=(SELECT run_id FROM runs WHERE thread_id=t.thread_id ORDER BY rowid DESC LIMIT 1)
             WHERE t.thread_id=? AND a.config_digest=? AND a.agent_id=c.agent_id
             AND (r.run_id IS NULL OR (r.status='completed' AND r.ended_at IS NOT NULL AND r.dispatched=1
             AND r.history_revision=t.history_revision AND r.writer_epoch=t.writer_epoch))",
            params![thread, digest], |row| Ok(Self {
                thread: thread.to_owned(), run: row.get(0)?, session: row.get(1)?, config: row.get(2)?,
                revision: row.get(3)?, epoch: row.get(4)?,
            }),
        ).optional()?)
    }

    fn matches(&self, thread: &Thread) -> bool {
        self.config == thread.config_version
            && self.revision == thread.history_revision
            && self.epoch == thread.writer_epoch
    }
}

#[derive(Clone)]
pub struct Candidate {
    db: Db,
    config: tokio::sync::watch::Receiver<Config>,
    fence: Fence,
    digest: String,
    generation: String,
}

impl Candidate {
    pub async fn select(
        app: &Shared,
        thread: &Thread,
        digest: &str,
        generation: &str,
    ) -> Result<Option<Self>> {
        Ok(Fence::read(&app.db, &thread.thread_id, digest)
            .await?
            .filter(|fence| fence.matches(thread))
            .map(|fence| Self {
                db: app.db.clone(),
                config: app.config.clone(),
                fence,
                digest: digest.to_owned(),
                generation: generation.to_owned(),
            }))
    }

    pub(crate) fn valid_tx(&self, db: &rusqlite::Connection) -> Result<bool> {
        Ok(
            self.config.borrow().status.generation.as_deref() == Some(self.generation.as_str())
                && Fence::read_tx(db, &self.fence.thread, &self.digest)?.as_ref()
                    == Some(&self.fence),
        )
    }

    pub async fn valid(&self) -> Result<bool> {
        let current = self.config.borrow().status.generation.clone();
        Ok(current.as_deref() == Some(self.generation.as_str())
            && Fence::read(&self.db, &self.fence.thread, &self.digest)
                .await?
                .as_ref()
                == Some(&self.fence))
    }
}

#[derive(Default)]
pub struct Attempt {
    sent: AtomicBool,
    accepted: AtomicBool,
    refused: AtomicBool,
}

impl Attempt {
    pub fn sent(&self) -> bool {
        self.sent.load(Ordering::Acquire)
    }
    pub fn accepted(&self) -> bool {
        self.accepted.load(Ordering::Acquire)
    }
    pub fn refused(&self) -> bool {
        self.refused.load(Ordering::Acquire)
    }
}

/// Optional transformation of the SDK's first new-session request.
#[derive(Clone)]
pub(crate) struct ForkSetup {
    candidate: Candidate,
    strict: bool,
    pending: Option<Value>,
    pub attempt: Arc<Attempt>,
}

impl ForkSetup {
    pub fn new(candidate: Candidate, strict: bool) -> Self {
        Self {
            candidate,
            strict,
            pending: None,
            attempt: Arc::default(),
        }
    }

    pub async fn outgoing(&mut self, frame: &mut Value, can_fork: bool) -> Result<()> {
        if frame["method"] != "session/new" || self.pending.is_some() {
            return Ok(());
        }
        let available = can_fork && self.candidate.valid().await?;
        ensure!(available || !self.strict, "ACP fork is not available");
        if available {
            self.attempt.sent.store(true, Ordering::Release);
            self.pending = Some(frame["id"].clone());
            frame["method"] = "session/fork".into();
            frame["params"]["sessionId"] = self.candidate.fence.session.clone().into();
        }
        Ok(())
    }

    pub fn incoming(&mut self, frame: &Value) -> Result<()> {
        if frame.get("method").is_some()
            || self.pending.is_none()
            || frame.get("id") != self.pending.as_ref()
        {
            return Ok(());
        }
        self.pending = None;
        if frame
            .pointer("/error/code")
            .and_then(Value::as_i64)
            .is_some()
        {
            self.attempt.refused.store(true, Ordering::Release);
        }
        if let Some(id) = frame.pointer("/result/sessionId").and_then(Value::as_str) {
            ensure!(
                id != self.candidate.fence.session,
                "ACP fork returned the main session ID"
            );
            self.attempt.accepted.store(true, Ordering::Release);
        }
        Ok(())
    }
}
