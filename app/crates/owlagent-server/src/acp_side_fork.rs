//! Host fences for ACP fork candidates; the SDK owns the peer request.
use crate::{config::Config, db::Db, http::Shared};
use anyhow::Result;
use owlagent::harness::subagents::acp::SessionFork;
use owlagent_protocol::Thread;
use rusqlite::{OptionalExtension, params};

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
             LEFT JOIN runs r ON r.run_id=(SELECT run_id FROM runs WHERE thread_id=t.thread_id
               AND purpose!='fork_projection' ORDER BY rowid DESC LIMIT 1)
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

    pub(crate) fn is_run(&self, run: &str) -> bool {
        self.fence.run.as_deref() == Some(run)
    }

    pub fn setup(&self, fallback_to_new: bool) -> SessionFork {
        SessionFork {
            source_session_id: self.fence.session.clone(),
            fallback_to_new,
        }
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
