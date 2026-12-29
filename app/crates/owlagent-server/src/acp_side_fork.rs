//! Adapt only session creation on the dedicated side connection. The SDK owns
//! ACP initialization, authentication, prompt streaming, and cancellation.
use crate::{config::Config, db::Db, http::Shared};
use anyhow::{Context, Result};
use futures_util::{SinkExt, StreamExt};
use owlagent::harness::subagents::acp::{Client, Limits, StdioBinding};
use owlagent_protocol::Thread;
use rusqlite::{OptionalExtension, params};
use serde_json::Value;
use std::{
    process::Stdio,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};
use tokio::{io, process::Command};
use tokio_util::codec::{Framed, LinesCodec};

#[derive(Clone, PartialEq, Eq)]
struct Fence {
    thread: String,
    run: String,
    session: String,
    config: i64,
    revision: u64,
    epoch: u64,
}

impl Fence {
    async fn read(db: &Db, thread: &str, digest: &str) -> Result<Option<Self>> {
        let thread = thread.to_owned();
        let digest = digest.to_owned();
        db.read(move |db| {
            Ok(db.query_row(
                "SELECT r.run_id,a.peer_session_id,c.config_version,t.history_revision,t.writer_epoch
                 FROM threads t JOIN thread_configs c USING(thread_id) JOIN acp_sessions a USING(thread_id)
                 JOIN runs r ON r.run_id=(SELECT run_id FROM runs WHERE thread_id=t.thread_id ORDER BY rowid DESC LIMIT 1)
                 WHERE t.thread_id=? AND a.config_digest=? AND a.agent_id=c.agent_id
                 AND r.status='completed' AND r.ended_at IS NOT NULL AND r.dispatched=1
                 AND r.history_revision=t.history_revision AND r.writer_epoch=t.writer_epoch",
                params![thread, digest], |row| Ok(Self {
                    thread: thread.clone(), run: row.get(0)?, session: row.get(1)?, config: row.get(2)?,
                    revision: row.get(3)?, epoch: row.get(4)?,
                }),
            ).optional()?)
        }).await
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
struct Setup {
    initialize: Option<Value>,
    can_fork: bool,
    pending: Option<Value>,
}

#[derive(Default)]
pub struct Attempt {
    accepted: AtomicBool,
    refused: AtomicBool,
}

impl Attempt {
    pub fn accepted(&self) -> bool {
        self.accepted.load(Ordering::Acquire)
    }
    pub fn refused(&self) -> bool {
        self.refused.load(Ordering::Acquire)
    }
}

/// The relay is scoped to a side process and bounded by the SDK frame limit.
/// Fork results go through SDK validation. Only a definite refusal permits
/// the caller to start a fresh side peer.
pub fn connect(binding: StdioBinding, candidate: Candidate) -> Result<(Client, Arc<Attempt>)> {
    let limits = Limits::default();
    let max_frame = limits.max_frame_bytes;
    let mut child = Command::new(binding.executable)
        .args(binding.arguments)
        .env_clear()
        .envs(binding.environment)
        .current_dir(binding.working_directory)
        .kill_on_drop(true)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()?;
    let stdio = io::join(
        child.stdout.take().context("ACP stdout")?,
        child.stdin.take().context("ACP stdin")?,
    );
    let (sdk, relay) = io::duplex(64 * 1024);
    let attempt = Arc::new(Attempt::default());
    let outcome = Arc::clone(&attempt);
    tokio::spawn(async move {
        let _ = relay_lines(
            Framed::new(relay, LinesCodec::new_with_max_length(max_frame)),
            Framed::new(stdio, LinesCodec::new_with_max_length(max_frame)),
            &candidate,
            &outcome,
        )
        .await;
        // Also reap a child that performs no protocol cleanup after EOF.
        let _ = child.kill().await;
    });
    Ok((Client::connected(sdk, limits), attempt))
}

async fn relay_lines<A, B>(
    mut sdk: Framed<A, LinesCodec>,
    mut peer: Framed<B, LinesCodec>,
    candidate: &Candidate,
    attempt: &Attempt,
) -> Result<()>
where
    A: io::AsyncRead + io::AsyncWrite + Unpin,
    B: io::AsyncRead + io::AsyncWrite + Unpin,
{
    let mut setup = Setup::default();
    let session = candidate.fence.session.as_str();
    loop {
        tokio::select! {
            line = sdk.next() => {
                let Some(line) = line else { break };
                let line = line?;
                let mut frame: Value = serde_json::from_str(&line)?;
                match frame["method"].as_str() {
                    Some("initialize") => setup.initialize = Some(frame["id"].clone()),
                    Some("session/new") if setup.can_fork && candidate.valid().await? => {
                        setup.can_fork = false;
                        setup.pending = Some(frame["id"].clone());
                        frame["method"] = "session/fork".into();
                        frame["params"]["sessionId"] = session.into();
                        peer.send(frame.to_string()).await?;
                        continue;
                    }
                    _ => (),
                }
                peer.send(line).await?;
            }
            line = peer.next() => {
                let Some(line) = line else { break };
                let line = line?;
                let frame: Value = serde_json::from_str(&line)?;
                if setup.initialize.as_ref().is_some_and(|id| frame.get("id") == Some(id)) {
                    setup.initialize = None;
                    setup.can_fork = frame.pointer("/result/agentCapabilities/sessionCapabilities/fork").is_some_and(Value::is_object);
                }
                if setup.pending.as_ref().is_some_and(|id| frame.get("id") == Some(id) && frame.get("method").is_none()) {
                    setup.pending = None;
                    if frame.pointer("/error/code").and_then(Value::as_i64).is_some() {
                        attempt.refused.store(true, Ordering::Release);
                    }
                    if let Some(id) = frame.pointer("/result/sessionId").and_then(Value::as_str) {
                        anyhow::ensure!(id != session, "ACP fork returned the main session ID");
                        attempt.accepted.store(true, Ordering::Release);
                    }
                }
                sdk.send(line).await?;
            }
        }
    }
    Ok(())
}
