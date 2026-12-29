//! Transactions never escape the writer thread. Reads run on the blocking pool.
use super::now;
use anyhow::{Result, ensure};
use owlagent_protocol::{CreateThread, Thread};
use rusqlite::{
    Connection, OpenFlags, OptionalExtension, Transaction, TransactionBehavior, params,
};
use std::{
    path::Path,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
        mpsc,
    },
    thread,
};
use tokio::sync::oneshot;
use uuid::Uuid;

type Job = Box<dyn FnOnce(&mut Connection) + Send>;
#[derive(Clone)]
pub struct Db {
    writer: mpsc::Sender<Job>,
    readers: Arc<Vec<Mutex<Connection>>>,
    index: Arc<AtomicUsize>,
}

pub struct Writer(thread::JoinHandle<Result<()>>);
impl Writer {
    pub async fn join(self) -> Result<()> {
        tokio::task::spawn_blocking(move || {
            self.0
                .join()
                .map_err(|_| anyhow::anyhow!("database writer panicked"))?
        })
        .await?
    }
}

impl Db {
    pub fn open(path: &Path) -> Result<(Self, Writer)> {
        let mut conn = Connection::open(path)?;
        conn.execute_batch(
            "PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; PRAGMA foreign_keys=ON;",
        )?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        if tx.table_exists(None, "schema_migrations")? {
            let version: u32 =
                tx.query_row("SELECT max(version) FROM schema_migrations", [], |r| {
                    r.get(0)
                })?;
            ensure!(version == 1, "unsupported database migration {version}");
        } else {
            tx.execute_batch(include_str!("../migrations/0001_initial.sql"))?;
            tx.execute("INSERT INTO schema_migrations VALUES(1,?1)", [now()?])?;
        }
        tx.commit()?;
        let mut readers = Vec::new();
        for _ in 0..4 {
            let c = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
            c.execute_batch("PRAGMA query_only=ON;")?;
            readers.push(Mutex::new(c));
        }
        let (writer, rx) = mpsc::channel::<Job>();
        let handle = thread::Builder::new()
            .name("sqlite-writer".into())
            .spawn(move || {
                for job in rx {
                    job(&mut conn);
                }
                let busy: u32 =
                    conn.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |r| r.get(0))?;
                ensure!(busy == 0, "WAL checkpoint busy");
                Ok(())
            })?;
        Ok((
            Self {
                writer,
                readers: Arc::new(readers),
                index: Arc::default(),
            },
            Writer(handle),
        ))
    }

    async fn write<T: Send + 'static>(
        &self,
        f: impl FnOnce(&Transaction<'_>) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let (tx, rx) = oneshot::channel();
        self.writer
            .send(Box::new(move |c| {
                let result = (|| {
                    let t = c.transaction_with_behavior(TransactionBehavior::Immediate)?;
                    let value = f(&t)?;
                    t.commit()?;
                    Ok(value)
                })();
                let _ = tx.send(result);
            }))
            .map_err(|_| anyhow::anyhow!("writer closed"))?;
        rx.await?
    }

    async fn read<T: Send + 'static>(
        &self,
        f: impl FnOnce(&Connection) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let pool = self.readers.clone();
        let index = self.index.fetch_add(1, Ordering::Relaxed) % pool.len();
        tokio::task::spawn_blocking(move || {
            let conn = pool[index]
                .lock()
                .map_err(|_| anyhow::anyhow!("reader poisoned"))?;
            f(&conn)
        })
        .await?
    }

    pub async fn current(&self) -> Result<Option<String>> {
        self.read(|c| {
            Ok(c.query_row(
                "SELECT generation_digest FROM config_generations WHERE is_current=1",
                [],
                |r| r.get(0),
            )
            .optional()?)
        })
        .await
    }

    pub async fn accept(&self, digest: String) -> Result<()> {
        self.write(move |tx| {
            tx.execute("UPDATE config_generations SET is_current=0 WHERE is_current=1", [])?;
            tx.execute(
                "INSERT INTO config_generations VALUES(?1,?2,1,'[]')
                 ON CONFLICT(generation_digest) DO UPDATE SET is_current=1, accepted_at=excluded.accepted_at",
                params![digest, now()?],
            )?;
            Ok(())
        }).await
    }

    pub async fn create(&self, input: CreateThread) -> Result<Thread> {
        self.write(move |tx| {
            let thread = Thread {
                thread_id: format!("thread_{}", Uuid::new_v4().simple()),
                title: input.title,
                project_id: input.project_id,
                metadata_version: 1,
                config_version: 1,
                created_at: now()?,
            };
            let lineage = format!("lineage_{}", Uuid::new_v4().simple());
            tx.execute(
                "INSERT INTO threads(thread_id,lineage_id,kind,title,created_at,updated_at,activity_at,touched_at)
                 VALUES(?1,?2,'root',?3,?4,?4,?4,?4)",
                params![thread.thread_id, lineage, thread.title, thread.created_at],
            )?;
            tx.execute(
                "INSERT INTO thread_configs(thread_id,project_id,agent_source_kind,agent_id,environment_profile_id)
                 VALUES(?1,?2,'native','default','default')",
                params![thread.thread_id, thread.project_id],
            )?;
            Ok(thread)
        }).await
    }

    pub async fn threads(&self, id: Option<String>) -> Result<Vec<Thread>> {
        self.read(move |c| {
            let mut statement = c.prepare(
                "SELECT thread_id,title,project_id,metadata_version,config_version,created_at
                 FROM threads JOIN thread_configs USING(thread_id)
                 WHERE (?1 IS NULL AND kind='root' AND archived=0) OR thread_id=?1
                 ORDER BY touched_at DESC,thread_id DESC",
            )?;
            let rows = statement.query_map([id], |r| {
                Ok(Thread {
                    thread_id: r.get(0)?,
                    title: r.get(1)?,
                    project_id: r.get(2)?,
                    metadata_version: r.get(3)?,
                    config_version: r.get(4)?,
                    created_at: r.get(5)?,
                })
            })?;
            Ok(rows.collect::<rusqlite::Result<_>>()?)
        })
        .await
    }
}
