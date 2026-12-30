//! Transactions never escape the writer thread. Reads run on the blocking pool.
use super::now;
use anyhow::{Result, ensure};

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
        crate::migrations::apply(&mut conn)?;
        let mut readers = Vec::new();
        for _ in 0..4 {
            let c = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
            c.execute_batch("PRAGMA query_only=ON;")?;
            readers.push(Mutex::new(c));
        }
        let readers = Arc::new(readers);
        let checkpoint_readers = readers.clone();
        let (writer, rx) = mpsc::channel::<Job>();
        let handle = thread::Builder::new()
            .name("sqlite-writer".into())
            .spawn(move || {
                for job in rx {
                    job(&mut conn);
                }
                let _readers = checkpoint_readers
                    .iter()
                    .map(|reader| {
                        reader
                            .lock()
                            .map_err(|_| anyhow::anyhow!("reader poisoned"))
                    })
                    .collect::<Result<Vec<_>>>()?;
                let busy: u32 =
                    conn.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |r| r.get(0))?;
                ensure!(busy == 0, "WAL checkpoint busy");
                Ok(())
            })?;
        Ok((
            Self {
                writer,
                readers,
                index: Arc::default(),
            },
            Writer(handle),
        ))
    }

    pub async fn write<T: Send + 'static>(
        &self,
        f: impl FnOnce(&Transaction<'_>) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        self.publish(f, |_| {}).await
    }

    // The same writer orders subscription barriers and post-commit notifications.
    pub async fn publish<T: Send + 'static>(
        &self,
        f: impl FnOnce(&Transaction<'_>) -> Result<T> + Send + 'static,
        notify: impl FnOnce(&T) + Send + 'static,
    ) -> Result<T> {
        let (tx, rx) = oneshot::channel();
        self.writer
            .send(Box::new(move |c| {
                let result = (|| {
                    let t = c.transaction_with_behavior(TransactionBehavior::Immediate)?;
                    let value = f(&t)?;
                    t.commit()?;
                    notify(&value);
                    Ok(value)
                })();
                let _ = tx.send(result);
            }))
            .map_err(|_| anyhow::anyhow!("writer closed"))?;
        rx.await?
    }

    pub async fn read<T: Send + 'static>(
        &self,
        f: impl FnOnce(&Connection) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let pool = self.readers.clone();
        let index = self.index.fetch_add(1, Ordering::Relaxed) % pool.len();
        tokio::task::spawn_blocking(move || {
            let conn = pool[index]
                .lock()
                .map_err(|_| anyhow::anyhow!("reader poisoned"))?;
            // A logical read (for example a window and its sealed-page refs)
            // observes one WAL snapshot even when it uses multiple SELECTs.
            let tx = conn.unchecked_transaction()?;
            let value = f(&tx)?;
            tx.commit()?;
            Ok(value)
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
                "INSERT INTO config_generations(generation_digest,accepted_at,is_current) VALUES(?1,?2,1)
                 ON CONFLICT(generation_digest) DO UPDATE SET is_current=1, accepted_at=excluded.accepted_at",
                params![digest, now()?],
            )?;
            Ok(())
        }).await
    }
}
