//! The writer owns transaction ordering and publication. Read leases span one snapshot.
use crate::{cas::Cas, now};
use anyhow::{Result, ensure};
use rusqlite::{
    Connection, ErrorCode, OpenFlags, OptionalExtension, Transaction, TransactionBehavior, params,
};
use std::{
    path::Path,
    sync::{Arc, Mutex, mpsc},
    thread,
    time::{Duration, Instant},
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, oneshot};

const READERS: u32 = 8;
const GROUP_LIMIT: usize = 64;
const GROUP_DRAIN_BUDGET: Duration = Duration::from_millis(4);

type WriterJob = Box<dyn FnOnce(&mut Connection) + Send>;
enum Job {
    Solo(WriterJob),
    Groupable(Box<dyn GroupedJob>),
    Barrier(WriterJob),
    IdleMaintenance,
}

trait GroupedJob: Send {
    fn stage(&mut self, conn: &Connection) -> Result<bool>;
    fn finish(self: Box<Self>, abort: Option<&anyhow::Error>);
}

struct Group<F, N, T> {
    write: Option<F>,
    notify: N,
    result: Option<Result<T>>,
    reply: oneshot::Sender<Result<T>>,
    #[cfg(test)]
    queued: Instant,
}

impl<F, N, T> GroupedJob for Group<F, N, T>
where
    F: FnOnce(&Connection) -> Result<T> + Send,
    N: FnOnce(&T) + Send,
    T: Send,
{
    fn stage(&mut self, conn: &Connection) -> Result<bool> {
        #[cfg(test)]
        crate::tests::load::measure("groupable_writer_wait_us", self.queued.elapsed());
        let result = self.write.take().expect("one attempt per writer job")(conn);
        if let Err(error) = &result
            && let Some(rusqlite::Error::SqliteFailure(failure, _)) =
                error.downcast_ref::<rusqlite::Error>()
            && failure.code != ErrorCode::ConstraintViolation
        {
            return result.map(|_| false);
        }
        let success = result.is_ok();
        self.result = Some(result);
        Ok(success)
    }

    fn finish(self: Box<Self>, abort: Option<&anyhow::Error>) {
        let result = if let Some(error) = abort {
            Err(anyhow::anyhow!("SQLite group aborted: {error:#}"))
        } else {
            self.result.expect("staged group committed")
        };
        if let Ok(value) = &result {
            (self.notify)(value);
        }
        let _ = self.reply.send(result);
    }
}

fn group(conn: &mut Connection, jobs: &mut [Box<dyn GroupedJob>]) -> Result<()> {
    let mut tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    if let [job] = jobs {
        let success = job.stage(&tx)?;
        ensure!(!tx.is_autocommit(), "SQLite rolled back the group");
        if !success {
            tx.finish()?;
            return Ok(());
        }
    } else {
        for job in jobs {
            let sp = tx.savepoint()?;
            let success = job.stage(&sp)?;
            ensure!(!sp.is_autocommit(), "SQLite rolled back the group");
            if success {
                sp.commit()?;
            } else {
                sp.finish()?;
            }
        }
    }
    ensure!(!tx.is_autocommit(), "group ended its transaction");
    #[cfg(test)]
    let commit = Instant::now();
    tx.commit()?;
    #[cfg(test)]
    crate::tests::load::measure("group_commit_us", commit.elapsed());
    Ok(())
}

fn vacuum(conn: &Connection) -> Result<()> {
    if conn.query_row("PRAGMA freelist_count", [], |r| r.get::<_, u64>(0))? > 0 {
        let mut statement = conn.prepare("PRAGMA incremental_vacuum(128)")?;
        let mut rows = statement.query([])?;
        while rows.next()?.is_some() {}
    }
    Ok(())
}

fn writer(mut conn: Connection, rx: &mpsc::Receiver<Job>) -> Result<Connection> {
    let mut next = None;
    let mut idle_maintenance = false;
    loop {
        let job = if let Some(job) = next.take() {
            job
        } else if idle_maintenance {
            match rx.try_recv() {
                Ok(job) => job,
                Err(mpsc::TryRecvError::Empty) => {
                    idle_maintenance = false;
                    if let Err(error) = vacuum(&conn) {
                        eprintln!("owlagent: SQLite incremental vacuum failed: {error:#}");
                    }
                    continue;
                }
                Err(mpsc::TryRecvError::Disconnected) => break,
            }
        } else if let Ok(job) = rx.recv() {
            job
        } else {
            break;
        };
        match job {
            Job::Solo(job) | Job::Barrier(job) => job(&mut conn),
            Job::IdleMaintenance => idle_maintenance = true,
            Job::Groupable(first) => {
                let start = Instant::now();
                let mut jobs = vec![first];
                while jobs.len() < GROUP_LIMIT && start.elapsed() < GROUP_DRAIN_BUDGET {
                    match rx.try_recv() {
                        Ok(Job::Groupable(job)) => jobs.push(job),
                        Ok(job) => {
                            next = Some(job);
                            break;
                        }
                        Err(_) => break,
                    }
                }
                #[cfg(test)]
                let hold = Instant::now();
                let result = group(&mut conn, &mut jobs);
                #[cfg(test)]
                {
                    crate::tests::load::measure("group_hold_us", hold.elapsed());
                    crate::tests::load::record("writer_batch_jobs", jobs.len() as u64);
                }
                for job in jobs {
                    job.finish(result.as_ref().err());
                }
            }
        }
        ensure!(
            conn.is_autocommit(),
            "SQLite writer left an open transaction"
        );
    }
    Ok(conn)
}

struct Readers {
    permits: Arc<Semaphore>,
    idle: Mutex<Vec<Connection>>,
    cas_selection: std::sync::RwLock<()>,
}

struct ReaderLease {
    conn: Option<Connection>,
    pool: Arc<Readers>,
    _permit: OwnedSemaphorePermit,
}

impl Drop for ReaderLease {
    fn drop(&mut self) {
        if let Some(conn) = self.conn.take() {
            self.pool.idle.lock().unwrap().push(conn);
        }
    }
}

#[derive(Clone)]
pub struct Db {
    writer: mpsc::Sender<Job>,
    readers: Arc<Readers>,
    pub(crate) cas: Cas,
}

pub struct Writer {
    handle: thread::JoinHandle<Result<Connection>>,
    readers: Arc<Readers>,
}

impl Writer {
    pub async fn join(self) -> Result<()> {
        let conn = tokio::task::spawn_blocking(move || {
            self.handle
                .join()
                .map_err(|_| anyhow::anyhow!("database writer panicked"))?
        })
        .await??;
        let _permits = self
            .readers
            .permits
            .clone()
            .acquire_many_owned(READERS)
            .await?;
        self.readers.idle.lock().unwrap().clear();
        tokio::task::spawn_blocking(move || {
            conn.execute_batch("PRAGMA optimize")?;
            let busy: u32 = conn.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |r| r.get(0))?;
            ensure!(busy == 0, "WAL checkpoint busy");
            Ok(())
        })
        .await?
    }
}

impl Db {
    pub fn open(path: &Path) -> Result<(Self, Writer)> {
        let mut conn = Connection::open(path)?;
        crate::migrations::apply(&mut conn)?;
        conn.execute_batch(
            "PRAGMA busy_timeout=5000; PRAGMA cache_size=-32768; PRAGMA temp_store=MEMORY;
             PRAGMA wal_autocheckpoint=2000; PRAGMA journal_size_limit=67108864;",
        )?;
        #[cfg(test)]
        crate::tests::load::writer_mode(conn.query_row("PRAGMA synchronous", [], |r| r.get(0))?);
        let mut idle = Vec::new();
        for _ in 0..READERS {
            let c = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
            c.execute_batch(
                "PRAGMA busy_timeout=5000; PRAGMA cache_size=-8192; PRAGMA temp_store=MEMORY;
                 PRAGMA foreign_keys=ON; PRAGMA query_only=ON; PRAGMA mmap_size=0;",
            )?;
            idle.push(c);
        }
        let readers = Arc::new(Readers {
            permits: Arc::new(Semaphore::new(READERS as usize)),
            idle: Mutex::new(idle),
            cas_selection: std::sync::RwLock::default(),
        });
        let (tx, rx) = mpsc::channel::<Job>();
        let handle = thread::Builder::new()
            .name("sqlite-writer".into())
            .spawn(move || writer(conn, &rx))?;
        Ok((
            Self {
                writer: tx,
                readers: readers.clone(),
                cas: Cas::new(path.parent().unwrap_or_else(|| Path::new("."))),
            },
            Writer { handle, readers },
        ))
    }

    fn enqueue(&self, job: Job) -> Result<()> {
        self.writer
            .send(job)
            .map_err(|_| anyhow::anyhow!("writer closed"))
    }

    pub async fn write<T: Send + 'static>(
        &self,
        f: impl FnOnce(&Transaction<'_>) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        self.publish(f, |_| {}).await
    }

    pub async fn write_guarded<T: Send + 'static>(
        &self,
        guard: impl Send + 'static,
        f: impl FnOnce(&Transaction<'_>) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        self.publish(f, move |_| drop(guard)).await
    }

    pub async fn publish<T: Send + 'static>(
        &self,
        f: impl FnOnce(&Transaction<'_>) -> Result<T> + Send + 'static,
        notify: impl FnOnce(&T) + Send + 'static,
    ) -> Result<T> {
        let (tx, rx) = oneshot::channel();
        #[cfg(test)]
        let queued = Instant::now();
        self.enqueue(Job::Solo(Box::new(move |c| {
            #[cfg(test)]
            crate::tests::load::measure("solo_writer_wait_us", queued.elapsed());
            #[cfg(test)]
            let hold = Instant::now();
            let result = (|| {
                let t = c.transaction_with_behavior(TransactionBehavior::Immediate)?;
                let value = f(&t)?;
                #[cfg(test)]
                let commit = Instant::now();
                t.commit()?;
                #[cfg(test)]
                crate::tests::load::measure("solo_commit_us", commit.elapsed());
                notify(&value);
                Ok(value)
            })();
            #[cfg(test)]
            crate::tests::load::measure("solo_hold_us", hold.elapsed());
            let _ = tx.send(result);
        })))?;
        rx.await?
    }

    /// Opt-in for idempotent SQL. Notifications run in queue order once the whole group commits.
    pub async fn publish_grouped<T: Send + 'static>(
        &self,
        f: impl FnOnce(&Connection) -> Result<T> + Send + 'static,
        notify: impl FnOnce(&T) + Send + 'static,
    ) -> Result<T> {
        let (reply, rx) = oneshot::channel();
        self.enqueue(Job::Groupable(Box::new(Group {
            write: Some(f),
            notify,
            result: None,
            reply,
            #[cfg(test)]
            queued: Instant::now(),
        })))?;
        rx.await?
    }

    pub async fn barrier<T: Send + 'static>(
        &self,
        f: impl FnOnce(&Connection) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let (reply, rx) = oneshot::channel();
        self.enqueue(Job::Barrier(Box::new(move |c| {
            let _ = reply.send(f(c));
        })))?;
        rx.await?
    }

    pub fn idle_maintenance(&self) -> Result<()> {
        self.enqueue(Job::IdleMaintenance)
    }

    pub async fn read<T: Send + 'static>(
        &self,
        f: impl FnOnce(&Connection) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        self.read_snapshot(false, f)
            .await?
            .ok_or_else(|| anyhow::anyhow!("read snapshot skipped"))
    }

    /// A final GC recheck must exclude readers selecting a digest from an older
    /// snapshot until they have registered their file leases.
    pub(crate) async fn collect_cas(
        &self,
        f: impl FnOnce(&Connection) -> Result<bool> + Send + 'static,
    ) -> Result<bool> {
        Ok(self.read_snapshot(true, f).await?.unwrap_or(false))
    }

    fn read_snapshot<T: Send + 'static>(
        &self,
        collect: bool,
        f: impl FnOnce(&Connection) -> Result<T> + Send + 'static,
    ) -> impl Future<Output = Result<Option<T>>> + Send {
        let pool = self.readers.clone();
        async move {
            #[cfg(test)]
            let queued = Instant::now();
            let permit = pool.permits.clone().acquire_owned().await?;
            #[cfg(test)]
            crate::tests::load::measure("reader_wait_us", queued.elapsed());
            let conn = pool
                .idle
                .lock()
                .unwrap()
                .pop()
                .expect("a reader per permit");
            let lease = ReaderLease {
                conn: Some(conn),
                pool,
                _permit: permit,
            };
            tokio::task::spawn_blocking(move || {
                let snapshot = || {
                    let tx = lease
                        .conn
                        .as_ref()
                        .expect("checked out")
                        .unchecked_transaction()?;
                    let value = f(&tx)?;
                    tx.commit()?;
                    Ok(Some(value))
                };
                if collect {
                    let Ok(_gate) = lease.pool.cas_selection.try_write() else {
                        return Ok(None);
                    };
                    snapshot()
                } else {
                    let _gate = lease.pool.cas_selection.read().unwrap();
                    snapshot()
                }
            })
            .await?
        }
    }

    pub async fn current(&self) -> Result<Option<String>> {
        self.read(|c| {
            Ok(c.prepare_cached(
                "SELECT generation_digest FROM config_generations WHERE is_current=1",
            )?
            .query_row([], |r| r.get(0))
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

#[cfg(test)]
mod tests {
    use super::*;

    fn queued(
        send: &mpsc::Sender<Job>,
        write: impl FnOnce(&Connection) -> Result<u64> + Send + 'static,
        notify: impl FnOnce(&u64) + Send + 'static,
    ) -> oneshot::Receiver<Result<u64>> {
        let (reply, rx) = oneshot::channel();
        send.send(Job::Groupable(Box::new(Group {
            write: Some(write),
            notify,
            result: None,
            reply,
            queued: Instant::now(),
        })))
        .unwrap();
        rx
    }

    fn insert(conn: &Connection, n: u64) -> Result<u64> {
        conn.execute("INSERT INTO sample VALUES(?)", [n])?;
        Ok(n)
    }

    fn values(conn: &Connection) -> Result<Vec<u64>> {
        Ok(conn
            .prepare("SELECT n FROM sample ORDER BY n")?
            .query_map([], |r| r.get(0))?
            .collect::<rusqlite::Result<_>>()?)
    }

    fn fixture() -> Result<Connection> {
        let conn = Connection::open_in_memory()?;
        conn.execute_batch("CREATE TABLE sample(n INTEGER PRIMARY KEY)")?;
        Ok(conn)
    }

    #[test]
    fn failed_job_rolls_back_to_its_savepoint_and_siblings_commit() -> Result<()> {
        let (send, recv) = mpsc::channel();
        let (notify, events) = mpsc::channel();
        let first = notify.clone();
        let a = queued(&send, |c| insert(c, 1), move |n| first.send(*n).unwrap());
        let b = queued(
            &send,
            |c| {
                insert(c, 2)?;
                anyhow::bail!("domain error")
            },
            |_| panic!("rolled back"),
        );
        let c = queued(&send, |c| insert(c, 3), move |n| notify.send(*n).unwrap());
        drop(send);
        assert_eq!(values(&writer(fixture()?, &recv)?)?, [1, 3]);
        assert_eq!(events.into_iter().collect::<Vec<_>>(), [1, 3]);
        assert_eq!(a.blocking_recv()??, 1);
        assert_eq!(b.blocking_recv()?.unwrap_err().to_string(), "domain error");
        assert_eq!(c.blocking_recv()??, 3);
        Ok(())
    }

    #[test]
    fn fatal_rollback_aborts_entire_group_without_replay_or_notification() -> Result<()> {
        let (send, recv) = mpsc::channel();
        let a = queued(&send, |c| insert(c, 1), |_| panic!("aborted group"));
        let b = queued(
            &send,
            |c| {
                c.execute("INSERT OR ROLLBACK INTO sample VALUES(1)", [])?;
                panic!("expected uniqueness violation")
            },
            |_| panic!("aborted group"),
        );
        let c = queued(
            &send,
            |_| panic!("aborted group ran another job"),
            |_| panic!("aborted group"),
        );
        // A distinct job after the failed group still executes on a clean connection.
        send.send(Job::Barrier(Box::new(|c| {
            assert_eq!(values(c).unwrap(), [] as [u64; 0]);
        })))
        .unwrap();
        drop(send);
        assert_eq!(values(&writer(fixture()?, &recv)?)?, [] as [u64; 0]);
        for reply in [a, b, c] {
            assert!(
                reply
                    .blocking_recv()?
                    .unwrap_err()
                    .to_string()
                    .contains("group aborted")
            );
        }
        Ok(())
    }

    #[test]
    fn barrier_observes_committed_prefix_then_delivers_only_live_suffix() -> Result<()> {
        let (send, recv) = mpsc::channel();
        let (feed, _) = tokio::sync::broadcast::channel(16);
        let a_feed = feed.clone();
        let a = queued(
            &send,
            |c| insert(c, 1),
            move |n| {
                let _ = a_feed.send(*n);
            },
        );
        let (attached, snapshot) = mpsc::channel();
        let attach = feed.clone();
        send.send(Job::Barrier(Box::new(move |c| {
            assert!(c.is_autocommit());
            attached
                .send((values(c).unwrap(), attach.subscribe()))
                .unwrap();
        })))
        .unwrap();
        let c = queued(
            &send,
            |c| insert(c, 3),
            move |n| {
                let _ = feed.send(*n);
            },
        );
        drop(send);
        assert_eq!(values(&writer(fixture()?, &recv)?)?, [1, 3]);
        let (prefix, mut live) = snapshot.recv()?;
        assert_eq!(prefix, [1]);
        assert_eq!(live.try_recv()?, 3);
        assert!(live.try_recv().is_err());
        assert_eq!(a.blocking_recv()??, 1);
        assert_eq!(c.blocking_recv()??, 3);
        Ok(())
    }
}
