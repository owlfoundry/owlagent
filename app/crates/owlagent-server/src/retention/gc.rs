//! Immutable CAS files and SDK-managed blob pins have separate ownership.
use super::BATCH;
use crate::{
    cas::{Cas, KINDS, Key, Kind},
    db::Db,
    http::Shared,
};
use anyhow::{Result, anyhow};
use owlagent::storage::state::{PinId, StateBlobStore};
use rusqlite::{Connection, params};
use std::{collections::HashMap, fs::Metadata, path::Path, time::SystemTime};
use time::OffsetDateTime;
use tokio::sync::RwLock;
use tokio_util::sync::CancellationToken;

const GRACE: time::Duration = time::Duration::hours(1);
const MAX_CANDIDATES: usize = 65_536;

pub(crate) const fn cas_root_sql(kind: Kind) -> &'static str {
    match kind {
        Kind::Checkpoint => {
            "SELECT EXISTS(SELECT 1 FROM threads WHERE selected_checkpoint_digest=?1
            UNION ALL SELECT 1 FROM runs WHERE latest_checkpoint_digest=?1
            UNION ALL SELECT 1 FROM turn_cuts WHERE digest=?1
            UNION ALL SELECT 1 FROM computer_head WHERE checkpoint_digest=?1)"
        }
        Kind::Composition => "SELECT EXISTS(SELECT 1 FROM runs WHERE composition_digest=?1)",
        Kind::DisplayPage => "SELECT EXISTS(SELECT 1 FROM display_pages WHERE digest_sha256=?1)",
        Kind::Computer => "SELECT EXISTS(SELECT 1 FROM computer_head WHERE display_digest=?1)",
        Kind::McpApp => {
            "SELECT EXISTS(SELECT 1 FROM mcp_app_references WHERE snapshot_digest=?1 OR resource_digest=?1)"
        }
    }
}

pub(crate) const BLOB_PIN_ROOT: &str =
    "SELECT EXISTS(SELECT 1 FROM threads WHERE selected_state_pin_id=?1
    UNION ALL SELECT 1 FROM runs WHERE latest_cut_id=?2 AND latest_checkpoint_digest IS NOT NULL
    UNION ALL SELECT 1 FROM turn_cuts WHERE pin_id=?1)";

fn referenced(db: &Connection, key: &Key) -> Result<bool> {
    Ok(db
        .prepare_cached(cas_root_sql(key.kind))?
        .query_row([&key.digest], |r| r.get(0))?)
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct Stamp {
    len: u64,
    modified: SystemTime,
    #[cfg(unix)]
    identity: (u64, u64),
}

impl Stamp {
    fn from_file(metadata: &Metadata) -> Option<Self> {
        #[cfg(unix)]
        use std::os::unix::fs::MetadataExt;
        metadata
            .is_file()
            .then(|| {
                Some(Self {
                    len: metadata.len(),
                    modified: metadata.modified().ok()?,
                    #[cfg(unix)]
                    identity: (metadata.dev(), metadata.ino()),
                })
            })
            .flatten()
    }

    fn read(path: &Path) -> Result<Option<Self>> {
        match std::fs::symlink_metadata(path) {
            Ok(metadata) => Ok(Self::from_file(&metadata)),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error.into()),
        }
    }
}

struct Unreferenced {
    stamp: Stamp,
    first: OffsetDateTime,
    seen: OffsetDateTime,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
struct Candidate {
    kind: Kind,
    digest: [u8; 32],
}

impl Candidate {
    fn decode(key: &Key) -> Result<Self> {
        let mut digest = [0; 32];
        hex::decode_to_slice(&key.digest, &mut digest)?;
        Ok(Self {
            kind: key.kind,
            digest,
        })
    }
}

#[derive(Default)]
pub(super) struct Collector(HashMap<Candidate, Unreferenced>);

impl Collector {
    fn observe(&mut self, key: Candidate, stamp: Stamp, now: OffsetDateTime) -> bool {
        // Keep existing observations until they get their second pass. Excess
        // candidates wait for capacity rather than bypassing the grace period.
        if self.0.len() >= MAX_CANDIDATES && !self.0.contains_key(&key) {
            return false;
        }
        let candidate = self.0.entry(key).or_insert_with(|| Unreferenced {
            stamp,
            first: now,
            seen: now,
        });
        if candidate.stamp != stamp {
            candidate.stamp = stamp;
            candidate.first = now;
        }
        candidate.seen = now;
        now - candidate.first >= GRACE
    }

    async fn batch(
        &mut self,
        app: &Shared,
        files: Vec<(Key, Stamp)>,
        now: OffsetDateTime,
    ) -> Result<()> {
        let files = app
            .db
            .read(move |db| {
                files
                    .into_iter()
                    .map(|(key, stamp)| Ok((referenced(db, &key)?, key, stamp)))
                    .collect::<Result<Vec<_>>>()
            })
            .await?;
        let mut eligible = Vec::new();
        for (referenced, key, stamp) in files {
            let candidate = Candidate::decode(&key)?;
            if referenced {
                self.0.remove(&candidate);
            } else if self.observe(candidate, stamp, now) {
                eligible.push((key, candidate));
            }
        }
        if eligible.is_empty() {
            return Ok(());
        }
        for (key, candidate) in eligible {
            let stamp = self.0[&candidate].stamp;
            let cas = app.db.cas.clone();
            // One fresh read transaction per final check. Sharing a snapshot across
            // keys would miss a reference committed before a later lease check.
            if app
                .db
                .collect_cas(move |db| unlink(db, &cas, &key, &stamp))
                .await?
            {
                self.0.remove(&candidate);
            }
        }
        Ok(())
    }

    pub(super) async fn sweep(&mut self, app: &Shared, now: OffsetDateTime) -> Result<()> {
        for kind in KINDS {
            let mut entries = tokio::fs::read_dir(app.db.cas.directory(kind)).await?;
            let mut files = Vec::with_capacity(BATCH);
            while !app.stop.is_cancelled() {
                let Some(entry) = entries.next_entry().await? else {
                    break;
                };
                let path = entry.path();
                let Some(digest) = path
                    .file_stem()
                    .and_then(|value| value.to_str())
                    .filter(|value| Key::valid(value))
                else {
                    continue;
                };
                if path.extension().is_none_or(|ext| ext != "json") {
                    continue;
                }
                match entry.metadata().await {
                    Ok(metadata) => {
                        if let Some(stamp) = Stamp::from_file(&metadata) {
                            files.push((
                                Key {
                                    kind,
                                    digest: digest.to_owned(),
                                },
                                stamp,
                            ));
                        }
                    }
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => (),
                    Err(error) => return Err(error.into()),
                }
                if files.len() == BATCH {
                    self.batch(app, std::mem::take(&mut files), now).await?;
                    tokio::task::yield_now().await;
                }
            }
            if app.stop.is_cancelled() {
                return Ok(());
            }
            self.batch(app, files, now).await?;
        }
        self.0.retain(|_, entry| entry.seen == now);
        Ok(())
    }
}

fn unlink(db: &Connection, cas: &Cas, key: &Key, expected: &Stamp) -> Result<bool> {
    Ok(cas
        .when_unleased(key, || {
            // A fresh query, not a sweep-wide snapshot. Writers hold their lease through commit.
            let path = cas.path(key);
            if !referenced(db, key)? && Stamp::read(&path)?.as_ref() == Some(expected) {
                match std::fs::remove_file(path) {
                    Ok(()) => (),
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => (),
                    Err(error) => return Err(error.into()),
                }
            }
            Ok(())
        })?
        .is_some())
}

pub(super) async fn prune_checkpoints(app: &Shared) -> Result<()> {
    let mut cursor = 0;
    while !app.stop.is_cancelled() {
        let next = app.db.write(move |tx| {
            let upper: Option<i64> = tx.prepare_cached("SELECT max(rowid) FROM (
                SELECT rowid FROM runs WHERE rowid>?1 ORDER BY rowid LIMIT ?2)")?
                .query_row(params![cursor, BATCH], |r| r.get(0))?;
            if let Some(upper) = upper {
                tx.execute("UPDATE runs AS r SET latest_checkpoint_digest=NULL
                    WHERE r.rowid>?1 AND r.rowid<=?2 AND r.latest_checkpoint_digest IS NOT NULL
                    AND r.ended_at IS NOT NULL AND r.status!='provider_suspended'
                    AND NOT EXISTS(SELECT 1 FROM threads t WHERE t.thread_id=r.thread_id AND t.selected_cut_id=r.latest_cut_id)
                    AND NOT EXISTS(SELECT 1 FROM runs active WHERE active.thread_id=r.thread_id AND active.ended_at IS NULL
                        AND active.predecessor_cut_id=r.latest_cut_id)
                    AND NOT EXISTS(SELECT 1 FROM restart_handoffs h WHERE h.run_id=r.run_id AND h.state!='consumed')
                    AND NOT EXISTS(SELECT 1 FROM steering_submissions s WHERE s.run_id=r.run_id AND s.state='pending')",
                    params![cursor, upper])?;
            }
            Ok(upper)
        }).await?;
        let Some(next) = next else {
            break;
        };
        cursor = next;
        tokio::task::yield_now().await;
    }
    Ok(())
}

pub(crate) async fn retire_blobs(app: &Shared) -> Result<()> {
    let idle = retire_outbox(&app.db, app.blobs.as_ref(), &app.blob_users, &app.stop).await?;
    if idle
        && !app.stop.is_cancelled()
        && let Ok(_exclusive) = app.blob_users.try_write()
    {
        app.blobs
            .sweep_unreferenced()
            .await
            .map_err(|error| anyhow!("SDK blob sweep: {error}"))?;
    }
    Ok(())
}

async fn retire_outbox(
    db: &Db,
    store: &dyn StateBlobStore,
    users: &RwLock<()>,
    stop: &CancellationToken,
) -> Result<bool> {
    let mut after = String::new();
    while !stop.is_cancelled() {
        let cursor = after.clone();
        let pins = db.read(move |c| {
            Ok(c.prepare_cached("SELECT pin_id FROM blob_pin_retirements WHERE pin_id>? ORDER BY pin_id LIMIT 4")?
                .query_map([cursor], |r| r.get::<_, String>(0))?.collect::<rusqlite::Result<Vec<_>>>()?)
        }).await?;
        if pins.is_empty() {
            return Ok(true);
        }
        let mut released = Vec::new();
        let mut idle = true;
        for pin in pins {
            if stop.is_cancelled() {
                idle = false;
                break;
            }
            // Give admission and existing consumers a chance between pins. Hold
            // exclusion only for the root recheck and the SDK release itself.
            let Ok(exclusive) = users.try_write() else {
                idle = false;
                break;
            };
            let release = release_blob_pin(db, store, &pin).await;
            drop(exclusive);
            after.clone_from(&pin);
            if release? {
                released.push(pin);
            }
            tokio::task::yield_now().await;
        }
        delete_outbox(db, released).await?;
        if !idle {
            return Ok(false);
        }
    }
    Ok(false)
}

async fn delete_outbox(db: &Db, released: Vec<String>) -> Result<()> {
    if !released.is_empty() {
        db.write(move |tx| {
            let mut delete =
                tx.prepare_cached("DELETE FROM blob_pin_retirements WHERE pin_id=?")?;
            for pin in released {
                delete.execute([pin])?;
            }
            Ok(())
        })
        .await?;
    }
    Ok(())
}

async fn release_blob_pin(db: &Db, store: &dyn StateBlobStore, pin: &str) -> Result<bool> {
    let key = pin.to_owned();
    let cut = pin.strip_prefix("owlagent.checkpoint:").map(str::to_owned);
    let referenced = db
        .read(move |db| {
            Ok(db
                .prepare_cached(BLOB_PIN_ROOT)?
                .query_row(params![key, cut], |r| r.get::<_, bool>(0))?)
        })
        .await?;
    if referenced {
        return Ok(false);
    }
    match store.release_pin(&PinId::new(pin)).await {
        Ok(()) => Ok(true),
        Err(error) => {
            eprintln!("owlagent: blob pin retirement deferred: {error}");
            Ok(false)
        }
    }
}

#[test]
fn second_pass_does_not_unlink_reused_old_files_or_new_references() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut db = Connection::open(dir.path().join("state.db"))?;
    crate::migrations::apply(&mut db)?;
    let cas = Cas::new(dir.path());
    std::fs::create_dir_all(cas.directory(Kind::Checkpoint))?;
    let data = b"{\"cut\":\"retained\"}";
    let original = cas.store(Kind::Checkpoint, data)?;
    let key = Key {
        kind: Kind::Checkpoint,
        digest: original.digest().into(),
    };
    let path = original.path();
    let stamp = Stamp::read(&path)?.unwrap();
    drop(original);
    let now = OffsetDateTime::from_unix_timestamp(1_800_000_000)?;
    let mut collector = Collector::default();
    let candidate = Candidate::decode(&key)?;
    assert_eq!(hex::encode(candidate.digest), key.digest);
    assert!(!collector.observe(candidate, stamp, now));
    let reused = cas.store(Kind::Checkpoint, data)?;
    assert_eq!(Stamp::read(&path)?.unwrap().modified, stamp.modified);
    assert!(collector.observe(candidate, stamp, now + GRACE));
    unlink(&db, &cas, &key, &stamp)?;
    assert!(path.exists());
    db.execute("INSERT INTO threads(thread_id,lineage_id,kind,created_at,updated_at,activity_at,touched_at,selected_checkpoint_digest)
        VALUES('t','t','root','now','now','now','now',?)", [&key.digest])?;
    drop(reused);
    unlink(&db, &cas, &key, &stamp)?;
    assert!(path.exists());
    db.execute("UPDATE threads SET selected_checkpoint_digest=NULL", [])?;
    unlink(&db, &cas, &key, &stamp)?;
    assert!(!path.exists());
    Ok(())
}

#[tokio::test]
async fn outbox_keeps_rebound_pin_until_its_last_reference_is_gone() -> Result<()> {
    use owlagent::storage::{reference::LocalDirStateBlobStore, state::StateStoreConfig};
    use std::sync::Arc;

    const PIN: &str = "owlagent.checkpoint:cut_original";
    let dir = tempfile::tempdir()?;
    let (db, writer) = Db::open(&dir.path().join("state.db"))?;
    let store = LocalDirStateBlobStore::open(
        dir.path().join("blobs"),
        StateStoreConfig {
            scope: "fixture".into(),
            authorize: Arc::new(|scope, _| scope == "fixture"),
        },
    )
    .await?;
    let blob = store
        .put(
            &PinId::new(PIN),
            axum::body::Bytes::from_static(b"retained payload"),
        )
        .await?;
    db.write(|tx| {
        for id in ["original", "rebound"] {
            tx.execute("INSERT INTO threads(thread_id,lineage_id,kind,created_at,activity_at,touched_at,updated_at,selected_state_pin_id)
                VALUES(?1,?1,'root','now','now','now','now',?2)", params![id,PIN])?;
        }
        super::retire_pin(tx, "original", None)?;
        tx.execute("UPDATE threads SET selected_state_pin_id=NULL WHERE thread_id='original'", [])?;
        Ok(())
    }).await?;
    retire_outbox(&db, &store, &RwLock::new(()), &CancellationToken::new()).await?;
    assert_eq!(store.sweep_unreferenced().await?, 0);
    assert_eq!(store.load(&blob).await?.as_ref(), b"retained payload");
    db.write(|tx| {
        assert_eq!(
            tx.query_row("SELECT count(*) FROM blob_pin_retirements", [], |r| r
                .get::<_, u32>(0))?,
            1
        );
        super::retire_pin(tx, "rebound", None)?;
        tx.execute(
            "UPDATE threads SET selected_state_pin_id=NULL WHERE thread_id='rebound'",
            [],
        )?;
        Ok(())
    })
    .await?;
    retire_outbox(&db, &store, &RwLock::new(()), &CancellationToken::new()).await?;
    retire_outbox(&db, &store, &RwLock::new(()), &CancellationToken::new()).await?;
    assert_eq!(store.sweep_unreferenced().await?, 1);
    assert!(store.load(&blob).await.is_err());
    assert_eq!(
        db.read(|db| Ok(db
            .query_row("SELECT count(*) FROM blob_pin_retirements", [], |r| r
                .get::<_, u32>(0))?))
            .await?,
        0
    );
    store.close().await;
    drop(db);
    writer.join().await
}

#[tokio::test]
async fn cascades_and_collector_respect_a_reader_selecting_from_the_old_snapshot() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let (db, writer) = Db::open(&dir.path().join("state.db"))?;
    let cas = db.cas.clone();
    std::fs::create_dir_all(cas.directory(Kind::Checkpoint))?;
    let payload = b"old checkpoint selected by reader";
    let initial = cas.store(Kind::Checkpoint, payload)?;
    let digest = initial.digest().to_owned();
    let key = Key {
        kind: Kind::Checkpoint,
        digest: digest.clone(),
    };
    let path = initial.path();
    let stamp = Stamp::read(&path)?.unwrap();
    db.write(move |tx| {
        tx.execute("INSERT INTO threads(thread_id,lineage_id,kind,created_at,activity_at,touched_at,updated_at,selected_checkpoint_digest)
            VALUES('root','root','root','now','now','now','now',?1)", [digest])?;
        tx.execute("WITH RECURSIVE ids(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM ids WHERE n<1024)
            INSERT INTO threads(thread_id,lineage_id,kind,parent_thread_id,auto_followup,created_at,activity_at,touched_at,updated_at)
            SELECT 'child-'||n,'root','async_child','root',0,'now','now','now','now' FROM ids", [])?;
        Ok(())
    }).await?;
    drop(initial);
    let reader = db.clone();
    let selecting = cas.clone();
    let (started, ready) = tokio::sync::oneshot::channel();
    let (advance, wait) = std::sync::mpsc::channel();
    let lease = tokio::spawn(async move {
        reader
            .read(move |tx| {
                let digest = tx.query_row(
                    "SELECT selected_checkpoint_digest FROM threads WHERE thread_id='root'",
                    [],
                    |row| row.get(0),
                )?;
                started.send(()).unwrap();
                wait.recv()?;
                selecting.lease(Kind::Checkpoint, digest)
            })
            .await
    });
    ready.await?;
    db.write(|tx| {
        tx.execute("DELETE FROM threads WHERE thread_id='root'", [])?;
        Ok(())
    })
    .await?;
    assert_eq!(
        db.read(|tx| Ok(tx.query_row("SELECT count(*) FROM threads", [], |r| r.get::<_, u32>(0))?))
            .await?,
        0
    );
    let attempt = |key: Key, cas: Cas| db.collect_cas(move |tx| unlink(tx, &cas, &key, &stamp));
    assert!(!attempt(key.clone(), cas.clone()).await?);
    assert!(path.exists());
    advance.send(())?;
    let leased = lease.await??;
    assert!(!attempt(key.clone(), cas.clone()).await?);
    assert_eq!(leased.read()?.as_slice(), payload);
    drop(leased);
    assert!(attempt(key, cas).await?);
    assert!(!path.exists());
    drop(db);
    writer.join().await
}

#[tokio::test]
async fn retirement_releases_the_gate_between_pins_for_a_waiting_native_consumer() -> Result<()> {
    use owlagent::storage::{
        reference::LocalDirStateBlobStore,
        state::{StateOperation, StateStoreConfig},
    };
    use std::sync::{Arc, Mutex};

    let dir = tempfile::tempdir()?;
    let (db, writer) = Db::open(&dir.path().join("state.db"))?;
    let (entered, first) = tokio::sync::oneshot::channel();
    let (resume, resume_release) = std::sync::mpsc::channel();
    let pause = Mutex::new(Some((entered, resume_release)));
    let store = Arc::new(
        LocalDirStateBlobStore::open(
            dir.path().join("blobs"),
            StateStoreConfig {
                scope: "fixture".into(),
                authorize: Arc::new(move |_, action| {
                    if matches!(action, StateOperation::ReleasePin(_))
                        && let Some((entered, resume)) = pause.lock().unwrap().take()
                    {
                        let _ = entered.send(());
                        resume.recv().unwrap();
                    }
                    true
                }),
            },
        )
        .await?,
    );
    let users = Arc::new(RwLock::new(()));
    db.write(|tx| {
        for index in 0..(BATCH * 2) {
            tx.execute(
                "INSERT INTO blob_pin_retirements VALUES (?)",
                [format!("fixture_{index:04}")],
            )?;
        }
        Ok(())
    })
    .await?;
    let consumer = users.read().await;
    assert!(!retire_outbox(&db, store.as_ref(), &users, &CancellationToken::new()).await?);
    drop(consumer);
    let worker = {
        let db = db.clone();
        let store = store.clone();
        let users = users.clone();
        tokio::spawn(async move {
            retire_outbox(&db, store.as_ref(), &users, &CancellationToken::new()).await
        })
    };
    first.await?;
    let mut waiting = Box::pin(users.read());
    assert!(
        futures_util::poll!(&mut waiting).is_pending(),
        "release must exclude an active pin consumer"
    );
    resume.send(())?;
    let _consumer = waiting.await;
    assert!(
        !worker.await??,
        "queued Native admission must interrupt the sweep"
    );
    let left = db
        .read(|c| {
            Ok(
                c.query_row("SELECT count(*) FROM blob_pin_retirements", [], |r| {
                    r.get::<_, usize>(0)
                })?,
            )
        })
        .await?;
    assert_eq!(left, BATCH * 2 - 1);
    store.close().await;
    drop(db);
    writer.join().await
}
