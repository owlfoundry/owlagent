use anyhow::{Context, Result, ensure};
use rusqlite::{Connection, OptionalExtension as _};
use std::{fs, path::Path};

pub(super) const DB: &str = "state.db";
const SIDECARS: [&str; 3] = ["state.db-wal", "state.db-shm", "state.db-journal"];

fn wal(connection: &Connection) -> Result<()> {
    let mode: String = connection.query_row("PRAGMA journal_mode=WAL", [], |row| row.get(0))?;
    ensure!(mode == "wal", "SQLite refused WAL mode");
    Ok(())
}

fn validate(connection: &Connection) -> Result<()> {
    let check: String = connection.query_row("PRAGMA quick_check", [], |row| row.get(0))?;
    ensure!(check == "ok", "SQLite quick_check failed: {check}");
    ensure!(
        !connection.prepare("PRAGMA foreign_key_check")?.exists([])?,
        "SQLite foreign_key_check failed"
    );
    Ok(())
}

pub(super) fn snapshot(root: &Path, txn: &Path) -> Result<Option<String>> {
    let source = root.join(DB);
    if !source.try_exists()? {
        require_no_sidecars(root)?;
        return Ok(None);
    }
    let temporary = txn.join("backup.tmp");
    let backup = txn.join("backup.db");
    // The last read/write connection removes WAL sidecars when closing. An
    // isolated read-only VACUUM source can leave those sidecars behind.
    let connection = Connection::open(source)?;
    crate::migrations::verify_readonly(&connection)?;
    let auto_vacuum: u8 = connection.pragma_query_value(None, "auto_vacuum", |r| r.get(0))?;
    // VACUUM INTO writes its destination; unlike the shared readers, this connection has no query_only pragma.
    connection.execute(
        "VACUUM INTO ?1",
        [temporary.to_str().context("non-UTF8 backup path")?],
    )?;
    drop(connection);
    let snapshot = Connection::open(&temporary)?;
    wal(&snapshot)?;
    let backup_auto_vacuum: u8 = snapshot.pragma_query_value(None, "auto_vacuum", |r| r.get(0))?;
    ensure!(
        backup_auto_vacuum == auto_vacuum,
        "SQLite snapshot changed auto_vacuum mode"
    );
    validate(&snapshot)?;
    drop(snapshot);
    fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&temporary)?
        .sync_all()?;
    fs::rename(temporary, &backup)?;
    super::sync_dir(txn)?;
    Ok(Some(super::digest_file(&backup)?))
}

fn require_no_sidecars(root: &Path) -> Result<()> {
    for name in SIDECARS {
        ensure!(
            !root.join(name).try_exists()?,
            "SQLite restore requires zero sidecars: {name}"
        );
    }
    Ok(())
}

pub(super) fn restore(root: &Path, txn: &Path, digest: Option<&str>) -> Result<()> {
    let db = root.join(DB);
    let snapshot = txn.join("backup.db");
    if let Some(digest) = digest {
        ensure!(
            super::digest_file(&snapshot)? == digest,
            "upgrade backup digest mismatch"
        );
        if require_no_sidecars(root).is_ok()
            && db.try_exists()?
            && super::digest_file(&db)? == digest
        {
            return super::sync_dir(root);
        }
    }
    let quarantine = txn.join("failed_db");
    crate::files::private_dir(&quarantine)?;
    for name in SIDECARS.into_iter().chain([DB]) {
        let path = root.join(name);
        if path.try_exists()? {
            let target = quarantine.join(name);
            ensure!(
                !target.try_exists()?,
                "restore would overwrite quarantined {name}"
            );
            fs::rename(path, target)?;
        }
    }
    require_no_sidecars(root)?;
    super::sync_dir(&quarantine)?;
    super::sync_dir(root)?;
    if digest.is_some() {
        let temporary = txn.join("restore.tmp");
        super::remove_if_exists(&temporary)?;
        super::copy_new(&snapshot, &temporary)?;
        fs::rename(&temporary, db)?;
        super::sync_dir(root)?;
    }
    Ok(())
}

pub(super) fn probation_db(root: &Path) -> Result<()> {
    let mut conn = Connection::open(root.join(DB))?;
    crate::migrations::apply(&mut conn)?;
    wal(&conn)?;
    validate(&conn)?;
    let generation: Option<String> = conn
        .query_row(
            "SELECT generation_digest FROM config_generations WHERE is_current = 1",
            [],
            |row| row.get(0),
        )
        .optional()?;
    if let Some(digest) = generation {
        crate::config::generation(root, &digest)?;
    }
    for name in ["auth/api_keys.json", "auth/oauth_accounts.json"] {
        let path = root.join(name);
        if path.try_exists()? {
            serde_json::from_reader::<_, serde_json::Value>(fs::File::open(path)?)?;
        }
    }
    let busy: u32 = conn.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |r| r.get(0))?;
    ensure!(busy == 0, "trial WAL checkpoint busy");
    Ok(())
}

#[test]
fn sqlite_snapshot_restores_wal_with_no_sidecars() {
    let temp = tempfile::TempDir::new().unwrap();
    let root = temp.path();
    let txn = root.join("txn");
    crate::files::private_dir(&txn).unwrap();
    let mut conn = Connection::open(root.join(DB)).unwrap();
    crate::migrations::apply(&mut conn).unwrap();
    conn.execute_batch("CREATE TABLE sample (n INTEGER); INSERT INTO sample VALUES (1)")
        .unwrap();
    drop(conn);
    let digest = snapshot(root, &txn).unwrap().unwrap();
    require_no_sidecars(root).unwrap();
    assert_eq!(fs::read_dir(&txn).unwrap().count(), 1);
    let conn = Connection::open(root.join(DB)).unwrap();
    conn.execute("UPDATE sample SET n = 2", []).unwrap();
    drop(conn);
    for sidecar in SIDECARS {
        fs::write(root.join(sidecar), b"candidate sidecar").unwrap();
    }
    assert!(require_no_sidecars(root).is_err());
    restore(root, &txn, Some(&digest)).unwrap();
    require_no_sidecars(root).unwrap();
    restore(root, &txn, Some(&digest)).unwrap();
    let conn = Connection::open(root.join(DB)).unwrap();
    let mode: String = conn
        .query_row("PRAGMA journal_mode", [], |row| row.get(0))
        .unwrap();
    let n: u32 = conn
        .query_row("SELECT n FROM sample", [], |row| row.get(0))
        .unwrap();
    assert_eq!((mode.as_str(), n), ("wal", 1));
    let auto_vacuum: u8 = conn
        .pragma_query_value(None, "auto_vacuum", |r| r.get(0))
        .unwrap();
    assert_eq!(auto_vacuum, 2);
    validate(&conn).unwrap();
    drop(conn);
    require_no_sidecars(root).unwrap();
}
