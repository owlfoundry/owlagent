//! An application database must contain an exact prefix of the embedded schema.
use anyhow::{Result, ensure};
use rusqlite::{Connection, TransactionBehavior, params};

pub struct Migration {
    pub version: i64,
    pub name: &'static str,
    pub checksum: &'static str,
    pub sql: &'static str,
}
include!(concat!(env!("OUT_DIR"), "/migrations.rs"));

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum MigrationError {
    #[error("database migration {0} is newer than this binary")]
    UnsupportedNewerVersion(i64),
    #[error("migration {0} differs from its recorded name or checksum")]
    ChecksumMismatch(i64),
    #[error("database migration history is not a prefix: expected {0}")]
    MissingEarlierVersion(i64),
}

#[must_use]
pub fn max_supported_version() -> i64 {
    MIGRATIONS[MIGRATIONS.len() - 1].version
}

fn verified_prefix(conn: &Connection) -> Result<usize> {
    if !conn.table_exists(None, "schema_migrations")? {
        return Ok(0);
    }
    let latest: Option<i64> =
        conn.query_row("SELECT max(version) FROM schema_migrations", [], |r| {
            r.get(0)
        })?;
    if let Some(version) = latest
        && version > max_supported_version()
    {
        return Err(MigrationError::UnsupportedNewerVersion(version).into());
    }
    let mut statement =
        conn.prepare("SELECT version,name,checksum FROM schema_migrations ORDER BY version")?;
    let mut rows = statement.query([])?;
    let mut count = 0;
    while let Some(row) = rows.next()? {
        let applied: i64 = row.get(0)?;
        let expected = &MIGRATIONS[count];
        if applied != expected.version {
            return Err(MigrationError::MissingEarlierVersion(expected.version).into());
        }
        if row.get::<_, String>(1)? != expected.name
            || row.get::<_, String>(2)? != expected.checksum
        {
            return Err(MigrationError::ChecksumMismatch(applied).into());
        }
        count += 1;
    }
    Ok(count)
}

/// Check downgrade compatibility without creating tables or changing journal mode.
/// # Errors
/// Rejects newer databases, missing predecessors and altered migration records.
pub fn verify_readonly(conn: &Connection) -> Result<()> {
    verified_prefix(conn).map(|_| ())
}

/// Install the remaining suffix under the daemon's exclusive startup lock.
/// # Errors
/// Propagates verification, database, durability and referential integrity failures.
pub fn apply(conn: &mut Connection) -> Result<()> {
    let applied = verified_prefix(conn)?;
    let journal: String = conn.query_row("PRAGMA journal_mode=WAL", [], |row| row.get(0))?;
    ensure!(journal == "wal", "WAL mode required");
    conn.execute_batch(
        "PRAGMA synchronous=FULL; PRAGMA foreign_keys=ON;
        CREATE TABLE IF NOT EXISTS schema_migrations (
            version INTEGER PRIMARY KEY,
            name TEXT NOT NULL,
            checksum TEXT NOT NULL,
            applied_at TEXT NOT NULL
        );",
    )?;
    for m in &MIGRATIONS[applied..] {
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute_batch(m.sql)?;
        ensure!(
            !tx.prepare("PRAGMA foreign_key_check")?.exists([])?,
            "foreign key violation in {}",
            m.name
        );
        tx.execute(
            "INSERT INTO schema_migrations(version,name,checksum,applied_at) VALUES(?,?,?,?)",
            params![m.version, m.name, m.checksum, crate::now()?],
        )?;
        tx.commit()?;
    }
    Ok(())
}

#[test]
fn only_verified_prefixes_may_advance() {
    use MigrationError::{ChecksumMismatch, MissingEarlierVersion, UnsupportedNewerVersion};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state.db");
    let mut conn = Connection::open(&path).unwrap();
    verify_readonly(&conn).unwrap();
    assert!(!conn.table_exists(None, "schema_migrations").unwrap());
    apply(&mut conn).unwrap();
    drop(conn);
    let mut conn = Connection::open(path).unwrap();
    apply(&mut conn).unwrap();
    assert_eq!(verified_prefix(&conn).unwrap(), MIGRATIONS.len());
    let newer = max_supported_version() + 1;
    conn.execute(
        "INSERT INTO schema_migrations VALUES(?,'future','future','now')",
        [newer],
    )
    .unwrap();
    assert_eq!(
        verify_readonly(&conn)
            .unwrap_err()
            .downcast::<MigrationError>()
            .unwrap(),
        UnsupportedNewerVersion(newer)
    );
    conn.execute("DELETE FROM schema_migrations WHERE version=?", [newer])
        .unwrap();
    let first = MIGRATIONS[0].version;
    conn.execute(
        "UPDATE schema_migrations SET checksum='tampered' WHERE version=?",
        [first],
    )
    .unwrap();
    assert_eq!(
        apply(&mut conn)
            .unwrap_err()
            .downcast::<MigrationError>()
            .unwrap(),
        ChecksumMismatch(first)
    );
    conn.execute("DELETE FROM schema_migrations WHERE version=?", [first])
        .unwrap();
    assert_eq!(
        apply(&mut conn)
            .unwrap_err()
            .downcast::<MigrationError>()
            .unwrap(),
        MissingEarlierVersion(first)
    );
}
