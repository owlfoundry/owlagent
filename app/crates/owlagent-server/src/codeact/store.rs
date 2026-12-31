//! Explicit `CodeAct` values, shared by both runtimes and fenced by history lineage.
use super::{Fault, Limits, Result};
use crate::db::Db;
use owlagent::HistoryScope;
use rusqlite::{OptionalExtension, params};
use serde_json::{Map, Value};

#[derive(Clone)]
pub(super) struct Store {
    pub db: Db,
    pub scope: HistoryScope,
}

impl Store {
    pub async fn read(&self) -> Result<Map<String, Value>> {
        let scope = self.scope.clone();
        self.db
            .read(move |db| get(db, &scope))
            .await
            .map_err(|_| Fault::Script)
    }

    pub async fn write(&self, key: String, value: Option<Value>, limits: Limits) -> Result<bool> {
        if key.is_empty() || key.len() > 256 || key.contains('\0') {
            return Err(Fault::Script);
        }
        let scope = self.scope.clone();
        self.db.write(move |tx| {
            let mut values = get(tx, &scope)?;
            let changed = if let Some(value) = value {
                values.insert(key, value);
                true
            } else {
                values.remove(&key).is_some()
            };
            if changed {
                let json = serde_json::to_string(&values)?;
                anyhow::ensure!(values.len() <= limits.state_entries && json.len() <= limits.state_bytes);
                tx.execute("INSERT INTO codeact_state(thread_id,lineage_id,state_json) VALUES(?1,?2,?3)
                    ON CONFLICT(thread_id) DO UPDATE SET lineage_id=excluded.lineage_id,state_json=excluded.state_json",
                    params![scope.thread_id.as_str(),scope.lineage_id.as_str(),json])?;
            }
            Ok(changed)
        }).await.map_err(|_| Fault::Script)
    }
}

fn get(db: &rusqlite::Connection, scope: &HistoryScope) -> anyhow::Result<Map<String, Value>> {
    let row: Option<Option<String>> = db.query_row("SELECT s.state_json FROM threads t LEFT JOIN codeact_state s
        ON s.thread_id=t.thread_id AND s.lineage_id=t.lineage_id WHERE t.thread_id=?1 AND t.lineage_id=?2",
        params![scope.thread_id.as_str(),scope.lineage_id.as_str()], |row| row.get(0)).optional()?;
    let json = row.ok_or_else(|| anyhow::anyhow!("CodeAct lineage is no longer current"))?;
    Ok(json
        .map(|json| serde_json::from_str(&json))
        .transpose()?
        .unwrap_or_default())
}
