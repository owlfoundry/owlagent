//! Materialize independent display and attachment ownership for a fork.
use crate::{http::Shared, threads};
use anyhow::{Result, ensure};
use owlagent_protocol::Attachment;
use rusqlite::{Connection, params};
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet},
    path::PathBuf,
};

struct CopyRun {
    source: String,
    target: String,
    input: Option<String>,
    in_context: bool,
}

pub(crate) struct ForkDisplay {
    runs: Vec<CopyRun>,
    attachments: Vec<Attachment>,
    pub(crate) through: u64,
    files: Vec<PathBuf>,
}

impl ForkDisplay {
    pub(crate) async fn stage(
        app: &Shared,
        source: &str,
        target: &str,
        through: Option<u64>,
    ) -> Result<Self> {
        let source = source.to_owned();
        let target = target.to_owned();
        let key = source.clone();
        let (runs, attachments, through) =
            app.db.read(move |db| inventory(db, &key, through)).await?;
        let root = app.root.join("threads");
        tokio::task::spawn_blocking(move || {
            let mut staged = Self {
                runs,
                attachments: Vec::with_capacity(attachments.len()),
                through,
                files: Vec::new(),
            };
            let outcome = (|| -> Result<()> {
                let from = root.join(&source).join("attachments");
                let to = root.join(&target).join("attachments");
                if !attachments.is_empty() {
                    crate::files::private_dir(&to)?;
                }
                let mut mapping = BTreeMap::new();
                for mut item in attachments {
                    let old = item.attachment_id;
                    let input = from.join(&old);
                    let meta = std::fs::symlink_metadata(&input)?;
                    ensure!(
                        meta.is_file() && meta.len() == item.size as u64,
                        "attachment unavailable"
                    );
                    item.attachment_id = threads::new_id("att");
                    let output = to.join(&item.attachment_id);
                    // Uploads are immutable. A new hard link is owned by the fork
                    // and remains available after source unlink and cleanup.
                    if let Err(error) = std::fs::hard_link(&input, &output) {
                        // A fork may cross mounts or use storage without hard links.
                        // Publish a private, complete copy before recording its metadata.
                        if error.kind() == std::io::ErrorKind::AlreadyExists {
                            return Err(error.into());
                        }
                        let bytes = std::fs::read(&input)?;
                        ensure!(bytes.len() == item.size, "attachment size changed");
                        if let Err(error) = crate::files::publish(&output, &bytes) {
                            let _ = std::fs::remove_file(&output);
                            return Err(error.into());
                        }
                    }
                    staged.files.push(output);
                    mapping.insert(old, item.attachment_id.clone());
                    staged.attachments.push(item);
                }
                for row in &mut staged.runs {
                    if let Some(input) = &mut row.input {
                        let mut value: Value = serde_json::from_str(input)?;
                        if let Some(parts) = value["parts"].as_array_mut() {
                            for part in parts {
                                if let Some(new) = part["attachment_id"]
                                    .as_str()
                                    .and_then(|old| mapping.get(old))
                                {
                                    part["attachment_id"] = new.clone().into();
                                }
                            }
                        }
                        *input = serde_json::to_string(&value)?;
                    }
                }
                Ok(())
            })();
            if let Err(error) = outcome {
                for file in staged.files {
                    let _ = std::fs::remove_file(file);
                }
                return Err(error);
            }
            Ok(staged)
        })
        .await?
    }

    pub(crate) fn copied_paths(&self) -> Vec<PathBuf> {
        self.files.clone()
    }

    pub(crate) fn commit(&self, tx: &Connection, target: &str) -> Result<()> {
        for attachment in &self.attachments {
            tx.execute(
                "INSERT INTO attachments(attachment_id,thread_id,size,filename,media_type)
                VALUES(?,?,?,?,?)",
                params![
                    attachment.attachment_id,
                    target,
                    attachment.size,
                    attachment.filename,
                    attachment.media_type
                ],
            )?;
        }
        for row in &self.runs {
            let count = tx.execute("INSERT INTO runs(run_id,thread_id,writer_epoch,instance_id,composition_digest,
                status,purpose,input_json,input_excerpt,history_revision,started_at,ended_at)
                SELECT ?1,?2,0,'fork-display',r.composition_digest,'completed','fork_projection',?3,r.input_excerpt,
                t.history_revision-CASE WHEN ?4 THEN 0 ELSE 1 END,r.started_at,r.ended_at
                FROM runs r JOIN threads t ON t.thread_id=?2 WHERE r.run_id=?5 AND r.ended_at IS NOT NULL",
                params![row.target,target,row.input,row.in_context,row.source])?;
            ensure!(count == 1, "source display Run changed");
            let count = tx.execute("INSERT INTO display_runs(run_id,thread_id,run_ordinal,producer_incarnation,
                watermark,sealed_page_count,active_tail_json,continuation_json,updated_at)
                SELECT ?1,?2,d.run_ordinal,'fork-display',d.watermark,d.sealed_page_count,d.active_tail_json,
                    d.continuation_json,d.updated_at FROM display_runs d JOIN turn_display s USING(run_id)
                WHERE d.run_id=?3 AND s.active=1", params![row.target,target,row.source])?;
            ensure!(count == 1, "source display selection changed");
            tx.execute(
                "UPDATE turn_display SET history_revision=history_revision-1 WHERE run_id=? AND ?",
                params![row.target, !row.in_context],
            )?;
            tx.execute("INSERT INTO display_pages(run_id,page_index,first_ordinal,last_ordinal,digest_sha256)
                SELECT ?1,page_index,first_ordinal,last_ordinal,digest_sha256 FROM display_pages WHERE run_id=?2",
                params![row.target,row.source])?;
        }
        Ok(())
    }
}

async fn discard_uncommitted(app: &Shared, target: String, paths: Vec<PathBuf>) {
    if paths.is_empty() {
        return;
    }
    let exists = app
        .db
        .read(move |db| {
            Ok(db.query_row(
                "SELECT EXISTS(SELECT 1 FROM threads WHERE thread_id=?)",
                [&target],
                |r| r.get(0),
            )?)
        })
        .await;
    if exists.is_ok_and(|exists: bool| !exists) {
        for path in paths {
            let _ = tokio::fs::remove_file(path).await;
        }
    }
}

pub(crate) async fn discard_on_error<T>(
    app: &Shared,
    target: String,
    paths: Vec<PathBuf>,
    result: Result<T>,
) -> Result<T> {
    if result.is_err() {
        discard_uncommitted(app, target, paths).await;
    }
    result
}

fn inventory(
    db: &Connection,
    source: &str,
    through: Option<u64>,
) -> Result<(Vec<CopyRun>, Vec<Attachment>, u64)> {
    let max = db.query_row(
        "SELECT coalesce(max(ordinal),0) FROM turn_display WHERE thread_id=? AND active=1",
        [source],
        |r| r.get::<_, u64>(0),
    )?;
    let through = through.unwrap_or(max);
    let mut query = db.prepare("SELECT r.run_id,r.input_json,s.history_revision=t.history_revision FROM turn_display s
        JOIN runs r USING(run_id) JOIN threads t ON t.thread_id=s.thread_id
        WHERE s.thread_id=? AND s.active=1 AND s.ordinal<=? AND r.ended_at IS NOT NULL ORDER BY s.ordinal")?;
    let mut rows = query.query(params![source, through])?;
    let mut runs = vec![];
    let mut ids = BTreeSet::new();
    while let Some(row) = rows.next()? {
        let input = row.get::<_, Option<String>>(1)?;
        if let Some(input) = &input {
            let value: Value = serde_json::from_str(input)?;
            if let Some(parts) = value["parts"].as_array() {
                ids.extend(
                    parts
                        .iter()
                        .filter_map(|part| part["attachment_id"].as_str())
                        .map(str::to_owned),
                );
            }
        }
        runs.push(CopyRun {
            source: row.get(0)?,
            target: threads::new_id("run"),
            input,
            in_context: row.get(2)?,
        });
    }
    let attachments = ids
        .into_iter()
        .map(|id| threads::attachment(db, source, &id))
        .collect::<Result<_>>()?;
    Ok((runs, attachments, through))
}
