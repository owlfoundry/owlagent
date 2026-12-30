//! Empty tombstones preserve the revision fence across deletes and consumption.
use crate::{
    http::{ApiResult, Shared, require},
    now, threads,
};
use anyhow::Result;
use axum::{
    Json, Router,
    extract::{Path, Query, State},
    http::StatusCode as Code,
    routing::{get, put},
};
use owlagent_protocol::{Attachment, Draft, DraftTransfer, DraftUpdate};
use rusqlite::{Connection, OptionalExtension, Transaction, params};
use serde::Deserialize;

pub fn routes() -> Router<Shared> {
    Router::new()
        .route("/drafts", get(list))
        .route("/drafts/{scope_key}", put(update).get(one).delete(remove))
}
async fn one(State(app): State<Shared>, Path(scope): Path<String>) -> ApiResult<Json<Draft>> {
    Ok(Json(
        app.db
            .read(move |db| {
                if let Some(id) = scope.strip_prefix("thread:") {
                    threads::require_root(db, id)?;
                }
                let mut query = db.prepare(
                    "SELECT revision, draft_text, attachment_ids_json, updated_by_client_id
                     FROM composer_drafts WHERE scope_key=?",
                )?;
                let mut rows = query.query([&scope])?;
                let row = rows
                    .next()?
                    .ok_or_else(|| crate::http::fail(Code::NOT_FOUND))?;
                load(db, scope, row, 0)
            })
            .await?,
    ))
}
async fn list(State(app): State<Shared>) -> ApiResult<Json<Vec<Draft>>> {
    Ok(Json(
        app.db
            .read(|db| {
                let mut q = db.prepare(
                    "SELECT scope_key, revision, draft_text, attachment_ids_json,
                     updated_by_client_id FROM composer_drafts d WHERE (draft_text<>'' OR attachment_ids_json<>'[]')
                     AND (d.thread_id IS NULL OR EXISTS(SELECT 1 FROM threads t WHERE t.thread_id=d.thread_id AND t.kind='root'))
                     ORDER BY updated_at DESC",
                )?;
                let mut rows = q.query([])?;
                let mut drafts = vec![];
                while let Some(r) = rows.next()? {
                    drafts.push(load(db, r.get(0)?, r, 1)?);
                }
                Ok(drafts)
            })
            .await?,
    ))
}
pub fn consume(tx: &Transaction, id: &str, rev: Option<u64>) -> Result<Option<Draft>> {
    rev.map(|rev| change(tx, format!("thread:{id}"), empty(rev)))
        .transpose()
}
pub fn has_revision(db: &Connection, scope: &str, rev: u64) -> Result<bool> {
    Ok(db
        .query_row(
            "SELECT revision FROM composer_drafts WHERE scope_key=?",
            [scope],
            |row| row.get(0),
        )
        .optional()?
        == Some(rev))
}

pub fn transfer(tx: &Transaction, transfer: DraftTransfer, id: &str) -> Result<(Draft, Draft)> {
    let scope = transfer.scope_key;
    require(
        scope.starts_with("new:") && scope.len() > 4,
        Code::BAD_REQUEST,
    )?;
    let (draft_text, client_id): (String, String) = tx.query_row(
        "SELECT draft_text, updated_by_client_id FROM composer_drafts WHERE scope_key=? AND revision=? AND draft_text<>''",
        params![scope, transfer.expected_revision], |r| Ok((r.get(0)?, r.get(1)?)),
    ).optional()?.ok_or_else(|| crate::http::fail(Code::CONFLICT))?;
    let old = change(tx, scope, empty(transfer.expected_revision))?;
    let new = change(
        tx,
        format!("thread:{id}"),
        DraftUpdate {
            base_revision: 0,
            draft_text,
            attachment_ids: Vec::new(),
            client_id,
        },
    )?;
    Ok((old, new))
}

fn attachments(db: &Connection, scope: &str, ids: &[String]) -> Result<Vec<Attachment>> {
    if let Some(id) = scope.strip_prefix("thread:") {
        ids.iter()
            .map(|att| threads::attachment(db, id, att))
            .collect()
    } else {
        require(ids.is_empty(), Code::BAD_REQUEST)?;
        Ok(Vec::new())
    }
}

fn load(db: &Connection, scope: String, row: &rusqlite::Row<'_>, offset: usize) -> Result<Draft> {
    let ids: Vec<String> = serde_json::from_str(&row.get::<_, String>(offset + 2)?)?;
    Ok(Draft {
        attachments: attachments(db, &scope, &ids)?,
        scope_key: scope,
        revision: row.get(offset)?,
        draft_text: row.get(offset + 1)?,
        attachment_ids: ids,
        updated_by_client_id: row.get(offset + 3)?,
    })
}

fn empty(base_revision: u64) -> DraftUpdate {
    DraftUpdate {
        base_revision,
        draft_text: String::new(),
        attachment_ids: vec![],
        client_id: String::new(),
    }
}
fn change(tx: &Transaction, scope: String, d: DraftUpdate) -> Result<Draft> {
    let id = scope.strip_prefix("thread:");
    if let Some(id) = id {
        threads::require_root(tx, id)?;
    } else {
        require(
            scope.strip_prefix("new:").is_some_and(|s| !s.is_empty())
                && d.attachment_ids.is_empty(),
            Code::BAD_REQUEST,
        )?;
    }
    require(
        scope.len() <= 512 && d.draft_text.len() <= 1024 * 1024 && d.attachment_ids.len() <= 64,
        Code::BAD_REQUEST,
    )?;
    let attachments = attachments(tx, &scope, &d.attachment_ids)?;
    let n = tx.execute(
        "INSERT INTO composer_drafts(scope_key, thread_id, draft_text,
         attachment_ids_json, revision, updated_by_client_id, updated_at) SELECT ?1,
         ?2, ?3, ?4, 1, ?6, ?7
         WHERE ?5=0 OR EXISTS(SELECT 1
         FROM composer_drafts
         WHERE scope_key=?1)
         ON CONFLICT(scope_key)
         DO UPDATE
         SET draft_text=?3, attachment_ids_json=?4, revision=revision+1,
         updated_by_client_id=?6, updated_at=?7
         WHERE revision=?5",
        params![
            scope,
            id,
            d.draft_text,
            serde_json::to_string(&d.attachment_ids)?,
            d.base_revision,
            d.client_id,
            now()?
        ],
    )?;
    require(n == 1, Code::CONFLICT)?;
    Ok(Draft {
        scope_key: scope,
        revision: d.base_revision + 1,
        draft_text: d.draft_text,
        attachment_ids: d.attachment_ids,
        attachments,
        updated_by_client_id: d.client_id,
    })
}
pub async fn save(app: &Shared, scope: String, d: DraftUpdate) -> ApiResult<Draft> {
    let hub = app.hub.clone();
    let _guard = app.runs.lock_draft(&scope).await;
    Ok(app
        .db
        .publish(move |tx| change(tx, scope, d), move |d| hub.changed(d))
        .await?)
}
async fn update(
    State(app): State<Shared>,
    Path(scope): Path<String>,
    Json(d): Json<DraftUpdate>,
) -> ApiResult<Json<Draft>> {
    save(&app, scope, d).await.map(Json)
}
#[derive(Deserialize)]
struct Revision {
    base_revision: u64,
}
async fn remove(
    State(app): State<Shared>,
    Path(scope): Path<String>,
    Query(r): Query<Revision>,
) -> ApiResult<Json<Draft>> {
    save(&app, scope, empty(r.base_revision)).await.map(Json)
}
