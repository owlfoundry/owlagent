//! Thread navigation, independent heads and immutable attachment staging.
use crate::{
    files,
    http::{ApiError, ApiResult, Shared, fail, require},
    now,
};
use anyhow::{Context, Result};
use axum::{
    Json, Router,
    body::Bytes,
    extract::{DefaultBodyLimit, Path, Query, State},
    http::{StatusCode as Code, header},
    routing::{get, patch, post},
};
use owlagent_protocol::{
    Attachment, ConfigPatch, CreateThread, HeadFence, Lookup, MetadataPatch, Thread, ThreadConfig,
};
use rusqlite::{Connection, OptionalExtension, Transaction, params};
use serde::Deserialize;
use uuid::Uuid;

pub fn routes() -> Router<Shared> {
    Router::new()
        .route("/threads", get(list).post(create))
        .route("/threads/lookup", post(lookup))
        .route("/threads/{id}", get(get_one).delete(remove))
        .route("/threads/{id}/metadata", patch(metadata))
        .route("/threads/{id}/config", patch(config))
        .route("/threads/{id}/clear-context", post(clear))
        .route("/threads/{id}/fork", post(crate::checkpoint::fork))
        .route(
            "/threads/{id}/attachments",
            post(upload).layer(DefaultBodyLimit::max(10 * 1024 * 1024)),
        )
        .route("/threads/{id}/attachments/{att_id}", get(download))
}
pub fn new_id(kind: &str) -> String {
    format!("{kind}_{}", Uuid::new_v4().simple())
}
const SELECT: &str = "SELECT thread_id, title, project_id, metadata_version, config_version,
    created_at, archived, starred, selected_cut_id, writer_epoch, agent_id,
    default_model_id, environment_profile_id, browser_bindings_json,
    touched_at, latest_input_excerpt, latest_reply_excerpt FROM threads JOIN
    thread_configs USING(thread_id)";
fn row(r: &rusqlite::Row) -> rusqlite::Result<Thread> {
    Ok(Thread {
        thread_id: r.get(0)?,
        title: r.get(1)?,
        project_id: r.get(2)?,
        metadata_version: r.get(3)?,
        config_version: r.get(4)?,
        created_at: r.get(5)?,
        archived: r.get(6)?,
        starred: r.get(7)?,
        selected_cut_id: r.get(8)?,
        writer_epoch: r.get(9)?,
        config: ThreadConfig {
            agent_id: r.get(10)?,
            default_model_id: r.get(11)?,
            environment_profile_id: r.get(12)?,
            browser_bindings: serde_json::from_str(&r.get::<_, String>(13)?).map_err(|e| {
                rusqlite::Error::FromSqlConversionFailure(
                    13,
                    rusqlite::types::Type::Text,
                    Box::new(e),
                )
            })?,
        },
        touched_at: r.get(14)?,
        latest_input_excerpt: r.get(15)?,
        latest_reply_excerpt: r.get(16)?,
    })
}
pub fn find(c: &Connection, id: &str) -> Result<Thread> {
    c.query_row(&format!("{SELECT} WHERE thread_id=?"), [id], row)
        .optional()?
        .ok_or_else(|| fail(Code::NOT_FOUND))
}
pub fn idle(c: &Connection, id: &str) -> Result<()> {
    require(
        !c.query_row(
            "SELECT EXISTS(SELECT 1
             FROM runs
             WHERE thread_id=? AND ended_at IS NULL)",
            [id],
            |r| r.get(0),
        )?,
        Code::CONFLICT,
    )
}
pub fn fenced(c: &Connection, id: &str, f: &HeadFence) -> Result<Thread> {
    let t = find(c, id)?;
    idle(c, id)?;
    require(
        t.selected_cut_id == f.expected_cut_id && t.writer_epoch == f.writer_epoch,
        Code::CONFLICT,
    )?;
    Ok(t)
}
#[derive(Deserialize, Default)]
struct Filter {
    project_id: Option<String>,
    #[serde(default)]
    archived: bool,
    q: Option<String>,
    sort: Option<String>,
    before: Option<String>,
    limit: Option<u32>,
}
async fn list(
    State(app): State<Shared>,
    Query(filter): Query<Filter>,
) -> ApiResult<Json<Vec<Thread>>> {
    let order = match filter.sort.as_deref() {
        Some("created_at") => "created_at",
        Some("activity_at") => "activity_at",
        None | Some("touched_at") => "touched_at",
        _ => return Err(ApiError(Code::BAD_REQUEST)),
    };
    Ok(Json(
        app.db
            .read(move |db| {
                let mut query = db.prepare(&format!(
                    "{SELECT} WHERE kind='root' AND archived=?1 AND (?2 IS NULL OR
                     project_id=?2) AND (?3 IS NULL OR instr(lower(coalesce(title, '')||'
                     '||coalesce(latest_input_excerpt, '')), lower(?3))>0) AND (?4 IS NULL OR
                     ({order}, thread_id)<(SELECT {order}, thread_id FROM threads WHERE
                     thread_id=?4)) ORDER BY {order} DESC, thread_id DESC LIMIT ?5"
                ))?;
                Ok(query
                    .query_map(
                        params![
                            filter.archived,
                            filter.project_id,
                            filter.q,
                            filter.before,
                            filter.limit.unwrap_or(100).clamp(1, 200)
                        ],
                        row,
                    )?
                    .collect::<rusqlite::Result<_>>()?)
            })
            .await?,
    ))
}
async fn lookup(
    State(app): State<Shared>,
    Json(input): Json<Lookup>,
) -> ApiResult<Json<Vec<Thread>>> {
    require(input.thread_ids.len() <= 200, Code::BAD_REQUEST)?;
    Ok(Json(
        app.db
            .read(move |c| {
                let mut q = c.prepare(&format!("{SELECT} WHERE thread_id=?"))?;
                Ok(input
                    .thread_ids
                    .iter()
                    .filter_map(|id| q.query_row([id], row).optional().transpose())
                    .collect::<rusqlite::Result<_>>()?)
            })
            .await?,
    ))
}
async fn get_one(State(app): State<Shared>, Path(id): Path<String>) -> ApiResult<Json<Thread>> {
    Ok(Json(app.db.read(move |c| find(c, &id)).await?))
}
async fn create(
    State(app): State<Shared>,
    Json(input): Json<CreateThread>,
) -> ApiResult<(Code, Json<Thread>)> {
    require(
        input.project_id.as_ref().is_none_or(|id| {
            app.config
                .borrow()
                .projects
                .iter()
                .any(|p| &p.project_id == id)
        }),
        Code::UNPROCESSABLE_ENTITY,
    )?;
    let t = app
        .db
        .write(move |tx| {
            let id = new_id("thread");
            tx.execute(
                "INSERT INTO threads(thread_id, lineage_id, kind, title, created_at,
                 updated_at, activity_at, touched_at)
                 VALUES(?1, ?2, 'root', ?3, ?4, ?4, ?4, ?4)",
                params![id, new_id("lineage"), input.title, now()?],
            )?;
            tx.execute(
                "INSERT INTO thread_configs(thread_id, project_id, agent_source_kind, agent_id,
                 environment_profile_id)
                 VALUES(?1, ?2, 'native', 'default', 'default')",
                params![id, input.project_id],
            )?;
            find(tx, &id)
        })
        .await?;
    app.hub.invalidate("thread", &t.thread_id);
    Ok((Code::CREATED, Json(t)))
}
async fn metadata(
    State(app): State<Shared>,
    Path(id): Path<String>,
    Json(m): Json<MetadataPatch>,
) -> ApiResult<Json<Thread>> {
    let t = app
        .db
        .write(move |tx| {
            let n = tx.execute(
                "UPDATE threads
                 SET title=coalesce(?1, title), archived=coalesce(?2, archived),
                 starred=coalesce(?3, starred), metadata_version=metadata_version+1,
                 updated_at=?4, touched_at=?4
                 WHERE thread_id=?5 AND metadata_version=?6",
                params![
                    m.title,
                    m.archived,
                    m.starred,
                    now()?,
                    id,
                    m.expected_metadata_version
                ],
            )?;
            require(n == 1, Code::CONFLICT)?;
            find(tx, &id)
        })
        .await?;
    app.hub.invalidate("thread", &t.thread_id);
    Ok(Json(t))
}
pub fn patch_config(tx: &Transaction, id: &str, m: ConfigPatch) -> Result<()> {
    let n = tx.execute(
        "UPDATE thread_configs
         SET agent_id=coalesce(?1, agent_id), default_model_id=coalesce(?2,
         default_model_id), environment_profile_id=coalesce(?3,
         environment_profile_id), browser_bindings_json=coalesce(?4,
         browser_bindings_json), config_version=config_version+1
         WHERE thread_id=?5 AND config_version=?6",
        params![
            m.agent_id,
            m.default_model_id,
            m.environment_profile_id,
            m.browser_bindings
                .map(|v| serde_json::to_string(&v))
                .transpose()?,
            id,
            m.expected_config_version
        ],
    )?;
    require(n == 1, Code::CONFLICT)
}
async fn config(
    State(app): State<Shared>,
    Path(id): Path<String>,
    Json(m): Json<ConfigPatch>,
) -> ApiResult<Json<Thread>> {
    let t = app
        .db
        .write(move |tx| {
            patch_config(tx, &id, m)?;
            find(tx, &id)
        })
        .await?;
    app.hub.invalidate("thread", &t.thread_id);
    Ok(Json(t))
}
#[derive(Deserialize)]
struct Version {
    expected_metadata_version: u64,
}
async fn remove(
    State(app): State<Shared>,
    Path(id): Path<String>,
    Query(v): Query<Version>,
) -> ApiResult<Code> {
    let key = id.clone();
    app.db
        .write(move |tx| {
            idle(tx, &key)?;
            require(
                tx.execute(
                    "DELETE
                         FROM threads
                         WHERE thread_id=? AND metadata_version=? AND kind='root'",
                    params![key, v.expected_metadata_version],
                )? == 1,
                Code::CONFLICT,
            )
        })
        .await?;
    app.hub.invalidate("thread", &id);
    let path = app.root.join("threads").join(&id);
    if path.exists() {
        tokio::task::spawn_blocking(move || std::fs::remove_dir_all(path))
            .await
            .context("remove files")?
            .context("remove thread")?;
    }
    Ok(Code::NO_CONTENT)
}
async fn clear(
    State(app): State<Shared>,
    Path(id): Path<String>,
    Json(f): Json<HeadFence>,
) -> ApiResult<Json<Thread>> {
    let t = app
        .db
        .write(move |tx| {
            fenced(tx, &id, &f)?;
            tx.execute(
                "UPDATE threads
                 SET selected_cut_id=NULL, selected_checkpoint_digest=NULL,
                 selected_state_pin_id=NULL, lineage_id=?, writer_epoch=writer_epoch+1,
                 base_revision=0, updated_at=?
                 WHERE thread_id=?",
                params![new_id("lineage"), now()?, id],
            )?;
            find(tx, &id)
        })
        .await?;
    app.hub.invalidate("thread", &t.thread_id);
    Ok(Json(t))
}
async fn upload(
    State(app): State<Shared>,
    Path(id): Path<String>,
    bytes: Bytes,
) -> ApiResult<(Code, Json<Attachment>)> {
    let tid = id.clone();
    app.db.read(move |c| find(c, &tid)).await?;
    let dir = app.root.join("threads").join(&id).join("attachments");
    let att = new_id("att");
    let dest = dir.join(&att);
    let size = bytes.len();
    tokio::task::spawn_blocking(move || {
        files::private_dir(&dir)?;
        files::publish(&dest, &bytes)
    })
    .await
    .context("attachment")?
    .context("stage")?;
    let attachment_id = att.clone();
    app.db
        .write(move |tx| {
            tx.execute(
                "INSERT INTO attachments VALUES(?,?,?)",
                params![att, id, size],
            )?;
            Ok(())
        })
        .await?;
    Ok((
        Code::CREATED,
        Json(Attachment {
            attachment_id,
            size,
        }),
    ))
}
pub fn attachment(c: &Connection, id: &str, att: &str) -> Result<()> {
    require(
        c.query_row(
            "SELECT EXISTS(SELECT 1
             FROM attachments
             WHERE thread_id=? AND attachment_id=?)",
            [id, att],
            |r| r.get(0),
        )?,
        Code::NOT_FOUND,
    )
}
async fn download(
    State(app): State<Shared>,
    Path((id, att)): Path<(String, String)>,
) -> ApiResult<impl axum::response::IntoResponse> {
    let file = app
        .root
        .join("threads")
        .join(&id)
        .join("attachments")
        .join(&att);
    app.db.read(move |c| attachment(c, &id, &att)).await?;
    let bytes = tokio::task::spawn_blocking(move || std::fs::read(file))
        .await
        .context("attachment")?
        .context("read")?;
    Ok((
        [
            (header::CONTENT_TYPE, "application/octet-stream"),
            (header::CONTENT_DISPOSITION, "attachment"),
        ],
        bytes,
    ))
}
