//! Owner Inbox and Thread resource references. Links never acquire a mount or fetch a URL.
use crate::{
    http::{ApiResult, Shared, fail, require},
    now,
    thread_bus::Source,
    threads::{self, new_id},
};
use anyhow::Result;
use axum::{
    Json, Router,
    extract::{Path, Query, State},
    http::StatusCode as Code,
    routing::{get, post},
};
use owlagent_protocol::{
    Inbox, InboxItem, InboxKind, LinkKind, LinkResource, PostInbox, ThreadLink,
};
use rusqlite::{Connection, OptionalExtension, Row, params};
use serde_json::json;

pub fn routes() -> Router<Shared> {
    Router::new()
        .route("/inbox", get(list_inbox))
        .route("/inbox/{item_id}/read", post(read_one))
        .route("/inbox/read-all", post(read_all))
        .route("/threads/{id}/inbox", post(post_inbox))
        .route(
            "/threads/{id}/links",
            get(list_links).post(post_link).delete(delete_link),
        )
}

const ITEMS: &str = "SELECT item_id,thread_id,project_id,run_id,kind,title,message,read_at,created_at FROM inbox_items";
fn item(row: &Row<'_>) -> rusqlite::Result<InboxItem> {
    Ok(InboxItem {
        item_id: row.get(0)?,
        thread_id: row.get(1)?,
        project_id: row.get(2)?,
        run_id: row.get(3)?,
        entry: PostInbox {
            kind: match row.get::<_, String>(4)?.as_str() {
                "result" => InboxKind::Result,
                "milestone" => InboxKind::Milestone,
                _ => InboxKind::NeedsHuman,
            },
            title: row.get(5)?,
            message: row.get(6)?,
        },
        read_at: row.get(7)?,
        created_at: row.get(8)?,
    })
}

pub async fn publish(
    app: &Shared,
    id: String,
    invocation: Option<(Source, String)>,
    entry: PostInbox,
) -> Result<InboxItem> {
    require(
        !entry.title.trim().is_empty()
            && entry.title.len() <= 240
            && !entry.message.trim().is_empty()
            && entry.message.len() <= 16_384,
        Code::BAD_REQUEST,
    )?;
    let (item, inserted) = app.db.write(move |db| {
        let (project, run, call) = if let Some((source, call)) = invocation {
            let thread = source.authorize(db)?;
            require(source.thread == id, Code::FORBIDDEN)?;
            (thread.project_id, Some(source.run), Some(call))
        } else {
            threads::require_root(db, &id)?;
            (threads::find(db, &id)?.project_id, None, None)
        };
        let key = new_id("inbox");
        let n = db.execute("INSERT INTO inbox_items(item_id,thread_id,project_id,run_id,tool_call_id,kind,title,message,created_at)
            VALUES(?,?,?,?,?,?,?,?,?) ON CONFLICT(thread_id,run_id,tool_call_id) DO NOTHING",
            params![key, id, project, run, call, entry.kind.as_str(), entry.title, entry.message, now()?])?;
        let stored = if n == 1 {
            db.query_row(&format!("{ITEMS} WHERE item_id=?"), [&key], item)?
        } else {
            db.query_row(&format!("{ITEMS} WHERE thread_id=? AND run_id=? AND tool_call_id=?"), params![id,run,call], item)?
        };
        Ok((stored, n == 1))
    }).await?;
    if inserted {
        app.hub.invalidate_with(
            "inbox",
            &item.item_id,
            Some(
                json!({"thread_id":item.thread_id,"kind":item.entry.kind,"title":item.entry.title}),
            ),
        );
    }
    Ok(item)
}

async fn post_inbox(
    State(app): State<Shared>,
    Path(id): Path<String>,
    Json(entry): Json<PostInbox>,
) -> ApiResult<(Code, Json<InboxItem>)> {
    Ok((Code::CREATED, Json(publish(&app, id, None, entry).await?)))
}

#[derive(serde::Deserialize)]
struct InboxQuery {
    limit: Option<u16>,
    before: Option<String>,
}

async fn list_inbox(
    State(app): State<Shared>,
    Query(query): Query<InboxQuery>,
) -> ApiResult<Json<Inbox>> {
    Ok(Json(
        app.db
            .read(move |db| {
                let unread_count = db.query_row(
                    "SELECT count(*) FROM inbox_items WHERE read_at IS NULL",
                    [],
                    |row| row.get(0),
                )?;
                let limit = query.limit.unwrap_or(100).clamp(1, 200);
                let before = query
                    .before
                    .map(|id| {
                        db.query_row(
                            "SELECT created_at,item_id FROM inbox_items WHERE item_id=?",
                            [id],
                            |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
                        )
                        .optional()?
                        .ok_or_else(|| fail(Code::NOT_FOUND))
                    })
                    .transpose()?;
                let filter = if before.is_some() {
                    "WHERE (created_at,item_id)<(?1,?2)"
                } else {
                    ""
                };
                let mut statement = db.prepare(&format!(
                    "{ITEMS} {filter} ORDER BY created_at DESC,item_id DESC LIMIT ?"
                ))?;
                let mut items: Vec<InboxItem> = if let Some((created_at, id)) = before {
                    statement.query_map(params![created_at, id, limit + 1], item)?
                } else {
                    statement.query_map([limit + 1], item)?
                }
                .collect::<rusqlite::Result<_>>()?;
                let before = if items.len() > usize::from(limit) {
                    items.pop();
                    items.last().map(|item| item.item_id.clone())
                } else {
                    None
                };
                Ok(Inbox {
                    unread_count,
                    items,
                    before,
                })
            })
            .await?,
    ))
}

async fn read_one(State(app): State<Shared>, Path(item_id): Path<String>) -> ApiResult<Code> {
    mark_read(&app, Some(item_id)).await?;
    Ok(Code::NO_CONTENT)
}

async fn read_all(State(app): State<Shared>) -> ApiResult<Code> {
    mark_read(&app, None).await?;
    Ok(Code::NO_CONTENT)
}

async fn mark_read(app: &Shared, id: Option<String>) -> Result<()> {
    let resource = id.clone().unwrap_or_else(|| "all".to_owned());
    app.db.write(move |db| {
        let n = db.execute("UPDATE inbox_items SET read_at=coalesce(read_at,?1) WHERE (?2 IS NULL AND read_at IS NULL) OR item_id=?2", params![now()?, id])?;
        require(id.is_none() || n == 1, Code::NOT_FOUND)
    }).await?;
    app.hub.invalidate("inbox", &resource);
    Ok(())
}

fn link(row: &Row<'_>) -> rusqlite::Result<ThreadLink> {
    Ok(ThreadLink {
        link_id: row.get(0)?,
        thread_id: row.get(1)?,
        resource: LinkResource {
            kind: if row.get::<_, String>(2)? == "worktree" {
                LinkKind::Worktree
            } else {
                LinkKind::Url
            },
            target: row.get(3)?,
            label: row.get(4)?,
        },
        created_at: row.get(5)?,
    })
}

pub fn links(db: &Connection, id: &str) -> Result<Vec<ThreadLink>> {
    Ok(db.prepare("SELECT link_id, thread_id,kind,target,label,created_at FROM thread_links WHERE thread_id=? ORDER BY created_at,link_id")?
        .query_map([id], link)?.collect::<rusqlite::Result<_>>()?)
}

fn link_key(resource: &LinkResource) -> Result<&str> {
    let target = &resource.target;
    require(
        target.len() <= 4096
            && !target.chars().any(char::is_control)
            && resource
                .label
                .as_ref()
                .is_none_or(|label| label.len() <= 240),
        Code::BAD_REQUEST,
    )?;
    require(
        match resource.kind {
            LinkKind::Worktree => std::path::Path::new(target).is_absolute(),
            LinkKind::Url => url::Url::parse(target).is_ok_and(|url| {
                matches!(url.scheme(), "http" | "https")
                    && url.username().is_empty()
                    && url.password().is_none()
                    && url.host().is_some()
            }),
        },
        Code::BAD_REQUEST,
    )?;
    Ok(resource.kind.as_str())
}

pub async fn put_link(
    app: &Shared,
    id: String,
    source: Option<Source>,
    resource: LinkResource,
) -> Result<ThreadLink> {
    let key = id.clone();
    let stored = app.db.write(move |db| {
        authorize_link(db, &key, source.as_ref())?;
        let kind = link_key(&resource)?;
        Ok(db.query_row("INSERT INTO thread_links(link_id,thread_id,kind,target,label,created_at)
            VALUES(?,?,?,?,?,?) ON CONFLICT(thread_id,kind,target) DO UPDATE SET label=excluded.label
            RETURNING link_id,thread_id,kind,target,label,created_at", params![new_id("link"),key,kind,resource.target,resource.label,now()?], link)?)
    }).await?;
    app.hub.invalidate("thread", &id);
    Ok(stored)
}

pub async fn remove_link(
    app: &Shared,
    id: String,
    source: Option<Source>,
    resource: LinkResource,
) -> Result<bool> {
    let key = id.clone();
    let removed = app.db.write(move |db| {
        authorize_link(db, &key, source.as_ref())?;
        let kind = link_key(&resource)?;
        Ok(db.query_row("DELETE FROM thread_links WHERE thread_id=? AND kind=? AND target=? RETURNING link_id", params![key,kind,resource.target], |r| r.get::<_, String>(0)).optional()?.is_some())
    }).await?;
    if removed {
        app.hub.invalidate("thread", &id);
    }
    Ok(removed)
}

fn authorize_link(db: &Connection, id: &str, source: Option<&Source>) -> Result<()> {
    if let Some(source) = source {
        source.authorize(db)?;
        require(source.thread == id, Code::FORBIDDEN)?;
    } else {
        threads::require_root(db, id)?;
    }
    Ok(())
}

async fn list_links(
    State(app): State<Shared>,
    Path(id): Path<String>,
) -> ApiResult<Json<Vec<ThreadLink>>> {
    Ok(Json(
        app.db
            .read(move |db| {
                threads::require_root(db, &id)?;
                links(db, &id)
            })
            .await?,
    ))
}

async fn post_link(
    State(app): State<Shared>,
    Path(id): Path<String>,
    Json(resource): Json<LinkResource>,
) -> ApiResult<Json<ThreadLink>> {
    Ok(Json(put_link(&app, id, None, resource).await?))
}

async fn delete_link(
    State(app): State<Shared>,
    Path(id): Path<String>,
    Json(resource): Json<LinkResource>,
) -> ApiResult<Code> {
    remove_link(&app, id, None, resource).await?;
    Ok(Code::NO_CONTENT)
}
