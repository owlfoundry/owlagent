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
    Inbox, InboxBulk, InboxCounts, InboxItem, InboxKind, InboxSection, InboxState, LinkKind,
    LinkResource, PostInbox, Summary, ThreadLink,
};
use rusqlite::{Connection, OptionalExtension, Row, params};
use serde_json::json;

pub fn routes() -> Router<Shared> {
    Router::new()
        .route("/inbox", get(list_inbox))
        .route("/summary", get(get_summary))
        .route("/inbox/{item_id}", get(get_item))
        .route("/inbox/{item_id}/{action}", post(mutate_one))
        .route("/inbox/read-all", post(read_all))
        .route("/inbox/done-all", post(done_all))
        .route("/threads/{id}/inbox", post(post_inbox))
        .route(
            "/threads/{id}/links",
            get(list_links).post(post_link).delete(delete_link),
        )
}

const ITEMS: &str = "SELECT item_id,thread_id,project_id,run_id,kind,title,message,read_at,created_at,done_at,section FROM inbox_items";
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
        done_at: row.get(9)?,
        section: match row.get::<_, String>(10)?.as_str() {
            "needs_human" => InboxSection::NeedsHuman,
            "updates" => InboxSection::Updates,
            _ => return Err(rusqlite::Error::InvalidQuery),
        },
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
            && entry.title.chars().count() <= 240
            && !entry.message.trim().is_empty()
            && entry.message.len() <= 16_384,
        Code::BAD_REQUEST,
    )?;
    let state = app.clone();
    let (item, _) = app.db.publish(move |db| {
        let (thread, run, call) = if let Some((source, call)) = invocation {
            let thread = source.authorize(db)?;
            require(source.thread == id, Code::FORBIDDEN)?;
            (thread, Some(source.run), Some(call))
        } else {
            if id != crate::bot::ID {
                threads::require_root(db, &id)?;
            }
            (threads::find(db, &id)?, None, None)
        };
        let key = new_id("inbox");
        let n = db.execute("INSERT INTO inbox_items(item_id,thread_id,project_id,run_id,tool_call_id,kind,title,message,created_at)
            VALUES(?,?,?,?,?,?,?,?,?) ON CONFLICT(thread_id,run_id,tool_call_id) DO NOTHING",
            params![key, id, thread.project_id, run, call, entry.kind.as_str(), entry.title, entry.message, now()?])?;
        let stored = if n == 1 {
            db.query_row(&format!("{ITEMS} WHERE item_id=?"), [&key], item)?
        } else {
            db.query_row(&format!("{ITEMS} WHERE thread_id=? AND run_id=? AND tool_call_id=?"), params![id,run,call], item)?
        };
        Ok((stored, if n == 1 { Some((summary(db)?, thread.archived)) } else { None }))
    }, move |(item, snapshot)| {
        if let Some((snapshot, archived)) = snapshot {
            if !archived { state.push.offer(crate::push::Event::inbox(&item.item_id)); }
            state.hub.invalidate_with("inbox", &item.item_id, Some(json!({
                "thread_id": item.thread_id, "kind": item.entry.kind, "title": item.entry.title,
                "counts": snapshot.counts,
            })));
        }
    }).await?;
    Ok(item)
}

async fn post_inbox(
    State(app): State<Shared>,
    Path(id): Path<String>,
    Json(entry): Json<PostInbox>,
) -> ApiResult<(Code, Json<InboxItem>)> {
    Ok((Code::CREATED, Json(publish(&app, id, None, entry).await?)))
}

pub(crate) fn summary(db: &Connection) -> Result<Summary> {
    let threads_unread = db.query_row(
        "SELECT count(*) FROM ordinary_visible_roots WHERE role!='worker' AND archived=0 AND unread=1",
        [],
        |row| row.get(0),
    )?;
    let section = |section: InboxSection| {
        db.query_row(
            "SELECT count(*),count(*) FILTER (WHERE read_at IS NULL) FROM inbox_items WHERE section=? AND done_at IS NULL",
            [section.as_str()],
            |row| Ok(InboxCounts { open: row.get(0)?, unread: row.get(1)? }),
        )
    };
    let needs_human = section(InboxSection::NeedsHuman)?;
    let updates = section(InboxSection::Updates)?;
    Ok(Summary {
        counts: owlagent_protocol::SummaryCounts {
            threads_unread,
            inbox_open: needs_human.open + updates.open,
            inbox_unread: needs_human.unread + updates.unread,
            needs_human,
            updates,
        },
    })
}

async fn get_summary(State(app): State<Shared>) -> ApiResult<Json<Summary>> {
    Ok(Json(app.db.read(summary).await?))
}

#[derive(serde::Deserialize)]
struct InboxQuery {
    #[serde(default)]
    state: InboxState,
    section: Option<InboxSection>,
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
                let unread_count = summary(db)?.counts.inbox_unread;
                let limit = query.limit.unwrap_or(100).clamp(1, 200);
                let (state, order) = match query.state {
                    InboxState::Open => ("done_at IS NULL", "created_at"),
                    InboxState::Done => ("done_at IS NOT NULL", "done_at"),
                };
                let before = query
                    .before
                    .map(|id| {
                        db.query_row(
                &format!("SELECT {order},item_id FROM inbox_items WHERE item_id=? AND {state}"),
                [id],
                |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
            ).optional()?.ok_or_else(|| fail(Code::NOT_FOUND))
                    })
                    .transpose()?;
                let section = if query.section.is_some() {
                    "AND section=?2"
                } else {
                    ""
                };
                let boundary = if before.is_some() {
                    format!("AND ({order},item_id)<(?3,?4)")
                } else {
                    String::new()
                };
                // Use separate WHERE shapes to keep the partial indexes usable for filtering and ordering.
                let mut statement = db.prepare(&format!(
            "{ITEMS} WHERE {state} {section} {boundary} ORDER BY {order} DESC,item_id DESC LIMIT ?1"
        ))?;
                let mut items: Vec<InboxItem> = match (query.section, before) {
                    (Some(section), Some((time, id))) => {
                        statement.query_map(params![limit + 1, section.as_str(), time, id], item)?
                    }
                    (None, Some((time, id))) => statement
                        .query_map(params![limit + 1, Option::<String>::None, time, id], item)?,
                    (Some(section), None) => {
                        statement.query_map(params![limit + 1, section.as_str()], item)?
                    }
                    (None, None) => statement.query_map([limit + 1], item)?,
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

fn find_item(db: &Connection, id: &str) -> Result<InboxItem> {
    db.query_row(&format!("{ITEMS} WHERE item_id=?"), [id], item)
        .optional()?
        .ok_or_else(|| fail(Code::NOT_FOUND))
}

async fn get_item(State(app): State<Shared>, Path(id): Path<String>) -> ApiResult<Json<InboxItem>> {
    Ok(Json(app.db.read(move |db| find_item(db, &id)).await?))
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "snake_case")]
enum ItemAction {
    Read,
    Unread,
    Done,
    Reopen,
}

async fn mutate_one(
    State(app): State<Shared>,
    Path((id, action)): Path<(String, ItemAction)>,
) -> ApiResult<Code> {
    let hub = app.hub.clone();
    app.db
        .publish(
            move |db| {
                let current = find_item(db, &id)?;
                require(
                    !matches!(action, ItemAction::Unread) || current.done_at.is_none(),
                    Code::CONFLICT,
                )?;
                let sql = match action {
                    ItemAction::Read => "read_at=coalesce(read_at,:now)",
                    ItemAction::Unread => "read_at=NULL",
                    ItemAction::Done => {
                        "read_at=coalesce(read_at,:now),done_at=coalesce(done_at,:now)"
                    }
                    ItemAction::Reopen => "done_at=NULL",
                };
                let query =
                    format!("UPDATE inbox_items SET {sql} WHERE item_id=:id AND :now IS NOT NULL");
                db.execute(&query, rusqlite::named_params! {":id": id, ":now": now()?})?;
                Ok((id, summary(db)?))
            },
            move |(id, counts)| {
                hub.invalidate_with("inbox", id, Some(json!(counts)));
            },
        )
        .await?;
    Ok(Code::NO_CONTENT)
}

async fn read_all(State(app): State<Shared>, input: Option<Json<InboxBulk>>) -> ApiResult<Code> {
    mutate_all(&app, input.and_then(|Json(input)| input.section), false).await?;
    Ok(Code::NO_CONTENT)
}

async fn done_all(State(app): State<Shared>, Json(input): Json<InboxBulk>) -> ApiResult<Code> {
    mutate_all(&app, input.section, true).await?;
    Ok(Code::NO_CONTENT)
}

async fn mutate_all(app: &Shared, section: Option<InboxSection>, done: bool) -> Result<()> {
    let hub = app.hub.clone();
    app.db
        .publish(
            move |db| {
                let filter = if done { "" } else { "AND read_at IS NULL" };
                let fields = if done {
                    "read_at=coalesce(read_at,?1),done_at=?1"
                } else {
                    "read_at=?1"
                };
                let scope = if section.is_some() {
                    "AND section=?2"
                } else {
                    "AND ?2 IS NULL"
                };
                db.execute(
                    &format!(
                        "UPDATE inbox_items SET {fields} WHERE done_at IS NULL {scope} {filter}"
                    ),
                    params![now()?, section.map(InboxSection::as_str)],
                )?;
                summary(db)
            },
            move |counts| {
                hub.invalidate_with("inbox", "all", Some(json!(counts)));
            },
        )
        .await?;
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
        status: threads::json_field(row, 6, "null")?,
    })
}

pub fn links(db: &Connection, id: &str) -> Result<Vec<ThreadLink>> {
    Ok(db.prepare("SELECT link_id, thread_id,kind,target,label,created_at,status_snapshot_json FROM thread_links WHERE thread_id=? ORDER BY created_at,link_id")?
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
            RETURNING link_id,thread_id,kind,target,label,created_at,status_snapshot_json", params![new_id("link"),key,kind,resource.target,resource.label,now()?], link)?)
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
) -> ApiResult<Json<owlagent_protocol::ThreadLinks>> {
    let (thread, links) = app
        .db
        .read(move |db| {
            threads::require_root(db, &id)?;
            Ok((threads::find(db, &id)?, links(db, &id)?))
        })
        .await?;
    let config = app.config.borrow().clone();
    let available =
        crate::host::worktree_mode_available(&app, &thread, &config.projects, None).await;
    Ok(Json(owlagent_protocol::ThreadLinks {
        links,
        worktree_mode_available: available,
    }))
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
