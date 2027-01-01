//! SQLite owns draft incarnations. Each room publishes committed changes on the writer queue.
mod document;
mod option_ops;
mod socket;

use crate::{
    http::{ApiResult, Shared, fail, require},
    now, threads,
};
use anyhow::Result;
use axum::{
    Json, Router,
    extract::{Path, Query, State},
    http::StatusCode as Code,
    routing::{delete, get},
};
pub(crate) use document::{Capture, capture};
use document::{Content, EMPTY};
use owlagent_protocol::{
    DraftSummary, DraftTransfer, NewDraftMetadata, Prediction,
    draft::{self, DraftFrame},
};
use rusqlite::{Connection, OptionalExtension, Transaction, params};
use serde::Deserialize;
use std::{
    collections::HashMap,
    sync::{Arc, Mutex, Weak},
};
use tokio::sync::broadcast;

type Feed = broadcast::Sender<Arc<Event>>;

#[derive(Default)]
pub(crate) struct Rooms(Mutex<HashMap<String, Weak<Feed>>>);

pub(super) enum Event {
    Update(u8, Vec<u8>),
    Frame(DraftFrame),
    Discard,
}

impl Rooms {
    pub(crate) fn count(&self) -> usize {
        self.0
            .lock()
            .unwrap()
            .values()
            .filter(|feed| feed.strong_count() != 0)
            .count()
    }

    pub(crate) fn thread_deleted(&self, id: &str) {
        self.emit(id, Event::Discard);
    }
    fn attach(&self, id: &str) -> Arc<Feed> {
        let mut rooms = self.0.lock().unwrap();
        if let Some(feed) = rooms.get(id).and_then(Weak::upgrade) {
            return feed;
        }
        rooms.retain(|_, feed| feed.strong_count() != 0);
        let feed = Arc::new(broadcast::channel(16).0);
        rooms.insert(id.to_owned(), Arc::downgrade(&feed));
        feed
    }

    fn emit(&self, id: &str, event: Event) {
        let feed = self.0.lock().unwrap().get(id).and_then(Weak::upgrade);
        if let Some(feed) = feed {
            let _ = feed.send(Arc::new(event));
        }
    }
}

#[derive(Clone)]
struct Row {
    id: String,
    thread: Option<String>,
    content: Vec<u8>,
    options: Vec<u8>,
    unsent: bool,
}

impl Row {
    fn bytes(&self, doc: u8) -> &[u8] {
        if doc == draft::CONTENT {
            &self.content
        } else {
            &self.options
        }
    }
}

fn read(db: &Connection, scope: &str) -> Result<Option<Row>> {
    Ok(db.query_row(
        "SELECT draft_id,thread_id,content_v1,options_v1,unsent_since IS NOT NULL FROM composer_drafts WHERE scope_key=?",
        [scope], |r| Ok(Row { id: r.get(0)?, thread: r.get(1)?, content: r.get(2)?, options: r.get(3)?, unsent: r.get(4)? }),
    ).optional()?)
}

fn ensure_scope(db: &Connection, app: &Shared, scope: &str) -> Result<()> {
    if let Some(id) = scope.strip_prefix("thread:") {
        threads::require_composer(db, id)
    } else if let Some(project) = scope.strip_prefix("new:") {
        require(
            project.is_empty()
                || app
                    .config
                    .borrow()
                    .resolved
                    .root
                    .projects
                    .contains_key(project),
            Code::NOT_FOUND,
        )
    } else {
        Err(fail(Code::NOT_FOUND))
    }
}

fn create(db: &Connection, scope: &str, thread: Option<&str>) -> Result<Row> {
    let id = threads::new_id("draft");
    db.execute(
        "INSERT INTO composer_drafts(scope_key,thread_id,draft_id,content_v1,options_v1,updated_at)
        VALUES(?,?,?,?,?,?)",
        params![scope, thread, id, EMPTY, EMPTY, now()?],
    )?;
    Ok(Row {
        id,
        thread: thread.map(str::to_owned),
        content: EMPTY.to_vec(),
        options: EMPTY.to_vec(),
        unsent: false,
    })
}

pub(crate) async fn guest_socket(
    app: Shared,
    id: String,
    ws: axum::extract::ws::WebSocketUpgrade,
    guest: crate::sharing::GuestSession,
) -> ApiResult<axum::response::Response> {
    socket::open(
        app,
        format!("thread:{id}"),
        ws,
        socket::Access::Guest(guest),
    )
    .await
}

pub fn routes() -> Router<Shared> {
    Router::new()
        .route("/drafts", get(list))
        .route("/drafts/new/{scope_key}", get(metadata))
        .route("/drafts/{scope_key}", delete(discard))
        .route("/ws/drafts/{scope_key}", get(socket::upgrade))
}

async fn list(State(app): State<Shared>) -> ApiResult<Json<Vec<DraftSummary>>> {
    Ok(Json(
        app.db
            .read(|db| {
                let mut stmt = db.prepare(
                    "SELECT scope_key,thread_id,draft_id,unsent_since,preview_text,attachment_count,updated_at FROM composer_drafts
            WHERE unsent_since IS NOT NULL ORDER BY unsent_since DESC,scope_key",
                )?;
                Ok(stmt
                    .query_map([], |r| {
                        Ok(DraftSummary {
                            scope_key: r.get(0)?,
                            thread_id: r.get(1)?,
                            draft_id: r.get(2)?,
                            unsent_since: r.get(3)?,
                            preview_text: r.get(4)?,
                            attachment_count: r.get(5)?,
                            updated_at: r.get(6)?,
                        })
                    })?
                    .collect::<rusqlite::Result<_>>()?)
            })
            .await?,
    ))
}

async fn metadata(
    State(app): State<Shared>,
    Path(scope): Path<String>,
) -> ApiResult<Json<NewDraftMetadata>> {
    require(scope.starts_with("new:"), Code::NOT_FOUND)?;
    let view = app.clone();
    Ok(Json(app.db.read(move |db| {
        ensure_scope(db, &view, &scope)?;
        db.query_row("SELECT draft_id,preview_text,attachment_count,unsent_since FROM composer_drafts WHERE scope_key=?",
            [scope], |r| Ok(NewDraftMetadata { draft_id: r.get(0)?, preview_text: r.get(1)?, attachment_count: r.get(2)?, unsent_since: r.get(3)? }))
            .optional()?.ok_or_else(|| fail(Code::NOT_FOUND))
    }).await?))
}

#[derive(Deserialize)]
struct Incarnation {
    draft_id: String,
}

async fn discard(
    State(app): State<Shared>,
    Path(scope): Path<String>,
    Query(expected): Query<Incarnation>,
) -> ApiResult<Code> {
    let guard = app.runs.lock_draft(&scope).await;
    let access = app.clone();
    let hub = app.hub.clone();
    let notify = scope.clone();
    app.db
        .publish(
            move |tx| {
                ensure_scope(tx, &access, &scope)?;
                require(
                    tx.execute(
                        "DELETE FROM composer_drafts WHERE scope_key=? AND draft_id=?",
                        params![scope, expected.draft_id],
                    )? == 1,
                    Code::CONFLICT,
                )?;
                create(tx, &scope, scope.strip_prefix("thread:"))?;
                Ok(expected.draft_id)
            },
            move |id| {
                hub.drafts.emit(id, Event::Discard);
                hub.invalidate("draft", &notify);
                drop(guard);
            },
        )
        .await?;
    Ok(Code::NO_CONTENT)
}

pub(crate) struct Promotion {
    old_scope: String,
    draft_id: String,
    thread_id: String,
}

impl Promotion {
    pub(crate) fn publish(&self, hub: &crate::realtime::LiveThreadHub) {
        hub.drafts.emit(
            &self.draft_id,
            Event::Frame(DraftFrame::Promoted {
                draft_id: self.draft_id.clone(),
                thread_id: self.thread_id.clone(),
            }),
        );
        hub.invalidate("draft", &self.old_scope);
        hub.invalidate("draft", &format!("thread:{}", self.thread_id));
    }
}

pub(crate) fn transfer(
    tx: &Transaction<'_>,
    transfer: DraftTransfer,
    id: &str,
    project: Option<&str>,
) -> Result<Promotion> {
    let scope = transfer.scope_key;
    require(
        scope.strip_prefix("new:") == Some(project.unwrap_or_default()),
        Code::CONFLICT,
    )?;
    require(tx.execute("UPDATE composer_drafts SET scope_key=?, thread_id=?, updated_at=? WHERE scope_key=? AND draft_id=?",
        params![format!("thread:{id}"), id, now()?, scope, transfer.draft_id])? == 1, Code::CONFLICT)?;
    create(tx, &scope, None)?;
    Ok(Promotion {
        old_scope: scope,
        draft_id: transfer.draft_id,
        thread_id: id.to_owned(),
    })
}

#[derive(Default)]
pub(crate) struct Publication {
    id: String,
    scope: String,
    content: Option<Vec<u8>>,
    options: Option<Vec<u8>>,
    #[expect(
        clippy::option_option,
        reason = "a null clear is distinct from no event"
    )]
    prediction: Option<Option<Prediction>>,
    invalidation: bool,
}

impl Publication {
    pub(crate) fn publish(&self, hub: &crate::realtime::LiveThreadHub) {
        if let Some(update) = &self.content {
            hub.drafts
                .emit(&self.id, Event::Update(draft::CONTENT, update.clone()));
        }
        if let Some(update) = &self.options {
            hub.drafts
                .emit(&self.id, Event::Update(draft::OPTIONS, update.clone()));
        }
        if let Some(prediction) = &self.prediction {
            hub.drafts.emit(
                &self.id,
                Event::Frame(DraftFrame::PredictionChanged {
                    draft_id: self.id.clone(),
                    prediction: prediction.clone(),
                }),
            );
        }
        if self.invalidation {
            hub.invalidate("draft", &self.scope);
        }
    }
}

fn validate_attachments(db: &Connection, row: &Row, content: &Content) -> Result<()> {
    for id in &content.attachments {
        let thread = row
            .thread
            .as_ref()
            .ok_or_else(|| fail(Code::UNPROCESSABLE_ENTITY))?;
        threads::attachment(db, thread, id)?;
    }
    Ok(())
}

fn save_content(tx: &Transaction<'_>, row: &Row, bytes: &[u8], content: &Content) -> Result<()> {
    validate_attachments(tx, row, content)?;
    let time = now()?;
    tx.execute(
        "UPDATE composer_drafts SET content_v1=?1,
        unsent_since=CASE WHEN ?2 THEN coalesce(unsent_since,?3) ELSE NULL END,
        updated_at=?3,preview_text=?4,attachment_count=?5 WHERE draft_id=?6",
        params![
            bytes,
            content.unsent,
            time,
            content.preview,
            content.count,
            row.id
        ],
    )?;
    Ok(())
}

fn save_options(tx: &Transaction<'_>, row: &Row, bytes: &[u8]) -> Result<()> {
    tx.execute(
        "UPDATE composer_drafts SET options_v1=?,updated_at=? WHERE draft_id=?",
        params![bytes, now()?, row.id],
    )?;
    Ok(())
}

pub(crate) fn verify(tx: &Transaction<'_>, thread: &str, capture: &Capture) -> Result<()> {
    let row = read(tx, &format!("thread:{thread}"))?
        .filter(|r| r.id == capture.id)
        .ok_or_else(|| fail(Code::CONFLICT))?;
    document::verify_capture(draft::CONTENT, &row.content, &capture.content)?;
    if let Some(bytes) = &capture.options {
        document::verify_capture(draft::OPTIONS, &row.options, bytes)?;
    }
    Ok(())
}

pub(crate) fn steering_delta(capture: &Capture) -> (&str, &[u8]) {
    (&capture.id, &capture.clear)
}

pub(crate) fn consume_steering(
    tx: &Transaction<'_>,
    thread: &str,
    id: &str,
    clear: &[u8],
) -> Result<Publication> {
    let scope = format!("thread:{thread}");
    let Some(row) = read(tx, &scope)?.filter(|r| r.id == id) else {
        return Ok(Publication::default());
    };
    let mut publication = Publication {
        id: row.id.clone(),
        scope,
        ..Publication::default()
    };
    consume_content(tx, &row, clear, &mut publication)?;
    Ok(publication)
}

fn consume_content(
    tx: &Transaction<'_>,
    row: &Row,
    clear: &[u8],
    out: &mut Publication,
) -> Result<()> {
    let doc = document::load(draft::CONTENT, &row.content)?;
    let delta = document::consume_content(&doc, clear)?;
    let content = document::content(&doc)?;
    save_content(tx, row, &document::full(&doc), &content)?;
    out.content = Some(delta);
    out.invalidation = row.unsent != content.unsent;
    Ok(())
}

pub(crate) fn consume_send(
    tx: &Transaction<'_>,
    thread: &str,
    capture: Option<&Capture>,
    human: bool,
) -> Result<Publication> {
    let scope = format!("thread:{thread}");
    if let Some(capture) = capture {
        verify(tx, thread, capture)?;
    }
    if capture.is_none() && !human {
        return Ok(Publication::default());
    }
    let Some(row) = read(tx, &scope)? else {
        return Ok(Publication::default());
    };
    let mut publication = Publication {
        id: row.id.clone(),
        scope,
        ..Publication::default()
    };
    if let Some(capture) = capture {
        consume_content(tx, &row, &capture.clear, &mut publication)?;
    }
    let doc = document::load(draft::OPTIONS, &row.options)?;
    if let Some(bytes) = capture.and_then(|c| c.clear_options.as_ref()) {
        document::apply(&doc, bytes)?;
        publication.options = Some(bytes.clone());
    }
    if human && document::options(&doc)?.1.is_some() {
        let clear = document::set_prediction(&doc, None);
        publication.options = Some(match publication.options.take() {
            Some(mode) => yrs::merge_updates_v1([mode, clear])?,
            None => clear,
        });
        publication.prediction = Some(None);
    }
    if publication.options.is_some() {
        save_options(tx, &row, &document::full(&doc))?;
    }
    Ok(publication)
}

pub(crate) fn clear_prediction(tx: &Transaction<'_>, scope: String) -> Result<Option<Publication>> {
    let Some(row) = read(tx, &scope)? else {
        return Ok(None);
    };
    let doc = document::load(draft::OPTIONS, &row.options)?;
    if document::options(&doc)?.1.is_none() {
        return Ok(None);
    }
    let options = document::set_prediction(&doc, None);
    save_options(tx, &row, &document::full(&doc))?;
    Ok(Some(Publication {
        id: row.id,
        scope,
        options: Some(options),
        prediction: Some(None),
        ..Publication::default()
    }))
}

/// Publish from an eligible settled continuation.
#[cfg(test)]
pub(crate) async fn publish_prediction(
    app: &Shared,
    thread: String,
    run: String,
    head: Option<String>,
    text: String,
) -> Result<bool> {
    publish_prediction_impl(app, thread, run, head, text, None).await
}

pub(crate) async fn publish_prediction_fenced(
    app: &Shared,
    source: crate::auxiliary::Source,
    private: bool,
    token: tokio_util::sync::CancellationToken,
    text: String,
) -> Result<bool> {
    publish_prediction_impl(
        app,
        source.thread.clone(),
        source.run.clone(),
        source.head.clone(),
        text,
        Some((source, private, token)),
    )
    .await
}

async fn publish_prediction_impl(
    app: &Shared,
    thread: String,
    run: String,
    head: Option<String>,
    text: String,
    fence: Option<(
        crate::auxiliary::Source,
        bool,
        tokio_util::sync::CancellationToken,
    )>,
) -> Result<bool> {
    require(
        !text.is_empty() && text.len() <= 16 * 1024 && !text.contains('\0'),
        Code::UNPROCESSABLE_ENTITY,
    )?;
    let scope = format!("thread:{thread}");
    let guard = app.runs.lock_draft(&scope).await;
    let hub = app.hub.clone();
    let config = app.config.clone();
    Ok(app.db.publish(move |tx| {
        let private_prediction = fence.as_ref().is_some_and(|(_,private,_)| *private);
        let eligible = if let Some((source,private,token)) = fence {
            !token.is_cancelled() && config.borrow().resolved.root.input_prediction.enabled
                && source.prediction_allowed(tx,private)?
        } else { tx.query_row("SELECT EXISTS(SELECT 1 FROM ordinary_visible_roots t JOIN thread_configs c USING(thread_id)
            JOIN runs r ON r.thread_id=t.thread_id AND r.run_id=?1 WHERE t.thread_id=?2 AND t.archived=0
            AND r.status='completed' AND r.history_revision=t.history_revision AND r.writer_epoch=t.writer_epoch
            AND t.last_completed_run_id=r.run_id AND t.selected_cut_id IS ?3
            AND (c.agent_runtime='acp' OR t.selected_cut_id IS NOT NULL)
            AND NOT EXISTS(SELECT 1 FROM runs a WHERE a.thread_id=t.thread_id AND a.ended_at IS NULL))" ,
            params![run, thread, head], |r| r.get(0))? };
        if !eligible { return Ok(None); }
        let row = read(tx, &scope)?.map_or_else(|| create(tx, &scope, Some(&thread)), Ok)?;
        let doc = document::load(draft::OPTIONS, &row.options)?;
        let prediction = Prediction { continuation_id: run, text };
        let options = document::set_prediction(&doc, Some(&prediction));
        let bytes = document::full(&doc);
        require(bytes.len() + row.content.len() <= draft::MAX_BYTES, Code::PAYLOAD_TOO_LARGE)?;
        save_options(tx, &row, &bytes)?;
        Ok(Some(Publication { id: row.id, scope, options: Some(options), prediction: (!private_prediction).then_some(Some(prediction)), ..Publication::default() }))
    }, move |published| {
        if let Some(published) = published { published.publish(&hub); }
        drop(guard);
    }).await?.is_some())
}
