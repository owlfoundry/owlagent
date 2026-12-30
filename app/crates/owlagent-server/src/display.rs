//! The journal, mutable suffix, and sealed-page references advance together.
use crate::{
    files,
    http::{ApiResult, Shared, require},
    now, threads,
};
use anyhow::{Context, Result, ensure};
use axum::{
    Json, Router,
    extract::{Path, Query, State},
    http::{StatusCode as Code, header},
    routing::get,
};
use owlagent::{
    HistoryScope, RunEvent, RunId,
    harness::run::RunObservation,
    stream_protocol::{
        AguiObserver,
        correlation::CallAssociation,
        display::{
            DisplayFold, DisplayIdentity, FIELD_CHARS, FrameCorrelation, FramePosition,
            SealedDisplayPage,
        },
        wire::{BaseEvent, Event, TextMessageRole},
    },
};
use rusqlite::{Connection, OptionalExtension, params};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    fs,
    path::Path as FsPath,
    sync::{Arc, Mutex},
};

pub fn routes() -> Router<Shared> {
    Router::new()
        .route("/threads/{id}/display", get(window))
        .route("/threads/{id}/display/pages/{digest}", get(page))
}
type Calls = BTreeMap<String, (CallAssociation, String)>;
// The SDK exposes a receipt, not its text. The synchronous admission guard
// stages each accepted input until its ordered observation is drained.
pub type SteeringText = Arc<Mutex<BTreeMap<u64, String>>>;
pub struct Projection {
    initial: Option<String>,
    pub steering: SteeringText,
    observer: AguiObserver,
    pub silent: Arc<std::sync::atomic::AtomicBool>,
    sink: DisplaySink,
}

pub struct DisplaySink {
    fold: DisplayFold,
    thread: String,
    run: String,
    position: u64,
    calls: Calls,
    pages: Vec<String>,
}
impl Projection {
    pub async fn new(
        app: &Shared,
        scope: &HistoryScope,
        run: &RunId,
        prior: Option<String>,
        initial: Option<String>,
    ) -> Result<Self> {
        let calls: Calls = if let Some(prior) = prior {
            app.db
                .read(move |db| {
                    let raw: Option<String> = db
                        .query_row(
                            "SELECT open_calls_json FROM display_runs WHERE run_id=?",
                            [prior],
                            |r| r.get(0),
                        )
                        .optional()?;
                    Ok(serde_json::from_str(raw.as_deref().unwrap_or("{}"))?)
                })
                .await?
        } else {
            Calls::new()
        };
        let observer = AguiObserver::run_tree(scope.thread_id.clone(), run.clone())
            .with_prior_calls(calls.values().map(|(v, _)| v.clone()))?;
        let mut sink = DisplaySink::new(app, scope, run);
        sink.calls = calls;
        Ok(Self {
            initial,
            steering: SteeringText::default(),
            silent: Arc::default(),
            observer,
            sink,
        })
    }
    pub fn reset(&self, app: &Shared) {
        self.sink.reset(app);
    }
    pub fn finish(&mut self) -> Result<()> {
        self.observer.finish()?;
        Ok(())
    }
    fn user_input(&mut self, event: &RunEvent<String>) -> Option<String> {
        match event {
            RunEvent::Observation {
                observation: RunObservation::RunStarted,
                ..
            } => self.initial.take(),
            RunEvent::Observation {
                observation: RunObservation::SteeringAccepted(receipt),
                ..
            } => self.steering.lock().unwrap().remove(&receipt.position),
            _ => None,
        }
    }
    pub async fn observe(&mut self, app: &Shared, event: &mut RunEvent<String>) -> Result<()> {
        let mut batch = self.observer.observe(event)?;
        if self.silent.load(std::sync::atomic::Ordering::Acquire) {
            batch.durable.retain(|frame| {
                !matches!(
                    frame,
                    Event::TextMessageStart { .. }
                        | Event::TextMessageContent { .. }
                        | Event::TextMessageEnd { .. }
                )
            });
        }
        let text = self.user_input(event);
        self.sink
            .write(
                app,
                batch.durable,
                &batch.associations,
                batch.transient,
                text.as_deref(),
            )
            .await
    }
}

impl DisplaySink {
    pub fn new(app: &Shared, scope: &HistoryScope, run: &RunId) -> Self {
        let fold = DisplayFold::new(DisplayIdentity {
            thread: scope.thread_id.clone(),
            run: run.clone(),
            producer_incarnation: app.status.instance_id.clone(),
            audience: "owner".into(),
            processor_version: "1".into(),
            retention_version: "1".into(),
        });
        Self {
            thread: scope.thread_id.as_str().into(),
            run: run.as_str().into(),
            fold,
            calls: Calls::new(),
            position: 0,
            pages: vec![],
        }
    }

    pub fn reset(&self, app: &Shared) {
        app.hub.focus(
            &self.thread,
            json!({"op":"focus.reset","reason":"projection_unavailable"}),
        );
    }

    pub async fn write(
        &mut self,
        app: &Shared,
        mut durable: Vec<Event>,
        associations: &[CallAssociation],
        transient: Vec<Event>,
        user_input: Option<&str>,
    ) -> Result<()> {
        if let Some(text) = user_input {
            append_user(&mut durable, &self.run, text, self.position);
        }
        let from = self.position;
        let mut updates = vec![];
        for mut event in durable {
            // Make AG-UI's implicit assistant role explicit for wire consumers.
            if let Event::TextMessageStart { role, .. } = &mut event {
                role.get_or_insert(TextMessageRole::Assistant);
            }
            let mut correlation = FrameCorrelation::default();
            match &event {
                Event::ToolCallStart {
                    tool_call_id,
                    tool_call_name,
                    ..
                } => {
                    if let Some(call) = associations
                        .iter()
                        .find(|c| &c.tool_call_id == tool_call_id)
                    {
                        self.calls
                            .insert(tool_call_id.clone(), (call.clone(), tool_call_name.clone()));
                        correlation.call = Some(call.clone());
                    }
                }
                Event::ToolCallResult { tool_call_id, .. } => {
                    if let Some((call, name)) = self.calls.remove(tool_call_id)
                        && call.source.run.as_str() != self.run
                    {
                        correlation.call = Some(call);
                        correlation.prior_call_name = Some(name);
                    }
                }
                _ => (),
            }
            self.position += 1;
            let observed = self.fold.apply(
                FramePosition::Durable(self.position),
                event.clone(),
                &correlation,
            )?;
            updates.push((
                self.position,
                serde_json::to_value(event)?,
                serde_json::to_value(observed.patch)?,
            ));
        }
        if !updates.is_empty() {
            self.persist(app, from, updates).await?;
        }
        for event in transient {
            let o = self.fold.apply(
                FramePosition::Transient,
                event,
                &FrameCorrelation::default(),
            )?;
            if let Some(e) = o.event {
                app.hub.focus(
                    &self.thread,
                    json!({
                        "op":"focus.frame", "run_id":self.run, "position":"transient",
                        "event":e, "patch":null, "watermark":self.position
                    }),
                );
            }
        }
        Ok(())
    }
    async fn persist(
        &mut self,
        app: &Shared,
        from: u64,
        updates: Vec<(u64, Value, Value)>,
    ) -> Result<()> {
        let mut cut = self.fold.export_paged_snapshot();
        let changed = cut
            .sealed_pages
            .iter()
            .zip(&self.pages)
            .take_while(|(p, d)| p.digest_sha256 == **d)
            .count();
        self.pages = cut
            .sealed_pages
            .iter()
            .map(|p| p.digest_sha256.clone())
            .collect();
        let pages = cut.sealed_pages.split_off(changed);
        cut.sealed_pages.clear();
        if !pages.is_empty() {
            let root = app.root.clone();
            let new = pages.clone();
            tokio::task::spawn_blocking(move || write_pages(&root, &new)).await??;
        }
        let calls = serde_json::to_string(&self.calls)?;
        let tail = serde_json::to_string(&cut.active_tail)?;
        let continuation = serde_json::to_string(&(
            cut.version,
            &cut.identity,
            &cut.tail_bindings,
            &cut.continuation,
        ))?;
        let tid = self.thread.clone();
        let run = self.run.clone();
        let incarnation = app.status.instance_id.clone();
        let hub = app.hub.clone();
        let position = self.position;
        app.db
            .publish(
                move |tx| {
                    let wrote = tx.execute(
                        "INSERT INTO display_runs(run_id, thread_id, run_ordinal, producer_incarnation,
                         watermark, sealed_page_count, active_tail_json, continuation_json, updated_at,
                         open_calls_json)
                         VALUES(?1, ?2, (SELECT coalesce(max(run_ordinal), 0)+1 FROM display_runs
                         WHERE thread_id=?2), ?3, ?4, ?5, ?6, ?7, ?8, ?9)
                         ON CONFLICT(run_id) DO UPDATE SET watermark=?4, sealed_page_count=?5,
                         active_tail_json=?6, continuation_json=?7, updated_at=?8, open_calls_json=?9
                         WHERE watermark=?10 AND producer_incarnation=?3",
                        params![run, tid, incarnation, position, changed + pages.len(), tail,
                                continuation, now()?, calls, from],
                    )?;
                    ensure!(wrote == 1, "stale display writer");
                    tx.execute(
                        "DELETE FROM display_pages WHERE run_id=? AND page_index>=?",
                        params![run, changed],
                    )?;
                    for p in pages {
                        tx.execute(
                            "INSERT INTO display_pages(run_id,page_index,first_ordinal,last_ordinal,digest_sha256) VALUES(?,?,?,?,?)",
                            params![
                                run,
                                p.page_index,
                                p.first_ordinal,
                                p.last_ordinal,
                                p.digest_sha256
                            ],
                        )?;
                    }
                    let mut frames = vec![];
                    for (pos, event, patch) in updates {
                        tx.execute(
                            "INSERT INTO display_journal(run_id,position,event_json,patch_json) VALUES(?,?,?,?)",
                            params![run, pos, event.to_string(), patch.to_string()],
                        )?;
                        frames.push(frame(&run, pos, &event, &patch));
                    }
                    tx.execute(
                        "DELETE FROM display_journal WHERE run_id=? AND position<=?",
                        params![run, position.saturating_sub(1024)],
                    )?;
                    Ok((tid, frames))
                },
                move |(id, frames)| {
                    for f in frames {
                        hub.focus(id, f.clone());
                    }
                },
            )
            .await?;
        Ok(())
    }
}
// The SDK omits oversized inline fields. Keep consecutive, individually valid
// AG-UI messages rather than losing the entire prompt above the field limit.
fn append_user(events: &mut Vec<Event>, run: &str, text: &str, position: u64) {
    let mut rest = text;
    while !rest.is_empty() {
        let end = rest
            .char_indices()
            .nth(FIELD_CHARS)
            .map_or(rest.len(), |(i, _)| i);
        let (part, suffix) = rest.split_at(end);
        rest = suffix;
        let message_id = format!("user:{run}:{position}:{}", events.len());
        events.extend([
            Event::TextMessageStart {
                header: BaseEvent::default(),
                subagent_run_id: None,
                message_id: message_id.clone(),
                role: Some(TextMessageRole::User),
                name: None,
            },
            Event::TextMessageContent {
                header: BaseEvent::default(),
                subagent_run_id: None,
                message_id: message_id.clone(),
                delta: part.to_owned(),
            },
            Event::TextMessageEnd {
                header: BaseEvent::default(),
                subagent_run_id: None,
                message_id,
            },
        ]);
    }
}
fn frame(run: &str, pos: u64, event: &Value, patch: &Value) -> Value {
    json!({"op":"focus.frame","run_id":run,"position":{"durable":pos},"event":event,"patch":patch,"watermark":pos})
}
pub fn replay(db: &Connection, run: &str, after: u64) -> Result<Vec<Value>> {
    let mut q = db.prepare(
        "SELECT position, event_json, patch_json FROM display_journal WHERE
         run_id=? AND position>? ORDER BY position",
    )?;
    let mut rows = q.query(params![run, after])?;
    let mut frames = vec![];
    while let Some(r) = rows.next()? {
        frames.push(frame(
            run,
            r.get(0)?,
            &serde_json::from_str(&r.get::<_, String>(1)?)?,
            &serde_json::from_str(&r.get::<_, String>(2)?)?,
        ));
    }
    Ok(frames)
}
pub fn head(db: &Connection, id: &str, before: Option<u64>) -> Result<Option<Value>> {
    let h = db
        .query_row(
            "SELECT run_id, run_ordinal, watermark, active_tail_json, runs.history_revision
             FROM display_runs d JOIN runs USING(run_id)
             WHERE d.thread_id=?1 AND (?2 IS NULL OR run_ordinal<?2)
             ORDER BY run_ordinal DESC LIMIT 1",
            params![id, before],
            |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, u64>(1)?,
                    r.get::<_, u64>(2)?,
                    r.get::<_, String>(3)?,
                    r.get::<_, u64>(4)?,
                ))
            },
        )
        .optional()?;
    let Some((run, ordinal, watermark, tail, history_revision)) = h else {
        return Ok(None);
    };
    let pages = db
        .prepare("SELECT digest_sha256 FROM display_pages WHERE run_id=? ORDER BY page_index")?
        .query_map([&run], |r| r.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(Some(json!({
        "run_id":run, "run_ordinal":ordinal, "watermark":watermark,
        "active_tail":serde_json::from_str::<Value>(&tail)?, "sealed_page_digests":pages,
        "history_revision":history_revision,
    })))
}
#[derive(Deserialize)]
struct Window {
    before: Option<u64>,
    limit: Option<usize>,
    view: Option<String>,
}
async fn window(
    State(app): State<Shared>,
    Path(id): Path<String>,
    Query(w): Query<Window>,
) -> ApiResult<Json<Value>> {
    require(
        matches!(w.view.as_deref(), None | Some("raw" | "conversation")),
        Code::BAD_REQUEST,
    )?;
    let root = app.root.clone();
    Ok(Json(
        app.db
            .read(move |db| {
                let thread = threads::find(db, &id)?;
                let mut list = vec![];
                let mut before = w.before;
                for _ in 0..w.limit.unwrap_or(10).clamp(1, 50) {
                    let Some(mut h) = head(db, &id, before)? else {
                        break;
                    };
                    before = h["run_ordinal"].as_u64();
                    if w.view.as_deref() == Some("conversation") {
                        let mut items = vec![];
                        for digest in h["sealed_page_digests"].as_array().context("pages")? {
                            items.extend(
                                read_page(&root, digest.as_str().context("digest")?)?.items,
                            );
                        }
                        let mut values = serde_json::to_value(items)?;
                        values
                            .as_array_mut()
                            .context("items")?
                            .append(h["active_tail"].as_array_mut().context("tail")?);
                        h["items"] = values;
                    }
                    list.push(h);
                }
                let context_percent =
                    if w.view.as_deref() == Some("conversation") && w.before.is_none() {
                        context_percent(db, &root, &id)?
                    } else {
                        None
                    };
                let turns = if list.is_empty() {
                    Vec::new()
                } else {
                    db.prepare("SELECT d.run_id,d.run_ordinal,json_extract(r.input_json,'$.excerpt')
                        FROM display_runs d JOIN runs r USING(run_id) WHERE d.thread_id=?1
                        AND r.history_revision=?2 AND d.run_ordinal>=?3 AND (?4 IS NULL OR d.run_ordinal<?4)
                        AND json_extract(r.input_json,'$.excerpt') IS NOT NULL ORDER BY d.run_ordinal DESC")?
                        .query_map(params![id, thread.history_revision, before, w.before], |r| Ok(owlagent_protocol::TurnAnchor {
                            run_id:r.get(0)?, ordinal:r.get(1)?, input_excerpt:r.get(2)?,
                        }))?.collect::<rusqlite::Result<Vec<_>>>()?
                };
                Ok(json!({"runs":list,"before":before,"context_percent":context_percent,
                    "history_revision":thread.history_revision,"turns":turns}))
            })
            .await?,
    ))
}
// Total run usage double-counts repeated context. Use only the last primary request.
fn context_percent(db: &Connection, root: &FsPath, id: &str) -> Result<Option<u64>> {
    let digest: Option<String> = db.query_row(
        "SELECT selected_checkpoint_digest FROM threads WHERE thread_id=?",
        [id],
        |r| r.get(0),
    )?;
    let Some(digest) = digest else {
        return Ok(None);
    };
    let cut = crate::checkpoint::load(root, &digest)?;
    let limit = cut.state().model_profile.capabilities.context_limit;
    let input = cut
        .usage_snapshot()
        .records
        .iter()
        .rev()
        .find(|r| r.source == owlagent::core::ModelUsageSource::Primary)
        .and_then(|r| r.usage.counts.input_tokens);
    Ok(input
        .zip(limit)
        .and_then(|(tokens, window)| tokens.saturating_mul(100).checked_div(window)))
}
fn write_pages(root: &FsPath, pages: &[std::sync::Arc<SealedDisplayPage>]) -> Result<()> {
    let base = root.join("cas/display_pages");
    for p in pages {
        p.verify()?;
        files::publish(
            &base.join(format!("{}.json", p.digest_sha256)),
            &serde_json::to_vec(p)?,
        )?;
    }
    Ok(())
}
pub fn saved_side_context(db: &Connection, root: &FsPath, id: &str) -> Result<String> {
    use owlagent::stream_protocol::display::{Item, ItemKind, ItemValue};
    let mut q = db.prepare(
        "SELECT d.run_id,d.active_tail_json FROM display_runs d JOIN runs r USING(run_id)
        JOIN threads t ON t.thread_id=d.thread_id WHERE d.thread_id=? AND r.ended_at IS NOT NULL
        AND r.history_revision=t.history_revision ORDER BY d.run_ordinal DESC LIMIT 12",
    )?;
    let mut rows = q.query([id])?;
    let mut lines = vec![];
    let mut size = 0;
    'runs: while let Some(row) = rows.next()? {
        let run: String = row.get(0)?;
        let mut items: Vec<Item> = serde_json::from_str(&row.get::<_, String>(1)?)?;
        let mut pages = db.prepare("SELECT digest_sha256 FROM display_pages WHERE run_id=? ORDER BY page_index DESC LIMIT 4")?;
        let mut cursor = pages.query([run])?;
        items.reverse();
        while let Some(page) = cursor.next()? {
            items.extend(
                read_page(root, &page.get::<_, String>(0)?)?
                    .items
                    .into_iter()
                    .rev(),
            );
        }
        for item in items {
            if !item.is_visible() || item.id.kind != ItemKind::TextMessage {
                continue;
            }
            let Some(role @ ("user" | "assistant")) = item.shape.role.as_deref() else {
                continue;
            };
            let Some(ItemValue::Inline(text)) = item.data.get("content") else {
                continue;
            };
            let line = format!(
                "{role}: {}\n",
                json!(text.chars().take(4096).collect::<String>())
            );
            size += line.len();
            if size > 16_384 {
                break 'runs;
            }
            lines.push(line);
        }
    }
    lines.reverse();
    Ok(lines.concat())
}

fn read_page(root: &FsPath, digest: &str) -> Result<SealedDisplayPage> {
    let page: SealedDisplayPage = serde_json::from_slice(&fs::read(
        root.join(format!("cas/display_pages/{digest}.json")),
    )?)?;
    ensure!(page.digest_sha256 == digest, "page mismatch");
    page.verify()?;
    Ok(page)
}
async fn page(
    State(app): State<Shared>,
    Path((id, digest)): Path<(String, String)>,
) -> ApiResult<impl axum::response::IntoResponse> {
    let root = app.root.clone();
    let page = app
        .db
        .read(move |db| {
            require(
                db.query_row(
                    "SELECT EXISTS(SELECT 1
                     FROM display_pages
                     JOIN display_runs USING(run_id)
                     WHERE thread_id=? AND digest_sha256=?)",
                    [id.as_str(), &digest],
                    |r| r.get(0),
                )?,
                Code::NOT_FOUND,
            )?;
            read_page(&root, &digest)
        })
        .await?;
    Ok((
        [(
            header::CACHE_CONTROL,
            "private, max-age=31536000, immutable",
        )],
        Json(page),
    ))
}

#[test]
fn sealed_pages_round_trip_by_sdk_digest_and_reject_corruption() -> Result<()> {
    let mut fold = DisplayFold::new(DisplayIdentity {
        thread: owlagent::ThreadId::new("thread"),
        run: RunId::new("run"),
        producer_incarnation: "incarnation".into(),
        audience: "owner".into(),
        processor_version: "1".into(),
        retention_version: "1".into(),
    });
    let started =
        json!({"type":"RUN_STARTED","threadId":"thread","runId":"run","protocolVersion":"1.0"});
    fold.apply(
        FramePosition::Durable(1),
        serde_json::from_value(started)?,
        &FrameCorrelation::default(),
    )?;
    for position in 2..=66 {
        let event = json!({"type":"CUSTOM", "name":"test.note", "value":position});
        fold.apply(
            FramePosition::Durable(position),
            serde_json::from_value(event)?,
            &FrameCorrelation::default(),
        )?;
    }
    let cut = fold.export_paged_snapshot();
    assert_eq!(cut.sealed_pages.len(), 1);
    assert_eq!(cut.active_tail.len(), 1);
    let root = tempfile::tempdir()?;
    fs::create_dir_all(root.path().join("cas/display_pages"))?;
    write_pages(root.path(), &cut.sealed_pages)?;
    let digest = &cut.sealed_pages[0].digest_sha256;
    let mut page = read_page(root.path(), digest)?;
    assert_eq!(page.items.len(), 64);
    page.items.pop();
    fs::write(
        root.path().join(format!("cas/display_pages/{digest}.json")),
        serde_json::to_vec(&page)?,
    )?;
    assert!(read_page(root.path(), digest).is_err());
    Ok(())
}

#[test]
fn long_user_input_stays_inside_the_sdk_inline_limit_without_loss() {
    let text = "界".repeat(FIELD_CHARS + 1);
    let mut events = Vec::new();
    append_user(&mut events, "run", &text, 0);
    assert_eq!(events.len(), 6);
    let parts: Vec<_> = events
        .iter()
        .filter_map(|event| match event {
            Event::TextMessageContent {
                message_id, delta, ..
            } => Some((message_id, delta.as_str())),
            _ => None,
        })
        .collect();
    assert_ne!(parts[0].0, parts[1].0);
    assert_eq!(parts[0].1.chars().count(), FIELD_CHARS);
    assert_eq!([parts[0].1, parts[1].1].concat(), text);
}
