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
    stream_protocol::{
        AguiObserver,
        correlation::CallAssociation,
        display::{
            DisplayFold, DisplayIdentity, FrameCorrelation, FramePosition, SealedDisplayPage,
        },
        wire::Event,
    },
};
use rusqlite::{Connection, OptionalExtension, params};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{collections::BTreeMap, fs, path::Path as FsPath};

pub fn routes() -> Router<Shared> {
    Router::new()
        .route("/threads/{id}/display", get(window))
        .route("/threads/{id}/display/pages/{digest}", get(page))
}
type Calls = BTreeMap<String, (CallAssociation, String)>;
pub struct Projection {
    observer: AguiObserver,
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
        let fold = DisplayFold::new(DisplayIdentity {
            thread: scope.thread_id.clone(),
            run: run.clone(),
            producer_incarnation: app.status.instance_id.clone(),
            audience: "owner".into(),
            processor_version: "1".into(),
            retention_version: "1".into(),
        });
        Ok(Self {
            thread: scope.thread_id.as_str().into(),
            run: run.as_str().into(),
            observer,
            fold,
            calls,
            position: 0,
            pages: vec![],
        })
    }
    pub fn reset(&self, app: &Shared) {
        app.hub.focus(
            &self.thread,
            json!({"op":"focus.reset","reason":"projection_unavailable"}),
        );
    }
    pub fn finish(&mut self) -> Result<()> {
        self.observer.finish()?;
        Ok(())
    }
    pub async fn observe(&mut self, app: &Shared, event: &mut RunEvent<String>) -> Result<()> {
        let batch = self.observer.observe(event)?;
        let from = self.position;
        let mut updates = vec![];
        for event in batch.durable {
            let mut correlation = FrameCorrelation::default();
            match &event {
                Event::ToolCallStart {
                    tool_call_id,
                    tool_call_name,
                    ..
                } => {
                    if let Some(call) = batch
                        .associations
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
                serde_json::to_string(&correlation)?,
                serde_json::to_value(observed.patch)?,
            ));
        }
        if !updates.is_empty() {
            self.persist(app, from, updates).await?;
        }
        for event in batch.transient {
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
        updates: Vec<(u64, Value, String, Value)>,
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
                            "INSERT INTO display_pages VALUES(?,?,?,?,?)",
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
                    for (pos, event, corr, patch) in updates {
                        tx.execute(
                            "INSERT INTO display_journal VALUES(?,?,?,?,?)",
                            params![run, pos, event.to_string(), corr, patch.to_string()],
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
            "SELECT run_id, run_ordinal, watermark, active_tail_json
             FROM display_runs
             WHERE thread_id=?1 AND (?2 IS NULL OR run_ordinal<?2)
             ORDER BY run_ordinal DESC LIMIT 1",
            params![id, before],
            |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, u64>(1)?,
                    r.get::<_, u64>(2)?,
                    r.get::<_, String>(3)?,
                ))
            },
        )
        .optional()?;
    let Some((run, ordinal, watermark, tail)) = h else {
        return Ok(None);
    };
    let pages = db
        .prepare("SELECT digest_sha256 FROM display_pages WHERE run_id=? ORDER BY page_index")?
        .query_map([&run], |r| r.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(Some(json!({
        "run_id":run, "run_ordinal":ordinal, "watermark":watermark,
        "active_tail":serde_json::from_str::<Value>(&tail)?, "sealed_page_digests":pages,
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
                threads::find(db, &id)?;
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
                Ok(json!({"runs":list,"before":before}))
            })
            .await?,
    ))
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
