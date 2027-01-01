//! The journal, mutable suffix, and sealed-page references advance together.
use crate::{
    cas::{Cas, CasLease, Kind},
    files,
    http::{ApiResult, Shared, require},
    now,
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
            DisplayFold, DisplayIdentity, FIELD_CHARS, FrameCorrelation, FramePosition, Item,
            SealedDisplayPage,
        },
        wire::{BaseEvent, Event, TextMessageRole},
    },
};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize, Serializer, ser::SerializeSeq as _};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, HashMap, VecDeque},
    fs,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    sync::{mpsc, oneshot},
    time::Instant,
};

pub fn routes() -> Router<Shared> {
    Router::new()
        .route("/threads/{id}/display", get(window))
        .route("/threads/{id}/display/pages/{digest}", get(page))
}
type Calls = BTreeMap<String, (CallAssociation, String)>;
// The SDK exposes a receipt, not its text. The synchronous admission guard
// stages each accepted input until its ordered observation is drained.
pub type SteeringText = Arc<Mutex<BTreeMap<u64, UserInput>>>;

pub(crate) const ATTACHMENTS_KEY: &str = "owlagent.attachments";
pub(crate) const ATTACHMENTS_FIELD: &str = "metadata.owlagent.attachments";

#[derive(Default)]
pub struct UserInput {
    pub text: String,
    pub tool_activities: Vec<Value>,
    pub source: Option<(String, usize)>,
    /// Offsets are UTF-8 byte positions until events are formed.
    pub attachments: Vec<(usize, owlagent_protocol::Attachment)>,
}

impl From<String> for UserInput {
    fn from(text: String) -> Self {
        Self {
            text,
            attachments: Vec::new(),
            tool_activities: Vec::new(),
            source: None,
        }
    }
}
pub struct Projection {
    initial: Option<UserInput>,
    identity: owlagent::RunIdentity,
    pub steering: SteeringText,
    observer: AguiObserver,
    pub silent: Arc<std::sync::atomic::AtomicBool>,
    sink: DisplaySink,
}

pub struct DisplaySink {
    fold: DisplayFold,
    thread: String,
    run: String,
    committed: u64,
    calls: Calls,
    pages: Vec<String>,
    pending: Vec<EncodedFrame>,
    pending_attachments: Vec<String>,
    pending_input: Option<(String, usize)>,
    pending_bytes: usize,
    deadline: Option<Instant>,
}

const DELTA_MAX_AGE: Duration = Duration::from_millis(80);
const DELTA_MAX_BYTES: usize = 8 * 1024;
const DELTA_MAX_FRAMES: usize = 64;

struct EncodedFrame {
    pos: u64,
    event: String,
    patch: String,
    wire: Arc<Value>,
}

#[derive(Clone)]
pub(crate) struct FlushHandle(mpsc::Sender<oneshot::Sender<()>>);

impl FlushHandle {
    pub fn channel() -> (Self, mpsc::Receiver<oneshot::Sender<()>>) {
        let (send, receive) = mpsc::channel(1);
        (Self(send), receive)
    }

    // A closed or failed sink leaves approval available; a live sink must acknowledge the barrier.
    pub async fn flush(&self) {
        let (ack, received) = oneshot::channel();
        if self.0.send(ack).await.is_ok() {
            let _ = received.await;
        }
    }
}

#[tokio::test(start_paused = true)]
async fn permission_barrier_waits_for_a_slow_display_commit() {
    let (flush, mut receiver) = FlushHandle::channel();
    let requester = tokio::spawn(async move { flush.flush().await });
    let ack = receiver.recv().await.unwrap();
    tokio::time::advance(Duration::from_secs(3)).await;
    tokio::task::yield_now().await;
    assert!(!requester.is_finished());
    ack.send(()).unwrap();
    requester.await.unwrap();
}

pub(crate) async fn due(deadline: Option<Instant>) {
    if let Some(deadline) = deadline {
        tokio::time::sleep_until(deadline).await;
    } else {
        std::future::pending::<()>().await;
    }
}
impl Projection {
    pub async fn new(
        app: &Shared,
        scope: &HistoryScope,
        run: &RunId,
        prior: Option<String>,
        initial: Option<UserInput>,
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
            identity: owlagent::RunIdentity {
                history: scope.clone(),
                run_id: run.clone(),
                principal: "owner".into(),
            },
            steering: SteeringText::default(),
            silent: Arc::default(),
            observer,
            sink,
        })
    }
    pub fn reset(&self, app: &Shared) {
        self.sink.reset(app);
    }
    pub fn deadline(&self) -> Option<Instant> {
        self.sink.deadline()
    }
    pub async fn flush(&mut self, app: &Shared) -> Result<()> {
        self.sink.flush(app).await
    }
    pub async fn finish(&mut self, app: &Shared) -> Result<()> {
        self.flush(app).await?;
        self.observer.finish()?;
        Ok(())
    }
    fn user_input(&mut self, event: &RunEvent<String>) -> Option<UserInput> {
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
        if matches!(event, RunEvent::Result(_)) {
            self.sink.flush(app).await?;
        }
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
        let mut watch = None;
        if let RunEvent::Observation {
            observation: RunObservation::CallReplied(reply),
            ..
        } = event
            && let Some(owlagent::core::CallDisposition::Retained { execution_id }) =
                &reply.disposition
            && let Some(Event::ToolCallResult { tool_call_id, .. }) = batch
                .durable
                .iter()
                .find(|event| matches!(event, Event::ToolCallResult { .. }))
        {
            let tool = self
                .sink
                .calls
                .get(tool_call_id)
                .map(|(_, name)| name.as_str())
                .or_else(|| {
                    batch.durable.iter().find_map(|event| match event {
                        Event::ToolCallStart {
                            tool_call_id: id,
                            tool_call_name,
                            ..
                        } if id == tool_call_id => Some(tool_call_name.as_str()),
                        _ => None,
                    })
                })
                .unwrap_or("tool");
            let status = reply
                .content
                .iter()
                .find_map(|part| match part {
                    owlagent::harness::run::PublicResultPart::Structured(value) => {
                        value["status"].as_str()
                    }
                    _ => None,
                })
                .unwrap_or("running");
            let value = crate::executions::receipt(execution_id.as_str(), tool, status);
            if let Some(receipt) = owlagent::stream_protocol::extract_host_tool_receipt(&value) {
                batch
                    .durable
                    .push(tool_activity(serde_json::to_value(&receipt)?));
                watch = Some(receipt);
            }
        }
        let text = self.user_input(event);
        self.sink
            .write(
                app,
                batch.durable,
                &batch.associations,
                batch.transient,
                text.as_ref(),
            )
            .await?;
        if let Some(receipt) = watch {
            crate::executions::watch_completion(app, self.identity.clone(), receipt);
        }
        Ok(())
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
            committed: 0,
            pages: vec![],
            pending: vec![],
            pending_attachments: vec![],
            pending_input: None,
            pending_bytes: 0,
            deadline: None,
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
        user_input: Option<&UserInput>,
    ) -> Result<()> {
        let deltas_only = user_input.is_none()
            && transient.is_empty()
            && durable.iter().all(|event| {
                matches!(
                    event,
                    Event::TextMessageContent { .. }
                        | Event::ReasoningMessageContent { .. }
                        | Event::ToolCallArgs { .. }
                )
            });
        if !deltas_only {
            self.flush(app).await?;
        }
        if let Some(input) = user_input {
            append_user(&mut durable, &self.run, input, self.committed);
            self.pending_input.clone_from(&input.source);
            self.pending_attachments.extend(
                input
                    .attachments
                    .iter()
                    .map(|(_, attachment)| attachment.attachment_id.clone()),
            );
        }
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
            let pos = self.committed + self.pending.len() as u64 + 1;
            let observed =
                self.fold
                    .apply(FramePosition::Durable(pos), event.clone(), &correlation)?;
            let event = serde_json::to_value(event)?;
            let patch = serde_json::to_value(observed.patch)?;
            let encoded_event = serde_json::to_string(&event)?;
            let encoded_patch = serde_json::to_string(&patch)?;
            let wire = Arc::new(frame(&self.run, pos, event, patch));
            self.pending_bytes += encoded_event.len() + encoded_patch.len();
            self.deadline
                .get_or_insert_with(|| Instant::now() + DELTA_MAX_AGE);
            self.pending.push(EncodedFrame {
                pos,
                event: encoded_event,
                patch: encoded_patch,
                wire,
            });
            if deltas_only
                && (self.pending_bytes >= DELTA_MAX_BYTES || self.pending.len() >= DELTA_MAX_FRAMES)
            {
                self.flush(app).await?;
            }
        }
        if !deltas_only {
            self.flush(app).await?;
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
                        "event":e, "patch":null, "watermark":self.committed
                    }),
                );
            }
        }
        Ok(())
    }
    pub fn deadline(&self) -> Option<Instant> {
        self.deadline
    }

    pub async fn flush(&mut self, app: &Shared) -> Result<()> {
        if self.pending.is_empty() {
            return Ok(());
        }
        let updates = std::mem::take(&mut self.pending);
        let attachments = std::mem::take(&mut self.pending_attachments);
        let input = self.pending_input.take();
        self.pending_bytes = 0;
        self.deadline = None;
        let from = self.committed;
        let position = from + updates.len() as u64;
        let mut cut = self.fold.export_paged_snapshot();
        let next_pages: Vec<_> = cut
            .sealed_pages
            .iter()
            .map(|p| p.digest_sha256.clone())
            .collect();
        let (changed, remove_from) = page_diff(&self.pages, &next_pages);
        let pages = cut.sealed_pages.split_off(changed);
        cut.sealed_pages.clear();
        let leases = if pages.is_empty() {
            vec![]
        } else {
            let cas = app.db.cas.clone();
            let new = pages.clone();
            tokio::task::spawn_blocking(move || write_pages(&cas, &new)).await??
        };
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
        app.db
            .publish_grouped(
                move |tx| {
                    let at = now()?;
                    let page_count = changed + pages.len();
                    let wrote = if from == 0 {
                        // The first durable commit assigns the ordinal. Later flushes only advance this head.
                        tx.prepare_cached(
                            "INSERT INTO display_runs(run_id, thread_id, run_ordinal, producer_incarnation,
                             watermark, sealed_page_count, active_tail_json, continuation_json, updated_at, open_calls_json)
                             VALUES(?1, ?2, (SELECT coalesce(max(run_ordinal), 0)+1 FROM display_runs
                             WHERE thread_id=?2), ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
                        )?.execute(params![run, tid, incarnation, position, page_count, tail, continuation, at, calls])?
                    } else {
                        tx.prepare_cached(
                            "UPDATE display_runs SET watermark=?4, sealed_page_count=?5, active_tail_json=?6,
                             continuation_json=?7, updated_at=?8, open_calls_json=?9
                             WHERE run_id=?1 AND thread_id=?2 AND producer_incarnation=?3 AND watermark=?10",
                        )?.execute(params![run, tid, incarnation, position, page_count, tail, continuation, at, calls, from])?
                    };
                    ensure!(wrote == 1, "stale display writer");
                    if let Some(from) = remove_from {
                        tx.prepare_cached("DELETE FROM display_pages WHERE run_id=? AND page_index>=?")?
                            .execute(params![run, from])?;
                    }
                    for p in pages {
                        tx.prepare_cached(
                            "INSERT INTO display_pages(run_id,page_index,first_ordinal,last_ordinal,digest_sha256) VALUES(?,?,?,?,?)",
                        )?.execute(params![
                                run,
                                p.page_index,
                                p.first_ordinal,
                                p.last_ordinal,
                                p.digest_sha256
                            ],
                        )?;
                    }
                    record_attachments(tx, &run, &attachments)?;
                    crate::runs::pending::projected(tx, &run, input.as_ref().map(|(source, count)| (source.as_str(), *count)))?;
                    let mut insert = tx.prepare_cached("INSERT INTO display_journal(run_id,position,event_json,patch_json) VALUES(?,?,?,?)")?;
                    for frame in &updates {
                        insert.execute(params![run, frame.pos, frame.event, frame.patch])?;
                    }
                    tx.prepare_cached("DELETE FROM display_journal WHERE run_id=? AND position<=?")?
                        .execute(params![run, position.saturating_sub(1024)])?;
                    Ok((tid, updates.into_iter().map(|frame| frame.wire).collect::<Vec<_>>()))
                },
                move |(id, frames)| {
                    drop(leases);
                    for f in frames {
                        hub.focus_shared(id, Arc::clone(f));
                    }
                },
            )
            .await?;
        #[cfg(test)]
        crate::tests::load::record("frames_per_flush", position - from);
        self.committed = position;
        self.pages = next_pages;
        Ok(())
    }
}
fn record_attachments(db: &Connection, run: &str, attachments: &[String]) -> Result<()> {
    if !attachments.is_empty() {
        let mut insert = db.prepare_cached(
            "INSERT OR IGNORE INTO display_attachments(run_id,attachment_id) VALUES(?,?)",
        )?;
        for attachment in attachments {
            insert.execute(params![run, attachment])?;
        }
    }
    Ok(())
}

fn page_diff<T: Eq>(old: &[T], next: &[T]) -> (usize, Option<usize>) {
    let common = old.iter().zip(next).take_while(|(a, b)| a == b).count();
    (common, (old.len() > common).then_some(common))
}

#[test]
fn sealed_page_diff_removes_only_a_replaced_or_shortened_suffix() {
    assert_eq!(page_diff(&["a", "b"], &["a", "b", "c"]), (2, None));
    assert_eq!(page_diff(&["a", "b"], &["a", "b"]), (2, None));
    assert_eq!(page_diff(&["a", "b"], &["a", "c", "b"]), (1, Some(1)));
    assert_eq!(page_diff(&["a", "b"], &["a"]), (1, Some(1)));
}

// The SDK omits oversized inline fields. Keep consecutive, individually valid
// AG-UI messages rather than losing the entire prompt above the field limit.
pub(crate) fn tool_activity(value: Value) -> Event {
    Event::Custom {
        header: BaseEvent::default(),
        name: "owlagent.tool_execution".into(),
        subagent_run_id: None,
        value,
    }
}

fn append_user(events: &mut Vec<Event>, run: &str, input: &UserInput, position: u64) {
    events.extend(input.tool_activities.iter().cloned().map(tool_activity));
    let mut rest = input.text.as_str();
    let mut offset = 0;
    let mut attachments = input.attachments.iter().peekable();
    while !rest.is_empty() || attachments.peek().is_some() {
        let end = rest
            .char_indices()
            .nth(FIELD_CHARS)
            .map_or(rest.len(), |(i, _)| i);
        let (part, suffix) = rest.split_at(end);
        rest = suffix;
        let mut message_attachments = Vec::new();
        while let Some((at, attachment)) = attachments.next_if(|(at, _)| *at <= offset + end) {
            message_attachments.push(owlagent_protocol::MessageAttachment {
                text_offset: part[..at - offset].chars().count(),
                attachment: attachment.clone(),
            });
        }
        offset += end;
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
                header: BaseEvent {
                    metadata: (!message_attachments.is_empty()).then(|| {
                        [(ATTACHMENTS_KEY.to_owned(), json!(message_attachments))]
                            .into_iter()
                            .collect()
                    }),
                    ..BaseEvent::default()
                },
                subagent_run_id: None,
                message_id,
            },
        ]);
    }
}
fn frame(run: &str, pos: u64, event: Value, patch: Value) -> Value {
    let mut frame =
        json!({"op":"focus.frame","run_id":run,"position":{"durable":pos},"watermark":pos});
    frame["event"] = event;
    frame["patch"] = patch;
    frame
}
pub struct Replay {
    run: String,
    rows: Vec<(u64, String, String)>,
}

impl Replay {
    pub fn decode(self) -> Result<Vec<Value>> {
        self.rows
            .into_iter()
            .map(|(pos, event, patch)| {
                Ok(frame(
                    &self.run,
                    pos,
                    serde_json::from_str(&event)?,
                    serde_json::from_str(&patch)?,
                ))
            })
            .collect()
    }
}

pub fn replay(db: &Connection, run: &str, after: u64, mark: u64) -> Result<Option<Replay>> {
    let mut q = db.prepare_cached(
        "SELECT position, event_json, patch_json FROM display_journal j JOIN turn_display s USING(run_id)
         WHERE j.run_id=? AND s.active=1 AND position>? AND position<=? ORDER BY position",
    )?;
    let rows = q
        .query_map(params![run, after, mark], |r| {
            Ok((r.get(0)?, r.get(1)?, r.get(2)?))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok((rows.len() as u64 == mark - after).then(|| Replay {
        run: run.to_owned(),
        rows,
    }))
}
pub(crate) struct HeadRow {
    pub(crate) run: String,
    ordinal: u64,
    pub(crate) watermark: u64,
    tail: String,
    history_revision: u64,
    input_excerpt: Option<String>,
    pages: Vec<String>,
}

impl HeadRow {
    fn row(row: &rusqlite::Row<'_>, start: usize, run: String) -> rusqlite::Result<Self> {
        Ok(Self {
            run,
            ordinal: row.get(start)?,
            watermark: row.get(start + 1)?,
            tail: row.get(start + 2)?,
            history_revision: row.get(start + 3)?,
            input_excerpt: row.get(start + 4)?,
            pages: vec![],
        })
    }

    pub(crate) fn json(&self) -> Result<Value> {
        Ok(json!({
            "run_id":self.run, "run_ordinal":self.ordinal, "watermark":self.watermark,
            "active_tail":serde_json::from_str::<Value>(&self.tail)?,
            "sealed_page_digests":self.pages, "history_revision":self.history_revision,
        }))
    }
}

pub(crate) fn window_sql(cursor: bool) -> String {
    let seek = if cursor { "AND s.ordinal<?3" } else { "" };
    format!("SELECT t.history_revision,t.last_primary_input_tokens,t.context_limit,
        h.run_id,h.run_ordinal,h.watermark,h.active_tail_json,h.history_revision,h.input_excerpt
        FROM threads t LEFT JOIN (
            SELECT d.run_id,d.run_ordinal,d.watermark,d.active_tail_json,s.history_revision,r.input_excerpt
            FROM turn_display s INDEXED BY idx_turn_display_active
            JOIN display_runs d ON d.run_id=s.run_id JOIN runs r ON r.run_id=s.run_id
            WHERE s.thread_id=?1 AND s.active=1 {seek} ORDER BY s.ordinal DESC LIMIT ?2
        ) h ON true WHERE t.thread_id=?1 AND t.kind IN ('root','async_child','bot')
        ORDER BY h.run_ordinal DESC")
}

pub(crate) const WINDOW_PAGES: &str = "SELECT p.run_id,p.digest_sha256
    FROM json_each(?1) ids JOIN display_pages p ON p.run_id=ids.value
    ORDER BY p.run_id,p.page_index";

struct WindowRows {
    heads: Vec<HeadRow>,
    history: u64,
    context: Option<u64>,
}

fn window_rows(db: &Connection, id: &str, limit: usize, before: Option<u64>) -> Result<WindowRows> {
    let mut q = db.prepare_cached(&window_sql(before.is_some()))?;
    let mut rows = if let Some(before) = before {
        q.query(params![id, limit, before])?
    } else {
        q.query(params![id, limit])?
    };
    let first = rows
        .next()?
        .ok_or_else(|| crate::http::fail(Code::NOT_FOUND))?;
    let history = first.get(0)?;
    let tokens: Option<u64> = first.get(1)?;
    let limit: Option<u64> = first.get(2)?;
    let context = owlagent_protocol::context_percent(tokens, limit);
    let mut heads = vec![];
    if let Some(run) = first.get(3)? {
        heads.push(HeadRow::row(first, 4, run)?);
        while let Some(row) = rows.next()? {
            heads.push(HeadRow::row(row, 4, row.get(3)?)?);
        }
    }
    drop(rows);
    if !heads.is_empty() {
        let ids = serde_json::to_string(&heads.iter().map(|h| h.run.as_str()).collect::<Vec<_>>())?;
        let mut pages = db.prepare_cached(WINDOW_PAGES)?;
        let mut rows = pages.query([ids])?;
        let mut by_run: HashMap<String, Vec<String>> = HashMap::new();
        while let Some(row) = rows.next()? {
            by_run.entry(row.get(0)?).or_default().push(row.get(1)?);
        }
        for h in &mut heads {
            h.pages = by_run.remove(&h.run).unwrap_or_default();
        }
    }
    Ok(WindowRows {
        heads,
        history,
        context,
    })
}

pub(crate) fn head(db: &Connection, id: &str) -> Result<Option<HeadRow>> {
    Ok(window_rows(db, id, 1, None)?.heads.pop())
}

#[derive(Deserialize)]
struct Window {
    before: Option<u64>,
    history_revision: Option<u64>,
    limit: Option<usize>,
    view: Option<String>,
}

fn check_generation(before: Option<u64>, expected: Option<u64>, current: u64) -> Result<()> {
    require(
        (before.is_none() && expected.is_none()) || expected == Some(current),
        Code::CONFLICT,
    )
}

#[derive(Serialize)]
struct WindowView {
    runs: Vec<RunView>,
    before: Option<u64>,
    context_percent: Option<u64>,
    history_revision: u64,
    turns: Vec<owlagent_protocol::TurnAnchor>,
}

#[derive(Serialize)]
struct RunView {
    run_id: String,
    run_ordinal: u64,
    watermark: u64,
    active_tail: Vec<Item>,
    sealed_page_digests: Vec<String>,
    history_revision: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    items: Option<ConversationItems>,
}

struct ConversationItems {
    pages: Vec<Arc<SealedDisplayPage>>,
    tail: Vec<Item>,
}

impl Serialize for ConversationItems {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut seq = serializer.serialize_seq(None)?;
        for item in self
            .pages
            .iter()
            .flat_map(|page| &page.items)
            .chain(&self.tail)
        {
            seq.serialize_element(item)?;
        }
        seq.end()
    }
}

pub(crate) enum GuestWindow {
    Page {
        before: Option<u64>,
        limit: usize,
        history_revision: Option<u64>,
    },
    Live {
        seen_history: Option<u64>,
    },
}

pub(crate) async fn guest_window(
    app: &Shared,
    guest: crate::sharing::GuestSession,
    id: String,
    query: GuestWindow,
) -> Result<(
    owlagent_protocol::sharing::GuestThread,
    owlagent_protocol::sharing::GuestDisplay,
)> {
    let cas = app.db.cas.clone();
    let authority = app.clone();
    let (thread, snapshot, leases, before) = app
        .db
        .read(move |db| {
            let grant = guest.thread(
                db,
                &authority,
                &id,
                false,
                matches!(query, GuestWindow::Live { .. }),
            )?;
            let mut thread = crate::threads::find(db, &id)?;
            if let Some(coordinator) = &thread.coordinator_thread_id
                && !crate::sharing::in_scope(db, &grant, coordinator, true)?
            {
                thread.coordinator_thread_id = None;
            }
            let (before, limit) = match query {
                GuestWindow::Page {
                    before,
                    limit,
                    history_revision,
                } => {
                    check_generation(before, history_revision, thread.history_revision)?;
                    (before, limit.clamp(1, 50))
                }
                GuestWindow::Live { seen_history } => (
                    None,
                    if seen_history == Some(thread.history_revision) {
                        1
                    } else {
                        10
                    },
                ),
            };
            let snapshot = window_rows(db, &id, limit, before)?;
            let leases = snapshot
                .heads
                .iter()
                .map(|head| {
                    head.pages
                        .iter()
                        .map(|digest| cas.lease(Kind::DisplayPage, digest.clone()))
                        .collect::<Result<Vec<_>>>()
                })
                .collect::<Result<Vec<_>>>()?;
            Ok((
                crate::sharing::project::thread(thread, &grant),
                snapshot,
                leases,
                before,
            ))
        })
        .await?;
    let cache = app.display_cache.clone();
    tokio::task::spawn_blocking(move || {
        use owlagent_protocol::sharing::{GuestDisplay, GuestDisplayRun};
        let before = snapshot
            .heads
            .last()
            .map_or(before, |head| Some(head.ordinal));
        let runs = snapshot
            .heads
            .into_iter()
            .zip(leases)
            .map(|(head, pages)| {
                let mut items = Vec::new();
                for lease in pages {
                    items.extend(
                        cache
                            .load(&lease)?
                            .items
                            .iter()
                            .filter_map(crate::sharing::project::item),
                    );
                }
                let tail: Vec<Item> = serde_json::from_str(&head.tail)?;
                items.extend(tail.iter().filter_map(crate::sharing::project::item));
                Ok(GuestDisplayRun {
                    run_id: head.run,
                    ordinal: head.ordinal,
                    watermark: head.watermark,
                    items,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        Ok((
            thread,
            GuestDisplay {
                history_revision: snapshot.history,
                before,
                runs,
            },
        ))
    })
    .await?
}

async fn window(
    State(app): State<Shared>,
    Path(id): Path<String>,
    Query(w): Query<Window>,
) -> ApiResult<impl axum::response::IntoResponse> {
    require(
        matches!(w.view.as_deref(), None | Some("raw" | "conversation")),
        Code::BAD_REQUEST,
    )?;
    let conversation = w.view.as_deref() == Some("conversation");
    let cas = app.db.cas.clone();
    let (snapshot, leases) = app
        .db
        .read(move |db| {
            let mut snapshot = window_rows(db, &id, w.limit.unwrap_or(10).clamp(1, 50), w.before)?;
            check_generation(w.before, w.history_revision, snapshot.history)?;
            if !conversation || w.before.is_some() {
                snapshot.context = None;
            }
            let mut leases = vec![];
            if conversation {
                for head in &snapshot.heads {
                    leases.push(
                        head.pages
                            .iter()
                            .map(|d| cas.lease(Kind::DisplayPage, d.clone()))
                            .collect::<Result<Vec<_>>>()?,
                    );
                }
            }
            Ok((snapshot, leases))
        })
        .await?;
    let cache = app.display_cache.clone();
    let result = tokio::task::spawn_blocking(move || -> Result<_> {
        let mut runs = vec![];
        let mut turns = vec![];
        let before = snapshot.heads.last().map_or(w.before, |h| Some(h.ordinal));
        let mut leases = leases.into_iter();
        for head in snapshot.heads {
            let mut active_tail = serde_json::from_str(&head.tail)?;
            let items = if let Some(leases) = leases.next() {
                Some(ConversationItems {
                    pages: leases
                        .iter()
                        .map(|lease| cache.load(lease))
                        .collect::<Result<_>>()?,
                    tail: std::mem::take(&mut active_tail),
                })
            } else {
                None
            };
            if let Some(input_excerpt) = head.input_excerpt
                && head.history_revision == snapshot.history
            {
                turns.push(owlagent_protocol::TurnAnchor {
                    run_id: head.run.clone(),
                    ordinal: head.ordinal,
                    input_excerpt,
                });
            }
            runs.push(RunView {
                run_id: head.run,
                run_ordinal: head.ordinal,
                watermark: head.watermark,
                active_tail,
                sealed_page_digests: head.pages,
                history_revision: head.history_revision,
                items,
            });
        }
        Ok(serde_json::to_vec(&WindowView {
            runs,
            before,
            context_percent: snapshot.context,
            history_revision: snapshot.history,
            turns,
        })?)
    })
    .await
    .context("render display window")??;
    Ok(([(header::CONTENT_TYPE, "application/json")], result))
}

fn write_pages(cas: &Cas, pages: &[Arc<SealedDisplayPage>]) -> Result<Vec<CasLease>> {
    pages
        .iter()
        .map(|page| {
            let lease = cas.lease(Kind::DisplayPage, page.digest_sha256.clone())?;
            let path = lease.path();
            if path.try_exists()? {
                read_page(&lease)?;
            } else {
                page.verify()?;
                files::publish(&path, &serde_json::to_vec(page)?)?;
            }
            Ok(lease)
        })
        .collect()
}

use owlagent::stream_protocol::display::{ItemKind, ItemValue};

pub(crate) struct SavedRun {
    tail: String,
    pages: Vec<CasLease>,
}

pub(crate) fn saved_runs(db: &Connection, cas: &Cas, id: &str) -> Result<Vec<SavedRun>> {
    saved_turn_runs(db, cas, id, None)
}

pub(crate) fn saved_turn_runs(
    db: &Connection,
    cas: &Cas,
    id: &str,
    turn: Option<&str>,
) -> Result<Vec<SavedRun>> {
    let mut q = db.prepare_cached(
        "SELECT d.run_id,d.active_tail_json FROM turn_display s JOIN display_runs d ON d.run_id=s.run_id
        JOIN runs r ON r.run_id=s.run_id JOIN threads t ON t.thread_id=s.thread_id WHERE s.thread_id=?
        AND s.active=1 AND r.ended_at IS NOT NULL AND s.history_revision=t.history_revision
        AND (?2 IS NULL OR r.turn_key=?2) ORDER BY s.ordinal DESC LIMIT 12",
    )?;
    let mut runs = q.query(params![id, turn])?;
    let mut result = vec![];
    let mut pages = db.prepare_cached(
        "SELECT digest_sha256 FROM display_pages WHERE run_id=? ORDER BY page_index DESC LIMIT 4",
    )?;
    while let Some(row) = runs.next()? {
        let run: String = row.get(0)?;
        let pages = pages
            .query_map([run], |r| r.get::<_, String>(0))?
            .map(|d| cas.lease(Kind::DisplayPage, d?))
            .collect::<Result<_>>()?;
        result.push(SavedRun {
            tail: row.get(1)?,
            pages,
        });
    }
    Ok(result)
}

pub(crate) struct AutomationHistory {
    pub entries: Vec<Value>,
    pub turns: Vec<Value>,
    pub total: u64,
    pub earlier: Option<u64>,
}

/// Project bounded conversation text, never raw display metadata, tool input or results.
pub(crate) async fn automation_history(
    app: &Shared,
    id: String,
    revision: u64,
    before: Option<u64>,
    limit: usize,
) -> Result<AutomationHistory> {
    let cas = app.db.cas.clone();
    let (heads, pages, total, earlier) = app
        .db
        .read(move |db| {
            let snapshot = window_rows(db, &id, limit + 1, before)?;
            check_generation(before, Some(revision), snapshot.history)?;
            let total: u64 = db.query_row(
                "SELECT count(*) FROM turn_display WHERE thread_id=? AND active=1",
                [&id],
                |row| row.get(0),
            )?;
            let mut heads = snapshot.heads;
            let more = heads.len() > limit;
            heads.truncate(limit);
            let earlier = heads.last().filter(|_| more).map(|head| head.ordinal);
            let pages = heads
                .iter()
                .map(|head| {
                    head.pages
                        .iter()
                        .rev()
                        .take(4)
                        .rev()
                        .map(|digest| cas.lease(Kind::DisplayPage, digest.clone()))
                        .collect::<Result<Vec<_>>>()
                })
                .collect::<Result<Vec<_>>>()?;
            Ok((heads, pages, total, earlier))
        })
        .await?;
    let cache = app.display_cache.clone();
    tokio::task::spawn_blocking(move || {
        let mut entries = Vec::new();
        let mut turns = Vec::new();
        for (head, leases) in heads.into_iter().zip(pages).rev() {
            let mut parts: [Vec<Value>; 2] = [vec![], vec![]];
            let mut remaining = [1024usize; 2];
            let mut output = None;
            let mut append = |item: &Item| {
                if !item.is_visible() || item.id.kind != ItemKind::TextMessage || item.owner.is_some() {
                    return;
                }
                let (index, role) = match item.shape.role.as_deref() {
                    Some("user") => (0, "user"),
                    Some("assistant") => (1, "assistant"),
                    _ => return,
                };
                let Some(ItemValue::Inline(text)) = item.data.get("content") else { return };
                if index == 1 {
                    output = Some(text.chars().take(512).collect::<String>());
                }
                if remaining[index] > 0 && parts[index].len() < 16 {
                    let end = text.floor_char_boundary(text.len().min(remaining[index]));
                    parts[index].push(json!({"kind":role,"text":&text[..end],"display_id":item.id.id,"text_truncated":end<text.len()}));
                    remaining[index] -= end;
                }
            };
            for page in leases {
                cache.load(&page)?.items.iter().for_each(&mut append);
            }
            serde_json::from_str::<Vec<Item>>(&head.tail)?.iter().for_each(&mut append);
            let position = head.ordinal.saturating_mul(2);
            let preview: String = head.input_excerpt.unwrap_or_default().chars().take(512).collect();
            if parts[0].is_empty() && !preview.is_empty() {
                parts[0].push(json!({"kind":"user","text":preview,"text_truncated":true}));
            }
            let [input, reply] = parts;
            entries.push(json!({"position":position,"message_kind":"request","parts":input}));
            entries.push(json!({"position":position+1,"message_kind":"response","parts":reply}));
            turns.push(json!({"turn_id":head.run,"input_position":position,"end_position":position+1,
                "output_position":output.as_ref().map(|_|position+1),"output_preview":output,"preview":preview}));
        }
        Ok(AutomationHistory { entries, turns, total: total.saturating_mul(2), earlier })
    }).await?
}

/// Exact saved Run output, independent of the Thread head and of later Runs.
/// Large or reference-backed output is deliberately omitted, not truncated.
pub(crate) async fn automation_output(app: &Shared, run: &str) -> Result<Option<String>> {
    let key = run.to_owned();
    let cas = app.db.cas.clone();
    let saved = app.db.read(move |db| {
        let tail = db.query_row("SELECT active_tail_json FROM display_runs WHERE run_id=?", [&key], |r| r.get::<_,String>(0)).optional()?;
        let Some(tail) = tail else { return Ok(None) };
        let digests = db.prepare_cached("SELECT digest_sha256 FROM display_pages WHERE run_id=? ORDER BY page_index LIMIT 5")?
            .query_map([key], |r| r.get::<_, String>(0))?.collect::<rusqlite::Result<Vec<_>>>()?;
        if digests.len() > 4 { return Ok(None) }
        let pages = digests.into_iter().map(|digest| cas.lease(Kind::DisplayPage, digest)).collect::<Result<_>>()?;
        Ok(Some(SavedRun { tail, pages }))
    }).await?;
    let Some(saved) = saved else { return Ok(None) };
    let cache = app.display_cache.clone();
    tokio::task::spawn_blocking(move || {
        let mut output = String::new();
        let mut append = |item: &Item| {
            if !item.is_visible()
                || item.id.kind != ItemKind::TextMessage
                || item.shape.role.as_deref() != Some("assistant")
                || item.status != owlagent::stream_protocol::display::ItemStatus::Completed
            {
                return true;
            }
            let Some(ItemValue::Inline(text)) = item.data.get("content") else {
                return false;
            };
            if output.len() + text.len() + usize::from(!output.is_empty()) > 16_384 {
                return false;
            }
            if !output.is_empty() {
                output.push('\n');
            }
            output.push_str(text);
            true
        };
        for page in saved.pages {
            if !cache.load(&page)?.items.iter().all(&mut append) {
                return Ok(None);
            }
        }
        if !serde_json::from_str::<Vec<Item>>(&saved.tail)?
            .iter()
            .all(append)
        {
            return Ok(None);
        }
        Ok(Some(output))
    })
    .await?
}

pub(crate) fn saved_guest_text(runs: Vec<SavedRun>, cache: &PageCache) -> Result<String> {
    saved_text(runs, cache, |item| {
        match crate::sharing::project::item(item)? {
            owlagent_protocol::sharing::GuestItem::Message {
                role, text, status, ..
            } if status == "completed" => Some((role, text)),
            _ => None,
        }
    })
}

pub(crate) fn saved_side_context(runs: Vec<SavedRun>, cache: &PageCache) -> Result<String> {
    saved_text(runs, cache, |item| {
        if !item.is_visible() || item.id.kind != ItemKind::TextMessage {
            return None;
        }
        let role @ ("user" | "assistant") = item.shape.role.as_deref()? else {
            return None;
        };
        let ItemValue::Inline(text) = item.data.get("content")? else {
            return None;
        };
        Some((role.to_owned(), text.clone()))
    })
}

fn saved_text(
    runs: Vec<SavedRun>,
    cache: &PageCache,
    message: impl Fn(&Item) -> Option<(String, String)>,
) -> Result<String> {
    let mut lines = vec![];
    let mut size = 0;
    'runs: for run in runs {
        let mut items: Vec<Item> = serde_json::from_str(&run.tail)?;
        items.reverse();
        for page in run.pages {
            items.extend(cache.load(&page)?.items.iter().rev().cloned());
        }
        for item in items {
            let Some((role, text)) = message(&item) else {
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

fn read_page(lease: &CasLease) -> Result<(SealedDisplayPage, usize)> {
    let raw = fs::read(lease.path())?;
    #[cfg(test)]
    crate::tests::load::record("cas_verified_bytes", raw.len() as u64);
    let page: SealedDisplayPage = serde_json::from_slice(&raw)?;
    ensure!(page.digest_sha256 == lease.digest(), "page mismatch");
    page.verify()?;
    Ok((page, raw.len()))
}

const MAX_CACHED_PAGES: usize = 256;
const MAX_CACHE_BYTES: usize = 32 * 1024 * 1024;

#[derive(Default)]
pub(crate) struct PageCache(Mutex<PageCacheState>);
#[derive(Default)]
struct PageCacheState {
    entries: VecDeque<(usize, Arc<SealedDisplayPage>)>,
    bytes: usize,
}

impl PageCacheState {
    fn take(&mut self, digest: &str) -> Option<Arc<SealedDisplayPage>> {
        let index = self
            .entries
            .iter()
            .position(|(_, p)| p.digest_sha256 == digest)?;
        let entry = self.entries.remove(index)?;
        let page = entry.1.clone();
        self.entries.push_back(entry);
        Some(page)
    }
}

impl PageCache {
    pub(crate) fn counts(&self) -> (usize, usize) {
        let state = self.0.lock().unwrap();
        (state.entries.len(), state.bytes)
    }

    /// A lease from an authorized SQL lookup is required even for a cache hit.
    fn load(&self, lease: &CasLease) -> Result<Arc<SealedDisplayPage>> {
        if let Some(page) = self.0.lock().unwrap().take(lease.digest()) {
            return Ok(page);
        }
        let (page, bytes) = read_page(lease)?;
        let page = Arc::new(page);
        if bytes <= MAX_CACHE_BYTES {
            let mut state = self.0.lock().unwrap();
            if let Some(existing) = state.take(lease.digest()) {
                return Ok(existing);
            }
            while state.bytes + bytes > MAX_CACHE_BYTES || state.entries.len() >= MAX_CACHED_PAGES {
                let (old, _) = state.entries.pop_front().expect("cache exceeds its budget");
                state.bytes -= old;
            }
            state.bytes += bytes;
            state.entries.push_back((bytes, page.clone()));
        }
        Ok(page)
    }
}

async fn page(
    State(app): State<Shared>,
    Path((id, digest)): Path<(String, String)>,
) -> ApiResult<impl axum::response::IntoResponse> {
    use axum::response::IntoResponse as _;
    let cas = app.db.cas.clone();
    let lease = app
        .db
        .read(move |db| {
            require(
                db.prepare_cached(
                    "SELECT 1 FROM display_pages p JOIN turn_display s USING(run_id)
                JOIN threads t ON t.thread_id=s.thread_id
                WHERE s.thread_id=? AND s.active=1 AND p.digest_sha256=? AND t.kind IN ('root','async_child','bot')",
                )?
                .exists(params![id, digest])?,
                Code::NOT_FOUND,
            )?;
            cas.lease(Kind::DisplayPage, digest)
        })
        .await?;
    let cache = app.display_cache.clone();
    let page = tokio::task::spawn_blocking(move || cache.load(&lease))
        .await
        .context("read display page")??;
    Ok((
        [(
            header::CACHE_CONTROL,
            "private, max-age=31536000, immutable",
        )],
        Json(page.as_ref()),
    )
        .into_response())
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
    let cas = Cas::new(root.path());
    let leases = write_pages(&cas, &cut.sealed_pages)?;
    let digest = &cut.sealed_pages[0].digest_sha256;
    let (mut page, _) = read_page(&leases[0])?;
    assert_eq!(page.items.len(), 64);
    page.items.pop();
    fs::write(
        root.path().join(format!("cas/display_pages/{digest}.json")),
        serde_json::to_vec(&page)?,
    )?;
    assert!(read_page(&leases[0]).is_err());
    Ok(())
}

#[test]
fn long_user_input_stays_inside_the_sdk_inline_limit_without_loss() {
    let text = "界".repeat(FIELD_CHARS + 1);
    let mut events = Vec::new();
    append_user(&mut events, "run", &UserInput::from(text.clone()), 0);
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
