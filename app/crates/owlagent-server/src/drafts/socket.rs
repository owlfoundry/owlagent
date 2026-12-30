use super::{
    Event, Publication, Row, create, document, ensure_scope, read, save_content, save_options,
};
use crate::{
    http::{ApiError, ApiResult, Shared, fail, require},
    threads::new_id,
};
use anyhow::{Context, Result};
use axum::{
    extract::{
        Path, State,
        ws::{Message, WebSocket, WebSocketUpgrade},
    },
    http::{HeaderMap, StatusCode as Code},
    response::Response,
};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use owlagent_protocol::draft::{self, DraftCommand, DraftFrame, EditorPresence};
use serde_json::json;
use std::{sync::Arc, time::Duration};
use tokio::{
    sync::broadcast,
    time::{Instant, sleep_until, timeout},
};
use yrs::{
    ReadTxn, StickyIndex, Transact,
    sync::{Message as Sync, SyncMessage},
    updates::{
        decoder::{Decode, Decoder, DecoderV1},
        encoder::Encode,
    },
};

const NETWORK_BUDGET: Duration = Duration::from_secs(5);
const PRESENCE_TTL: Duration = Duration::from_secs(30);

#[derive(Clone)]
pub(crate) enum Access {
    Owner(HeaderMap),
    Guest(crate::sharing::GuestSession),
}

impl Access {
    fn is_guest(&self) -> bool {
        matches!(self, Self::Guest(_))
    }
    fn verify(&self, db: &rusqlite::Connection, app: &Shared, scope: &str) -> Result<()> {
        match self {
            Self::Owner(headers) => {
                require(app.auth.owner_socket(headers), Code::UNAUTHORIZED)?;
                ensure_scope(db, app, scope)
            }
            Self::Guest(guest) => {
                let root = scope
                    .strip_prefix("thread:")
                    .ok_or_else(|| fail(Code::FORBIDDEN))?;
                guest.thread(db, app, root, true, true).map(|_| ())
            }
        }
    }
}

pub(super) async fn upgrade(
    State(app): State<Shared>,
    Path(scope): Path<String>,
    headers: HeaderMap,
    ws: WebSocketUpgrade,
) -> ApiResult<Response> {
    open(app, scope, ws, Access::Owner(headers)).await
}

pub(crate) async fn open(
    app: Shared,
    scope: String,
    ws: WebSocketUpgrade,
    access: Access,
) -> ApiResult<Response> {
    let joining = app.clone();
    let scope_key = scope.clone();
    let authorize = access.clone();
    let (row, feed, receiver) = app
        .db
        .write(move |tx| {
            authorize.verify(tx, &joining, &scope_key)?;
            let row = read(tx, &scope_key)?.map_or_else(
                || create(tx, &scope_key, scope_key.strip_prefix("thread:")),
                Ok,
            )?;
            let feed = joining.hub.drafts.attach(&row.id);
            let receiver = feed.subscribe();
            let sampled = read(tx, &scope_key)?.context("draft missing from join transaction")?;
            Ok((sampled, feed, receiver))
        })
        .await?;
    Ok(ws
        .max_message_size(draft::MAX_BYTES + 16)
        .on_upgrade(move |mut ws| async move {
            let _task = app.tasks.token();
            let participant = new_id("editor");
            let _ = session(&app, &scope, &mut ws, row, &participant, &access, receiver).await;
            let _ = feed.send(Arc::new(Event::Frame(DraftFrame::Presence {
                participant_id: participant,
                editor: None,
            })));
            let _ = timeout(NETWORK_BUDGET, ws.send(Message::Close(None))).await;
        }))
}

struct Delivery<'a> {
    app: &'a Shared,
    scope: &'a str,
    access: &'a Access,
}

impl Delivery<'_> {
    async fn send(&self, ws: &mut WebSocket, message: Message) -> Result<()> {
        match self.access {
            Access::Guest(guest) => {
                crate::sharing::guest_send(
                    self.app,
                    guest,
                    self.scope
                        .strip_prefix("thread:")
                        .ok_or_else(|| fail(Code::FORBIDDEN))?,
                    true,
                    ws,
                    message,
                )
                .await
            }
            Access::Owner(headers) => {
                require(self.app.auth.owner_socket(headers), Code::UNAUTHORIZED)?;
                timeout(NETWORK_BUDGET, ws.send(message)).await??;
                Ok(())
            }
        }
    }

    async fn frame(&self, ws: &mut WebSocket, message: DraftFrame) -> Result<()> {
        self.send(ws, Message::Text(serde_json::to_string(&message)?.into()))
            .await
    }

    async fn binary(
        &self,
        ws: &mut WebSocket,
        kind: u8,
        seq: u32,
        message: SyncMessage,
    ) -> Result<()> {
        self.send(
            ws,
            Message::Binary(draft::pack(kind, seq, &Sync::Sync(message).encode_v1()).into()),
        )
        .await
    }
}

fn decode(bytes: &[u8]) -> Result<SyncMessage> {
    let mut decoder = DecoderV1::from(bytes);
    let Sync::Sync(message) = Sync::decode(&mut decoder).map_err(|_| fail(Code::BAD_REQUEST))?
    else {
        return Err(fail(Code::BAD_REQUEST));
    };
    require(decoder.read_to_end()?.is_empty(), Code::BAD_REQUEST)?;
    Ok(message)
}

async fn read_current(app: &Shared, access: &Access, scope: &str, id: &str) -> Result<Row> {
    let scope = scope.to_owned();
    let id = id.to_owned();
    let live = app.clone();
    let access = access.clone();
    app.db
        .read(move |db| {
            access.verify(db, &live, &scope)?;
            read(db, &scope)?
                .filter(|r| r.id == id)
                .ok_or_else(|| fail(Code::CONFLICT))
        })
        .await
}

async fn stage(
    app: &Shared,
    access: &Access,
    scope: &str,
    id: &str,
    kind: u8,
    update: Vec<u8>,
) -> Result<()> {
    require(update.len() <= draft::MAX_BYTES, Code::PAYLOAD_TOO_LARGE)?;
    let guard = app.runs.lock_draft(scope).await;
    let row = read_current(app, access, scope, id).await?;
    let original = row.clone();
    let (bytes, delta, content) = tokio::task::spawn_blocking(move || {
        let doc = document::load(kind, original.bytes(kind))?;
        let (delta, content) = if kind == draft::CONTENT {
            (
                document::apply(&doc, &update)?,
                Some(document::content(&doc)?),
            )
        } else {
            (document::external_options(&doc, &update)?, None)
        };
        let bytes = document::full(&doc);
        require(
            bytes.len() + original.bytes(1 - kind).len() <= draft::MAX_BYTES,
            Code::PAYLOAD_TOO_LARGE,
        )?;
        Ok::<_, anyhow::Error>((bytes, delta, content))
    })
    .await??;
    let scope = scope.to_owned();
    let live = app.clone();
    let access = access.clone();
    let hub = app.hub.clone();
    app.db
        .publish(
            move |tx| {
                access.verify(tx, &live, &scope)?;
                let current = read(tx, &scope)?
                    .filter(|r| r.id == row.id)
                    .ok_or_else(|| fail(Code::CONFLICT))?;
                require(
                    current.content == row.content && current.options == row.options,
                    Code::CONFLICT,
                )?;
                let mut out = Publication {
                    id: row.id.clone(),
                    scope,
                    ..Publication::default()
                };
                if delta != super::EMPTY {
                    if let Some(content) = content {
                        save_content(tx, &row, &bytes, &content)?;
                        out.invalidation = row.unsent != content.unsent;
                        out.content = Some(delta);
                    } else {
                        save_options(tx, &row, &bytes)?;
                        out.options = Some(delta);
                    }
                }
                Ok(out)
            },
            move |out| {
                out.publish(&hub);
                drop(guard);
            },
        )
        .await?;
    Ok(())
}

fn sanitize(mut editor: EditorPresence) -> Result<EditorPresence> {
    require(
        editor.name.chars().count() <= 80
            && editor.color.len() == 7
            && editor.color.starts_with('#')
            && editor.color[1..].bytes().all(|b| b.is_ascii_hexdigit()),
        Code::BAD_REQUEST,
    )?;
    editor.name.retain(|ch| {
        !ch.is_control() && !matches!(ch, '\u{202a}'..='\u{202e}' | '\u{2066}'..='\u{2069}')
    });
    for field in [&editor.anchor, &editor.head].into_iter().flatten() {
        require(
            field.len() <= 1024
                && STANDARD
                    .decode(field)
                    .is_ok_and(|bytes| StickyIndex::decode_v1(&bytes).is_ok()),
            Code::BAD_REQUEST,
        )?;
    }
    Ok(editor)
}

#[expect(
    clippy::too_many_lines,
    reason = "one socket owns one authorized incarnation and feed"
)]
async fn session(
    app: &Shared,
    scope: &str,
    ws: &mut WebSocket,
    row: Row,
    participant: &str,
    access: &Access,
    mut receiver: broadcast::Receiver<Arc<Event>>,
) -> Result<()> {
    let delivery = Delivery { app, scope, access };
    let docs = if access.is_guest() {
        vec![draft::CONTENT]
    } else {
        vec![draft::CONTENT, draft::OPTIONS]
    };
    let prediction = if access.is_guest() {
        Some(json!(
            document::options(&document::load(draft::OPTIONS, &row.options)?)?.1
        ))
    } else {
        None
    };
    delivery
        .frame(
            ws,
            DraftFrame::Hello {
                draft_id: row.id.clone(),
                participant_id: participant.to_owned(),
                docs: docs.clone(),
                prediction,
            },
        )
        .await?;
    for kind in &docs {
        let doc = document::load(*kind, row.bytes(*kind))?;
        delivery
            .binary(
                ws,
                *kind,
                0,
                SyncMessage::SyncStep1(doc.transact().state_vector()),
            )
            .await?;
    }
    let mut editor_deadline = None;
    let mut revalidate = tokio::time::interval(NETWORK_BUDGET);
    let mut authority = app.hub.guest_authority();
    let mut config = app.config.clone();
    loop {
        tokio::select! {
            biased;
            () = app.stop.cancelled() => break,
            () = async { if let Some(deadline) = editor_deadline { sleep_until(deadline).await; } }, if editor_deadline.is_some() => {
                editor_deadline = None;
                app.hub.drafts.emit(&row.id, Event::Frame(DraftFrame::Presence { participant_id: participant.to_owned(), editor: None }));
            }
            event = receiver.recv() => {
                match event?.as_ref() {
                    Event::Update(kind, update) if docs.contains(kind) => {
                        delivery.binary(ws, *kind, 0, SyncMessage::Update(update.clone())).await?;
                    }
                    Event::Frame(message @ DraftFrame::Promoted { .. }) => {
                        delivery.frame(ws, message.clone()).await?;
                        break;
                    }
                    Event::Frame(message @ DraftFrame::PredictionChanged { .. }) if access.is_guest() => delivery.frame(ws, message.clone()).await?,
                    Event::Frame(message @ DraftFrame::Presence { participant_id, .. }) if participant_id != participant => delivery.frame(ws, message.clone()).await?,
                    Event::Discard => break,
                    _ => (),
                }
            }
            _ = authority.changed(), if access.is_guest() => { timeout(NETWORK_BUDGET, read_current(app, access, scope, &row.id)).await??; }
            _ = config.changed(), if access.is_guest() => { timeout(NETWORK_BUDGET, read_current(app, access, scope, &row.id)).await??; }
            _ = revalidate.tick() => { timeout(NETWORK_BUDGET, read_current(app, access, scope, &row.id)).await??; }
            incoming = ws.recv() => {
                let Some(message) = incoming else { break; };
                match message? {
                    Message::Binary(bytes) => {
                        let (kind, seq, sync) = draft::unpack(&bytes).ok_or_else(|| fail(Code::BAD_REQUEST))?;
                        let result: Result<Option<Vec<u8>>> = async {
                            require(docs.contains(&kind), Code::FORBIDDEN)?;
                            match decode(sync)? {
                                SyncMessage::SyncStep1(vector) => {
                                    let current = read_current(app, access, scope, &row.id).await?;
                                    let doc = document::load(kind, current.bytes(kind))?;
                                    Ok(Some(doc.transact().encode_diff_v1(&vector)))
                                }
                                SyncMessage::SyncStep2(update) | SyncMessage::Update(update) => {
                                    stage(app, access, scope, &row.id, kind, update).await?;
                                    Ok(None)
                                }
                            }
                        }.await;
                        // Once committed, a delivery failure ends the session, not the update.
                        // Reconnecting peers reconcile committed bytes by state vector.
                        match result {
                            Ok(Some(diff)) => delivery.binary(ws, kind, seq, SyncMessage::SyncStep2(diff)).await?,
                            Ok(None) => delivery.frame(ws, DraftFrame::Ack { draft_id: row.id.clone(), seq }).await?,
                            Err(err) => {
                                let status = ApiError::from(err).0;
                                let code = match status {
                                    Code::FORBIDDEN => "forbidden",
                                    Code::CONFLICT => "conflict",
                                    Code::PAYLOAD_TOO_LARGE => "limit",
                                    Code::BAD_REQUEST | Code::UNPROCESSABLE_ENTITY | Code::NOT_FOUND => "invalid_update",
                                    _ => "unavailable",
                                };
                                delivery.frame(ws, DraftFrame::Reject { code: code.to_owned(), seq }).await?;
                            }
                        }
                    }
                    Message::Text(text) => {
                        require(text.len() <= 4096, Code::PAYLOAD_TOO_LARGE)?;
                        let DraftCommand::Presence { editor } = serde_json::from_str(&text)?;
                        let editor = editor.map(sanitize).transpose()?;
                        if access.is_guest() { timeout(NETWORK_BUDGET, read_current(app, access, scope, &row.id)).await??; }
                        editor_deadline = editor.as_ref().map(|_| Instant::now() + PRESENCE_TTL);
                        app.hub.drafts.emit(&row.id, Event::Frame(DraftFrame::Presence { participant_id: participant.to_owned(), editor }));
                    }
                    Message::Close(_) => break,
                    _ => (),
                }
            }
        }
    }
    Ok(())
}
