//! Page presence is ephemeral and separate from draft editor presence.
use crate::{
    http::{ApiResult, Shared, fail, require},
    sharing::{self, GuestSession},
    threads,
};
use anyhow::Result;
use axum::{
    Router,
    extract::{
        State,
        ws::{Message, WebSocket, WebSocketUpgrade},
    },
    http::{HeaderMap, StatusCode as Code},
    response::Response,
    routing::get,
};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::{collections::HashMap, sync::Mutex, time::Duration};
use tokio::{
    sync::watch,
    time::{Instant, timeout, timeout_at},
};

const TTL: Duration = Duration::from_secs(30);

#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum Page {
    Workbench,
    Thread { id: String },
    Project { id: String },
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Update {
    name: String,
    color: String,
    foreground: bool,
    page: Option<Page>,
}

#[derive(Clone, Serialize)]
struct Participant {
    #[serde(rename = "participant_id")]
    id: String,
    name: String,
    color: String,
    foreground: bool,
    page: Page,
}

pub(crate) struct Directory {
    rows: Mutex<HashMap<String, (Participant, Instant)>>,
    changed: watch::Sender<u64>,
}

impl Default for Directory {
    fn default() -> Self {
        Self {
            rows: Mutex::default(),
            changed: watch::channel(0).0,
        }
    }
}

impl Directory {
    pub(crate) fn count(&self) -> usize {
        let now = Instant::now();
        self.rows
            .lock()
            .unwrap()
            .values()
            .filter(|(_, deadline)| *deadline > now)
            .count()
    }

    fn upsert(&self, id: &str, data: Option<Participant>) -> Result<()> {
        let mut rows = self.rows.lock().unwrap();
        rows.retain(|_, (_, deadline)| *deadline > Instant::now());
        if let Some(data) = data {
            require(
                rows.len() < 256 || rows.contains_key(id),
                Code::TOO_MANY_REQUESTS,
            )?;
            rows.insert(id.to_owned(), (data, Instant::now() + TTL));
        } else {
            rows.remove(id);
        }
        self.changed
            .send_modify(|generation| *generation = generation.wrapping_add(1));
        Ok(())
    }

    fn snapshot(&self) -> Vec<Participant> {
        let mut items: Vec<_> = self
            .rows
            .lock()
            .unwrap()
            .values()
            .filter(|(_, deadline)| *deadline > Instant::now())
            .map(|(value, _)| value.clone())
            .collect();
        items.sort_unstable_by(|a, b| a.id.cmp(&b.id));
        items
    }
}

pub(crate) fn owner_routes() -> Router<Shared> {
    Router::new().route("/ws/presence", get(owner))
}

async fn owner(
    State(app): State<Shared>,
    headers: HeaderMap,
    ws: WebSocketUpgrade,
) -> ApiResult<Response> {
    Ok(ws
        .max_message_size(4096)
        .on_upgrade(move |ws| run(app, ws, None, headers)))
}

pub(crate) async fn guest_socket(
    app: Shared,
    id: String,
    ws: WebSocketUpgrade,
    guest: GuestSession,
) -> ApiResult<Response> {
    sharing::authorized(&app, &guest, &id, false).await?;
    Ok(ws
        .max_message_size(4096)
        .on_upgrade(move |ws| run(app, ws, Some((guest, id)), HeaderMap::new())))
}

async fn run(
    app: Shared,
    mut ws: WebSocket,
    guest: Option<(GuestSession, String)>,
    owner: HeaderMap,
) {
    let _task = app.tasks.token();
    let id = threads::new_id("presence");
    let _ = session(&app, &mut ws, guest.as_ref(), &owner, &id).await;
    let _ = app.hub.presence.upsert(&id, None);
}

async fn session(
    app: &Shared,
    ws: &mut WebSocket,
    guest: Option<&(GuestSession, String)>,
    owner: &HeaderMap,
    id: &str,
) -> Result<()> {
    let directory = &app.hub.presence;
    let mut changed = directory.changed.subscribe();
    let mut authority = app.hub.guest_authority();
    let mut config = app.config.clone();
    let mut timer = tokio::time::interval(sharing::LEASE);
    let mut page = guest.map(|(_, root)| Page::Thread { id: root.clone() });
    let mut send = true;
    loop {
        if send {
            let entries = directory.snapshot();
            let peers = entries
                .iter()
                .filter(|p| page.as_ref() == Some(&p.page) && p.foreground)
                .collect::<Vec<_>>();
            let frame = if guest.is_some() {
                json!({"op":"presence","participant_id":id,"same_page":peers})
            } else {
                json!({"op":"presence","participant_id":id,"same_page":peers,"directory":entries})
            };
            let message = Message::Text(frame.to_string().into());
            if let Some((guest, root)) = guest {
                sharing::guest_send(app, guest, root, false, ws, message).await?;
            } else {
                require(app.auth.owner_socket(owner), Code::UNAUTHORIZED)?;
                timeout(sharing::LEASE, ws.send(message)).await??;
            }
            send = false;
        }
        tokio::select! {
            biased;
            () = app.stop.cancelled() => break,
            _ = authority.changed(), if guest.is_some() => send = true,
            _ = config.changed(), if guest.is_some() => send = true,
            _ = timer.tick() => send = true,
            _ = changed.changed() => send = true,
            message = ws.recv() => match message {
                Some(Ok(Message::Text(text))) => {
                    let update: Update = serde_json::from_str(&text)?;
                    require(update.name.chars().count() <= 80 && update.color.len() == 7 && update.color.starts_with('#')
                        && update.color[1..].bytes().all(|b| b.is_ascii_hexdigit()), Code::BAD_REQUEST)?;
                    if let Some((guest, root)) = guest {
                        timeout_at(Instant::now() + sharing::LEASE, sharing::authorized(app, guest, root, false)).await??;
                        require(update.page.is_none() || update.page == page, Code::FORBIDDEN)?;
                    } else {
                        require(app.auth.owner_socket(owner), Code::UNAUTHORIZED)?;
                        page.clone_from(&update.page);
                        if let Some(Page::Project { id }) = &page {
                            require(app.config.borrow().resolved.root.projects.contains_key(id), Code::NOT_FOUND)?;
                        }
                        if let Some(Page::Thread { id }) = &page {
                            let id = id.clone();
                            app.db.read(move |db| threads::require_composer(db, &id)).await?;
                        }
                    }
                    let name = update.name.chars().filter(|c| !c.is_control() && !matches!(*c, '\u{202a}'..='\u{202e}' | '\u{2066}'..='\u{2069}')).collect();
                    directory.upsert(id, page.clone().map(|page| Participant { id: id.to_owned(), name, color: update.color, foreground: update.foreground, page }))?;
                }
                None | Some(Ok(Message::Close(_)) | Err(_)) => break,
                Some(_) => return Err(fail(Code::BAD_REQUEST)),
            },
        }
    }
    Ok(())
}
