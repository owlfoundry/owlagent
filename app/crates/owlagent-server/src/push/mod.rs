//! Bounded, best-effort delivery to opted-in Web Push endpoints.
mod crypto;
use crate::{
    http::{ApiResult, Shared, fail, require},
    schedules::timestamp,
    threads,
};
use anyhow::Result;
use axum::{
    Json, Router,
    extract::{Path, State},
    http::StatusCode as Code,
    routing::{delete, get, post, put},
};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD as B64};
use owlagent_protocol::automation::{PushConfiguration, PushSubscriptionId, PushSubscriptionInput};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};
use std::{
    collections::{HashSet, VecDeque},
    path::Path as FsPath,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    sync::{Semaphore, mpsc},
    task::JoinSet,
};
use url::Url;

#[derive(Clone, Copy)]
pub(crate) enum Kind {
    Human,
    Inbox,
    Bot,
    Run,
    Test,
}
#[derive(Clone)]
pub(crate) struct Event {
    kind: Kind,
    key: String,
    path: String,
    only: Option<String>,
    only_browser_id: Option<String>,
}
impl Event {
    pub(crate) fn inbox(key: &str) -> Self {
        Self {
            kind: Kind::Inbox,
            key: format!("inbox:{key}"),
            path: "/inbox".into(),
            only: None,
            only_browser_id: None,
        }
    }
    pub(crate) fn bot(run: &str) -> Self {
        Self {
            kind: Kind::Bot,
            key: format!("bot:{run}"),
            path: "/bot".into(),
            only: None,
            only_browser_id: None,
        }
    }
    pub(crate) fn run(thread: &str, run: &str) -> Self {
        Self::for_run(thread, Kind::Run, format!("run:{run}"))
    }
    pub(crate) fn human(thread: &str, run: &str, prompt: &str) -> Self {
        Self::for_run(thread, Kind::Human, format!("human:{run}:{prompt}"))
    }
    fn for_run(thread: &str, kind: Kind, key: String) -> Self {
        let path = if thread == crate::bot::ID {
            "/bot".into()
        } else {
            format!("/threads/{thread}")
        };
        Self {
            kind,
            key,
            path,
            only: None,
            only_browser_id: None,
        }
    }
    fn payload(&self, locale: &str) -> Value {
        let (en, zh) = match self.kind {
            Kind::Human => ("A run needs your input", "运行需要你提供输入"),
            Kind::Inbox => ("New inbox item", "收到新收件箱条目"),
            Kind::Bot => ("New assistant message", "收到助手新消息"),
            Kind::Run => ("A run has finished", "运行已结束"),
            Kind::Test => ("Notifications are working", "通知功能正常"),
        };
        json!({"title":"OwlAgent","body":if locale=="zh-CN" {zh}else{en},"path":self.path,"tag":self.key})
    }
}

pub(crate) struct Sender {
    events: mpsc::Sender<Event>,
    key: Mutex<Option<Arc<crypto::Vapid>>>,
    keys: Mutex<(HashSet<String>, VecDeque<String>)>,
}
impl Sender {
    pub(crate) fn new() -> (Self, mpsc::Receiver<Event>) {
        let (events, rx) = mpsc::channel(128);
        (
            Self {
                events,
                key: Mutex::default(),
                keys: Mutex::default(),
            },
            rx,
        )
    }
    pub(crate) fn offer(&self, event: Event) -> bool {
        let mut keys = self.keys.lock().unwrap();
        if keys.0.contains(&event.key) {
            return true;
        }
        let key = event.key.clone();
        if self.events.try_send(event).is_err() {
            return false;
        }
        keys.0.insert(key.clone());
        keys.1.push_back(key);
        if keys.1.len() > 1024
            && let Some(old) = keys.1.pop_front()
        {
            keys.0.remove(&old);
        }
        true
    }
    fn key(&self, root: &FsPath) -> Result<Arc<crypto::Vapid>> {
        let mut key = self.key.lock().unwrap();
        if let Some(key) = key.as_ref() {
            return Ok(key.clone());
        }
        let value = Arc::new(crypto::Vapid::load(root)?);
        *key = Some(value.clone());
        Ok(value)
    }
}

fn endpoint(raw: &str) -> Result<Url> {
    require(raw.len() <= 2048, Code::UNPROCESSABLE_ENTITY)?;
    let url = Url::parse(raw).map_err(|_| fail(Code::UNPROCESSABLE_ENTITY))?;
    let host = url.host_str().unwrap_or_default();
    let exact = matches!(
        host,
        "fcm.googleapis.com" | "updates.push.services.mozilla.com"
    );
    let subdomain = [
        ".push.googleapis.com",
        ".push.apple.com",
        ".push.services.mozilla.com",
        ".notify.windows.com",
    ]
    .iter()
    .any(|suffix| {
        host.strip_suffix(suffix).is_some_and(|prefix| {
            !prefix.is_empty() && prefix.split('.').all(|label| !label.is_empty())
        })
    });
    require(
        url.scheme() == "https"
            && url.port_or_known_default() == Some(443)
            && url.username().is_empty()
            && url.password().is_none()
            && url.fragment().is_none()
            && (exact || subdomain),
        Code::UNPROCESSABLE_ENTITY,
    )?;
    Ok(url)
}

struct Subscription {
    id: String,
    endpoint: String,
    p256dh: String,
    auth: String,
    locale: String,
}
fn subscribers(db: &Connection, event: &Event) -> Result<Vec<Subscription>> {
    let scope = match event.kind {
        Kind::Inbox => "inbox",
        Kind::Bot => "bot",
        _ => "all",
    };
    Ok(db.prepare("SELECT subscription_id,endpoint,p256dh,auth,locale FROM push_subscriptions WHERE
        (?1 IS NULL OR subscription_id=?1) AND (?1 IS NOT NULL OR scope IN ('all',?2)) AND (?3 IS NULL OR browser_id=?3) ORDER BY subscription_id")?
        .query_map(params![event.only,scope,event.only_browser_id],|r|Ok(Subscription {id:r.get(0)?,endpoint:r.get(1)?,p256dh:r.get(2)?,auth:r.get(3)?,locale:r.get(4)?}))?
        .collect::<rusqlite::Result<_>>()?)
}

pub(crate) fn human_eligible(db: &Connection, thread: &str) -> Result<bool> {
    Ok(db.query_row(
        "SELECT EXISTS(SELECT 1 FROM threads WHERE thread_id=? AND archived=0
                 AND (kind='bot' OR (kind='root' AND role!='worker' AND memory_scope IS NULL)))",
        [thread],
        |r| r.get(0),
    )?)
}

fn prune(db: &Connection, id: &str, auth: &str) -> Result<()> {
    db.execute(
        "DELETE FROM push_subscriptions WHERE subscription_id=?1 AND auth=?2",
        params![id, auth],
    )?;
    Ok(())
}

async fn deliver(
    app: Shared,
    http: reqwest::Client,
    sub: Subscription,
    event: Event,
    key: Arc<crypto::Vapid>,
    subject: String,
) -> Result<()> {
    let url = endpoint(&sub.endpoint)?;
    let authorization =
        key.authorization(&url.origin().ascii_serialization(), &subject, timestamp())?;
    let bytes = crypto::encrypt(
        &B64.decode(&sub.p256dh)?,
        &B64.decode(&sub.auth)?,
        &serde_json::to_vec(&event.payload(&sub.locale))?,
    )?;
    for attempt in 0..=1 {
        let result = tokio::select! {
            ()=app.stop.cancelled()=>return Ok(()),
            result=http.post(url.clone()).header("Authorization",&authorization).header("Content-Encoding","aes128gcm")
                .header("Content-Type","application/octet-stream").header("TTL","3600").body(bytes.clone()).send()=>result,
        };
        match result {
            Ok(r) if matches!(r.status().as_u16(), 404 | 410) => {
                return app.db.write(move |db| prune(db, &sub.id, &sub.auth)).await;
            }
            Ok(r) if r.status().is_server_error() || r.status().as_u16() == 429 => {}
            Err(_) => {}
            Ok(_) => return Ok(()),
        }
        if attempt == 0 {
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    }
    Ok(())
}

pub(crate) async fn drive(app: Shared, mut rx: mpsc::Receiver<Event>) -> Result<()> {
    let http = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(10))
        .build()?;
    let workers = Arc::new(Semaphore::new(4));
    let mut deliveries = JoinSet::new();
    loop {
        let event = tokio::select! {
            ()=app.stop.cancelled()=>break,
            Some(_)=deliveries.join_next(), if !deliveries.is_empty()=>continue,
            next=rx.recv()=>if let Some(next)=next{next}else{break},
        };
        let query = event.clone();
        let subs = app.db.read(move |db| subscribers(db, &query)).await?;
        if subs.is_empty() {
            continue;
        }
        let Ok(key) = app.push.key(&app.root) else {
            continue;
        };
        let subject = app
            .config
            .borrow()
            .origins
            .iter()
            .find(|url| url.scheme() == "https")
            .map_or_else(
                || "mailto:webpush@localhost".into(),
                |url| url.origin().ascii_serialization(),
            );
        for sub in subs {
            let permit = tokio::select! {
                ()=app.stop.cancelled()=>break,
                permit=workers.clone().acquire_owned()=>permit?,
            };
            let (state, http, event, key, subject) = (
                app.clone(),
                http.clone(),
                event.clone(),
                key.clone(),
                subject.clone(),
            );
            deliveries.spawn(async move {
                let _permit = permit;
                let _ = deliver(state, http, sub, event, key, subject).await;
            });
            while deliveries.try_join_next().is_some() {}
        }
    }
    deliveries.shutdown().await;
    Ok(())
}

pub(crate) fn expire(db: &Connection, now: i64) -> Result<()> {
    db.execute(
        "DELETE FROM push_subscriptions WHERE updated_at<?1",
        [now - 90 * 86_400],
    )?;
    Ok(())
}

pub(crate) fn routes() -> Router<Shared> {
    Router::new()
        .route("/push/configuration", get(configuration))
        .route("/push/subscription", put(subscribe))
        .route("/push/subscriptions/{id}", delete(unsubscribe))
        .route("/push/subscriptions/{id}/activity", post(activity))
        .route("/push/subscriptions/{id}/test", post(test))
}
async fn configuration(State(app): State<Shared>) -> ApiResult<Json<PushConfiguration>> {
    let key = tokio::task::spawn_blocking(move || app.push.key(&app.root))
        .await
        .map_err(anyhow::Error::from)??;
    Ok(Json(PushConfiguration {
        public_key: key.public(),
    }))
}
async fn subscribe(
    State(app): State<Shared>,
    Json(input): Json<PushSubscriptionInput>,
) -> ApiResult<Json<PushSubscriptionId>> {
    require(
        (1..=128).contains(&input.browser_id.len())
            && input.p256dh.len() <= 90
            && input.auth.len() <= 24,
        Code::UNPROCESSABLE_ENTITY,
    )?;
    let url = endpoint(&input.endpoint)?;
    let user = B64
        .decode(&input.p256dh)
        .map_err(|_| fail(Code::UNPROCESSABLE_ENTITY))?;
    let auth = B64
        .decode(&input.auth)
        .map_err(|_| fail(Code::UNPROCESSABLE_ENTITY))?;
    crypto::validate(&user, &auth).map_err(|_| fail(Code::UNPROCESSABLE_ENTITY))?;
    Ok(Json(app.db.write(move|db|{
        expire(db,timestamp())?;
        let count:u32=db.query_row("SELECT count(*) FROM push_subscriptions WHERE endpoint!=?1",[url.as_str()],|r|r.get(0))?;
        require(count<128,Code::CONFLICT)?;
        let subscription_id=db.query_row("INSERT INTO push_subscriptions(subscription_id,browser_id,endpoint,p256dh,auth,scope,locale,last_active_at,updated_at)
            VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?8) ON CONFLICT(endpoint) DO UPDATE SET browser_id=excluded.browser_id,p256dh=excluded.p256dh,
            auth=excluded.auth,scope=excluded.scope,locale=excluded.locale,last_active_at=excluded.last_active_at,updated_at=excluded.updated_at RETURNING subscription_id",
            params![threads::new_id("push"),input.browser_id,url.as_str(),input.p256dh,input.auth,input.scope.as_str(),input.locale.as_str(),timestamp()],|r|r.get(0))?;
        Ok(PushSubscriptionId{subscription_id})
    }).await?))
}
async fn unsubscribe(State(app): State<Shared>, Path(id): Path<String>) -> ApiResult<Code> {
    app.db
        .write(move |db| {
            db.execute(
                "DELETE FROM push_subscriptions WHERE subscription_id=?1",
                [id],
            )?;
            Ok(())
        })
        .await?;
    Ok(Code::NO_CONTENT)
}
async fn activity(State(app): State<Shared>, Path(id): Path<String>) -> ApiResult<Code> {
    app.db.write(move|db|require(db.execute("UPDATE push_subscriptions SET last_active_at=?2,updated_at=?2 WHERE subscription_id=?1",params![id,timestamp()])?==1,Code::NOT_FOUND)).await?;
    Ok(Code::NO_CONTENT)
}
async fn test(State(app): State<Shared>, Path(id): Path<String>) -> ApiResult<Code> {
    let check = id.clone();
    let browser = app
        .db
        .read(move |db| {
            db.query_row(
                "SELECT browser_id FROM push_subscriptions WHERE subscription_id=?1",
                [check],
                |r| r.get::<_, String>(0),
            )
            .optional()?
            .ok_or_else(|| fail(Code::NOT_FOUND))
        })
        .await?;
    require(
        app.push.offer(Event {
            kind: Kind::Test,
            key: threads::new_id("test"),
            path: "/".into(),
            only: Some(id),
            only_browser_id: Some(browser),
        }),
        Code::SERVICE_UNAVAILABLE,
    )?;
    Ok(Code::ACCEPTED)
}

#[test]
fn endpoint_allowlist_matches_exact_hosts_and_subdomain_boundaries() {
    for url in [
        "https://fcm.googleapis.com/push",
        "https://web.push.apple.com:443/x",
        "https://updates.push.services.mozilla.com/foo",
        "https://x.notify.windows.com/w",
    ] {
        assert!(endpoint(url).is_ok(), "{url}");
    }
    for url in [
        "https://127.0.0.1/",
        "https://x.push.apple.com.evil.test/",
        "https://push.apple.com/",
        "https://x.push.apple.com:444/",
        "http://fcm.googleapis.com/",
        "https://a@fcm.googleapis.com/",
        "https://fcm.googleapis.com/#fragment",
    ] {
        assert!(endpoint(url).is_err(), "{url}");
    }
}

#[test]
fn gone_cleanup_is_auth_fenced_and_activity_does_not_gate_delivery() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut db = Connection::open(dir.path().join("state.db"))?;
    crate::migrations::apply(&mut db)?;
    db.execute("INSERT INTO push_subscriptions VALUES('id','browser','https://fcm.googleapis.com','key','rotated','all','en',0,0)",[])?;
    prune(&db, "id", "prior")?;
    assert_eq!(subscribers(&db, &Event::inbox("item"))?.len(), 1);
    prune(&db, "id", "rotated")?;
    assert!(subscribers(&db, &Event::inbox("item"))?.is_empty());
    Ok(())
}

#[test]
fn input_push_deduplicates_each_prompt_not_the_whole_run() {
    let (sender, mut events) = Sender::new();
    assert!(sender.offer(Event::human("thread", "run", "approval:1")));
    assert!(sender.offer(Event::human("thread", "run", "approval:1")));
    assert!(sender.offer(Event::human("thread", "run", "approval:2")));
    assert!(sender.offer(Event::human("thread", "run", "question:third")));
    assert!(sender.offer(Event::run("thread", "run")));
    for key in [
        "human:run:approval:1",
        "human:run:approval:2",
        "human:run:question:third",
        "run:run",
    ] {
        assert_eq!(events.try_recv().unwrap().key, key);
    }
    assert!(events.try_recv().is_err());
}
