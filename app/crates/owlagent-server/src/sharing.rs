//! Grant authority and scoped cookie sessions. Guest APIs never enter the owner router.
pub(crate) mod project;
mod routes;
pub(crate) use routes::{LEASE, authorized, guest_routes, guest_send};

use crate::{
    http::{ApiResult, Shared, fail, require},
    threads,
};
use anyhow::Result;
use axum::{
    Json, Router,
    extract::{Path, Query, State},
    http::StatusCode as Code,
    routing::{get, patch},
};
use owlagent_protocol::sharing::{
    CreateShare, EditShare, ShareCreated, ShareGrant, SharePermission, ShareScope,
};
use rusqlite::{Connection, OptionalExtension, Row, params};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::{
    collections::VecDeque,
    sync::Mutex,
    time::{Duration, Instant},
};
use time::{OffsetDateTime, format_description::well_known::Rfc3339};

// Root Threads (including workers) use the exact same grant scope for
// activation invalidation and auxiliary admission. Async children cannot predict.
const PROMPT_TARGET: &str = "((g.scope='project' AND g.target_id=c.project_id)
    OR (g.scope='thread' AND (g.target_id=t.thread_id OR (g.target_id=t.coordinator_thread_id
        AND EXISTS(SELECT 1 FROM threads owner WHERE owner.thread_id=g.target_id AND owner.role='coordinator')))))";

pub(crate) fn has_prompt_share(db: &Connection, thread: &str) -> Result<bool> {
    Ok(db.query_row(&format!("SELECT EXISTS(SELECT 1 FROM ordinary_visible_roots t JOIN thread_configs c USING(thread_id)
        JOIN share_grants g ON {PROMPT_TARGET} WHERE t.thread_id=? AND g.permission='prompt' AND {ACTIVE})"),
        params![thread,timestamp()],|r|r.get(0))?)
}

const ACTIVE: &str = "revoked_at IS NULL AND (expires_at IS NULL OR expires_at > ?)";
const FIELDS: &str = "share_id,scope,target_id,permission,created_at,expires_at,revoked_at";
const SESSION_TTL: Duration = Duration::from_hours(168);
type DigestBytes = [u8; 32];

#[derive(Clone)]
pub(crate) struct GuestSession {
    pub(crate) share_id: String,
    digest: DigestBytes,
}

#[derive(Default)]
pub(crate) struct GuestSessions(Mutex<VecDeque<(GuestSession, Instant)>>);

impl GuestSessions {
    // Used only to distinguish forbidden guest credentials from anonymous callers.
    pub(crate) fn authenticates(&self, headers: &axum::http::HeaderMap) -> bool {
        let Some(cookie) = routes::guest_cookie(headers) else {
            return false;
        };
        let digest: DigestBytes = Sha256::digest(cookie).into();
        self.0
            .lock()
            .unwrap()
            .iter()
            .any(|(session, created)| session.digest == digest && created.elapsed() < SESSION_TTL)
    }

    pub(crate) fn session(&self, headers: &axum::http::HeaderMap) -> Option<GuestSession> {
        let digest: DigestBytes = Sha256::digest(routes::guest_cookie(headers)?).into();
        self.0
            .lock()
            .unwrap()
            .iter()
            .find_map(|(session, created)| {
                (session.digest == digest && created.elapsed() < SESSION_TTL)
                    .then(|| session.clone())
            })
    }

    fn insert(&self, session: GuestSession) {
        let mut sessions = self.0.lock().unwrap();
        if sessions.len() >= 128 {
            sessions.pop_front();
        }
        sessions.push_back((session, Instant::now()));
    }

    fn contains(&self, session: &GuestSession) -> bool {
        self.0.lock().unwrap().iter().any(|(current, created)| {
            current.share_id == session.share_id
                && current.digest == session.digest
                && created.elapsed() < SESSION_TTL
        })
    }

    fn remove(&self, session: &GuestSession) {
        self.0.lock().unwrap().retain(|(current, _)| {
            current.share_id != session.share_id || current.digest != session.digest
        });
    }
}

impl GuestSession {
    pub(crate) fn from_cookie(share_id: String, cookie: &str) -> Self {
        Self {
            share_id,
            digest: Sha256::digest(cookie).into(),
        }
    }

    pub(crate) fn require_session(&self, app: &Shared) -> Result<()> {
        require(
            app.auth.sharing_enabled() && app.auth.guests.contains(self),
            Code::UNAUTHORIZED,
        )
    }

    pub(crate) fn grant(&self, db: &Connection, app: &Shared, prompt: bool) -> Result<ShareGrant> {
        self.require_session(app)?;
        let grant = available(db, &self.share_id)?;
        ensure_target(db, app, grant.scope, &grant.target_id)?;
        require(
            !prompt || grant.permission == SharePermission::Prompt,
            Code::FORBIDDEN,
        )?;
        Ok(grant)
    }

    pub(crate) fn thread(
        &self,
        db: &Connection,
        app: &Shared,
        id: &str,
        prompt: bool,
        root_only: bool,
    ) -> Result<ShareGrant> {
        let grant = self.grant(db, app, prompt)?;
        require(in_scope(db, &grant, id, root_only)?, Code::FORBIDDEN)?;
        Ok(grant)
    }
}

pub(crate) async fn is_guest_key(app: &Shared, key: &str) -> Result<bool> {
    let digest: DigestBytes = Sha256::digest(key).into();
    app.db
        .read(move |db| {
            Ok(db.query_row(
                "SELECT EXISTS(SELECT 1 FROM share_grants WHERE key_digest=?1)",
                [digest.as_slice()],
                |r| r.get(0),
            )?)
        })
        .await
}

/// Authorization reserved for the single shared dictation route. Other Guest
/// surfaces still require a scoped browser session.
pub(crate) fn dictation_key(
    db: &Connection,
    app: &Shared,
    digest: DigestBytes,
) -> Result<ShareGrant> {
    require(app.auth.sharing_enabled(), Code::UNAUTHORIZED)?;
    let id: String = db
        .query_row(
            "SELECT share_id FROM share_grants WHERE key_digest=?",
            [digest.as_slice()],
            |r| r.get(0),
        )
        .optional()?
        .ok_or_else(|| fail(Code::UNAUTHORIZED))?;
    let grant = available(db, &id)?;
    ensure_target(db, app, grant.scope, &grant.target_id)?;
    require(grant.permission == SharePermission::Prompt, Code::FORBIDDEN)?;
    Ok(grant)
}

fn timestamp() -> i64 {
    OffsetDateTime::now_utc().unix_timestamp()
}

fn date(value: i64) -> rusqlite::Result<String> {
    OffsetDateTime::from_unix_timestamp(value)
        .map_err(|_| rusqlite::Error::InvalidQuery)?
        .format(&Rfc3339)
        .map_err(|_| rusqlite::Error::InvalidQuery)
}

fn row(r: &Row<'_>) -> rusqlite::Result<ShareGrant> {
    Ok(ShareGrant {
        share_id: r.get(0)?,
        scope: match r.get_ref(1)?.as_str()? {
            "thread" => ShareScope::Thread,
            "project" => ShareScope::Project,
            _ => return Err(rusqlite::Error::InvalidQuery),
        },
        target_id: r.get(2)?,
        permission: match r.get_ref(3)?.as_str()? {
            "view" => SharePermission::View,
            "prompt" => SharePermission::Prompt,
            _ => return Err(rusqlite::Error::InvalidQuery),
        },
        created_at: date(r.get(4)?)?,
        expires_at: r.get::<_, Option<i64>>(5)?.map(date).transpose()?,
        revoked_at: r.get::<_, Option<i64>>(6)?.map(date).transpose()?,
    })
}

fn available(db: &Connection, id: &str) -> Result<ShareGrant> {
    db.query_row(
        &format!("SELECT {FIELDS} FROM share_grants WHERE share_id=? AND {ACTIVE}"),
        params![id, timestamp()],
        row,
    )
    .optional()?
    .ok_or_else(|| fail(Code::NOT_FOUND))
}

fn ensure_target(db: &Connection, app: &Shared, scope: ShareScope, target: &str) -> Result<()> {
    let valid = match scope {
        ShareScope::Thread => db.query_row(
            "SELECT EXISTS(SELECT 1 FROM ordinary_visible_roots WHERE thread_id=?)",
            [target],
            |r| r.get(0),
        )?,
        ShareScope::Project => app
            .config
            .borrow()
            .resolved
            .root
            .projects
            .contains_key(target),
    };
    require(valid, Code::NOT_FOUND)
}

pub(crate) fn in_scope(
    db: &Connection,
    grant: &ShareGrant,
    id: &str,
    root_only: bool,
) -> Result<bool> {
    Ok(db.query_row("WITH RECURSIVE chain(id, parent, kind, coordinator) AS (
        SELECT thread_id,parent_thread_id,kind,coordinator_thread_id FROM threads WHERE thread_id=?1 AND memory_scope IS NULL
            AND (kind='root' OR (NOT ?2 AND kind='async_child'))
        UNION
        SELECT t.thread_id,t.parent_thread_id,t.kind,t.coordinator_thread_id FROM threads t
            JOIN chain c ON t.thread_id=c.parent WHERE t.kind IN ('root','async_child')
        ) SELECT EXISTS(SELECT 1 FROM chain c JOIN thread_configs f ON f.thread_id=c.id
        JOIN ordinary_visible_roots visible ON visible.thread_id=c.id
        WHERE (CASE ?3 WHEN 'project' THEN f.project_id=?4 ELSE c.id=?4 OR
            (c.coordinator=?4 AND EXISTS(SELECT 1 FROM ordinary_visible_roots WHERE thread_id=?4 AND role='coordinator')) END))",
        params![id, root_only, grant.scope.as_str(), grant.target_id], |r| r.get(0))?)
}

pub(crate) fn owner_routes() -> Router<Shared> {
    Router::new()
        .route("/shares", get(list).post(create))
        .route("/shares/{share}", patch(edit).delete(revoke))
}

#[derive(Deserialize)]
struct Target {
    scope: ShareScope,
    target_id: String,
}

async fn list(
    State(app): State<Shared>,
    Query(target): Query<Target>,
) -> ApiResult<Json<Vec<ShareGrant>>> {
    require(app.auth.sharing_enabled(), Code::FORBIDDEN)?;
    let check = app.clone();
    Ok(Json(
        app.db
            .read(move |db| {
                ensure_target(db, &check, target.scope, &target.target_id)?;
                let mut query = db.prepare(&format!(
                    "SELECT {FIELDS} FROM share_grants WHERE scope=? AND target_id=? AND {ACTIVE}
            ORDER BY created_at DESC,share_id"
                ))?;
                Ok(query
                    .query_map(
                        params![target.scope.as_str(), target.target_id, timestamp()],
                        row,
                    )?
                    .collect::<rusqlite::Result<_>>()?)
            })
            .await?,
    ))
}

async fn create(
    State(app): State<Shared>,
    Json(input): Json<CreateShare>,
) -> ApiResult<(Code, Json<ShareCreated>)> {
    require(app.auth.sharing_enabled(), Code::FORBIDDEN)?;
    let ttl = input.lifetime_hours.unwrap_or(Some(24));
    require(
        ttl.is_none_or(|ttl| matches!(ttl, 1 | 24 | 168)),
        Code::BAD_REQUEST,
    )?;
    let share_id = threads::new_id("share");
    let key = crate::secret()?;
    let digest: DigestBytes = Sha256::digest(&key).into();
    let check = app.clone();
    let state = app.clone();
    let (grant, _) = app.db.publish(move |tx| {
        ensure_target(tx, &check, input.scope, &input.target_id)?;
        let now = timestamp();
        let expiry = ttl.map(|hours| now + i64::from(hours) * 3600);
        tx.execute("INSERT INTO share_grants(share_id,scope,target_id,permission,key_digest,created_at,expires_at)
            VALUES(?,?,?,?,?,?,?)", params![share_id, input.scope.as_str(), input.target_id, input.permission.as_str(), digest, now, expiry])?;
        let grant = available(tx, &share_id)?;
        let effects = activated_prompt(tx, &grant)?;
        Ok((grant, effects))
    }, move |(_, effects)| publish_prompt_activation(&state, effects)).await?;
    Ok((Code::CREATED, Json(ShareCreated { grant, key })))
}

type PromptActivation = (String, u64, Option<crate::drafts::Publication>);

fn activated_prompt(
    tx: &rusqlite::Transaction<'_>,
    grant: &ShareGrant,
) -> Result<Vec<PromptActivation>> {
    if grant.permission != SharePermission::Prompt {
        return Ok(Vec::new());
    }
    let affected = tx
        .prepare(&format!(
            "UPDATE threads SET prediction_generation=prediction_generation+1
        WHERE thread_id IN (SELECT t.thread_id FROM share_grants g CROSS JOIN ordinary_visible_roots t
            JOIN thread_configs c ON c.thread_id=t.thread_id WHERE g.share_id=? AND {PROMPT_TARGET})
        RETURNING thread_id,prediction_generation"
        ))?
        .query_map([&grant.share_id], |r| {
            Ok((r.get::<_, String>(0)?, r.get(1)?))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    affected
        .into_iter()
        .map(|(thread, generation)| {
            let effect = crate::drafts::clear_prediction(tx, format!("thread:{thread}"))?;
            Ok((thread, generation, effect))
        })
        .collect()
}

fn publish_prompt_activation(app: &Shared, effects: &[PromptActivation]) {
    for (thread, generation, publication) in effects {
        app.auxiliary.cancel_before(thread, *generation);
        if let Some(publication) = publication {
            publication.publish(&app.hub);
        }
    }
}

async fn edit(
    State(app): State<Shared>,
    Path(share): Path<String>,
    Json(edit): Json<EditShare>,
) -> ApiResult<Json<ShareGrant>> {
    require(app.auth.sharing_enabled(), Code::FORBIDDEN)?;
    let state = app.clone();
    let (grant, _) = app
        .db
        .publish(
            move |tx| {
                let previous = available(tx, &share)?;
                require(
                    tx.execute(
                        &format!(
                            "UPDATE share_grants SET permission=? WHERE share_id=? AND {ACTIVE}"
                        ),
                        params![edit.permission.as_str(), share, timestamp()],
                    )? == 1,
                    Code::NOT_FOUND,
                )?;
                let grant = available(tx, &share)?;
                let effects = if previous.permission == grant.permission {
                    Vec::new()
                } else {
                    activated_prompt(tx, &grant)?
                };
                Ok((grant, effects))
            },
            move |(_, effects)| {
                state.hub.guest_authority_changed();
                publish_prompt_activation(&state, effects);
            },
        )
        .await?;
    Ok(Json(grant))
}

async fn revoke(State(app): State<Shared>, Path(share): Path<String>) -> ApiResult<Code> {
    require(app.auth.sharing_enabled(), Code::FORBIDDEN)?;
    let hub = app.hub.clone();
    app.db
        .publish(
            move |tx| {
                let now = timestamp();
                require(
                    tx.execute(
                        &format!(
                            "UPDATE share_grants SET revoked_at=? WHERE share_id=? AND {ACTIVE}"
                        ),
                        params![now, share, now],
                    )? == 1,
                    Code::NOT_FOUND,
                )
            },
            move |()| hub.guest_authority_changed(),
        )
        .await?;
    Ok(Code::NO_CONTENT)
}
