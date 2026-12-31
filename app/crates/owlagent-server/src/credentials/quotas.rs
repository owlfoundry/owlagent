//! Read-only provider quota projections. Credentials never cross the cache boundary.
use super::{AccountMeta, CODEX, COPILOT, Subscription, codex, copilot, copilot_file::BindingMode};
use crate::http::{ApiResult, Shared};
use anyhow::{Context, Result};
use axum::{Json, extract::State};
use futures_util::{StreamExt, stream};
use owlagent_protocol::{
    AcpPreset, AgentRuntime, QuotaBucket, QuotaEntry, QuotaList, QuotaSnapshot, QuotaSource,
    QuotaStatus,
};
use rusqlite::{OptionalExtension, params};
use serde_json::Value;
use std::{collections::HashSet, path::PathBuf, process::Stdio, sync::Mutex, time::Duration};
use time::{OffsetDateTime, format_description::well_known::Rfc3339};
use tokio::{io::AsyncReadExt as _, process::Command, sync::Semaphore};

pub(super) struct Refreshes {
    active: Mutex<HashSet<String>>,
    capacity: Semaphore,
}

impl Default for Refreshes {
    fn default() -> Self {
        Self {
            active: Mutex::default(),
            capacity: Semaphore::new(4),
        }
    }
}

struct Flight<'a>(&'a Refreshes, &'a str);
impl Drop for Flight<'_> {
    fn drop(&mut self) {
        self.0.active.lock().unwrap().remove(self.1);
    }
}

#[derive(Clone)]
enum Target {
    Account {
        meta: AccountMeta,
        subscription: Subscription,
        external: bool,
    },
    Peer {
        agent: String,
        generation: String,
        executable: Option<PathBuf>,
    },
}

impl Target {
    fn identity(&self) -> (String, u64, &str) {
        match self {
            Self::Account { meta, .. } => (
                format!("account:{}", meta.account_id),
                meta.login_revision,
                &meta.registered_at,
            ),
            Self::Peer {
                agent, generation, ..
            } => (format!("antigravity:{agent}"), 0, generation),
        }
    }

    fn source(&self) -> QuotaSource {
        match self {
            Self::Account { meta, .. } if meta.provider.storage_kind() == CODEX => {
                QuotaSource::Codex
            }
            Self::Account { .. } => QuotaSource::Copilot,
            Self::Peer { .. } => QuotaSource::Antigravity,
        }
    }

    fn ttl(&self) -> i64 {
        match self.source() {
            QuotaSource::Codex => 300,
            QuotaSource::Copilot => 600,
            QuotaSource::Antigravity => 180,
        }
    }

    fn reauth_required(&self, app: &Shared) -> bool {
        matches!(self, Self::Account { meta, .. }
            if app.credentials.scheduler.health(meta, OffsetDateTime::now_utc()).0
                == owlagent_protocol::AccountHealth::ReauthRequired)
    }

    fn current(&self, app: &Shared) -> bool {
        if self.reauth_required(app) {
            return false;
        }
        match self {
            Self::Account {
                meta,
                external: true,
                ..
            } => app
                .credentials
                .copilot_binding
                .lock()
                .unwrap()
                .external()
                .is_some_and(|(current, _)| {
                    current.account_id == meta.account_id
                        && current.login_revision == meta.login_revision
                }),
            Self::Account { meta, .. } => {
                if meta.provider.storage_kind() == COPILOT
                    && !native_copilot_visible(app, &meta.account_id)
                {
                    return false;
                }
                let files = app.credentials.files.lock().unwrap();
                files
                    .index
                    .accounts
                    .get(&meta.account_id)
                    .is_some_and(|now| {
                        now.enabled
                            && now.login_revision == meta.login_revision
                            && now.registered_at == meta.registered_at
                    })
                    && files
                        .accounts
                        .get(&meta.account_id)
                        .is_some_and(|(account, _)| account.status() == "current")
            }
            Self::Peer { generation, .. } => {
                app.config.borrow().status.generation.as_ref() == Some(generation)
            }
        }
    }

    async fn load(&self) -> Result<(QuotaSnapshot, Option<i64>)> {
        match self {
            Self::Account { subscription, .. } if self.source() == QuotaSource::Codex => {
                let value = codex::query_usage(subscription).await?;
                let exhausted = value
                    .rate_limit
                    .as_ref()
                    .filter(|limit| limit.limit_reached || !limit.allowed)
                    .map(|limit| {
                        [
                            limit.primary_window.as_ref(),
                            limit.secondary_window.as_ref(),
                        ]
                        .into_iter()
                        .flatten()
                        .filter_map(|window| i64::try_from(window.reset_at).ok())
                        .max()
                    });
                let mut buckets = Vec::new();
                if let Some(limit) = value.rate_limit {
                    codex_buckets("included", limit, &mut buckets);
                }
                for extra in value.additional_rate_limits.unwrap_or_default() {
                    if let Some(limit) = extra.rate_limit {
                        codex_buckets(&extra.limit_name, limit, &mut buckets);
                    }
                }
                Ok((
                    QuotaSnapshot {
                        plan: label(&value.plan_type),
                        buckets,
                    },
                    exhausted.map(|reset| {
                        let ttl = OffsetDateTime::now_utc().unix_timestamp() + self.ttl();
                        reset.map_or(ttl, |reset| reset.min(ttl))
                    }),
                ))
            }
            Self::Account { subscription, .. } => {
                let value = copilot::query_usage(subscription).await?;
                let mut buckets = Vec::new();
                for (name, quota) in value.quota_snapshots.unwrap_or_default() {
                    if let Some(name) = label(&name) {
                        buckets.push(QuotaBucket {
                            name,
                            remaining_fraction: quota.percent_remaining.and_then(percent),
                            reset_at: value.quota_reset_date.as_deref().and_then(label),
                            entitlement: quota.entitlement,
                            remaining: quota.remaining,
                            unlimited: quota.unlimited,
                            overage_permitted: quota.overage_permitted,
                        });
                    }
                }
                Ok((
                    QuotaSnapshot {
                        plan: value.copilot_plan.as_deref().and_then(label),
                        buckets,
                    },
                    None,
                ))
            }
            Self::Peer { executable, .. } => Ok((
                peer_usage(
                    executable
                        .as_ref()
                        .context("Antigravity executable is unavailable")?,
                )
                .await?,
                None,
            )),
        }
    }
}

fn native_copilot_visible(app: &Shared, account: &str) -> bool {
    use owlagent_protocol::CopilotSource;
    match app.credentials.copilot_binding.lock().unwrap().mode() {
        BindingMode::Legacy => true,
        BindingMode::Unbound => false,
        BindingMode::Selected(choice) => {
            choice.source == CopilotSource::Native && choice.account_id == account
        }
    }
}

pub(crate) async fn hydrate(app: &Shared) -> Result<()> {
    let accounts = targets(app)
        .into_iter()
        .filter(|target| target.source() == QuotaSource::Codex)
        .collect();
    read(app, accounts).await?;
    Ok(())
}

fn targets(app: &Shared) -> Vec<Target> {
    let files = app.credentials.files.lock().unwrap();
    let mut out: Vec<_> = files
        .index
        .accounts
        .values()
        .filter(|meta| meta.enabled && matches!(meta.provider.storage_kind(), CODEX | COPILOT))
        .filter_map(|meta| {
            files
                .accounts
                .get(&meta.account_id)
                .map(|(_, subscription)| Target::Account {
                    meta: meta.clone(),
                    subscription: subscription.clone(),
                    external: false,
                })
        })
        .collect();
    drop(files);
    out.retain(|target| matches!(target,Target::Account { meta,.. } if meta.provider.storage_kind()!=COPILOT || native_copilot_visible(app,&meta.account_id)));
    if let Some((meta, subscription)) = app.credentials.copilot_binding.lock().unwrap().external() {
        out.push(Target::Account {
            meta,
            subscription,
            external: true,
        });
    }
    let config = app.config.borrow();
    if let Some(generation) = &config.status.generation {
        out.extend(
            config
                .resolved
                .root
                .agents
                .iter()
                .filter(|(_, agent)| {
                    agent.runtime() == AgentRuntime::Acp
                        && agent.preset == Some(AcpPreset::Antigravity)
                })
                .map(|(id, agent)| Target::Peer {
                    agent: id.clone(),
                    generation: generation.clone(),
                    executable: crate::acp::executable(agent.command.as_deref().unwrap_or("agy")),
                }),
        );
    }
    out
}

fn label(value: &str) -> Option<String> {
    (!value.is_empty() && value.len() <= 256 && !value.chars().any(char::is_control))
        .then(|| value.to_owned())
}

fn percent(value: f64) -> Option<f64> {
    (0.0..=100.0).contains(&value).then_some(value / 100.0)
}

fn codex_buckets(prefix: &str, limit: codex::CodexRateLimit, buckets: &mut Vec<QuotaBucket>) {
    let Some(prefix) = label(prefix) else {
        return;
    };
    for (window, name) in [
        (limit.primary_window, "primary"),
        (limit.secondary_window, "secondary"),
    ] {
        if let Some(window) = window {
            buckets.push(QuotaBucket {
                name: format!("{prefix}:{name}"),
                remaining_fraction: percent(100.0 - window.used_percent),
                reset_at: i64::try_from(window.reset_at)
                    .ok()
                    .and_then(|at| OffsetDateTime::from_unix_timestamp(at).ok())
                    .and_then(|at| at.format(&Rfc3339).ok()),
                ..QuotaBucket::default()
            });
        }
    }
}

async fn peer_usage(executable: &PathBuf) -> Result<QuotaSnapshot> {
    const CAP: u64 = 256 * 1024;
    let null = if cfg!(windows) { "NUL" } else { "/dev/null" };
    let mut child = Command::new(executable)
        .args(["--log-file", null, "usage", "--json"])
        .env_clear()
        .envs(crate::acp::clean_environment())
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()?;
    tokio::time::timeout(Duration::from_secs(15), async {
        let mut bytes = Vec::new();
        child
            .stdout
            .take()
            .context("missing Antigravity output")?
            .take(CAP + 1)
            .read_to_end(&mut bytes)
            .await?;
        anyhow::ensure!(
            u64::try_from(bytes.len())? <= CAP && child.wait().await?.success(),
            "Antigravity quota query failed"
        );
        parse_peer_usage(&serde_json::from_slice(&bytes)?)
    })
    .await?
}

fn parse_peer_usage(value: &Value) -> Result<QuotaSnapshot> {
    let mut buckets = Vec::new();
    for (group_index, group) in value["groups"]
        .as_array()
        .context("invalid Antigravity groups")?
        .iter()
        .enumerate()
    {
        let group_name = group["name"]
            .as_str()
            .and_then(label)
            .unwrap_or_else(|| group_index.to_string());
        for (bucket_index, bucket) in group["buckets"]
            .as_array()
            .context("invalid Antigravity buckets")?
            .iter()
            .enumerate()
        {
            let bucket_name = bucket["name"]
                .as_str()
                .and_then(label)
                .unwrap_or_else(|| bucket_index.to_string());
            buckets.push(QuotaBucket {
                name: format!("{group_name}:{bucket_name}"),
                remaining_fraction: bucket["remaining_fraction"]
                    .as_f64()
                    .filter(|remaining| (0.0..=1.0).contains(remaining)),
                reset_at: bucket["reset_time"].as_str().and_then(label),
                ..QuotaBucket::default()
            });
        }
    }
    Ok(QuotaSnapshot {
        plan: None,
        buckets,
    })
}

fn revoke_cache(db: &rusqlite::Connection, key: &str, login: u64, generation: &str) -> Result<()> {
    db.execute(
        "DELETE FROM quota_cache WHERE source_key=? AND login_revision=? AND generation=?",
        params![key, login, generation],
    )?;
    Ok(())
}

async fn refresh_one(app: &Shared, target: Target, manual: bool) -> Result<()> {
    let (key, login, generation) = target.identity();
    let refresh = &app.credentials.quota_refresh;
    if !refresh.active.lock().unwrap().insert(key.clone()) {
        return Ok(());
    }
    let flight_key = key.clone();
    let _flight = Flight(refresh, &flight_key);
    let _capacity = refresh.capacity.acquire().await?;
    if target.reauth_required(app) {
        let generation = generation.to_owned();
        let hub = app.hub.clone();
        return app
            .db
            .publish(
                move |db| {
                    revoke_cache(db, &key, login, &generation)?;
                    Ok(key)
                },
                move |key| hub.invalidate("quota", key),
            )
            .await
            .map(|_| ());
    }
    let identity = (key.clone(), login, generation.to_owned());
    let checked: Option<i64> = app.db.read(move |db| Ok(db.query_row(
        "SELECT checked_at FROM quota_cache WHERE source_key=? AND login_revision=? AND generation=?", params![identity.0, identity.1, identity.2], |row| row.get(0),
    ).optional()?.flatten())).await?;
    let now = OffsetDateTime::now_utc().unix_timestamp();
    if checked.is_some_and(|at| now - at < if manual { 10 } else { target.ttl() })
        || !target.current(app)
    {
        return Ok(());
    }
    let result = tokio::select! {
        result = target.load() => result,
        () = app.stop.cancelled() => return Ok(()),
    };
    let state = app.clone();
    let hub = app.hub.clone();
    let generation = generation.to_owned();
    app.db.publish(move |db| {
        if target.reauth_required(&state) {
            revoke_cache(db, &key, login, &generation)?;
            return Ok(Some(key));
        }
        if !target.current(&state) { return Ok(None); }
        match result {
            Ok((snapshot, cooldown_until)) => {
                db.execute("INSERT INTO quota_cache(source_key,login_revision,generation,checked_at,observed_at,snapshot_json,status,cooldown_until)
                    VALUES (?,?,?,?4,?4,?5,'available',?6) ON CONFLICT(source_key) DO UPDATE SET login_revision=excluded.login_revision,
                    generation=excluded.generation,checked_at=excluded.checked_at,observed_at=excluded.observed_at,
                    snapshot_json=excluded.snapshot_json,status=excluded.status,cooldown_until=excluded.cooldown_until",
                    params![key,login,generation,now,serde_json::to_string(&snapshot)?,cooldown_until])?;
                if let Target::Account { meta, .. } = &target { state.credentials.scheduler.quota(meta, cooldown_until); }
            }
            Err(_) => {
                // SDK `Rejected` includes upstream throttling and server errors. Only a positive
                // local credential rejection (checked above or by generation tracking) invalidates.
                db.execute("INSERT INTO quota_cache(source_key,login_revision,generation,checked_at,status)
                    VALUES (?1,?2,?3,?4,'unavailable') ON CONFLICT(source_key) DO UPDATE SET checked_at=excluded.checked_at,
                    snapshot_json=CASE WHEN login_revision=excluded.login_revision AND generation=excluded.generation THEN snapshot_json END,
                    observed_at=CASE WHEN login_revision=excluded.login_revision AND generation=excluded.generation THEN observed_at END,
                    cooldown_until=CASE WHEN login_revision=excluded.login_revision AND generation=excluded.generation THEN cooldown_until END,
                    status=CASE WHEN login_revision=excluded.login_revision AND generation=excluded.generation AND snapshot_json IS NOT NULL THEN 'stale' ELSE 'unavailable' END,
                    login_revision=excluded.login_revision,generation=excluded.generation", params![key,login,generation,now])?;
            }
        }
        Ok(Some(key))
    }, move |key| {
        if let Some(key) = key { hub.invalidate("quota", key); }
    }).await.map(|_| ())
}

async fn refresh(app: Shared, targets: Vec<Target>, manual: bool) -> Result<()> {
    let mut tasks = stream::iter(
        targets
            .into_iter()
            .map(|target| refresh_one(&app, target, manual)),
    )
    .buffer_unordered(4);
    while let Some(result) = tasks.next().await {
        result?;
    }
    Ok(())
}

async fn read(app: &Shared, targets: Vec<Target>) -> Result<QuotaList> {
    let app = app.clone();
    let db = app.db.clone();
    db.read(move |db| {
        let mut items = Vec::new();
        let mut statement = db.prepare_cached(
            "SELECT checked_at,observed_at,snapshot_json,status,cooldown_until FROM quota_cache
            WHERE source_key=? AND login_revision=? AND generation=?",
        )?;
        for target in targets {
            let source = target.source();
            let (key, login, generation) = target.identity();
            let cached = if target.current(&app) {
                statement
                    .query_row(params![key, login, generation], |r| {
                        Ok((
                            r.get(0)?,
                            r.get(1)?,
                            r.get::<_, Option<String>>(2)?,
                            r.get::<_, String>(3)?,
                            r.get::<_, Option<i64>>(4)?,
                        ))
                    })
                    .optional()?
            } else {
                None
            };
            let (checked_at, observed_at, snapshot, status) =
                if let Some((checked, observed, snapshot, status, exhausted)) = cached {
                    if let Target::Account { meta, .. } = &target {
                        app.credentials.scheduler.quota(meta, exhausted);
                    }
                    let status = match status.as_str() {
                        "available" => QuotaStatus::Available,
                        "stale" => QuotaStatus::Stale,
                        _ => QuotaStatus::Unavailable,
                    };
                    (
                        checked,
                        observed,
                        snapshot.map(|s| serde_json::from_str(&s)).transpose()?,
                        status,
                    )
                } else {
                    (None, None, None, QuotaStatus::Unavailable)
                };
            let (account_id, agent_id) = match target {
                Target::Account { meta, .. } => (Some(meta.account_id), None),
                Target::Peer { agent, .. } => (None, Some(agent)),
            };
            items.push(QuotaEntry {
                account_id,
                agent_id,
                source,
                status,
                checked_at,
                observed_at,
                snapshot,
            });
        }
        Ok(QuotaList { items })
    })
    .await
}

pub(super) async fn list(State(app): State<Shared>) -> ApiResult<Json<QuotaList>> {
    let targets = targets(&app);
    let cached = read(&app, targets.clone()).await?;
    app.tasks.spawn(refresh(app.clone(), targets, false));
    Ok(Json(cached))
}

pub(super) async fn force(State(app): State<Shared>) -> ApiResult<Json<QuotaList>> {
    let targets = targets(&app);
    refresh(app.clone(), targets.clone(), true).await?;
    Ok(Json(read(&app, targets).await?))
}

pub(super) async fn forget(app: &Shared, account: String) -> Result<()> {
    app.db
        .write(move |db| {
            db.execute(
                "DELETE FROM quota_cache WHERE source_key=?",
                [format!("account:{account}")],
            )?;
            Ok(())
        })
        .await
}

pub(super) async fn forget_binding(app: &Shared, prior: Option<(String, u64)>) -> Result<()> {
    if let Some((account, revision)) = prior {
        app.db
            .write(move |db| {
                db.execute(
                    "DELETE FROM quota_cache WHERE source_key=? AND login_revision=?",
                    params![format!("account:{account}"), revision],
                )?;
                Ok(())
            })
            .await?;
    }
    Ok(())
}

#[test]
fn peer_projection_ignores_unknown_fields() -> Result<()> {
    let snapshot = parse_peer_usage(
        &serde_json::json!({"groups":[{"name":"plan", "token":"forbidden",
        "buckets":[{"name":"flash","remaining_fraction":0.42,"reset_time":"2026-12-30T00:00:00Z","token":"forbidden"}]}]}),
    )?;
    assert_eq!(snapshot.buckets[0].remaining_fraction, Some(0.42));
    assert!(!serde_json::to_string(&snapshot)?.contains("forbidden"));
    Ok(())
}
