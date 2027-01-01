//! Thread navigation, independent heads and immutable attachment staging.
use crate::{
    config::RootConfig,
    files,
    http::{ApiError, ApiResult, Shared, fail, require},
    now,
    thread_bus::{self, Source},
};
use anyhow::{Context, Result};
use axum::{
    Json, Router,
    body::Bytes,
    extract::{DefaultBodyLimit, Path, Query, State},
    http::{StatusCode as Code, header},
    response::{IntoResponse, Response},
    routing::{get, patch, post},
};
use owlagent_protocol::{
    AgentRuntime, Attachment, ConfigPatch, CoordinationPatch, CreateThread, HeadFence, Lookup,
    MetadataPatch, Thread, ThreadConfig, ThreadKind, ThreadReadFence, ThreadRole,
};
use rusqlite::{Connection, OptionalExtension, Transaction, params};
use serde::{Deserialize, de::DeserializeOwned};
use std::sync::Arc;
use uuid::Uuid;

pub fn routes() -> Router<Shared> {
    Router::new()
        .route("/threads", get(list).post(create))
        .route("/threads/lookup", post(lookup))
        .route(
            "/threads/{id}",
            get(get_one).patch(coordination).delete(remove),
        )
        .route("/threads/{id}/metadata", patch(metadata))
        .route("/threads/{id}/workers", post(create_worker))
        .route("/threads/{id}/goal", patch(crate::goal::edit))
        .route("/threads/{id}/cancel-goal", post(crate::goal::cancel))
        .route("/threads/{id}/read", post(mark_read))
        .route("/threads/{id}/unread", post(mark_unread))
        .route("/threads/{id}/config", patch(config))
        .route("/threads/{id}/clear-context", post(clear))
        .route("/threads/{id}/fork", post(crate::checkpoint::fork))
        .route(
            "/threads/{id}/attachments",
            post(upload).layer(DefaultBodyLimit::max(10 * 1024 * 1024)),
        )
        .route("/threads/{id}/attachments/{att_id}", get(download))
}
pub fn new_id(kind: &str) -> String {
    format!("{kind}_{}", Uuid::new_v4().simple())
}
pub(crate) fn valid_id(kind: &str, value: &str) -> bool {
    value
        .strip_prefix(kind)
        .and_then(|s| s.strip_prefix('_'))
        .is_some_and(|s| {
            s.len() == 32
                && s.bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        })
}
pub(crate) const SELECT: &str = "SELECT thread_id, title, project_id, metadata_version, config_version,
    created_at, archived, starred, selected_cut_id, writer_epoch, agent_id,
    default_model_id, environment_profile_id, browser_bindings_json,
    touched_at, latest_input_excerpt, latest_reply_excerpt, agent_runtime, mcp_servers_json,
    acp_options_json, role, coordinator_thread_id, auto_followup, history_revision,
    (SELECT count(*) FROM thread_mailbox WHERE to_thread_id=threads.thread_id AND delivered_at IS NULL
        AND (recipient_lineage_id IS NULL OR recipient_lineage_id=threads.lineage_id)),
    (SELECT CASE WHEN r.status IN ('failed','cancelled') AND r.dispatched=0 AND r.input_json IS NOT NULL
           AND r.ended_at IS NOT NULL AND r.purpose='chat' AND r.segment_index=0
           AND threads.kind='root' AND threads.archived=0 AND r.history_revision=threads.history_revision
           AND coalesce(json_extract(r.input_json,'$.connection_bound'),0)=0
           AND NOT EXISTS(SELECT 1 FROM thread_pending_prompt p WHERE p.thread_id=threads.thread_id AND p.execution_id=r.run_id)
           AND r.predecessor_cut_id IS threads.selected_cut_id AND r.writer_epoch=threads.writer_epoch
           AND NOT EXISTS(SELECT 1 FROM runs active WHERE active.thread_id=threads.thread_id AND active.ended_at IS NULL)
           AND NOT EXISTS(SELECT 1 FROM restart_handoffs h WHERE h.run_id=r.run_id AND h.state<>'consumed')
           AND NOT EXISTS(SELECT 1 FROM effects e WHERE e.thread_id=r.thread_id AND e.run_id=r.run_id)
           AND coalesce(json_extract(r.safe_failure_json,'$.code'), '') NOT IN ('configuration', 'invalid_configuration')
           THEN r.run_id END FROM runs r WHERE r.thread_id=threads.thread_id ORDER BY r.writer_epoch DESC LIMIT 1),
    (SELECT r.goal_json FROM runs r WHERE r.thread_id=threads.thread_id
        AND r.history_revision=threads.history_revision AND r.purpose!='manual_compact' ORDER BY r.writer_epoch DESC LIMIT 1), mounts_json,
    threads.kind, pinned_at IS NOT NULL, last_primary_input_tokens, context_limit,
    unread, read_state_version, completion_version, model_controls_json, default_mount_alias, git_branch_snapshot_json,
    pinned_at,
    (SELECT count(*) FROM threads w WHERE w.coordinator_thread_id=threads.thread_id AND w.role='worker'),
    (SELECT count(*) FROM threads w WHERE w.coordinator_thread_id=threads.thread_id AND w.role='worker'
       AND EXISTS(SELECT 1 FROM runs r WHERE r.thread_id=w.thread_id AND r.ended_at IS NULL)),
    (SELECT json_object('link_count',count(*),
        'pull_request_count',count(status_snapshot_json),
        'open_pull_request_count',count(*) FILTER (WHERE json_extract(status_snapshot_json,'$.state') IN ('open','draft')))
     FROM thread_links l WHERE l.thread_id=threads.thread_id),
    threads.kind='root' AND NOT threads.archived AND threads.schedule_id IS NULL
      AND threads.memory_scope IS NULL AND threads.parent_thread_id IS NULL
    FROM threads JOIN
    thread_configs USING(thread_id)";
pub(crate) fn json_field<T: DeserializeOwned>(
    r: &rusqlite::Row,
    index: usize,
    default: &str,
) -> rusqlite::Result<T> {
    decode_field(
        r.get::<_, Option<String>>(index)?.as_deref(),
        index,
        default,
    )
}

fn decode_field<T: DeserializeOwned>(
    raw: Option<&str>,
    index: usize,
    default: &str,
) -> rusqlite::Result<T> {
    serde_json::from_str(raw.unwrap_or(default)).map_err(|e| {
        rusqlite::Error::FromSqlConversionFailure(index, rusqlite::types::Type::Text, Box::new(e))
    })
}

const fn runtime_name(runtime: AgentRuntime) -> &'static str {
    match runtime {
        AgentRuntime::Native => "native",
        AgentRuntime::Acp => "acp",
    }
}

pub(crate) struct ThreadRow {
    thread: Thread,
    browser_bindings: Option<String>,
    mcp_servers: Option<String>,
    acp_options: Option<String>,
    workspace_roots: Option<String>,
    goal: Option<String>,
}

impl ThreadRow {
    pub(crate) fn decode(mut self) -> rusqlite::Result<Thread> {
        self.thread.config.browser_bindings =
            decode_field(self.browser_bindings.as_deref(), 13, "[]")?;
        self.thread.config.mcp_servers = decode_field(self.mcp_servers.as_deref(), 18, "null")?;
        self.thread.config.acp_options = decode_field(self.acp_options.as_deref(), 19, "{}")?;
        self.thread.config.workspace_roots =
            decode_field(self.workspace_roots.as_deref(), 27, "[]")?;
        self.thread.goal = decode_field(self.goal.as_deref(), 26, "null")?;
        Ok(self.thread)
    }
}

fn sample_row(r: &rusqlite::Row) -> rusqlite::Result<ThreadRow> {
    Ok(ThreadRow {
        browser_bindings: r.get(13)?,
        mcp_servers: r.get(18)?,
        acp_options: r.get(19)?,
        workspace_roots: r.get(27)?,
        goal: r.get(26)?,
        thread: Thread {
            thread_id: r.get(0)?,
            title: r.get(1)?,
            project_id: r.get(2)?,
            metadata_version: r.get(3)?,
            config_version: r.get(4)?,
            created_at: r.get(5)?,
            archived: r.get(6)?,
            side_available: r.get(42)?,
            starred: r.get(7)?,
            selected_cut_id: r.get(8)?,
            writer_epoch: r.get(9)?,
            config: ThreadConfig {
                agent_runtime: if r.get::<_, String>(17)? == "acp" {
                    AgentRuntime::Acp
                } else {
                    AgentRuntime::Native
                },
                agent_id: r.get(10)?,
                default_model_id: r.get(11)?,
                environment_profile_id: r.get(12)?,
                default_mount_alias: r.get(36)?,
                browser_bindings: vec![],
                mcp_servers: None,
                acp_options: std::collections::BTreeMap::new(),
                model_controls: json_field(r, 35, "{}")?,
                workspace_roots: vec![],
            },
            touched_at: r.get(14)?,
            latest_input_excerpt: r.get(15)?,
            latest_reply_excerpt: r.get(16)?,
            role: match r.get::<_, String>(20)?.as_str() {
                "coordinator" => ThreadRole::Coordinator,
                "worker" => ThreadRole::Worker,
                "ordinary" => ThreadRole::Ordinary,
                _ => return Err(rusqlite::Error::InvalidQuery),
            },
            coordinator_thread_id: r.get(21)?,
            auto_followup: r.get(22)?,
            history_revision: r.get(23)?,
            pending_mailbox_count: r.get(24)?,
            retryable_run_id: r.get(25)?,
            goal: None,
            kind: match r.get::<_, String>(28)?.as_str() {
                "root" => ThreadKind::Root,
                "async_child" => ThreadKind::AsyncChild,
                "bot" => ThreadKind::Bot,
                "computer" => ThreadKind::Computer,
                _ => return Err(rusqlite::Error::InvalidQuery),
            },
            pinned: r.get(29)?,
            pinned_at: r.get(38)?,
            worker_count: r.get(39)?,
            active_worker_count: r.get(40)?,
            link_badges: json_field(r, 41, "{}")?,
            last_primary_input_tokens: r.get(30)?,
            context_limit: r.get(31)?,
            unread: r.get(32)?,
            read_state_version: r.get(33)?,
            completion_version: r.get(34)?,
            git_branch: json_field(r, 37, "null")?,
            pending_prompt: None,
        },
    })
}

pub(crate) fn ordinary_select() -> String {
    SELECT.replace(
        "FROM threads JOIN",
        "FROM ordinary_visible_roots AS threads JOIN",
    )
}

pub(crate) fn row(r: &rusqlite::Row) -> rusqlite::Result<Thread> {
    sample_row(r)?.decode()
}

pub(crate) fn sample_visible(c: &Connection, id: &str) -> Result<ThreadRow> {
    c.prepare_cached(&format!(
        "{SELECT} WHERE thread_id=? AND kind IN ('root','async_child','bot') AND memory_scope IS NULL"
    ))?
    .query_row([id], sample_row)
    .optional()?
    .ok_or_else(|| fail(Code::NOT_FOUND))
}

pub fn find(c: &Connection, id: &str) -> Result<Thread> {
    c.prepare_cached(&format!(
        "{SELECT} WHERE thread_id=? AND memory_scope IS NULL"
    ))?
    .query_row([id], row)
    .optional()?
    .ok_or_else(|| fail(Code::NOT_FOUND))
}

pub(crate) fn find_visible(c: &Connection, id: &str) -> Result<Thread> {
    let thread = find(c, id)?;
    require(
        thread.kind.human_visible() || thread.kind == ThreadKind::Bot,
        Code::NOT_FOUND,
    )?;
    Ok(thread)
}
pub fn idle(c: &Connection, id: &str) -> Result<()> {
    require(
        !c.query_row(
            "SELECT EXISTS(SELECT 1
             FROM runs
             WHERE thread_id=? AND ended_at IS NULL)",
            [id],
            |r| r.get(0),
        )?,
        Code::CONFLICT,
    )
}
pub(crate) fn require_composer(db: &Connection, id: &str) -> Result<()> {
    if id == crate::bot::ID {
        find_visible(db, id)?;
        Ok(())
    } else {
        require_root(db, id)
    }
}

pub(crate) fn require_root(db: &Connection, id: &str) -> Result<()> {
    require(
        db.query_row(
            "SELECT EXISTS(SELECT 1 FROM threads WHERE thread_id=? AND kind='root' AND memory_scope IS NULL)",
            [id],
            |row| row.get(0),
        )?,
        Code::CONFLICT,
    )
}

const OWNED_TREE: &str = "WITH RECURSIVE owned(id) AS (
    SELECT ?1 UNION ALL SELECT t.thread_id FROM threads t JOIN owned o ON t.parent_thread_id=o.id
)";

pub(crate) fn idle_tree(db: &Connection, id: &str) -> Result<()> {
    require_root(db, id)?;
    let active: bool = db.query_row(
        &format!(
            "{OWNED_TREE} SELECT EXISTS(
        SELECT 1 FROM runs r JOIN owned o ON r.thread_id=o.id WHERE r.ended_at IS NULL
        UNION ALL SELECT 1 FROM retained_executions e JOIN owned o ON e.thread_id=o.id
        WHERE e.kind='mcp_task' AND e.status='running')"
        ),
        [id],
        |row| row.get(0),
    )?;
    require(!active, Code::CONFLICT)
}

pub(crate) fn copy_workspace(
    tx: &Transaction,
    source: &str,
    dest: &str,
    roots: &[String],
) -> Result<()> {
    let time = now()?;
    tx.execute(
        "INSERT INTO threads(thread_id,lineage_id,kind,title,title_source,first_human_completed,auto_followup,created_at,updated_at,activity_at,touched_at)
         SELECT ?1,?2,'root',title,title_source,first_human_completed,0,?3,?3,?3,?3 FROM threads WHERE thread_id=?4",
        params![dest, new_id("lineage"), time, source],
    )?;
    tx.execute(
        "INSERT INTO thread_configs(thread_id,project_id,agent_runtime,agent_id,default_model_id,environment_profile_id,
         mounts_json,mcp_servers_json,acp_options_json,browser_bindings_json,model_controls_json,default_mount_alias)
         SELECT ?1,project_id,agent_runtime,agent_id,default_model_id,environment_profile_id,?2,
         mcp_servers_json,acp_options_json,browser_bindings_json,model_controls_json,default_mount_alias FROM thread_configs WHERE thread_id=?3",
        params![dest, serde_json::to_string(roots)?, source],
    )?;
    Ok(())
}

pub fn fenced(c: &Connection, id: &str, f: &HeadFence) -> Result<Thread> {
    let t = find(c, id)?;
    idle(c, id)?;
    require(
        t.selected_cut_id == f.expected_cut_id
            && t.writer_epoch == f.writer_epoch
            && f.history_revision
                .is_none_or(|revision| t.history_revision == revision),
        Code::CONFLICT,
    )?;
    Ok(t)
}
#[derive(Deserialize, Default)]
struct Filter {
    project_id: Option<String>,
    #[serde(default)]
    archived: bool,
    #[serde(default)]
    include_archived: bool,
    #[serde(default)]
    independent_only: bool,
    coordinator_thread_id: Option<String>,
    pinned: Option<bool>,
    q: Option<String>,
    sort: Option<String>,
    before: Option<String>,
    limit: Option<u32>,
}
pub(crate) fn list_sql(order: &str, archive_filter: &str, cursor: bool) -> String {
    let seek = if cursor {
        format!("AND ({order}, threads.thread_id)<(?7,?8)")
    } else {
        String::new()
    };
    let select = ordinary_select();
    format!("{select} WHERE 1=1 {archive_filter} AND (?1 IS NULL OR project_id=?1)
        AND (?2 IS NULL OR instr(lower(coalesce(title, '')||' '||coalesce(latest_input_excerpt, '')), lower(?2))>0)
        AND (NOT ?4 OR coordinator_thread_id IS NULL)
        AND (?5 IS NULL OR coordinator_thread_id=?5)
        AND (?6 IS NULL OR (pinned_at IS NOT NULL)=?6)
        {seek} ORDER BY {order} DESC, threads.thread_id DESC LIMIT ?3")
}

async fn list(
    State(app): State<Shared>,
    Query(filter): Query<Filter>,
) -> ApiResult<Json<Vec<Thread>>> {
    let order = match filter.sort.as_deref() {
        Some("created_at") => "created_at",
        Some("activity_at") => "activity_at",
        None | Some("touched_at") => "touched_at",
        _ => return Err(ApiError(Code::BAD_REQUEST, None)),
    };
    Ok(Json(
        app.db
            .read(move |db| {
                let archive_filter = match (filter.include_archived, filter.archived) {
                    (true, _) => "",
                    (false, true) => "AND archived=1",
                    (false, false) => "AND archived=0",
                };
                let limit = filter.limit.unwrap_or(100).clamp(1, 200);
                if let Some(before) = filter.before {
                    let time = db
                        .prepare_cached(&format!(
                            "SELECT {order} FROM ordinary_visible_roots WHERE thread_id=?"
                        ))?
                        .query_row([&before], |r| r.get::<_, String>(0))
                        .optional()?;
                    let Some(time) = time else {
                        return Ok(vec![]);
                    };
                    let mut query = db.prepare_cached(&list_sql(order, archive_filter, true))?;
                    Ok(query
                        .query_map(
                            params![
                                filter.project_id,
                                filter.q,
                                limit,
                                filter.independent_only,
                                filter.coordinator_thread_id,
                                filter.pinned,
                                time,
                                before
                            ],
                            row,
                        )?
                        .collect::<rusqlite::Result<_>>()?)
                } else {
                    let mut query = db.prepare_cached(&list_sql(order, archive_filter, false))?;
                    Ok(query
                        .query_map(
                            params![
                                filter.project_id,
                                filter.q,
                                limit,
                                filter.independent_only,
                                filter.coordinator_thread_id,
                                filter.pinned
                            ],
                            row,
                        )?
                        .collect::<rusqlite::Result<_>>()?)
                }
            })
            .await?,
    ))
}
async fn lookup(
    State(app): State<Shared>,
    Json(input): Json<Lookup>,
) -> ApiResult<Json<Vec<Thread>>> {
    require(input.thread_ids.len() <= 200, Code::BAD_REQUEST)?;
    Ok(Json(
        app.db
            .read(move |c| {
                let mut q = c.prepare_cached(&format!(
                    "{SELECT} WHERE thread_id=? AND kind IN ('root','async_child','bot') AND memory_scope IS NULL"
                ))?;
                Ok(input
                    .thread_ids
                    .iter()
                    .filter_map(|id| q.query_row([id], row).optional().transpose())
                    .collect::<rusqlite::Result<_>>()?)
            })
            .await?,
    ))
}
async fn get_one(State(app): State<Shared>, Path(id): Path<String>) -> ApiResult<Json<Thread>> {
    let instance = app.status.instance_id.clone();
    Ok(Json(
        app.db
            .read(move |c| {
                let mut thread = find_visible(c, &id)?;
                thread.pending_prompt = crate::runs::pending::view(c, &id, &instance, true)?;
                Ok(thread)
            })
            .await?,
    ))
}
async fn create(
    State(app): State<Shared>,
    Json(input): Json<CreateThread>,
) -> ApiResult<(Code, Json<Thread>)> {
    let (thread, _) = create_root(&app, input, None).await?;
    Ok((Code::CREATED, Json(thread)))
}

pub(crate) enum SpawnOwner {
    Active(Source),
    Metadata { thread: String, version: i64 },
}
impl SpawnOwner {
    fn thread(&self) -> &str {
        match self {
            Self::Active(source) => &source.thread,
            Self::Metadata { thread, .. } => thread,
        }
    }
}

pub(crate) struct Spawn {
    pub owner: SpawnOwner,
    pub worker: bool,
    pub independent_coordinator: bool,
    pub explicit_project: bool,
    pub agent: Option<String>,
    pub model: Option<String>,
    pub task: Option<String>,
}

async fn create_worker(
    State(app): State<Shared>,
    Path(id): Path<String>,
    Json(input): Json<owlagent_protocol::CreateWorker>,
) -> ApiResult<(Code, Json<Thread>)> {
    let gate = app.thread_bus.lock(&id).await;
    let (thread, _) = create_root(
        &app,
        CreateThread {
            config_patch: None,
            thread_id: None,
            consume_draft_scope: None,
            workspace: None,
            title: input.title,
            project_id: None,
        },
        Some(Spawn {
            owner: SpawnOwner::Metadata {
                thread: id.clone(),
                version: input.expected_metadata_version,
            },
            worker: true,
            independent_coordinator: false,
            explicit_project: false,
            agent: input.agent_id,
            model: input.model_id,
            task: input.prompt,
        }),
    )
    .await?;
    drop(gate);
    app.hub.invalidate("thread", &id);
    thread_bus::ThreadBus::schedule(&app, thread.thread_id.clone());
    Ok((Code::CREATED, Json(thread)))
}

pub(crate) fn initial_project(
    root: &RootConfig,
    requested: Option<String>,
    explicit_scope: bool,
) -> Option<String> {
    match requested {
        Some(id) => (!id.is_empty()).then_some(id),
        None if explicit_scope => None,
        None => root.defaults.project.clone(),
    }
}

pub(crate) async fn create_root(
    app: &Shared,
    input: CreateThread,
    spawn: Option<Spawn>,
) -> Result<(Thread, Option<String>)> {
    create_root_authorized(app, input, spawn, None).await
}

pub(crate) async fn create_root_authorized(
    app: &Shared,
    input: CreateThread,
    spawn: Option<Spawn>,
    guest: Option<crate::sharing::GuestSession>,
) -> Result<(Thread, Option<String>)> {
    create_root_origin(app, input, spawn, guest, None, None, RootProject::Default).await
}

pub(crate) enum RootProject {
    Default,
    Explicit,
    Coordinator,
}

#[expect(
    clippy::too_many_lines,
    reason = "one root creation and authorization commit"
)]
pub(crate) async fn create_root_origin(
    app: &Shared,
    input: CreateThread,
    spawn: Option<Spawn>,
    guest: Option<crate::sharing::GuestSession>,
    schedule: Option<crate::schedules::Origin>,
    agent_override: Option<String>,
    project_mode: RootProject,
) -> Result<(Thread, Option<String>)> {
    let snapshot = app.config.borrow().clone();
    let initial = input.config_patch.unwrap_or_default();
    let authorize = app.clone();
    let _draft = if let Some(transfer) = &input.consume_draft_scope {
        Some(app.runs.lock_draft(&transfer.scope_key).await)
    } else {
        None
    };
    let hub = app.hub.clone();
    let (thread, message, _) =
        app.db
            .publish(
                move |tx| {
                    let cfg = &snapshot.resolved.root;
                    let project_id = if let Some(spawn) = &spawn {
                        require(!authorize.thread_bus.closing(spawn.owner.thread()),Code::CONFLICT)?;
                        let owner = match &spawn.owner {
                            SpawnOwner::Active(source) => source.authorize(tx)?,
                            SpawnOwner::Metadata {thread,version} => {
                                require_root(tx,thread)?;
                                let owner = find(tx,thread)?;
                                require(owner.metadata_version==*version,Code::CONFLICT)?;
                                owner
                            }
                        };
                        require(!owner.archived && if spawn.worker {
                            owner.role == ThreadRole::Coordinator
                        } else {
                            owner.role != ThreadRole::Worker
                        }, Code::FORBIDDEN)?;
                        if spawn.worker {
                            Some(owner.project_id.ok_or_else(|| fail(Code::CONFLICT))?)
                        } else if spawn.explicit_project {
                            input.project_id
                        } else {
                            owner.project_id
                        }
                    } else {
                        initial_project(
                            cfg,
                            input.project_id,
                            !matches!(project_mode, RootProject::Default) || input.workspace.is_some()
                                || input.consume_draft_scope.as_ref().is_some_and(|draft| draft.scope_key == "new:"),
                        )
                    };
                    if let Some(guest) = guest {
                        let grant = guest.grant(tx, &authorize, true)?;
                        require(
                            grant.scope == owlagent_protocol::sharing::ShareScope::Project
                                && project_id.as_deref() == Some(grant.target_id.as_str()),
                            Code::FORBIDDEN,
                        )?;
                    }
                    let independent_coordinator = matches!(project_mode, RootProject::Coordinator) || spawn.as_ref().is_some_and(|s| s.independent_coordinator);
                    require(!independent_coordinator || project_id.is_some(), Code::BAD_REQUEST)?;
                    let project = project_id
                        .as_ref()
                        .map(|id| {
                            cfg.projects
                                .get(id)
                                .ok_or_else(|| fail(Code::UNPROCESSABLE_ENTITY))
                        })
                        .transpose()?;
                    let agent = spawn
                        .as_ref()
                        .and_then(|spawn| spawn.agent.as_ref())
                        .or(agent_override.as_ref())
                        .or(initial.agent_id.as_ref())
                        .or_else(|| input.workspace.as_ref().and_then(|s| s.agent_id.as_ref()))
                        .or_else(|| project.and_then(|p| p.agent.as_ref()))
                        .unwrap_or(&cfg.defaults.agent);
                    let runtime = runtime_name(
                        cfg.agents
                            .get(agent)
                            .ok_or_else(|| fail(Code::UNPROCESSABLE_ENTITY))?
                            .runtime(),
                    );
                    let explicit_model = spawn.as_ref().and_then(|spawn|spawn.model.as_ref()).or(initial.default_model_id.as_ref());
                    require(explicit_model.is_none_or(|model|runtime=="native" && cfg.route(model).is_ok()),Code::UNPROCESSABLE_ENTITY)?;
                    let model = explicit_model.cloned().or_else(|| input.workspace.as_ref().and_then(|s|s.model_id.clone()))
                        .or_else(|| project.and_then(|p| p.model.clone()));
                    let environment = input
                        .workspace
                        .as_ref()
                        .and_then(|s| s.environment_profile_id.as_ref())
                        .or_else(|| project.and_then(|p| p.environment_profile.as_ref()))
                        .unwrap_or(&cfg.defaults.environment_profile);
                    let roots = if let Some(workspace) = &input.workspace {
                        crate::acp_scope::environment(runtime == "acp", environment)?;
                        require(
                            workspace.model_id.as_ref().is_none_or(|model| {
                                runtime == "native" && cfg.route(model).is_ok()
                            }),
                            Code::UNPROCESSABLE_ENTITY,
                        )?;
                        crate::acp_scope::workspace(workspace.roots.clone())?
                    } else {
                        Vec::new()
                    };
                    let id = input.thread_id.unwrap_or_else(|| new_id("thread"));
                    require(valid_id("thread", &id), Code::BAD_REQUEST)?;
                    require(
                        !tx.query_row(
                            "SELECT EXISTS(SELECT 1 FROM threads WHERE thread_id=?1
                        UNION ALL SELECT 1 FROM thread_cleanup WHERE thread_id=?1)",
                            [&id],
                            |r| r.get::<_, bool>(0),
                        )?,
                        Code::CONFLICT,
                    )?;
                    let owner = spawn.as_ref().filter(|s| s.worker).map(|s| &s.owner);
                    tx.execute(
                        "INSERT INTO threads(thread_id, lineage_id, kind, title, created_at,
             updated_at, activity_at, touched_at, role, coordinator_thread_id, auto_followup, title_source,schedule_id,schedule_occurrence_id)
             VALUES(?1, ?2, 'root', ?3, ?4, ?4, ?4, ?4, ?5, ?6, ?7, CASE WHEN ?3 IS NULL THEN 'auto' ELSE 'manual' END,?8,?9)",
                        params![
                            id,
                            new_id("lineage"),
                            input.title,
                            now()?,
                            if owner.is_some() {
                                "worker"
                            } else if independent_coordinator {
                                "coordinator"
                            } else {
                                "ordinary"
                            },
                            owner.map(SpawnOwner::thread),
                            roots.is_empty(),
                            schedule.as_ref().map(|origin|origin.schedule.as_str()),
                            schedule.as_ref().map(|origin|origin.occurrence.as_str()),
                        ],
                    )?;
                    tx.execute(
                        "INSERT INTO thread_configs(thread_id, project_id, agent_runtime, agent_id,
             environment_profile_id, default_model_id, mounts_json) VALUES(?, ?, ?, ?, ?, ?, ?)",
                        params![
                            id,
                            project_id,
                            runtime,
                            agent,
                            environment,
                            model,
                            serde_json::to_string(&roots)?
                        ],
                    )?;
                    if let Some(update) = initial.model_controls {
                        let thread = find(tx, &id)?;
                        let mut controls = thread.config.model_controls.clone();
                        crate::model_controls::patch(&mut controls, &update)?;
                        // A new ACP session advertises its supported values before the first prompt.
                        if thread.config.agent_runtime == AgentRuntime::Native {
                            crate::model_controls::validate_native_patch(&authorize, &snapshot, &thread, &thread.config, &update)?;
                        }
                        tx.execute("UPDATE thread_configs SET model_controls_json=? WHERE thread_id=?",params![serde_json::to_string(&controls)?,id])?;
                    }
                    // An independent chat's first prompt has neutral attribution.
                    let message = spawn
                        .as_ref()
                        .and_then(|s| s.task.as_deref())
                        .map(|task| thread_bus::insert(tx, &id, owner.and_then(|owner| match owner {
                            SpawnOwner::Active(source) => Some(source), SpawnOwner::Metadata {..} => None,
                        }), "task", task))
                        .transpose()?;
                    let drafts = input
                        .consume_draft_scope
                        .map(|transfer| {
                            crate::drafts::transfer(tx, transfer, &id, project_id.as_deref())
                        })
                        .transpose()?;
                    Ok((find(tx, &id)?, message, drafts))
                },
                move |(_, _, drafts)| {
                    if let Some(promoted) = drafts {
                        promoted.publish(&hub);
                    }
                },
            )
            .await?;
    app.hub.invalidate("thread", &thread.thread_id);
    Ok((thread, message))
}

async fn coordination(
    State(app): State<Shared>,
    Path(id): Path<String>,
    Json(patch): Json<CoordinationPatch>,
) -> ApiResult<Response> {
    let _gate = app.thread_bus.lock(&id).await;
    let thread = app
        .db
        .write(move |tx| {
            require(
                tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM ordinary_visible_roots WHERE thread_id=?)",
                    [&id],
                    |row| row.get(0),
                )?,
                Code::NOT_FOUND,
            )?;
            let thread = find(tx, &id)?;
            require(
                u64::try_from(thread.metadata_version) == Ok(patch.expected_metadata_version),
                Code::CONFLICT,
            )?;
            let new_role = patch.role.map(ThreadRole::from);
            if let Some(role) = new_role {
                require(
                    matches!(thread.role, ThreadRole::Ordinary | ThreadRole::Coordinator),
                    Code::CONFLICT,
                )?;
                if role != thread.role {
                    idle(tx, &id)?;
                    if role == ThreadRole::Coordinator {
                        require(
                            thread.project_id.is_some() && !thread.archived,
                            Code::CONFLICT,
                        )?;
                    } else if tx.query_row(
                        "SELECT EXISTS(SELECT 1 FROM threads WHERE coordinator_thread_id=?)",
                        [&id],
                        |row| row.get::<_, bool>(0),
                    )? {
                        return Ok(None);
                    }
                }
            }
            tx.execute(
                "UPDATE threads SET role=coalesce(?,role), auto_followup=coalesce(?,auto_followup),
                    metadata_version=metadata_version+1, updated_at=? WHERE thread_id=?",
                params![
                    new_role.map(ThreadRole::as_str),
                    patch.auto_followup,
                    now()?,
                    id
                ],
            )?;
            Ok(Some(find(tx, &id)?))
        })
        .await?;
    let Some(thread) = thread else {
        return Ok((
            Code::CONFLICT,
            "Remove owned Workers before demoting the Coordinator",
        )
            .into_response());
    };
    app.hub.invalidate("thread", &thread.thread_id);
    Ok(Json(thread).into_response())
}

pub(crate) fn active_workers(db: &Connection, id: &str) -> Result<bool> {
    Ok(db.query_row(
        "SELECT EXISTS(SELECT 1 FROM threads t JOIN runs r USING(thread_id)
        WHERE t.coordinator_thread_id=? AND t.role='worker' AND r.ended_at IS NULL)",
        [id],
        |row| row.get(0),
    )?)
}

async fn metadata(
    State(app): State<Shared>,
    Path(id): Path<String>,
    Json(m): Json<MetadataPatch>,
) -> ApiResult<Json<Thread>> {
    let cancel_title = m.title.is_some() || m.archived == Some(true);
    let state = app.clone();
    let (t, _, _, _) = app
        .db
        .publish(move |tx| {
            require_root(tx, &id)?;
            let n = tx.execute(
                "UPDATE threads
                 SET title=coalesce(?1, title), archived=coalesce(?2, archived),
                 title_source=CASE WHEN ?1 IS NOT NULL THEN 'manual' ELSE title_source END,
                 prediction_generation=prediction_generation+coalesce(?2=1,0),
                 starred=coalesce(?3, starred), metadata_version=metadata_version+1,
                 archived_at=CASE WHEN ?2=1 AND archived=0 THEN ?4 ELSE archived_at END,
                 restored_at=CASE WHEN ?2=0 AND archived=1 THEN ?4 ELSE restored_at END,
                 pinned_at=CASE WHEN ?7=1 THEN coalesce(pinned_at,?4) WHEN ?7=0 THEN NULL ELSE pinned_at END,
                 updated_at=?4, touched_at=?4
                 WHERE thread_id=?5 AND metadata_version=?6",
                params![
                    m.title,
                    m.archived,
                    m.starred,
                    now()?,
                    id,
                    m.expected_metadata_version,
                    m.pinned,
                ],
            )?;
            require(n == 1, Code::CONFLICT)?;
            let cleared = if m.archived == Some(true) { { crate::schedules::pause_on_archive(tx, &id)?; Some(crate::drafts::clear_prediction(tx,format!("thread:{id}"))?) } } else { None };
            let generation = tx.query_row("SELECT prediction_generation FROM threads WHERE thread_id=?",[&id],|r|r.get(0))?;
            Ok((find(tx, &id)?, crate::inbox::summary(tx)?, cleared, generation))
        }, move |(thread, counts, cleared, generation)| {
            if cancel_title { state.auxiliary.cancel_title(&thread.thread_id); }
            if let Some(cleared) = cleared {
                state.scheduler.notify_one();
                state.auxiliary.cancel_before(&thread.thread_id,*generation);
                if let Some(effect) = cleared { effect.publish(&state.hub); }
            }
            state.hub.invalidate_with("thread", &thread.thread_id, Some(serde_json::json!(counts)));
        })
        .await?;
    Ok(Json(t))
}

async fn mark_read(
    State(app): State<Shared>,
    Path(id): Path<String>,
    Json(fence): Json<ThreadReadFence>,
) -> ApiResult<Json<Thread>> {
    Ok(Json(set_unread(&app, id, fence, false).await?))
}

async fn mark_unread(
    State(app): State<Shared>,
    Path(id): Path<String>,
    Json(fence): Json<ThreadReadFence>,
) -> ApiResult<Json<Thread>> {
    Ok(Json(set_unread(&app, id, fence, true).await?))
}

async fn set_unread(
    app: &Shared,
    id: String,
    fence: ThreadReadFence,
    unread: bool,
) -> Result<Thread> {
    let hub = app.hub.clone();
    let (thread, _) = app.db.publish(move |tx| {
        require_root(tx, &id)?;
        let thread = find(tx, &id)?;
        require(thread.role != ThreadRole::Worker, Code::UNPROCESSABLE_ENTITY)?;
        require(thread.read_state_version == fence.read_state_version && fence.completion_version.is_none_or(|v| v == thread.completion_version), Code::CONFLICT)?;
        if thread.unread == unread {
            return Ok((thread, None));
        }
        tx.execute("UPDATE threads SET unread=?1,read_state_version=read_state_version+1 WHERE thread_id=?2", params![unread, id])?;
        Ok((find(tx, &id)?, Some(crate::inbox::summary(tx)?)))
    }, move |(thread, counts)| {
        if let Some(counts) = counts {
            hub.invalidate_with("thread", &thread.thread_id, Some(serde_json::json!(counts)));
        }
    }).await?;
    Ok(thread)
}

pub fn preview_config(
    root: &RootConfig,
    thread: &Thread,
    patch: &ConfigPatch,
) -> Result<ThreadConfig> {
    require(
        u64::try_from(thread.config_version).ok() == Some(patch.expected_config_version),
        Code::CONFLICT,
    )?;
    require(
        !(patch.clear_default_model && patch.default_model_id.is_some()
            || patch.clear_mcp_servers && patch.mcp_servers.is_some()
            || patch.clear_default_mount && patch.default_mount_alias.is_some()),
        Code::UNPROCESSABLE_ENTITY,
    )?;
    require(
        patch.project_id.is_none() && !patch.clear_project && patch.workspace_roots.is_none(),
        Code::UNPROCESSABLE_ENTITY,
    )?;
    let mut config = thread.config.clone();
    if let Some(controls) = &patch.model_controls {
        crate::model_controls::patch(&mut config.model_controls, controls)?;
    }
    if patch.clear_default_model {
        config.default_model_id = None;
    }
    if patch.clear_mcp_servers {
        config.mcp_servers = None;
    }
    if let Some(agent) = &patch.agent_id {
        let runtime = root
            .agents
            .get(agent)
            .ok_or_else(|| fail(Code::UNPROCESSABLE_ENTITY))?
            .runtime();
        if runtime != config.agent_runtime
            || (runtime == AgentRuntime::Acp && *agent != config.agent_id)
        {
            config.acp_options.clear();
        }
        config.agent_id.clone_from(agent);
        config.agent_runtime = runtime;
    }
    if let Some(model) = &patch.default_model_id {
        require(
            config.agent_runtime == AgentRuntime::Native && root.route(model).is_ok(),
            Code::UNPROCESSABLE_ENTITY,
        )?;
        config.default_model_id = Some(model.clone());
    }
    if let Some(env) = &patch.environment_profile_id {
        require(
            matches!(env.as_str(), "default" | "local" | "envd" | "sandbox")
                || root.devices.contains_key(env),
            Code::UNPROCESSABLE_ENTITY,
        )?;
        config.environment_profile_id.clone_from(env);
    }
    if patch.clear_default_mount {
        config.default_mount_alias = None;
    }
    if let Some(alias) = &patch.default_mount_alias {
        require(
            valid_default_mount(root, thread, &config, alias),
            Code::UNPROCESSABLE_ENTITY,
        )?;
        config.default_mount_alias = Some(alias.clone());
    }
    if let Some(browsers) = &patch.browser_bindings {
        require(
            crate::config::valid_browser_bindings(root, browsers),
            Code::UNPROCESSABLE_ENTITY,
        )?;
        config.browser_bindings.clone_from(browsers);
    }
    if let Some(servers) = &patch.mcp_servers {
        require(
            servers.iter().all(|id| root.mcp.contains_key(id)),
            Code::UNPROCESSABLE_ENTITY,
        )?;
        config.mcp_servers = Some(servers.clone());
    }
    require(
        config.agent_runtime != AgentRuntime::Acp
            || crate::acp::local_profile(&config.environment_profile_id),
        Code::UNPROCESSABLE_ENTITY,
    )?;
    if !config.workspace_roots.is_empty() {
        crate::acp_scope::environment(
            config.agent_runtime == AgentRuntime::Acp,
            &config.environment_profile_id,
        )?;
    }
    Ok(config)
}

fn valid_default_mount(
    root: &RootConfig,
    thread: &Thread,
    config: &ThreadConfig,
    alias: &str,
) -> bool {
    if matches!(config.environment_profile_id.as_str(), "default" | "local")
        && config.workspace_roots.is_empty()
    {
        thread
            .project_id
            .as_ref()
            .and_then(|id| root.projects.get(id))
            .is_some_and(|project| project.mount_aliases().iter().any(|mount| mount == alias))
    } else {
        alias == "workspace"
    }
}

pub fn patch_config(tx: &Transaction, id: &str, expected: u64, next: &ThreadConfig) -> Result<()> {
    require_root(tx, id)?;
    let previous = find(tx, id)?;
    if previous.config.agent_runtime != next.agent_runtime
        || (next.agent_runtime == AgentRuntime::Acp && previous.config.agent_id != next.agent_id)
    {
        idle(tx, id)?;
        let acp_history: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM acp_sessions WHERE thread_id=?)",
            [id],
            |r| r.get(0),
        )?;
        require(
            previous.selected_cut_id.is_none() && !acp_history,
            Code::CONFLICT,
        )?;
    }
    let n = tx.execute(
        "UPDATE thread_configs SET agent_runtime=?, agent_id=?, default_model_id=?,
         environment_profile_id=?, browser_bindings_json=?, mcp_servers_json=?, acp_options_json=?, model_controls_json=?, default_mount_alias=?, mounts_json=?,
         config_version=config_version+1 WHERE thread_id=? AND config_version=?",
        params![
            runtime_name(next.agent_runtime),
            next.agent_id,
            next.default_model_id,
            next.environment_profile_id,
            serde_json::to_string(&next.browser_bindings)?,
            next.mcp_servers
                .as_ref()
                .map(serde_json::to_string)
                .transpose()?,
            serde_json::to_string(&next.acp_options)?,
            serde_json::to_string(&next.model_controls)?,
            next.default_mount_alias,
            serde_json::to_string(&next.workspace_roots)?,
            id,
            expected
        ],
    )?;
    require(n == 1, Code::CONFLICT)
}
#[derive(Deserialize)]
struct ConfigScope {
    #[serde(default)]
    workspace_session: bool,
}

/// A pre-prompt peer association is not conversation history. Rebind only if
/// no work has been dispatched and no inherited or current history exists.
pub(crate) fn workspace_rebind(
    db: &Connection,
    previous: &Thread,
    next: &ThreadConfig,
) -> Result<bool> {
    let changed = previous.config.agent_runtime != next.agent_runtime
        || (next.agent_runtime == AgentRuntime::Acp && previous.config.agent_id != next.agent_id);
    if changed {
        let retained: bool = db.query_row(
            "SELECT EXISTS(SELECT 1 FROM runs WHERE thread_id=?1 AND history_revision=?2 AND dispatched=1)
             OR (?2>0 AND EXISTS(SELECT 1 FROM acp_sessions WHERE thread_id=?1))",
            params![previous.thread_id, previous.history_revision], |r| r.get(0),
        )?;
        require(
            previous.selected_cut_id.is_none() && !retained,
            Code::CONFLICT,
        )?;
    }
    Ok(changed)
}

#[expect(
    clippy::too_many_lines,
    reason = "prepare and commit one version-fenced configuration edit"
)]
async fn config(
    State(app): State<Shared>,
    Path(id): Path<String>,
    Query(scope): Query<ConfigScope>,
    Json(mut m): Json<ConfigPatch>,
) -> ApiResult<Json<Thread>> {
    let _admission = app.thread_bus.lock(&id).await;
    let _guard = app.acp.lock(&id).await;
    let snapshot = app.config.borrow().clone();
    let key = id.clone();
    let prior = app.db.read(move |db| find(db, &key)).await?;
    require(
        u64::try_from(prior.config_version).ok() == Some(m.expected_config_version),
        Code::CONFLICT,
    )?;
    let root = &snapshot.resolved.root;
    require(
        !(m.clear_project && m.project_id.is_some()),
        Code::UNPROCESSABLE_ENTITY,
    )?;
    let mut proposed = prior.clone();
    if let Some(project) = m.project_id.take() {
        require(
            root.projects.contains_key(&project),
            Code::UNPROCESSABLE_ENTITY,
        )?;
        proposed.project_id = Some(project);
    } else if std::mem::take(&mut m.clear_project) {
        proposed.project_id = None;
    }
    if let Some(roots) = m.workspace_roots.take() {
        proposed.config.workspace_roots = if roots.is_empty() {
            roots
        } else {
            tokio::task::spawn_blocking(move || crate::acp_scope::workspace(roots))
                .await
                .map_err(anyhow::Error::from)??
        };
    }
    let next = preview_config(root, &proposed, &m)?;
    let project_changed = proposed.project_id != prior.project_id;
    let placement_changed = project_changed || next.workspace_roots != prior.config.workspace_roots;
    if placement_changed && let Some(alias) = &next.default_mount_alias {
        require(
            valid_default_mount(root, &proposed, &next, alias),
            Code::UNPROCESSABLE_ENTITY,
        )?;
    }
    let association = if scope.workspace_session {
        None
    } else {
        crate::acp::prepare_association(
            app.root.clone(),
            snapshot.clone(),
            proposed.clone(),
            next.clone(),
        )
        .await?
    };
    let draft = if project_changed {
        Some(app.runs.lock_draft(&format!("thread:{id}")).await)
    } else {
        None
    };
    let state = app.clone();
    let commit_state = state.clone();
    let (t, _) = app
        .db
        .publish(move |tx| {
            let thread = find(tx, &id)?;
            require(
                thread.config_version == prior.config_version
                    && thread.project_id == prior.project_id,
                Code::CONFLICT,
            )?;
            if placement_changed {
                require(Arc::ptr_eq(&state.config.borrow().resolved, &snapshot.resolved), Code::CONFLICT)?;
                idle_tree(tx, &id)?;
                if project_changed {
                    require(
                        thread.role != ThreadRole::Worker
                            && (thread.role != ThreadRole::Coordinator || proposed.project_id.is_some())
                            && !tx.query_row("SELECT EXISTS(SELECT 1 FROM threads WHERE coordinator_thread_id=?1 OR parent_thread_id=?1)", [&id], |r| r.get::<_, bool>(0))?,
                        Code::CONFLICT,
                    )?;
                }
                tx.execute("UPDATE thread_configs SET project_id=? WHERE thread_id=?", params![proposed.project_id, id])?;
                tx.execute("UPDATE threads SET git_branch_snapshot_json=NULL WHERE thread_id=?", [&id])?;
            }
            if let Some(controls) = &m.model_controls {
                idle(tx, &id)?;
                crate::model_controls::validate_thread_patch(
                    &state, tx, &snapshot, &proposed, &next, controls,
                )?;
            }
            if scope.workspace_session {
                idle(tx, &id)?;
                require(
                    thread.kind == ThreadKind::Root
                        && thread.role == ThreadRole::Ordinary
                        && !thread.archived,
                    Code::NOT_FOUND,
                )?;
                require(
                    next.agent_runtime == AgentRuntime::Native,
                    Code::UNPROCESSABLE_ENTITY,
                )?;
                crate::acp_scope::environment(false, &next.environment_profile_id)?;
                if workspace_rebind(tx, &thread, &next)? {
                    tx.execute("DELETE FROM acp_sessions WHERE thread_id=?", [&id])?;
                }
            } else {
                crate::acp::preserve_association(tx, &id, association.as_ref())?;
            }
            patch_config(tx, &id, m.expected_config_version, &next)?;
            let prediction = if project_changed {
                let generation = tx.query_row(
                    "UPDATE threads SET prediction_generation=prediction_generation+1
                    WHERE thread_id=? RETURNING prediction_generation",
                    [&id],
                    |row| row.get(0),
                )?;
                let effect = crate::drafts::clear_prediction(tx, format!("thread:{id}"))?;
                Some((generation, effect))
            } else {
                None
            };
            Ok((find(tx, &id)?, prediction))
        }, move |(thread, prediction)| {
            if let Some((generation, effect)) = prediction {
                commit_state.auxiliary.cancel_before(&thread.thread_id, *generation);
                commit_state.hub.guest_authority_changed();
                if let Some(effect) = effect {
                    effect.publish(&commit_state.hub);
                }
            }
            drop(draft);
        })
        .await?;
    if scope.workspace_session {
        app.acp.clear(&t.thread_id).await;
    }
    app.hub.invalidate("thread", &t.thread_id);
    Ok(Json(t))
}
#[derive(Deserialize)]
struct DeleteQuery {
    expected_metadata_version: u64,
    #[serde(default)]
    stop_active: bool,
    #[serde(default)]
    cascade_workers: bool,
}
async fn remove(
    State(app): State<Shared>,
    Path(id): Path<String>,
    Query(v): Query<DeleteQuery>,
) -> ApiResult<Code> {
    crate::retention::remove(
        &app,
        id,
        v.expected_metadata_version,
        v.stop_active,
        v.cascade_workers,
    )
    .await?;
    Ok(Code::NO_CONTENT)
}
async fn clear(
    State(app): State<Shared>,
    Path(id): Path<String>,
    Json(f): Json<HeadFence>,
) -> ApiResult<Json<Thread>> {
    let _admission = app.thread_bus.lock(&id).await;
    let _guard = app.acp.lock(&id).await;
    let draft = app.runs.lock_draft(&format!("thread:{id}")).await;
    let state = app.clone();
    let (t,_,_,_) = app
        .db
        .publish(move |tx| {
            fenced(tx, &id, &f)?;
            idle_tree(tx, &id)?;
            crate::retention::retire_pin(tx, &id, None)?;
            crate::retention::retire_turn_cuts(tx, &id)?;
            crate::runs::pending::clear(tx, &id)?;
            let retired_schedules = crate::checkpoint::retire_selected_handoff(tx, &id)?;
            tx.execute("DELETE FROM acp_sessions WHERE thread_id=?", [&id])?;
            tx.execute("DELETE FROM codeact_state WHERE thread_id=?", [&id])?;
            tx.execute(
                "UPDATE threads
                 SET selected_cut_id=NULL, selected_checkpoint_digest=NULL,
                 selected_state_pin_id=NULL, last_primary_input_tokens=NULL, context_limit=NULL, lineage_id=?, writer_epoch=writer_epoch+1,
                 base_revision=0, history_revision=history_revision+1, prediction_generation=prediction_generation+1, updated_at=?
                 WHERE thread_id=?",
                params![new_id("lineage"), now()?, id],
            )?;
            crate::thread_bus::discard_stale_mail(tx, &id)?;
            let prediction = crate::drafts::clear_prediction(tx, format!("thread:{id}"))?;
            let generation = tx.query_row("SELECT prediction_generation FROM threads WHERE thread_id=?",[&id],|r|r.get(0))?;
            Ok((find(tx, &id)?,generation,prediction,retired_schedules))
        },move |(thread,generation,prediction,retired_schedules)| {
            for id in retired_schedules { crate::schedules::changed(&state, id); }
            state.auxiliary.cancel_title(&thread.thread_id);
            state.auxiliary.cancel_before(&thread.thread_id,*generation);
            if let Some(effect) = prediction { effect.publish(&state.hub); }
            drop(draft);
        })
        .await?;
    app.acp.clear(&t.thread_id).await;
    app.hub.invalidate("thread", &t.thread_id);
    Ok(Json(t))
}
#[derive(Deserialize)]
pub(crate) struct AttachmentQuery {
    filename: Option<String>,
    media_type: Option<String>,
}

async fn upload(
    State(app): State<Shared>,
    Path(id): Path<String>,
    Query(meta): Query<AttachmentQuery>,
    bytes: Bytes,
) -> ApiResult<(Code, Json<Attachment>)> {
    upload_authorized(app, id, meta, bytes, None).await
}

pub(crate) fn valid_attachment_filename(value: &str) -> bool {
    !value.is_empty() && value.len() <= 255 && !value.contains(char::is_control)
}

pub(crate) fn valid_attachment_media_type(value: &str) -> bool {
    value.len() <= 255
        && value.contains('/')
        && !value.contains(char::is_whitespace)
        && !value.contains(char::is_control)
}

pub(crate) async fn upload_authorized(
    app: Shared,
    id: String,
    meta: AttachmentQuery,
    bytes: Bytes,
    guest: Option<crate::sharing::GuestSession>,
) -> ApiResult<(Code, Json<Attachment>)> {
    require(
        meta.filename
            .as_deref()
            .is_none_or(valid_attachment_filename),
        Code::BAD_REQUEST,
    )?;
    require(
        meta.media_type
            .as_deref()
            .is_none_or(valid_attachment_media_type),
        Code::BAD_REQUEST,
    )?;
    let state = app.clone();
    app.tasks
        .spawn(async move { upload_owned(&state, id, meta, bytes, guest).await })
        .await
        .context("attachment task")?
}

async fn upload_owned(
    app: &Shared,
    id: String,
    meta: AttachmentQuery,
    bytes: Bytes,
    guest: Option<crate::sharing::GuestSession>,
) -> ApiResult<(Code, Json<Attachment>)> {
    let _admission = app.thread_bus.lock(&id).await;
    let tid = id.clone();
    app.db
        .read(move |c| {
            require_composer(c, &tid)?;
            require(!find(c, &tid)?.archived, Code::CONFLICT)
        })
        .await?;
    let dir = app.root.join("threads").join(&id).join("attachments");
    let att = new_id("att");
    let dest = dir.join(&att);
    let size = bytes.len();
    let dest = tokio::task::spawn_blocking(move || {
        files::private_dir(&dir)?;
        files::publish(&dest, &bytes)?;
        Ok::<_, anyhow::Error>(dest)
    })
    .await
    .context("attachment")?
    .context("stage")?;
    let attachment = Attachment {
        attachment_id: att,
        size,
        filename: meta.filename,
        media_type: meta.media_type,
    };
    let stored = attachment.clone();
    let authority = app.clone();
    let result = app.db.write(move |tx| {
        if let Some(guest) = guest { guest.thread(tx, &authority, &id, true, true)?; }
        require_composer(tx, &id)?;
        require(!find(tx, &id)?.archived, Code::CONFLICT)?;
        tx.execute(
            "INSERT INTO attachments(attachment_id,thread_id,size,filename,media_type) VALUES(?,?,?,?,?)",
            params![stored.attachment_id, id, stored.size, stored.filename, stored.media_type],
        )?;
        Ok(())
    }).await;
    if result.is_err() {
        let _ = tokio::fs::remove_file(dest).await;
    }
    result?;
    Ok((Code::CREATED, Json(attachment)))
}
pub fn attachment(c: &Connection, id: &str, att: &str) -> Result<Attachment> {
    c.query_row(
        "SELECT size,filename,media_type FROM attachments WHERE thread_id=? AND attachment_id=?",
        [id, att],
        |r| {
            Ok(Attachment {
                attachment_id: att.into(),
                size: r.get(0)?,
                filename: r.get(1)?,
                media_type: r.get(2)?,
            })
        },
    )
    .optional()?
    .ok_or_else(|| fail(Code::NOT_FOUND))
}
async fn download(
    State(app): State<Shared>,
    Path((id, att)): Path<(String, String)>,
) -> ApiResult<impl axum::response::IntoResponse> {
    let file = app
        .root
        .join("threads")
        .join(&id)
        .join("attachments")
        .join(&att);
    let _admission = app.thread_bus.lock(&id).await;
    app.db
        .read(move |c| {
            find_visible(c, &id)?;
            attachment(c, &id, &att)
        })
        .await?;
    let bytes = tokio::task::spawn_blocking(move || std::fs::read(file))
        .await
        .context("attachment")?
        .context("read")?;
    Ok(attachment_response(bytes))
}

pub(crate) fn attachment_response(bytes: Vec<u8>) -> axum::response::Response {
    let image = if bytes.starts_with(b"\x89PNG\r\n\x1a\n") {
        Some("image/png")
    } else if bytes.starts_with(b"\xff\xd8\xff") {
        Some("image/jpeg")
    } else if bytes.starts_with(b"GIF87a") || bytes.starts_with(b"GIF89a") {
        Some("image/gif")
    } else if bytes.starts_with(b"RIFF") && bytes.get(8..12) == Some(b"WEBP") {
        Some("image/webp")
    } else {
        None
    };
    (
        [
            (
                header::CONTENT_TYPE,
                image.unwrap_or("application/octet-stream"),
            ),
            (
                header::CONTENT_DISPOSITION,
                if image.is_some() {
                    "inline"
                } else {
                    "attachment"
                },
            ),
            (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
        ],
        bytes,
    )
        .into_response()
}
