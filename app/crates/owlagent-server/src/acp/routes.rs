//! ACP peer discovery, session setup, and option routes.
use super::{
    Options, Plan,
    driver::AcpWindow,
    plan::{Launch, executable, preset_command, validate_peer_options},
    pool::Peer,
};
use crate::{
    acp_side_fork::Candidate,
    config::{AcpPreset, Config},
    http::{ApiResult, Shared, fail, require},
    now, threads,
};
use anyhow::{Context, Result};
use axum::{
    Json, Router,
    extract::{Path as RoutePath, State},
    http::StatusCode as Code,
    routing::{get, post},
};
use owlagent::harness::subagents::acp::ForkOutcome;
use owlagent_protocol::{
    AcpOptions, AcpOptionsUpdate, AcpPresetStatus, AcpProbe, AcpSessionSetup, AgentRuntime, Thread,
    ThreadConfig, ThreadKind, ThreadRole,
};
use rusqlite::params;
use std::time::Duration;
use tokio::time::Instant;

pub fn routes() -> Router<Shared> {
    Router::new()
        .route("/acp/presets", get(presets))
        .route("/agents/{id}/acp/probe", post(probe))
        .route("/threads/{id}/acp/session", post(setup_session))
        .route(
            "/threads/{id}/acp/options",
            get(get_options).put(put_options),
        )
}

async fn presets() -> Json<Vec<AcpPresetStatus>> {
    Json(
        AcpPreset::ALL
            .into_iter()
            .map(|preset| {
                let detected_path = preset_command(preset)
                    .and_then(|(command, _)| executable(command))
                    .map(|path| path.to_string_lossy().into_owned());
                AcpPresetStatus {
                    preset,
                    installed: detected_path.is_some(),
                    detected_path,
                }
            })
            .collect(),
    )
}

async fn probe(
    State(app): State<Shared>,
    RoutePath(id): RoutePath<String>,
) -> ApiResult<Json<AcpProbe>> {
    let snapshot = app.config.borrow().clone();
    let agent = snapshot
        .resolved
        .root
        .agents
        .get(&id)
        .cloned()
        .ok_or_else(|| fail(Code::NOT_FOUND))?;
    require(
        agent.runtime() == AgentRuntime::Acp,
        Code::UNPROCESSABLE_ENTITY,
    )?;
    let state = app.clone();
    let result = app
        .tasks
        .spawn(async move {
            let cwd = tempfile::tempdir_in(&state.root)?;
            let key = threads::new_id("acp_probe");
            let launch = Launch::new(&agent, &key, &id, cwd.path().to_owned(), "local")?;
            let plan = Plan::bind(&state, &snapshot, &agent, launch, &Options::new(), None)?;
            let window = AcpWindow {
                deadline: Instant::now() + Duration::from_secs(10),
                cancel: state.stop.clone(),
            };
            let mut result = AcpProbe::default();
            if let Ok(peer) = plan
                .connect_fresh(
                    &state,
                    None,
                    Some(&window),
                    None,
                    Some(&mut result.auth_methods),
                )
                .await
            {
                result.available = true;
                result.config_options = peer.client.config_options().to_vec();
                state.acp.retire(peer).await;
            }
            Ok::<_, anyhow::Error>(result)
        })
        .await
        .context("ACP probe task")?;
    Ok(Json(result.unwrap_or_default()))
}

async fn get_options(
    State(app): State<Shared>,
    RoutePath(id): RoutePath<String>,
) -> ApiResult<Json<AcpOptions>> {
    options(app, id, None).await
}

async fn put_options(
    State(app): State<Shared>,
    RoutePath(id): RoutePath<String>,
    Json(update): Json<AcpOptionsUpdate>,
) -> ApiResult<Json<AcpOptions>> {
    options(app, id, Some(update)).await
}

pub(crate) async fn fork_workspace(
    app: &Shared,
    source: Thread,
    request: owlagent_protocol::ForkThread,
    workspace: Option<owlagent_protocol::SessionWorkspace>,
) -> Result<Thread> {
    // The fork route holds the source's Thread admission gate.
    let _guard = app.acp.lock(&source.thread_id).await;
    let snapshot = app.config.borrow().clone();
    require(
        source.kind == ThreadKind::Root && source.role == ThreadRole::Ordinary && !source.archived,
        Code::NOT_FOUND,
    )?;
    let roots = if let Some(workspace) = workspace {
        crate::acp_scope::environment(true, &source.config.environment_profile_id)?;
        require(
            workspace
                .agent_id
                .as_ref()
                .is_none_or(|agent| agent == &source.config.agent_id)
                && workspace
                    .environment_profile_id
                    .as_deref()
                    .is_none_or(|env| env == "local")
                && workspace.model_id.is_none(),
            Code::UNPROCESSABLE_ENTITY,
        )?;
        let roots = crate::acp_scope::workspace(workspace.roots)?;
        validate_saved_cwd(&source, &snapshot, &roots)?;
        Some(roots)
    } else {
        None
    };
    let prior = Plan::prepare(app, &snapshot, &source).await?;
    let candidate = Candidate::select(app, &source, &prior.key.configuration, &prior.generation)
        .await?
        .ok_or_else(|| fail(Code::CONFLICT))?;
    let mut target = source.clone();
    target.thread_id = threads::new_id("thread");
    if let Some(roots) = &roots {
        target.config.workspace_roots.clone_from(roots);
    }
    let append = request.system_prompt_append.as_deref();
    require(
        append.is_none_or(|text| !text.trim().is_empty() && text.len() <= 64 * 1024),
        Code::UNPROCESSABLE_ENTITY,
    )?;
    let mut plan = Plan::prepare_scoped(
        app,
        &snapshot,
        &target,
        roots.as_deref(),
        append,
        request.acp_ancestry.as_deref().unwrap_or_default(),
    )
    .await?;
    require(candidate.valid().await?, Code::CONFLICT)?;
    let mut peer = plan
        .connect_fresh(app, None, None, Some(candidate.setup(false)), None)
        .await
        .map_err(|_| fail(Code::BAD_GATEWAY))?;
    let result = async {
        require(peer.client.fork_outcome() == ForkOutcome::Forked, Code::BAD_GATEWAY)?;
        validate_peer_options(peer.client.config_options(), &request.acp_options)?;
        plan.options.extend(request.acp_options.clone());
        target.config.acp_options.extend(request.acp_options.clone());
        let overrides = serde_json::to_string(&target.config.acp_options)?;
        plan.apply_options(&mut peer).await.map_err(|_| fail(Code::UNPROCESSABLE_ENTITY))?;
        let association = peer.association.clone().context("missing forked ACP association")?;
        let options = serde_json::to_string(peer.client.config_options())?;
        let destination = target.thread_id.clone();
        let display = crate::runs::fork_display::ForkDisplay::stage(app, &source.thread_id, &destination, None).await?;
        let staged = display.copied_paths();
        let result = app.db.write(move |tx| {
            let current = threads::fenced(tx, &source.thread_id, &request.head)?;
            require(!current.archived && current.kind == ThreadKind::Root && current.role == ThreadRole::Ordinary && candidate.valid_tx(tx)?, Code::CONFLICT)?;
            let dest = association.key.thread.as_str();
            threads::copy_workspace(tx, &source.thread_id, dest, &target.config.workspace_roots)?;
            tx.execute("UPDATE threads SET history_revision=? WHERE thread_id=?", params![source.history_revision+1,dest])?;
            display.commit(tx, dest)?;
            tx.execute("UPDATE thread_configs SET acp_options_json=? WHERE thread_id=?", params![overrides, dest])?;
            tx.execute(
                "INSERT INTO acp_sessions(thread_id,agent_id,config_digest,peer_session_id,options_json,updated_at,control_baseline_json,memory_state_json)
                 VALUES(?1,?2,?3,?4,?5,?6,
                    coalesce((SELECT control_baseline_json FROM acp_sessions WHERE thread_id=?7),'{}'),
                    coalesce((SELECT memory_state_json FROM acp_sessions WHERE thread_id=?7),'{}'))",
                params![dest, association.key.peer, association.key.configuration, association.session_id, options, now()?, source.thread_id],
            )?;
            threads::find(tx, dest)
        }).await;
        crate::runs::fork_display::discard_on_error(app, destination, staged, result).await
    }.await;
    if let Ok(thread) = &result {
        app.acp.put(peer, plan.generation).await;
        app.hub.invalidate("thread", &thread.thread_id);
    } else {
        app.acp.retire(peer).await;
    }
    result
}

async fn setup_session(
    State(app): State<Shared>,
    RoutePath(id): RoutePath<String>,
    Json(setup): Json<AcpSessionSetup>,
) -> ApiResult<Json<AcpOptions>> {
    let state = app.clone();
    let options = app
        .tasks
        .spawn(async move { open_scoped(&state, id, setup).await })
        .await
        .context("ACP setup task")??;
    Ok(Json(options))
}

fn validate_saved_cwd(thread: &Thread, snapshot: &Config, roots: &[String]) -> Result<()> {
    let saved = crate::acp_scope::saved_roots(thread, &snapshot.projects)
        .first()
        .ok_or_else(|| fail(Code::NOT_FOUND))?;
    let cwd = crate::acp_scope::workspace(vec![saved.clone()])?;
    require(roots[0] == cwd[0], Code::UNPROCESSABLE_ENTITY)
}

async fn open_scoped(app: &Shared, id: String, setup: AcpSessionSetup) -> Result<AcpOptions> {
    let _admission = app.thread_bus.lock(&id).await;
    let _guard = app.acp.lock(&id).await;
    let tid = id.clone();
    let roots = crate::acp_scope::workspace(setup.workspace_roots)?;
    let version = setup.expected_config_version;
    let snapshot = app.config.borrow().clone();
    let root_config = snapshot.resolved.clone();
    let has_patch = setup.config_patch.is_some();
    let (configured, rebind) = app
        .db
        .read(move |db| {
            threads::idle(db, &tid)?;
            let mut thread = threads::find(db, &tid)?;
            require(
                thread.kind == ThreadKind::Root
                    && thread.role == ThreadRole::Ordinary
                    && !thread.archived,
                Code::NOT_FOUND,
            )?;
            let mut rebind = false;
            if let Some(patch) = &setup.config_patch {
                let next = threads::preview_config(&root_config.root, &thread, patch)?;
                rebind = threads::workspace_rebind(db, &thread, &next)?;
                thread.config = next;
            }
            require(
                thread.config.agent_runtime == AgentRuntime::Acp,
                Code::UNPROCESSABLE_ENTITY,
            )?;
            require(
                u64::try_from(thread.config_version)? == version,
                Code::CONFLICT,
            )?;
            crate::acp_scope::environment(true, &thread.config.environment_profile_id)?;
            Ok((thread, rebind))
        })
        .await?;
    require(
        setup
            .system_prompt_append
            .as_ref()
            .is_none_or(|text| !text.trim().is_empty() && text.len() <= 64 * 1024),
        Code::UNPROCESSABLE_ENTITY,
    )?;
    validate_saved_cwd(&configured, &snapshot, &roots)?;
    let mut plan = Plan::prepare_scoped(
        app,
        &snapshot,
        &configured,
        Some(&roots),
        setup.system_prompt_append.as_deref(),
        setup.acp_ancestry.as_deref().unwrap_or_default(),
    )
    .await?;
    let existing = if rebind {
        None
    } else {
        plan.existing(app).await?
    };
    let mut peer = match app
        .acp
        .take_for_setup(&plan, existing.as_ref(), &setup.options)?
    {
        Some(peer) => peer,
        None => plan
            .connect_fresh(app, existing, None, None, None)
            .await
            .map_err(|_| fail(Code::BAD_GATEWAY))?,
    };
    let result = scoped_options(
        app,
        version,
        configured.config,
        setup.options,
        has_patch,
        &mut plan,
        &mut peer,
    )
    .await;
    if result.is_ok() {
        app.acp.clear(&id).await;
        app.acp.put(peer, plan.generation).await;
        app.hub.invalidate("thread", &id);
    } else {
        app.acp.retire(peer).await;
    }
    result
}

async fn scoped_options(
    app: &Shared,
    version: u64,
    mut config: ThreadConfig,
    options: Options,
    has_patch: bool,
    plan: &mut Plan,
    peer: &mut Peer,
) -> Result<AcpOptions> {
    validate_peer_options(peer.client.config_options(), &options)?;
    plan.options.extend(options.clone());
    let changed = has_patch
        || options
            .iter()
            .any(|(id, value)| config.acp_options.get(id) != Some(value));
    config.acp_options.extend(options);
    plan.apply_options(peer)
        .await
        .map_err(|_| fail(Code::UNPROCESSABLE_ENTITY))?;
    let config_options = peer.client.config_options().to_vec();
    let encoded = serde_json::to_string(&config_options)?;
    let association = peer
        .association
        .clone()
        .context("missing ACP association")?;
    let overrides = config.acp_options.clone();
    app.db.write(move |tx| {
        let id = association.key.thread.as_str();
        threads::idle(tx, id)?;
        let thread = threads::find(tx, id)?;
        require(u64::try_from(thread.config_version)? == version && !thread.archived, Code::CONFLICT)?;
        if changed {
            if threads::workspace_rebind(tx, &thread, &config)? {
                tx.execute("DELETE FROM acp_sessions WHERE thread_id=?", [id])?;
            }
            threads::patch_config(tx, id, version, &config)?;
        }
        let count = tx.execute(
            "INSERT INTO acp_sessions(thread_id,agent_id,config_digest,peer_session_id,options_json,updated_at)
             VALUES (?,?,?,?,?,?) ON CONFLICT(thread_id) DO UPDATE SET options_json=excluded.options_json, updated_at=excluded.updated_at
             WHERE acp_sessions.agent_id=excluded.agent_id AND acp_sessions.config_digest=excluded.config_digest
             AND acp_sessions.peer_session_id=excluded.peer_session_id",
            params![id, association.key.peer, association.key.configuration, association.session_id, encoded, now()?],
        )?;
        require(count == 1, Code::CONFLICT)
    }).await?;
    Ok(AcpOptions {
        config_version: version + u64::from(changed),
        overrides,
        config_options,
    })
}

async fn options(
    app: Shared,
    id: String,
    update: Option<AcpOptionsUpdate>,
) -> ApiResult<Json<AcpOptions>> {
    // An abandoned HTTP response must not abandon mutation of a live peer.
    let state = app.clone();
    let options = app
        .tasks
        .spawn(async move {
            let app = state;
            let _admission = app.thread_bus.lock(&id).await;
            let _guard = app.acp.lock(&id).await;
            let tid = id.clone();
            let mut thread = app
                .db
                .read(move |db| {
                    threads::require_root(db, &tid)?;
                    let t = threads::find(db, &tid)?;
                    require(
                        t.config.agent_runtime == AgentRuntime::Acp,
                        Code::UNPROCESSABLE_ENTITY,
                    )?;
                    threads::idle(db, &tid)?;
                    Ok(t)
                })
                .await?;
            let mut version = u64::try_from(thread.config_version)?;
            if let Some(update) = &update {
                require(version == update.expected_config_version, Code::CONFLICT)?;
                thread.config.acp_options.extend(update.options.clone());
            }
            let snapshot = app.config.borrow().clone();
            let plan = Plan::prepare(&app, &snapshot, &thread).await?;
            let existing = plan.existing(&app).await?;
            let mut peer = plan
                .connect(&app, existing.clone(), None)
                .await
                .map_err(|_| fail(Code::BAD_GATEWAY))?;
            let result: Result<AcpOptions> = async {
                plan.apply_options(&mut peer)
                    .await
                    .map_err(|_| fail(Code::UNPROCESSABLE_ENTITY))?;
                let config_options = peer.client.config_options().to_vec();
                if update.is_some() {
                    let key = id.clone();
                    let config = thread.config.clone();
                    let encoded = serde_json::to_string(&config_options)?;
                    app.db
                        .write(move |tx| {
                            threads::idle(tx, &key)?;
                            threads::patch_config(tx, &key, version, &config)?;
                            tx.execute(
                                "UPDATE acp_sessions SET options_json=? WHERE thread_id=?",
                                params![encoded, key],
                            )?;
                            Ok(())
                        })
                        .await?;
                    version += 1;
                    app.hub.invalidate("thread", &id);
                }
                Ok(AcpOptions {
                    config_version: version,
                    overrides: thread.config.acp_options,
                    config_options,
                })
            }
            .await;
            if result.is_ok() && existing.is_some() {
                app.acp.put(peer, plan.generation).await;
            } else {
                app.acp.retire(peer).await;
            }
            result
        })
        .await
        .context("ACP options task")??;
    Ok(Json(options))
}
