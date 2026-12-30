//! The supervisor owns the stream, not the request or any attached surface.
use crate::{
    acp,
    checkpoint::{self, Owner},
    collaboration,
    display::Projection,
    drafts, goal,
    http::{ApiResult, Shared, fail, require},
    mcp, now, subagents,
    thread_bus::{self, ThreadBus},
    threads::{self, new_id},
};
use anyhow::{Context, Result, ensure};
use axum::{
    Json, Router,
    extract::{Path, Query, State},
    http::{HeaderMap, StatusCode as Code},
    routing::{get, post},
};
use futures_util::StreamExt;
use owlagent::{
    Agent, CheckpointBinding, Content, EnvironmentCapability, HistoryScope, LineageId,
    ModelBinding, RunAuthority, RunBindings, RunEvent, RunId, RunIdentity, RunInput, RunOverrides,
    RunResult, RunResultView, RunStream, ThreadId, WorkingStateCapability,
    core::{BytesValue, CutId, MediaSource, Message, PrivateNetworkAccess, SubmissionId},
    harness::{
        browser::BrowserTool,
        capability::{
            browser::BrowserCapability,
            builtin::{
                DetectLoopsCapability, FileContextCapability, HandoffCapability,
                RuntimeContextCapability, SkillsCapability, ToolDiscoveryCapability,
                WorkspaceOutlineCapability,
            },
            codeact::{CodeActCapability, CodeActRunner},
            file_memory::FileMemoryCapability,
        },
        checkpoint::{
            BoundaryKind, CheckpointCandidate, CheckpointCompatibility, Frontier,
            PublicationSelection, RestoreRequest,
        },
        environment::Action,
        run::{CheckpointBlobs, HostConfiguration, ModelRequirements, RunDisposition},
        steering::{HandoffMode, SteeringAdmission, SteeringHandle, SteeringOptions},
        subagents::acp::{PromptControls, StopReason},
        tools::{
            ApprovalDecision, DeferredFeedback, DeferredRequestKind, DeferredToolEntry,
            DeferredToolResume, ExternalResult, ThreadOrdering, ToolPermissions,
            UserInteractionCapability,
        },
    },
};
use owlagent_protocol::{
    AgentRuntime, Approval, ConfigPatch, Decision, Run, RunMode, StartRun, Steer, SteerMode, Thread,
};
use rusqlite::{OptionalExtension, params};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, HashMap},
    sync::{Arc, Mutex, Weak},
};
use tokio_util::sync::CancellationToken;

pub fn routes() -> Router<Shared> {
    Router::new()
        .route("/runs", get(list))
        .route("/threads/{id}/runs", post(start))
        .route("/threads/{id}/runs/{run_id}/steer", post(steer))
        .route("/threads/{id}/runs/{run_id}/retry", post(retry))
        .route("/threads/{id}/runs/{run_id}/cancel", post(cancel))
        .route("/threads/{id}/runs/{run_id}/approvals", post(approve))
}
#[derive(Default)]
pub struct RunSupervisor {
    live: Mutex<HashMap<String, Live>>,
    admissions: Mutex<HashMap<String, CancellationToken>>,
    draft_gate: Mutex<HashMap<String, Weak<tokio::sync::Mutex<()>>>>,
}
#[derive(Clone)]
struct Live {
    run: String,
    control: LiveControl,
    cancel: CancellationToken,
}
#[derive(Clone)]
enum LiveControl {
    Native {
        steering: SteeringHandle,
        text: crate::display::SteeringText,
    },
    Acp {
        steering: acp::Steer,
        approval: Arc<acp::AcpApprovalBroker>,
    },
}
impl RunSupervisor {
    pub async fn lock_draft(&self, scope: &str) -> tokio::sync::OwnedMutexGuard<()> {
        let gate = {
            let mut gates = self.draft_gate.lock().unwrap();
            if let Some(gate) = gates.get(scope).and_then(Weak::upgrade) {
                gate
            } else {
                gates.retain(|_, gate| gate.strong_count() != 0);
                let gate = Arc::new(tokio::sync::Mutex::new(()));
                gates.insert(scope.to_owned(), Arc::downgrade(&gate));
                gate
            }
        };
        gate.lock_owned().await
    }

    pub fn count(&self) -> u32 {
        u32::try_from(self.live.lock().unwrap().len()).unwrap_or(u32::MAX)
    }
    pub fn shutdown_if_idle(
        &self,
        stop: &CancellationToken,
        prepare: impl FnOnce() -> Result<()>,
    ) -> Result<bool> {
        let live = self.live.lock().unwrap();
        if !live.is_empty() || stop.is_cancelled() {
            return Ok(false);
        }
        prepare()?;
        stop.cancel();
        Ok(true)
    }
    pub fn cancel_all(&self) {
        for live in self.live.lock().unwrap().values() {
            live.cancel.cancel();
        }
    }
    fn active(&self, id: &str, run: &str) -> Option<Live> {
        self.live
            .lock()
            .unwrap()
            .get(id)
            .filter(|l| l.run == run)
            .cloned()
    }
}
#[derive(serde::Deserialize)]
struct RunFilter {
    #[serde(default)]
    active: bool,
    run_id: Option<String>,
}
async fn list(
    State(app): State<Shared>,
    Query(filter): Query<RunFilter>,
) -> ApiResult<Json<Vec<Run>>> {
    if let Some(id) = &filter.run_id {
        let pending = app.runs.admissions.lock().unwrap().get(id).cloned();
        if let Some(pending) = pending {
            pending.cancelled().await;
        }
    }
    Ok(Json(
        app.db
            .read(move |db| {
                let where_clause = match (filter.run_id.is_some(), filter.active) {
                    (true, true) => "WHERE run_id=? AND ended_at IS NULL",
                    (true, false) => "WHERE run_id=?",
                    (false, true) => "WHERE ended_at IS NULL ORDER BY started_at DESC, run_id DESC",
                    (false, false) => "ORDER BY started_at DESC, run_id DESC LIMIT 200",
                };
                let mut q = db.prepare(&format!(
                    "SELECT run_id, thread_id, status, approval_revision, latest_cut_id, goal_json FROM runs {where_clause}"
                ))?;
                Ok(q.query_map(rusqlite::params_from_iter(filter.run_id), |r| {
                    Ok(Run {
                        run_id: r.get(0)?,
                        thread_id: r.get(1)?,
                        status: r.get(2)?,
                        approval_revision: r.get(3)?,
                        latest_cut_id: r.get(4)?,
                        goal: threads::json_field(r, 5, "null")?,
                    })
                })?
                .collect::<rusqlite::Result<_>>()?)
            })
            .await?,
    ))
}
async fn input(
    app: &Shared,
    id: String,
    input_id: String,
    parts: Vec<Value>,
) -> Result<(RunInput, Option<String>)> {
    let root = app.root.clone();
    app.db
        .read(move |c| {
            require(
                !parts.is_empty() && parts.len() <= 64 && !input_id.is_empty(),
                Code::BAD_REQUEST,
            )?;
            let mut content = vec![];
            let mut attachments = Vec::new();
            let mut size = 0;
            for part in parts {
                if let Some(text) = part.as_str().or_else(|| part["text"].as_str()) {
                    require(!text.is_empty(), Code::BAD_REQUEST)?;
                    content.push(Content::Text(text.into()));
                } else if let Some(att) = part["attachment_id"].as_str() {
                    let metadata = threads::attachment(c, &id, att)?;
                    let bytes = std::fs::read(
                        root.join("threads").join(&id).join("attachments").join(att),
                    )?;
                    size += bytes.len();
                    require(size <= 20 * 1024 * 1024, Code::PAYLOAD_TOO_LARGE)?;
                    let media_type = metadata
                        .media_type
                        .or_else(|| part["media_type"].as_str().map(str::to_owned))
                        .unwrap_or_else(|| "application/octet-stream".into());
                    let filename = metadata
                        .filename
                        .or_else(|| part["name"].as_str().map(str::to_owned));
                    attachments.push(filename.clone().unwrap_or_else(|| media_type.clone()));
                    let source = MediaSource::Bytes(BytesValue::Inline(bytes.into()));
                    content.push(if media_type.starts_with("image/") {
                        Content::Image {
                            media_type,
                            source,
                            detail: None,
                        }
                    } else {
                        Content::Document {
                            media_type,
                            source,
                            display_name: filename,
                        }
                    });
                } else {
                    return Err(fail(Code::BAD_REQUEST));
                }
            }
            let excerpt = (!attachments.is_empty()).then(|| attachments.join(", "));
            Ok((RunInput::keyed("owner", input_id, content), excerpt))
        })
        .await
}
pub(crate) fn reserved_run(headers: &HeaderMap) -> Result<Option<String>> {
    let Some(header) = headers.get(owlagent_protocol::RUN_RESERVATION_HEADER) else {
        return Ok(None);
    };
    let value = header.to_str().map_err(|_| fail(Code::BAD_REQUEST))?;
    let suffix = value
        .strip_prefix("run_")
        .ok_or_else(|| fail(Code::BAD_REQUEST))?;
    require(
        suffix.len() == 32
            && suffix
                .bytes()
                .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase()),
        Code::BAD_REQUEST,
    )?;
    Ok(Some(value.to_owned()))
}

async fn start(
    State(app): State<Shared>,
    Path(id): Path<String>,
    headers: HeaderMap,
    Json(start): Json<StartRun>,
) -> ApiResult<(Code, Json<Run>)> {
    let _gate = app.thread_bus.lock(&id).await;
    let reserved = reserved_run(&headers)?;
    if let Some(predecessor) = start.goal_predecessor {
        require(
            start.parts.is_empty() && start.mode.is_none() && reserved.is_some(),
            Code::BAD_REQUEST,
        )?;
        return Ok((
            Code::ACCEPTED,
            Json(advance_goal(app.clone(), id, predecessor, reserved).await?),
        ));
    }
    require(
        start.max_iterations.is_none() || start.mode == Some(RunMode::Goal),
        Code::BAD_REQUEST,
    )?;
    let workspace_roots = start
        .workspace_roots_override
        .map(crate::acp_scope::workspace)
        .transpose()?;
    require(
        start
            .system_prompt_append
            .as_ref()
            .is_none_or(|s| !s.trim().is_empty() && s.len() <= 64 * 1024),
        Code::UNPROCESSABLE_ENTITY,
    )?;
    let (prompt, excerpt) = input(&app, id.clone(), new_id("input"), start.parts.clone()).await?;
    let goal = if start.mode == Some(RunMode::Goal) {
        let mut goal = goal::start(input_text(&prompt), start.max_iterations)?;
        if start.acp_ancestry.is_some()
            && workspace_roots.is_some()
            && let Some(root) = &reserved
        {
            require(app.hub.owns_goal(&id, root), Code::CONFLICT)?;
            goal.prompt_run_id = Some(root.clone());
        }
        Some(goal)
    } else {
        None
    };
    let key = id.clone();
    let mailbox = app.db.read(move |db| thread_bus::pending(db, &key)).await?;
    let connection_bound = workspace_roots.is_some()
        || start.system_prompt_append.is_some()
        || start.acp_ancestry.is_some()
        || goal
            .as_ref()
            .is_some_and(|goal| goal.prompt_run_id.is_some());
    let plan = Offer {
        run_id: reserved,
        prompt: Some(prompt),
        patch: start.config_patch,
        workspace_roots,
        system_prompt_append: start.system_prompt_append,
        acp_ancestry: start.acp_ancestry,
        model: start.run_model_id.clone(),
        draft: start.consume_draft_revision,
        authored: Some(AuthoredInput {
            parts: start.parts,
            model: start.run_model_id,
            mode: start.mode,
            max_iterations: start.max_iterations,
            excerpt,
            connection_bound,
        }),
        mailbox,
        goal,
        ..Offer::default()
    };
    Ok((Code::ACCEPTED, Json(spawn(app, id, plan).await?)))
}

async fn retry(
    State(app): State<Shared>,
    Path((id, run)): Path<(String, String)>,
) -> ApiResult<(Code, Json<Run>)> {
    let _gate = app.thread_bus.lock(&id).await;
    let key = id.clone();
    let old = run.clone();
    let mut authored = app
        .db
        .read(move |db| {
            let thread = threads::find(db, &key)?;
            require(
                thread.retryable_run_id.as_deref() == Some(&old),
                Code::CONFLICT,
            )?;
            let raw: String =
                db.query_row("SELECT input_json FROM runs WHERE run_id=?", [old], |r| {
                    r.get(0)
                })?;
            Ok(serde_json::from_str::<AuthoredInput>(&raw)?)
        })
        .await?;
    let (prompt, excerpt) =
        input(&app, id.clone(), new_id("input"), authored.parts.clone()).await?;
    authored.excerpt = excerpt;
    let goal = if authored.mode == Some(RunMode::Goal) {
        Some(goal::start(input_text(&prompt), authored.max_iterations)?)
    } else {
        None
    };
    let key = id.clone();
    let mailbox = app.db.read(move |db| thread_bus::pending(db, &key)).await?;
    let plan = Offer {
        model: authored.model.clone(),
        authored: Some(authored),
        retry: Some(run),
        goal,
        mailbox,
        prompt: Some(prompt),
        ..Offer::default()
    };
    Ok((Code::ACCEPTED, Json(spawn(app, id, plan).await?)))
}

pub fn start_mailbox(
    app: Shared,
    id: String,
    mailbox: Vec<thread_bus::Pending>,
    goal: Option<owlagent_protocol::GoalView>,
    carry_goal: bool,
) -> owlagent::BoxFuture<'static, Result<Run>> {
    Box::pin(spawn(app, id, mailbox_offer(mailbox, goal, carry_goal)))
}

fn mailbox_offer(
    mailbox: Vec<thread_bus::Pending>,
    goal: Option<owlagent_protocol::GoalView>,
    carry_goal: bool,
) -> Offer {
    let prompt = if mailbox.is_empty() {
        "Verify progress toward the active goal.".to_owned()
    } else {
        thread_bus::message_block(&mailbox)
    };
    Offer {
        prompt: Some(RunInput::keyed_text("thread_bus", new_id("input"), prompt)),
        mailbox,
        automatic: true,
        carry_goal,
        goal,
        ..Offer::default()
    }
}

async fn advance_goal(
    app: Shared,
    id: String,
    predecessor: String,
    reserved: Option<String>,
) -> Result<Run> {
    let key = id.clone();
    let prior = predecessor.clone();
    let (goal, mailbox) = app
        .db
        .read(move |db| {
            let thread = threads::find(db, &key)?;
            require(
                !thread.archived && goal::prompt_head(db, &thread, &prior)?,
                Code::CONFLICT,
            )?;
            let next = goal::next(db, &thread)?.ok_or_else(|| fail(Code::CONFLICT))?;
            Ok((next, thread_bus::pending(db, &key)?))
        })
        .await?;
    require(
        goal.prompt_run_id
            .as_ref()
            .is_some_and(|root| app.hub.owns_goal(&id, root)),
        Code::CONFLICT,
    )?;
    let mut offer = mailbox_offer(mailbox, Some(goal), false);
    offer.run_id = reserved;
    offer.goal_predecessor = Some(predecessor);
    spawn(app, id, offer).await
}

#[derive(serde::Serialize, serde::Deserialize)]
struct AuthoredInput {
    parts: Vec<Value>,
    model: Option<String>,
    mode: Option<RunMode>,
    max_iterations: Option<u32>,
    excerpt: Option<String>,
    #[serde(default)]
    connection_bound: bool,
}

async fn approve(
    State(app): State<Shared>,
    Path((id, run)): Path<(String, String)>,
    headers: HeaderMap,
    Json(a): Json<Approval>,
) -> ApiResult<Json<Run>> {
    let _gate = app.thread_bus.lock(&id).await;
    let reserved = reserved_run(&headers)?;
    require_prompt_owner(&app, &id, &run, reserved.is_some()).await?;
    if let Some(Live {
        control: LiveControl::Acp { approval, .. },
        ..
    }) = app.runs.active(&id, &run)
    {
        return Ok(Json(
            app.tasks
                .spawn(async move { approval.respond(a).await })
                .await
                .context("ACP approval")??,
        ));
    }
    let plan = Offer {
        run_id: reserved,
        recovery: None,
        prompt: None,
        patch: None,
        approval: Some((run, a)),
        model: None,
        draft: None,
        ..Offer::default()
    };
    Ok(Json(spawn(app, id, plan).await?))
}

pub fn start_child(
    app: Shared,
    child: subagents::Admission,
    snapshot: crate::config::Config,
    prompt: RunInput,
    acp_ancestry: Option<Vec<String>>,
) -> owlagent::BoxFuture<'static, Result<Run>> {
    Box::pin(spawn(
        app,
        child.thread.thread_id.clone(),
        Offer {
            acp_ancestry,
            child: Some(child),
            snapshot: Some(snapshot),
            prompt: Some(prompt),
            ..Offer::default()
        },
    ))
}

#[derive(Default)]
struct Offer {
    run_id: Option<String>,
    acp_ancestry: Option<Vec<String>>,
    workspace_roots: Option<Vec<String>>,
    system_prompt_append: Option<String>,
    recovery: Option<String>,
    prompt: Option<RunInput>,
    patch: Option<ConfigPatch>,
    approval: Option<(String, Approval)>,
    model: Option<String>,
    draft: Option<u64>,
    child: Option<subagents::Admission>,
    snapshot: Option<crate::config::Config>,
    authored: Option<AuthoredInput>,
    retry: Option<String>,
    mailbox: Vec<thread_bus::Pending>,
    automatic: bool,
    carry_goal: bool,
    goal_predecessor: Option<String>,
    silent: Arc<std::sync::atomic::AtomicBool>,
    goal: Option<owlagent_protocol::GoalView>,
}
struct Prepared {
    acp_ancestry: Option<Vec<String>>,
    workspace_roots: Option<Vec<String>>,
    system_prompt_append: Option<String>,
    snapshot: crate::config::Config,
    thread: Thread,
    selection: PublicationSelection,
    cut: Option<Arc<CheckpointCandidate>>,
    model: Option<String>,
    approval: Option<(String, u64)>,
    expected_composition: Option<String>,
    closing: bool,
    limits: Option<owlagent::harness::subagents::PlanLimits>,
    rebind_bytes: Option<Vec<u8>>,
}
#[expect(
    clippy::too_many_lines,
    reason = "prepare an immutable writer offer in one database snapshot"
)]
async fn prepare(app: &Shared, id: String, offer: &Offer) -> Result<Prepared> {
    let prev = offer.approval.as_ref().map(|(run, a)| {
        (
            run.clone(),
            a.expected_cut_id.clone(),
            a.expected_approval_revision,
        )
    });
    let root = app.root.clone();
    let reserved = offer.run_id.clone();
    let snapshot = offer
        .snapshot
        .clone()
        .unwrap_or_else(|| app.config.borrow().clone());
    if let Some(admission) = offer.child.as_ref()
        && admission.predecessor.is_none()
    {
        let config = &admission.thread.config;
        let roots = &config.workspace_roots;
        if !roots.is_empty() {
            crate::acp_scope::environment(
                config.agent_runtime == AgentRuntime::Acp,
                &config.environment_profile_id,
            )?;
        }
        return Ok(Prepared {
            snapshot,
            thread: admission.thread.clone(),
            selection: PublicationSelection {
                scope: HistoryScope {
                    thread_id: ThreadId::new(&id),
                    lineage_id: LineageId::new(new_id("lineage")),
                },
                writer_run: RunId::new(new_id("run")),
                predecessor_cut_id: None,
                base_revision: 0,
                writer_epoch: 1,
            },
            cut: None,
            model: None,
            approval: None,
            expected_composition: None,
            acp_ancestry: offer.acp_ancestry.clone(),
            workspace_roots: (!roots.is_empty()).then(|| roots.clone()),
            system_prompt_append: None,
            closing: false,
            limits: Some(admission.limits.clone()),
            rebind_bytes: None,
        });
    }
    let resumed = offer
        .child
        .as_ref()
        .and_then(|admission| admission.predecessor.clone());
    let child_limits = offer
        .child
        .as_ref()
        .map(|admission| admission.limits.clone());
    let recovery = offer.recovery.clone();
    let goal_continuation = offer.automatic && offer.goal.is_some();
    let closing = matches!(
        offer.approval.as_ref().map(|(_, a)| &a.decision),
        Some(Decision::Cancel)
    );
    let mut p = app
        .db
        .read(move |conn| {
            let thread = threads::find(conn, &id)?;
            let (lineage, base_revision, digest): (String, u64, Option<String>) = conn.query_row(
                "SELECT lineage_id, base_revision, selected_checkpoint_digest
                 FROM threads
                 WHERE thread_id=?",
                [&id],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )?;
            let cut = digest.map(|d| checkpoint::load(&root, &d)).transpose()?;
            if let Some(previous) = &resumed {
                require(
                    thread.selected_cut_id.as_deref() == Some(previous.cut.as_str()),
                    Code::CONFLICT,
                )?;
            }
            let (snapshot, limits) = if let Some(limits) = child_limits {
                (snapshot, Some(limits))
            } else if let Some((limits, generation)) = subagents::options(conn, &id)? {
                require(prev.is_some() || recovery.is_some(), Code::CONFLICT)?;
                let captured = if snapshot.status.generation.as_deref() == Some(&generation) {
                    snapshot
                } else {
                    crate::config::generation(&root, &generation)?
                };
                (captured, Some(limits))
            } else {
                (snapshot, None)
            };
            let approval = if let Some((old, expected, revision)) = prev {
                let expected = expected.ok_or_else(|| fail(Code::CONFLICT))?;
                require(
                    thread.selected_cut_id.as_ref() == Some(&expected),
                    Code::CONFLICT,
                )?;
                require(conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM runs WHERE thread_id=? AND run_id=? AND latest_cut_id=?
                 AND status='waiting_approval' AND ended_at IS NULL AND approval_revision=?)",
                params![id,old,expected,revision], |r|r.get(0))?,Code::CONFLICT)?;
                Some((old, revision))
            } else {
                threads::idle(conn, &id)?;
                None
            };
            let parent = approval.as_ref().map(|a| &a.0).or(recovery.as_ref());
            let mut model = None;
            let mut expected_composition = None;
            let mut scope_hash = None;
            if let Some(parent) = parent {
                expected_composition = Some(conn.query_row(
                    "SELECT composition_digest FROM runs WHERE thread_id=? AND run_id=? AND latest_cut_id=?",
                    params![id, parent, thread.selected_cut_id], |r| r.get::<_, String>(0),
                ).optional()?.ok_or_else(|| fail(Code::CONFLICT))?);
                scope_hash.clone_from(&expected_composition);
            } else if goal_continuation {
                scope_hash = conn.query_row(
                    "SELECT r.composition_digest FROM threads t JOIN runs r ON r.run_id=t.last_completed_run_id
                     WHERE t.thread_id=? AND r.goal_json IS NOT NULL AND r.status='completed'",
                    [&id], |r| r.get(0),
                ).optional()?;
            }
            let mut workspace_roots = None;
            let mut system_prompt_append = None;
            let mut acp_ancestry = None;
            if let Some(hash) = scope_hash {
                let raw = std::fs::read(root.join(format!("cas/compositions/{hash}.json")))?;
                ensure!(checkpoint::hash(&raw) == hash, "composition digest");
                let composition: Value = serde_json::from_slice(&raw)?;
                if expected_composition.is_some() { model = composition["model_id"].as_str().map(str::to_owned); }
                workspace_roots = serde_json::from_value(composition["workspace_roots_override"].clone())?;
                system_prompt_append = composition["system_prompt_append"].as_str().map(str::to_owned);
                acp_ancestry = serde_json::from_value(composition["acp_ancestry"].clone())?;
            }
            let selection = PublicationSelection {
                scope: HistoryScope {
                    thread_id: ThreadId::new(&id),
                    lineage_id: LineageId::new(lineage),
                },
                writer_run: RunId::new(reserved.unwrap_or_else(|| new_id("run"))),
                predecessor_cut_id: thread.selected_cut_id.as_ref().map(CutId::new),
                base_revision,
                writer_epoch: thread.writer_epoch + 1,
            };
            Ok(Prepared {
                snapshot,
                thread,
                selection,
                cut,
                model,
                approval,
                expected_composition,
                acp_ancestry,
                workspace_roots,
                system_prompt_append,
                closing,
                limits,
                rebind_bytes: None,
            })
        })
        .await?;
    if let Some(patch) = &offer.patch {
        p.thread.config = threads::preview_config(&p.snapshot.resolved.root, &p.thread, patch)?;
    }
    if let Some(roots) = &offer.workspace_roots {
        require(
            p.thread.role == owlagent_protocol::ThreadRole::Ordinary && !p.thread.archived,
            Code::CONFLICT,
        )?;
        require(
            p.thread
                .config
                .workspace_roots
                .first()
                .is_none_or(|cwd| Some(cwd) == roots.first()),
            Code::UNPROCESSABLE_ENTITY,
        )?;
        p.workspace_roots = Some(roots.clone());
    }
    if offer.child.is_some() && !p.thread.config.workspace_roots.is_empty() {
        p.workspace_roots = Some(p.thread.config.workspace_roots.clone());
    }
    p.acp_ancestry = p.acp_ancestry.or_else(|| offer.acp_ancestry.clone());
    p.system_prompt_append = p
        .system_prompt_append
        .or_else(|| offer.system_prompt_append.clone());
    if p.workspace_roots.is_some() {
        crate::acp_scope::environment(
            p.thread.config.agent_runtime == AgentRuntime::Acp,
            &p.thread.config.environment_profile_id,
        )?;
    }
    Ok(p)
}

fn restore(cut: Arc<CheckpointCandidate>, offer: &mut Offer, run: &str) -> Result<RestoreRequest> {
    let mut request = RestoreRequest::new(cut);
    request.input = offer.prompt.take();
    if let Some((_, a)) = offer.approval.take() {
        let d = request
            .cut
            .state()
            .deferred
            .as_ref()
            .ok_or_else(|| fail(Code::CONFLICT))?;
        require(d.accepted.is_none(), Code::CONFLICT)?;
        let mut entries = Vec::new();
        if let Decision::Batch(choices) = &a.decision {
            require(choices.len() == d.targets.len(), Code::UNPROCESSABLE_ENTITY)?;
        }
        for target in &d.targets {
            let expired = target.request.expires_at <= time::OffsetDateTime::now_utc();
            let feedback = match (&a.decision, &target.request.kind) {
                (Decision::Cancel, _) => DeferredFeedback::Cancelled,
                (Decision::Deny, _) if expired => DeferredFeedback::Cancelled,
                _ if expired => return Err(fail(Code::CONFLICT)),
                (Decision::Approve, DeferredRequestKind::Approval(_)) => {
                    DeferredFeedback::Approval(ApprovalDecision::Approve {
                        authorized_override: None,
                        decision_ref: run.into(),
                    })
                }
                (Decision::Batch(choices), DeferredRequestKind::Approval(_)) => {
                    let allow = choices
                        .get(&target.request.request_id)
                        .ok_or_else(|| fail(Code::UNPROCESSABLE_ENTITY))?;
                    DeferredFeedback::Approval(if *allow {
                        ApprovalDecision::Approve {
                            authorized_override: None,
                            decision_ref: run.into(),
                        }
                    } else {
                        ApprovalDecision::Deny
                    })
                }
                (Decision::Deny, DeferredRequestKind::Approval(_)) => {
                    DeferredFeedback::Approval(ApprovalDecision::Deny)
                }
                (Decision::Answer(value), DeferredRequestKind::ExternalResult(_))
                    if d.targets.len() == 1 =>
                {
                    DeferredFeedback::External(ExternalResult::Answer(value.clone()))
                }
                _ => return Err(fail(Code::UNPROCESSABLE_ENTITY)),
            };
            entries.push(DeferredToolEntry {
                request_id: target.request.request_id.clone(),
                occurrence: target.request.occurrence.clone(),
                feedback,
            });
        }
        request.deferred = Some(DeferredToolResume {
            scope: d.scope.clone(),
            response_id: d.response_id.clone(),
            batch_id: d.batch_id.clone(),
            entries,
        });
    } else if let Some(batch) = &request.cut.state().deferred {
        require(
            batch.accepted.is_some() && offer.recovery.is_some(),
            Code::CONFLICT,
        )?;
    }
    Ok(request)
}
struct Bound {
    stream: RunStream<String>,
    composition: String,
    cancel: CancellationToken,
}
pub(crate) fn permissions(agent: &crate::config::AgentConfig) -> ToolPermissions {
    ToolPermissions {
        rules: agent
            .tool_permissions
            .iter()
            .map(|(id, mode)| (id.clone(), (*mode).into()))
            .collect(),
        ..Default::default()
    }
}
fn host(
    app: &Shared,
    p: &Prepared,
    binding: ModelBinding<'static>,
    compatibility: CheckpointCompatibility,
    network: Option<PrivateNetworkAccess>,
    composition: &str,
) -> (RunBindings<'static>, CancellationToken) {
    let cancel = CancellationToken::new();
    let s = &p.selection;
    let owner = Arc::new(Owner {
        root: app.root.clone(),
        db: app.db.clone(),
        selection: s.clone(),
        composition: composition.into(),
        revoked: cancel.clone(),
        approval: p.approval.clone(),
        takeover: p.cut.clone().filter(|c| {
            c.state()
                .deferred
                .as_ref()
                .is_some_and(|b| b.accepted.is_some())
        }),
        closing: p.closing,
    });
    let identity = RunIdentity {
        history: s.scope.clone(),
        run_id: s.writer_run.clone(),
        principal: "owner".into(),
    };
    let authority: Arc<RunAuthority> = Arc::new(|i, _| i.principal == "owner");
    let ordering = Arc::new(ThreadOrdering::new(
        s.scope.thread_id.clone(),
        authority.clone(),
    ));
    let bindings = RunBindings::new(identity, binding, authority, cancel.clone())
        .replace_host_configuration(HostConfiguration {
            deferred_tools_supported: true,
            limits: subagents::run_limits(p.limits.as_ref(), network),
            checkpoint_blobs: CheckpointBlobs::RequireStore,
            required_boundaries: [
                BoundaryKind::ReadyForModel,
                BoundaryKind::BeforeEffect,
                BoundaryKind::Waiting,
                BoundaryKind::Terminal,
                BoundaryKind::Interrupted,
            ]
            .into(),
            ..Default::default()
        })
        .with_execution_guards(ordering, owner.clone())
        .with_tool_execution_runtime(app.executions.clone())
        .with_checkpoint(CheckpointBinding::new(
            s.clone(),
            compatibility,
            owner.clone(),
            app.blobs.clone(),
        ))
        .with_restore_authority(owner);
    (bindings, cancel)
}
pub(crate) fn model_settings(
    root: &crate::config::RootConfig,
    reference: &str,
    binding: &ModelBinding<'_>,
) -> owlagent::harness::run::ModelSettingsPatch {
    use owlagent::{harness::run::ModelSettingsPatch, model::Support};
    let Some(preset) = root.models.get(reference) else {
        return ModelSettingsPatch::default();
    };
    let profile = binding.adapter().profile();
    let native_thinking = profile.capabilities.thinking_control == Support::Yes;
    ModelSettingsPatch {
        reasoning: (!native_thinking)
            .then(|| preset.thinking.clone())
            .flatten(),
        thinking: native_thinking.then(|| preset.thinking.clone()).flatten(),
        max_output_tokens: preset.max_output_tokens,
        ..ModelSettingsPatch::default()
    }
}

fn select_profile(
    prepared: &mut Prepared,
    binding: &ModelBinding<'_>,
) -> Result<CheckpointCompatibility> {
    let compatibility = CheckpointCompatibility {
        definition: format!("app-v1:{}", prepared.thread.config.agent_id),
        output: "text-v1".into(),
    };
    let Some(cut) = &prepared.cut else {
        return Ok(compatibility);
    };
    let previous = cut.state();
    let next = binding.adapter().profile();
    if previous.compatibility.as_ref() == Some(&compatibility) && &previous.model_profile == next {
        return Ok(compatibility);
    }
    require(
        prepared.approval.is_none()
            && prepared.expected_composition.is_none()
            && previous.deferred.is_none()
            && previous.history_evidence.is_none()
            && previous.unresolved_primary.is_none(),
        Code::CONFLICT,
    )?;
    // The SDK keeps pending native output private, but exposes it in its v1 checkpoint format.
    let wire = serde_json::to_value(previous)?;
    require(
        wire["version"] == 1 && wire["pending_native"].is_null(),
        Code::CONFLICT,
    )?;
    let mut state = previous.clone();
    if !previous
        .model_profile
        .route
        .origin
        .is_compatible_with(&next.route.origin)
    {
        for message in &mut state.history.messages {
            if let Message::Response(response) = message {
                response.provider_response_id = None;
            }
        }
    }
    state.model_profile = next.clone();
    state.compatibility = Some(compatibility.clone());
    let mut selection = prepared.selection.clone();
    selection.writer_run = RunId::new(new_id("rebind"));
    let rebound = CheckpointCandidate::new(
        CutId::new(new_id("cut")),
        &selection,
        1,
        0,
        state,
        cut.incorporated_inputs().to_vec(),
    )
    .map_err(|_| fail(Code::CONFLICT))?;
    // A rebind only changes model/agent compatibility and replay identifiers.
    // The existing selected pin still owns the identical transitive blob set.
    ensure!(
        rebound.refs() == cut.refs(),
        "rebind changed checkpoint references"
    );
    prepared.rebind_bytes = Some(serde_json::to_vec(&rebound)?);
    prepared.selection.predecessor_cut_id = Some(rebound.cut_id().clone());
    prepared.selection.writer_epoch += 1;
    prepared.selection.base_revision += 1;
    prepared.cut = Some(Arc::new(rebound));
    Ok(compatibility)
}

fn select_models(app: &Shared, p: &Prepared, model: &str) -> Result<Vec<ModelBinding<'static>>> {
    let continuation = p.approval.is_some() || p.expected_composition.is_some();
    let retained = p
        .cut
        .as_ref()
        .filter(|_| continuation)
        .map(|cut| cut.state());
    if p.closing {
        let state = retained.ok_or_else(|| fail(Code::CONFLICT))?;
        return Ok(vec![crate::credentials::unavailable_model(
            state.model_profile.clone(),
        )]);
    }
    let mut models = app.credentials.model(
        &p.snapshot.resolved.root,
        model,
        &p.selection.scope.thread_id,
    )?;
    if let Some(state) = retained {
        let profile = &state.model_profile;
        if let Some(index) = models
            .iter()
            .position(|binding| binding.adapter().profile() == profile)
        {
            models[..=index].rotate_right(1);
        } else {
            // A foreground continuation keeps its selected cut and original projection. A local
            // pre-dispatch refusal can pass control to an authorized account in the same pool.
            // Existing provider evidence is never replayed with a replacement account.
            require(
                state.unresolved_primary.is_none() && profile.route.origin.account.is_some(),
                Code::CONFLICT,
            )?;
            models.retain(|binding| {
                let mut candidate = binding.adapter().profile().clone();
                candidate.route.origin.account.is_some() && {
                    candidate
                        .route
                        .origin
                        .account
                        .clone_from(&profile.route.origin.account);
                    &candidate == profile
                }
            });
            require(!models.is_empty(), Code::CONFLICT)?;
            models.insert(0, crate::credentials::unavailable_model(profile.clone()));
        }
    }
    Ok(models)
}

#[expect(
    clippy::too_many_lines,
    reason = "assemble the SDK definition and its matching typed Host bindings in order"
)]
async fn bind(app: &Shared, p: &mut Prepared, offer: &mut Offer) -> Result<Bound> {
    let snapshot = p.snapshot.clone();
    let root = &snapshot.resolved.root;
    let generation = &snapshot.status.generation;
    let conf = p.thread.config.clone();
    let agent = root
        .agents
        .get(&conf.agent_id)
        .ok_or_else(|| fail(Code::UNPROCESSABLE_ENTITY))?;
    require(
        agent.runtime() == crate::config::AgentRuntime::Native,
        Code::UNPROCESSABLE_ENTITY,
    )?;
    let inherited_model = p.model.clone();
    let model_id = offer
        .model
        .as_deref()
        .or(inherited_model.as_deref())
        .or(conf.default_model_id.as_deref())
        .or_else(|| snapshot.default_model(&conf.agent_id, p.thread.project_id.as_deref()))
        .or_else(|| app.credentials.fixture_model_id())
        .ok_or_else(|| fail(Code::UNPROCESSABLE_ENTITY))?;
    let mcp = mcp::selected(app, &snapshot, &p.thread, agent).await?;
    let mcp_config: BTreeMap<_, _> = mcp.iter().map(mcp::Selected::revision).collect();
    let mut composition = json!({"generation":generation,"config":conf,"project_id":p.thread.project_id,"model_id":model_id});
    if !mcp_config.is_empty() {
        composition["mcp"] = json!(mcp_config);
    }
    if let Some(roots) = &p.workspace_roots {
        composition["workspace_roots_override"] = json!(roots);
    }
    if let Some(append) = &p.system_prompt_append {
        composition["system_prompt_append"] = json!(append);
    }
    if let Some(ancestry) = &p.acp_ancestry {
        composition["acp_ancestry"] = json!(ancestry);
    }
    let raw = serde_json::to_vec(&composition)?;
    let data_root = app.root.clone();
    let composition =
        tokio::task::spawn_blocking(move || checkpoint::store(&data_root, "compositions", &raw))
            .await??;
    require(
        p.expected_composition
            .as_ref()
            .is_none_or(|d| d == &composition),
        Code::CONFLICT,
    )?;
    let mounts = app
        .envd
        .mounts(
            app.db.clone(),
            &snapshot,
            &p.thread,
            p.workspace_roots.as_deref(),
        )
        .await?;
    let file_memory = crate::native::file_memory(
        &app.root,
        p.thread.project_id.as_deref(),
        &snapshot.resolved.root.capabilities,
        agent,
    )
    .await?;
    let mut context = crate::native::request_context(
        &snapshot.resolved,
        agent,
        snapshot.resolved.root.models.get(model_id),
    )?;
    context.environment_skills =
        crate::native::project_skills(&snapshot, &p.thread, agent, p.workspace_roots.as_deref())
            .await?;
    let record_memory = crate::native::record_memory(
        app,
        &snapshot.resolved.root.capabilities,
        agent,
        p.thread.project_id.as_deref(),
    )?;
    let capabilities = &root.capabilities;
    let patch = agent.capabilities.as_ref();
    let catalog = if patch
        .and_then(|p| p.media)
        .unwrap_or(capabilities.media.enabled)
    {
        Some(
            app.objects
                .get(&app.root, p.selection.scope.thread_id.as_str())
                .await?,
        )
    } else {
        None
    };
    let mut models = select_models(app, p, model_id)?.into_iter();
    let binding = models
        .next()
        .ok_or_else(|| fail(Code::SERVICE_UNAVAILABLE))?;
    let settings = model_settings(&snapshot.resolved.root, model_id, &binding);
    let upstream_model = binding.adapter().profile().route.model_id.clone();
    let image_generation = binding
        .adapter()
        .profile()
        .capabilities
        .native_tool_kinds
        .as_ref()
        .is_some_and(|kinds| kinds.contains("image_generation"));
    let compaction = patch
        .and_then(|p| p.compaction)
        .unwrap_or(capabilities.compaction.enabled);
    let compaction_target = if compaction && !p.closing {
        capabilities
            .compaction
            .model
            .as_ref()
            .map(|reference| {
                app.credentials
                    .model(root, reference, &p.selection.scope.thread_id)?
                    .into_iter()
                    .next()
                    .ok_or_else(|| fail(Code::SERVICE_UNAVAILABLE))
            })
            .transpose()?
            .or_else(|| Some(binding.clone()))
    } else {
        None
    };
    let compatibility = select_profile(p, &binding)?;
    let effective_network = subagents::run_limits(p.limits.as_ref(), agent.private_network_access)
        .private_network_access;
    let (mut bindings, cancel) = host(
        app,
        p,
        binding,
        compatibility,
        effective_network,
        &composition,
    );
    let allowed_overrides = models
        .as_slice()
        .iter()
        .map(ModelBinding::default_selector)
        .collect();
    for fallback in models {
        bindings = bindings.with_fallback_model(fallback);
    }
    let s = &p.selection;
    bindings = bindings
        .with_generation_admission(Arc::new(crate::native_usage::Admission {
            db: app.db.clone(),
            tasks: app.tasks.clone(),
            writer: s.writer_run.clone(),
            cancel: cancel.clone(),
        }))
        .with_usage_delta_reporter(Arc::new(crate::native_usage::UsageReporter(app.db.clone())));
    if let Some(target) = compaction_target {
        use owlagent::harness::run::{CompactionBinding, CompactionOperator, CompactionTarget};
        let timeout = std::time::Duration::from_secs(45);
        bindings = bindings.with_compaction(CompactionBinding {
            summary_timeout: Some(timeout),
            ..Default::default()
        });
        if capabilities.compaction.background {
            bindings = bindings.with_compaction_operator(CompactionOperator::new(
                CompactionTarget::new(target),
                timeout,
            ));
        } else if capabilities.compaction.model.is_some() {
            // A separate SDK compaction target is used only by the background operator.
            return Err(fail(Code::UNPROCESSABLE_ENTITY));
        }
    }
    let mut builder = Agent::builder(&conf.agent_id)
        .pricing(Arc::new(app.prices.handle()) as Arc<dyn owlagent::core::CostCatalogSource>)
        .model_settings(settings)
        .model_requirements(ModelRequirements {
            allowed_overrides,
            ..Default::default()
        })
        .instructions(p.system_prompt_append.as_ref().map_or_else(
            || agent.instructions.clone(),
            |append| format!("{}\n\n{}", agent.instructions, append),
        ));
    macro_rules! enable {
        ($field:ident, $capability:expr) => {
            if patch.and_then(|p| p.$field).unwrap_or(capabilities.$field) {
                builder = builder.capability($capability);
            }
        };
    }
    if p.thread.role != owlagent_protocol::ThreadRole::AsyncChild {
        builder = builder.capability(collaboration::ThreadCollaborationCapability::new(
            app.clone(),
            thread_bus::Source {
                thread: p.thread.thread_id.clone(),
                run: s.writer_run.as_str().to_owned(),
            },
            collaboration::Surface {
                role: p.thread.role,
                inbox: patch.and_then(|p| p.inbox).unwrap_or(capabilities.inbox),
            },
            p.thread.coordinator_thread_id.as_deref(),
            offer.authored.is_some(),
        ));
    }
    builder = builder.capability(collaboration::GoalCapability::new(
        offer.goal.clone(),
        offer.automatic,
        offer.silent.clone(),
    ));
    enable!(working_state, WorkingStateCapability);
    enable!(user_interaction, UserInteractionCapability::default());
    enable!(handoff, HandoffCapability::default());
    if patch
        .and_then(|patch| patch.runtime_context)
        .unwrap_or(capabilities.runtime_context)
    {
        let runtime = RuntimeContextCapability::default();
        bindings = bindings.with_capability_input(
            &runtime,
            BTreeMap::from([
                ("thread_id".into(), s.scope.thread_id.as_str().into()),
                ("model".into(), upstream_model),
            ]),
        );
        builder = builder.capability(runtime);
    }
    enable!(detect_loops, DetectLoopsCapability::default());
    enable!(skills, SkillsCapability::default());
    if let Some(mounts) = file_memory {
        let memory = FileMemoryCapability::default();
        bindings = bindings.with_capability_input(&memory, mounts);
        builder = builder.capability(memory);
    }
    if let Some(mounts) = record_memory {
        let memory =
            owlagent::harness::capability::record_memory::RecordMemoryCapability::default();
        bindings = bindings.with_capability_input(&memory, mounts);
        builder = builder.capability(memory);
    }
    if patch
        .and_then(|p| p.web)
        .unwrap_or(capabilities.web.enabled)
    {
        let web = owlagent::WebCapability;
        bindings = bindings.with_capability_input(
            &web,
            crate::native_web::ServerWebProvider::bind(app, capabilities.web.search.as_ref())?,
        );
        builder = builder.capability(web);
        for tool in [
            "web_search",
            "web_search_preview",
            "google_search",
            "url_context",
        ] {
            if crate::native::allows_tool(agent, tool) {
                bindings = bindings.allow_native_tool(tool);
            }
        }
    }
    if let Some(catalog) = catalog {
        use owlagent::harness::capability::media::{
            FileMediaReader, FileUnderstanding, MediaKind, MediaProjection, MediaUrlCapability,
        };
        let documents = owlagent::harness::capability::DocumentsCapability::default();
        bindings = bindings
            .with_capability_input(&documents, Arc::new(crate::native_documents::Converter));
        builder = builder.capability(documents);
        let objects = owlagent::harness::capability::ObjectStoreCapability::default();
        bindings = bindings
            .with_object_store(objects.owner().clone(), catalog.clone())
            .with_native_image_saver(Arc::new(crate::native_objects::ImageSaver {
                app: app.clone(),
                catalog,
                thread: s.scope.thread_id.as_str().into(),
                writer_run: s.writer_run.as_str().into(),
            }))
            .with_media_url_fetcher(Arc::new(crate::native_web::DirectMediaFetcher));
        builder = builder
            .capability(objects)
            .capability(MediaUrlCapability::default());
        if image_generation && crate::native::allows_tool(agent, "image_generation") {
            builder =
                builder.capability(owlagent::harness::capability::NativeImageGenerationCapability);
            bindings = bindings.allow_native_tool("image_generation");
        }
        if let Some(reference) = capabilities.media.understanding_model.as_deref() {
            let readers =
                app.credentials
                    .model(&snapshot.resolved.root, reference, &s.scope.thread_id)?;
            if let Some(reader) = readers.into_iter().next() {
                let route = reader.adapter().profile().route.clone();
                let history = s.scope.clone();
                let writer = s.writer_run.clone();
                let revision = format!("media-reader:{composition}:{reference}");
                let authorize: Arc<owlagent::harness::capability::media::MediaDisclosure> =
                    Arc::new(move |identity, request| {
                        (identity.principal == "owner"
                            && identity.history == history
                            && identity.run_id == writer
                            && *request.route == route)
                            .then(|| revision.clone())
                    });
                bindings = bindings.with_media_projection(MediaProjection {
                    file_understanding: Some(FileUnderstanding::default()),
                    ..Default::default()
                });
                for kind in [
                    MediaKind::Image,
                    MediaKind::Document,
                    MediaKind::Audio,
                    MediaKind::Video,
                ] {
                    bindings = bindings.with_file_media_understanding(
                        kind,
                        FileMediaReader {
                            model: reader.clone(),
                            authorize: authorize.clone(),
                        },
                    );
                }
            }
        }
    }
    bindings = bindings.with_request_context(context);
    let shell_review = &snapshot.resolved.root.security.shell_review;
    let has_environment = mounts.is_some();
    let borrowed_mount = mounts
        .as_ref()
        .and_then(|catalog| catalog.mount_id("workspace"));
    if let Some(mounts) = mounts {
        let mut environment =
            EnvironmentCapability::default().with_codeact_actions(Action::ALL.iter().copied());
        if shell_review.enabled {
            environment =
                environment.with_shell_review_projection(crate::native_review::projection);
        }
        builder = builder.capability(environment);
        enable!(file_context, FileContextCapability::default());
        enable!(workspace_outline, WorkspaceOutlineCapability::default());
        bindings = bindings.with_mounts(mounts);
    }
    if !conf.browser_bindings.is_empty() {
        builder =
            builder.capability(BrowserCapability::default().with_codeact_tools(BrowserTool::ALL));
        bindings = bindings.with_browsers(app.browsers.catalog(&conf.browser_bindings)?);
    }
    if patch
        .and_then(|patch| patch.codeact)
        .unwrap_or(capabilities.codeact)
    {
        let runners = if has_environment {
            &[CodeActRunner::Inline, CodeActRunner::Program][..]
        } else {
            &[CodeActRunner::Inline][..]
        };
        builder = builder.capability(CodeActCapability::new(runners.iter().copied()));
        bindings = bindings.with_codeact_runtime(app.workers.clone());
    }
    let mut permissions = permissions(agent);
    if shell_review.enabled && has_environment {
        builder = builder.tool_review_policy(crate::native_review::enforce(
            &mut permissions,
            shell_review.threshold,
        ));
        bindings = crate::native_review::bind(
            app,
            &snapshot.resolved.root,
            &s.scope.thread_id,
            bindings,
            effective_network,
            cancel.clone(),
        )?;
    }
    let mut groups = BTreeMap::new();
    for server in mcp {
        let (capability, input) = server.binding(
            app,
            RunIdentity {
                history: s.scope.clone(),
                run_id: s.writer_run.clone(),
                principal: "owner".into(),
            },
            effective_network.unwrap_or_default(),
        )?;
        bindings = bindings.with_capability_input(&capability, input);
        builder = builder.capability(capability);
        groups.extend(server.group());
        server.apply_tool_permissions(&mut permissions, agent);
    }
    if !groups.is_empty() {
        builder = builder
            .capability(ToolDiscoveryCapability::default())
            .tool_layer(mcp::McpGroupingLayer(groups));
    }
    if let Some(tools) = &agent.tools {
        builder = builder.tool_layer(crate::native::ToolAllowlist(tools.clone()));
    }
    let (mut subagents, inline) = subagents::roster(
        app,
        &snapshot,
        &conf.agent_id,
        model_id,
        &s.scope.thread_id,
        borrowed_mount,
    )?;
    subagents.acp_ancestry.clone_from(&p.acp_ancestry);
    subagents.workspace_roots.clone_from(&p.workspace_roots);
    if !subagents.roster.is_empty() {
        for edge in subagents.roster.values() {
            builder = builder.subagent_edge(edge.clone());
        }
        bindings = bindings
            .with_inline_host(Arc::new(inline))
            .with_subagent_operator(Arc::new(subagents));
    }
    let agent = builder
        .tool_permissions(permissions)
        .build()
        .map_err(|_| fail(Code::UNPROCESSABLE_ENTITY))?;
    let opts = RunOverrides {
        deferred_tools: Some(true),
        ..Default::default()
    };
    let stream = if let Some(cut) = p.cut.clone() {
        agent
            .resume(restore(cut, offer, s.writer_run.as_str())?)
            .overrides(opts)
            .host(bindings)
            .stream()
    } else {
        agent
            .run(offer.prompt.take().context("prompt")?)
            .overrides(opts)
            .host(bindings)
            .stream()
    };
    Ok(Bound {
        stream,
        composition,
        cancel,
    })
}
async fn spawn(app: Shared, id: String, offer: Offer) -> Result<Run> {
    // Register the exact reservation before detaching admission, so an observation
    // after loss of the HTTP response cannot race a still-binding writer.
    let Some(run_id) = offer.run_id.clone() else {
        return app.tasks.spawn(admit(app.clone(), id, offer)).await?;
    };
    let done = CancellationToken::new();
    {
        let mut pending = app.runs.admissions.lock().unwrap();
        require(!pending.contains_key(&run_id), Code::CONFLICT)?;
        pending.insert(run_id.clone(), done.clone());
    }
    let state = app.clone();
    app.tasks
        .spawn(async move {
            let _done = done.drop_guard();
            let result = Box::pin(admit(state.clone(), id, offer)).await;
            state.runs.admissions.lock().unwrap().remove(&run_id);
            result
        })
        .await?
}
fn input_text(input: &RunInput) -> Option<String> {
    let parts: Vec<_> = input
        .content
        .iter()
        .filter_map(|part| match part {
            Content::Text(text) => Some(text.as_str()),
            _ => None,
        })
        .collect();
    (!parts.is_empty()).then(|| parts.join("\n"))
}
async fn admit(app: Shared, id: String, mut offer: Offer) -> Result<Run> {
    let mut prepared = prepare(&app, id.clone(), &offer).await?;
    let initial = offer.prompt.as_ref().and_then(input_text);
    let excerpt = (!offer.automatic)
        .then(|| {
            initial
                .as_deref()
                .or_else(|| {
                    offer
                        .authored
                        .as_ref()
                        .and_then(|authored| authored.excerpt.as_deref())
                })
                .map(|text| text.chars().take(240).collect())
        })
        .flatten();
    if let Some(authored) = &mut offer.authored {
        authored.excerpt.clone_from(&excerpt);
    }
    if !offer.automatic
        && !offer.mailbox.is_empty()
        && let Some(prompt) = &mut offer.prompt
    {
        prompt
            .content
            .push(Content::Text(thread_bus::message_block(&offer.mailbox)));
    }
    if offer.goal.is_none()
        && (offer.authored.is_some() || offer.approval.is_some() || offer.recovery.is_some())
    {
        offer.goal = goal::carry(&prepared.thread);
    }
    if prepared.thread.config.agent_runtime == AgentRuntime::Acp {
        return Box::pin(admit_acp(app, id, prepared, offer, initial, excerpt)).await;
    }
    let Bound {
        stream,
        composition,
        cancel,
    } = bind(&app, &mut prepared, &mut offer).await?;
    let s = &prepared.selection;
    let run = s.writer_run.as_str().to_owned();
    let old = prepared.approval.as_ref().map(|a| a.0.clone());
    let previous = old.clone().or_else(|| offer.recovery.clone());
    let mut projection = Projection::new(&app, &s.scope, &s.writer_run, previous, initial).await?;
    projection.silent.clone_from(&offer.silent);
    let silent = offer.silent.clone();
    let live = Live {
        run: run.clone(),
        control: LiveControl::Native {
            steering: stream.steering(),
            text: projection.steering.clone(),
        },
        cancel: cancel.clone(),
    };
    let goal = offer.goal.clone();
    if let Err(e) = reserve(&app, prepared, live, offer, composition, excerpt).await {
        app.runs.remove(&id, &run);
        return Err(e);
    }
    announce(&app, &id).await;
    let key = id.clone();
    let rid = run.clone();
    let state = app.clone();
    app.tasks.spawn(async move {
        let terminal = Box::pin(drive(&state, stream, projection)).await;
        cancel.cancel();
        let terminal = terminal.map(|mut result| {
            if silent.load(std::sync::atomic::Ordering::Acquire) {
                result.output = None;
            }
            result
        });
        if finish(&state, key.clone(), rid.clone(), old, terminal)
            .await
            .is_err()
        {
            state.runs.remove(&key, &rid);
        }
    });
    Ok(running(id, run, goal))
}

#[expect(
    clippy::too_many_lines,
    reason = "ACP admission publishes one fenced Run before the peer starts"
)]
async fn admit_acp(
    app: Shared,
    id: String,
    prepared: Prepared,
    mut offer: Offer,
    initial: Option<String>,
    excerpt: Option<String>,
) -> Result<Run> {
    require(
        prepared.cut.is_none()
            && offer.approval.is_none()
            && offer.recovery.is_none()
            && offer.model.is_none(),
        Code::CONFLICT,
    )?;
    let _guard = app.acp.lock(&id).await;
    let plan = acp::Plan::prepare_scoped(
        &app,
        &prepared.snapshot,
        &prepared.thread,
        prepared.workspace_roots.as_deref(),
        prepared.system_prompt_append.as_deref(),
        prepared.acp_ancestry.as_deref().unwrap_or_default(),
    )
    .await?;
    let mut content = acp::content(offer.prompt.take().ok_or_else(|| fail(Code::BAD_REQUEST))?)?;
    let mut guidance = vec![];
    let allow_silent = offer.automatic && offer.goal.is_none();
    if let Some(guide) = collaboration::guidance(
        prepared.thread.role,
        prepared.thread.coordinator_thread_id.as_deref(),
    ) {
        guidance.push(guide);
    }
    if let Some(links) = collaboration::links_context(&app, id.clone()).await? {
        guidance.push(links);
    }
    let inbox_reminder = offer.authored.is_some()
        && plan.inbox_enabled()
        && matches!(
            prepared.thread.role,
            owlagent_protocol::ThreadRole::Ordinary | owlagent_protocol::ThreadRole::Coordinator
        );
    if inbox_reminder {
        guidance.push(collaboration::INBOX_REMINDER.to_owned());
    }
    if let Some(goal) = &offer.goal {
        guidance.push(goal::instruction(goal));
    }
    if allow_silent {
        guidance.push("If there is nothing new to report on this automatic wake, reply with only [FINISH_SILENTLY].".to_owned());
    }
    if !guidance.is_empty() {
        content.insert(0, json!({"type":"text", "text":guidance.join("\n")}));
    }
    let raw = serde_json::to_vec(
        &json!({"runtime":"acp", "generation":prepared.snapshot.status.generation,
        "config":prepared.thread.config,"project_id":prepared.thread.project_id,
        "workspace_roots_override":prepared.workspace_roots,"system_prompt_append":prepared.system_prompt_append,
        "acp_ancestry":prepared.acp_ancestry}),
    )?;
    let root = app.root.clone();
    let composition =
        tokio::task::spawn_blocking(move || checkpoint::store(&root, "compositions", &raw))
            .await??;
    let cancel = CancellationToken::new();
    let s = &prepared.selection;
    let run = s.writer_run.as_str().to_owned();
    let broker = Arc::new(acp::AcpApprovalBroker::new(
        &app,
        id.clone(),
        run.clone(),
        s.writer_epoch,
        cancel.clone(),
    ));
    let (controls, peer_steering) = PromptControls::new(cancel.clone());
    let (steering, steering_offers) = acp::Steer::channel(peer_steering);
    let turn = acp::Turn {
        plan,
        scope: s.scope.clone(),
        run: s.writer_run.clone(),
        epoch: s.writer_epoch,
        content,
        initial,
        controls,
        steering: steering_offers,
        broker: broker.clone(),
        cancel: cancel.clone(),
        child_limits: prepared.limits.clone(),
        allow_silent,
        inbox_reminder,
    };
    let live = Live {
        run: run.clone(),
        control: LiveControl::Acp {
            steering,
            approval: broker,
        },
        cancel,
    };
    let goal = offer.goal.clone();
    if let Err(e) = reserve(&app, prepared, live, offer, composition, excerpt).await {
        app.runs.remove(&id, &run);
        return Err(e);
    }
    announce(&app, &id).await;
    let state = app.clone();
    let key = id.clone();
    let rid = run.clone();
    app.tasks.spawn(async move {
        let result = turn.drive(&state).await;
        let terminal = match result {
            Ok((StopReason::EndTurn, reply, marker)) => Terminal {
                marker,
                reply: (!reply.is_empty()).then_some(reply),
                ..Terminal::new("completed")
            },
            Ok((StopReason::Cancelled, _, _)) => Terminal::new("cancelled"),
            Ok((StopReason::MaxTokens, _, _)) => Terminal::failure("acp_max_tokens"),
            Ok((StopReason::MaxTurnRequests, _, _)) => Terminal::failure("acp_max_turn_requests"),
            Ok((StopReason::Refusal, _, _)) => Terminal::failure("acp_refusal"),
            Err(e) if e.downcast_ref::<acp::SetupStop>() == Some(&acp::SetupStop::Cancelled) => {
                Terminal::new("cancelled")
            }
            Err(e) if e.downcast_ref::<acp::SetupStop>() == Some(&acp::SetupStop::Deadline) => {
                Terminal::failure("acp_deadline")
            }
            Err(e) if e.downcast_ref::<acp::OptionConfiguration>().is_some() => {
                Terminal::failure("invalid_configuration")
            }
            Err(e) => Terminal::failure(
                if e.downcast_ref::<owlagent::harness::subagents::acp::AcpError>()
                    == Some(&owlagent::harness::subagents::acp::AcpError::Unknown)
                {
                    "acp_outcome_unknown"
                } else {
                    "acp_unavailable"
                },
            ),
        };
        if settle(&state, key.clone(), rid.clone(), None, terminal)
            .await
            .is_err()
        {
            state.runs.remove(&key, &rid);
        }
    });
    Ok(running(id, run, goal))
}

async fn announce(app: &Shared, id: &str) {
    let id = id.to_owned();
    let hub = app.hub.clone();
    // Serialize the new focus state with retained interactions published by other Runs.
    let _ = app
        .db
        .publish(
            move |db| {
                let frame = crate::mcp::interactions::focus(db, &id, None)?;
                Ok((id, frame))
            },
            move |(id, frame)| {
                hub.invalidate("run", id);
                if let Some(frame) = frame {
                    hub.focus(id, frame.clone());
                }
            },
        )
        .await;
}

fn running(id: String, run: String, goal: Option<owlagent_protocol::GoalView>) -> Run {
    Run {
        thread_id: id,
        run_id: run,
        status: "running".into(),
        latest_cut_id: None,
        approval_revision: 0,
        goal,
    }
}

fn reserve_segment(
    tx: &rusqlite::Transaction<'_>,
    id: &str,
    approval: Option<(String, u64)>,
    recovery: Option<String>,
    now: &str,
) -> Result<u64> {
    let mut segment = 0;
    if let Some((old, revision)) = approval {
        segment = tx
            .query_row(
                "UPDATE runs
                 SET ended_at=?1
                 WHERE run_id=?2 AND thread_id=?3 AND ended_at IS NULL AND approval_revision=?4
                 AND status='waiting_approval'
                 RETURNING segment_index+1",
                params![now, old, id, revision],
                |r| r.get::<_, u64>(0),
            )
            .optional()?
            .ok_or_else(|| fail(Code::CONFLICT))?;
    } else {
        threads::idle(tx, id)?;
    }
    // Keep the predecessor armed until the successor publishes a cut. A second
    // crash during bind or SDK preflight must leave a recoverable selection.
    if let Some(batch) = recovery {
        require(
            tx.execute(
                "UPDATE restart_handoffs
                 SET state='watching'
                 WHERE batch_id=? AND state='ready'",
                [&batch],
            )? == 1,
            Code::CONFLICT,
        )?;
        segment = tx.query_row(
            "SELECT segment_index+1 FROM runs WHERE run_id=?",
            [batch],
            |r| r.get(0),
        )?;
    }
    Ok(segment)
}

#[expect(
    clippy::too_many_lines,
    reason = "the writer owns composition, admission and mailbox claim in one transaction"
)]
async fn reserve(
    app: &Shared,
    prepared: Prepared,
    live: Live,
    offer: Offer,
    composition: String,
    excerpt: Option<String>,
) -> Result<()> {
    let rebind_digest = if let Some(bytes) = prepared.rebind_bytes {
        let root = app.root.clone();
        Some(
            tokio::task::spawn_blocking(move || checkpoint::store(&root, "checkpoints", &bytes))
                .await??,
        )
    } else {
        None
    };
    let s = prepared.selection;
    let instance = app.status.instance_id.clone();
    let hub = app.hub.clone();
    let approval = prepared.approval;
    let rev = prepared.thread.config_version;
    let _draft = if offer.draft.is_some() {
        Some(
            app.runs
                .lock_draft(&format!("thread:{}", prepared.thread.thread_id))
                .await,
        )
    } else {
        None
    };
    let supervisor = app.clone();
    let root = app.root.clone();
    app.db
        .publish(
            move |tx| {
                let run = s.writer_run.as_str();
                let id = s.scope.thread_id.as_str();
                let now = now()?;
                if let Some(child) = &offer.child {
                    child.reserve_thread(tx, &s, &now)?;
                }
                let approval_continuation = approval.is_some();
                let continuation = approval_continuation || offer.recovery.is_some();
                let segment = reserve_segment(tx, id, approval, offer.recovery, &now)?;
                let current = threads::find(tx, id)?;
                require(
                    current.writer_epoch == prepared.thread.writer_epoch
                        && current.config_version == rev
                        && current.selected_cut_id == prepared.thread.selected_cut_id,
                    Code::CONFLICT,
                )?;
                if offer.workspace_roots.is_some() {
                    require(current.role == owlagent_protocol::ThreadRole::Ordinary && !current.archived, Code::CONFLICT)?;
                }
                if let Some(old) = offer.retry.as_deref() {
                    require(current.retryable_run_id.as_deref() == Some(old), Code::CONFLICT)?;
                }
                if current.goal.as_ref().is_some_and(|goal| goal.prompt_run_id.is_some() && goal::active(goal)) {
                    require(approval_continuation || offer.goal_predecessor.is_some(), Code::CONFLICT)?;
                }
                if let Some(prior) = &offer.goal_predecessor {
                    require(goal::prompt_head(tx, &current, prior)?, Code::CONFLICT)?;
                }
                if offer.automatic {
                    require(!current.archived, Code::CONFLICT)?;
                    if let Some(goal) = &offer.goal {
                        let admitted = if offer.carry_goal {
                            crate::goal::carry(&current)
                        } else {
                            crate::goal::next(tx, &current)?
                        };
                        require(admitted.as_ref() == Some(goal), Code::CONFLICT)?;
                    }
                }
                if let Some(patch) = offer.patch {
                    acp::preserve_association(tx, &root, &prepared.snapshot, &current, &prepared.thread.config)?;
                    threads::patch_config(tx, id, patch.expected_config_version, &prepared.thread.config)?;
                }
                let draft = drafts::consume(tx, id, offer.draft)?;
                if let Some(digest) = rebind_digest {
                    let cut = prepared.cut.as_ref().context("rebind cut")?;
                    checkpoint::receipt_insert(tx, cut, &digest, s.base_revision)?;
                    tx.execute(
                        "UPDATE threads SET selected_cut_id=?, selected_checkpoint_digest=?, base_revision=? WHERE thread_id=?",
                        params![cut.cut_id().as_str(), digest, s.base_revision, id],
                    )?;
                }
                tx.execute(
                    "UPDATE threads
                     SET writer_epoch=?1, touched_at=?2, activity_at=?2,
                     first_input_excerpt=coalesce(first_input_excerpt, ?3),
                     latest_input_excerpt=coalesce(?3, latest_input_excerpt)
                     WHERE thread_id=?4",
                    params![s.writer_epoch, now, excerpt, id],
                )?;
                tx.execute(
                    "INSERT INTO runs(run_id, thread_id, segment_index, instance_id, writer_epoch,
                     composition_digest, predecessor_cut_id, status, started_at, input_json, goal_json, history_revision)
                     VALUES(?, ?, ?, ?, ?, ?, ?, 'running', ?, ?, ?, ?)",
                    params![
                        run,
                        id,
                        segment,
                        instance,
                        s.writer_epoch,
                        composition,
                        s.predecessor_cut_id.as_ref().map(CutId::as_str),
                        now,
                        offer.authored.as_ref().map(serde_json::to_string).transpose()?,
                        offer.goal.as_ref().map(serde_json::to_string).transpose()?,
                        current.history_revision,
                    ],
                )?;
                for msg in &offer.mailbox {
                    thread_bus::claim(tx, id, run, msg, &now)?;
                }
                if let Some(child) = &offer.child {
                    child.reserve_execution(tx, run, &now)?;
                } else if continuation {
                    subagents::continue_execution(tx, id, run)?;
                }
                let mut map = supervisor.runs.live.lock().unwrap();
                require(
                    !supervisor.stop.is_cancelled() && !map.contains_key(id),
                    Code::CONFLICT,
                )?;
                map.insert(id.to_owned(), live);
                Ok(draft)
            },
            move |draft| {
                if let Some(d) = draft {
                    hub.changed(d);
                }
            },
        )
        .await?;
    Ok(())
}
impl RunSupervisor {
    fn remove(&self, id: &str, run: &str) {
        let mut live = self.live.lock().unwrap();
        if live.get(id).is_some_and(|v| v.run == run) {
            live.remove(id);
        }
    }
}
async fn drive(
    app: &Shared,
    mut stream: RunStream<String>,
    mut projection: Projection,
) -> Result<RunResult<String>> {
    let mut result = None;
    let mut projecting = true;
    while let Some(mut event) = stream.next().await {
        if projecting && projection.observe(app, &mut event).await.is_err() {
            // Display storage is downstream: keep polling the only execution owner.
            projecting = false;
            projection.reset(app);
        }
        if let RunEvent::Result(done) = event {
            result = Some(done.result);
        }
    }
    if projecting && projection.finish().is_err() {
        projection.reset(app);
    }
    result.context("truncated run")
}
async fn finish(
    app: &Shared,
    id: String,
    run: String,
    old: Option<String>,
    outcome: Result<RunResult<String>>,
) -> Result<()> {
    let mut approvals = json!([]);
    let mut usage = None;
    let mut reply = None;
    let mut marker = None;
    let mut error = None;
    let status = if let Ok(result) = outcome {
        usage = Some(
            json!({"requests":result.usage.requests,"tokens":result.usage.tokens}).to_string(),
        );
        match result.view() {
            RunResultView::Completed(text) => {
                marker = text.and_then(|reply| goal::Marker::parse(reply));
                reply = text.map(|v| v.chars().take(8_192).collect::<String>());
                "completed"
            }
            RunResultView::Deferred(d) => {
                approvals = json!(d.requests);
                "waiting_approval"
            }
            RunResultView::ProviderSuspended => "provider_suspended",
            RunResultView::Cancelled => "cancelled",
            RunResultView::Failed(e) => {
                error = Some(json!({"code":e.code}).to_string());
                "failed"
            }
            _ => "failed",
        }
    } else {
        error = Some(json!({"code":"stream_truncated"}).to_string());
        "failed"
    };
    settle(
        app,
        id,
        run,
        old,
        Terminal {
            status,
            approvals,
            usage,
            reply,
            marker,
            error,
        },
    )
    .await
}

struct Terminal {
    status: &'static str,
    approvals: Value,
    usage: Option<String>,
    reply: Option<String>,
    marker: Option<goal::Marker>,
    error: Option<String>,
}

impl Terminal {
    fn new(status: &'static str) -> Self {
        Self {
            status,
            approvals: json!([]),
            usage: None,
            reply: None,
            marker: None,
            error: None,
        }
    }
    fn failure(code: &str) -> Self {
        Self {
            error: Some(json!({"code":code}).to_string()),
            ..Self::new("failed")
        }
    }
}

#[expect(
    clippy::too_many_lines,
    reason = "the writer orders terminal state, delivery bookkeeping and notifications"
)]
async fn settle(
    app: &Shared,
    id: String,
    run: String,
    old: Option<String>,
    terminal: Terminal,
) -> Result<()> {
    let Terminal {
        status,
        approvals,
        usage,
        reply,
        marker,
        error,
    } = terminal;
    let state = app.clone();
    let waiting = status == "waiting_approval";
    let (settled_thread, _, _, _, _, _, coordinator, deferred) = app.db
        .publish(
            move |tx| {
                let timestamp = now()?;
                let n = tx.execute(
                    "UPDATE runs
                     SET status=?1, approval_revision=approval_revision+?2, pending_approvals_json=?3, ended_at=?4,
                     usage_summary_json=?5, safe_failure_json=?6
                     WHERE run_id=?7 AND ended_at IS NULL AND thread_id=?8",
                    params![
                        status,
                        waiting,
                        waiting.then(|| approvals.to_string()),
                        (!waiting).then_some(&timestamp),
                        usage,
                        error,
                        run,
                        id
                    ],
                )?;
                ensure!(n == 1, "stale completion");
                tx.execute("DELETE FROM pending_interactions WHERE run_id=? AND execution_id IS NULL", [&run])?;
                if let Some(old) = old {
                    let reopened = tx.execute(
                        "UPDATE runs
                         SET ended_at=NULL
                         WHERE run_id=? AND status='waiting_approval' AND latest_cut_id=(SELECT
                         selected_cut_id
                         FROM threads
                         WHERE thread_id=?)",
                        params![old, id],
                    )?;
                    if reopened == 1 {
                        subagents::continue_execution(tx, &id, &old)?;
                    }
                }
                if let Some(answer) = &reply {
                    tx.execute("UPDATE subagent_executions SET answer_excerpt=? WHERE child_run_id=?", params![answer,run])?;
                }
                goal::settle(tx, &id, &run, status, marker)?;
                let deferred = matches!(status, "failed" | "cancelled")
                    && thread_bus::release_before_dispatch(tx, Some(&run))? != 0;
                let coordinator = if waiting { None } else { thread_bus::worker_settled(tx, &id, &run, status, &timestamp)? };
                let excerpt = reply.map(|text| text.chars().take(240).collect::<String>());
                tx.execute(
                    "UPDATE threads
                     SET latest_reply_excerpt=coalesce(?1, latest_reply_excerpt), reply_kind=CASE
                     WHEN ?1 IS NULL THEN reply_kind ELSE 'final' END,
                     completion_version=completion_version+1, last_completed_run_id=?2,
                     activity_at=?3, touched_at=?3
                     WHERE thread_id=?4",
                    params![excerpt, run, timestamp, id],
                )?;
                tx.execute(
                    "UPDATE restart_handoffs SET state='consumed' WHERE batch_id=?",
                    [&run],
                )?;
                let (latest, revision): (Option<String>, u64) = tx.query_row(
                    "SELECT latest_cut_id,approval_revision FROM runs WHERE run_id=?",
                    [&run],
                    |r| Ok((r.get(0)?,r.get(1)?)),
                )?;
                let interactions = crate::mcp::interactions::pending(tx, &id)?;
                Ok((id, run, approvals, latest, revision, interactions, coordinator, deferred))
            },
            move |(id, run, approvals, latest, revision, interactions, coordinator, _)| {
                state.runs.remove(id, run);
                state.interactions.clear_run(run);
                state.hub.invalidate("run", id);
                if let Some(coordinator) = coordinator {
                    state.hub.invalidate("thread", coordinator);
                }
                state.hub.focus(
                    id,
                    json!({
                        "op":"focus.approval_state", "run_id":run, "latest_cut_id":latest,
                        "approval_revision":revision, "pending_approvals":approvals,
                        "pending_interactions":interactions, "status":status
                    }),
                );
            },
        )
        .await?;
    if !deferred {
        ThreadBus::schedule(app, settled_thread);
    }
    if let Some(coordinator) = coordinator {
        ThreadBus::schedule(app, coordinator);
    }
    Ok(())
}
pub(crate) async fn cancel(
    State(app): State<Shared>,
    Path((id, run)): Path<(String, String)>,
    headers: HeaderMap,
) -> ApiResult<(Code, Json<owlagent_protocol::CancelRun>)> {
    let _gate = app.thread_bus.lock(&id).await;
    let reserved = reserved_run(&headers)?;
    require_prompt_owner(&app, &id, &run, reserved.is_some()).await?;
    let successor = cancel_exact(app, id, run, reserved, false).await?;
    Ok((
        Code::ACCEPTED,
        Json(owlagent_protocol::CancelRun { successor }),
    ))
}

async fn require_prompt_owner(app: &Shared, id: &str, run: &str, reserved: bool) -> Result<()> {
    let key = id.to_owned();
    let run = run.to_owned();
    let root: Option<String> = app.db.read(move |db| {
        Ok(db.query_row("SELECT json_extract(goal_json,'$.prompt_run_id') FROM runs WHERE thread_id=? AND run_id=?
            AND json_extract(goal_json,'$.status') IN ('running','waiting')",
            [&key, &run], |r| r.get(0)).optional()?.flatten())
    }).await?;
    require(
        root.is_none_or(|root| reserved && app.hub.owns_goal(id, &root)),
        Code::CONFLICT,
    )
}

// Caller holds the Thread gate and has verified the prompt owner, or has
// established that its exact Focus lease ended.
async fn cancel_exact(
    app: Shared,
    id: String,
    run: String,
    reserved: Option<String>,
    orphaned: bool,
) -> Result<Option<Run>> {
    if let Some(live) = app.runs.active(&id, &run) {
        live.cancel.cancel();
        return Ok(None);
    }
    if orphaned || reserved.is_some() {
        let key = id.clone();
        let prior = run.clone();
        let stopped = app.db.write(move |tx| {
            let thread = threads::find(tx, &key)?;
            if !goal::prompt_head(tx, &thread, &prior)? {
                return Ok(false);
            }
            tx.execute("UPDATE runs SET goal_json=json_set(goal_json,'$.status','unverified_stop') WHERE run_id=?", [&prior])?;
            Ok(true)
        }).await?;
        if stopped {
            app.hub.invalidate("run", &id);
            app.hub.invalidate("thread", &id);
            return Ok(None);
        }
    }
    let key = id.clone();
    let prior = run.clone();
    let pending = app
        .db
        .read(move |db| {
            db.query_row(
                "SELECT approval_revision, latest_cut_id
                 FROM runs
                 WHERE thread_id=? AND run_id=? AND ended_at IS NULL AND
                 status='waiting_approval'",
                [key, prior],
                |r| {
                    Ok(Approval {
                        expected_approval_revision: r.get(0)?,
                        expected_cut_id: r.get(1)?,
                        decision: Decision::Cancel,
                    })
                },
            )
            .optional()?
            .ok_or_else(|| fail(Code::CONFLICT))
        })
        .await?;
    let successor = spawn(
        app,
        id,
        Offer {
            run_id: reserved,
            approval: Some((run, pending)),
            ..Offer::default()
        },
    )
    .await?;
    Ok(Some(successor))
}

/// The Thread gate fences the head against concurrent approval or admission.
pub async fn stop_orphaned_goal(
    app: &Shared,
    thread: &owlagent_protocol::Thread,
    active: Option<&str>,
) -> Result<()> {
    let run = if let Some(run) = active {
        run.to_owned()
    } else {
        let id = thread.thread_id.clone();
        let revision = thread.history_revision;
        app.db.read(move |db| Ok(db.query_row(
            "SELECT run_id FROM runs WHERE thread_id=? AND history_revision=? ORDER BY writer_epoch DESC LIMIT 1",
            params![id, revision], |r| r.get(0),
        )?)).await?
    };
    cancel_exact(app.clone(), thread.thread_id.clone(), run, None, true).await?;
    Ok(())
}

pub fn native_steering(app: &Shared, id: &str, run: &str) -> bool {
    app.runs
        .active(id, run)
        .is_some_and(|live| matches!(live.control, LiveControl::Native { .. }))
}

pub(crate) async fn steer(
    State(app): State<Shared>,
    Path((id, run)): Path<(String, String)>,
    Json(s): Json<Steer>,
) -> ApiResult<Json<Value>> {
    require(!s.submission_id.starts_with("mailbox:"), Code::BAD_REQUEST)?;
    let state = app.clone();
    let receipt = app
        .tasks
        .spawn(async move { submit(&state, id, run, s).await })
        .await
        .context("steer")??;
    Ok(Json(receipt))
}

pub async fn steer_mailbox(
    app: &Shared,
    id: &str,
    run: &str,
    message: &thread_bus::Pending,
) -> Result<()> {
    let admission = Steer {
        submission_id: format!("mailbox:{}", message.id),
        input_id: message.id.clone(),
        mode: SteerMode::Queued,
        parts: vec![json!(message.text())],
        consume_draft_revision: None,
    };
    submit(app, id.to_owned(), run.to_owned(), admission).await?;
    app.hub.invalidate("thread", id);
    Ok(())
}

async fn accept_steering(
    live: Live,
    prompt: RunInput,
    submission: &str,
    mode: SteerMode,
) -> Result<Value> {
    let LiveControl::Native {
        steering,
        text: steering_text,
    } = live.control
    else {
        unreachable!("ACP commits its own receipt before projecting the accepted text");
    };
    let text = input_text(&prompt);
    let offer = SteeringAdmission {
        input: prompt,
        submission_id: SubmissionId::new(submission),
        mode: match mode {
            SteerMode::BestEffortPreempt => HandoffMode::BestEffortPreempt,
            SteerMode::Queued => HandoffMode::Queued,
        },
    };
    let receipt = steering
        .submit(
            offer,
            SteeringOptions {
                cancellation: live.cancel,
                ..Default::default()
            },
            |record| {
                if let Some(text) = text {
                    steering_text
                        .lock()
                        .unwrap()
                        .insert(record.receipt.position, text);
                }
                Ok(())
            },
        )
        .await
        .map_err(|_| fail(Code::CONFLICT))?;
    Ok(json!(receipt))
}

async fn submit(app: &Shared, id: String, run: String, s: Steer) -> Result<Value> {
    let digest = checkpoint::hash(&serde_json::to_vec(&s)?);
    let (prompt, _) = input(app, id.clone(), s.input_id, s.parts).await?;
    let rid = run.clone();
    let tid = id.clone();
    let submission = s.submission_id.clone();
    let revision = s.consume_draft_revision;
    let control = app.runs.active(&id, &run);
    let is_acp = control
        .as_ref()
        .is_some_and(|live| matches!(live.control, LiveControl::Acp { .. }));
    let gate = if revision.is_some() {
        Some(app.runs.lock_draft(&format!("thread:{id}")).await)
    } else {
        None
    };
    let saved = app
        .db
        .write(move |tx| {
            let previous = tx
                .query_row(
                    "SELECT request_digest, receipt_json FROM steering_submissions
                     JOIN runs USING(run_id) WHERE thread_id=? AND run_id=? AND submission_id=?",
                    params![tid, rid, submission],
                    |r| Ok((r.get::<_, String>(0)?, r.get::<_, Option<String>>(1)?)),
                )
                .optional()?;
            if let Some((prior, receipt)) = previous {
                require(prior == digest, Code::CONFLICT)?;
                if let Some(raw) = receipt {
                    return Ok(Some(serde_json::from_str(&raw)?));
                }
                // ACP does not accept our idempotency key. A missing receipt
                // cannot authorize repeating an offer to that peer.
                require(!is_acp, Code::CONFLICT)?;
            }
            if let Some(rev) = revision {
                require(
                    drafts::has_revision(tx, &format!("thread:{tid}"), rev)?,
                    Code::CONFLICT,
                )?;
            }
            let n = tx.execute(
                "INSERT INTO steering_submissions
                 (run_id, submission_id, request_digest, draft_revision)
                 SELECT run_id, ?, ?, ? FROM runs WHERE thread_id=? AND run_id=?
                 AND status='running' AND ended_at IS NULL
                 ON CONFLICT(run_id, submission_id) DO UPDATE
                 SET request_digest=excluded.request_digest",
                params![submission, digest, revision, tid, rid],
            )?;
            require(n == 1, Code::CONFLICT)?;
            Ok(None)
        })
        .await?;
    if let Some(saved) = saved {
        return Ok(saved);
    }
    let live = control.ok_or_else(|| fail(Code::CONFLICT))?;
    if let LiveControl::Acp { steering, .. } = live.control {
        // External ACP can block while an editor continues in the same Thread.
        drop(gate);
        require(
            matches!(s.mode, SteerMode::BestEffortPreempt),
            Code::CONFLICT,
        )?;
        let text = input_text(&prompt);
        return steering
            .send(acp::content(prompt)?, text, s.submission_id, revision)
            .await;
    }
    let value = accept_steering(live, prompt, &s.submission_id, s.mode).await?;
    persist_steering(app, id, run, s.submission_id, revision, &value).await?;
    Ok(value)
}

pub(crate) async fn persist_acp_steering(
    app: &Shared,
    id: String,
    run: String,
    submission: String,
    revision: Option<u64>,
    value: &Value,
) -> Result<()> {
    let _gate = if revision.is_some() {
        Some(app.runs.lock_draft(&format!("thread:{id}")).await)
    } else {
        None
    };
    persist_steering(app, id, run, submission, revision, value).await
}

async fn persist_steering(
    app: &Shared,
    id: String,
    run: String,
    submission: String,
    revision: Option<u64>,
    value: &Value,
) -> Result<()> {
    let raw = value.to_string();
    let hub = app.hub.clone();
    app.db
        .publish(
            move |tx| {
                tx.execute(
                    "UPDATE steering_submissions
                     SET receipt_json=?
                     WHERE run_id=? AND submission_id=?",
                    params![raw, run, submission],
                )?;
                if let Some(message) = submission.strip_prefix("mailbox:") {
                    thread_bus::delivered(tx, &id, &run, message, &now()?)?;
                }
                let revision = match revision {
                    Some(rev) if drafts::has_revision(tx, &format!("thread:{id}"), rev)? => {
                        Some(rev)
                    }
                    _ => None,
                };
                drafts::consume(tx, &id, revision)
            },
            move |draft| {
                if let Some(draft) = draft {
                    hub.changed(draft);
                }
            },
        )
        .await
        .map(|_| ())
}

fn recover_steering(tx: &rusqlite::Transaction<'_>, root: &std::path::Path) -> Result<()> {
    let mut q = tx.prepare(
        "SELECT s.run_id,s.submission_id,s.draft_revision,r.thread_id,r.latest_checkpoint_digest
         FROM steering_submissions s JOIN runs r USING(run_id)
         WHERE s.receipt_json IS NULL AND r.latest_checkpoint_digest IS NOT NULL",
    )?;
    let mut rows = q.query([])?;
    while let Some(row) = rows.next()? {
        let id: String = row.get(3)?;
        let submission: String = row.get(1)?;
        let cut = checkpoint::load(root, &row.get::<_, String>(4)?)?;
        if let Some(record) = cut
            .state()
            .admissions
            .iter()
            .flatten()
            .find(|a| a.receipt.submission_id.as_str() == submission)
        {
            tx.execute(
                "UPDATE steering_submissions
                 SET receipt_json=?
                 WHERE run_id=? AND submission_id=?",
                params![
                    serde_json::to_string(&record.receipt)?,
                    row.get::<_, String>(0)?,
                    submission
                ],
            )?;
            if let Some(message) = submission.strip_prefix("mailbox:") {
                thread_bus::delivered(tx, &id, &row.get::<_, String>(0)?, message, &now()?)?;
            }
            if let Some(rev) = row.get::<_, Option<u64>>(2)? {
                let current = tx
                    .query_row(
                        "SELECT revision FROM composer_drafts WHERE scope_key=?",
                        [format!("thread:{id}")],
                        |r| r.get::<_, u64>(0),
                    )
                    .optional()?;
                if current == Some(rev) {
                    drafts::consume(tx, &id, Some(rev))?;
                }
            }
        }
    }
    Ok(())
}

/// Recover only the selected, armed writer. A crash between reservation and
/// claim restores the original approval; no competing feedback is synthesized.
pub async fn recover(app: &Shared) -> Result<()> {
    let root = app.root.clone();
    let batches = app.db.write(move |tx| {
        recover_steering(tx, &root)?;
        tx.execute("UPDATE generation_admissions SET state='uncertain' WHERE state IN ('admitted','held')", [])?;
        tx.execute("DELETE FROM pending_interactions", [])?;
        tx.execute("UPDATE envd_sessions SET status='detached' WHERE status='active'", [])?;
        let failed_at = now()?;
        tx.execute(
            "UPDATE runs SET status='failed', ended_at=?, pending_approvals_json=NULL,
             safe_failure_json=json_object('code','daemon_restarted'),
             goal_json=CASE WHEN goal_json IS NOT NULL THEN json_set(goal_json,'$.status','waiting','$.needs_restore_audit',json('true')) END
             WHERE ended_at IS NULL AND (status IN ('running', 'preparing') OR
                (status='waiting_approval' AND latest_cut_id IS NULL))",
            [&failed_at],
        )?;
        tx.execute(
            "UPDATE runs SET ended_at=NULL WHERE status='waiting_approval'
             AND latest_cut_id=(SELECT selected_cut_id FROM threads WHERE thread_id=runs.thread_id)",
            [],
        )?;
        // A prompt-owned Goal cannot restart autonomously after losing its socket.
        tx.execute("UPDATE restart_handoffs SET state='consumed' WHERE state<>'consumed'
            AND batch_id IN (SELECT run_id FROM runs WHERE json_extract(goal_json,'$.prompt_run_id') IS NOT NULL)", [])?;
        tx.execute("UPDATE runs SET goal_json=json_remove(
            json_set(goal_json,'$.status','unverified_stop','$.needs_restore_audit',json('false')), '$.prompt_run_id')
            WHERE json_extract(goal_json,'$.prompt_run_id') IS NOT NULL AND json_extract(goal_json,'$.status') IN ('running','waiting')", [])?;
        recover_waiting(tx, &root)?;
        tx.execute("UPDATE subagent_executions AS e SET child_run_id=r.run_id FROM runs AS r
            WHERE r.parent_execution_id=e.execution_id AND r.thread_id=e.child_thread_id
            AND r.status='waiting_approval' AND r.ended_at IS NULL", [])?;
        thread_bus::release_before_dispatch(tx, None)?;
        tx.execute("UPDATE restart_handoffs SET state='ready' WHERE state='watching'", [])?;
        let interrupted = tx.prepare("SELECT r.thread_id,r.run_id FROM runs r JOIN threads t USING(thread_id)
            WHERE t.role='worker' AND r.status='failed' AND r.ended_at=? AND r.safe_failure_json=json_object('code','daemon_restarted')
            AND NOT EXISTS (SELECT 1 FROM restart_handoffs h JOIN runs source ON source.run_id=h.batch_id
                WHERE h.state='ready' AND source.thread_id=r.thread_id AND source.status='failed'
                AND source.latest_cut_id=t.selected_cut_id)")?
            .query_map([&failed_at], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        for (id, run) in interrupted {
            thread_bus::worker_settled(tx, &id, &run, "failed", &failed_at)?;
        }
        let mut q = tx.prepare(
            "SELECT r.thread_id, r.run_id FROM restart_handoffs h
             JOIN runs r ON r.run_id=h.batch_id JOIN threads t USING(thread_id)
             WHERE h.state='ready' AND r.latest_cut_id=t.selected_cut_id AND r.status='failed'",
        )?;
        let rows = q.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?;
        Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
    }).await?;
    for (id, batch) in batches {
        // An absent Device or incompatible configuration leaves the batch ready.
        if spawn(
            app.clone(),
            id.clone(),
            Offer {
                recovery: Some(batch.clone()),
                ..Offer::default()
            },
        )
        .await
        .is_err()
        {
            let worker = id.clone();
            app.db
                .write(move |tx| {
                    thread_bus::worker_settled(tx, &worker, &batch, "failed", &now()?)?;
                    Ok(())
                })
                .await?;
            app.hub.invalidate("recovery_blocked", &id);
        }
    }
    Ok(())
}

// A pending-batch publication or suspended terminal cut can precede its detached RunResult. Persist only public
// identifiers here, never the private proposed tool operands.
fn recover_waiting(tx: &rusqlite::Transaction<'_>, root: &std::path::Path) -> Result<()> {
    let mut waiting = tx.prepare(
        "SELECT r.run_id, r.latest_checkpoint_digest FROM runs r JOIN threads t USING(thread_id)
         WHERE r.latest_cut_id=t.selected_cut_id AND r.status='failed'
         AND r.latest_boundary_kind IN ('Waiting','Terminal')",
    )?;
    let rows = waiting.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?;
    for row in rows {
        let (run, digest) = row?;
        let cut = checkpoint::load(root, &digest)?;
        let state = cut.state();
        if matches!(
            state.frontier,
            Frontier::Waiting
                | Frontier::Terminal {
                    disposition: RunDisposition::Suspended,
                    ..
                }
        ) && let Some(d) = &state.deferred
            && d.accepted.is_none()
        {
            let public = d
                .targets
                .iter()
                .map(|t| json!({"request_id": t.request.request_id, "target": t.request.target}))
                .collect::<Vec<_>>();
            tx.execute(
                "UPDATE runs SET ended_at=NULL, status='waiting_approval', approval_revision=1,
                 pending_approvals_json=?, safe_failure_json=NULL WHERE run_id=?",
                params![serde_json::to_string(&public)?, run],
            )?;
        }
    }
    Ok(())
}

#[tokio::test]
async fn a_held_draft_scope_does_not_block_another_editor() {
    let runs = RunSupervisor::default();
    let first = runs.lock_draft("thread:first").await;
    let mut same = Box::pin(runs.lock_draft("thread:first"));
    assert!(futures_util::poll!(&mut same).is_pending());
    let mut other = Box::pin(runs.lock_draft("thread:other"));
    assert!(futures_util::poll!(&mut other).is_ready());
    drop(first);
    drop(same.await);
}
