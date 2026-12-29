//! The supervisor owns the stream, not the request or any attached surface.
use crate::{
    checkpoint::{self, Owner},
    display::Projection,
    drafts,
    http::{ApiResult, Shared, fail, require},
    now,
    threads::{self, new_id},
};
use anyhow::{Context, Result, ensure};
use axum::{
    Json, Router,
    extract::{Path, Query, State},
    http::StatusCode as Code,
    routing::{get, post},
};
use futures_util::StreamExt;
use owlagent::{
    Agent, CheckpointBinding, Content, EnvironmentCapability, HistoryScope, LineageId,
    ModelBinding, RunAuthority, RunBindings, RunEvent, RunId, RunIdentity, RunInput, RunOverrides,
    RunResult, RunResultView, RunStream, ThreadId, WorkingStateCapability,
    core::{BytesValue, CutId, MediaSource, SubmissionId},
    harness::{
        capability::{
            browser::BrowserCapability,
            codeact::{CodeActCapability, CodeActRunner},
        },
        checkpoint::{
            BoundaryKind, CheckpointCandidate, CheckpointCompatibility, PublicationSelection,
            RestoreRequest,
        },
        run::{CheckpointBlobs, HostConfiguration},
        steering::{HandoffMode, SteeringAdmission, SteeringHandle, SteeringOptions},
        tools::{
            ApprovalDecision, DeferredFeedback, DeferredRequestKind, DeferredToolEntry,
            DeferredToolResume, ExternalResult, PermissionMode, ThreadOrdering, ToolPermissions,
            UserInteractionCapability,
        },
    },
};
use owlagent_protocol::{Approval, ConfigPatch, Decision, Run, StartRun, Steer, SteerMode, Thread};
use rusqlite::{OptionalExtension, params};
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};
use tokio_util::sync::CancellationToken;

pub fn routes() -> Router<Shared> {
    Router::new()
        .route("/runs", get(list))
        .route("/threads/{id}/runs", post(start))
        .route("/threads/{id}/runs/{run_id}/steer", post(steer))
        .route("/threads/{id}/runs/{run_id}/cancel", post(cancel))
        .route("/threads/{id}/runs/{run_id}/approvals", post(approve))
}
#[derive(Default)]
pub struct RunSupervisor {
    live: Mutex<HashMap<String, Live>>,
    pub draft_gate: tokio::sync::Mutex<()>,
}
#[derive(Clone)]
struct Live {
    run: String,
    steering: SteeringHandle,
    steering_text: crate::display::SteeringText,
    cancel: CancellationToken,
}
impl RunSupervisor {
    pub fn count(&self) -> u32 {
        u32::try_from(self.live.lock().unwrap().len()).unwrap_or(u32::MAX)
    }
    pub fn shutdown_if_idle(&self, stop: &CancellationToken) -> bool {
        let live = self.live.lock().unwrap();
        if live.is_empty() {
            stop.cancel();
            true
        } else {
            false
        }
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
}
async fn list(
    State(app): State<Shared>,
    Query(filter): Query<RunFilter>,
) -> ApiResult<Json<Vec<Run>>> {
    Ok(Json(
        app.db
            .read(move |db| {
                let mut q = db.prepare(if filter.active {
                    "SELECT run_id, thread_id, status, approval_revision, latest_cut_id FROM
                     runs WHERE ended_at IS NULL ORDER BY started_at DESC"
                } else {
                    "SELECT run_id, thread_id, status, approval_revision, latest_cut_id FROM
                     runs ORDER BY started_at DESC LIMIT 200"
                })?;
                Ok(q.query_map([], |r| {
                    Ok(Run {
                        run_id: r.get(0)?,
                        thread_id: r.get(1)?,
                        status: r.get(2)?,
                        approval_revision: r.get(3)?,
                        latest_cut_id: r.get(4)?,
                    })
                })?
                .collect::<rusqlite::Result<_>>()?)
            })
            .await?,
    ))
}
async fn input(app: &Shared, id: String, input_id: String, parts: Vec<Value>) -> Result<RunInput> {
    let root = app.root.clone();
    app.db
        .read(move |c| {
            require(
                !parts.is_empty() && parts.len() <= 64 && !input_id.is_empty(),
                Code::BAD_REQUEST,
            )?;
            let mut content = vec![];
            let mut size = 0;
            for part in parts {
                if let Some(text) = part.as_str().or_else(|| part["text"].as_str()) {
                    require(!text.is_empty(), Code::BAD_REQUEST)?;
                    content.push(Content::Text(text.into()));
                } else if let Some(att) = part["attachment_id"].as_str() {
                    threads::attachment(c, &id, att)?;
                    let bytes = std::fs::read(
                        root.join("threads").join(&id).join("attachments").join(att),
                    )?;
                    size += bytes.len();
                    require(size <= 10 * 1024 * 1024, Code::PAYLOAD_TOO_LARGE)?;
                    let media_type = part["media_type"]
                        .as_str()
                        .unwrap_or("application/octet-stream")
                        .to_owned();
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
                            display_name: None,
                        }
                    });
                } else {
                    return Err(fail(Code::BAD_REQUEST));
                }
            }
            Ok(RunInput::keyed("owner", input_id, content))
        })
        .await
}
async fn start(
    State(app): State<Shared>,
    Path(id): Path<String>,
    Json(start): Json<StartRun>,
) -> ApiResult<(Code, Json<Run>)> {
    require(
        matches!(start.mode.as_deref(), None | Some("normal" | "goal")),
        Code::BAD_REQUEST,
    )?;
    let prompt = input(&app, id.clone(), new_id("input"), start.parts).await?;
    let plan = Offer {
        recovery: None,
        prompt: Some(prompt),
        patch: start.config_patch,
        approval: None,
        model: start.run_model_id,
        draft: start.consume_draft_revision,
    };
    Ok((Code::ACCEPTED, Json(spawn(app, id, plan).await?)))
}
async fn approve(
    State(app): State<Shared>,
    Path((id, run)): Path<(String, String)>,
    Json(a): Json<Approval>,
) -> ApiResult<Json<Run>> {
    let plan = Offer {
        recovery: None,
        prompt: None,
        patch: None,
        approval: Some((run, a)),
        model: None,
        draft: None,
    };
    Ok(Json(spawn(app, id, plan).await?))
}
#[derive(Default)]
struct Offer {
    recovery: Option<String>,
    prompt: Option<RunInput>,
    patch: Option<ConfigPatch>,
    approval: Option<(String, Approval)>,
    model: Option<String>,
    draft: Option<u64>,
}
struct Prepared {
    thread: Thread,
    selection: PublicationSelection,
    cut: Option<Arc<CheckpointCandidate>>,
    model: Option<String>,
    approval: Option<(String, u64)>,
    expected_composition: Option<String>,
    closing: bool,
}
async fn prepare(app: &Shared, id: String, offer: &Offer) -> Result<Prepared> {
    let prev = offer.approval.as_ref().map(|(run, a)| {
        (
            run.clone(),
            a.expected_cut_id.clone(),
            a.expected_approval_revision,
        )
    });
    let root = app.root.clone();
    let recovery = offer.recovery.clone();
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
            let approval = if let Some((old, expected, revision)) = prev {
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
            if let Some(parent) = parent {
                let hash: String = conn
                    .query_row(
                        "SELECT composition_digest
                         FROM runs
                         WHERE thread_id=? AND run_id=? AND latest_cut_id=?",
                        params![id, parent, thread.selected_cut_id],
                        |r| r.get(0),
                    )
                    .optional()?
                    .ok_or_else(|| fail(Code::CONFLICT))?;
                let raw = std::fs::read(root.join(format!("cas/compositions/{hash}.json")))?;
                ensure!(checkpoint::hash(&raw) == hash, "composition digest");
                model = serde_json::from_slice::<Value>(&raw)?["model_id"]
                    .as_str()
                    .map(str::to_owned);
                expected_composition = Some(hash);
            }
            let selection = PublicationSelection {
                scope: HistoryScope {
                    thread_id: ThreadId::new(&id),
                    lineage_id: LineageId::new(lineage),
                },
                writer_run: RunId::new(new_id("run")),
                predecessor_cut_id: thread.selected_cut_id.as_ref().map(CutId::new),
                base_revision,
                writer_epoch: thread.writer_epoch + 1,
            };
            Ok(Prepared {
                thread,
                selection,
                cut,
                model,
                approval,
                expected_composition,
                closing,
            })
        })
        .await?;
    if let Some(patch) = &offer.patch {
        preview_patch(&mut p.thread, patch)?;
    }
    Ok(p)
}

fn preview_patch(t: &mut Thread, patch: &ConfigPatch) -> Result<()> {
    require(
        u64::try_from(t.config_version).ok() == Some(patch.expected_config_version),
        Code::CONFLICT,
    )?;
    if let Some(v) = &patch.agent_id {
        t.config.agent_id.clone_from(v);
    }
    if let Some(v) = &patch.default_model_id {
        t.config.default_model_id = Some(v.clone());
    }
    if let Some(v) = &patch.environment_profile_id {
        t.config.environment_profile_id.clone_from(v);
    }
    if let Some(v) = &patch.browser_bindings {
        t.config.browser_bindings.clone_from(v);
    }
    Ok(())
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
fn permissions(a: &Value) -> Result<ToolPermissions> {
    let mut permissions = ToolPermissions::default();
    if let Some(rules) = a["tool_permissions"].as_object() {
        for (name, v) in rules {
            permissions.rules.insert(
                name.clone(),
                match v.as_str() {
                    Some("ask") => PermissionMode::Ask,
                    Some("allow") => PermissionMode::Allow,
                    Some("deny") => PermissionMode::Deny,
                    _ => return Err(fail(Code::UNPROCESSABLE_ENTITY)),
                },
            );
        }
    }
    Ok(permissions)
}
fn host(
    app: &Shared,
    p: &Prepared,
    binding: ModelBinding<'static>,
    compatibility: CheckpointCompatibility,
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
fn check_profile(p: &Prepared, binding: &ModelBinding<'_>) -> Result<CheckpointCompatibility> {
    let conf = &p.thread.config;
    let compatibility = CheckpointCompatibility {
        definition: format!("app-v1:{}", conf.agent_id),
        output: "text-v1".into(),
    };
    if let Some(cut) = &p.cut {
        require(
            cut.state().compatibility.as_ref() == Some(&compatibility)
                && &cut.state().model_profile == binding.adapter().profile(),
            Code::CONFLICT,
        )?;
    }
    Ok(compatibility)
}
async fn bind(app: &Shared, p: &Prepared, offer: &mut Offer) -> Result<Bound> {
    let snapshot = app.config.borrow().clone();
    let tree = &snapshot.tree;
    let generation = &snapshot.status.generation;
    let conf = &p.thread.config;
    let agent = tree.get(&format!("agents/{}", conf.agent_id));
    require(
        agent.is_some() || conf.agent_id == "default",
        Code::UNPROCESSABLE_ENTITY,
    )?;
    let a = agent.unwrap_or(&Value::Null);
    let model_id = offer
        .model
        .as_deref()
        .or(p.model.as_deref())
        .or(conf.default_model_id.as_deref())
        .unwrap_or_else(|| snapshot.default_model(&conf.agent_id));
    let model = tree
        .get(&format!("models/{model_id}"))
        .unwrap_or(&Value::Null);
    let raw = serde_json::to_vec(
        &json!({"generation":generation,"config":conf,"project_id":p.thread.project_id,"model_id":model_id}),
    )?;
    let root = app.root.clone();
    let composition =
        tokio::task::spawn_blocking(move || checkpoint::store(&root, "compositions", &raw))
            .await??;
    require(
        p.expected_composition
            .as_ref()
            .is_none_or(|d| d == &composition),
        Code::CONFLICT,
    )?;
    let mounts = app
        .envd
        .mounts(app.db.clone(), &snapshot, &p.thread)
        .await?;
    let binding: ModelBinding<'static> =
        app.credentials.model(model, &p.selection.scope.thread_id)?;
    let compatibility = check_profile(p, &binding)?;
    let (mut bindings, cancel) = host(app, p, binding, compatibility, &composition);
    let s = &p.selection;
    let mut builder = Agent::builder(&conf.agent_id)
        .unpriced()
        .instructions(a["instructions"].as_str().unwrap_or(""))
        .capability(WorkingStateCapability)
        .capability(UserInteractionCapability::default());
    if let Some(mounts) = mounts {
        builder = builder.capability(EnvironmentCapability::default());
        bindings = bindings.with_mounts(mounts);
    }
    if !conf.browser_bindings.is_empty() {
        builder = builder.capability(BrowserCapability::default());
        bindings = bindings.with_browsers(app.browsers.catalog(&conf.browser_bindings)?);
    }
    if a["codeact"] == true {
        builder = builder.capability(CodeActCapability::new([
            CodeActRunner::Inline,
            CodeActRunner::Program,
        ]));
        bindings = bindings.with_codeact_runtime(app.workers.clone());
    }
    let agent = builder
        .tool_permissions(permissions(a)?)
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
    // Losing the HTTP request after SQLite admission must not drop the only driver.
    app.tasks.spawn(admit(app.clone(), id, offer)).await?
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
    let prepared = prepare(&app, id.clone(), &offer).await?;
    let initial = offer.prompt.as_ref().and_then(input_text);
    let excerpt = initial
        .as_ref()
        .map(|text| text.chars().take(240).collect());
    let Bound {
        stream,
        composition,
        cancel,
    } = bind(&app, &prepared, &mut offer).await?;
    let s = &prepared.selection;
    let run = s.writer_run.as_str().to_owned();
    let old = prepared.approval.as_ref().map(|a| a.0.clone());
    let previous = old.clone().or_else(|| offer.recovery.clone());
    let projection = Projection::new(&app, &s.scope, &s.writer_run, previous, initial).await?;
    let live = Live {
        run: run.clone(),
        steering: stream.steering(),
        steering_text: projection.steering.clone(),
        cancel: cancel.clone(),
    };
    if let Err(e) = reserve(&app, prepared, live, offer, composition, excerpt).await {
        app.runs.remove(&id, &run);
        return Err(e);
    }
    app.hub.invalidate("run", &id);
    // Focus owns the active slot even before the first model response.
    app.hub.focus(
        &id,
        json!({"op":"focus.approval_state", "run_id":run,
            "status":"running", "latest_cut_id":null, "approval_revision":0,
            "pending_approvals":[], "pending_interactions":[]}),
    );
    let key = id.clone();
    let rid = run.clone();
    let state = app.clone();
    app.tasks.spawn(async move {
        let terminal = Box::pin(drive(&state, stream, projection)).await;
        cancel.cancel();
        if finish(&state, key.clone(), rid.clone(), old, terminal)
            .await
            .is_err()
        {
            state.runs.remove(&key, &rid);
        }
    });
    Ok(Run {
        thread_id: id,
        run_id: run,
        status: "running".into(),
        latest_cut_id: None,
        approval_revision: 0,
    })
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

async fn reserve(
    app: &Shared,
    prepared: Prepared,
    live: Live,
    offer: Offer,
    composition: String,
    excerpt: Option<String>,
) -> Result<()> {
    let s = prepared.selection;
    let instance = app.status.instance_id.clone();
    let hub = app.hub.clone();
    let approval = prepared.approval;
    let rev = prepared.thread.config_version;
    let _draft = if offer.draft.is_some() {
        Some(app.runs.draft_gate.lock().await)
    } else {
        None
    };
    let supervisor = app.clone();
    app.db
        .publish(
            move |tx| {
                let run = s.writer_run.as_str();
                let id = s.scope.thread_id.as_str();
                let now = now()?;
                let segment = reserve_segment(tx, id, approval, offer.recovery, &now)?;
                let current = threads::find(tx, id)?;
                require(
                    current.writer_epoch + 1 == s.writer_epoch
                        && current.config_version == rev
                        && current.selected_cut_id.as_deref()
                            == s.predecessor_cut_id.as_ref().map(CutId::as_str),
                    Code::CONFLICT,
                )?;
                if let Some(patch) = offer.patch {
                    threads::patch_config(tx, id, patch)?;
                }
                let draft = drafts::consume(tx, id, offer.draft)?;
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
                     composition_digest, predecessor_cut_id, status, started_at)
                     VALUES(?, ?, ?, ?, ?, ?, ?, 'running', ?)",
                    params![
                        run,
                        id,
                        segment,
                        instance,
                        s.writer_epoch,
                        composition,
                        current.selected_cut_id,
                        now
                    ],
                )?;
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
    let mut error = None;
    let status = if let Ok(result) = outcome {
        usage = Some(
            json!({"requests":result.usage.requests,"tokens":result.usage.tokens}).to_string(),
        );
        match result.view() {
            RunResultView::Completed(text) => {
                reply = text.map(|v| v.chars().take(240).collect::<String>());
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
    let state = app.clone();
    let waiting = status == "waiting_approval";
    app.db
        .publish(
            move |tx| {
                let timestamp = now()?;
                let n = tx.execute(
                    "UPDATE runs
                     SET status=?1, approval_revision=?2, pending_approvals_json=?3, ended_at=?4,
                     usage_summary_json=?5, safe_failure_json=?6
                     WHERE run_id=?7 AND ended_at IS NULL",
                    params![
                        status,
                        waiting,
                        waiting.then(|| approvals.to_string()),
                        (!waiting).then_some(&timestamp),
                        usage,
                        error,
                        run
                    ],
                )?;
                ensure!(n == 1, "stale completion");
                if let Some(old) = old {
                    tx.execute(
                        "UPDATE runs
                         SET ended_at=NULL
                         WHERE run_id=? AND status='waiting_approval' AND latest_cut_id=(SELECT
                         selected_cut_id
                         FROM threads
                         WHERE thread_id=?)",
                        params![old, id],
                    )?;
                }
                tx.execute(
                    "UPDATE threads
                     SET latest_reply_excerpt=coalesce(?1, latest_reply_excerpt), reply_kind=CASE
                     WHEN ?1 IS NULL THEN reply_kind ELSE 'final' END,
                     completion_version=completion_version+1, last_completed_run_id=?2,
                     activity_at=?3, touched_at=?3
                     WHERE thread_id=?4",
                    params![reply, run, timestamp, id],
                )?;
                tx.execute(
                    "UPDATE restart_handoffs SET state='consumed' WHERE batch_id=?",
                    [&run],
                )?;
                let latest: Option<String> = tx.query_row(
                    "SELECT latest_cut_id FROM runs WHERE run_id=?",
                    [&run],
                    |r| r.get(0),
                )?;
                Ok((id, run, approvals, latest))
            },
            move |(id, run, approvals, latest)| {
                state.runs.remove(id, run);
                state.hub.invalidate("run", id);
                state.hub.focus(
                    id,
                    json!({
                        "op":"focus.approval_state", "run_id":run, "latest_cut_id":latest,
                        "approval_revision":u64::from(waiting), "pending_approvals":approvals,
                        "pending_interactions":[], "status":status
                    }),
                );
            },
        )
        .await?;
    Ok(())
}
async fn cancel(
    State(app): State<Shared>,
    Path((id, run)): Path<(String, String)>,
) -> ApiResult<Code> {
    if let Some(live) = app.runs.active(&id, &run) {
        live.cancel.cancel();
        return Ok(Code::ACCEPTED);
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
    spawn(
        app,
        id,
        Offer {
            approval: Some((run, pending)),
            ..Offer::default()
        },
    )
    .await?;
    Ok(Code::ACCEPTED)
}
async fn steer(
    State(app): State<Shared>,
    Path((id, run)): Path<(String, String)>,
    Json(s): Json<Steer>,
) -> ApiResult<Json<Value>> {
    let state = app.clone();
    let receipt = app
        .tasks
        .spawn(async move {
            // The SDK guard is synchronous and cannot do I/O. Serialize the offer
            // with other draft writers and journal the durable acknowledgement.
            let _gate = state.runs.draft_gate.lock().await;
            submit(&state, id, run, s).await
        })
        .await
        .context("steer")??;
    Ok(Json(receipt))
}

async fn accept_steering(
    live: Live,
    prompt: RunInput,
    submission: &str,
    mode: SteerMode,
) -> Result<Value> {
    let text = input_text(&prompt);
    let offer = SteeringAdmission {
        input: prompt,
        submission_id: SubmissionId::new(submission),
        mode: match mode {
            SteerMode::BestEffortPreempt => HandoffMode::BestEffortPreempt,
            SteerMode::Queued => HandoffMode::Queued,
        },
    };
    let receipt = live
        .steering
        .submit(
            offer,
            SteeringOptions {
                cancellation: live.cancel,
                ..Default::default()
            },
            |record| {
                if let Some(text) = text {
                    live.steering_text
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
    let prompt = input(app, id.clone(), s.input_id, s.parts).await?;
    let rid = run.clone();
    let tid = id.clone();
    let submission = s.submission_id.clone();
    let revision = s.consume_draft_revision;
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
            }
            if let Some(rev) = revision {
                let current = tx
                    .query_row(
                        "SELECT revision FROM composer_drafts WHERE scope_key=?",
                        [format!("thread:{tid}")],
                        |r| r.get::<_, u64>(0),
                    )
                    .optional()?;
                require(current == Some(rev), Code::CONFLICT)?;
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
    let live = app
        .runs
        .active(&id, &run)
        .ok_or_else(|| fail(Code::CONFLICT))?;
    let value = accept_steering(live, prompt, &s.submission_id, s.mode).await?;
    let raw = value.to_string();
    let hub = app.hub.clone();
    app.db
        .publish(
            move |tx| {
                tx.execute(
                    "UPDATE steering_submissions
                     SET receipt_json=?
                     WHERE run_id=? AND submission_id=?",
                    params![raw, run, s.submission_id],
                )?;
                drafts::consume(tx, &id, revision)
            },
            move |draft| {
                if let Some(draft) = draft {
                    hub.changed(draft);
                }
            },
        )
        .await?;
    Ok(value)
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
        tx.execute("UPDATE envd_sessions SET status='detached' WHERE status='active'", [])?;
        tx.execute(
            "UPDATE runs SET status='failed', ended_at=?
             WHERE ended_at IS NULL AND status IN ('running', 'preparing')",
            [now()?],
        )?;
        tx.execute(
            "UPDATE runs SET ended_at=NULL WHERE status='waiting_approval'
             AND latest_cut_id=(SELECT selected_cut_id FROM threads WHERE thread_id=runs.thread_id)",
            [],
        )?;
        recover_waiting(tx, &root)?;
        tx.execute("UPDATE restart_handoffs SET state='ready' WHERE state='watching'", [])?;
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
                recovery: Some(batch),
                ..Offer::default()
            },
        )
        .await
        .is_err()
        {
            app.hub.invalidate("recovery_blocked", &id);
        }
    }
    Ok(())
}

// A Waiting publication can precede its detached RunResult. Persist only public
// identifiers here, never the private proposed tool operands.
fn recover_waiting(tx: &rusqlite::Transaction<'_>, root: &std::path::Path) -> Result<()> {
    let mut waiting = tx.prepare(
        "SELECT r.run_id, r.latest_checkpoint_digest FROM runs r JOIN threads t USING(thread_id)
         WHERE r.latest_cut_id=t.selected_cut_id AND r.status='failed'
         AND r.latest_boundary_kind='Waiting'",
    )?;
    let rows = waiting.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?;
    for row in rows {
        let (run, digest) = row?;
        let cut = checkpoint::load(root, &digest)?;
        if let Some(d) = &cut.state().deferred
            && d.accepted.is_none()
        {
            let public = d
                .targets
                .iter()
                .map(|t| json!({"request_id": t.request.request_id, "target": t.request.target}))
                .collect::<Vec<_>>();
            tx.execute(
                "UPDATE runs SET ended_at=NULL, status='waiting_approval', approval_revision=1,
                 pending_approvals_json=? WHERE run_id=?",
                params![serde_json::to_string(&public)?, run],
            )?;
        }
    }
    Ok(())
}
