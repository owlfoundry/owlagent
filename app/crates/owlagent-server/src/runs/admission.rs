//! Prepare a Run and commit its single fenced writer slot.
use super::Live;
use super::LiveControl;
use super::drive::Terminal;
use super::drive::announce;
use super::drive::drive;
use super::drive::finish;
use super::drive::settle_with_recovery;
use super::native::Bound;
use super::native::bind;
use super::request::AuthoredInput;
use crate::acp;
use crate::cas::{CasLease, Kind};
use crate::checkpoint;
use crate::collaboration;
use crate::display::Projection;
use crate::drafts;
use crate::goal;
use crate::http::Shared;
use crate::http::fail;
use crate::http::require;
use crate::now;
use crate::subagents;
use crate::thread_bus;
use crate::threads;
use crate::threads::new_id;
use anyhow::Context;
use anyhow::Result;
use axum::http::StatusCode as Code;
use owlagent::Content;
use owlagent::HistoryScope;
use owlagent::LineageId;
use owlagent::RunId;
use owlagent::RunInput;
use owlagent::ThreadId;
use owlagent::core::CutId;
use owlagent::harness::checkpoint::CheckpointCandidate;
use owlagent::harness::checkpoint::PublicationSelection;
use owlagent::harness::subagents::acp::PromptControls;
use owlagent::harness::subagents::acp::StopReason;
use owlagent_protocol::AgentRuntime;
use owlagent_protocol::Approval;
use owlagent_protocol::ConfigPatch;
use owlagent_protocol::Decision;
use owlagent_protocol::Run;
use owlagent_protocol::Thread;
use rusqlite::OptionalExtension;
use rusqlite::params;
use serde_json::Value;
use serde_json::json;
use std::sync::Arc;
use tokio_util::sync::CancellationToken;

#[derive(Default)]
pub(super) struct Offer {
    pub(super) run_id: Option<String>,
    pub(super) acp_ancestry: Option<Vec<String>>,
    pub(super) workspace_roots: Option<Vec<String>>,
    pub(super) system_prompt_append: Option<String>,
    pub(super) recovery: Option<String>,
    pub(super) prompt: Option<RunInput>,
    pub(super) patch: Option<ConfigPatch>,
    pub(super) approval: Option<(String, Approval)>,
    pub(super) model: Option<String>,
    pub(super) draft: Option<drafts::Capture>,
    pub(super) guest: Option<crate::sharing::GuestSession>,
    pub(super) child: Option<subagents::Admission>,
    pub(super) snapshot: Option<crate::config::Config>,
    pub(super) authored: Option<AuthoredInput>,
    pub(super) retry: Option<String>,
    pub(super) mailbox: Vec<thread_bus::Pending>,
    pub(super) automatic: bool,
    pub(super) carry_goal: bool,
    pub(super) goal_predecessor: Option<String>,
    pub(super) silent: Arc<std::sync::atomic::AtomicBool>,
    pub(super) goal: Option<owlagent_protocol::GoalView>,
}
pub(super) struct Prepared {
    pub(super) acp_ancestry: Option<Vec<String>>,
    pub(super) workspace_roots: Option<Vec<String>>,
    pub(super) system_prompt_append: Option<String>,
    pub(super) snapshot: crate::config::Config,
    pub(super) thread: Thread,
    pub(super) selection: PublicationSelection,
    pub(super) cut: Option<Arc<CheckpointCandidate>>,
    pub(super) model: Option<String>,
    pub(super) approval: Option<(String, u64)>,
    pub(super) expected_composition: Option<String>,
    pub(super) closing: bool,
    pub(super) limits: Option<owlagent::harness::subagents::PlanLimits>,
    pub(super) rebind_bytes: Option<Vec<u8>>,
}
#[expect(
    clippy::too_many_lines,
    reason = "prepare an immutable writer offer in one database snapshot"
)]
pub(super) async fn prepare(app: &Shared, id: String, offer: &Offer) -> Result<Prepared> {
    let prev = offer.approval.as_ref().map(|(run, a)| {
        (
            run.clone(),
            a.expected_cut_id.clone(),
            a.expected_approval_revision,
        )
    });
    let cas = app.db.cas.clone();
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
    let (mut p, cut, composition, generation) = app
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
            let cut = digest.map(|d| cas.lease(Kind::Checkpoint, d)).transpose()?;
            if let Some(previous) = &resumed {
                require(
                    thread.selected_cut_id.as_deref() == Some(previous.cut.as_str()),
                    Code::CONFLICT,
                )?;
            }
            let (limits, generation) = if let Some(limits) = child_limits {
                (Some(limits), None)
            } else if let Some((limits, generation)) = subagents::options(conn, &id)? {
                require(prev.is_some() || recovery.is_some(), Code::CONFLICT)?;
                let saved = (snapshot.status.generation.as_deref() != Some(&generation)).then_some(generation);
                (Some(limits), saved)
            } else {
                (None, None)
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
            let composition = scope_hash.map(|d| cas.lease(Kind::Composition, d)).transpose()?;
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
            Ok((Prepared {
                snapshot,
                thread,
                selection,
                cut: None,
                model: None,
                approval,
                expected_composition,
                acp_ancestry: None,
                workspace_roots: None,
                system_prompt_append: None,
                closing,
                limits,
                rebind_bytes: None,
            }, cut, composition, generation))
        })
        .await?;
    if cut.is_some() || composition.is_some() || generation.is_some() {
        let root = app.root.clone();
        p = tokio::task::spawn_blocking(move || -> Result<_> {
            p.cut = cut.map(checkpoint::load).transpose()?;
            if let Some(lease) = composition {
                let composition: Value = serde_json::from_slice(&lease.read()?)?;
                if p.expected_composition.is_some() {
                    p.model = composition["model_id"].as_str().map(str::to_owned);
                }
                p.workspace_roots =
                    serde_json::from_value(composition["workspace_roots_override"].clone())?;
                p.system_prompt_append = composition["system_prompt_append"]
                    .as_str()
                    .map(str::to_owned);
                p.acp_ancestry = serde_json::from_value(composition["acp_ancestry"].clone())?;
            }
            if let Some(generation) = generation {
                p.snapshot = crate::config::generation(&root, &generation)?;
            }
            Ok(p)
        })
        .await
        .context("load Run inputs")??;
    }
    if let Some(patch) = &offer.patch {
        p.thread.config = threads::preview_config(&p.snapshot.resolved.root, &p.thread, patch)?;
    }
    if let Some(roots) = &offer.workspace_roots {
        require(
            p.thread.kind == owlagent_protocol::ThreadKind::Root
                && p.thread.role == owlagent_protocol::ThreadRole::Ordinary
                && !p.thread.archived,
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

pub(super) async fn spawn(app: Shared, id: String, offer: Offer) -> Result<Run> {
    // Register the exact reservation before detaching admission, so an observation
    // after loss of the HTTP response cannot race a still-binding writer.
    let activity = app.thread_bus.activity(&id);
    let Some(run_id) = offer.run_id.clone() else {
        let state = app.clone();
        return app
            .tasks
            .spawn(async move {
                let _activity = activity;
                Box::pin(admit(state, id, offer)).await
            })
            .await?;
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
            let _activity = activity;
            let result = Box::pin(admit(state.clone(), id, offer)).await;
            state.runs.admissions.lock().unwrap().remove(&run_id);
            result
        })
        .await?
}
pub(super) fn input_text(input: &RunInput) -> Option<String> {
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
    let blob_use = app.blob_users.clone().read_owned().await;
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
        let _blob_use = blob_use;
        let terminal = Box::pin(drive(&state, stream, projection)).await;
        cancel.cancel();
        let terminal = terminal.map(|mut result| {
            if silent.load(std::sync::atomic::Ordering::Acquire) {
                result.output = None;
            }
            result
        });
        finish(&state, key, rid, old, terminal).await;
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
        && prepared.thread.kind == owlagent_protocol::ThreadKind::Root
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
    let cas = app.db.cas.clone();
    let composition =
        tokio::task::spawn_blocking(move || cas.store(Kind::Composition, &raw)).await??;
    let cancel = CancellationToken::new();
    let cancel_on_error = cancel.clone().drop_guard();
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
    let workspace = plan.file_workspace()?;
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
        workspace,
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
        let _cancel_on_exit = cancel_on_error;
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
        settle_with_recovery(&state, key, rid, None, terminal).await;
    });
    Ok(running(id, run, goal))
}

pub(super) fn running(id: String, run: String, goal: Option<owlagent_protocol::GoalView>) -> Run {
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
                 WHERE run_id=? AND state='ready'",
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
    composition: CasLease,
    excerpt: Option<String>,
) -> Result<()> {
    let rebind = if let Some(bytes) = prepared.rebind_bytes {
        let cas = app.db.cas.clone();
        Some(tokio::task::spawn_blocking(move || cas.store(Kind::Checkpoint, &bytes)).await??)
    } else {
        None
    };
    let rebind_digest = rebind.as_ref().map(|lease| lease.digest().to_owned());
    let composition_digest = composition.digest().to_owned();
    let s = prepared.selection;
    let instance = app.status.instance_id.clone();
    let hub = app.hub.clone();
    let approval = prepared.approval;
    let rev = prepared.thread.config_version;
    let human = offer.authored.is_some()
        && offer.child.is_none()
        && !offer.automatic
        && offer.retry.is_none();
    let draft_guard = if offer.draft.is_some() || human {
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
    #[cfg(test)]
    let queued = tokio::time::Instant::now();
    app.db
        .publish(
            move |tx| {
                #[cfg(test)]
                if approval.is_some() {
                    crate::tests::load::measure("native_approval_writer_wait_us", queued.elapsed());
                }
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
                    require(current.kind == owlagent_protocol::ThreadKind::Root && current.role == owlagent_protocol::ThreadRole::Ordinary && !current.archived, Code::CONFLICT)?;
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
                if let Some(guest) = &offer.guest { guest.thread(tx, &supervisor, id, true, true)?; }
                let draft = drafts::consume_send(tx, id, offer.draft.as_ref(), human)?;
                if let Some(digest) = rebind_digest {
                    let cut = prepared.cut.as_ref().context("rebind cut")?;
                    checkpoint::receipt_insert(tx, cut, &digest, s.base_revision)?;
                    let (input, limit) = checkpoint::context(cut);
                    checkpoint::retire_selected_handoff(tx, id)?;
                    tx.execute(
                        "UPDATE threads SET selected_cut_id=?, selected_checkpoint_digest=?, base_revision=?,
                         last_primary_input_tokens=?, context_limit=? WHERE thread_id=?",
                        params![cut.cut_id().as_str(), digest, s.base_revision, input, limit, id],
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
                     composition_digest, predecessor_cut_id, status, started_at, input_json, input_excerpt, goal_json, history_revision)
                     VALUES(?, ?, ?, ?, ?, ?, ?, 'running', ?, ?, ?, ?, ?)",
                    params![
                        run,
                        id,
                        segment,
                        instance,
                        s.writer_epoch,
                        composition_digest,
                        s.predecessor_cut_id.as_ref().map(CutId::as_str),
                        now,
                        offer.authored.as_ref().map(serde_json::to_string).transpose()?,
                        offer.authored.as_ref().and_then(|input| input.excerpt.as_deref()),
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
                drop((composition, rebind));
                draft.publish(&hub);
                drop(draft_guard);
            },
        )
        .await?;
    Ok(())
}
