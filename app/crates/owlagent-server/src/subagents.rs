//! Durable child admission belongs to the same transaction as the child writer.
use crate::{
    config::Config,
    http::{Shared, fail, require},
    now, runs,
    threads::{self, new_id},
};
use anyhow::{Result, ensure};
use axum::{
    extract::{Path, State},
    http::StatusCode as Code,
};
use owlagent::model::{EgressPolicy, Model, ModelAdapter};
use owlagent::{
    Agent, BoxFuture, ModelBinding, RunAuthority, RunBindings,
    core::{CutId, ErrorKind, ExecutionId, PrivateNetworkAccess, RunId, SafeFailure, ThreadId},
    harness::{
        checkpoint::{CheckpointCompatibility, PublicationSelection},
        environment::{Action, MountId},
        run::{BudgetLimits, RunLimits},
        steering::{HandoffMode, SteeringReceipt},
        subagents::{
            AdmissionKey, AdmissionOperation, AdmissionOutcome, BorrowEnvironment, CancelAck,
            ChildEdge, Delegate, ExecutionInfo, ExecutionPage, ExecutionStatus, Info, InlineHost,
            InlineInvocation, InlineResources, ParentCall, PlanLimits, Predecessor, Query, Receipt,
            Resume, Steering, SubagentOperator, SubagentPlan, SubagentWaitMode, WaitRequest,
        },
    },
};
use owlagent_protocol::{AgentRuntime, Steer, SteerMode, Thread, ThreadConfig};
use rusqlite::{Connection, OptionalExtension, Transaction, params};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};
use tokio_util::sync::CancellationToken;

const SELECT: &str = "SELECT e.execution_id, e.child_thread_id, e.admitted_run_id, e.resumed_from,
    CASE WHEN r.safe_failure_json LIKE '%daemon_restarted%' THEN 'lost' ELSE r.status END,
    CASE WHEN e.detail_expired_at IS NULL AND r.ended_at IS NOT NULL AND r.latest_cut_id=t.selected_cut_id
        AND r.latest_boundary_kind IN ('Terminal', 'Interrupted') THEN r.latest_cut_id END,
    e.answer_excerpt, r.safe_failure_json, e.operands_digest, e.child_run_id
    FROM subagent_executions e JOIN runs r ON r.run_id=e.child_run_id
    JOIN threads t ON t.thread_id=e.child_thread_id
    WHERE e.parent_thread_id=?1 AND e.parent_lineage_id=?2";

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PageQuery {
    cursor: Option<String>,
    limit: Option<usize>,
}

pub(crate) fn page(
    db: &Connection,
    parent: &str,
    query: PageQuery,
) -> Result<owlagent_protocol::SubagentPage> {
    use owlagent_protocol::{SubagentItem, SubagentPage, SubagentSource};
    let cursor = query.cursor.unwrap_or_default();
    let limit = query.limit.unwrap_or(50);
    require(
        (1..=100).contains(&limit) && cursor.len() <= 128,
        Code::BAD_REQUEST,
    )?;
    let mut stmt = db.prepare("SELECT e.execution_id,e.child_thread_id,e.child_run_id,r.status,e.source,e.definition_digest,e.role_label
        FROM subagent_executions e JOIN runs r ON r.run_id=e.child_run_id
        WHERE e.parent_thread_id=?1 AND e.execution_id>?2 AND e.parent_lineage_id=(SELECT lineage_id FROM threads WHERE thread_id=?1)
        ORDER BY e.execution_id LIMIT ?3")?;
    let mut items = stmt
        .query_map(params![parent, cursor, limit + 1], |r| {
            Ok(SubagentItem {
                execution_id: r.get(0)?,
                thread_id: r.get(1)?,
                run_id: r.get(2)?,
                status: r.get(3)?,
                source: match r.get::<_, String>(4)?.as_str() {
                    "dynamic" => SubagentSource::Dynamic,
                    "builtin" => SubagentSource::Builtin,
                    "markdown" => SubagentSource::Markdown,
                    _ => SubagentSource::Declared,
                },
                definition_digest: r.get(5)?,
                role_label: r.get(6)?,
            })
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let next_cursor = (items.len() > limit).then(|| {
        items.pop();
        items[limit - 1].execution_id.clone()
    });
    Ok(SubagentPage { items, next_cursor })
}

pub struct Admission {
    plan: SubagentPlan,
    generation: String,
    execution: String,
    pub thread: Thread,
    pub predecessor: Option<Predecessor>,
    pub limits: PlanLimits,
    operands_digest: String,
    source: &'static str,
    max_concurrent: usize,
}

impl Admission {
    pub(crate) fn parent_thread(&self) -> &str {
        self.plan.parent.thread.as_str()
    }
    pub fn reserve_thread(
        &self,
        tx: &Transaction<'_>,
        writer: &PublicationSelection,
        now: &str,
    ) -> Result<()> {
        parent_active(tx, &self.plan.parent)?;
        let parent = self.plan.parent.thread.as_str();
        let id = writer.scope.thread_id.as_str();
        if let Some(previous) = &self.predecessor {
            let selected = resumable_child(tx, &self.plan.parent, previous, &self.generation)?;
            require(selected.thread_id == id, Code::CONFLICT)?;
            return Ok(());
        }
        tx.execute("INSERT INTO threads(thread_id,lineage_id,parent_thread_id,kind,title,created_at,updated_at,activity_at,touched_at,role,auto_followup)
            VALUES(?1,?2,?3,'async_child',?4,?5,?5,?5,?5,'ordinary',0)", params![id,writer.scope.lineage_id.as_str(),parent,self.thread.title,now])?;
        let cfg = &self.thread.config;
        tx.execute("INSERT INTO thread_configs(thread_id,project_id,agent_runtime,agent_id,environment_profile_id,default_model_id,mounts_json,model_controls_json)
            VALUES(?,?,?,?,?,?,?,?)", params![id,self.thread.project_id,if cfg.agent_runtime == AgentRuntime::Native { "native" } else { "acp" },cfg.agent_id,cfg.environment_profile_id,cfg.default_model_id,serde_json::to_string(&cfg.workspace_roots)?,serde_json::to_string(&cfg.model_controls)?])?;
        Ok(())
    }

    pub fn reserve_execution(
        &self,
        tx: &Transaction<'_>,
        run: &str,
        timestamp: &str,
    ) -> Result<()> {
        let parent = &self.plan.parent;
        let active: usize = tx.query_row(
            "SELECT count(*) FROM subagent_executions e JOIN runs r ON r.run_id=e.child_run_id
            WHERE e.parent_thread_id=? AND e.parent_lineage_id=? AND r.ended_at IS NULL",
            params![parent.thread.as_str(), parent.lineage.as_str()],
            |r| r.get(0),
        )?;
        require(active < self.max_concurrent, Code::TOO_MANY_REQUESTS)?;
        tx.execute("INSERT INTO subagent_executions(execution_id,parent_thread_id,parent_lineage_id,parent_run_id,
            call_key_json,operation,operands_digest,generation,limits_json,child_thread_id,admitted_run_id,child_run_id,agent_id,resumed_from,created_at,source,definition_digest,role_label)
            VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?11,?12,?13,?14,?15,?16,?17)", params![self.execution,parent.thread.as_str(),parent.lineage.as_str(),
            parent.run.as_str(),serde_json::to_string(&parent.call)?,operation(self.predecessor.is_some()),self.operands_digest,
            self.generation,serde_json::to_string(&self.limits)?,self.thread.thread_id,run,self.plan.definition.id,
            self.predecessor.as_ref().map(|p| p.execution.as_str()),timestamp,self.source,self.plan.definition.compatibility.definition,self.plan.name])?;
        tx.execute(
            "UPDATE runs SET parent_execution_id=? WHERE run_id=?",
            params![self.execution, run],
        )?;
        Ok(())
    }
}

pub fn continue_execution(tx: &Transaction<'_>, thread: &str, run: &str) -> Result<()> {
    if let Some(execution) = latest_execution(tx, thread)? {
        tx.execute(
            "UPDATE subagent_executions SET child_run_id=? WHERE execution_id=?",
            params![run, execution],
        )?;
        tx.execute(
            "UPDATE runs SET parent_execution_id=? WHERE run_id=?",
            params![execution, run],
        )?;
    }
    Ok(())
}

fn latest_execution(db: &Connection, thread: &str) -> Result<Option<String>> {
    Ok(db.query_row("SELECT execution_id FROM subagent_executions WHERE child_thread_id=? ORDER BY rowid DESC LIMIT 1", [thread], |r| r.get(0)).optional()?)
}

pub fn options(db: &Connection, thread: &str) -> Result<Option<(PlanLimits, String)>> {
    use time::{OffsetDateTime, format_description::well_known::Rfc3339};
    let saved = db.query_row("SELECT limits_json,generation,created_at FROM subagent_executions WHERE child_thread_id=? ORDER BY rowid DESC LIMIT 1", [thread], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?, r.get::<_, String>(2)?))).optional()?;
    saved
        .map(|(raw, generation, created)| {
            let mut limits: PlanLimits = serde_json::from_str(&raw)?;
            if let Some(wall) = limits.wall_time {
                let elapsed =
                    OffsetDateTime::now_utc() - OffsetDateTime::parse(&created, &Rfc3339)?;
                limits.wall_time = Some(
                    wall.saturating_sub(std::time::Duration::try_from(elapsed).unwrap_or_default()),
                );
            }
            Ok((limits, generation))
        })
        .transpose()
}

pub fn run_limits(
    child: Option<&PlanLimits>,
    configured: Option<PrivateNetworkAccess>,
) -> RunLimits {
    let Some(limits) = child else {
        return RunLimits {
            private_network_access: configured,
            ..RunLimits::default()
        };
    };
    RunLimits {
        budget: BudgetLimits {
            tool_calls: limits.tool_calls,
            requests: limits.requests,
            input_tokens: limits.input_tokens,
            output_tokens: limits.output_tokens,
            total_tokens: limits.total_tokens,
        },
        grants: limits.grants.clone(),
        allowed_hosts: limits.allowed_hosts.clone(),
        private_network_access: Some(
            configured
                .unwrap_or_default()
                .min(limits.private_network_access),
        ),
        deadline: limits
            .wall_time
            .and_then(|v| std::time::Instant::now().checked_add(v)),
    }
}

fn operation(resume: bool) -> &'static str {
    if resume { "resume" } else { "delegate" }
}

fn parent_active(db: &Connection, parent: &ParentCall) -> Result<()> {
    require(
        parent.principal == "owner"
            && db.query_row(
                "SELECT EXISTS(
        SELECT 1 FROM runs r JOIN threads t USING(thread_id)
        WHERE r.run_id=? AND r.thread_id=? AND t.lineage_id=? AND t.writer_epoch=r.writer_epoch
        AND r.status='running' AND r.ended_at IS NULL)",
                params![
                    parent.run.as_str(),
                    parent.thread.as_str(),
                    parent.lineage.as_str()
                ],
                |r| r.get(0),
            )?,
        Code::CONFLICT,
    )
}

fn execution(r: &rusqlite::Row) -> rusqlite::Result<ExecutionInfo> {
    let status = match r.get::<_, String>(4)?.as_str() {
        "preparing" => ExecutionStatus::Accepted,
        "running" => ExecutionStatus::Running,
        "waiting_approval" => ExecutionStatus::Waiting,
        "completed" => ExecutionStatus::Completed,
        "cancelled" => ExecutionStatus::Cancelled,
        "lost" => ExecutionStatus::Lost,
        _ => ExecutionStatus::Failed,
    };
    let error = r
        .get::<_, Option<String>>(7)?
        .and_then(|raw| serde_json::from_str::<serde_json::Value>(&raw).ok())
        .and_then(|v| v["code"].as_str().map(rejected));
    Ok(ExecutionInfo {
        receipt: Receipt {
            execution: ExecutionId::new(r.get::<_, String>(0)?),
            thread: ThreadId::new(r.get::<_, String>(1)?),
            run: RunId::new(r.get::<_, String>(2)?),
            resumed_from: r.get::<_, Option<String>>(3)?.map(ExecutionId::new),
        },
        status,
        resumable: r.get::<_, Option<String>>(5)?.map(CutId::new),
        answer: r.get(6)?,
        error,
    })
}

fn current(
    db: &Connection,
    parent: &ParentCall,
    id: &ExecutionId,
) -> Result<(ExecutionInfo, String)> {
    db.query_row(
        &format!("{SELECT} AND e.execution_id=?3"),
        params![parent.thread.as_str(), parent.lineage.as_str(), id.as_str()],
        |row| Ok((execution(row)?, row.get(9)?)),
    )
    .optional()?
    .ok_or_else(|| fail(Code::NOT_FOUND))
}

fn lookup(db: &Connection, parent: &ParentCall, id: &ExecutionId) -> Result<ExecutionInfo> {
    current(db, parent, id).map(|(info, _)| info)
}

fn resumable_child(
    db: &Connection,
    parent: &ParentCall,
    previous: &Predecessor,
    generation: &str,
) -> Result<Thread> {
    let found = lookup(db, parent, &previous.execution)?;
    let child = found.receipt.thread.as_str();
    let captured: String = db.query_row(
        "SELECT generation FROM subagent_executions WHERE execution_id=?",
        [previous.execution.as_str()],
        |row| row.get(0),
    )?;
    require(
        captured == generation
            && found.resumable.as_ref() == Some(&previous.cut)
            && latest_execution(db, child)?.as_deref() == Some(previous.execution.as_str()),
        Code::CONFLICT,
    )?;
    threads::find(db, child)
}

fn by_admission(
    db: &Connection,
    parent: &ParentCall,
    key: &AdmissionKey,
) -> Result<Option<(ExecutionInfo, String)>> {
    require(parent.lineage == key.lineage, Code::NOT_FOUND)?;
    let operation = operation(key.operation == AdmissionOperation::Resume);
    let call = serde_json::to_string(&key.call)?;
    db.query_row(
        &format!("{SELECT} AND e.call_key_json=?3 AND e.operation=?4"),
        params![
            parent.thread.as_str(),
            parent.lineage.as_str(),
            call,
            operation
        ],
        |r| Ok((execution(r)?, r.get(8)?)),
    )
    .optional()
    .map_err(Into::into)
}

pub(crate) fn operands_digest(
    plan: &SubagentPlan,
    predecessor: Option<&Predecessor>,
    generation: Option<&str>,
) -> Result<String> {
    let mut immutable = plan.clone();
    // Remaining duration and the current parent segment are observations of the same call.
    immutable.limits.wall_time = None;
    immutable.parent.run = RunId::new("");
    let mut canonical = serde_json::to_value((&immutable, predecessor, generation))?;
    canonical.sort_all_objects();
    Ok(crate::checkpoint::hash(&serde_json::to_vec(&canonical)?))
}

pub(crate) fn replay_admission(
    db: &Connection,
    parent: &ParentCall,
    key: &AdmissionKey,
    digest: &str,
) -> Result<Option<AdmissionOutcome>> {
    Ok(by_admission(db, parent, key)?.map(|(saved, old)| {
        if old == digest {
            AdmissionOutcome::Accepted(saved.receipt)
        } else {
            AdmissionOutcome::Conflict
        }
    }))
}

fn rejected(code: &str) -> SafeFailure {
    SafeFailure::new(
        ErrorKind::InputOrBinding,
        code,
        "The requested child operation is unavailable.",
    )
}

fn admission_error(error: anyhow::Error) -> AdmissionOutcome {
    match error.downcast::<Code>() {
        Ok(Code::CONFLICT) => AdmissionOutcome::Conflict,
        Ok(Code::NOT_FOUND | Code::UNPROCESSABLE_ENTITY) => {
            AdmissionOutcome::Rejected(rejected("child_preflight_rejected"))
        }
        _ => AdmissionOutcome::Unknown,
    }
}

fn terminal(status: &ExecutionStatus) -> bool {
    !matches!(
        status,
        ExecutionStatus::Accepted | ExecutionStatus::Running | ExecutionStatus::Waiting
    )
}

#[derive(Clone)]
pub struct Operator {
    pub app: Shared,
    pub snapshot: Config,
    parent_model: String,
    pub acp_ancestry: Option<Vec<String>>,
    pub workspace_roots: Option<Vec<String>>,
    pub roster: BTreeMap<String, ChildEdge>,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct SpawnArgs {
    name: String,
    prompt: String,
    model: Option<String>,
    thinking: Option<owlagent_protocol::Thinking>,
}

#[derive(Clone)]
pub(crate) struct SendParentTool(pub Shared, pub crate::thread_bus::Source);

impl owlagent::harness::tools::ToolAdapter for SendParentTool {
    fn validate(
        &self,
        args: serde_json::Value,
    ) -> Result<owlagent::harness::tools::ValidatedInvocation, SafeFailure> {
        #[derive(serde::Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Message {
            message: String,
        }
        let Message { message } =
            serde_json::from_value(args.clone()).map_err(|_| rejected("invalid_parent_message"))?;
        if message.trim().is_empty() || message.len() > 16_384 {
            return Err(rejected("invalid_parent_message"));
        }
        let Self(app, source) = self.clone();
        Ok(owlagent::harness::tools::ValidatedInvocation::local(
            args,
            move |call| {
                Box::pin(async move {
                    if call.is_cancelled() {
                        return Err(rejected("child_cancelled"));
                    }
                    let call_key = serde_json::to_string(&call.occurrence().call)
                        .map_err(|_| rejected("invalid_parent_message"))?;
                    let parent = app
                        .db
                        .write(move |tx| {
                            let parent = notify_parent(
                                tx,
                                &source.thread,
                                &source.run,
                                &call_key,
                                "subagent_progress",
                                &message,
                            )?;
                            parent.ok_or_else(|| fail(Code::FORBIDDEN))
                        })
                        .await
                        .map_err(|_| rejected("parent_message_unavailable"))?;
                    app.hub.invalidate("thread", &parent);
                    crate::thread_bus::ThreadBus::schedule(&app, parent);
                    Ok(vec![owlagent::Content::Text(
                        "Message queued for the parent.".into(),
                    )])
                })
            },
        ))
    }
}

pub(crate) fn terminal_message(
    tx: &Connection,
    child: &str,
    run: &str,
    status: &str,
    answer: Option<&str>,
) -> Result<Option<String>> {
    let body = serde_json::json!({"status":status,"answer":answer}).to_string();
    notify_parent(tx, child, run, "terminal", "subagent_terminal", &body)
}

fn notify_parent(
    tx: &Connection,
    child: &str,
    run: &str,
    key: &str,
    kind: &str,
    body: &str,
) -> Result<Option<String>> {
    let row = tx.query_row("SELECT e.execution_id,e.parent_thread_id,e.parent_lineage_id FROM subagent_executions e
        JOIN threads parent ON parent.thread_id=e.parent_thread_id AND parent.lineage_id=e.parent_lineage_id
        JOIN threads child ON child.thread_id=e.child_thread_id AND child.parent_thread_id=parent.thread_id
        JOIN runs r ON r.run_id=e.child_run_id AND r.thread_id=child.thread_id AND r.writer_epoch=child.writer_epoch
        WHERE r.run_id=?1 AND child.thread_id=?2 AND ((?3='subagent_progress' AND r.ended_at IS NULL AND r.status IN ('running','waiting_approval'))
          OR (?3='subagent_terminal' AND r.ended_at IS NOT NULL)) AND parent.archived=0", params![run,child,kind],
        |r| Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?,r.get::<_,String>(2)?))).optional()?;
    let Some((execution, parent, lineage)) = row else {
        return Ok(None);
    };
    let delivery_key = format!("{execution}:{kind}:{key}");
    let changed = tx.execute("INSERT INTO thread_mailbox(message_id,to_thread_id,from_thread_id,from_run_id,kind,body,meta_json,created_at,delivery_key,recipient_lineage_id)
        VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10) ON CONFLICT(delivery_key) DO NOTHING", params![new_id("message"),parent,child,run,kind,body,serde_json::json!({"execution_id":execution}).to_string(),now()?,delivery_key,lineage])?;
    if changed == 0 {
        let previous: String = tx.query_row(
            "SELECT body FROM thread_mailbox WHERE delivery_key=?",
            [delivery_key],
            |r| r.get(0),
        )?;
        require(previous == body, Code::CONFLICT)?;
    }
    Ok(Some(parent))
}

#[derive(Clone)]
pub(crate) struct SpawnTool {
    pub operator: Arc<Operator>,
    pub identity: owlagent::RunIdentity,
    pub limits: RunLimits,
}

impl owlagent::harness::tools::ToolAdapter for SpawnTool {
    fn validate(
        &self,
        args: serde_json::Value,
    ) -> Result<owlagent::harness::tools::ValidatedInvocation, SafeFailure> {
        let raw = args.clone();
        let args: SpawnArgs =
            serde_json::from_value(args).map_err(|_| rejected("invalid_dynamic_child"))?;
        let adapter = self.clone();
        Ok(owlagent::harness::tools::ValidatedInvocation::local(
            raw,
            move |call| {
                Box::pin(async move {
                    if call.is_cancelled() {
                        return Err(rejected("child_cancelled"));
                    }
                    let parent = ParentCall::new(&adapter.identity, call.occurrence().call.clone());
                    let result = adapter
                        .operator
                        .spawn_leaf(args, adapter.limits, parent)
                        .await
                        .map_err(|_| rejected("child_preflight_rejected"))?;
                    let text = serde_json::to_string(&result)
                        .map_err(|_| rejected("child_output_invalid"))?;
                    Ok(vec![owlagent::Content::Text(text)])
                })
            },
        ))
    }
}

impl Operator {
    async fn spawn_leaf(
        &self,
        args: SpawnArgs,
        mut limits: RunLimits,
        parent: ParentCall,
    ) -> Result<AdmissionOutcome> {
        let model = args.model.as_deref().unwrap_or(&self.parent_model);
        let allowed = |root: &crate::config::RootConfig| {
            root.subagents.dynamic.enabled
                && root
                    .subagents
                    .dynamic
                    .allowed_models
                    .iter()
                    .any(|id| id == model)
        };
        require(
            allowed(&self.snapshot.resolved.root)
                && allowed(&self.app.config.borrow().resolved.root),
            Code::FORBIDDEN,
        )?;
        require(
            args.name.len() <= 64
                && !args.name.is_empty()
                && args
                    .name
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-'),
            Code::BAD_REQUEST,
        )?;
        let digest =
            crate::checkpoint::hash(&serde_json::to_vec(&(&args.name, model, args.thinking))?);
        let id = format!("dynamic_{}", &digest[..32]);
        let mut operator = self.clone();
        let root = &mut Arc::make_mut(&mut operator.snapshot.resolved).root;
        // Dynamic children start with no workspace or host tools. The child-only
        // progress tool is bound independently to their durable execution.
        root.agents.insert(
            id.clone(),
            crate::config::AgentConfig {
                imported_from: Some("dynamic".into()),
                model: Some(model.to_owned()),
                private_network_access: limits.private_network_access,
                model_controls: owlagent_protocol::ModelControls {
                    thinking: args.thinking.map(Some),
                    ..Default::default()
                },
                tools: Some(vec!["send_parent_message".into()]),
                capabilities: Some(crate::config::AgentCapabilitiesPatch {
                    working_state: Some(false),
                    handoff: Some(false),
                    compaction: Some(false),
                    runtime_context: Some(false),
                    file_context: Some(false),
                    workspace_outline: Some(false),
                    skills: Some(false),
                    file_memory: Some(false),
                    record_memory: Some(false),
                    web: Some(false),
                    media: Some(false),
                    codeact: Some(false),
                    documents: Some(false),
                    user_interaction: Some(false),
                    inbox: Some(false),
                    detect_loops: Some(false),
                }),
                ..Default::default()
            },
        );
        limits.budget.requests = Some(limits.budget.requests.unwrap_or(16).min(16));
        limits.deadline = Some(
            limits
                .deadline
                .unwrap_or_else(|| std::time::Instant::now() + std::time::Duration::from_secs(600))
                .min(std::time::Instant::now() + std::time::Duration::from_secs(600)),
        );
        let definition = Agent::builder(id).build()?.definition().clone();
        let edge = ChildEdge::new(
            args.name,
            definition,
            CheckpointCompatibility {
                definition: digest,
                output: "text".into(),
            },
            "owner",
        );
        let delegate = Delegate::for_leaf(edge.clone(), args.prompt, limits, parent)
            .map_err(|_| fail(Code::BAD_REQUEST))?;
        operator.roster.insert(edge.name.clone(), edge);
        Ok(operator.delegate(delegate).await)
    }

    #[expect(
        clippy::too_many_lines,
        reason = "keep admission and exact receipt reconciliation in one flow"
    )]
    async fn admit_resolved(
        &self,
        request: SubagentPlan,
        predecessor: Option<Predecessor>,
    ) -> Result<AdmissionOutcome> {
        let Some(edge) = self.roster.get(&request.name) else {
            return Ok(AdmissionOutcome::Rejected(rejected("child_not_declared")));
        };
        require(
            edge.definition_identity() == request.definition && edge.authority == request.authority,
            Code::CONFLICT,
        )?;
        let kind = if predecessor.is_some() {
            AdmissionOperation::Resume
        } else {
            AdmissionOperation::Delegate
        };
        let key = request.parent.key(kind);
        let limits = request.limits.clone();
        let operands_digest = operands_digest(
            &request,
            predecessor.as_ref(),
            self.snapshot.status.generation.as_deref(),
        )?;
        let digest = operands_digest.clone();
        let parent = request.parent.clone();
        let previous = predecessor.clone();
        let generation = self
            .snapshot
            .status
            .generation
            .clone()
            .ok_or_else(|| fail(Code::SERVICE_UNAVAILABLE))?;
        let captured = generation.clone();
        let root = &self.snapshot.resolved.root;
        let agent = &root.agents[&request.definition.id];
        let source = if agent.imported_from.as_deref() == Some("dynamic") {
            "dynamic"
        } else if agent.imported_from.is_some() {
            "markdown"
        } else if root
            .defaults
            .builtin_subagents
            .iter()
            .any(|builtin| builtin.id() == request.definition.id)
        {
            "builtin"
        } else {
            "declared"
        };
        let max_concurrent = root.subagents.max_concurrent;
        let runtime = agent.runtime();
        if runtime == AgentRuntime::Acp
            && (limits.tool_calls.is_some()
                || limits.requests.is_some()
                || limits.input_tokens.is_some()
                || limits.output_tokens.is_some()
                || limits.total_tokens.is_some()
                || limits.grants.is_some()
                || limits.allowed_hosts.is_some())
        {
            return Ok(AdmissionOutcome::Rejected(rejected(
                "child_acp_limits_unsupported",
            )));
        }
        let selected = self
            .app
            .db
            .read(move |db| {
                parent_active(db, &parent)?;
                let saved = replay_admission(db, &parent, &key, &digest)?;
                let thread = if saved.is_some() {
                    None
                } else if let Some(previous) = previous {
                    Some(resumable_child(db, &parent, &previous, &captured)?)
                } else {
                    Some(threads::find(db, parent.thread.as_str())?)
                };
                Ok((saved, thread))
            })
            .await?;
        if let (Some(saved), _) = selected {
            return Ok(saved);
        }
        let base = selected.1.ok_or_else(|| fail(Code::CONFLICT))?;
        let thread = if predecessor.is_some() {
            require(
                base.config.agent_runtime == AgentRuntime::Native
                    && base.config.agent_id == request.definition.id,
                Code::CONFLICT,
            )?;
            base
        } else {
            let timestamp = now()?;
            Thread {
                thread_id: new_id("thread"),
                title: Some(format!("Subagent: {}", request.name)),
                project_id: base.project_id,
                metadata_version: 1,
                config_version: 1,
                created_at: timestamp.clone(),
                archived: false,
                side_available: false,
                starred: false,
                pinned: false,
                pinned_at: None,
                worker_count: 0,
                active_worker_count: 0,
                link_badges: owlagent_protocol::ThreadLinkBadges::default(),
                last_primary_input_tokens: None,
                context_limit: None,
                git_branch: None,
                pending_prompt: None,
                selected_cut_id: None,
                writer_epoch: 0,
                config: ThreadConfig {
                    agent_runtime: runtime,
                    agent_id: request.definition.id.clone(),
                    default_model_id: (runtime == AgentRuntime::Native)
                        .then(|| child_model(agent, &self.parent_model).to_owned()),
                    environment_profile_id: base.config.environment_profile_id,
                    // Native children can filter inheritance using their own model profile.
                    // ACP peers configure the controls they advertise for the child agent.
                    model_controls: if source == "dynamic" {
                        agent.model_controls.clone()
                    } else if runtime == AgentRuntime::Native {
                        base.config.model_controls
                    } else {
                        owlagent_protocol::ModelControls::default()
                    },
                    workspace_roots: if source == "dynamic" {
                        Vec::new()
                    } else {
                        self.workspace_roots
                            .clone()
                            .unwrap_or(base.config.workspace_roots)
                    },
                    mcp_servers: (source == "dynamic").then(Vec::new),
                    ..ThreadConfig::default()
                },
                touched_at: timestamp,
                latest_input_excerpt: None,
                latest_reply_excerpt: None,
                kind: owlagent_protocol::ThreadKind::AsyncChild,
                role: owlagent_protocol::ThreadRole::Ordinary,
                coordinator_thread_id: None,
                auto_followup: false,
                history_revision: 0,
                pending_mailbox_count: 0,
                retryable_run_id: None,
                unread: false,
                read_state_version: 0,
                completion_version: 0,
                goal: None,
            }
        };
        let execution = new_id("execution");
        let prompt = request
            .context
            .clone()
            .into_input(owlagent::RunInput::keyed("owner", &execution, vec![]).key);
        let spawned = runs::start_child(
            self.app.clone(),
            Admission {
                plan: request.clone(),
                generation,
                execution: execution.clone(),
                thread,
                predecessor: predecessor.clone(),
                limits,
                operands_digest: operands_digest.clone(),
                source,
                max_concurrent,
            },
            self.snapshot.clone(),
            prompt,
            self.acp_ancestry.clone(),
        )
        .await;
        match spawned {
            Ok(run) => Ok(AdmissionOutcome::Accepted(Receipt {
                execution: ExecutionId::new(execution),
                thread: ThreadId::new(run.thread_id),
                run: RunId::new(run.run_id),
                resumed_from: predecessor.map(|p| p.execution),
            })),
            Err(err) => {
                let parent = request.parent;
                let key = parent.key(if predecessor.is_some() {
                    AdmissionOperation::Resume
                } else {
                    AdmissionOperation::Delegate
                });
                let saved = self
                    .app
                    .db
                    .read(move |db| replay_admission(db, &parent, &key, &operands_digest))
                    .await?;
                Ok(match saved {
                    Some(saved) => saved,
                    None if err.is::<Code>() => {
                        AdmissionOutcome::Rejected(rejected("child_preflight_rejected"))
                    }
                    None => AdmissionOutcome::Unknown,
                })
            }
        }
    }

    async fn control(
        &self,
        caller: ParentCall,
        id: ExecutionId,
    ) -> Result<(ExecutionInfo, String)> {
        self.app
            .db
            .read(move |db| {
                parent_active(db, &caller)?;
                current(db, &caller, &id)
            })
            .await
    }

    async fn get(&self, caller: ParentCall, ids: Vec<ExecutionId>) -> Result<Vec<ExecutionInfo>> {
        self.app
            .db
            .read(move |db| {
                parent_active(db, &caller)?;
                ids.iter().map(|id| lookup(db, &caller, id)).collect()
            })
            .await
    }
}

impl SubagentOperator for Operator {
    fn delegate(&self, request: Delegate) -> BoxFuture<'_, AdmissionOutcome> {
        Box::pin(async move {
            if request.definition.id() != request.plan.definition.id {
                return AdmissionOutcome::Conflict;
            }
            self.admit_resolved(request.plan, None)
                .await
                .unwrap_or_else(admission_error)
        })
    }
    fn resume(&self, request: Resume) -> BoxFuture<'_, AdmissionOutcome> {
        Box::pin(async move {
            if request.definition.id() != request.plan.definition.id {
                return AdmissionOutcome::Conflict;
            }
            self.admit_resolved(request.plan, Some(request.predecessor))
                .await
                .unwrap_or_else(admission_error)
        })
    }
    fn info(&self, caller: ParentCall, query: Query) -> BoxFuture<'_, Result<Info, SafeFailure>> {
        Box::pin(async move {
            self.app.db.read(move |db| {
            parent_active(db, &caller)?;
            Ok(match query {
                Query::Execution(id) => Info::Execution(lookup(db, &caller, &id)?),
                Query::Admission(key) => Info::Admission(by_admission(db, &caller, &key)?.map_or(AdmissionOutcome::Unknown, |(found,_)| AdmissionOutcome::Accepted(found.receipt))),
                Query::Page { cursor, limit, status } => {
                    let limit = limit.clamp(1, 100);
                    let mut stmt = db.prepare(&format!("{SELECT} AND (?3 IS NULL OR e.execution_id>?3) ORDER BY e.execution_id"))?;
                    let mut items = stmt.query_map(params![caller.thread.as_str(),caller.lineage.as_str(),cursor], execution)?
                        .filter(|row| match row { Ok(item) => status.as_ref().is_none_or(|status| status == &item.status), Err(_) => true })
                        .take(limit + 1).collect::<rusqlite::Result<Vec<_>>>()?;
                    let next_cursor = if items.len() > limit { items.pop(); items.last().map(|item| item.receipt.execution.as_str().into()) } else { None };
                    Info::Page(ExecutionPage { items, next_cursor })
                }
            })
        }).await.map_err(|_| rejected("child_info_unavailable"))
        })
    }
    fn wait(
        &self,
        caller: ParentCall,
        request: WaitRequest,
    ) -> BoxFuture<'_, Result<Vec<ExecutionInfo>, SafeFailure>> {
        Box::pin(async move {
            let mut changes = self.app.hub.notifications();
            let inspect = || self.get(caller.clone(), request.executions.clone());
            let await_progress = async {
                loop {
                    let found = inspect().await?;
                    let ready = |item: &ExecutionInfo| terminal(&item.status);
                    if found.is_empty()
                        || match request.mode {
                            SubagentWaitMode::Any => found.iter().any(ready),
                            SubagentWaitMode::All => found.iter().all(ready),
                        }
                    {
                        return Ok(found);
                    }
                    let _ = changes.recv().await;
                }
            };
            match tokio::time::timeout(request.budget, await_progress).await {
                Ok(found) => found,
                Err(_) => inspect().await,
            }
            .map_err(|_| rejected("child_wait_unavailable"))
        })
    }
    fn steer(
        &self,
        caller: ParentCall,
        request: Steering,
    ) -> BoxFuture<'_, Result<SteeringReceipt, SafeFailure>> {
        Box::pin(async move {
            let (info, run) = self
                .control(caller.clone(), request.execution)
                .await
                .map_err(|_| rejected("child_steer_unavailable"))?;
            let id = info.receipt.thread.as_str().to_owned();
            let mode = match request.mode {
                HandoffMode::Queued => SteerMode::Queued,
                HandoffMode::BestEffortPreempt => SteerMode::BestEffortPreempt,
                HandoffMode::StrictPreempt => {
                    return Err(rejected("child_strict_steer_unsupported"));
                }
            };
            if info.status != ExecutionStatus::Running
                || !runs::native_steering(&self.app, &id, &run)
            {
                return Err(rejected("child_native_steer_unavailable"));
            }
            let key = crate::checkpoint::hash(
                &serde_json::to_vec(&(&caller.lineage, &caller.call))
                    .map_err(|_| rejected("child_steer_unavailable"))?,
            );
            let value = runs::steer_child(
                &self.app,
                id,
                run,
                Steer {
                    submission_id: format!("child_{key}"),
                    input_id: format!("child_{key}"),
                    parts: vec![request.text.into()],
                    mode,
                    draft: None,
                },
            )
            .await
            .map_err(|_| rejected("child_steer_unavailable"))?;
            serde_json::from_value(value).map_err(|_| rejected("child_steer_unavailable"))
        })
    }
    fn cancel(
        &self,
        caller: ParentCall,
        id: ExecutionId,
    ) -> BoxFuture<'_, Result<CancelAck, SafeFailure>> {
        Box::pin(async move {
            let (info, run) = self
                .control(caller, id)
                .await
                .map_err(|_| rejected("child_cancel_unavailable"))?;
            if terminal(&info.status) {
                return Ok(CancelAck::AlreadyTerminal(info.status));
            }
            let target = (info.receipt.thread.as_str().into(), run);
            Ok(
                if runs::cancel(
                    State(self.app.clone()),
                    Path(target),
                    axum::http::HeaderMap::new(),
                )
                .await
                .is_ok()
                {
                    CancelAck::Requested
                } else {
                    CancelAck::Rejected
                },
            )
        })
    }
}

pub struct Inline {
    pub db: crate::db::Db,
    pub models: BTreeMap<String, (Arc<dyn Model>, EgressPolicy)>,
    pub borrowed: Option<BorrowEnvironment>,
}

impl InlineHost for Inline {
    fn principal(&self, parent: &ParentCall, edge: &ChildEdge) -> Result<String, SafeFailure> {
        if parent.principal != "owner" || !self.models.contains_key(&edge.name) {
            return Err(rejected("child_inline_native_only"));
        }
        Ok(parent.principal.clone())
    }
    fn resources(&self, _: &InlineInvocation) -> InlineResources {
        let mut resources = InlineResources::default();
        resources.environment.clone_from(&self.borrowed);
        resources
    }
    fn claim(&self, invocation: &InlineInvocation) -> BoxFuture<'_, Result<(), SafeFailure>> {
        let parent = invocation.parent.clone();
        let child_run = invocation.child.run_id.clone();
        let previous = invocation.previous.as_ref().map(|cut| cut.cut_id().clone());
        Box::pin(async move {
            self.db
                .write(move |db| {
                    parent_active(db, &parent)?;
                    let changed = db.execute(
                        "INSERT OR IGNORE INTO inline_subagent_claims(parent_thread_id,parent_lineage_id,call_key_json,previous_cut_id,parent_run_id,inline_run_id) VALUES(?,?,?,?,?,?)",
                        params![
                            parent.thread.as_str(),
                            parent.lineage.as_str(),
                            serde_json::to_string(&parent.call)?,
                            previous.as_ref().map(CutId::as_str),
                            parent.run.as_str(),
                            child_run.as_str(),
                        ],
                    )?;
                    require(changed == 1, Code::CONFLICT)
                })
                .await
                .map_err(|_| rejected("child_frontier_unavailable"))
        })
    }
    fn bind(&self, invocation: &InlineInvocation) -> Result<RunBindings<'static>, SafeFailure> {
        let (model, egress) = self
            .models
            .get(&invocation.edge)
            .ok_or_else(|| rejected("child_inline_native_only"))?;
        let authority: Arc<RunAuthority> = Arc::new(|identity, _| identity.principal == "owner");
        Ok(RunBindings::new(
            invocation.child.clone(),
            ModelBinding::new(model.clone(), egress.clone()),
            authority,
            CancellationToken::new(),
        ))
    }
}

fn child_model<'a>(agent: &'a crate::config::AgentConfig, parent: &'a str) -> &'a str {
    agent.model.as_deref().unwrap_or(parent)
}

#[expect(
    clippy::too_many_lines,
    reason = "resolve declared and imported children into one SDK roster"
)]
pub fn roster(
    app: &Shared,
    snapshot: &Config,
    parent: &ThreadConfig,
    parent_model: &str,
    scope: &ThreadId,
    mount: Option<MountId>,
    project: Option<&str>,
) -> Result<(Operator, Inline)> {
    let root = &snapshot.resolved.root;
    let config = &root.agents[&parent.agent_id];
    let mut edges = BTreeMap::new();
    let mut models = BTreeMap::new();
    let readers = BTreeSet::from([Action::List, Action::Read, Action::Search, Action::Stat]);
    let borrowed = mount.map(|id| BorrowEnvironment {
        mounts: BTreeSet::from([id]),
        default: Some(id),
        actions: readers,
    });
    let mut names = config
        .subagents
        .iter()
        .map(String::as_str)
        .collect::<BTreeSet<_>>();
    names.extend(
        root.agents
            .iter()
            .filter(|(_, agent)| {
                agent.import_parent.as_deref() == Some(&parent.agent_id)
                    && agent
                        .import_project
                        .as_deref()
                        .is_none_or(|id| Some(id) == project)
            })
            .map(|(id, _)| id.as_str()),
    );
    require(names.len() <= 64, Code::UNPROCESSABLE_ENTITY)?;
    for name in names {
        let agent = &root.agents[name];
        if agent
            .import_project
            .as_deref()
            .is_some_and(|id| Some(id) != project)
        {
            continue;
        }
        // ACP definitions describe identity for the SDK roster only. They never run as Native children.
        let mut builder = Agent::builder(name).instructions(&agent.instructions);
        let model_id = child_model(agent, parent_model);
        if agent.runtime() == AgentRuntime::Native
            && let Ok(candidates) = app.credentials.model(root, model_id, scope)
            && let Some(model) = candidates.into_iter().next()
            && let ModelAdapter::Unary(adapter) = model.adapter()
        {
            let child = ThreadConfig {
                agent_id: name.into(),
                model_controls: parent.model_controls.clone(),
                ..ThreadConfig::default()
            };
            let profile = model.adapter().profile();
            let controls =
                crate::model_controls::resolve_child(root, &child, Some(model_id), None, profile)?;
            let mut settings = owlagent::harness::run::ModelSettingsPatch {
                max_output_tokens: root
                    .models
                    .get(model_id)
                    .and_then(|preset| preset.max_output_tokens),
                ..Default::default()
            };
            crate::model_controls::lower(profile, &controls, &mut settings)?;
            builder = builder.model_settings(settings);
            if borrowed.is_some() {
                builder = builder
                    .capability(owlagent::EnvironmentCapability::default())
                    .capability(
                        owlagent::harness::capability::builtin::WorkspaceOutlineCapability::default(
                        ),
                    );
            }
            if let Some(tools) = &agent.tools {
                builder = builder.tool_layer(crate::native::ToolAllowlist(tools.clone()));
            }
            builder = builder.tool_permissions(runs::permissions(agent));
            models.insert(name.to_owned(), (adapter.clone(), model.egress().clone()));
        }
        let definition = builder.build()?.definition().clone();
        let revision = crate::checkpoint::hash(&serde_json::to_vec(&(
            agent,
            snapshot.status.generation.as_deref(),
        ))?);
        let compatibility = CheckpointCompatibility {
            definition: revision,
            output: "text".into(),
        };
        edges.insert(
            name.into(),
            ChildEdge::new(name, definition, compatibility, "owner"),
        );
    }
    ensure!(edges.len() <= 64, "child roster exceeds 64 entries");
    Ok((
        Operator {
            app: app.clone(),
            snapshot: snapshot.clone(),
            parent_model: parent_model.to_owned(),
            acp_ancestry: None,
            workspace_roots: None,
            roster: edges,
        },
        Inline {
            db: app.db.clone(),
            models,
            borrowed,
        },
    ))
}
