//! The local runtime owns activation, ordering, cancellation and ready results.
//! This journal only persists observations of an already admitted MCP task.
use crate::{db::Db, http::require, now};
use axum::http::StatusCode as Code;
use owlagent::{
    BoxFuture, LocalToolExecutionRuntime, RunIdentity, SafeFailure, ToolExecutionRuntime,
    harness::{
        mcp::{McpSupervision, TaskAssociation, TaskRecord, TaskSettlement},
        tools::{
            AdmissionDecision, AdmissionRequest, AdmissionStatus, CloseStatus, ExecutionControl,
            ExecutionLease, ExecutionStatus, ExternalAdmission, Foreground, LocalExecutionSummary,
            OwnedInvocation, RetainedResult,
        },
    },
};
use rusqlite::{OptionalExtension, params};
use serde_json::{Value, json};
use std::{ops::Deref, sync::Arc, time::Instant};

pub struct Runtime {
    local: LocalToolExecutionRuntime,
    journal: Arc<Journal>,
    pub(crate) hosted: crate::executions_hosted::Owned,
}

impl Runtime {
    pub async fn pending(
        &self,
        caller: &RunIdentity,
        limit: usize,
    ) -> Result<Vec<LocalExecutionSummary>, SafeFailure> {
        let limit = limit.min(50);
        let mut items =
            crate::executions_hosted::Owned::pending(&self.journal.db, caller, limit).await?;
        if items.len() < limit {
            items.extend(self.local.pending(caller, limit - items.len()).await?);
        }
        Ok(items)
    }

    pub async fn new(
        local: LocalToolExecutionRuntime,
        db: Db,
        instance: String,
        hub: Arc<crate::realtime::LiveThreadHub>,
    ) -> anyhow::Result<Self> {
        db.write(|tx| {
            // LocalToolExecutionRuntime reopens live invocations as Lost. It never lends a
            // replacement lease across daemon lifetimes, even when task metadata survives.
            tx.execute("UPDATE retained_executions SET status='lost',updated_at=? WHERE kind='mcp_task' AND status IN ('admitted','running')", [now()?])?;
            tx.execute("UPDATE retained_executions SET status='lost',updated_at=? WHERE status='running'
                AND execution_id IN (SELECT execution_id FROM acp_host_executions)", [now()?])?;
            crate::executions_hosted::prune(tx)?;
            Ok(())
        }).await?;
        Ok(Self {
            local,
            journal: Arc::new(Journal { db, instance, hub }),
            hosted: crate::executions_hosted::Owned::default(),
        })
    }
}

impl Deref for Runtime {
    type Target = LocalToolExecutionRuntime;
    fn deref(&self) -> &Self::Target {
        &self.local
    }
}

impl ToolExecutionRuntime for Runtime {
    fn mcp_supervision(&self) -> Option<Arc<dyn McpSupervision>> {
        Some(self.journal.clone())
    }
    fn supports_external(&self) -> bool {
        self.local.supports_external()
    }
    fn admit_external<'a>(
        &'a self,
        request: &'a ExternalAdmission,
    ) -> BoxFuture<'a, AdmissionStatus> {
        Box::pin(async move {
            let status = self.local.admit_external(request).await;
            if let AdmissionStatus::Accepted(id) = &status
                && crate::executions::index_question(
                    &self.journal.db,
                    &request.admission,
                    id,
                    Some(request.expires_at),
                )
                .await
                .is_err()
            {
                // The SDK owns the admission. Reconcile this identity, never resubmit it.
                return AdmissionStatus::Unknown;
            }
            status
        })
    }
    fn reconcile_external<'a>(
        &'a self,
        caller: &'a RunIdentity,
        request: &'a AdmissionRequest,
    ) -> BoxFuture<'a, Result<AdmissionStatus, SafeFailure>> {
        Box::pin(async move {
            let status = self.local.reconcile_external(caller, request).await?;
            if let AdmissionStatus::Accepted(id) = &status {
                crate::executions::index_question(&self.journal.db, request, id, None).await?;
            }
            Ok(status)
        })
    }
    fn admit<'a>(
        &'a self,
        request: &'a AdmissionRequest,
        invocation: OwnedInvocation,
    ) -> BoxFuture<'a, AdmissionDecision> {
        Box::pin(async move {
            let decision = self.local.admit(request, invocation).await;
            if request.effect.target.provider.as_deref() != Some("mcp")
                || !matches!(decision, AdmissionDecision::Accepted(_))
            {
                return decision;
            }
            let AdmissionDecision::Accepted(id) = decision else {
                unreachable!()
            };
            let owner = self.journal.instance.clone();
            let execution = id.as_str().to_owned();
            let origin = request.origin.clone();
            let association = TaskAssociation {
                admission: request.key.clone(),
                execution: Some(id.clone()),
                operation: request.effect.operation.clone(),
            };
            let bound = self.journal.db.write(move |tx| {
                let targets = json!({"instance":owner,"association":association}).to_string();
                let changed = tx.execute("INSERT INTO retained_executions(execution_id,thread_id,origin_run_id,kind,status,target_json,updated_at)
                    SELECT ?1,r.thread_id,r.run_id,'mcp_task','admitted',?2,?3 FROM runs r JOIN threads t USING(thread_id)
                    WHERE r.run_id=?4 AND r.thread_id=?5 AND t.lineage_id=?6 AND r.writer_epoch=t.writer_epoch AND r.ended_at IS NULL
                    ON CONFLICT(execution_id) DO UPDATE SET kind='mcp_task',status=excluded.status,target_json=excluded.target_json,updated_at=excluded.updated_at
                    WHERE retained_executions.thread_id=excluded.thread_id AND retained_executions.origin_run_id=excluded.origin_run_id
                    AND json_extract(retained_executions.target_json,'$.association') IS NULL",
                    params![execution,targets,now()?,origin.run_id.as_str(),origin.history.thread_id.as_str(),origin.history.lineage_id.as_str()])?;
                require(changed == 1, Code::CONFLICT)
            }).await;
            // The SDK already owns the inactive scope. Never return a refusal that would permit it
            // to be invoked again: the journal will not certify release without the exact row.
            let _ = bound;
            AdmissionDecision::Accepted(id)
        })
    }
    fn reconcile<'a>(
        &'a self,
        caller: &'a RunIdentity,
        request: &'a AdmissionRequest,
    ) -> BoxFuture<'a, Result<AdmissionStatus, SafeFailure>> {
        self.local.reconcile(caller, request)
    }
    fn inspect<'a>(
        &'a self,
        control: &'a ExecutionControl,
    ) -> BoxFuture<'a, Result<ExecutionStatus, SafeFailure>> {
        if control
            .execution
            .as_str()
            .starts_with(crate::executions_hosted::PREFIX)
        {
            return Box::pin(async move {
                Ok(
                    crate::executions_hosted::Owned::record(&self.journal.db, control)
                        .await?
                        .status,
                )
            });
        }
        self.local.inspect(control)
    }
    fn wait<'a>(
        &'a self,
        control: &'a ExecutionControl,
        deadline: Instant,
    ) -> BoxFuture<'a, Result<ExecutionStatus, SafeFailure>> {
        if control
            .execution
            .as_str()
            .starts_with(crate::executions_hosted::PREFIX)
        {
            return Box::pin(self.hosted.wait(&self.journal.db, control, deadline.into()));
        }
        self.local.wait(control, deadline)
    }
    fn result<'a>(
        &'a self,
        control: &'a ExecutionControl,
    ) -> BoxFuture<'a, Result<RetainedResult, SafeFailure>> {
        if control
            .execution
            .as_str()
            .starts_with(crate::executions_hosted::PREFIX)
        {
            return Box::pin(async move {
                use owlagent::core::{
                    CallDisposition, CallKey, CallReply, Content, ResponseId, ToolReturnPart,
                };
                let snapshot =
                    crate::executions_hosted::Owned::record(&self.journal.db, control).await?;
                Ok(if let Some(value) = snapshot.output {
                    RetainedResult::Ready(Arc::new(CallReply::Return(ToolReturnPart {
                        call: CallKey {
                            response_id: ResponseId::new(control.execution.as_str()),
                            ordinal: 0,
                        },
                        disposition: CallDisposition::Returned,
                        content: vec![Content::Structured {
                            role: "tool_result".into(),
                            value,
                        }],
                        annotations: std::collections::BTreeMap::new(),
                    })))
                } else {
                    match snapshot.status {
                        ExecutionStatus::Running => RetainedResult::Pending(snapshot.status),
                        ExecutionStatus::Expired => RetainedResult::Expired,
                        _ => RetainedResult::Lost,
                    }
                })
            });
        }
        self.local.result(control)
    }
    fn cancel<'a>(
        &'a self,
        control: &'a ExecutionControl,
    ) -> BoxFuture<'a, Result<ExecutionStatus, SafeFailure>> {
        Box::pin(async move {
            let state = if control
                .execution
                .as_str()
                .starts_with(crate::executions_hosted::PREFIX)
            {
                self.hosted.cancel(&self.journal.db, control).await?
            } else {
                self.local.cancel(control).await?
            };
            if matches!(state, ExecutionStatus::Running | ExecutionStatus::Queued) {
                let id = control.execution.as_str().to_owned();
                let thread = control.caller.history.thread_id.as_str().to_owned();
                let _ = self.journal.db.write(move |db| Ok(db.execute("UPDATE retained_executions SET cancel_requested=1,updated_at=? WHERE execution_id=? AND thread_id=?", params![now()?,id,thread])?)).await;
            }
            Ok(state)
        })
    }
    fn release_or_result<'a>(
        &'a self,
        control: &'a ExecutionControl,
    ) -> BoxFuture<'a, Result<Foreground, SafeFailure>> {
        Box::pin(async move {
            let result = self.local.release_or_result(control).await?;
            if !matches!(result, Foreground::Released(_)) {
                let id = control.execution.as_str().to_owned();
                let _ = self.journal.db.write(move |db| Ok(db.execute("DELETE FROM retained_executions WHERE execution_id=? AND status='admitted'", [&id])?)).await;
            }
            Ok(result)
        })
    }
    fn acknowledge_delivery(&self, execution_id: &str) -> BoxFuture<'_, Result<(), SafeFailure>> {
        if !execution_id.starts_with(crate::executions_hosted::PREFIX) {
            return self.local.acknowledge_delivery(execution_id);
        }
        let key = execution_id.to_owned();
        Box::pin(async move {
            self.journal.db.write(move |db| {
                db.execute("UPDATE acp_host_executions SET result_delivered=1 WHERE execution_id=?1 AND result_json IS NOT NULL", [&key])?;
                db.execute("DELETE FROM retained_executions WHERE execution_id=?1 AND EXISTS (
                    SELECT 1 FROM acp_host_executions WHERE execution_id=?1 AND result_delivered=1 AND handed_off=0
                )", [key])?;
                Ok(())
            }).await.map_err(|_| super::binding_denied())?;
            Ok(())
        })
    }
    fn close(&self, deadline: Instant) -> BoxFuture<'_, CloseStatus> {
        self.local.close(deadline)
    }
}

struct Journal {
    db: Db,
    instance: String,
    hub: Arc<crate::realtime::LiveThreadHub>,
}

struct Fence {
    execution: String,
    instance: String,
    association: String,
}

impl Journal {
    fn fence(
        &self,
        association: &TaskAssociation,
        lease: &ExecutionLease,
    ) -> Result<Fence, SafeFailure> {
        let execution = lease
            .execution()
            .filter(|id| lease.is_current() && association.execution.as_ref() == Some(id))
            .ok_or_else(super::binding_denied)?;
        Ok(Fence {
            execution: execution.as_str().into(),
            instance: self.instance.clone(),
            association: json!(association).to_string(),
        })
    }
}

impl McpSupervision for Journal {
    fn save<'a>(
        &'a self,
        association: &'a TaskAssociation,
        lease: &'a ExecutionLease,
        snapshot: &'a TaskRecord,
    ) -> BoxFuture<'a, Result<(), SafeFailure>> {
        Box::pin(async move {
            let fence = self.fence(association, lease)?;
            let record = serde_json::to_string(snapshot).map_err(|_| super::binding_denied())?;
            self.db.write(move |tx| {
                let changed = tx.execute("UPDATE retained_executions SET status='running',updated_at=?1,target_json=json_set(target_json,'$.task',json(?2))
                    WHERE execution_id=?3 AND kind='mcp_task' AND status IN ('admitted','running')
                    AND json_extract(target_json,'$.instance')=?4 AND json_extract(target_json,'$.association')=?5
                    AND (json_extract(target_json,'$.task.task_id') IS NULL OR
                        (json_extract(target_json,'$.task.task_id')=json_extract(?2,'$.task_id') AND
                         json_extract(target_json,'$.task.binding')=json_extract(?2,'$.binding') AND
                         json_extract(target_json,'$.task.schema')=json_extract(?2,'$.schema'))) ",
                    params![now()?,record,fence.execution,fence.instance,fence.association])?;
                require(changed == 1, Code::CONFLICT)
            }).await.map_err(super::interactions::refused)?;
            if !lease.is_current() {
                return Err(super::binding_denied());
            }
            Ok(())
        })
    }
    fn load<'a>(
        &'a self,
        association: &'a TaskAssociation,
        lease: &'a ExecutionLease,
    ) -> BoxFuture<'a, Result<Option<TaskRecord>, SafeFailure>> {
        Box::pin(async move {
            let fence = self.fence(association, lease)?;
            let record = self.db.read(move |db| {
                let raw: Option<String> = db.query_row("SELECT json_extract(target_json,'$.task') FROM retained_executions WHERE execution_id=? AND kind='mcp_task' AND status='running'
                    AND json_extract(target_json,'$.instance')=? AND json_extract(target_json,'$.association')=?",
                    params![fence.execution,fence.instance,fence.association], |r| r.get(0)).optional()?.flatten();
                raw.map(|v| Ok(serde_json::from_str(&v)?)).transpose()
            }).await.map_err(super::interactions::refused)?;
            if !lease.is_current() {
                return Err(super::binding_denied());
            }
            Ok(record)
        })
    }
    fn settle<'a>(
        &'a self,
        association: &'a TaskAssociation,
        lease: &'a ExecutionLease,
        settlement: &'a TaskSettlement,
    ) -> BoxFuture<'a, Result<(), SafeFailure>> {
        Box::pin(async move {
            let fence = self.fence(association, lease)?;
            let status = if matches!(settlement, TaskSettlement::SupervisionLost(_)) {
                "lost"
            } else {
                "observed"
            };
            let evidence: Value = json!(settlement.evidence().disposition);
            let thread = association.admission.scope.thread_id.clone();
            let hub = self.hub.clone();
            self.db.publish(move |tx| {
                let changed = tx.execute("UPDATE retained_executions SET status=?1,updated_at=?2,target_json=json_set(target_json,'$.terminal_disposition',json(?3))
                    WHERE execution_id=?4 AND kind='mcp_task' AND status='running' AND json_extract(target_json,'$.instance')=?5
                    AND json_extract(target_json,'$.association')=?6", params![status,now()?,evidence.to_string(),fence.execution,fence.instance,fence.association])?;
                require(changed == 1, Code::CONFLICT)?;
                Ok(thread)
            }, move |thread| hub.invalidate("execution", thread.as_str())).await.map_err(super::interactions::refused)?;
            if !lease.is_current() {
                return Err(super::binding_denied());
            }
            Ok(())
        })
    }
}
