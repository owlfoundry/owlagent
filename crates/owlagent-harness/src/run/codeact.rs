//! `CodeAct` invocation ownership and the bounded callback protocol.

use std::{
    collections::BTreeMap,
    panic::AssertUnwindSafe,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use futures_util::FutureExt;
use owlagent_core::BoxFuture;
use owlagent_core::{
    BytesValue, CallArguments, CallDisposition, CallReply, Content, EffectDisposition, MediaSource,
    OccurrenceId, OperationId, SafeFailure, TargetOccurrence, TerminalEffectOutcome, ToolCallPart,
    ToolReturnPart,
};
use owlagent_model::CancellationToken;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::sync::{Notify, mpsc, oneshot};

use super::{
    EnteredRun, RunUse,
    batch::{BatchUntil, FunctionState, PumpPhase, pump, reply_policy, resolve_tool},
    bindings::{LiveRun, check_running, interrupted},
    driver::RunDriver,
    execution::{Dispatch, DispatchContext, EffectSupervision, PreparedInvocation},
    media::{GEOMETRY_ANNOTATION, callback_image_geometry},
    pipeline::{self, PreparedCall, ReviewDecision},
};
use crate::{
    capability::{
        CapabilityState,
        codeact::{
            Bound, CodeActApprovalRequest, CodeActFault, CodeActLimits, CodeActRequest,
            CodeActRunner, CodeActSession, Inline, Registration, fault,
        },
    },
    checkpoint::EffectFrontier,
    environment::ReviewedOperation,
    json_size::{compact_bytes, compact_content_bytes},
    tools::{
        AdmissionKey, ApprovalReason, CatalogDependency, EffectEvidence, EffectOwner, EffectTarget,
        ExecutionLease, OrderingPolicy, PermissionMode, ReviewAction,
        deferred::{CodeActOutput, ReplyPolicy},
        search::Control,
        surface::{PreparedSurface, Target},
    },
};

const CLEANUP: Duration = Duration::from_secs(2);
const STARTED_LEDGER_LIMIT: usize = 128;

pub(super) type Requests = mpsc::Sender<CallbackRequest>;
pub(super) type FinalOutput = Arc<Mutex<Option<Arc<CodeActOutput>>>>;

/// An unforgeable callback scope. Copies share admission limits, cancellation, and the seal.
#[derive(Clone)]
pub struct CodeActCallbacks(Arc<Invocation>);

struct Invocation {
    parent: TargetOccurrence,
    lease: Arc<ExecutionLease>,
    surface: Arc<PreparedSurface>,
    requests: Option<Requests>,
    bound: Arc<Bound>,
    sandbox: CancellationToken,
    cancel: CancellationToken,
    revoked: Option<CancellationToken>,
    deadline: Instant,
    allow_output: bool,
    authorize: Arc<dyn Fn() -> bool + Send + Sync>,
    state: Mutex<AdmissionRequest>,
    drained: Notify,
}

#[derive(Default)]
struct AdmissionRequest {
    sealed: bool,
    effects: CallbackEffects,
    exhausted: bool,
    attempts: usize,
    inflight: usize,
    traffic: usize,
    reserved: usize,
    printed: String,
    supplement_bytes: usize,
    supplements: BTreeMap<usize, Supplement>,
    started: BTreeMap<usize, StartedCallback>,
    final_output: Option<CodeActOutput>,
}

#[derive(Default)]
struct Supplement {
    content: Vec<Content>,
    geometry: Option<&'static str>,
}

#[derive(Default)]
struct Evaluation {
    content: Vec<Content>,
    annotations: BTreeMap<String, Value>,
}

#[derive(Clone, Copy, Default, Eq, PartialEq)]
enum CallbackEffects {
    #[default]
    Settled,
    InputFrozen,
    Unknown,
}

#[derive(Clone, Serialize)]
struct StartedCallback {
    ordinal: usize,
    operation_id: OperationId,
    effect: EffectDisposition,
}

pub(super) struct CallbackRequest {
    invocation: Arc<Invocation>,
    name: String,
    arguments: Value,
    sequence: usize,
    screenshot_role: Option<&'static str>,
    reply: oneshot::Sender<Result<Value, SafeFailure>>,
    ticket: Ticket,
}

pub(super) struct CallbackCompletion {
    pub(super) approved: crate::capability::ApprovedCall,
    pub(super) request: CallbackRequest,
    pub(super) policy: ReplyPolicy,
    pub(super) evidence: EffectEvidence,
}

struct Ticket(Arc<Invocation>, usize);

impl Drop for Ticket {
    fn drop(&mut self) {
        {
            let mut state = self.0.state.lock().expect("CodeAct admission");
            state.inflight -= 1;
            state.reserved -= self.1;
        }
        self.0.drained.notify_one();
    }
}

impl Invocation {
    fn exhaust(&self, state: &mut AdmissionRequest) -> SafeFailure {
        state.exhausted = true;
        state.sealed = true;
        self.cancel.cancel();
        self.sandbox.cancel();
        limit()
    }

    fn charge(&self, state: &mut AdmissionRequest, bytes: usize) -> Result<(), SafeFailure> {
        if bytes > self.bound.limits.traffic_bytes - state.traffic - state.reserved {
            return Err(self.exhaust(state));
        }
        state.traffic += bytes;
        Ok(())
    }

    fn reserve_reply(&self, state: &mut AdmissionRequest) -> Result<usize, SafeFailure> {
        // The actual reply size is known only at settlement. Hold room for a bounded
        // failure so admitted calls cannot consume another in-flight call's error allowance.
        let bytes = compact_bytes(&limit(), self.bound.limits.result_bytes)
            .unwrap_or(self.bound.limits.result_bytes);
        if bytes > self.bound.limits.traffic_bytes - state.traffic - state.reserved {
            return Err(self.exhaust(state));
        }
        state.reserved += bytes;
        state.inflight += 1;
        Ok(bytes)
    }

    fn current(&self) -> bool {
        self.lease.is_current()
            && (self.authorize)()
            && check_running(&self.cancel, Some(self.deadline)).is_ok()
    }

    fn admit(
        &self,
        state: &mut AdmissionRequest,
        arguments: &impl Serialize,
    ) -> Result<(), SafeFailure> {
        if state.sealed || !self.current() {
            return Err(closed());
        }
        let attempt = (|| {
            let admission_limit = if self.revoked.is_some() {
                self.bound.limits.tool_calls.min(STARTED_LEDGER_LIMIT)
            } else {
                self.bound.limits.tool_calls
            };
            if state.attempts >= admission_limit {
                return Err(self.exhaust(state));
            }
            state.attempts += 1;
            let bytes = compact_bytes(arguments, self.bound.limits.argument_bytes)
                .ok_or_else(|| self.exhaust(state))?;
            self.charge(state, bytes)?;
            if state.inflight >= self.bound.limits.concurrency {
                return Err(limit());
            }
            Ok(())
        })();
        // Admission refusals from an open scope are metered. A late request never
        // changes the frozen admission ledger or cancels previously admitted work.
        match attempt {
            Ok(()) => Ok(()),
            Err(error) => self.result(state, Err(error)),
        }
    }

    fn result<T: Serialize>(
        &self,
        state: &mut AdmissionRequest,
        result: Result<T, SafeFailure>,
    ) -> Result<T, SafeFailure> {
        if state.exhausted {
            return Err(limit());
        }
        let max = self.bound.limits.result_bytes;
        let size = match &result {
            Ok(value) => compact_bytes(value, max),
            Err(error) => compact_bytes(error, max),
        }
        .ok_or_else(|| self.exhaust(state))?;
        self.charge(state, size)?;
        result
    }

    fn callback<T: Serialize>(
        &self,
        arguments: &impl Serialize,
        apply: impl FnOnce(&mut AdmissionRequest) -> Result<T, SafeFailure>,
    ) -> Result<T, SafeFailure> {
        let mut state = self.state.lock().expect("CodeAct admission");
        self.admit(&mut state, arguments)?;
        let result = apply(&mut state);
        self.result(&mut state, result)
    }

    fn seal(&self) {
        self.state.lock().expect("CodeAct admission").sealed = true;
    }

    async fn drain(&self) {
        loop {
            let changed = self.drained.notified();
            if self.state.lock().expect("CodeAct admission").inflight == 0 {
                return;
            }
            changed.await;
        }
    }

    fn unknown(&self) {
        let mut state = self.state.lock().expect("CodeAct admission");
        state.effects = CallbackEffects::Unknown;
        state.sealed = true;
        self.cancel.cancel();
        self.sandbox.cancel();
    }
}

impl CodeActCallbacks {
    /// Return the frozen direct function schemas and the names of available proxy controls.
    ///
    /// # Errors
    /// Rejects a closed scope or an exhausted callback limit.
    ///
    /// # Panics
    /// If a prior panic poisoned this invocation’s admission state.
    pub fn catalog(&self) -> Result<Value, SafeFailure> {
        let scope = &self.0;
        scope.callback(&(), |_| {
            let index = scope.surface.codeact();
            let controls: Vec<_> = if index.directory.is_empty() {
                Vec::new()
            } else {
                Control::ALL.into_iter().map(Control::name).collect()
            };
            let outputs = scope.allow_output.then_some(&index.outputs);
            Ok(json!({"direct":index.direct,"controls":controls,"outputs":outputs}))
        })
    }

    /// Invoke an eligible function or a `ToolSearch` proxy over the same captured directory.
    ///
    /// # Errors
    /// Returns a safe callback refusal or a bounded tool failure; no later-turn deferral.
    ///
    /// # Panics
    /// If a prior panic poisoned this invocation’s admission state.
    pub async fn call(&self, name: String, arguments: Value) -> Result<Value, SafeFailure> {
        let scope = &self.0;
        let receive = {
            let mut state = scope.state.lock().expect("CodeAct admission");
            scope.admit(&mut state, &(&name, &arguments))?;
            let directory = scope.surface.codeact();
            let control = scope.surface.control(&name);
            let proxy = control.is_some() && !directory.directory.is_empty();
            if !(proxy || directory.direct.contains_key(&name)) {
                return scope.result(&mut state, Err(fault("codeact_tool_unavailable")));
            }
            let Some(requests) = &scope.requests else {
                return scope.result(&mut state, Err(closed()));
            };
            // Reserve queue capacity before constructing a ticket; the driver owns it from send
            // through settlement even when the script stops awaiting the reply.
            let Ok(send) = requests.try_reserve() else {
                return scope.result(&mut state, Err(limit()));
            };
            let reserved = scope.reserve_reply(&mut state)?;
            let (reply, receive) = oneshot::channel();
            send.send(CallbackRequest {
                invocation: scope.clone(),
                name,
                arguments,
                sequence: state.attempts,
                screenshot_role: None,
                reply,
                ticket: Ticket(scope.clone(), reserved),
            });
            receive
        };
        if let Ok(result) = receive.await {
            result
        } else {
            let mut state = scope.state.lock().expect("CodeAct admission");
            scope.result(&mut state, Err(closed()))
        }
    }

    /// Store a detached JSON value. Successful writes are visible immediately and never rolled back.
    ///
    /// # Errors
    /// Rejects a sealed or fenced writer and oversize values.
    pub fn store(&self, key: &str, value: Value) -> Result<(), SafeFailure> {
        self.write(key, Some(value), |_| ())
    }

    /// # Errors
    /// Rejects a sealed or fenced writer and oversize values.
    ///
    /// # Panics
    /// If a prior panic poisoned this invocation’s admission state.
    pub fn load(&self, key: &str) -> Result<Option<Value>, SafeFailure> {
        let scope = &self.0;
        let mut state = scope.state.lock().expect("CodeAct admission");
        scope.admit(&mut state, &key)?;
        let writer = scope.bound.state.lock().expect("CodeAct state");
        let result = if writer.open && scope.current() {
            Ok(writer.values.get(key))
        } else {
            Err(closed())
        };
        scope
            .result(&mut state, result)
            .map(Option::<&Value>::cloned)
    }

    /// # Errors
    /// Rejects a sealed or fenced writer or an exhausted callback allowance.
    pub fn forget(&self, key: &str) -> Result<bool, SafeFailure> {
        self.write(key, None, |existed| existed)
    }

    fn write<T: Serialize>(
        &self,
        key: &str,
        value: Option<Value>,
        success: impl FnOnce(bool) -> T,
    ) -> Result<T, SafeFailure> {
        let scope = &self.0;
        let mut state = scope.state.lock().expect("CodeAct admission");
        scope.admit(&mut state, &(key, &value))?;
        let mut writer = scope.bound.state.lock().expect("CodeAct state");
        if !writer.open || !scope.current() {
            return scope.result(&mut state, Err(closed()));
        }
        let existed = writer.values.contains_key(key);
        if let Some(value) = value {
            if !existed && writer.values.len() >= scope.bound.limits.state_entries {
                return scope.result(&mut state, Err(limit()));
            }
            let prior = writer.values.insert(key.into(), value);
            let result = if compact_bytes(&writer.values, scope.bound.limits.state_bytes).is_none()
            {
                Err(limit())
            } else if !scope.current() {
                Err(closed())
            } else {
                Ok(success(existed))
            };
            let result = scope.result(&mut state, result);
            if result.is_err() {
                if let Some(prior) = prior {
                    writer.values.insert(key.into(), prior);
                } else {
                    writer.values.remove(key);
                }
            }
            result
        } else {
            let result = scope.result(&mut state, Ok(success(existed)))?;
            writer.values.remove(key);
            Ok(result)
        }
    }

    /// Append captured UTF-8 output within the outer output allowance.
    ///
    /// # Errors
    /// Rejects late output or an exhausted output limit.
    ///
    /// # Panics
    /// If a prior panic poisoned this invocation’s admission state.
    pub fn print(&self, text: &str) -> Result<(), SafeFailure> {
        let scope = &self.0;
        let mut state = scope.state.lock().expect("CodeAct admission");
        scope.admit(&mut state, &text)?;
        let result =
            if state.printed.len().saturating_add(text.len()) > scope.bound.limits.output_bytes {
                Err(limit())
            } else {
                Ok(())
            };
        scope.result(&mut state, result)?;
        state.printed.push_str(text);
        Ok(())
    }

    /// Admit a single structured result and interrupt further source execution. Previously
    /// admitted callbacks stay owned through settlement.
    ///
    /// # Errors
    /// Rejects an unavailable output target, a sealed scope, or an oversize submission.
    ///
    /// # Panics
    /// If a prior panic poisoned this invocation’s admission state.
    pub fn submit(&self, name: String, arguments: Value) -> Result<(), SafeFailure> {
        let scope = &self.0;
        let mut state = scope.state.lock().expect("CodeAct admission");
        scope.admit(&mut state, &(&name, &arguments))?;
        let result = if scope.allow_output && scope.surface.output(&name) {
            compact_bytes(
                &arguments,
                scope
                    .bound
                    .limits
                    .output_bytes
                    .saturating_sub(state.printed.len()),
            )
            .map(|_| ())
            .ok_or_else(|| fault("codeact_json_limit"))
        } else {
            Err(fault("codeact_output_unavailable"))
        };
        scope.result(&mut state, result)?;
        state.final_output = Some(CodeActOutput {
            call: scope.parent.call.clone(),
            contract: scope
                .surface
                .output_contract(std::iter::once(name.clone()))
                .expect("output contract"),
            name,
            arguments,
        });
        state.sealed = true;
        scope.sandbox.cancel();
        Ok(())
    }
}

impl CallbackRequest {
    pub(super) fn parent(&self) -> u64 {
        self.invocation
            .lease
            .position()
            .expect("CodeAct owner position")
    }

    pub(super) fn boundary(&self) -> bool {
        let surface = &self.invocation.surface;
        surface.control(&self.name).is_some()
            || surface.direct(&self.name).is_some_and(|target| {
                target.candidate.tool.declaration.ordering != OrderingPolicy::Independent
            })
    }

    pub(super) fn finish(self, result: Result<Value, SafeFailure>) {
        self.finish_with_supplement(result, Supplement::default());
    }

    fn finish_with_supplement(
        mut self,
        result: Result<Value, SafeFailure>,
        supplement: Supplement,
    ) {
        let result = {
            let mut state = self.invocation.state.lock().expect("CodeAct admission");
            state.reserved -= std::mem::take(&mut self.ticket.1);
            self.invocation.result(&mut state, result).and_then(|json| {
                if !supplement.content.is_empty() {
                    let bytes = compact_content_bytes(
                        &supplement.content,
                        self.invocation.bound.limits.output_bytes - state.supplement_bytes,
                    )
                    .ok_or_else(|| self.invocation.exhaust(&mut state))?;
                    state.supplement_bytes += bytes;
                    state.supplements.insert(self.sequence, supplement);
                }
                Ok(json)
            })
        };
        let _ = self.reply.send(result);
        drop(self.ticket);
    }

    pub(super) fn abort(self) {
        self.invocation.seal();
        self.invocation.cancel.cancel();
        self.finish(Err(closed()));
    }

    fn admission_failed(self, batch: &mut FunctionState, error: SafeFailure) {
        // A nested scope can expire without failing its enclosing Run. The driver reports
        // the Run's own cancellation/deadline separately when it settles the batch.
        if error.code != "codeact_control_revoked"
            && (self.invocation.current()
                || !matches!(
                    error.code.as_str(),
                    "run_cancelled" | "run_deadline_elapsed"
                ))
        {
            batch.stop(error);
        }
        self.abort();
    }

    fn reserve_started(&self, operation_id: OperationId) -> bool {
        if self.invocation.revoked.is_none() {
            return true;
        }
        let mut state = self.invocation.state.lock().expect("CodeAct admission");
        state.started.insert(
            self.sequence,
            StartedCallback {
                ordinal: self.sequence,
                operation_id,
                effect: EffectDisposition::UnknownEffect,
            },
        );
        let reserved = ledger(state.started.values().map(|entry| StartedCallback {
            effect: terminal(TerminalEffectOutcome::Succeeded),
            ..entry.clone()
        }));
        if compact_content_bytes(&reserved, self.invocation.bound.limits.output_bytes).is_none() {
            state.started.remove(&self.sequence);
            self.invocation.exhaust(&mut state);
            return false;
        }
        true
    }

    pub(super) fn observe_effect(&self, effect: EffectDisposition, input_frozen: bool) {
        if self.invocation.revoked.is_some() {
            let mut state = self.invocation.state.lock().expect("CodeAct admission");
            if input_frozen && state.effects == CallbackEffects::Settled {
                state.effects = CallbackEffects::InputFrozen;
            }
            if effect == EffectDisposition::NotDispatched {
                state.started.remove(&self.sequence);
            } else if let Some(callback) = state.started.get_mut(&self.sequence) {
                callback.effect = effect;
            }
        }
        if !input_frozen
            && matches!(
                effect,
                EffectDisposition::Dispatched | EffectDisposition::UnknownEffect
            )
        {
            self.invocation.unknown();
        }
    }

    pub(super) fn finish_reply(self, reply: Option<&CallReply>) {
        let limits = self.invocation.bound.limits;
        match callback_result(reply, self.screenshot_role, limits) {
            Ok((json, supplement)) => self.finish_with_supplement(Ok(json), supplement),
            Err(error) => {
                if error.code == "codeact_json_limit" {
                    let mut state = self.invocation.state.lock().expect("CodeAct admission");
                    self.invocation.exhaust(&mut state);
                }
                self.finish(Err(error));
            }
        }
    }
}

pub(super) async fn approve(
    live: &LiveRun,
    occurrence: &TargetOccurrence,
    scope: &EffectTarget,
    arguments: &Value,
    reason: ApprovalReason,
    #[cfg(feature = "otel")] tool: Option<&crate::otel::Operation>,
) -> Result<bool, SafeFailure> {
    let Some(approve) = &live.codeact_approval else {
        return Ok(false);
    };
    let request = CodeActApprovalRequest {
        run: live.identity.clone(),
        target: scope.clone(),
        occurrence: occurrence.clone(),
        arguments: arguments.clone(),
        reason,
    };
    tokio::select! {
        biased;
        error = interrupted(&live.cancellation, live.configuration.limits().deadline) => Err(error),
        () = revoked(live.desktop_revocation()) => Err(fault("codeact_control_revoked")),
        accepted = approve(request) => {
            #[cfg(feature = "otel")]
            crate::otel::record_inline_approval(tool.and_then(crate::otel::Operation::context), accepted);
            Ok(accepted)
        },
    }
}

impl RunDriver {
    #[cfg_attr(
        feature = "otel",
        expect(
            clippy::too_many_lines,
            reason = "keep callback admission and foreground ownership in one scope"
        )
    )]
    pub(super) async fn admit_codeact_callback(
        &mut self,
        live: &LiveRun,
        state: &CapabilityState,
        batch: &mut FunctionState,
        mut request: CallbackRequest,
    ) -> Option<BoxFuture<'static, CallbackCompletion>> {
        let scope = request.invocation.clone();
        if !scope.current() || batch.stopped().is_some() {
            request.finish(Err(closed()));
            return None;
        }
        if let Err(error) = self.reserve_tool_calls(live, 1) {
            request.finish(Err(error.clone()));
            batch.stop(error);
            return None;
        }
        if let Some(control) = scope
            .surface
            .control(&request.name)
            .filter(|c| *c != Control::Call)
        {
            let budget = {
                let admission = scope.state.lock().expect("CodeAct admission");
                scope.bound.limits.result_bytes.min(
                    scope.bound.limits.traffic_bytes - admission.traffic - admission.reserved
                        + request.ticket.1,
                )
            };
            let result = scope
                .surface
                .codeact()
                .directory
                .query(
                    control,
                    Some(&CallArguments::Json(request.arguments.clone())),
                    budget,
                )
                .map_err(crate::tools::search::SearchError::failure);
            request.finish(result);
            return None;
        }
        let call = ToolCallPart {
            key: scope.parent.call.clone(),
            provider_call_id: None,
            tool_name: request.name.clone(),
            arguments: Some(CallArguments::Json(request.arguments.clone())),
            annotations: BTreeMap::new(),
        };
        let Ok(Some((target, arguments, forwarded))) = resolve_tool(&scope.surface, &call) else {
            request.finish(Err(fault("codeact_tool_unavailable")));
            return None;
        };
        if !scope.surface.codeact().eligible.contains(&target.identity) {
            request.finish(Err(fault("codeact_tool_unavailable")));
            return None;
        }
        let tool = &target.candidate.tool;
        request.screenshot_role = if tool.is_browser() {
            Some("browser")
        } else if tool.computer_coordinates().is_some() {
            Some("computer")
        } else {
            None
        };
        let mut occurrence = scope.parent.clone();
        occurrence
            .path
            .push(OccurrenceId::new(format!("callback-{}", request.sequence)));
        if forwarded {
            occurrence.path.push(OccurrenceId::new("forwarded-target"));
        }
        let mut nested_live = live.clone();
        nested_live.cancellation = scope.cancel.clone();
        nested_live.configuration.narrow_deadline(scope.deadline);
        #[cfg(feature = "otel")]
        let tool = self.otel_operation(crate::otel::Kind::Tool, None);
        // Wait for this preparation using the single driver while advancing already
        // admitted effects. Queued callbacks stay queued until this review/approval ends.
        let mut corrections = std::mem::take(&mut self.tool_corrections);
        let prepared = pump(
            self.child_pump(),
            live,
            Some(batch),
            &mut corrections,
            PumpPhase::Finish,
            Box::pin(
                live.chain
                    .validate_tool(&call, target, arguments, false, |args| {
                        self.prepare_call(
                            &nested_live,
                            target,
                            &call,
                            args,
                            occurrence.clone(),
                            pipeline::CallSite::Inline,
                            #[cfg(feature = "otel")]
                            tool.as_ref(),
                        )
                    }),
            ),
        )
        .await;
        self.tool_corrections = corrections;
        if let Err(error) = self.commit_completions(batch) {
            batch.stop(error);
        }
        if batch.stopped().is_some() {
            request.abort();
            return None;
        }
        let prepared = prepared.unwrap_or_else(Err);
        let policy = reply_policy(target);
        match prepared {
            Ok(PreparedCall::Invoke(mut invocation)) => {
                invocation.enclosing = Some(scope.lease.clone());
                if let EffectOwner::Tool { execution, .. } = &mut invocation.effect.owner {
                    *execution = scope.lease.execution().cloned();
                }
                let original = invocation.authorize;
                let guard = scope.clone();
                invocation.authorize = Box::new(move || guard.current() && original());
                if forwarded {
                    invocation.ordering = OrderingPolicy::BatchSequential;
                }
                let operation = invocation.effect.operation.clone();
                if !request.reserve_started(operation) {
                    request.finish(Err(fault("codeact_json_limit")));
                    return None;
                }
                match Box::pin(live.chain.around(
                    crate::capability::ApprovedCall {
                        occurrence,
                        target: target.identity.clone(),
                    },
                    |approved| async {
                        let wait = self
                            .admit_prepared(&nested_live, state, *invocation, Some(batch))
                            .await?;
                        Ok((approved, wait))
                    },
                ))
                .await
                {
                    Ok((approved, wait)) => Some(Box::pin(async move {
                        let (_, evidence) = wait.await;
                        #[cfg(feature = "otel")]
                        drop(tool);
                        CallbackCompletion {
                            approved,
                            request,
                            policy,
                            evidence,
                        }
                    })),
                    Err(error) => {
                        request.observe_effect(EffectDisposition::NotDispatched, false);
                        request.admission_failed(batch, error);
                        None
                    }
                }
            }
            Ok(PreparedCall::Reply(CallReply::Return(reply))) if matches!(&reply.disposition, CallDisposition::Skipped { reason } if reason == "validation_checkpoint") =>
            {
                request.finish(Ok(
                    serde_json::json!({"status":"validation_checkpoint", "content":reply.content}),
                ));
                None
            }
            Ok(PreparedCall::Reply(reply)) => {
                batch.complete_callback(request, &policy, &reply);
                None
            }
            Ok(PreparedCall::Correct) => {
                request.finish(Err(fault("codeact_tool_arguments")));
                None
            }
            Ok(PreparedCall::Deferred(_)) => {
                request.finish(Err(fault("codeact_defer_unresolved")));
                None
            }
            Err(error) => {
                request.admission_failed(batch, error);
                None
            }
        }
    }
}

fn callback_result(
    reply: Option<&CallReply>,
    screenshot_role: Option<&'static str>,
    limits: CodeActLimits,
) -> Result<(Value, Supplement), SafeFailure> {
    match reply {
        Some(CallReply::Return(ToolReturnPart {
            disposition: CallDisposition::Returned,
            content,
            annotations,
            ..
        })) => {
            let mut result = Vec::new();
            let mut supplement = Supplement {
                geometry: callback_image_geometry(screenshot_role, annotations),
                ..Supplement::default()
            };
            let mut previous = None;
            for part in content {
                match part {
                    Content::Text(_) | Content::Structured { .. } => {
                        result.push(part);
                        previous = Some(part);
                    }
                    Content::Image {
                        media_type,
                        source: MediaSource::Bytes(BytesValue::Inline(bytes)),
                        ..
                    } if screenshot_role.is_some()
                        && media_type == "image/jpeg"
                        && !bytes.is_empty() =>
                    {
                        let Some(geometry @ Content::Structured { role, value }) = previous.take()
                        else {
                            return Err(fault("codeact_tool_result_unsupported"));
                        };
                        if screenshot_role != Some(role.as_str())
                            || value.get("screenshot").and_then(Value::as_str).is_none()
                        {
                            return Err(fault("codeact_tool_result_unsupported"));
                        }
                        supplement.content.push(geometry.clone());
                        supplement.content.push(part.clone());
                    }
                    _ => return Err(fault("codeact_tool_result_unsupported")),
                }
            }
            compact_bytes(&result, limits.result_bytes)
                .ok_or_else(|| fault("codeact_json_limit"))?;
            let json = serde_json::to_value(result).map_err(|_| limit())?;
            Ok((json, supplement))
        }
        Some(CallReply::Retry { .. }) => Err(fault("codeact_tool_arguments")),
        _ => Err(fault("codeact_tool_failed")),
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct InlineArgs {
    code: String,
    #[serde(default)]
    restart: bool,
    #[serde(default)]
    allow_final_output: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ProgramArgs {
    path: String,
    #[serde(default, rename = "alias")]
    _alias: Option<String>,
    #[serde(default)]
    inputs: Value,
    #[serde(default)]
    allow_final_output: bool,
}

struct Source {
    code: String,
    inputs: Value,
    restart: bool,
    allow_output: bool,
    deadline: Instant,
    input_bytes: usize,
}

impl RunDriver {
    #[expect(
        clippy::too_many_arguments,
        clippy::too_many_lines,
        reason = "bind the accepted source and its exact owner without splitting authorization from runner admission"
    )]
    pub(super) async fn prepare_codeact(
        &mut self,
        run: &mut EnteredRun,
        batch: &mut FunctionState,
        surface: Arc<PreparedSurface>,
        target: &Target,
        outer: &ToolCallPart,
        requested: Option<Value>,
        forwarded: bool,
        registration: Registration,
        requests: Requests,
        final_output: FinalOutput,
        #[cfg(feature = "otel")] tool: Option<&crate::otel::Operation>,
    ) -> Result<PreparedCall, SafeFailure> {
        let call = &outer.key;
        let Some(requested) = requested else {
            return Ok(PreparedCall::Correct);
        };
        let scope = pipeline::target_scope(target);
        if !run.live().response_guard()() {
            return Ok(pipeline::denied(call, "codeact_control_revoked"));
        }
        if target.permission == PermissionMode::Deny
            || !pipeline::passive_authority(run.live(), target, &scope)
        {
            return Ok(pipeline::denied(call, "tool_permission_denied"));
        }
        #[cfg(feature = "otel")]
        if let Some(tool) = tool {
            tool.tool(&target.identity, target.candidate.owner.as_str(), None);
        }
        // Reserve before any reviewer barrier so a competing feed cannot wait out an
        // active session. Until dispatch, dropping the claim restores the previous session.
        let claim = if registration.runner == CodeActRunner::Inline {
            match InlineClaim::take(&registration.bound) {
                Ok(claim) => Some(claim),
                Err(error) => return Ok(PreparedCall::Reply(pipeline::failed_error(call, error))),
            }
        } else {
            None
        };
        if target.permission == PermissionMode::Review && run.live().reviewer.is_some() {
            // Review owns the driver's single generation ledger. Drive earlier runners
            // before starting it; the queue wait precedes the source wall-time budget.
            Box::pin(self.drive_batch(
                run.live(),
                run.state(),
                batch,
                BatchUntil::<std::future::Pending<()>>::CodeActDrained,
            ))
            .await?;
            if let Some(error) = batch.stopped() {
                return Err(error.clone());
            }
            if !pipeline::passive_authority(run.live(), target, &scope) {
                return Ok(pipeline::denied(call, "tool_permission_denied"));
            }
        }
        let mut scoped_live = run.live().clone();
        let live = &mut scoped_live;
        let declaration = &target.candidate.tool.declaration;
        let limits = registration.bound.limits;
        let deadline = (tokio::time::Instant::now() + limits.wall_time).into_std();
        live.configuration.narrow_deadline(deadline);
        let deadline = live
            .configuration
            .limits()
            .deadline
            .expect("CodeAct deadline");
        let live = &scoped_live;
        let occurrence = pipeline::occurrence(call, forwarded);
        let environment = match pipeline::review_environment(live, target, &requested) {
            Ok(environment) => environment,
            Err(error) => return Ok(PreparedCall::Reply(pipeline::failed_error(call, error))),
        };
        let approval = match target.permission {
            PermissionMode::Review => {
                // Review shares the driver's generation and accounting state. Fold active
                // completions while it is borrowed, then resume admitting callbacks.
                let mut corrections = std::mem::take(&mut self.tool_corrections);
                let reviewed = Box::pin(pump(
                    self.child_pump(),
                    run.live(),
                    Some(batch),
                    &mut corrections,
                    PumpPhase::Finish,
                    self.review_arguments(
                        live,
                        target,
                        &occurrence,
                        &requested,
                        environment.as_ref(),
                        None,
                        #[cfg(feature = "otel")]
                        tool,
                    ),
                ))
                .await;
                self.tool_corrections = corrections;
                self.commit_completions(batch)?;
                match reviewed? {
                    Ok(ReviewDecision::Allow(_)) => None,
                    Ok(ReviewDecision::Stop(ReviewAction::Ask)) => Some(ApprovalReason::Review),
                    Ok(ReviewDecision::Stop(_)) => {
                        return Ok(pipeline::denied(call, "tool_permission_denied"));
                    }
                    Err(error) if error.code == "run_deadline_elapsed" => {
                        return Ok(PreparedCall::Reply(pipeline::failed_error(call, error)));
                    }
                    Err(error) => return Err(error),
                }
            }
            _ => None,
        }
        .or_else(|| pipeline::approval_floor(target, true));
        self.commit_completions(batch)?;
        let prepared = Box::pin(self.drive_batch(
            run.live(),
            run.state(),
            batch,
            BatchUntil::Ready(prepare_source(
                live,
                target,
                &occurrence,
                requested,
                environment,
                approval,
                limits,
                deadline,
                #[cfg(feature = "otel")]
                tool,
            )),
        ))
        .await?
        .expect("CodeAct source preparation");
        let (source, file_evidence) = match prepared {
            Ok(source) => source,
            Err(SourceIssue::Correct) => return Ok(PreparedCall::Correct),
            Err(SourceIssue::Denied(reason)) => return Ok(pipeline::denied(call, reason)),
            Err(SourceIssue::Failed(error)) => {
                return Ok(PreparedCall::Reply(pipeline::failed_error(call, error)));
            }
        };
        if !pipeline::passive_authority(live, target, &scope) {
            return Ok(pipeline::denied(call, "tool_permission_denied"));
        }
        if source.code.len() > limits.source_bytes {
            return Ok(PreparedCall::Reply(pipeline::failed_error(
                call,
                fault("codeact_source_limit"),
            )));
        }
        if source.allow_output && surface.codeact().outputs.is_empty() {
            return Ok(PreparedCall::Reply(pipeline::failed_error(
                call,
                fault("codeact_output_unavailable"),
            )));
        }
        let operation = pipeline::new_operation();
        let operands = Arc::new(
            json!({"source_sha256":hex::encode(Sha256::digest(source.code.as_bytes())), "inputs_sha256":hex::encode(Sha256::digest(serde_json::to_vec(&source.inputs).expect("JSON"))), "restart":source.restart,"allow_final_output":source.allow_output,"file":file_evidence}),
        );
        let effect = EffectFrontier {
            owner: EffectOwner::Tool {
                occurrence: occurrence.clone(),
                execution: None,
            },
            target: scope,
            method: registration.runner.name().into(),
            operation,
            operands: operands.clone(),
            proposal: operands,
            decision: Arc::new(
                json!({"owner":target.candidate.owner.as_str(),"permission":target.permission}),
            ),
        };
        // A live batch is the only owner of tool review and BeforeEffect publication. Retain
        // only invocations whose callbacks are served wholly by the detached sandbox scope.
        #[cfg(feature = "realtime")]
        let foreground_only = live.realtime_fence.is_some();
        #[cfg(not(feature = "realtime"))]
        let foreground_only = false;
        let transferable = declaration.transferable
            && !foreground_only
            && !source.allow_output
            && surface.codeact().eligible.is_empty();
        let release_at = declaration
            .release_after
            .filter(|_| transferable)
            .and_then(|delay| tokio::time::Instant::now().into_std().checked_add(delay));
        let check = Arc::new(pipeline::grant_guard(live, target, None));
        let cancellation = live.cancellation.clone();
        let check_dispatch = check.clone();
        let revoked = live.desktop_revocation();
        let authority = live.authority.clone();
        let run = live.identity.clone();
        let ordering = live
            .execution
            .ordering
            .as_ref()
            .expect("CodeAct execution ordering")
            .clone();
        let materialize = Box::new(move || {
            let dispatch: Dispatch = Box::new(move |context| {
                Box::pin(async move {
                    let DispatchContext {
                        effect,
                        codeact_lease: lease,
                        ..
                    } = context;
                    let lease = lease.expect("owned CodeAct dispatch lease");
                    let dependency = lease.execution().map(|execution| CatalogDependency {
                        admission: AdmissionKey {
                            scope: run.history.clone(),
                            owner: effect.owner.admission_owner(),
                        },
                        execution: execution.clone(),
                        response: occurrence.call.response_id.clone(),
                    });
                    let hold = dependency.map(|dependency| {
                        ordering.register_catalog_dependency(dependency.clone());
                        CatalogHold(ordering, dependency)
                    });
                    let authorize =
                        Arc::new(move || check_dispatch() && authority(&run, effect.as_run_use()));
                    let cancel = lease.cancellation().child_token();
                    let sandbox = cancel.child_token();
                    let invocation = Arc::new(Invocation {
                        parent: occurrence,
                        lease,
                        surface,
                        requests: (!transferable).then_some(requests),
                        bound: registration.bound.clone(),
                        sandbox,
                        cancel,
                        revoked,
                        deadline: source.deadline,
                        allow_output: source.allow_output,
                        authorize,
                        state: Mutex::new(AdmissionRequest {
                            traffic: source.input_bytes,
                            ..Default::default()
                        }),
                        drained: Notify::new(),
                    });
                    execute(claim, source, invocation, final_output, hold).await
                })
            });
            Box::pin(std::future::ready(Ok(dispatch)))
                as BoxFuture<'static, Result<Dispatch, SafeFailure>>
        });
        Ok(PreparedCall::Invoke(Box::new(PreparedInvocation {
            effect,
            supervision: EffectSupervision::CodeAct,
            #[cfg(feature = "browser")]
            browser_wait: None,
            ordering: declaration.ordering,
            transferable,
            wait_mode: super::execution::WaitMode::Owner,
            release_at,
            enclosing: None,
            materialize,
            authorize: Box::new(move || {
                check() && check_running(&cancellation, Some(deadline)).is_ok()
            }),
            authorize_objects: None,
            cleanup: Box::new(|| Box::pin(std::future::ready(true))),
            observe_during_cleanup: false,
            #[cfg(feature = "mcp")]
            mcp_release: None,
        })))
    }
}

enum SourceIssue {
    Correct,
    Denied(&'static str),
    Failed(SafeFailure),
}

async fn approve_source(
    live: &LiveRun,
    target: &Target,
    occurrence: &TargetOccurrence,
    requested: &Value,
    environment: Option<&ReviewedOperation>,
    approval: Option<ApprovalReason>,
    #[cfg(feature = "otel")] tool: Option<&crate::otel::Operation>,
) -> Result<(), SourceIssue> {
    if let Some(reason) = approval {
        let (scope, arguments) = environment.map_or_else(
            || (pipeline::target_scope(target), requested.clone()),
            |file| {
                (
                    file.target(target.identity.clone()),
                    json!({"source":file.authorization_operands(),"arguments":requested}),
                )
            },
        );
        if !approve(
            live,
            occurrence,
            &scope,
            &arguments,
            reason,
            #[cfg(feature = "otel")]
            tool,
        )
        .await
        .map_err(SourceIssue::Failed)?
        {
            return Err(SourceIssue::Denied("codeact_defer_unresolved"));
        }
    }
    if !live.response_guard()() {
        return Err(SourceIssue::Denied("codeact_control_revoked"));
    }
    if !pipeline::passive_grant(live, target) {
        return Err(SourceIssue::Denied("tool_permission_denied"));
    }
    Ok(())
}

#[expect(
    clippy::too_many_arguments,
    reason = "file preparation binds the exact reviewed call"
)]
#[expect(
    clippy::too_many_lines,
    reason = "source approval and exact program-read authority share one scope"
)]
async fn prepare_source(
    live: &LiveRun,
    target: &Target,
    occurrence: &TargetOccurrence,
    requested: Value,
    environment: Option<ReviewedOperation>,
    approval: Option<ApprovalReason>,
    limits: CodeActLimits,
    deadline: Instant,
    #[cfg(feature = "otel")] tool: Option<&crate::otel::Operation>,
) -> Result<(Source, Option<Value>), SourceIssue> {
    let failure = SourceIssue::Failed;
    approve_source(
        live,
        target,
        occurrence,
        &requested,
        environment.as_ref(),
        approval,
        #[cfg(feature = "otel")]
        tool,
    )
    .await?;
    let (source, file_evidence) = if let Some(mut environment) = environment {
        let Ok(args) = serde_json::from_value::<ProgramArgs>(requested) else {
            return Err(SourceIssue::Correct);
        };
        if args.path.is_empty() {
            return Err(SourceIssue::Correct);
        }
        let input_bytes = compact_bytes(
            &args.inputs,
            limits.argument_bytes.min(limits.traffic_bytes),
        )
        .ok_or_else(|| failure(fault("codeact_json_limit")))?;
        let file_cancel = live.cancellation.child_token();
        tokio::select! {
            biased;
            () = revoked(live.desktop_revocation()) => return Err(failure(fault("codeact_control_revoked"))),
            result = pipeline::ready_environment(live, &mut environment) => result.map_err(failure)?,
        }
        if !live.response_guard()() {
            return Err(failure(fault("codeact_control_revoked")));
        }
        let file_scope = environment.target(target.identity.clone());
        let authorize = live.authority.clone();
        let identity = live.identity.clone();
        let grant_current = pipeline::grant_guard(live, target, None);
        let check = move || {
            grant_current()
                && ["environment.file.stat", "environment.file.read"]
                    .into_iter()
                    .all(|method| {
                        authorize(
                            &identity,
                            RunUse::Effect {
                                target: &file_scope,
                                method,
                                execution: None,
                            },
                        )
                    })
        };
        let evidence = json!({
            "source_alias": environment.evidence.roles[0].alias,
            "path": environment.evidence.roles[0].path,
            "authority": environment.evidence,
        });
        let read = environment.read_program(
            limits.source_bytes,
            pipeline::new_operation(),
            file_cancel.clone(),
            check,
        );
        let bytes = tokio::select! {
            biased;
            error = interrupted(&file_cancel, Some(deadline)) => Err(error),
            () = revoked(live.desktop_revocation()) => Err(fault("codeact_control_revoked")),
            result = read => result.map_err(|error| error.safe()),
        };
        file_cancel.cancel();
        let bytes = bytes.map_err(failure)?;
        let code =
            std::str::from_utf8(&bytes).map_err(|_| failure(fault("codeact_source_utf8")))?;
        (
            Source {
                code: code.into(),
                inputs: args.inputs,
                restart: false,
                allow_output: args.allow_final_output,
                deadline,
                input_bytes,
            },
            Some(evidence),
        )
    } else {
        let Ok(args) = serde_json::from_value::<InlineArgs>(requested) else {
            return Err(SourceIssue::Correct);
        };
        (
            Source {
                code: args.code,
                inputs: Value::Null,
                restart: args.restart,
                allow_output: args.allow_final_output,
                deadline,
                input_bytes: 0,
            },
            None,
        )
    };
    Ok((source, file_evidence))
}

struct CatalogHold(Arc<crate::tools::ThreadOrdering>, CatalogDependency);
impl Drop for CatalogHold {
    fn drop(&mut self) {
        self.0.remove_catalog_dependency(&self.1);
    }
}

struct InlineClaim {
    bound: Arc<Bound>,
    active: bool,
}
impl InlineClaim {
    fn take(bound: &Arc<Bound>) -> Result<Self, SafeFailure> {
        let mut slot = bound.inline.lock().expect("CodeAct session");
        let Inline::Idle(session) = &mut *slot else {
            return Err(fault("codeact_busy"));
        };
        *slot = Inline::Running(session.take());
        Ok(Self {
            bound: bound.clone(),
            active: true,
        })
    }

    fn start(
        &self,
    ) -> Result<Option<Arc<dyn crate::capability::codeact::CodeActSession>>, SafeFailure> {
        let mut slot = self.bound.inline.lock().expect("CodeAct session");
        match &mut *slot {
            Inline::Running(session) => Ok(session.take()),
            _ => Err(closed()),
        }
    }

    fn retain(&mut self, session: Arc<dyn crate::capability::codeact::CodeActSession>) -> bool {
        let mut slot = self.bound.inline.lock().expect("CodeAct session");
        if !matches!(*slot, Inline::Running(_)) {
            return false;
        }
        self.active = false;
        *slot = Inline::Idle(Some(session));
        true
    }
}
impl Drop for InlineClaim {
    fn drop(&mut self) {
        if !self.active {
            return;
        }
        let mut slot = self.bound.inline.lock().expect("CodeAct session");
        if let Inline::Running(session) = &mut *slot {
            *slot = Inline::Idle(session.take());
        }
    }
}

fn ledger(entries: impl IntoIterator<Item = impl Serialize>) -> Vec<Content> {
    let entries: Vec<_> = entries.into_iter().collect();
    if entries.is_empty() {
        Vec::new()
    } else {
        vec![Content::Structured {
            role: "codeact_started".into(),
            value: json!(entries),
        }]
    }
}

async fn execute(
    claim: Option<InlineClaim>,
    source: Source,
    scope: Arc<Invocation>,
    output: FinalOutput,
    hold: Option<CatalogHold>,
) -> EffectEvidence {
    let key = scope.parent.call.clone();
    let (stopping, mut stop) = oneshot::channel();
    let owner = scope.clone();
    let task = tokio::spawn(async move {
        let _hold = hold;
        let watch_done = CancellationToken::new();
        let _watch_done = watch_done.clone().drop_guard();
        if let Some(revocation) = owner.revoked.clone() {
            let owner = owner.clone();
            tokio::spawn(async move {
                tokio::select! {
                    biased;
                    () = watch_done.cancelled() => (),
                    () = revocation.cancelled() => {
                        owner.seal();
                        owner.cancel.cancel();
                        owner.sandbox.cancel();
                    }
                }
            });
        }
        let result = evaluate(claim, source, &owner, output, stopping).await;
        owner.seal();
        result
    });
    let mut task = std::pin::pin!(task);
    let result = tokio::select! {
        biased;
        result = &mut task => result.ok(),
        _ = &mut stop => tokio::time::timeout(CLEANUP, &mut task).await.ok().and_then(Result::ok),
    };
    let (effects, ledger) = {
        let state = scope.state.lock().expect("CodeAct admission");
        let ledger = ledger(state.started.values());
        (state.effects, ledger)
    };
    let (disposition, outcome, mut evaluation) = match (result, effects) {
        #[cfg(feature = "realtime")]
        (Some(_), CallbackEffects::InputFrozen) => (
            EffectDisposition::UnknownEffect,
            CallDisposition::Failed(crate::environment::input_frozen_failure()),
            Evaluation::default(),
        ),
        (Some(Ok(evaluation)), CallbackEffects::Settled) => (
            terminal(TerminalEffectOutcome::Succeeded),
            CallDisposition::Returned,
            evaluation,
        ),
        (Some(Err(error)), CallbackEffects::Settled) => (
            terminal(TerminalEffectOutcome::Failed),
            CallDisposition::Failed(error),
            Evaluation::default(),
        ),
        _ => {
            scope.unknown();
            if ledger.is_empty() {
                return EffectEvidence::operation(EffectDisposition::UnknownEffect);
            }
            let mut error = fault("codeact_callback_unknown_effect");
            error.effect = Some(EffectDisposition::UnknownEffect);
            (
                EffectDisposition::UnknownEffect,
                CallDisposition::Failed(error),
                Evaluation::default(),
            )
        }
    };
    evaluation.content.extend(ledger);
    EffectEvidence {
        disposition,
        reply: Some(Arc::new(CallReply::Return(ToolReturnPart {
            call: key,
            disposition: outcome,
            content: evaluation.content,
            annotations: evaluation.annotations,
        }))),
    }
}

async fn evaluate(
    mut claim: Option<InlineClaim>,
    source: Source,
    scope: &Arc<Invocation>,
    final_output: FinalOutput,
    stopping: oneshot::Sender<()>,
) -> Result<Evaluation, SafeFailure> {
    let mut stopping = Some(stopping);
    if !scope.current() {
        return Err(closed());
    }
    let mut session = claim
        .as_ref()
        .map(InlineClaim::start)
        .transpose()?
        .flatten();
    if source.restart
        && let Some(old) = session.take()
    {
        let mut close = std::pin::pin!(old.close());
        tokio::select! {
            () = &mut close => (),
            error = interrupted(&scope.cancel, Some(scope.deadline)) => {
                scope.seal();
                drop(stopping.take());
                close.await;
                return Err(error);
            }
        }
    }
    let session = match session {
        Some(session) => session,
        None if scope.current() => scope
            .bound
            .runtime
            .open(scope.bound.limits)
            .map_err(CodeActFault::safe)?,
        None => return Err(closed()),
    };
    let evaluated = evaluate_source(&*session, source, scope).await;
    scope.seal();
    let submitted = scope
        .state
        .lock()
        .expect("CodeAct admission")
        .final_output
        .is_some();
    if evaluated.is_err() && !submitted {
        scope.cancel.cancel();
    }
    scope.sandbox.cancel();
    // The supervisor keeps ownership of all joins even after the foreground wait reports an
    // unresolved effect. Neither a timeout nor dropping the VM future is teardown.
    drop(stopping.take());
    scope.drain().await;
    let (result, selection) = {
        let mut state = scope.state.lock().expect("CodeAct admission");
        if state.effects == CallbackEffects::Unknown {
            (Err(fault("codeact_callback_unknown_effect")), None)
        } else if state.exhausted {
            (Err(limit()), None)
        } else if !(scope.authorize)() {
            (Err(closed()), None)
        } else if let Some(candidate) = state.final_output.take() {
            (Ok(Evaluation::default()), Some(candidate))
        } else {
            let printed = std::mem::take(&mut state.printed);
            let supplements = std::mem::take(&mut state.supplements);
            let result = evaluated.and_then(|value| {
                let mut content = Vec::new();
                if !printed.is_empty() {
                    content.push(Content::Text(printed));
                }
                content.push(Content::Structured {
                    role: "codeact".into(),
                    value,
                });
                let annotations = append_supplements(&mut content, supplements.into_values());
                let unadorned = content.len();
                content.extend(ledger(state.started.values()));
                compact_content_bytes(&content, scope.bound.limits.output_bytes)
                    .ok_or_else(|| fault("codeact_json_limit"))?;
                content.truncate(unadorned);
                Ok(Evaluation {
                    content,
                    annotations,
                })
            });
            (result, None)
        }
    };
    let keep = result.is_ok()
        && selection.is_none()
        && claim
            .as_mut()
            .is_some_and(|claim| claim.retain(session.clone()));
    if !keep {
        session.close().await;
    }
    if let Some(selection) = selection {
        *final_output.lock().expect("CodeAct final output") = Some(Arc::new(selection));
    }
    result
}

fn append_supplements(
    content: &mut Vec<Content>,
    supplements: impl Iterator<Item = Supplement>,
) -> BTreeMap<String, Value> {
    // Number images, not content parts: object capture may insert text metadata.
    let mut image = 0;
    let mut protected = BTreeMap::new();
    for supplement in supplements {
        for part in supplement.content {
            if matches!(part, Content::Image { .. }) {
                if let Some(geometry) = supplement.geometry {
                    protected.insert(image, geometry);
                }
                image += 1;
            }
            content.push(part);
        }
    }
    if protected.is_empty() {
        BTreeMap::new()
    } else {
        BTreeMap::from([(GEOMETRY_ANNOTATION.into(), json!(protected))])
    }
}

async fn evaluate_source(
    session: &dyn CodeActSession,
    source: Source,
    scope: &Arc<Invocation>,
) -> Result<Value, SafeFailure> {
    if !scope.current() {
        return Err(closed());
    }
    // Keep the session in the supervisor so even a Host runtime panic does not bypass close.
    let evaluation = AssertUnwindSafe(async {
        session
            .evaluate(CodeActRequest {
                source: source.code,
                inputs: source.inputs,
                limits: scope.bound.limits,
                deadline: scope.deadline,
                cancellation: scope.sandbox.clone(),
                callbacks: CodeActCallbacks(scope.clone()),
            })
            .await
    })
    .catch_unwind();
    tokio::select! {
        biased;
        error = interrupted(&scope.sandbox, Some(scope.deadline)) => Err(error),
        result = evaluation => if let Ok(result) = result {
            result.map_err(CodeActFault::safe)
        } else {
            scope.unknown();
            Err(fault("codeact_runtime_panic"))
        },
    }
}

async fn revoked(token: Option<CancellationToken>) {
    if let Some(token) = token {
        token.cancelled().await;
    } else {
        std::future::pending::<()>().await;
    }
}

fn limit() -> SafeFailure {
    fault("codeact_limit")
}
fn closed() -> SafeFailure {
    fault("codeact_closed")
}
fn terminal(outcome: TerminalEffectOutcome) -> EffectDisposition {
    EffectDisposition::Terminal { outcome }
}
