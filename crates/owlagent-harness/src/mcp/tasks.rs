use std::{
    collections::BTreeMap,
    sync::Arc,
    time::{Duration, Instant},
};

use futures_util::StreamExt;
use owlagent_core::BoxFuture;
use owlagent_core::{
    CallDisposition, CallKey, CallReply, Content, EffectDisposition, ErrorKind, ExecutionId,
    OperationId, SafeFailure, TerminalEffectOutcome, ToolReturnPart,
};
use owlagent_model::CancellationToken;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use time::{OffsetDateTime, format_description::well_known::Rfc3339};
use tokio::sync::watch;

use crate::{
    failure,
    run::{RunIdentity, RunLimits},
    schema::fingerprint,
    tools::{AdmissionKey, AdmissionRequest, EffectEvidence, ExecutionLease},
    web::Untrusted,
};

use super::{
    McpAppToolCapture, McpHost, McpIdentity, McpLimits, McpUse, Server, bounded_id, complete,
    denied,
    elicitation::{self, Answer, AnswerKind, InteractionScope, Offered},
    limited, unavailable,
    wire::{Fault, Frames, subscription_frame},
};

const STORE_TIMEOUT: Duration = Duration::from_secs(2);

#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct TaskAssociation {
    pub admission: AdmissionKey,
    pub execution: Option<ExecutionId>,
    pub operation: OperationId,
}

#[derive(Clone, Copy, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskStatus {
    Working,
    InputRequired,
    Completed,
    Failed,
    Cancelled,
}

/// Stored inside the original execution record. No connection, requestState, responses to
/// elicitation, headers or raw provider body belongs in this snapshot.
#[derive(Clone, Serialize, Deserialize)]
pub struct TaskRecord {
    pub binding: McpIdentity,
    pub tool: String,
    pub schema: String,
    pub task_id: String,
    pub deadline: OffsetDateTime,
    pub created_at: OffsetDateTime,
    pub last_updated_at: OffsetDateTime,
    pub ttl_ms: Option<u64>,
    pub poll_interval_ms: Option<u64>,
    pub status: TaskStatus,
    cancellation: Option<Delivery>,
    inputs: BTreeMap<String, InputRecord>,
    observation: Option<String>,
}

#[derive(Clone, Serialize, Deserialize)]
struct InputRecord {
    request: String,
    outstanding: bool,
    delivery: Option<Delivery>,
}

#[derive(Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Delivery {
    Sent,
    Acknowledged,
    Uncertain,
    Expired,
}

pub enum TaskSettlement {
    Completed {
        is_error: bool,
        evidence: EffectEvidence,
    },
    Failed {
        rpc_code: i64,
        evidence: EffectEvidence,
    },
    Cancelled(EffectEvidence),
    SupervisionLost(EffectEvidence),
}

impl TaskSettlement {
    #[must_use]
    pub fn evidence(&self) -> &EffectEvidence {
        match self {
            Self::Completed { evidence, .. }
            | Self::Failed { evidence, .. }
            | Self::Cancelled(evidence)
            | Self::SupervisionLost(evidence) => evidence,
        }
    }
}

pub trait McpSupervision: Send + Sync {
    /// Write durably under the exact lease. Compare the original association and reject stale
    /// writes atomically with lease validation. `Ok` acknowledges recoverable ownership.
    fn save<'a>(
        &'a self,
        association: &'a TaskAssociation,
        lease: &'a ExecutionLease,
        snapshot: &'a TaskRecord,
    ) -> BoxFuture<'a, Result<(), SafeFailure>>;
    /// Read the pending snapshot from the same execution record under its current lease.
    fn load<'a>(
        &'a self,
        association: &'a TaskAssociation,
        lease: &'a ExecutionLease,
    ) -> BoxFuture<'a, Result<Option<TaskRecord>, SafeFailure>>;
    /// Stage the terminal observation in the same execution record under its current lease.
    /// The runtime must not expose a ready result until the owned scope records its effect and
    /// settles cleanup and ordering. A replacement owner applies the same fences before publishing.
    /// `SupervisionLost` is externally lost and retains the unresolved effect and ordering barrier.
    fn settle<'a>(
        &'a self,
        association: &'a TaskAssociation,
        lease: &'a ExecutionLease,
        result: &'a TaskSettlement,
    ) -> BoxFuture<'a, Result<(), SafeFailure>>;
}

struct Snapshot {
    id: String,
    status: TaskStatus,
    created: OffsetDateTime,
    updated: OffsetDateTime,
    ttl: Option<u64>,
    interval: Option<u64>,
    input: Map<String, Value>,
    terminal: Option<Terminal>,
}

enum Terminal {
    Complete(ToolCompletion),
    Failed(i64),
    Cancelled,
}

impl Snapshot {
    fn read(value: &Value, detailed: bool) -> Option<Self> {
        let id = value["taskId"].as_str().filter(|id| bounded_id(id))?.into();
        let status = serde_json::from_value(value["status"].clone()).ok()?;
        let created = OffsetDateTime::parse(value["createdAt"].as_str()?, &Rfc3339).ok()?;
        let updated = OffsetDateTime::parse(value["lastUpdatedAt"].as_str()?, &Rfc3339).ok()?;
        if updated < created {
            return None;
        }
        let ttl = match value.get("ttlMs")? {
            Value::Null => None,
            ttl => Some(ttl.as_u64()?),
        };
        let interval = value
            .get("pollIntervalMs")
            .map(Value::as_u64)
            .map_or(Some(None), |n| n.map(Some))?;
        let mut input = Map::new();
        let mut terminal = None;
        if detailed {
            match status {
                TaskStatus::Working => (),
                TaskStatus::InputRequired => {
                    input.clone_from(
                        value["inputRequests"].as_object().filter(|map| {
                            map.len() <= 16 && map.keys().all(|key| bounded_id(key))
                        })?,
                    );
                }
                TaskStatus::Completed => {
                    terminal = Some(Terminal::Complete(ToolCompletion::read(
                        value["result"].clone(),
                    )?));
                }
                TaskStatus::Failed => {
                    if !value["error"]["message"].is_string() {
                        return None;
                    }
                    terminal = Some(Terminal::Failed(value["error"]["code"].as_i64()?));
                }
                TaskStatus::Cancelled => terminal = Some(Terminal::Cancelled),
            }
        }
        Some(Self {
            id,
            status,
            created,
            updated,
            ttl,
            interval,
            input,
            terminal,
        })
    }

    fn fingerprint(&self) -> String {
        let terminal = match &self.terminal {
            Some(Terminal::Complete(value)) => value.value.clone(),
            Some(Terminal::Failed(code)) => json!(code),
            _ => Value::Null,
        };
        fingerprint(&json!([
            self.status,
            self.ttl,
            self.interval,
            self.input,
            terminal
        ]))
    }
}

impl TaskRecord {
    fn valid_before(&self) -> OffsetDateTime {
        self.ttl_ms
            .and_then(|ms| i64::try_from(ms).ok())
            .and_then(|ms| {
                self.created_at
                    .checked_add(time::Duration::milliseconds(ms))
            })
            .map_or(self.deadline, |ttl| ttl.min(self.deadline))
    }

    // Only this reducer changes the observed task state, whether the frame arrived via SSE or poll.
    fn reduce(&mut self, snapshot: Snapshot, now: OffsetDateTime) -> Reduction {
        if snapshot.id != self.task_id
            || snapshot.created != self.created_at
            || snapshot.updated < self.last_updated_at
        {
            return Reduction::Rejected;
        }
        let digest = snapshot.fingerprint();
        if let Some(before) = &self.observation {
            if snapshot.updated == self.last_updated_at && *before != digest {
                return Reduction::Rejected;
            }
            if matches!(
                self.status,
                TaskStatus::Completed | TaskStatus::Failed | TaskStatus::Cancelled
            ) && *before != digest
            {
                return Reduction::Rejected;
            }
        } else if snapshot.updated == self.last_updated_at && snapshot.status != self.status {
            return Reduction::Rejected;
        }
        let known_inputs = &self.inputs;
        if snapshot.input.iter().any(|(key, request)| {
            known_inputs
                .get(key)
                .is_some_and(|prior| !prior.outstanding || prior.request != fingerprint(request))
        }) || known_inputs.len()
            + snapshot
                .input
                .keys()
                .filter(|key| !known_inputs.contains_key(*key))
                .count()
            > 256
        {
            return Reduction::Rejected;
        }
        let advertised_expiry = snapshot.ttl.and_then(|ms| {
            self.created_at
                .checked_add(time::Duration::milliseconds(i64::try_from(ms).ok()?))
        });
        if now >= self.valid_before() || advertised_expiry.is_some_and(|expiry| now >= expiry) {
            return Reduction::Lost;
        }
        for (key, record) in &mut self.inputs {
            record.outstanding = snapshot.input.contains_key(key);
        }
        for (key, request) in &snapshot.input {
            self.inputs
                .entry(key.clone())
                .or_insert_with(|| InputRecord {
                    request: fingerprint(request),
                    outstanding: true,
                    delivery: None,
                });
        }
        let changed =
            self.observation.as_ref() != Some(&digest) || self.last_updated_at != snapshot.updated;
        self.status = snapshot.status;
        self.last_updated_at = snapshot.updated;
        self.ttl_ms = snapshot.ttl;
        self.poll_interval_ms = snapshot.interval;
        self.observation = Some(digest);
        if let Some(terminal) = snapshot.terminal {
            return Reduction::Terminal(terminal);
        }
        let pending = snapshot
            .input
            .into_iter()
            .filter(|(key, _)| self.inputs[key].delivery.is_none())
            .collect();
        Reduction::Pending { changed, pending }
    }
}

enum Reduction {
    Rejected,
    Lost,
    Pending {
        changed: bool,
        pending: Map<String, Value>,
    },
    Terminal(Terminal),
}

struct Observer<'a> {
    server: &'a Server,
    lease: Arc<ExecutionLease>,
    association: TaskAssociation,
    record: TaskRecord,
    journal: Option<&'a dyn McpSupervision>,
    call: CallKey,
    grant: &'a (dyn Fn() -> bool + Send + Sync),
    max_result: usize,
    disclosure: &'a (dyn Fn(&Value) -> bool + Send + Sync),
    app: Option<AppCompletion<'a>>,
    release: Option<watch::Sender<bool>>,
}

impl Observer<'_> {
    fn current(&self) -> bool {
        self.lease.is_current()
            && tokio::time::Instant::now().into_std() < self.until()
            && (self.grant)()
            && self.server.allows(McpUse::Supervise {
                tool: &self.record.tool,
                operation: &self.association.operation,
            })
    }

    fn scope(&self) -> InteractionScope {
        InteractionScope {
            binding: self.record.binding.clone(),
            operation: self.association.operation.clone(),
            task: Some(self.record.task_id.clone()),
            round: None,
            deadline: self.record.valid_before(),
            lease: self.lease.clone(),
        }
    }

    fn until(&self) -> Instant {
        let deadline = to_instant(self.record.valid_before());
        self.lease
            .deadline()
            .map_or(deadline, |owner| deadline.min(owner))
    }

    async fn save(&self) -> bool {
        if !self.lease.is_current() {
            return false;
        }
        if let Some(journal) = self.journal {
            let saved = tokio::time::timeout_at(
                limited(Some(self.until()), STORE_TIMEOUT).into(),
                journal.save(&self.association, &self.lease, &self.record),
            )
            .await
            .is_ok_and(|result| result.is_ok());
            if saved && let Some(release) = &self.release {
                release.send_replace(true);
            }
            saved
        } else {
            true
        }
    }

    async fn run(mut self) -> EffectEvidence {
        let result = self.observe().await;
        if let Some(host) = self.server.host.interactions() {
            elicitation::clear(host, &self.scope()).await;
        }
        if let Some(journal) = self.journal
            && self.lease.is_current()
        {
            let _ = tokio::time::timeout(
                STORE_TIMEOUT,
                journal.settle(&self.association, &self.lease, &result),
            )
            .await;
        }
        result.evidence().clone()
    }

    #[expect(
        clippy::too_many_lines,
        reason = "keep task RPCs, subscription and interaction state in one loop"
    )]
    async fn observe(&mut self) -> TaskSettlement {
        if !self.current() {
            return self.lost();
        }
        // First persist the handle. On a storage outage the current owner still observes it;
        // no receipt is safe and no task mutation may be sent before its intent is acknowledged.
        self.save().await;
        let cancel = self.lease.cancellation().clone();
        let io = CancellationToken::new();
        let mut subscribe = Some(Box::pin(Self::subscribe(
            self.server,
            self.record.task_id.clone(),
            self.io_deadline(),
        )));
        let mut subscription = None;
        let mut poll = None;
        let mut cancelling = None;
        let mut updating = None;
        let mut publish = None;
        let mut poll_at = tokio::time::Instant::now();
        let mut cancel_at = poll_at;
        let mut answer_at = poll_at;
        let mut pending = Map::new();
        let mut offered = None;
        let mut sent_scope = None;
        let mut acknowledged = false;
        let mut needs_initial_sync = true;
        let mut republish = false;
        loop {
            if !self.current() {
                return self.lost();
            }
            let until = self.until();
            if republish {
                let scope = self.scope();
                offered = None;
                publish = Some(Box::pin(Self::offer(
                    self.server,
                    scope.clone(),
                    pending.clone(),
                    limited(Some(until), STORE_TIMEOUT),
                )));
                sent_scope = Some(scope);
                republish = false;
            }
            let wake = tokio::select! {
                biased;
                () = tokio::time::sleep_until(until.into()) => return self.lost(),
                () = async { cancel.cancelled().await; tokio::time::sleep_until(cancel_at).await; },
                    if self.record.cancellation.is_none() => Wake::Cancel,
                ack = await_in_flight(&mut cancelling), if cancelling.is_some() => Wake::Cancelled(ack),
                // Run the update's authorization fence before publishing the replacement sidecar.
                ack = await_in_flight(&mut updating), if updating.is_some() => Wake::Updated(ack),
                result = await_in_flight(&mut publish), if publish.is_some() => Wake::Published(result),
                result = await_in_flight(&mut poll), if poll.is_some() => Wake::Polled(result),
                () = tokio::time::sleep_until(poll_at), if poll.is_none() => Wake::Poll,
                frames = await_in_flight(&mut subscribe), if subscribe.is_some() => Wake::Subscribed(frames),
                frame = next_frame(&mut subscription), if subscription.is_some() => Wake::Frame(frame),
                answers = async {
                    tokio::time::sleep_until(answer_at).await;
                    ask(self.server, sent_scope.as_ref(), offered.as_ref()).await
                }, if offered.is_some() && updating.is_none() => Wake::Answers(answers),
            };
            let polled = matches!(&wake, Wake::Polled(_));
            let snapshot = match wake {
                Wake::Cancel => {
                    self.record.cancellation = Some(Delivery::Sent);
                    if !self.save().await {
                        // Only this owner knows the RPC has not been attempted. A replacement
                        // must not resend a tentative marker recovered after a lost save ACK.
                        self.record.cancellation = None;
                        cancel_at = tokio::time::Instant::now() + Duration::from_millis(50);
                    } else if self.current() {
                        cancelling = Some(Box::pin(self.server.rpc(
                            "tasks/cancel",
                            json!({"taskId":self.record.task_id}),
                            true,
                            self.io_deadline(),
                            &io,
                        )));
                    }
                    None
                }
                Wake::Cancelled(result) => {
                    cancelling = None;
                    if matches!(result, Err(Fault::AddressDenied { .. })) {
                        return self.address_denied();
                    }
                    self.record.cancellation = Some(ack(&result));
                    self.save().await;
                    None
                }
                Wake::Updated(result) => {
                    updating = None;
                    if matches!(result, Err(Fault::AddressDenied { .. })) {
                        return self.address_denied();
                    }
                    if let Ok(Some((keys, delivery))) = result {
                        for key in keys {
                            self.record.inputs.get_mut(&key).expect("sent key").delivery =
                                Some(delivery);
                        }
                        self.save().await;
                    }
                    None
                }
                Wake::Subscribed(frames) => {
                    subscribe = None;
                    subscription = match frames {
                        Ok(frames) => frames,
                        Err(_) => return self.address_denied(),
                    };
                    None
                }
                Wake::Published(result) => {
                    publish = None;
                    offered = result;
                    None
                }
                Wake::Poll => {
                    poll = Some(Box::pin(self.server.rpc(
                        "tasks/get",
                        json!({"taskId":self.record.task_id}),
                        true,
                        self.io_deadline(),
                        &io,
                    )));
                    None
                }
                Wake::Polled(result) => {
                    poll = None;
                    poll_at = self.next_poll();
                    match result {
                        Ok(value) if complete(&value) => Snapshot::read(&value, true),
                        Err(Fault::AddressDenied { .. }) => return self.address_denied(),
                        Err(Fault::Rpc(-32602 | -32021)) => return self.lost(),
                        _ => None,
                    }
                }
                Wake::Frame(Some(Err(Fault::AddressDenied { .. }))) => {
                    return self.address_denied();
                }
                Wake::Frame(frame) => match frame.and_then(Result::ok).and_then(|value| {
                    subscription_frame(&value, &self.record.task_id, &mut acknowledged).ok()
                }) {
                    Some(Some(snapshot)) => Snapshot::read(&snapshot, true),
                    Some(None) => None,
                    None => {
                        subscription = None;
                        poll_at = tokio::time::Instant::now();
                        None
                    }
                },
                Wake::Answers(answers) => {
                    if let (Some(offer), Some(scope), Ok(answers)) =
                        (offered.take(), sent_scope.as_ref(), answers)
                    {
                        match self.prepare_answers(&offer, scope, &answers).await {
                            PreparedAnswers::Recorded(responses) => {
                                if !responses.is_empty() {
                                    updating = Some(Box::pin(Self::send_update(
                                        self.server,
                                        offer,
                                        scope.clone(),
                                        answers,
                                        responses,
                                        self.io_deadline(),
                                        &io,
                                    )));
                                }
                                pending.retain(|key, _| self.record.inputs[key].delivery.is_none());
                                republish = true;
                            }
                            PreparedAnswers::Ignored => (),
                            PreparedAnswers::Retry => {
                                offered = Some(offer);
                                answer_at = tokio::time::Instant::now() + self.interval();
                            }
                        }
                    }
                    None
                }
            };
            let Some(snapshot) = snapshot else {
                continue;
            };
            match self.record.reduce(snapshot, OffsetDateTime::now_utc()) {
                Reduction::Rejected => (),
                Reduction::Lost => return self.lost(),
                Reduction::Terminal(terminal) => return self.terminal(terminal),
                Reduction::Pending {
                    changed,
                    pending: next,
                } => {
                    if polled {
                        poll_at = self.next_poll();
                    } else if changed {
                        // A subscription can tighten the schedule but cannot postpone the poll.
                        poll_at = poll_at.min(self.next_poll());
                    }
                    if changed {
                        self.save().await;
                    }
                    if needs_initial_sync
                        || next != pending
                        || changed && !next.is_empty() && offered.is_none() && publish.is_none()
                    {
                        needs_initial_sync = false;
                        pending = next;
                        republish = true;
                    }
                }
            }
        }
    }

    fn io_deadline(&self) -> Instant {
        limited(
            Some(self.until()),
            self.server.client.limits.request_timeout,
        )
    }
    fn interval(&self) -> Duration {
        Duration::from_millis(
            self.record
                .poll_interval_ms
                .unwrap_or(1000)
                .clamp(50, 3_600_000),
        )
    }

    fn next_poll(&self) -> tokio::time::Instant {
        let now = tokio::time::Instant::now();
        let remaining = self.until().saturating_duration_since(now.into_std());
        now + self
            .interval()
            .min((remaining / 2).max(Duration::from_millis(50)))
    }

    async fn subscribe(
        server: &Server,
        task_id: String,
        deadline: Instant,
    ) -> Result<Option<Frames>, Fault> {
        let request = server.client.message(
            "subscriptions/listen",
            json!({"notifications":{"taskIds":[task_id]}}),
            server.caps(true),
        );
        let id = request.id;
        let frames =
            match tokio::time::timeout_at(deadline.into(), server.client.open(request)).await {
                Ok(Ok(frames)) => frames,
                Ok(Err(error @ Fault::AddressDenied { .. })) => return Err(error),
                _ => return Ok(None),
            };
        let frames = frames.filter_map(move |frame| async move {
            // Stdio multiplexes streams. Route notifications only to the original subscription ID.
            let belongs = |frame: &Value| {
                frame["params"]["_meta"]["io.modelcontextprotocol/subscriptionId"].as_u64()
                    == Some(id)
                    || frame["id"].as_u64() == Some(id)
            };
            match frame {
                Ok(frame) if !belongs(&frame) => None,
                frame => Some(frame),
            }
        });
        Ok(Some(Box::pin(frames)))
    }

    async fn offer(
        server: &Server,
        scope: InteractionScope,
        pending: Map<String, Value>,
        deadline: Instant,
    ) -> Option<Offered> {
        let host = server.host.interactions()?;
        if !scope.lease.is_current() {
            return None;
        }
        let offered = if pending.is_empty() {
            None
        } else {
            Offered::new(server, host, &scope, &pending).ok()
        };
        let prompts = offered
            .as_ref()
            .map_or(&[][..], |offer| offer.prompts.as_slice());
        tokio::time::timeout_at(deadline.into(), host.replace(&scope, prompts))
            .await
            .ok()?
            .ok()?;
        offered
    }

    async fn prepare_answers(
        &mut self,
        offered: &Offered,
        scope: &InteractionScope,
        answers: &[Answer],
    ) -> PreparedAnswers {
        let Some(host) = self.server.host.interactions() else {
            return PreparedAnswers::Ignored;
        };
        if answers.is_empty() || answers.len() > offered.prompts.len() || !self.current() {
            return PreparedAnswers::Ignored;
        }
        let mut responses = Map::new();
        let mut expired = Vec::new();
        for answer in answers {
            if !self
                .record
                .inputs
                .get(&answer.key)
                .is_some_and(|item| item.outstanding && item.delivery.is_none())
            {
                continue;
            }
            if matches!(answer.response, AnswerKind::Expired) {
                if host.answer_is_current(scope, answer) {
                    expired.push(answer.key.clone());
                }
            } else if let Some(value) = offered.answer(host, scope, answer)
                && responses.insert(answer.key.clone(), value).is_some()
            {
                return PreparedAnswers::Ignored;
            }
        }
        if responses.is_empty() && expired.is_empty() {
            return PreparedAnswers::Ignored;
        }
        for key in &expired {
            self.record
                .inputs
                .get_mut(key)
                .expect("offered key")
                .delivery = Some(Delivery::Expired);
        }
        for key in responses.keys() {
            self.record
                .inputs
                .get_mut(key)
                .expect("offered key")
                .delivery = Some(Delivery::Sent);
        }
        if !self.save().await {
            for key in expired.iter().chain(responses.keys()) {
                self.record
                    .inputs
                    .get_mut(key)
                    .expect("offered key")
                    .delivery = None;
            }
            return PreparedAnswers::Retry;
        }
        PreparedAnswers::Recorded(responses)
    }

    async fn send_update(
        server: &Server,
        offered: Offered,
        scope: InteractionScope,
        answers: Vec<Answer>,
        responses: Map<String, Value>,
        deadline: Instant,
        io: &CancellationToken,
    ) -> Result<Option<(Vec<String>, Delivery)>, Fault> {
        let (Some(host), Some(task)) = (server.host.interactions(), scope.task.as_ref()) else {
            return Ok(None);
        };
        if !answers
            .iter()
            .filter(|answer| responses.contains_key(&answer.key))
            .all(|answer| offered.answer(host, &scope, answer).is_some())
        {
            return Ok(None);
        }
        let keys = responses.keys().cloned().collect();
        let result = server
            .rpc(
                "tasks/update",
                json!({"taskId":task,"inputResponses":responses}),
                true,
                deadline,
                io,
            )
            .await;
        if let Err(error @ Fault::AddressDenied { .. }) = result {
            return Err(error);
        }
        Ok(Some((keys, ack(&result))))
    }

    fn terminal(&self, terminal: Terminal) -> TaskSettlement {
        match terminal {
            Terminal::Complete(value) => TaskSettlement::Completed {
                is_error: value.is_error,
                evidence: value.project(
                    self.call.clone(),
                    &self.record.binding,
                    self.max_result,
                    self.disclosure,
                    self.app.filter(|_| self.current()),
                ),
            },
            Terminal::Failed(rpc_code) => TaskSettlement::Failed {
                rpc_code,
                evidence: failed(self.call.clone(), "mcp_task_failed", failed_effect()),
            },
            Terminal::Cancelled => TaskSettlement::Cancelled(failed(
                self.call.clone(),
                "mcp_task_cancelled",
                EffectDisposition::Terminal {
                    outcome: TerminalEffectOutcome::Cancelled,
                },
            )),
        }
    }

    fn address_denied(&self) -> TaskSettlement {
        TaskSettlement::SupervisionLost(failed(
            self.call.clone(),
            "address_denied",
            EffectDisposition::UnknownEffect,
        ))
    }

    fn lost(&self) -> TaskSettlement {
        TaskSettlement::SupervisionLost(failed(
            self.call.clone(),
            "mcp_supervision_lost",
            EffectDisposition::UnknownEffect,
        ))
    }
}

enum PreparedAnswers {
    Ignored,
    Retry,
    Recorded(Map<String, Value>),
}

enum Wake {
    Cancel,
    Cancelled(Result<Value, Fault>),
    Updated(Result<Option<(Vec<String>, Delivery)>, Fault>),
    Subscribed(Result<Option<Frames>, Fault>),
    Published(Option<Offered>),
    Poll,
    Polled(Result<Value, Fault>),
    Frame(Option<Result<Value, Fault>>),
    Answers(Result<Vec<Answer>, SafeFailure>),
}

async fn next_frame(frames: &mut Option<Frames>) -> Option<Result<Value, Fault>> {
    frames.as_mut()?.next().await
}
async fn await_in_flight<F: Future>(future: &mut Option<std::pin::Pin<Box<F>>>) -> F::Output {
    future.as_mut().expect("active future").await
}

async fn ask(
    server: &Server,
    scope: Option<&InteractionScope>,
    offered: Option<&Offered>,
) -> Result<Vec<Answer>, SafeFailure> {
    let keys = offered
        .ok_or_else(denied)?
        .prompts
        .iter()
        .map(|prompt| prompt.key.as_str())
        .collect::<Vec<_>>();
    server
        .host
        .interactions()
        .ok_or_else(denied)?
        .answers(scope.ok_or_else(denied)?, &keys)
        .await
}

fn ack(result: &Result<Value, Fault>) -> Delivery {
    if result.as_ref().is_ok_and(complete) {
        Delivery::Acknowledged
    } else {
        Delivery::Uncertain
    }
}

fn to_instant(deadline: OffsetDateTime) -> Instant {
    tokio::time::Instant::now().into_std()
        + Duration::try_from(deadline - OffsetDateTime::now_utc())
            .unwrap_or_default()
            .min(Duration::from_hours(1))
}

fn failed_effect() -> EffectDisposition {
    EffectDisposition::Terminal {
        outcome: TerminalEffectOutcome::Failed,
    }
}

pub(super) fn failed(call: CallKey, code: &str, effect: EffectDisposition) -> EffectEvidence {
    evidence(
        call,
        effect,
        Some(failure(
            ErrorKind::ToolOrExecution,
            code,
            "The MCP execution did not produce a successful result.",
        )),
        Vec::new(),
    )
}

fn evidence(
    call: CallKey,
    effect: EffectDisposition,
    error: Option<SafeFailure>,
    content: Vec<Content>,
) -> EffectEvidence {
    let disposition = error.map_or(CallDisposition::Returned, |mut error| {
        error.effect = Some(effect);
        CallDisposition::Failed(error)
    });
    EffectEvidence {
        disposition: effect,
        reply: Some(Arc::new(CallReply::Return(ToolReturnPart {
            call,
            disposition,
            content,
            annotations: BTreeMap::new(),
        }))),
    }
}

#[derive(Clone, Copy)]
struct AppCompletion<'a> {
    server: &'a Server,
    descriptor: &'a Value,
    arguments: &'a Value,
}

pub(super) struct ToolCompletion {
    pub(super) value: Value,
    pub(super) is_error: bool,
}

impl ToolCompletion {
    pub(super) fn read(value: Value) -> Option<Self> {
        let is_error = value.get("isError").map_or(Some(false), Value::as_bool)?;
        if !value["content"].as_array()?.iter().all(valid_content_block) {
            return None;
        }
        Some(Self { value, is_error })
    }

    fn project(
        self,
        call: CallKey,
        binding: &McpIdentity,
        cap: usize,
        permits: &dyn Fn(&Value) -> bool,
        app: Option<AppCompletion<'_>>,
    ) -> EffectEvidence {
        let effect = if self.is_error {
            failed_effect()
        } else {
            EffectDisposition::Terminal {
                outcome: TerminalEffectOutcome::Succeeded,
            }
        };
        if !permits(&self.value) || crate::json_size::compact_bytes(&self.value, cap).is_none() {
            return failed(call, "mcp_result_unavailable", effect);
        }
        let validation = if !self.is_error
            && let Some(AppCompletion {
                server,
                descriptor,
                arguments,
            }) = app
            && server.host.supports_mcp_apps()
            && let Some(resource_uri) = descriptor
                .pointer("/_meta/ui/resourceUri")
                .and_then(Value::as_str)
        {
            let validation = model_result(self.value.clone());
            if validation.is_ok() {
                server.host.on_app_tool_result(McpAppToolCapture {
                    run: &server.run,
                    binding,
                    call: &call,
                    resource_uri,
                    descriptor,
                    arguments,
                    result: &self.value,
                });
            }
            validation
        } else {
            model_result(self.value)
        };
        let Ok((result, mut media)) = validation else {
            return failed(call, "mcp_result_unavailable", effect);
        };
        let source = format!("mcp/{}", binding.source);
        let projected =
            serde_json::to_string(&Untrusted::new(source, result)).expect("JSON result");
        let error = self.is_error.then(|| {
            failure(
                ErrorKind::ToolOrExecution,
                "mcp_tool_error",
                "The MCP tool completed with isError.",
            )
        });
        media.insert(0, Content::Text(projected));
        evidence(call, effect, error, media)
    }
}

fn model_result(mut raw: Value) -> Result<(Value, Vec<Content>), ()> {
    use base64::Engine;
    use owlagent_core::{BytesValue, MediaSource};
    let mut media = Vec::new();
    let blocks = std::mem::take(raw["content"].as_array_mut().ok_or(())?);
    let mut content = Vec::with_capacity(blocks.len());
    for mut block in blocks {
        if !assistant_audience(&block) {
            continue;
        }
        if let Some(kind @ ("image" | "audio")) = block["type"].as_str() {
            let mime = block["mimeType"].as_str().ok_or(())?;
            let (category, subtype) = mime.split_once('/').ok_or(())?;
            if category != kind
                || subtype.is_empty()
                || mime.len() > 128
                || !subtype
                    .bytes()
                    .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, b'+' | b'-' | b'.'))
            {
                return Err(());
            }
            let data = base64::engine::general_purpose::STANDARD
                .decode(block["data"].as_str().ok_or(())?)
                .map_err(|_| ())?;
            if data.is_empty() {
                return Err(());
            }
            let source = MediaSource::Bytes(BytesValue::Inline(data.into()));
            content.push(json!({"type":kind,"mimeType":mime,"mediaIndex":media.len()}));
            media.push(if kind == "image" {
                Content::Image {
                    media_type: mime.into(),
                    source,
                    detail: None,
                }
            } else {
                Content::Audio {
                    media_type: mime.into(),
                    source,
                    format: None,
                    channels: None,
                }
            });
            continue;
        }
        let fields: &[&str] = match block["type"].as_str() {
            Some("text") => &["text"],
            Some("resource_link") => &["uri", "name", "title", "description", "mimeType"],
            Some("resource") => &[],
            _ => return Err(()),
        };
        let mut projected = take_strings(&mut block, fields);
        projected.insert("type".into(), block["type"].take());
        match projected["type"].as_str() {
            Some("resource") => {
                let resource =
                    take_strings(&mut block["resource"], &["uri", "mimeType", "text", "blob"]);
                projected.insert("resource".into(), Value::Object(resource));
            }
            Some("resource_link") if block["size"].is_u64() => {
                projected.insert("size".into(), block["size"].take());
            }
            _ => {}
        }
        content.push(Value::Object(projected));
    }
    let mut result =
        json!({"content":content, "isError":raw["isError"].as_bool().unwrap_or(false)});
    if let Some(structured) = raw
        .as_object_mut()
        .and_then(|raw| raw.remove("structuredContent"))
    {
        result["structuredContent"] = structured;
    }
    Ok((result, media))
}

fn take_strings(value: &mut Value, keys: &[&str]) -> Map<String, Value> {
    keys.iter()
        .filter_map(|&key| {
            let field = value.get_mut(key).filter(|field| field.is_string())?;
            Some((key.into(), field.take()))
        })
        .collect()
}

fn assistant_audience(block: &Value) -> bool {
    let Some(annotations) = block.get("annotations") else {
        return true;
    };
    let Some(annotations) = annotations.as_object() else {
        return false;
    };
    annotations.get("audience").is_none_or(|audience| {
        audience.as_array().is_some_and(|audience| {
            audience
                .iter()
                .all(|entry| matches!(entry.as_str(), Some("user" | "assistant")))
                && audience.iter().any(|entry| entry == "assistant")
        })
    })
}

fn valid_content_block(block: &Value) -> bool {
    match block["type"].as_str() {
        Some("text") => block["text"].is_string(),
        Some("image" | "audio") => block["data"].is_string() && block["mimeType"].is_string(),
        Some("resource_link") => block["uri"].is_string() && block["name"].is_string(),
        Some("resource") => {
            let resource = &block["resource"];
            resource["uri"].is_string()
                && (resource["text"].is_string() || resource["blob"].is_string())
        }
        _ => false,
    }
}

pub(crate) struct CallScope {
    pub association: TaskAssociation,
    pub lease: Arc<ExecutionLease>,
    pub journal: Option<Arc<dyn McpSupervision>>,
    pub release: Option<watch::Sender<bool>>,
}

impl super::catalog::Registration {
    #[expect(
        clippy::too_many_lines,
        reason = "the exact original call, MRTR and task handoff share one attempt boundary"
    )]
    pub(crate) async fn invoke(
        &self,
        scope: CallScope,
        call: CallKey,
        arguments: Value,
        grant: &(dyn Fn() -> bool + Send + Sync),
        permits: &(dyn Fn(&Value) -> bool + Send + Sync),
    ) -> EffectEvidence {
        let server = &self.server;
        let allowed =
            || scope.lease.is_current() && grant() && server.allows(McpUse::Call(&self.native));
        let supervise = || {
            server.allows(McpUse::Supervise {
                tool: &self.native,
                operation: &scope.association.operation,
            })
        };
        let app = self
            .app_descriptor
            .as_ref()
            .map(|descriptor| AppCompletion {
                server,
                descriptor,
                arguments: &arguments,
            });
        let offer_tasks = server.tasks && supervise() && self.policy.object_fields.is_empty();
        let end = limited(scope.lease.deadline(), server.client.limits.request_timeout);
        let deadline = OffsetDateTime::now_utc()
            + time::Duration::try_from(
                end.saturating_duration_since(tokio::time::Instant::now().into_std()),
            )
            .expect("bounded timeout");
        let Ok(headers) = self.headers.headers(&arguments) else {
            return failed(
                call,
                "mcp_invalid_request_headers",
                EffectDisposition::NotDispatched,
            );
        };
        let mut continuation: Option<(Option<Value>, elicitation::DirectAnswers)> = None;
        for round in 0..=server.client.limits.max_input_rounds {
            let stop = if round == 0 {
                EffectDisposition::NotDispatched
            } else {
                EffectDisposition::UnknownEffect
            };
            if !allowed()
                || scope.lease.cancellation().is_cancelled()
                || tokio::time::Instant::now().into_std() >= end
            {
                if let Some((_, answers)) = continuation.take()
                    && let Some(host) = server.host.interactions()
                {
                    answers.close(host).await;
                }
                return failed(call, "mcp_invocation_interrupted", stop);
            }
            let mut params = json!({"name":self.native, "arguments":arguments});
            let cleanup = if let Some((state, answers)) = continuation.take() {
                let Some(host) = server.host.interactions() else {
                    return failed(call, "mcp_invocation_interrupted", stop);
                };
                match answers.revalidate(host) {
                    Ok(inputs) => params["inputResponses"] = Value::Object(inputs),
                    Err(error) => {
                        answers.close(host).await;
                        return evidence(call, stop, Some(error), Vec::new());
                    }
                }
                if let Some(state) = state {
                    params["requestState"] = state;
                }
                Some((host, answers))
            } else {
                None
            };
            let mut request = server
                .client
                .message("tools/call", params, server.caps(offer_tasks));
            request.allow_redirects = round == 0
                && self.policy.read_only_redirects
                && self.policy.object_fields.is_empty()
                && !offer_tasks;
            request.headers = headers.clone();
            let reply = server
                .client
                .rpc(request, end, scope.lease.cancellation())
                .await;
            if let Some((host, answers)) = cleanup {
                answers.close(host).await;
            }
            let result = match reply {
                Ok(result) => result,
                Err(Fault::Refused) => return failed(call, "mcp_request_refused", stop),
                Err(Fault::AddressDenied { dispatched }) => {
                    return evidence(
                        call,
                        if dispatched {
                            EffectDisposition::UnknownEffect
                        } else {
                            stop
                        },
                        Some(super::address_denied()),
                        Vec::new(),
                    );
                }
                Err(Fault::Rpc(_)) => return failed(call, "mcp_rpc_error", failed_effect()),
                Err(_) => {
                    return failed(call, "mcp_effect_unknown", EffectDisposition::UnknownEffect);
                }
            };
            if server.client.legacy.is_some() {
                if result.get("resultType").is_some() {
                    return failed(call, "mcp_result_invalid", EffectDisposition::UnknownEffect);
                }
                let Some(result) = ToolCompletion::read(result) else {
                    return failed(call, "mcp_result_invalid", EffectDisposition::UnknownEffect);
                };
                return result.project(
                    call,
                    &server.identity,
                    self.max_result,
                    permits,
                    app.filter(|_| allowed()),
                );
            }
            match result["resultType"].as_str() {
                Some("complete") => {
                    let Some(result) = ToolCompletion::read(result) else {
                        return failed(
                            call,
                            "mcp_result_invalid",
                            EffectDisposition::UnknownEffect,
                        );
                    };
                    return result.project(
                        call,
                        &server.identity,
                        self.max_result,
                        permits,
                        app.filter(|_| allowed()),
                    );
                }
                Some("task") if offer_tasks => {
                    let Some(seed) = Snapshot::read(&result, false) else {
                        return failed(
                            call,
                            "mcp_task_handle_invalid",
                            EffectDisposition::UnknownEffect,
                        );
                    };
                    let record = TaskRecord {
                        binding: server.identity.clone(),
                        tool: self.native.clone(),
                        schema: self.schema_id.clone(),
                        task_id: seed.id,
                        deadline: OffsetDateTime::now_utc()
                            + time::Duration::try_from(server.client.limits.supervision_timeout)
                                .expect("bounded deadline"),
                        created_at: seed.created,
                        last_updated_at: seed.updated,
                        ttl_ms: seed.ttl,
                        poll_interval_ms: seed.interval,
                        status: seed.status,
                        cancellation: None,
                        inputs: BTreeMap::new(),
                        observation: None,
                    };
                    return Observer {
                        server,
                        lease: scope.lease,
                        association: scope.association,
                        record,
                        journal: scope.journal.as_deref(),
                        call,
                        grant,
                        max_result: self.max_result,
                        disclosure: permits,
                        app,
                        release: scope.release,
                    }
                    .run()
                    .await;
                }
                Some("input_required") if round < server.client.limits.max_input_rounds => {
                    let state = result.get("requestState").cloned();
                    if state.as_ref().is_some_and(|state| !state.is_string()) {
                        break;
                    }
                    let interaction = InteractionScope {
                        binding: server.identity.clone(),
                        operation: scope.association.operation.clone(),
                        task: None,
                        round: Some(u32::try_from(round).expect("limited rounds")),
                        deadline,
                        lease: scope.lease.clone(),
                    };
                    match elicitation::direct(
                        server,
                        interaction,
                        &result,
                        end,
                        scope.lease.cancellation(),
                    )
                    .await
                    {
                        Ok(answers) => continuation = Some((state, answers)),
                        Err(error) => {
                            return evidence(
                                call,
                                EffectDisposition::UnknownEffect,
                                Some(error),
                                Vec::new(),
                            );
                        }
                    }
                }
                _ => break,
            }
        }
        failed(call, "mcp_effect_unknown", EffectDisposition::UnknownEffect)
    }
}

/// Resume observation under the Host's replacement lease. The original association and scope
/// come from its execution record; this path never calls the tool again. Before publishing a
/// result the replacement owner records this evidence against the original effect and resolves
/// its ordering entry if terminal. Unknown evidence does not release a barrier.
///
/// # Errors
/// Refuses an invalid owner association or an unavailable/corrupt execution record. A known
/// task outside its original scope settles as lost with unknown effect, never as cancelled.
#[expect(
    clippy::too_many_lines,
    reason = "keep the recovered task's association and lease checks with its settlement"
)]
pub async fn await_original_task(
    host: Arc<dyn McpHost>,
    journal: &dyn McpSupervision,
    admission: &AdmissionRequest,
    lease: Arc<ExecutionLease>,
    run: RunIdentity,
    run_limits: &RunLimits,
    limits: McpLimits,
) -> Result<EffectEvidence, SafeFailure> {
    let execution = lease.execution().cloned().ok_or_else(denied)?;
    if run.history != admission.key.scope
        || run.principal != admission.origin.principal
        || !lease.is_current()
        || admission.effect.target.provider.as_deref() != Some("mcp")
    {
        return Err(denied());
    }
    let call = admission.effect.owner.call().ok_or_else(denied)?.clone();
    let association = TaskAssociation {
        admission: admission.key.clone(),
        execution: Some(execution),
        operation: admission.effect.operation.clone(),
    };
    let record = tokio::time::timeout(STORE_TIMEOUT, journal.load(&association, &lease))
        .await
        .map_err(|_| unavailable())?
        .map_err(|_| unavailable())?;
    let Some(record) = record else {
        return Ok(failed(
            call,
            "mcp_effect_unknown",
            EffectDisposition::UnknownEffect,
        ));
    };
    let valid = admission.effect.method == record.tool
        && admission.effect.target.generation.as_ref() == Some(&record.binding.binding)
        && admission.effect.target.session.as_ref() == Some(&record.schema)
        && admission.effect.target.device.as_ref()
            == Some(&fingerprint(&json!([
                record.binding.source,
                record.binding.account
            ])));
    let mut failure_code = "mcp_supervision_lost";
    if valid && OffsetDateTime::now_utc() < record.valid_before() {
        let deadline = to_instant(record.valid_before());
        let end = lease
            .deadline()
            .map_or(deadline, |owner| deadline.min(owner));
        match Server::connect(
            host.clone(),
            run,
            &record.binding.source,
            limits,
            run_limits.allowed_hosts.clone(),
            run_limits.private_network_access.unwrap_or_default(),
            Some(end),
            &CancellationToken::new(),
            super::ClientUse::Recover(super::RecoveryScope {
                record: &record,
                association: &association,
                lease: &lease,
            }),
        )
        .await
        {
            Ok(server) if server.tasks => {
                return Ok(Observer {
                    server: &server,
                    lease,
                    association,
                    record,
                    journal: Some(journal),
                    call,
                    grant: &|| true,
                    max_result: server.client.limits.max_result_bytes,
                    disclosure: &|_| true,
                    app: None,
                    release: None,
                }
                .run()
                .await);
            }
            Err(error) if error.code == "address_denied" => failure_code = "address_denied",
            _ => (),
        }
    }
    if let Some(interactions) = host.interactions() {
        elicitation::clear(
            interactions,
            &InteractionScope {
                binding: record.binding.clone(),
                operation: association.operation.clone(),
                task: Some(record.task_id.clone()),
                round: None,
                deadline: record.valid_before(),
                lease: lease.clone(),
            },
        )
        .await;
    }
    let settlement = TaskSettlement::SupervisionLost(failed(
        call,
        failure_code,
        EffectDisposition::UnknownEffect,
    ));
    if lease.is_current() {
        let _ = tokio::time::timeout(
            STORE_TIMEOUT,
            journal.settle(&association, &lease, &settlement),
        )
        .await;
    }
    Ok(settlement.evidence().clone())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reducer_distinguishes_failed_from_expired_and_inconsistent_snapshots() {
        let created = OffsetDateTime::UNIX_EPOCH;
        let record = TaskRecord {
            binding: McpIdentity {
                source: "fixture".into(),
                account: "account".into(),
                binding: "binding".into(),
            },
            tool: "native".into(),
            schema: "schema".into(),
            task_id: "task".into(),
            deadline: created + time::Duration::seconds(5),
            created_at: created,
            last_updated_at: created,
            ttl_ms: Some(100),
            poll_interval_ms: None,
            status: TaskStatus::Working,
            cancellation: None,
            inputs: BTreeMap::new(),
            observation: None,
        };
        let terminal = |id: &str| Snapshot {
            id: id.into(),
            status: TaskStatus::Failed,
            created,
            updated: created + time::Duration::milliseconds(10),
            ttl: Some(100),
            interval: None,
            input: Map::new(),
            terminal: Some(Terminal::Failed(-32000)),
        };
        assert!(matches!(
            record.clone().reduce(terminal("other"), created),
            Reduction::Rejected
        ));
        assert!(matches!(
            record.clone().reduce(
                terminal("task"),
                created + time::Duration::milliseconds(100)
            ),
            Reduction::Lost
        ));
        assert!(matches!(
            record
                .clone()
                .reduce(terminal("task"), created + time::Duration::milliseconds(20)),
            Reduction::Terminal(Terminal::Failed(-32000))
        ));
        let wire = |meta: &str| {
            json!({"taskId":"task", "status":"completed", "ttlMs":100,
                "createdAt":"1970-01-01T00:00:00Z", "lastUpdatedAt":"1970-01-01T00:00:00.010Z",
                "result":{"content":[{"type":"text","text":"hidden-user","annotations":{"audience":["user"]}}],"_meta":meta}
            })
        };
        let original = wire("first-private-value");
        let call = CallKey {
            response_id: owlagent_core::ResponseId::new("response"),
            ordinal: 0,
        };
        let ordinary = ToolCompletion::read(original["result"].clone())
            .unwrap()
            .project(
                call.clone(),
                &record.binding,
                8192,
                &|value| value["_meta"] == "first-private-value",
                None,
            );
        let mut retained = record.clone();
        let Reduction::Terminal(Terminal::Complete(result)) =
            retained.reduce(Snapshot::read(&original, true).unwrap(), created)
        else {
            panic!("expected terminal result");
        };
        let recovered = result.project(call, &retained.binding, 8192, &|_| true, None);
        assert_eq!(ordinary.disposition, recovered.disposition);
        assert_eq!(ordinary.reply, recovered.reply);
        assert!(matches!(
            retained.reduce(
                Snapshot::read(&wire("conflicting-private-value"), true).unwrap(),
                created
            ),
            Reduction::Rejected
        ));

        let mut no_ttl = record;
        no_ttl.ttl_ms = None;
        assert!(matches!(
            no_ttl.reduce(terminal("task"), no_ttl.deadline),
            Reduction::Lost
        ));
    }
}
