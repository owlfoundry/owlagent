use std::{
    collections::{BTreeMap, HashMap},
    sync::Arc,
    time::Duration,
};

use futures_util::{StreamExt, stream::FuturesUnordered};
use owlagent_core::BoxFuture;
use owlagent_model::CancellationToken;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::{mpsc, oneshot, watch};
use uuid::Uuid;

use super::{
    AcpError, Client, ClientCapabilities, bridge::DispatchOutcome, check_envelope, error, peer_id,
    reply, request, response, transport::QUEUE, valid_id,
};

fn prompt_frame(id: u64, session: &str, content: &[Value]) -> Value {
    request(
        id,
        "session/prompt",
        json!({"sessionId":session,"prompt":content}),
    )
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StopReason {
    EndTurn,
    Cancelled,
    MaxTokens,
    MaxTurnRequests,
    Refusal,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ObservedSession {
    Root,
    Child { parent: String },
}

/// External observations, including cumulative peer usage. Never fed into the
/// local model generation ledger or used to authorize tool calls.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct Observation {
    pub incarnation: String,
    pub prompt_request: u64,
    pub session_id: String,
    pub session: ObservedSession,
    pub update: Value,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CallbackScope {
    pub incarnation: Uuid,
    pub session_id: String,
    pub prompt_request: u64,
    pub scope_id: Uuid,
}

pub struct Callback {
    pub scope: CallbackScope,
    pub request_id: Value,
    pub method: String,
    pub params: Value,
    pub(super) admissions: CancellationToken,
}

impl Callback {
    /// An action checks this after awaiting approval and immediately before
    /// native admission. Once admitted, the action retains its settlement owner.
    #[must_use]
    pub fn admit(&self) -> bool {
        !self.admissions.is_cancelled()
    }

    /// Wait for this prompt to revoke admissions, including while seeking approval.
    pub async fn revoked(&self) {
        self.admissions.cancelled().await;
    }

    /// An owned revocation watcher for a pending Host decision. Cancelling this
    /// child token does not revoke the prompt or its other callbacks.
    #[must_use]
    pub fn revocation(&self) -> CancellationToken {
        self.admissions.child_token()
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CallbackError {
    InvalidParameters,
    Denied,
    Unsupported,
    /// Native dispatch started but its owner or outcome cannot be verified.
    Unknown,
}

/// Host approval and dispatch for this prompt only. A permission future must
/// not dispatch effects: cancellation can discard it. An admitted action must
/// retain its native ownership evidence even if the connection fails.
pub trait PromptCallbacks: Send + Sync {
    fn permission(&self, callback: Callback) -> BoxFuture<'_, Option<String>>;
    fn dispatch(&self, callback: Callback) -> BoxFuture<'_, Result<Value, CallbackError>>;

    /// Close and settle prompt-owned resources before reuse, independently of
    /// the peer's stop reason.
    fn finish(&self, _scope: &CallbackScope) -> BoxFuture<'_, Result<(), CallbackError>> {
        Box::pin(async { Ok(()) })
    }
}

pub struct PromptBridge {
    pub bridge: Arc<super::bridge::Bridge>,
    pub prepared: Vec<super::bridge::ToolSpec>,
    pub dispatcher: Arc<dyn super::bridge::ToolDispatcher>,
}

pub struct Prompt {
    pub content: Vec<Value>,
    pub timeout: Duration,
    pub callbacks: Option<Arc<dyn PromptCallbacks>>,
    pub bridge: Option<PromptBridge>,
    /// The consumer must drain concurrently. A full observation queue retires the transport.
    pub observations: mpsc::Sender<Observation>,
}

#[derive(Clone)]
pub struct Steer(mpsc::Sender<SteeringRequest>);

pub struct PromptControls {
    pub cancellation: CancellationToken,
    steer: mpsc::Receiver<SteeringRequest>,
}

struct SteeringRequest {
    content: Vec<Value>,
    response: oneshot::Sender<SteeringEvidence>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SteeringEvidence {
    Unsupported,
    Rejected,
    Acknowledged(Value),
    Unknown,
}

impl PromptControls {
    #[must_use]
    pub fn new(cancellation: CancellationToken) -> (Self, Steer) {
        let (send, steer) = mpsc::channel(QUEUE);
        (
            Self {
                cancellation,
                steer,
            },
            Steer(send),
        )
    }
}

impl Steer {
    /// Offer input once. A lost response is unknown and must not be replayed.
    pub async fn send(&self, content: Vec<Value>) -> SteeringEvidence {
        let (response, read) = oneshot::channel();
        if self
            .0
            .try_send(SteeringRequest { content, response })
            .is_err()
        {
            return SteeringEvidence::Rejected;
        }
        read.await.unwrap_or(SteeringEvidence::Unknown)
    }
}

type Permissions<'a> = FuturesUnordered<BoxFuture<'a, (Value, Value)>>;
type Actions<'a> = FuturesUnordered<BoxFuture<'a, (Value, Result<DispatchOutcome, CallbackError>)>>;

#[derive(Clone)]
pub(super) struct ActionOwners(watch::Sender<usize>);

impl Default for ActionOwners {
    fn default() -> Self {
        Self(watch::channel(0).0)
    }
}

impl ActionOwners {
    pub(super) async fn settled(&self) {
        let _ = self.0.subscribe().wait_for(|active| *active == 0).await;
    }

    pub(super) fn spawn<T: Send + 'static>(
        &self,
        id: Value,
        operation: impl Future<Output = Result<T, CallbackError>> + Send + 'static,
    ) -> BoxFuture<'static, (Value, Result<T, CallbackError>)> {
        self.0.send_modify(|active| *active += 1);
        let owner = Owner(self.clone());
        let task = tokio::spawn(async move {
            let _owner = owner;
            operation.await
        });
        Box::pin(async move { (id, task.await.unwrap_or(Err(CallbackError::Unknown))) })
    }
}

struct Owner(ActionOwners);
impl Drop for Owner {
    fn drop(&mut self) {
        self.0.0.send_modify(|active| *active -= 1);
    }
}

struct Turn<'a> {
    scope: CallbackScope,
    callbacks: Option<&'a Arc<dyn PromptCallbacks>>,
    observations: mpsc::Sender<Observation>,
    bridge: Option<&'a Arc<super::bridge::Bridge>>,
    permissions: Permissions<'a>,
    permission_ids: HashMap<String, Value>,
    actions: Actions<'a>,
    action_ids: HashMap<String, Value>,
    steering: BTreeMap<u64, oneshot::Sender<SteeringEvidence>>,
    admissions: CancellationToken,
    cancelled: bool,
    terminal: Option<(StopReason, bool)>,
}

impl Client {
    /// Check local prompt capabilities and framing without allocating a request ID
    /// or contacting the peer.
    ///
    /// # Errors
    /// Returns `Unknown` for a retired peer, `Setup` without an association,
    /// `Unsupported` for invalid or unnegotiated content, or `Protocol` when
    /// the next request cannot fit the transport frame.
    pub fn check_prompt(&self, content: &[Value]) -> Result<(), AcpError> {
        if self.retired {
            return Err(AcpError::Unknown);
        }
        let association = self.association.as_ref().ok_or(AcpError::Setup)?;
        if !self.valid_content(content) {
            return Err(AcpError::Unsupported);
        }
        let id = self.next.checked_add(1).ok_or(AcpError::Protocol)?;
        let frame = prompt_frame(id, &association.session_id, content);
        let bytes = serde_json::to_vec(&frame).map_err(|_| AcpError::Protocol)?;
        if bytes.len() > self.transport.max_frame {
            return Err(AcpError::Protocol);
        }
        Ok(())
    }

    /// Drive one prompt, concurrently polling callbacks and draining ordered wire frames.
    ///
    /// # Errors
    /// A transport failure or an unsafe or abandoned drain retires the connection.
    pub async fn prompt(
        &mut self,
        prompt: Prompt,
        controls: PromptControls,
    ) -> Result<StopReason, AcpError> {
        if self.retired {
            return Err(AcpError::Unknown);
        }
        let session_id = self
            .association
            .as_ref()
            .ok_or(AcpError::Setup)?
            .session_id
            .clone();
        if !self.valid_content(&prompt.content) {
            return Err(AcpError::Unsupported);
        }
        if controls.cancellation.is_cancelled() {
            return Ok(StopReason::Cancelled);
        }
        let id = self.id()?;
        let scope = CallbackScope {
            incarnation: self.incarnation,
            session_id,
            prompt_request: id,
            scope_id: Uuid::new_v4(),
        };
        if let Some(bridge) = &prompt.bridge {
            bridge
                .bridge
                .activate_owned(
                    scope.clone(),
                    bridge.prepared.clone(),
                    bridge.dispatcher.clone(),
                    self.action_owners.clone(),
                )
                .map_err(|_| AcpError::Setup)?;
        }
        let guard = BridgeScope {
            scope: &scope,
            admissions: CancellationToken::new(),
            bridge: prompt.bridge.as_ref().map(|bridge| bridge.bridge.as_ref()),
        };
        self.callback_cleanup = prompt
            .callbacks
            .as_ref()
            .map(|callbacks| (scope.clone(), callbacks.clone()));
        self.retired = true;
        let result =
            tokio::time::timeout(prompt.timeout, self.drive_prompt(&guard, &prompt, controls))
                .await;
        drop(guard); // Revoke callbacks and independent bridges before awaiting cleanup.
        let cleanup = self.finish_callbacks().await;
        match result {
            Ok(Ok((reason, reusable))) if cleanup => {
                self.retired = !reusable;
                Ok(reason)
            }
            _ => Err(AcpError::Unknown),
        }
    }

    fn valid_content(&self, content: &[Value]) -> bool {
        content.iter().all(|block| match block["type"].as_str() {
            Some("text") => block["text"].is_string(),
            Some("resource_link") => block["uri"].is_string(),
            Some("resource") => self.negotiated.embedded_context,
            Some("image") => self.negotiated.image,
            Some("audio") => self.negotiated.audio,
            _ => false,
        })
    }

    async fn drive_prompt(
        &mut self,
        guard: &BridgeScope<'_>,
        prompt: &Prompt,
        mut controls: PromptControls,
    ) -> Result<(StopReason, bool), AcpError> {
        let scope = guard.scope;
        self.quarantine_idle().await?;
        self.transport
            .write(prompt_frame(
                scope.prompt_request,
                &scope.session_id,
                &prompt.content,
            ))
            .await?;
        let mut turn = Turn {
            scope: scope.clone(),
            callbacks: prompt.callbacks.as_ref(),
            observations: prompt.observations.clone(),
            bridge: prompt.bridge.as_ref().map(|bridge| &bridge.bridge),
            permissions: FuturesUnordered::new(),
            permission_ids: HashMap::new(),
            actions: FuturesUnordered::new(),
            action_ids: HashMap::new(),
            steering: BTreeMap::new(),
            admissions: guard.admissions.clone(),
            cancelled: false,
            terminal: None,
        };
        let mut deadline = tokio::time::Instant::now() + prompt.timeout;
        let mut steering_open = true;
        loop {
            if let Some(terminal) = turn.terminal
                && turn.action_ids.is_empty()
                && turn.steering.is_empty()
            {
                return Ok(terminal);
            }
            tokio::select! {
                biased;
                () = tokio::time::sleep_until(deadline) => return Err(AcpError::Unknown),
                () = controls.cancellation.cancelled(), if !turn.cancelled && turn.terminal.is_none() => {
                    turn.cancelled = true;
                    guard.revoke();
                    deadline = deadline.min(tokio::time::Instant::now() + self.limits.cleanup);
                    turn.permissions.clear();
                    self.write_before(deadline, json!({"jsonrpc":"2.0","method":"session/cancel","params":{"sessionId":scope.session_id}})).await?;
                    for (_, id) in turn.permission_ids.drain() {
                        self.write_before(deadline, cancel_permission(id)).await?;
                    }
                }
                Some((id, outcome)) = turn.permissions.next() => {
                    turn.permission_ids.remove(&id.to_string());
                    self.write_before(deadline, reply(id, outcome)).await?;
                }
                Some((id, outcome)) = turn.actions.next() => {
                    turn.action_ids.remove(&id.to_string());
                    self.write_action(deadline, &controls.cancellation, id, outcome).await?;
                }
                steer = controls.steer.recv(), if steering_open => {
                    if let Some(steer) = steer {
                        self.steer(&mut turn, steer).await?;
                    } else { steering_open = false; }
                }
                frame = self.transport.read() => {
                    let frame = frame?;
                    check_envelope(&frame)?;
                    if let Some(method) = frame["method"].as_str() {
                        if let Some(id) = peer_id(&frame) {
                            let params = frame["params"].clone();
                            if let Some(response) = turn.receive(id, method, params, self) {
                                self.write_before(deadline, response).await?;
                            }
                        } else if method == "session/update" && turn.terminal.is_none() {
                            self.observe_update(&turn, &frame["params"])?;
                        }
                    } else if frame["id"].as_u64() == Some(scope.prompt_request) && turn.terminal.is_none() {
                        if !turn.permission_ids.is_empty() { return Err(AcpError::Unknown); }
                        guard.revoke();
                        let result = response(&frame)?;
                        let reason = serde_json::from_value(result["stopReason"].clone())
                            .map_err(|_| AcpError::Protocol)?;
                        let boundary = self.negotiated.ordered_prompt_boundary
                            && result["_meta"]["owlagent"]["orderedPromptBoundary"] == true;
                        // Decide reuse from the old response and verified cleanup, never
                        // after a new prompt could already have reached the peer.
                        let reusable = (!turn.cancelled && reason != StopReason::Cancelled) || boundary;
                        turn.terminal = Some((reason, reusable));
                    } else if let Some(response) = frame["id"].as_u64().and_then(|id| turn.steering.remove(&id)) {
                        if let Ok(ack) = super::response(&frame) {
                            let _ = response.send(SteeringEvidence::Acknowledged(ack));
                        } else {
                            // An application error cannot prove non-delivery of extension input.
                            let _ = response.send(SteeringEvidence::Unknown);
                            return Err(AcpError::Unknown);
                        }
                    } else { return Err(AcpError::Protocol); }
                }
            }
        }
    }

    async fn quarantine_idle(&mut self) -> Result<(), AcpError> {
        for _ in 0..QUEUE {
            let Some(frame) = self.transport.idle_frame()? else {
                return Ok(());
            };
            check_envelope(&frame)?;
            if !frame["method"].is_string() {
                return Err(AcpError::Unknown);
            }
            if let Some(id) = peer_id(&frame) {
                let response = if frame["method"] == "session/request_permission" {
                    cancel_permission(id)
                } else {
                    error(id, -32000, "no active prompt")
                };
                self.transport.write(response).await?;
            }
        }
        Err(AcpError::Unknown)
    }

    async fn write_action(
        &mut self,
        deadline: tokio::time::Instant,
        cancellation: &CancellationToken,
        id: Value,
        outcome: Result<DispatchOutcome, CallbackError>,
    ) -> Result<(), AcpError> {
        let (frame, on_written) = match outcome {
            Ok(DispatchOutcome { value, on_written }) => (reply(id, value), on_written),
            Err(CallbackError::InvalidParameters) => {
                (error(id, -32602, "invalid parameters"), None)
            }
            Err(CallbackError::Denied) => (error(id, -32000, "callback denied"), None),
            Err(CallbackError::Unsupported) => (error(id, -32601, "callback unavailable"), None),
            Err(CallbackError::Unknown) => return Err(AcpError::Unknown),
        };
        self.write_before(deadline, frame).await?;
        if !cancellation.is_cancelled()
            && let Some(on_written) = on_written
        {
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(on_written))
                .map_err(|_| AcpError::Unknown)?;
        }
        Ok(())
    }

    async fn write_before(
        &mut self,
        deadline: tokio::time::Instant,
        frame: Value,
    ) -> Result<(), AcpError> {
        tokio::time::timeout_at(deadline, self.transport.write(frame))
            .await
            .map_err(|_| AcpError::Unknown)?
    }

    async fn steer(&mut self, turn: &mut Turn<'_>, steer: SteeringRequest) -> Result<(), AcpError> {
        if turn.cancelled
            || turn.terminal.is_some()
            || turn.steering.len() >= QUEUE
            || !self.valid_content(&steer.content)
        {
            let _ = steer.response.send(SteeringEvidence::Rejected);
        } else if let Some(method) = &self.negotiated.steering {
            let params = if method.text_only {
                let Some(text) = steer
                    .content
                    .iter()
                    .map(|item| item["text"].as_str())
                    .collect::<Option<Vec<_>>>()
                else {
                    let _ = steer.response.send(SteeringEvidence::Unsupported);
                    return Ok(());
                };
                json!({"sessionId":turn.scope.session_id,"text":text.join("\n")})
            } else {
                json!({"sessionId":turn.scope.session_id,"content":steer.content})
            };
            let method = method.name.clone();
            let id = self.id()?;
            turn.steering.insert(id, steer.response);
            self.transport.write(request(id, &method, params)).await?;
        } else {
            let _ = steer.response.send(SteeringEvidence::Unsupported);
        }
        Ok(())
    }

    fn observe_update(&mut self, turn: &Turn<'_>, params: &Value) -> Result<(), AcpError> {
        let Some(id) = params["sessionId"].as_str().filter(|id| valid_id(id)) else {
            return Err(AcpError::Protocol);
        };
        let session = if id == turn.scope.session_id {
            ObservedSession::Root
        } else if let Some(parent) = self.children.get(id) {
            ObservedSession::Child {
                parent: parent.clone(),
            }
        } else {
            return Ok(());
        };
        if !attributable(params, turn.scope.prompt_request) {
            return Ok(());
        }
        let mut update = params["update"].clone();
        if matches!(session, ObservedSession::Root) {
            self.settings.update(&mut update)?;
        }
        match update["sessionUpdate"].as_str() {
            Some("user_message_chunk") | None => return Ok(()), // Do not echo projected input.
            Some("subagent_update") => {
                let child = update["sessionId"]
                    .as_str()
                    .filter(|child| {
                        valid_id(child) && *child != id && *child != turn.scope.session_id
                    })
                    .ok_or(AcpError::Protocol)?;
                if self.children.get(child).is_some_and(|parent| parent != id)
                    || (self.children.len() >= 256 && !self.children.contains_key(child))
                {
                    return Err(AcpError::Protocol);
                }
                self.children
                    .entry(child.into())
                    .or_insert_with(|| id.into());
            }
            _ => (),
        }
        turn.observations
            .try_send(Observation {
                incarnation: turn.scope.incarnation.to_string(),
                prompt_request: turn.scope.prompt_request,
                session_id: id.into(),
                session,
                update,
            })
            .map_err(|_| AcpError::Unknown)
    }
}

impl Turn<'_> {
    #[expect(
        clippy::too_many_lines,
        reason = "check the root scope and allocate one response owner per wire ID"
    )]
    fn receive(
        &mut self,
        id: Value,
        method: &str,
        params: Value,
        client: &Client,
    ) -> Option<Value> {
        let permission = method == "session/request_permission";
        if self.cancelled
            || self.terminal.is_some()
            || params["sessionId"].as_str() != Some(&self.scope.session_id)
            || !attributable(&params, self.scope.prompt_request)
        {
            return Some(if permission {
                cancel_permission(id)
            } else {
                error(id, -32000, "inactive callback scope")
            });
        }
        let key = id.to_string();
        if self.permission_ids.contains_key(&key) || self.action_ids.contains_key(&key) {
            // The original request retains its response; do not double dispatch or double reply.
            return None;
        }
        if self.permission_ids.len() + self.action_ids.len() >= QUEUE {
            return Some(if permission {
                cancel_permission(id)
            } else {
                error(id, -32000, "callback capacity exhausted")
            });
        }
        if client.negotiated.tools
            && let Some(bridge) = self.bridge
        {
            match method {
                "_mcp/tools/list" => {
                    return Some(reply(id, json!({"tools":bridge.list(Some(&self.scope))})));
                }
                "_mcp/tools/call" => {
                    let mut params = params;
                    params
                        .as_object_mut()
                        .expect("validated session ID")
                        .remove("sessionId");
                    let Ok(call) = serde_json::from_value(params) else {
                        return Some(error(id, -32602, "invalid tool call"));
                    };
                    let scope = self.scope.clone();
                    self.action_ids.insert(key, id.clone());
                    let bridge = bridge.clone();
                    self.actions.push(
                        client
                            .action_owners
                            .spawn(id, async move { bridge.call_with_ack(&scope, call).await }),
                    );
                    return None;
                }
                _ => (),
            }
        }
        let Some(host) = self.callbacks else {
            return Some(if permission {
                cancel_permission(id)
            } else {
                error(id, -32601, "callback unavailable")
            });
        };
        if !permission && !authorized_method(method, &client.capabilities) {
            return Some(error(id, -32601, "method not negotiated"));
        }
        let callback = Callback {
            scope: self.scope.clone(),
            request_id: id.clone(),
            method: method.into(),
            params,
            admissions: self.admissions.clone(),
        };
        // Queued and dispatched by the same exclusive turn. Cancellation clears the
        // permission futures before they can be polled, and rejects later frames.
        if permission {
            self.permission_ids.insert(key, id.clone());
            self.permissions.push(Box::pin(async move {
                let options = callback.params["options"]
                    .as_array()
                    .map_or_default(|options| {
                        options
                            .iter()
                            .filter_map(|option| {
                                option["optionId"]
                                    .as_str()
                                    .filter(|id| valid_id(id))
                                    .map(str::to_owned)
                            })
                            .collect::<Vec<_>>()
                    });
                let selected = host
                    .permission(callback)
                    .await
                    .filter(|option| options.contains(option));
                (
                    id,
                    selected.map_or_else(
                        cancelled_outcome,
                        |option| json!({"outcome":{"outcome":"selected","optionId":option}}),
                    ),
                )
            }));
        } else {
            self.action_ids.insert(key, id.clone());
            let host = host.clone();
            self.actions
                .push(client.action_owners.spawn(id, async move {
                    if !callback.admit() {
                        return Err(CallbackError::Denied);
                    }
                    host.dispatch(callback).await.map(DispatchOutcome::from)
                }));
        }
        None
    }
}

fn authorized_method(method: &str, caps: &ClientCapabilities) -> bool {
    match method {
        "fs/read_text_file" => caps.read_text_file,
        "fs/write_text_file" => caps.write_text_file,
        "terminal/create"
        | "terminal/output"
        | "terminal/wait_for_exit"
        | "terminal/kill"
        | "terminal/release" => caps.terminal,
        _ => false,
    }
}

struct BridgeScope<'a> {
    scope: &'a CallbackScope,
    admissions: CancellationToken,
    bridge: Option<&'a super::bridge::Bridge>,
}

impl BridgeScope<'_> {
    fn revoke(&self) {
        self.admissions.cancel();
        if let Some(bridge) = self.bridge {
            bridge.revoke(self.scope);
        }
    }
}

impl Drop for BridgeScope<'_> {
    fn drop(&mut self) {
        self.revoke();
    }
}

fn attributable(params: &Value, prompt: u64) -> bool {
    match params["_meta"]["owlagent"].get("promptRequestId") {
        Some(id) => id.as_u64() == Some(prompt),
        None => true,
    }
}

fn cancelled_outcome() -> Value {
    json!({"outcome":{"outcome":"cancelled"}})
}
fn cancel_permission(id: Value) -> Value {
    reply(id, cancelled_outcome())
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};

    use super::*;

    #[tokio::test]
    async fn action_acknowledgement_panic_preserves_transport_uncertainty() {
        let (host, peer) = tokio::io::duplex(128);
        let mut client = Client::connected(host, super::super::Limits::default());
        let token = CancellationToken::new();
        let write = client.write_action(
            tokio::time::Instant::now() + Duration::from_secs(5),
            &token,
            json!(1),
            Ok(DispatchOutcome {
                value: json!("sent"),
                on_written: Some(Box::new(|| panic!("acknowledgement failed"))),
            }),
        );
        let receive = async {
            crate::rpc_stdio::read_frame(&mut tokio::io::BufReader::new(peer), 2048)
                .await
                .unwrap()
        };
        let (result, frame) = tokio::join!(write, receive);
        assert!(matches!(result, Err(AcpError::Unknown)));
        assert_eq!(frame["result"], "sent");
    }

    #[tokio::test]
    async fn action_acknowledges_only_a_successful_uncancelled_transport_write() {
        use tokio::io::BufReader;

        for (disconnect, cancelled) in [(false, false), (true, false), (false, true)] {
            let (host, peer) = tokio::io::duplex(128);
            let mut client = Client::connected(host, super::super::Limits::default());
            let token = CancellationToken::new();
            if cancelled {
                token.cancel();
            }
            let delivered = Arc::new(AtomicBool::new(false));
            let observed = delivered.clone();
            let write = client.write_action(
                tokio::time::Instant::now() + Duration::from_secs(5),
                &token,
                json!(1),
                Ok(DispatchOutcome {
                    value: json!("x".repeat(1024)),
                    on_written: Some(Box::new(move || observed.store(true, Ordering::Release))),
                }),
            );
            let mut write = std::pin::pin!(write);
            assert!(futures_util::poll!(&mut write).is_pending());
            assert!(!delivered.load(Ordering::Acquire));
            if disconnect {
                drop(peer);
                assert!(write.await.is_err());
            } else {
                let receive = async {
                    crate::rpc_stdio::read_frame(&mut BufReader::new(peer), 2048)
                        .await
                        .unwrap()
                };
                let (result, frame) = tokio::join!(write, receive);
                result.unwrap();
                assert_eq!(frame["result"], json!("x".repeat(1024)));
            }
            assert_eq!(delivered.load(Ordering::Acquire), !disconnect && !cancelled);
        }
    }
}
