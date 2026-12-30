//! ACP v1 JSON-RPC client over local stdio or an already-authorized Host stream.

pub mod bridge;
mod config;
pub use config::ConfigValue;
pub mod environment;
mod prompt;
mod transport;

use std::{path::PathBuf, time::Duration};

use owlagent_core::ThreadId;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::io::{AsyncRead, AsyncWrite};
use uuid::Uuid;

pub use prompt::{
    Callback, CallbackError, CallbackScope, Observation, ObservedSession, Prompt, PromptBridge,
    PromptCallbacks, PromptControls, Steer, SteeringEvidence, StopReason,
};
pub use transport::StdioBinding;
use transport::Transport;

#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum AcpError {
    #[error("ACP setup or association refused")]
    Setup,
    #[error("invalid ACP frame or capability")]
    Protocol,
    #[error("ACP peer refused the request ({0})")]
    Refused(i64),
    #[error("ACP operation is unsupported")]
    Unsupported,
    #[error("ACP outcome unknown; the connection is retired")]
    Unknown,
    #[error("ACP transport cleanup remains outstanding")]
    Cleanup,
}

#[derive(Clone, Debug)]
pub struct Limits {
    pub max_frame_bytes: usize,
    pub setup: Duration,
    pub cleanup: Duration,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            max_frame_bytes: 1024 * 1024,
            setup: Duration::from_secs(15),
            cleanup: Duration::from_secs(2),
        }
    }
}

/// Association values are supplied by the Host, not a peer or a model.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct AssociationKey {
    pub thread: ThreadId,
    pub peer: String,
    pub configuration: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Association {
    pub key: AssociationKey,
    pub session_id: String,
}

#[derive(Clone, Debug, Default)]
pub struct ClientCapabilities {
    pub read_text_file: bool,
    pub write_text_file: bool,
    pub terminal: bool,
}

/// An explicit Host-selected compatibility method. A text profile is usable only
/// if the peer advertises this exact method under `_meta.owlagent.textSteering`.
#[derive(Clone, Debug, Default)]
pub struct Profile {
    pub steering: bool,
    pub text_steering: Option<String>,
    pub tools_over_acp: bool,
    /// Opt into `_meta.owlagent.orderedPromptBoundary`. An acknowledging peer
    /// promises it has emitted all untagged turn traffic before the terminal reply.
    pub ordered_prompt_boundary: bool,
}

/// A peer-advertised authentication offer. Only agent methods are usable in-band.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct AuthMethod {
    pub id: String,
    #[serde(rename = "type", default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SessionFork {
    pub source_session_id: String,
    /// Create a fresh session only if the peer did not advertise fork support.
    pub fallback_to_new: bool,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum ForkOutcome {
    #[default]
    NotAttempted,
    Forked,
    Refused,
}

pub struct SessionSetup {
    pub key: AssociationKey,
    pub existing: Option<Association>,
    pub cwd: PathBuf,
    pub additional_directories: Vec<PathBuf>,
    pub system_prompt_append: Option<String>,
    pub fork: Option<SessionFork>,
    pub mcp_servers: Vec<Value>,
    pub capabilities: ClientCapabilities,
    /// If selected, the peer must advertise this in-band authentication method.
    pub authenticate: Option<String>,
    pub profile: Profile,
}

#[derive(Default)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "these are independent advertised ACP capabilities"
)]
struct Negotiated {
    close: bool,
    image: bool,
    audio: bool,
    embedded_context: bool,
    steering: Option<SteeringMethod>,
    tools: bool,
    ordered_prompt_boundary: bool,
}

struct SteeringMethod {
    name: String,
    text_only: bool,
}

/// Holds the exclusive write side, the read pump, and any native process owner.
/// Hold on to the client until explicit `close` succeeds.
pub struct Client {
    transport: Transport,
    limits: Limits,
    next: u64,
    children: std::collections::BTreeMap<String, String>,
    incarnation: Uuid,
    association: Option<Association>,
    auth_methods: Vec<AuthMethod>,
    fork_outcome: ForkOutcome,
    settings: config::Settings,
    capabilities: ClientCapabilities,
    negotiated: Negotiated,
    // Pessimistic around every wire operation: dropping its future cannot allow reuse.
    retired: bool,
    action_owners: prompt::ActionOwners,
    callback_cleanup: Option<(CallbackScope, std::sync::Arc<dyn PromptCallbacks>)>,
}

impl Client {
    /// Adopt a Host-authorized connected channel. No HTTP or WebSocket client is created.
    #[must_use]
    pub fn connected<S>(stream: S, limits: Limits) -> Self
    where
        S: AsyncRead + AsyncWrite + Send + Unpin + 'static,
    {
        let (read, write) = tokio::io::split(stream);
        Self::new(
            Transport::connected(read, write, limits.max_frame_bytes),
            limits,
        )
    }

    /// # Errors
    /// Returns an error if native local stdio is unsupported or launch failed.
    pub fn stdio(binding: StdioBinding, limits: Limits) -> Result<Self, AcpError> {
        Ok(Self::new(
            Transport::stdio(binding, limits.max_frame_bytes)?,
            limits,
        ))
    }

    fn new(transport: Transport, limits: Limits) -> Self {
        Self {
            transport,
            limits,
            next: 0,
            children: std::collections::BTreeMap::new(),
            incarnation: Uuid::new_v4(),
            association: None,
            auth_methods: Vec::new(),
            fork_outcome: ForkOutcome::default(),
            settings: config::Settings::default(),
            capabilities: ClientCapabilities::default(),
            negotiated: Negotiated::default(),
            retired: false,
            action_owners: prompt::ActionOwners::default(),
            callback_cleanup: None,
        }
    }

    /// Validated offers from `initialize`, retained even if later setup fails.
    #[must_use]
    pub fn auth_methods(&self) -> &[AuthMethod] {
        &self.auth_methods
    }

    /// The peer's validated success or explicit refusal of `session/fork`.
    #[must_use]
    pub fn fork_outcome(&self) -> ForkOutcome {
        self.fork_outcome
    }

    /// # Errors
    /// Fails closed on incompatible association, capabilities, negotiation, or transport.
    pub async fn open(&mut self, setup: SessionSetup) -> Result<&Association, AcpError> {
        if self.retired
            || self.association.is_some()
            || std::iter::once(&setup.cwd)
                .chain(&setup.additional_directories)
                .any(|path| !path.is_absolute() || path.to_str().is_none())
            || setup
                .fork
                .as_ref()
                .is_some_and(|fork| setup.existing.is_some() || !valid_id(&fork.source_session_id))
            || setup.existing.as_ref().is_some_and(|existing| {
                existing.key != setup.key || !valid_id(&existing.session_id)
            })
            || setup
                .profile
                .text_steering
                .as_ref()
                .is_some_and(|method| !method.starts_with('_') || !valid_id(method))
        {
            return Err(AcpError::Setup);
        }
        self.retired = true;
        let association = tokio::time::timeout(self.limits.setup, self.setup(setup))
            .await
            .map_err(|_| AcpError::Unknown)??;
        self.retired = false;
        Ok(self.association.insert(association))
    }

    async fn setup(&mut self, mut setup: SessionSetup) -> Result<Association, AcpError> {
        let caps = &setup.capabilities;
        let hello = self.request("initialize", json!({
            "protocolVersion": 1,
            "clientCapabilities": {"fs": {"readTextFile": caps.read_text_file, "writeTextFile": caps.write_text_file}, "terminal": caps.terminal, "subagents": {}},
            "_meta": {"owlagent": {"steering": setup.profile.steering, "textSteering": setup.profile.text_steering, "toolsOverAcp": setup.profile.tools_over_acp, "orderedPromptBoundary": setup.profile.ordered_prompt_boundary}},
        })).await?;
        if hello["protocolVersion"].as_u64() != Some(1) {
            return Err(AcpError::Protocol);
        }
        for field in [
            &hello["agentCapabilities"],
            &hello["_meta"],
            &hello["_meta"]["owlagent"],
        ] {
            if !field.is_null() && !field.is_object() {
                return Err(AcpError::Protocol);
            }
        }
        for field in [
            "sessionCapabilities",
            "promptCapabilities",
            "mcpCapabilities",
        ] {
            let field = &hello["agentCapabilities"][field];
            if !field.is_null() && !field.is_object() {
                return Err(AcpError::Protocol);
            }
        }
        self.auth_methods = parse_auth_methods(&hello["authMethods"])?;
        if let Some(method) = &setup.authenticate {
            if !self.auth_methods.iter().any(|offer| {
                offer.id == *method && matches!(offer.kind.as_deref(), None | Some("agent"))
            }) {
                return Err(AcpError::Setup);
            }
            self.request("authenticate", json!({"methodId": method}))
                .await?;
        }
        let caps = &hello["agentCapabilities"];
        let profile = &hello["_meta"]["owlagent"];
        let prompt = &caps["promptCapabilities"];
        self.negotiated = Negotiated {
            close: caps["sessionCapabilities"]["close"].is_object(),
            image: prompt["image"] == true,
            audio: prompt["audio"] == true,
            embedded_context: prompt["embeddedContext"] == true,
            steering: if setup.profile.steering && profile["steering"] == true {
                Some(SteeringMethod {
                    name: "_session/steering".into(),
                    text_only: false,
                })
            } else {
                setup
                    .profile
                    .text_steering
                    .take()
                    .filter(|name| profile["textSteering"].as_str() == Some(name))
                    .map(|name| SteeringMethod {
                        name,
                        text_only: true,
                    })
            },
            tools: setup.profile.tools_over_acp && profile["toolsOverAcp"] == true,
            ordered_prompt_boundary: setup.profile.ordered_prompt_boundary
                && profile["orderedPromptBoundary"] == true,
        };
        self.setup_session(setup, caps).await
    }

    async fn setup_session(
        &mut self,
        setup: SessionSetup,
        caps: &Value,
    ) -> Result<Association, AcpError> {
        self.capabilities = setup.capabilities;
        if setup
            .mcp_servers
            .iter()
            .any(|server| match server["type"].as_str() {
                Some("http") => caps["mcpCapabilities"]["http"] != true,
                Some("sse") => caps["mcpCapabilities"]["sse"] != true,
                Some("stdio") | None => false,
                _ => true,
            })
        {
            return Err(AcpError::Unsupported);
        }
        let session = &caps["sessionCapabilities"];
        let mut params = json!({"cwd":setup.cwd,"mcpServers":setup.mcp_servers});
        if session["additionalDirectories"].is_object() {
            params["additionalDirectories"] = json!(setup.additional_directories);
        } else if !setup.additional_directories.is_empty() {
            return Err(AcpError::Unsupported);
        }
        if let Some(text) = setup.system_prompt_append {
            if !session["systemPrompt"].is_object() {
                return Err(AcpError::Unsupported);
            }
            params["systemPrompt"] = json!({
                "mode": "append", "content": [{"type": "text", "text": text}]
            });
        }
        let (session_id, result, forked) = if let Some(association) = setup.existing {
            let method = if session["resume"].is_object() {
                "session/resume"
            } else if caps["loadSession"] == true {
                "session/load"
            } else {
                return Err(AcpError::Unsupported);
            };
            params["sessionId"] = json!(association.session_id);
            let result = self.request(method, params).await?;
            (association.session_id, result, false)
        } else {
            self.create_session(params, setup.fork.as_ref(), &session["fork"])
                .await?
        };
        self.settings.setup(&result)?;
        if forked {
            self.fork_outcome = ForkOutcome::Forked;
        }
        Ok(Association {
            key: setup.key,
            session_id,
        })
    }

    async fn create_session(
        &mut self,
        mut params: Value,
        fork: Option<&SessionFork>,
        advertised_fork: &Value,
    ) -> Result<(String, Value, bool), AcpError> {
        let method = match fork {
            Some(fork) if advertised_fork.is_object() => {
                params["sessionId"] = json!(fork.source_session_id);
                "session/fork"
            }
            Some(_) if !advertised_fork.is_null() => return Err(AcpError::Protocol),
            Some(fork) if !fork.fallback_to_new => return Err(AcpError::Unsupported),
            _ => "session/new",
        };
        let forking = method == "session/fork";
        let result = self.request(method, params).await;
        if forking && matches!(result, Err(AcpError::Refused(_))) {
            self.fork_outcome = ForkOutcome::Refused;
        }
        let result = result?;
        let source = fork.map(|fork| fork.source_session_id.as_str());
        let id = result["sessionId"]
            .as_str()
            .filter(|id| valid_id(id) && source != Some(*id))
            .ok_or(AcpError::Protocol)?
            .to_owned();
        Ok((id, result, forking))
    }

    /// Close an idle session only when the method was negotiated.
    ///
    /// # Errors
    /// An unnegotiated method, unusable session or unknown peer response fails.
    pub async fn close_session(&mut self) -> Result<(), AcpError> {
        if self.retired {
            return Err(AcpError::Unknown);
        }
        if !self.negotiated.close {
            return Err(AcpError::Unsupported);
        }
        let params =
            json!({"sessionId": self.association.as_ref().ok_or(AcpError::Setup)?.session_id});
        self.retired = true;
        let result =
            tokio::time::timeout(self.limits.setup, self.request("session/close", params)).await;
        result.map_err(|_| AcpError::Unknown)??;
        self.association = None;
        self.settings = config::Settings::default();
        // This client initializes and serves exactly one association per connection.
        Ok(())
    }

    /// # Errors
    /// A native cleanup failure leaves the original process owner on the client.
    pub async fn close(&mut self) -> Result<(), AcpError> {
        self.retired = true;
        let result = self.transport.close(self.limits.cleanup).await;
        if !self.finish_callbacks().await {
            return Err(AcpError::Cleanup);
        }
        result
    }

    async fn finish_callbacks(&mut self) -> bool {
        if tokio::time::timeout(self.limits.cleanup, self.action_owners.settled())
            .await
            .is_err()
        {
            return false;
        }
        if let Some((scope, callbacks)) = &self.callback_cleanup {
            if !tokio::time::timeout(self.limits.cleanup, callbacks.finish(scope))
                .await
                .is_ok_and(|result| result.is_ok())
            {
                return false;
            }
            self.callback_cleanup = None;
        }
        true
    }

    pub(super) fn id(&mut self) -> Result<u64, AcpError> {
        self.next = self.next.checked_add(1).ok_or(AcpError::Protocol)?;
        Ok(self.next)
    }

    async fn request(&mut self, method: &str, params: Value) -> Result<Value, AcpError> {
        let expected_session = params["sessionId"].as_str().map(str::to_owned);
        let id = self.id()?;
        self.transport.write(request(id, method, params)).await?;
        loop {
            let frame = self.transport.read().await?;
            check_envelope(&frame)?;
            if frame["method"].is_string() {
                // Replay notifications cannot gain callback authority.
                if let Some(peer_id) = peer_id(&frame) {
                    self.transport
                        .write(error(peer_id, -32601, "callback unavailable during setup"))
                        .await?;
                } else if frame["method"] == "session/update"
                    // Fork's request ID names the source, not the new association.
                    && method != "session/fork"
                    && expected_session
                        .as_deref()
                        .is_some_and(|id| frame["params"]["sessionId"].as_str() == Some(id))
                {
                    self.settings
                        .update(&mut frame["params"]["update"].clone())?;
                }
            } else {
                if frame["id"].as_u64() != Some(id) {
                    return Err(AcpError::Protocol);
                }
                return response(&frame);
            }
        }
    }
}

fn parse_auth_methods(value: &Value) -> Result<Vec<AuthMethod>, AcpError> {
    if value.is_null() {
        return Ok(Vec::new());
    }
    value
        .as_array()
        .ok_or(AcpError::Protocol)?
        .iter()
        .map(|offer| {
            if !offer.is_object() {
                return Err(AcpError::Protocol);
            }
            let method = AuthMethod::deserialize(offer).map_err(|_| AcpError::Protocol)?;
            if !valid_id(&method.id) {
                return Err(AcpError::Protocol);
            }
            Ok(method)
        })
        .collect()
}

fn valid_id(id: &str) -> bool {
    !id.is_empty() && id.len() <= 512 && !id.chars().any(char::is_control)
}
fn request(id: u64, method: &str, params: Value) -> Value {
    envelope(
        "params",
        params,
        json!(id),
        [("method".into(), json!(method))],
    )
}
fn error(id: Value, code: i64, message: &str) -> Value {
    envelope("error", json!({"code":code,"message":message}), id, [])
}
fn reply(id: Value, result: Value) -> Value {
    envelope("result", result, id, [])
}
fn envelope(
    key: &str,
    payload: Value,
    id: Value,
    extra: impl IntoIterator<Item = (String, Value)>,
) -> Value {
    Value::Object(
        [
            ("jsonrpc".into(), json!("2.0")),
            ("id".into(), id),
            (key.into(), payload),
        ]
        .into_iter()
        .chain(extra)
        .collect(),
    )
}
fn peer_id(frame: &Value) -> Option<Value> {
    frame
        .get("id")
        .filter(|id| id.is_i64() || id.as_u64().is_some() || id.as_str().is_some_and(valid_id))
        .cloned()
}
fn check_envelope(frame: &Value) -> Result<(), AcpError> {
    let method = frame.get("method");
    let result = frame.get("result");
    let error = frame.get("error");
    if frame["jsonrpc"] != "2.0"
        || (frame.get("id").is_some() && peer_id(frame).is_none())
        || method.map_or_else(
            || result.is_some() == error.is_some(),
            |method| !method.is_string() || result.is_some() || error.is_some(),
        )
    {
        return Err(AcpError::Protocol);
    }
    Ok(())
}
fn response(frame: &Value) -> Result<Value, AcpError> {
    if let Some(result) = frame.get("result") {
        return Ok(result.clone());
    }
    Err(AcpError::Refused(
        frame["error"]["code"].as_i64().ok_or(AcpError::Protocol)?,
    ))
}

#[cfg(test)]
mod tests;
