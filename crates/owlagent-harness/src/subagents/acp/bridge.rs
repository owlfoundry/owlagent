//! One bridge dispatcher for Host-selected MCP carriers. Carrier authentication
//! and root prompt binding belong to the Host, never to JSON-RPC arguments.

use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};

use owlagent_core::BoxFuture;
use owlagent_model::CancellationToken;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use super::{CallbackError, CallbackScope};

const NAME_LIMIT: usize = 45;
const MAX_TOOLS: usize = 256;
const MAX_RESULT: usize = 64 * 1024;

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ToolSpec {
    pub name: String,
    #[serde(skip)]
    pub identity: String,
    pub description: String,
    pub input_schema: Value,
}

#[derive(Clone, Debug, Eq, PartialEq, thiserror::Error)]
pub enum BridgeError {
    #[error("bridge tool catalog exceeds its limits or contains invalid metadata")]
    Catalog,
    #[error("bridge tool alias is ambiguous")]
    AliasCollision,
    #[error("another root prompt owns the bridge")]
    Busy,
}

#[derive(Clone)]
struct Catalog(BTreeMap<String, ToolSpec>);

impl Catalog {
    fn prepare(tools: Vec<ToolSpec>) -> Result<Self, BridgeError> {
        if tools.len() > MAX_TOOLS {
            return Err(BridgeError::Catalog);
        }
        let mut names = BTreeMap::new();
        for mut tool in tools {
            if tool.identity.is_empty()
                || tool.identity.len() > 1024
                || tool.name.is_empty()
                || !tool.input_schema.is_object()
                || tool.description.len() > 4096
                || crate::json_size::compact_bytes(&tool.input_schema, 16 * 1024).is_none()
            {
                return Err(BridgeError::Catalog);
            }
            tool.name = alias(&tool.name);
            if names.insert(tool.name.clone(), tool).is_some() {
                return Err(BridgeError::AliasCollision);
            }
        }
        Ok(Self(names))
    }

    fn identities(&self) -> BTreeMap<String, String> {
        self.0
            .iter()
            .map(|(name, tool)| (name.clone(), tool.identity.clone()))
            .collect()
    }
}

#[must_use]
pub fn alias(name: &str) -> String {
    let valid = |byte: u8| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-');
    if name.len() <= NAME_LIMIT && name.bytes().all(valid) {
        return name.into();
    }
    let stem: String = name
        .bytes()
        .map(|byte| if valid(byte) { char::from(byte) } else { '_' })
        .take(NAME_LIMIT - 17)
        .collect();
    format!("{stem}_{}", hex::encode(&Sha256::digest(name)[..8]))
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ToolCall {
    pub name: String,
    #[serde(default = "empty_arguments")]
    pub arguments: Value,
    #[serde(rename = "_meta", default)]
    pub metadata: Value,
}

fn empty_arguments() -> Value {
    json!({})
}

pub const MCP_ENVELOPE_NAME: &str = "call_mcp_tool";

/// Strip a namespace only when it identifies the configured Host MCP server.
#[must_use]
pub fn strip_host_tool_prefix<'a>(host_server: &str, name: &'a str) -> Option<&'a str> {
    if host_server.is_empty() {
        return None;
    }
    name.strip_prefix("mcp__")
        .and_then(|name| name.strip_prefix(host_server))
        .and_then(|name| name.strip_prefix("__"))
        .or_else(|| name.strip_prefix(host_server)?.strip_prefix('/'))
}

/// Recognize a peer's wrapper for this Host's MCP server for observation correlation.
/// The observation is not dispatch evidence and supplies no authority to call the tool.
#[must_use]
pub fn unwrap_host_tool<'a>(
    host_server: &str,
    peer_name: &str,
    raw_input: &'a Value,
) -> Option<(&'a str, Option<&'a Value>)> {
    if peer_name != MCP_ENVELOPE_NAME || host_server.is_empty() {
        return None;
    }
    let input = raw_input.as_object()?;
    if input.get("ServerName")?.as_str()? != host_server {
        return None;
    }
    let name = input
        .get("ToolName")?
        .as_str()
        .filter(|name| !name.is_empty())?;
    let name = strip_host_tool_prefix(host_server, name).unwrap_or(name);
    (!name.is_empty()).then(|| (name, input.get("Arguments")))
}

/// In-process authority for calls from a trusted bridge carrier. The prepared
/// target identifies the exact route, including proxy controls for grouped tools.
pub struct DispatchTool {
    pub scope: CallbackScope,
    pub target: ToolSpec,
    pub arguments: Value,
    pub anchored_tool_id: Option<String>,
    admissions: CancellationToken,
}

impl DispatchTool {
    /// Check the root's admission fence after approval, immediately before dispatch.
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

/// A projected result and optional acknowledgment owned by its transport writer.
pub struct DispatchOutcome {
    pub value: Value,
    /// Run once after this exact value is written successfully to the peer.
    pub on_written: Option<Box<dyn FnOnce() + Send>>,
}

impl From<Value> for DispatchOutcome {
    fn from(value: Value) -> Self {
        Self {
            value,
            on_written: None,
        }
    }
}

/// Recheck live authority, decode and validate arguments, and run permission and
/// effect gates before dispatch. `approval unavailable` must deny, never suspend.
pub trait ToolDispatcher: Send + Sync {
    fn dispatch(&self, tool: DispatchTool) -> BoxFuture<'_, Result<Value, CallbackError>>;

    fn dispatch_with_ack(
        &self,
        tool: DispatchTool,
    ) -> BoxFuture<'_, Result<DispatchOutcome, CallbackError>> {
        Box::pin(async move { self.dispatch(tool).await.map(DispatchOutcome::from) })
    }
}

struct ResolvedTool {
    dispatcher: Arc<dyn ToolDispatcher>,
    target: ToolSpec,
    admissions: CancellationToken,
    owners: super::prompt::ActionOwners,
}

struct Active {
    scope: CallbackScope,
    catalog: Catalog,
    dispatcher: Arc<dyn ToolDispatcher>,
    admissions: CancellationToken,
    owners: super::prompt::ActionOwners,
}

struct State {
    active: Option<Active>,
    offered: BTreeMap<String, String>,
}

pub struct Bridge {
    discovery: Catalog,
    state: Mutex<State>,
}

impl Bridge {
    /// # Errors
    /// Rejects invalid metadata or ambiguous wire aliases before exposing tools.
    pub fn new(discovery: Vec<ToolSpec>) -> Result<Self, BridgeError> {
        let discovery = Catalog::prepare(discovery)?;
        let offered = discovery.identities();
        Ok(Self {
            discovery,
            state: Mutex::new(State {
                active: None,
                offered,
            }),
        })
    }

    /// Freeze the active catalog for exactly one admitted root prompt. Pass the
    /// prepared direct and proxy routes, not the list of authored registrations.
    ///
    /// # Errors
    /// Rejects a competing owner, alias reuse for a different authority identity,
    /// or invalid metadata. No tool is dispatched on failure.
    pub fn activate(
        &self,
        root: CallbackScope,
        tools: Vec<ToolSpec>,
        dispatcher: Arc<dyn ToolDispatcher>,
    ) -> Result<(), BridgeError> {
        self.activate_owned(
            root,
            tools,
            dispatcher,
            super::prompt::ActionOwners::default(),
        )
    }

    pub(super) fn activate_owned(
        &self,
        root: CallbackScope,
        tools: Vec<ToolSpec>,
        dispatcher: Arc<dyn ToolDispatcher>,
        owners: super::prompt::ActionOwners,
    ) -> Result<(), BridgeError> {
        let catalog = Catalog::prepare(tools)?;
        let mut state = self.lock();
        if state.active.is_some() {
            return Err(BridgeError::Busy);
        }
        let offered = catalog.identities();
        if offered
            .iter()
            .any(|(name, identity)| state.offered.get(name).is_some_and(|old| old != identity))
        {
            return Err(BridgeError::AliasCollision);
        }
        if state.offered.len()
            + offered
                .keys()
                .filter(|name| !state.offered.contains_key(*name))
                .count()
            > MAX_TOOLS * 2
        {
            return Err(BridgeError::Catalog);
        }
        state.offered.extend(offered);
        state.active = Some(Active {
            scope: root,
            catalog,
            dispatcher,
            admissions: CancellationToken::new(),
            owners,
        });
        Ok(())
    }

    pub fn revoke(&self, scope: &CallbackScope) {
        let mut state = self.lock();
        if state
            .active
            .as_ref()
            .is_some_and(|active| &active.scope == scope)
            && let Some(active) = state.active.take()
        {
            active.admissions.cancel();
        }
    }

    /// Snapshot the prompt identity for an authenticated Host carrier. Passing it
    /// back to [`Self::call`] still rechecks that the same prompt owns the bridge.
    #[must_use]
    pub fn active_scope(&self) -> Option<CallbackScope> {
        self.lock()
            .active
            .as_ref()
            .map(|active| active.scope.clone())
    }

    #[must_use]
    pub fn list(&self, scope: Option<&CallbackScope>) -> Vec<ToolSpec> {
        let state = self.lock();
        state
            .active
            .as_ref()
            .filter(|active| scope == Some(&active.scope))
            .map_or(&self.discovery, |active| &active.catalog)
            .0
            .values()
            .cloned()
            .collect()
    }

    /// # Errors
    /// Invalid or unknown routes map to JSON-RPC `-32602`; a missing live root
    /// denies dispatch. Previously visible withheld tools return an MCP error.
    pub async fn call(&self, root: &CallbackScope, call: ToolCall) -> Result<Value, CallbackError> {
        self.call_with_ack(root, call)
            .await
            .map(|outcome| outcome.value)
    }

    /// Dispatch for a carrier that can confirm completion of its response write.
    /// The carrier invokes `on_written` only after writing this value successfully.
    ///
    /// # Errors
    /// Same routing and dispatch validation as [`Self::call`].
    pub async fn call_with_ack(
        &self,
        root: &CallbackScope,
        call: ToolCall,
    ) -> Result<DispatchOutcome, CallbackError> {
        let Some(ResolvedTool {
            dispatcher,
            target,
            admissions,
            owners,
        }) = self.resolve(root, &call.name)?
        else {
            return Ok(
                json!({"isError":true,"content":[{"type":"text","text":"The tool is now withheld. Skip this call."}]}).into(),
            );
        };
        if !call.arguments.is_object() {
            return Err(CallbackError::InvalidParameters);
        }
        let scope = root.clone();
        let (_, result) = owners
            .spawn(Value::Null, async move {
                let tool = DispatchTool {
                    scope,
                    target,
                    arguments: call.arguments,
                    anchored_tool_id: call.metadata["owlagent"]["toolCallId"]
                        .as_str()
                        .filter(|key| super::valid_id(key))
                        .map(str::to_owned),
                    admissions,
                };
                if !tool.admit() {
                    return Err(CallbackError::Denied);
                }
                dispatcher.dispatch_with_ack(tool).await
            })
            .await;
        let result = result?;
        if crate::json_size::compact_bytes(&result.value, MAX_RESULT).is_none() {
            return Ok(
                json!({"isError":true,"content":[{"type":"text","text":"The result exceeds the bridge projection limit."}]}).into(),
            );
        }
        Ok(result)
    }

    fn resolve(
        &self,
        root: &CallbackScope,
        name: &str,
    ) -> Result<Option<ResolvedTool>, CallbackError> {
        let state = self.lock();
        let active = state
            .active
            .as_ref()
            .filter(|active| &active.scope == root)
            .ok_or(CallbackError::Denied)?;
        if let Some(target) = active.catalog.0.get(name) {
            return Ok(Some(ResolvedTool {
                dispatcher: active.dispatcher.clone(),
                target: target.clone(),
                admissions: active.admissions.clone(),
                owners: active.owners.clone(),
            }));
        }
        if state.offered.contains_key(name) {
            Ok(None)
        } else {
            Err(CallbackError::InvalidParameters)
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}
