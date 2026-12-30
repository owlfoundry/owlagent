use std::{collections::BTreeSet, sync::Arc, time::Instant};

use owlagent_core::{EffectDisposition, PrivateNetworkAccess, SafeFailure, TerminalEffectOutcome};
use owlagent_model::CancellationToken;
use serde_json::{Value, json};

use crate::{
    json_size, run::RunIdentity, schema::fingerprint, tools::registration::validation_failure,
};

use super::{
    ClientUse, McpHost, McpIdentity, McpLimits, McpUse, Server, bounded_id, cleanup_failed,
    complete, complete_cache, denied, discovery_failure, http::Mirrored, limited,
    tasks::ToolCompletion, wire::Fault,
};

/// An authorized direct client for an MCP App's tool and resource calls.
/// Calls execute once and return raw MCP data to the Host. The Host owns the
/// application's sandbox, viewer grants, confirmation, and effect reconciliation.
pub struct McpAppClient(Server);

impl McpAppClient {
    /// Open the same Host-bound Stdio or HTTP transport used for model tools.
    ///
    /// # Errors
    /// Refuses disabled Apps, denied bindings, and failed protocol negotiation.
    pub async fn connect(
        host: Arc<dyn McpHost>,
        run: RunIdentity,
        source: &str,
        limits: McpLimits,
        allowed_hosts: Option<BTreeSet<String>>,
        access: PrivateNetworkAccess,
        cancel: &CancellationToken,
    ) -> Result<Self, SafeFailure> {
        if !host.supports_mcp_apps() {
            return Err(denied());
        }
        Ok(Self(
            Server::connect(
                host,
                run,
                source,
                limits,
                allowed_hosts,
                access,
                None,
                cancel,
                ClientUse::App,
            )
            .await?,
        ))
    }

    #[must_use]
    pub fn identity(&self) -> &McpIdentity {
        &self.0.identity
    }

    /// List app-visible tools, including tools hidden from the model.
    ///
    /// # Errors
    /// Rejects an unauthorized, invalid, or over-budget catalog.
    pub async fn list_tools(&self, cancel: &CancellationToken) -> Result<Vec<Value>, SafeFailure> {
        let server = &self.0;
        if !server.tools {
            return Ok(Vec::new());
        }
        let entries = self
            .catalog("tools/list", "tools", McpUse::Discover, cancel)
            .await?;
        let mut names = BTreeSet::new();
        let mut tools = Vec::new();
        for entry in entries {
            let name = entry["name"]
                .as_str()
                .filter(|name| bounded_id(name))
                .ok_or_else(denied)?;
            if !names.insert(name.to_owned()) {
                return Err(denied());
            }
            if super::catalog::visible_to(&entry, "app") && server.allows(McpUse::Call(name)) {
                tools.push(entry);
            }
        }
        Ok(tools)
    }

    /// Validate and invoke exactly one currently app-visible tool. No tasks or interactive
    /// continuations are negotiated; a nonterminal reply leaves the effect unknown.
    ///
    /// # Errors
    /// Rejects stale permissions, invalid arguments, and unavailable or oversized results.
    /// A failure after dispatch carries its effect disposition.
    pub async fn call_tool(
        &self,
        name: &str,
        arguments: Value,
        cancel: &CancellationToken,
    ) -> Result<Value, SafeFailure> {
        let server = &self.0;
        let tools = self.list_tools(cancel).await?;
        let tool = tools
            .iter()
            .find(|tool| tool["name"] == name)
            .ok_or_else(denied)?;
        let schema = &tool["inputSchema"];
        let invalid = validation_failure;
        if schema["type"] != "object"
            || json_size::compact_bytes(schema, server.client.limits.max_schema_bytes).is_none()
        {
            return Err(invalid());
        }
        let validator = server
            .host
            .schema_compiler()
            .and_then(|compiler| compiler.compile(&fingerprint(schema), schema))
            .ok_or_else(invalid)?;
        if !arguments.is_object() || !validator(&arguments) {
            return Err(invalid());
        }
        let mut request = server.client.message(
            "tools/call",
            json!({"name": name, "arguments": arguments}),
            server.app_capabilities(),
        );
        if server.client.http() {
            request.headers = Mirrored::compile(schema)
                .ok_or_else(invalid)?
                .headers(&arguments)
                .map_err(|_| invalid())?;
        }
        let allowed = || {
            server.host.supports_mcp_apps()
                && server.allows(McpUse::Call(name))
                && !cancel.is_cancelled()
        };
        if !allowed() {
            return Err(denied());
        }
        let value = server
            .client
            .rpc(request, self.deadline(), cancel)
            .await
            .map_err(|fault| {
                let effect = match fault {
                    Fault::Refused | Fault::AddressDenied { dispatched: false } => {
                        EffectDisposition::NotDispatched
                    }
                    Fault::Rpc(_) => terminal(true),
                    _ => EffectDisposition::UnknownEffect,
                };
                with_effect(discovery_failure(fault), effect)
            })?;
        let complete = if server.client.legacy.is_some() {
            value.get("resultType").is_none()
        } else {
            complete(&value)
        };
        let result = complete
            .then(|| ToolCompletion::read(value))
            .flatten()
            .ok_or_else(|| with_effect(super::unavailable(), EffectDisposition::UnknownEffect))?;
        let effect = terminal(result.is_error);
        if !allowed()
            || json_size::compact_bytes(&result.value, server.client.limits.max_result_bytes)
                .is_none()
        {
            return Err(with_effect(super::unavailable(), effect));
        }
        Ok(result.value)
    }

    /// # Errors
    /// Rejects an unauthorized, invalid, or over-budget resource catalog.
    pub async fn list_resources(
        &self,
        cancel: &CancellationToken,
    ) -> Result<Vec<Value>, SafeFailure> {
        self.resources("resources/list", "resources", cancel).await
    }

    /// # Errors
    /// Rejects an unauthorized, invalid, or over-budget template catalog.
    pub async fn list_resource_templates(
        &self,
        cancel: &CancellationToken,
    ) -> Result<Vec<Value>, SafeFailure> {
        self.resources("resources/templates/list", "resourceTemplates", cancel)
            .await
    }

    /// Read an opaque URI through the bound server. This method does not open the URI itself.
    ///
    /// # Errors
    /// Rejects unauthorized reads and invalid or over-budget responses.
    pub async fn read_resource(
        &self,
        uri: &str,
        cancel: &CancellationToken,
    ) -> Result<Value, SafeFailure> {
        let server = &self.0;
        let allowed = || {
            server.resources
                && resource_uri(uri)
                && server.host.supports_mcp_apps()
                && server.allows(McpUse::ResourceRead(uri))
        };
        if !allowed() {
            return Err(denied());
        }
        let result = server
            .rpc(
                "resources/read",
                json!({"uri": uri}),
                false,
                self.deadline(),
                cancel,
            )
            .await
            .map_err(discovery_failure)?;
        if !allowed()
            || (server.client.legacy.is_none() && !complete_cache(&result))
            || !result["contents"].is_array()
            || json_size::compact_bytes(&result, server.client.limits.max_result_bytes).is_none()
        {
            return Err(denied());
        }
        Ok(result)
    }

    /// # Errors
    /// A Stdio process did not confirm cleanup.
    pub async fn close(self) -> Result<(), SafeFailure> {
        self.0
            .client
            .close()
            .await
            .then_some(())
            .ok_or_else(cleanup_failed)
    }

    async fn resources(
        &self,
        method: &str,
        field: &str,
        cancel: &CancellationToken,
    ) -> Result<Vec<Value>, SafeFailure> {
        if !self.0.resources {
            return Ok(Vec::new());
        }
        self.catalog(method, field, McpUse::ResourceCatalog, cancel)
            .await
    }

    async fn catalog(
        &self,
        method: &str,
        field: &str,
        operation: McpUse<'_>,
        cancel: &CancellationToken,
    ) -> Result<Vec<Value>, SafeFailure> {
        let server = &self.0;
        let mut values = Vec::new();
        let mut cursors = BTreeSet::new();
        let mut params = json!({});
        let mut budget = server.client.limits.max_response_bytes;
        let deadline = self.deadline();
        let allowed = || server.host.supports_mcp_apps() && server.allows(operation);
        for _ in 0..server.client.limits.max_pages {
            if !allowed() {
                return Err(denied());
            }
            let mut page = server
                .rpc(method, params, false, deadline, cancel)
                .await
                .map_err(discovery_failure)?;
            if !allowed() || (server.client.legacy.is_none() && !complete_cache(&page)) {
                return Err(denied());
            }
            let size = json_size::compact_bytes(&page, budget).ok_or_else(denied)?;
            budget -= size;
            let Value::Array(entries) = page[field].take() else {
                return Err(denied());
            };
            if entries.len() > server.client.limits.max_entries - values.len() {
                return Err(denied());
            }
            values.extend(entries);
            let Some(cursor) = page.get("nextCursor") else {
                return Ok(values);
            };
            let cursor = cursor
                .as_str()
                .filter(|cursor| bounded_id(cursor) && cursors.insert((*cursor).to_owned()))
                .ok_or_else(denied)?;
            params = json!({"cursor":cursor});
        }
        Err(denied())
    }

    fn deadline(&self) -> Instant {
        limited(None, self.0.client.limits.request_timeout)
    }
}

pub(super) fn resource_uri(uri: &str) -> bool {
    !uri.is_empty() && uri.len() <= 4096 && !uri.chars().any(char::is_control)
}

fn terminal(error: bool) -> EffectDisposition {
    EffectDisposition::Terminal {
        outcome: if error {
            TerminalEffectOutcome::Failed
        } else {
            TerminalEffectOutcome::Succeeded
        },
    }
}

fn with_effect(mut error: SafeFailure, effect: EffectDisposition) -> SafeFailure {
    error.effect = Some(effect);
    error
}
