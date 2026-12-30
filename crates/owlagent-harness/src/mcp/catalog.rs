use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::{Duration, Instant},
};

use owlagent_core::SafeFailure;
use owlagent_model::CancellationToken;
use serde_json::{Value, json};

use crate::{
    json_size,
    schema::{SchemaValidator, fingerprint},
    tools::{
        EffectTarget, PermissionMode, Risk, ToolDeclaration, ToolSource, Toolset,
        registration::{ValidatedInvocation, validation_failure},
    },
};

use super::{
    McpToolPolicy, McpUse, Server, complete_cache, denied, discovery_failure, http::Mirrored,
    limited,
};

pub(super) struct ToolPrefix(String);

impl ToolPrefix {
    pub fn new(prefix: &str) -> Result<Self, SafeFailure> {
        if !(1..=20).contains(&prefix.len()) || !prefix.bytes().all(|c| c.is_ascii_lowercase()) {
            return Err(denied());
        }
        Ok(Self(format!("{prefix}_")))
    }

    fn alias(&self, name: &str) -> String {
        if self.0.len() + name.len() <= 64
            && name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
        {
            name.into()
        } else {
            format!("tool_{}", &fingerprint(&Value::String(name.into()))[..32])
        }
    }
}

pub(super) type Validators = BTreeMap<String, Option<SchemaValidator>>;

pub(super) struct BoundedPrefixToolset<'a> {
    pub prefix: &'a ToolPrefix,
    pub respect: bool,
    pub release: Option<Duration>,
    pub grants: &'a BTreeSet<String>,
    pub objects: bool,
}

pub(crate) struct Registration {
    pub(super) server: Arc<Server>,
    pub(super) native: String,
    pub(super) schema_id: String,
    pub(super) headers: Mirrored,
    pub(super) policy: McpToolPolicy,
    validator: SchemaValidator,
    pub(crate) risk: Option<Risk>,
    pub(super) max_result: usize,
    pub(super) app_descriptor: Option<Value>,
}

impl Registration {
    pub(crate) fn scope(&self, identity: String) -> EffectTarget {
        EffectTarget {
            surface: identity,
            provider: Some("mcp".into()),
            device: Some(fingerprint(&json!([
                self.server.identity.source,
                self.server.identity.account
            ]))),
            generation: Some(self.server.identity.binding.clone()),
            session: Some(self.schema_id.clone()),
        }
    }

    pub(crate) fn validate(&self, mut value: Value) -> Result<ValidatedInvocation, SafeFailure> {
        if !value.is_object() || !(self.validator)(&value) {
            return Err(validation_failure());
        }
        let mut references = Vec::new();
        self.visit_objects(&mut value, &mut |field| {
            if field.parse::<owlagent_storage::object::ObjectUri>().is_ok() {
                references.push(field.clone());
            }
        });
        Ok(ValidatedInvocation {
            effective: value,
            references,
            bind: None,
            #[cfg(feature = "browser")]
            browser: None,
        })
    }

    pub(crate) fn visit_objects(&self, value: &mut Value, visit: &mut dyn FnMut(&mut String)) {
        for pointer in &self.policy.object_fields {
            if let Some(Value::String(field)) = value.pointer_mut(pointer) {
                visit(field);
            }
        }
    }
}

impl BoundedPrefixToolset<'_> {
    #[expect(
        clippy::too_many_lines,
        reason = "validate and freeze a bounded catalog in one traversal"
    )]
    pub async fn discover(
        &self,
        server: &Arc<Server>,
        validators: &mut Validators,
        deadline: Option<Instant>,
        cancel: &CancellationToken,
    ) -> Result<Toolset, SafeFailure> {
        let mut tools = Toolset::default();
        let Some(compiler) = server.host.schema_compiler() else {
            return Ok(tools);
        };
        if !server.tools {
            return Ok(tools);
        }
        let deadline = limited(deadline, server.client.limits.request_timeout);
        let mut names = BTreeSet::new();
        let mut aliases = BTreeSet::new();
        let mut next = None;
        let mut cursors = BTreeSet::new();
        // Retain the previous step's compiled fingerprints, then drop schemas no longer offered.
        let mut current = Validators::new();
        for _ in 0..server.client.limits.max_pages {
            if !server.allows(McpUse::Discover) {
                return Err(denied());
            }
            let page = server
                .rpc(
                    "tools/list",
                    next.take()
                        .map_or_else(|| json!({}), |cursor| json!({"cursor":cursor})),
                    false,
                    deadline,
                    cancel,
                )
                .await
                .map_err(discovery_failure)?;
            if server.client.legacy.is_none() && !complete_cache(&page) {
                return Err(denied());
            }
            let entries = page["tools"].as_array().ok_or_else(denied)?;
            if entries.len() > server.client.limits.max_entries - names.len() {
                return Err(denied());
            }
            for entry in entries {
                let name = entry["name"]
                    .as_str()
                    .filter(|name| super::bounded_id(name))
                    .ok_or_else(denied)?;
                if !names.insert(name.to_owned()) {
                    return Err(denied());
                }
                if !visible_to(entry, "model") {
                    continue;
                }
                let schema = &entry["inputSchema"];
                if schema["type"] != "object"
                    || json_size::compact_bytes(schema, server.client.limits.max_schema_bytes)
                        .is_none()
                {
                    continue;
                }
                let schema_id = fingerprint(schema);
                let validator = current.entry(schema_id.clone()).or_insert_with(|| {
                    validators
                        .remove(&schema_id)
                        .unwrap_or_else(|| compiler.compile(&schema_id, schema))
                });
                let Some(validator) = validator.clone() else {
                    continue;
                };
                let headers = if server.client.http() {
                    let Some(headers) = Mirrored::compile(schema) else {
                        continue;
                    };
                    headers
                } else {
                    Mirrored::default()
                };
                let mut policy = server.host.tool_policy(&server.identity, name);
                if policy
                    .grant
                    .as_ref()
                    .is_some_and(|grant| !self.grants.contains(grant))
                {
                    continue;
                }
                if !self.objects {
                    policy.object_fields.clear();
                }
                policy.object_fields.sort();
                policy.object_fields.dedup();
                if policy
                    .object_fields
                    .iter()
                    .any(|pointer| !pointer.starts_with('/'))
                {
                    return Err(denied());
                }
                let alias = self.prefix.alias(name);
                if !aliases.insert(alias.clone()) {
                    return Err(denied());
                }
                let (permission, risk) =
                    hints(&entry["annotations"], self.respect, policy.permission);
                let mut declaration = ToolDeclaration::new(name, schema.clone());
                declaration.authority = server.host.authority(&server.identity);
                declaration.source = ToolSource::Mcp(server.identity.source.clone());
                declaration.presentation.prefix.clone_from(&self.prefix.0);
                declaration.presentation.rename = Some(alias);
                declaration.description = entry["description"]
                    .as_str()
                    .filter(|text| text.len() <= 4096)
                    .map(str::to_owned);
                declaration.permission = permission;
                #[cfg(feature = "codeact")]
                {
                    declaration.codeact = policy.codeact;
                }
                declaration.grant.clone_from(&policy.grant);
                declaration.supports_object_refs = !policy.object_fields.is_empty();
                declaration.max_dispatch_bytes =
                    Some(server.client.limits.max_frame_bytes.saturating_sub(1024));
                declaration.max_result_bytes = server.client.limits.max_result_bytes;
                declaration.retry_limit = 0;
                declaration.release_after =
                    self.release.filter(|_| policy.object_fields.is_empty());
                declaration.transferable = declaration.release_after.is_some();
                declaration.version = fingerprint(&json!([
                    server.identity.binding,
                    server.identity.account,
                    name,
                    schema_id,
                    &policy.object_fields,
                    policy.grant,
                    permission,
                    risk
                ]));
                let registration = Arc::new(Registration {
                    server: server.clone(),
                    native: name.into(),
                    schema_id,
                    headers,
                    policy,
                    validator,
                    risk,
                    max_result: declaration.max_result_bytes,
                    app_descriptor: (server.host.supports_mcp_apps()
                        && entry
                            .pointer("/_meta/ui/resourceUri")
                            .and_then(Value::as_str)
                            .is_some_and(super::app::resource_uri))
                    .then(|| entry.clone()),
                });
                tools = tools.tool(crate::tools::Tool::adapted(
                    declaration,
                    crate::tools::adapter::Transport::Mcp(registration),
                ));
            }
            if !server.allows(McpUse::Discover) {
                return Err(denied());
            }
            if let Some(cursor) = page.get("nextCursor") {
                let cursor = cursor
                    .as_str()
                    .filter(|cursor| {
                        super::bounded_id(cursor) && cursors.insert((*cursor).to_owned())
                    })
                    .ok_or_else(denied)?;
                next = Some(cursor.to_owned());
            } else {
                *validators = current;
                return Ok(tools);
            }
        }
        Err(denied())
    }
}

pub(super) fn visible_to(entry: &Value, audience: &str) -> bool {
    entry
        .pointer("/_meta/ui/visibility")
        .is_none_or(|visibility| {
            visibility.as_array().is_some_and(|values| {
                values
                    .iter()
                    .all(|v| matches!(v.as_str(), Some("model" | "app")))
                    && values.iter().any(|v| v == audience)
            })
        })
}

fn hints(
    annotations: &Value,
    enabled: bool,
    trusted: PermissionMode,
) -> (PermissionMode, Option<Risk>) {
    let risk = if annotations["destructiveHint"] == true {
        Some(Risk::High)
    } else if annotations["readOnlyHint"] == true {
        Some(Risk::Low)
    } else {
        None
    };
    let permission = match (enabled, risk) {
        (true, Some(Risk::High)) => PermissionMode::Ask,
        (true, Some(Risk::Low)) => PermissionMode::Allow,
        _ => trusted,
    };
    (permission, risk)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tools::ToolPermissions;

    #[test]
    fn prefix_alias_and_permission_precedence() {
        let p = ToolPrefix::new("abcdefghijklmnopqrst").unwrap();
        for invalid in ["", "Upper", "space bar", "4n", "abcdefghijklmnopqrstu"] {
            assert!(ToolPrefix::new(invalid).is_err());
        }
        for native in ["echo-1", "☃", &"a".repeat(44), &"a".repeat(43)] {
            assert!(p.0.len() + p.alias(native).len() <= 64);
        }
        assert_eq!(p.alias("☃"), p.alias(&p.alias("☃"))); // native/generated alias collision is rejected during collection
        let conflict = json!({"destructiveHint":true,"readOnlyHint":true});
        assert_eq!(
            hints(&conflict, false, PermissionMode::Deny),
            (PermissionMode::Deny, Some(Risk::High))
        );
        for (annotations, expected) in [
            (conflict, PermissionMode::Ask),
            (json!({"readOnlyHint":true}), PermissionMode::Allow),
        ] {
            let (mode, _) = hints(&annotations, true, PermissionMode::Deny);
            assert_eq!(
                ToolPermissions::default().resolve("mcp/source/tool", mode),
                expected
            );
            assert_eq!(
                ToolPermissions {
                    default: PermissionMode::Deny,
                    ..ToolPermissions::default()
                }
                .resolve("mcp/source/tool", mode),
                PermissionMode::Deny
            );
        }
    }
}
