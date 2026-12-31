use std::{
    any::TypeId,
    collections::{BTreeMap, BTreeSet},
};

use owlagent_core::SafeFailure;
use owlagent_model::{ToolDefinition, TransientInstruction};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::capability::CapabilityId;

use super::{
    DeferredRoute, ExternalDelivery, PermissionMode, ToolOverride, ToolPermissions, ToolSource,
    registration::{RegisteredTool, binding},
    search::{Control, Directory, DirectoryEntry, INSTRUCTION},
};

pub(crate) const DEFINITION_GATE: &str = "definition_gate";
pub(crate) const NATIVE_OWNER: &str = "owlagent.agent";

#[derive(Clone)]
pub(crate) struct Candidate {
    pub(crate) tool: RegisteredTool,
    pub(crate) owner: CapabilityId,
    pub(crate) allows_dependencies: bool,
    pub(crate) allows_objects: bool,
    pub(crate) grant_declared: bool,
}

pub(crate) struct Target {
    pub(crate) candidate: Candidate,
    pub(crate) identity: String,
    pub(crate) permission: PermissionMode,
    name: String,
    local: String,
}

/// Frozen resolution and provider projection for one issuing response. The directory and
/// direct routes point to the same candidate, preserving its owner and policy identity.
pub struct PreparedSurface {
    targets: Vec<Target>,
    direct: BTreeMap<String, usize>,
    gated: BTreeMap<String, usize>,
    grouped: BTreeMap<(String, String), usize>,
    controls: BTreeMap<&'static str, Control>,
    directory: Directory,
    #[cfg(feature = "codeact")]
    codeact: Option<CodeActDirectory>,
    tools: Vec<ToolDefinition>,
    instructions: Vec<TransientInstruction>,
    outputs: BTreeMap<String, Value>,
}

#[derive(Clone, Copy, Default)]
pub(crate) struct SurfaceExecution {
    pub(crate) local: bool,
    pub(crate) deferred: bool,
    pub(crate) external: bool,
}

impl PreparedSurface {
    pub(crate) fn view(
        &self,
        authorized: impl Fn(&Target) -> bool,
    ) -> crate::capability::SurfaceView {
        crate::capability::SurfaceView {
            tools: self.tools.iter().map(|d| d.name().to_owned()).collect(),
            targets: self
                .targets
                .iter()
                .filter(|target| {
                    target.permission != PermissionMode::Deny
                        && target.candidate.tool.declaration.authority
                            == super::DefinitionAuthority::Operator
                        && authorized(target)
                })
                .map(|target| crate::capability::SurfaceTarget {
                    identity: target.identity.clone(),
                    owner: target.candidate.owner.clone(),
                    local: target.local.clone(),
                    declaration: {
                        let mut declaration = target.candidate.tool.declaration.clone();
                        if let Some(entry) = self.directory.entry(&target.name) {
                            declaration.description.clone_from(&entry.description);
                            declaration.schema.clone_from(&entry.definition);
                            declaration
                                .presentation
                                .instructions
                                .clone_from(&entry.guidance);
                        }
                        declaration
                    },
                })
                .collect(),
        }
    }

    #[expect(
        clippy::too_many_lines,
        reason = "freeze guidance and route ownership together"
    )]
    pub(crate) fn freeze(
        candidates: Vec<Candidate>,
        permissions: &ToolPermissions,
        dependencies: TypeId,
        outputs: &[ToolDefinition],
        execution: SurfaceExecution,
    ) -> Result<Self, SafeFailure> {
        let outputs: BTreeMap<_, _> = outputs
            .iter()
            .filter_map(|tool| Some((tool.name().to_owned(), tool.input_schema()?.clone())))
            .collect();
        let targets = collect(
            candidates,
            permissions,
            dependencies,
            outputs.keys().cloned().collect(),
            execution.deferred,
        )?;
        let superseded = superseded(&targets)?;
        let mut surface = Self {
            targets: Vec::new(),
            direct: BTreeMap::new(),
            gated: BTreeMap::new(),
            grouped: BTreeMap::new(),
            controls: BTreeMap::new(),
            directory: Directory::default(),
            #[cfg(feature = "codeact")]
            codeact: None,
            tools: Vec::new(),
            instructions: Vec::new(),
            outputs,
        };
        let mut entries = Vec::new();
        #[cfg(feature = "browser")]
        let mut browser_guidance = false;
        let mut surviving_groups = BTreeMap::new();
        for (index, target) in targets.into_iter().enumerate() {
            if superseded.contains(&index) {
                continue;
            }
            let candidate = &target.candidate;
            let d = &candidate.tool.declaration;
            candidate.tool.check()?;
            if !candidate.grant_declared {
                return Err(binding("tool_grant_undeclared"));
            }
            if d.supports_object_refs && !candidate.allows_objects {
                return Err(binding("object_export_owner_denied"));
            }
            if let Some((_, delivery)) = candidate.tool.external_contract() {
                if matches!(
                    target.permission,
                    PermissionMode::Ask | PermissionMode::Review
                ) {
                    return Err(binding("external_tool_permission_unsupported"));
                }
                if delivery == ExternalDelivery::Asynchronous && !execution.external {
                    return Err(binding("external_execution_binding_required"));
                }
            } else if !execution.local && !candidate.tool.is_live_overlay() {
                return Err(binding("tool_execution_binding_required"));
            }
            let index = surface.targets.len();
            let guidance = d.presentation.instructions.as_ref();
            #[cfg(feature = "browser")]
            let guidance = if candidate.tool.is_browser()
                && d.authority == super::DefinitionAuthority::Operator
            {
                if !browser_guidance {
                    surface.instructions.push(TransientInstruction::text(
                        crate::capability::browser::OPERATION_GUIDANCE,
                    ));
                    browser_guidance = true;
                }
                // One instruction for the surface, not one copy in every directory entry.
                None
            } else {
                guidance
            };
            if d.authority != super::DefinitionAuthority::Operator {
                #[cfg(feature = "codeact")]
                if candidate.tool.codeact_runner().is_some() {
                    return Err(binding("invalid_definition_gate_target"));
                }
                if d.presentation.group.is_some()
                    || d.defer_loading
                    || !candidate.tool.is_local()
                    || target.name == DEFINITION_GATE
                {
                    return Err(binding("invalid_definition_gate_target"));
                }
                surface.gated.insert(target.name.clone(), index);
            } else if let Some(group) = &d.presentation.group {
                #[cfg(feature = "codeact")]
                if candidate.tool.codeact_runner().is_some() {
                    return Err(binding("grouped_codeact_runner"));
                }
                surface
                    .grouped
                    .insert((group.name.clone(), target.local.clone()), index);
                surviving_groups.insert(group.name.clone(), group.description.clone());
                entries.push(DirectoryEntry {
                    identity: target.identity.clone(),
                    owner: candidate.owner.as_str().into(),
                    group: group.name.clone(),
                    local: target.local.clone(),
                    canonical: target.name.clone(),
                    version: d.version.clone(),
                    definition: d.schema.clone(),
                    description: d.description.clone(),
                    guidance: guidance.cloned(),
                });
            } else {
                surface.direct.insert(target.name.clone(), index);
                surface.tools.push(d.projection(target.name.clone()));
                if let Some(guidance) = guidance {
                    surface
                        .instructions
                        .push(TransientInstruction::text(guidance));
                }
            }
            surface.targets.push(target);
        }
        surface.freeze_controls(entries, surviving_groups)?;
        Ok(surface)
    }

    fn freeze_controls(
        &mut self,
        entries: Vec<DirectoryEntry>,
        surviving_groups: BTreeMap<String, String>,
    ) -> Result<(), SafeFailure> {
        if !self.gated.is_empty() {
            if self.direct.contains_key(DEFINITION_GATE)
                || self.outputs.contains_key(DEFINITION_GATE)
            {
                return Err(binding("definition_gate_conflict"));
            }
            self.tools.push(ToolDefinition::Function {
                name: DEFINITION_GATE.into(),
                description: Some("Call a listed data-defined tool by name with its JSON object arguments.".into()),
                input_schema: json!({
                    "type":"object", "properties":{"tool_name":{"type":"string"},"args_json":{"type":"string"}},
                    "required":["tool_name","args_json"], "additionalProperties":false
                }),
                strict: owlagent_model::Strictness::Auto,
                defer_loading: false,
            });
        }
        #[cfg(feature = "codeact")]
        self.freeze_codeact(&entries, &surviving_groups)?;
        self.directory = Directory::new(entries, surviving_groups);
        if !self.directory.is_empty() {
            if Control::ALL.iter().any(|control| {
                self.direct.contains_key(control.name())
                    || self.outputs.contains_key(control.name())
            }) {
                return Err(binding("tool_control_conflict"));
            }
            for control in Control::ALL {
                self.controls.insert(control.name(), control);
                self.tools.push(control.projection());
            }
            self.instructions
                .push(TransientInstruction::text(INSTRUCTION));
        }
        Ok(())
    }

    pub(crate) fn is_gate(&self, name: &str) -> bool {
        !self.gated.is_empty() && name == DEFINITION_GATE
    }
    pub(crate) fn gated(&self, name: &str) -> Option<&Target> {
        self.gated.get(name).map(|index| &self.targets[*index])
    }
    pub(crate) fn definition_data(&self) -> impl Iterator<Item = crate::run::ContextBlock> + '_ {
        self.gated.iter().map(|(name, index)| {
            let target = &self.targets[*index];
            let d = &target.candidate.tool.declaration;
            let data = json!({
                "source": target.candidate.owner.as_str(),
                "authority": d.authority,
                "tool_name": name,
                "description": d.description,
                "input_schema": d.schema,
                "return_schema": d.return_schema,
                "guidance": d.presentation.instructions,
            });
            crate::run::ContextBlock::new(
                format!("definition:{name}"),
                owlagent_core::ContextGroup::Tools,
                data.to_string(),
                crate::run::ContextRetention::Required,
            )
        })
    }
    pub(crate) fn direct(&self, name: &str) -> Option<&Target> {
        self.direct.get(name).map(|index| &self.targets[*index])
    }
    pub(crate) fn member(&self, group: String, name: String) -> Option<&Target> {
        self.grouped
            .get(&(group, name))
            .map(|index| &self.targets[*index])
    }
    pub(crate) fn control(&self, name: &str) -> Option<Control> {
        self.controls.get(name).copied()
    }
    pub(crate) fn has_targets(&self) -> bool {
        !self.targets.is_empty()
    }

    /// The provider projection does not identify the actual callable behind a direct or proxy name.
    /// This separate digest binds accepted routes; compiled behavior changes use the tool version.
    pub(crate) fn route_digest(&self) -> String {
        let direct: Vec<_> = self
            .direct
            .iter()
            .map(|(name, index)| (name, self.targets[*index].contract()))
            .collect();
        let grouped: Vec<_> = self
            .grouped
            .iter()
            .map(|(pair, index)| (pair, self.targets[*index].contract()))
            .collect();
        let gated: Vec<_> = self
            .gated
            .iter()
            .map(|(name, index)| (name, self.targets[*index].contract()))
            .collect();
        let routes =
            serde_json::to_vec(&(direct, grouped, gated)).expect("tool routes are serializable");
        hex::encode(Sha256::digest(routes))
    }

    #[cfg(feature = "codeact")]
    fn freeze_codeact(
        &mut self,
        entries: &[DirectoryEntry],
        groups: &BTreeMap<String, String>,
    ) -> Result<(), SafeFailure> {
        if self
            .targets
            .iter()
            .any(|target| target.candidate.tool.codeact_runner().is_some())
        {
            self.codeact = Some(CodeActDirectory::freeze(
                &self.targets,
                entries,
                groups,
                &self.outputs,
            )?);
        }
        Ok(())
    }

    #[cfg(feature = "codeact")]
    pub(crate) fn codeact(&self) -> &CodeActDirectory {
        self.codeact.as_ref().expect("runner has frozen directory")
    }

    pub(crate) fn output(&self, name: &str) -> bool {
        self.outputs.contains_key(name)
    }
    pub(crate) fn output_contract(&self, names: impl Iterator<Item = String>) -> Option<String> {
        let selected: Vec<_> = names
            .map(|name| {
                let schema = self.outputs.get(&name);
                (name, schema)
            })
            .collect();
        (!selected.is_empty()).then(|| {
            hex::encode(Sha256::digest(
                serde_json::to_vec(&selected).expect("output schema serializes"),
            ))
        })
    }

    pub(crate) fn tools(&self) -> &[ToolDefinition] {
        &self.tools
    }
    pub(crate) fn instructions(&self) -> &[TransientInstruction] {
        &self.instructions
    }
    pub(crate) fn directory(&self) -> &Directory {
        &self.directory
    }
}

/// Collect operator-authored guidance for an outbound Host tool session. Prepared routes
/// can be direct or grouped; external MCP servers never contribute instructions here.
#[must_use]
pub fn collect_host_toolset_instructions(surface: &PreparedSurface) -> Vec<String> {
    collect_host_toolset_instructions_from_declarations(
        surface
            .targets
            .iter()
            .map(|target| (&target.candidate.tool.declaration, target.permission)),
        !surface.controls.is_empty(),
    )
}

/// Collect the same guidance for a Host-built tool surface, using effective permissions.
/// Set `has_search_controls` only if the Host publishes `ToolSearch` controls to the peer.
#[must_use]
pub fn collect_host_toolset_instructions_from_declarations<'a>(
    declarations: impl IntoIterator<Item = (&'a super::ToolDeclaration, PermissionMode)>,
    has_search_controls: bool,
) -> Vec<String> {
    let mut seen = BTreeSet::new();
    declarations
        .into_iter()
        .filter_map(|(d, permission)| {
            (permission != PermissionMode::Deny
                && d.authority == super::DefinitionAuthority::Operator
                && !matches!(d.source, ToolSource::Mcp(_)))
            .then_some(d.presentation.instructions.as_deref())
            .flatten()
        })
        .chain(has_search_controls.then_some(INSTRUCTION))
        .filter(|text| !text.is_empty() && seen.insert(*text))
        .map(str::to_owned)
        .collect()
}

#[cfg(feature = "codeact")]
pub(crate) struct CodeActDirectory {
    pub directory: Directory,
    pub direct: BTreeMap<String, (String, Value)>,
    pub eligible: BTreeSet<String>,
    pub outputs: BTreeMap<String, Value>,
}

#[cfg(feature = "codeact")]
impl CodeActDirectory {
    fn freeze(
        targets: &[Target],
        entries: &[DirectoryEntry],
        groups: &BTreeMap<String, String>,
        outputs: &BTreeMap<String, Value>,
    ) -> Result<Self, SafeFailure> {
        use super::OrderingPolicy;
        let mut names = BTreeMap::new();
        let mut insert = |name: &str, identity: &str| -> Result<(), SafeFailure> {
            let normalized = name
                .chars()
                .map(|ch| {
                    if ch.is_ascii_alphanumeric() {
                        ch.to_ascii_lowercase()
                    } else {
                        '_'
                    }
                })
                .collect::<String>();
            if names
                .insert(normalized, identity.to_owned())
                .is_some_and(|prior| prior != identity)
            {
                return Err(binding("codeact_tool_name_conflict"));
            }
            Ok(())
        };
        for reserved in [
            "run_code",
            "run_program",
            "store",
            "load",
            "forget",
            "print",
            "submit",
            "catalog",
            "call",
        ] {
            insert(reserved, "@reserved")?;
        }
        for control in Control::ALL {
            insert(control.name(), "@reserved")?;
        }
        let mut direct = BTreeMap::new();
        let mut eligible = BTreeSet::new();
        for target in targets {
            let tool = &target.candidate.tool;
            // This runner never reserves a Thread barrier; callback ordering is runner-local.
            if tool.declaration.authority != super::DefinitionAuthority::Operator
                || !tool.codeact_eligible()
                || target.permission == PermissionMode::Deny
                || tool.declaration.ordering == OrderingPolicy::Barrier
            {
                continue;
            }
            insert(&target.name, &target.identity)?;
            if tool.declaration.presentation.group.is_none() {
                insert(&tool.declaration.name, &target.identity)?;
                direct.insert(
                    target.name.clone(),
                    (target.name.clone(), tool.declaration.schema.clone()),
                );
            }
            eligible.insert(target.identity.clone());
        }
        for name in outputs.keys() {
            insert(name, &format!("output:{name}"))?;
        }
        let entries: Vec<_> = entries
            .iter()
            .filter(|entry| eligible.contains(&entry.identity))
            .cloned()
            .collect();
        let groups = groups
            .iter()
            .filter(|(group, _)| entries.iter().any(|entry| &entry.group == *group))
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect();
        Ok(Self {
            directory: Directory::new(entries, groups),
            direct,
            eligible,
            outputs: outputs.clone(),
        })
    }
}

impl Target {
    pub(crate) fn route(&self) -> DeferredRoute {
        let authority = self.candidate.tool.declaration.authority;
        if authority != super::DefinitionAuthority::Operator {
            return DeferredRoute::Gate {
                visible_name: self.name.clone(),
                authority,
            };
        }
        self.candidate
            .tool
            .declaration
            .presentation
            .group
            .as_ref()
            .map_or_else(
                || DeferredRoute::Direct {
                    name: self.name.clone(),
                },
                |group| DeferredRoute::Member {
                    group: group.name.clone(),
                    name: self.local.clone(),
                },
            )
    }

    pub(crate) fn contract(&self) -> Value {
        let candidate = &self.candidate;
        let tool = &candidate.tool;
        let d = &tool.declaration;
        let contract = json!({
            "owner": candidate.owner.as_str(), "identity": self.identity,
            "source": d.source, "authority": d.authority, "metadata": d.metadata,
            "return_schema": d.return_schema, "strict": d.strict, "defer_loading": d.defer_loading,
            "description": d.description, "name": d.name, "version": d.version, "schema": d.schema,
            "presentation": d.presentation, "permission": self.permission,
            "approval_required": d.approval_required, "grant": d.grant,
            "local_handler": tool.is_local(), "uses_dependencies": tool.dependencies.is_some(),
            "external": tool.external_contract().map(|(contract, delivery)| json!({
                "version": contract.version, "delivery": delivery, "result": contract.return_schema,
            })),
            "ordering": d.ordering, "transferable": d.transferable, "release_after": d.release_after,
            "retry_limit": d.retry_limit, "required": d.required,
            "object_fields": tool.fields, "supports_object_refs": d.supports_object_refs,
            "max_dispatch_bytes": d.max_dispatch_bytes, "max_result_bytes": d.max_result_bytes,
        });
        #[cfg(feature = "codeact")]
        let contract = match d.codeact {
            crate::capability::codeact::CodeActToolPolicy::Excluded => contract,
            policy @ crate::capability::codeact::CodeActToolPolicy::Inline => {
                let mut contract = contract;
                contract["codeact"] = json!(policy);
                contract
            }
        };
        contract
    }
}

pub(crate) fn apply_overrides(
    candidates: &mut [Candidate],
    overrides: &BTreeMap<String, ToolOverride>,
) {
    for candidate in candidates {
        let declaration = &mut candidate.tool.declaration;
        let identity = identity(
            &declaration.source,
            &declaration.name,
            declaration.managed_id.as_deref(),
        );
        if let Some(rule) = identity.as_ref().ok().and_then(|id| overrides.get(id)) {
            if let Some(defer) = rule.defer {
                declaration.defer = defer;
            }
            if let Some(presentation) = &rule.presentation {
                declaration.presentation = presentation.clone();
            }
        }
    }
}

fn collect(
    candidates: Vec<Candidate>,
    permissions: &ToolPermissions,
    dependencies: TypeId,
    mut names: BTreeSet<String>,
    deferred_supported: bool,
) -> Result<Vec<Target>, SafeFailure> {
    let mut targets = Vec::new();
    let mut ids = BTreeSet::new();
    let mut pairs = BTreeSet::new();
    let mut groups = BTreeMap::new();
    for mut candidate in candidates {
        let is_local = candidate.tool.is_local();
        let declaration = &mut candidate.tool.declaration;
        let identity = identity(
            &declaration.source,
            &declaration.name,
            declaration.managed_id.as_deref(),
        );
        if declaration.defer && !deferred_supported {
            continue;
        }
        let identity = identity?;
        let mut permission = permissions.resolve(&identity, declaration.permission);
        if declaration.approval_required && permission == PermissionMode::Allow {
            permission = PermissionMode::Ask;
        }
        if !ids.insert(identity.clone()) {
            return Err(binding("duplicate_tool_identity"));
        }
        if candidate.owner.as_str().is_empty() {
            return Err(binding("tool_owner_required"));
        }
        if candidate
            .tool
            .dependencies
            .is_some_and(|ty| !candidate.allows_dependencies || ty != dependencies)
        {
            return Err(binding("tool_dependencies_mismatch"));
        }
        let presentation = &declaration.presentation;
        let local = presentation
            .rename
            .clone()
            .unwrap_or_else(|| declaration.name.clone());
        if local.is_empty() {
            return Err(binding("invalid_tool_name"));
        }
        let name = if let Some(group) = &presentation.group {
            if !valid_group(&group.name)
                || group.description.trim().is_empty()
                || group.description.chars().count() > 512
                || (!is_local && matches!(declaration.source, ToolSource::Mcp(_)))
            {
                return Err(binding("invalid_tool_group"));
            }
            if groups
                .insert(group.name.clone(), group.description.clone())
                .is_some_and(|before| before != group.description)
                || !pairs.insert((group.name.clone(), local.clone()))
            {
                return Err(binding("conflicting_tool_group"));
            }
            format!(
                "{}{}__{local}",
                presentation.prefix,
                group.name.replace('_', "_u")
            )
        } else {
            format!("{}{local}", presentation.prefix)
        };
        if matches!(declaration.source, ToolSource::Mcp(_))
            && (name.len() > 64
                || !name
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-')))
        {
            return Err(binding("invalid_mcp_tool_name"));
        }
        if !names.insert(name.clone()) {
            return Err(binding("duplicate_tool_name"));
        }
        let eligible = declaration.managed_id.is_some()
            && is_local
            && !matches!(declaration.source, ToolSource::Mcp(_));
        if !eligible && !declaration.superseded_by_tool_ids.is_empty() {
            return Err(binding("invalid_tool_supersession"));
        }
        targets.push(Target {
            candidate,
            identity,
            permission,
            name,
            local,
        });
    }
    Ok(targets)
}

fn superseded(targets: &[Target]) -> Result<BTreeSet<usize>, SafeFailure> {
    let eligible: BTreeMap<_, _> = targets
        .iter()
        .enumerate()
        .filter_map(|(index, target)| {
            let tool = &target.candidate.tool;
            (tool.is_local() && !matches!(tool.declaration.source, ToolSource::Mcp(_)))
                .then_some(tool.declaration.managed_id.as_deref())
                .flatten()
                .map(|id| (id, index))
        })
        .collect();
    let mut edges = vec![Vec::new(); targets.len()];
    let mut incoming = vec![0; targets.len()];
    let mut removed = BTreeSet::new();
    for (from, target) in targets.iter().enumerate() {
        let mut seen = BTreeSet::new();
        for id in &target.candidate.tool.declaration.superseded_by_tool_ids {
            if !seen.insert(id) || id.is_empty() {
                return Err(binding("invalid_tool_supersession"));
            }
            if let Some(&to) = eligible.get(id.as_str()) {
                removed.insert(from);
                edges[from].push(to);
                incoming[to] += 1;
            }
        }
    }
    let mut ready: Vec<_> = incoming
        .iter()
        .enumerate()
        .filter_map(|(index, count)| (*count == 0).then_some(index))
        .collect();
    let mut visited = 0;
    while let Some(index) = ready.pop() {
        visited += 1;
        for &to in &edges[index] {
            incoming[to] -= 1;
            if incoming[to] == 0 {
                ready.push(to);
            }
        }
    }
    if visited != targets.len() {
        return Err(binding("tool_supersession_cycle"));
    }
    Ok(removed)
}

fn valid_group(group: &str) -> bool {
    let mut bytes = group.bytes();
    group.len() <= 32
        && !group.contains("__")
        && bytes.next().is_some_and(|byte| byte.is_ascii_alphabetic())
        && bytes.all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
}

pub(crate) fn identity(
    source: &ToolSource,
    original: &str,
    managed: Option<&str>,
) -> Result<String, SafeFailure> {
    if original.is_empty()
        || matches!(source, ToolSource::Named(name) | ToolSource::Mcp(name) if name.is_empty())
    {
        return Err(binding("invalid_tool_identity"));
    }
    let (prefix, source) = match source {
        ToolSource::Native => ("tool", "native"),
        ToolSource::Named(name) => ("tool", name.as_str()),
        ToolSource::Mcp(name) => ("mcp", name.as_str()),
    };
    if let Some(managed) = managed {
        if managed.is_empty() || prefix == "mcp" {
            return Err(binding("invalid_tool_identity"));
        }
        return Ok(managed.into());
    }
    Ok(format!("{prefix}/{}/{}", encode(source), encode(original)))
}

fn encode(segment: &str) -> String {
    const HEX: &[u8] = b"0123456789ABCDEF";
    let mut result = String::with_capacity(segment.len());
    for byte in segment.bytes() {
        if byte.is_ascii_alphanumeric() || b"._~-".contains(&byte) {
            result.push(char::from(byte));
        } else {
            result.push('%');
            result.push(char::from(HEX[usize::from(byte >> 4)]));
            result.push(char::from(HEX[usize::from(byte & 15)]));
        }
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    use serde_json::{Value, json};

    use crate::tools::{Tool, ToolDeclaration, ToolGroup};

    fn candidate(name: &str, replacement: Option<&str>) -> Candidate {
        let mut declaration = ToolDeclaration::new(name, json!({"type":"object"}));
        declaration.managed_id = Some(format!("managed/{name}"));
        declaration.superseded_by_tool_ids = replacement
            .into_iter()
            .map(|name| format!("managed/{name}"))
            .collect();
        let tool = Tool::<()>::raw_standalone(
            declaration,
            Ok::<Value, _>,
            None,
            |_, _| Box::pin(async { Ok(()) }),
            |()| Ok(Vec::new()),
        );
        Candidate {
            tool: tool.erased,
            owner: CapabilityId::new(NATIVE_OWNER),
            allows_dependencies: true,
            allows_objects: true,
            grant_declared: true,
        }
    }

    fn freeze(candidates: Vec<Candidate>) -> Result<PreparedSurface, SafeFailure> {
        PreparedSurface::freeze(
            candidates,
            &ToolPermissions::default(),
            TypeId::of::<()>(),
            &[],
            SurfaceExecution {
                local: true,
                ..Default::default()
            },
        )
    }

    #[test]
    fn host_guidance_deduplicates_operator_routes_and_excludes_mcp() {
        let mut direct = candidate("direct", None);
        direct.tool.declaration.presentation.instructions = Some("shared".into());
        let mut grouped = candidate("grouped", None);
        grouped.tool.declaration.presentation.instructions = Some("shared".into());
        grouped.tool.declaration.presentation.group = Some(ToolGroup {
            name: "some_group".into(),
            description: "Group".into(),
        });
        let mut external = candidate("external", None);
        external.tool.declaration.source = ToolSource::Mcp("peer".into());
        external.tool.declaration.managed_id = None;
        external.tool.declaration.presentation.instructions = Some("peer guidance".into());
        let surface = freeze(vec![direct, grouped.clone(), external]).unwrap();
        assert_eq!(
            collect_host_toolset_instructions(&surface),
            ["shared", INSTRUCTION]
        );
        assert_eq!(
            collect_host_toolset_instructions(&freeze(vec![grouped]).unwrap()),
            ["shared", INSTRUCTION]
        );
    }

    #[test]
    fn supersession_uses_pruned_snapshot_without_repairing_conflicts() {
        let a = candidate("a", Some("b"));
        let b = candidate("b", Some("c"));
        let c = candidate("c", None);
        let surface = freeze(vec![a.clone(), b.clone(), c.clone()]).unwrap();
        assert!(surface.direct("a").is_none());
        assert!(surface.direct("b").is_none());
        assert!(surface.direct("c").is_some());

        let mut deferred = b;
        deferred.tool.declaration.defer = true;
        deferred.tool.declaration.presentation.instructions =
            Some("unavailable instruction".into());
        let surface = freeze(vec![a.clone(), deferred, c.clone()]).unwrap();
        assert!(surface.direct("a").is_some());
        assert_eq!(surface.instructions(), []);
        assert_eq!(
            freeze(vec![a.clone(), candidate("b", Some("a"))])
                .err()
                .unwrap()
                .code,
            "tool_supersession_cycle"
        );
        assert_eq!(
            freeze(vec![candidate("a", Some("a"))]).err().unwrap().code,
            "tool_supersession_cycle"
        );
        let mut conflict = candidate("b", None);
        conflict.tool.declaration.presentation.rename = Some("a".into());
        assert_eq!(
            freeze(vec![a.clone(), conflict]).err().unwrap().code,
            "duplicate_tool_name"
        );
        assert_eq!(
            freeze(vec![a.clone(), a]).err().unwrap().code,
            "duplicate_tool_identity"
        );
    }

    #[test]
    fn grouped_underscore_names_resolve_only_through_the_frozen_table() {
        let member = |name, group: &str| {
            let mut c = candidate(name, None);
            c.tool.declaration.presentation.group = Some(ToolGroup {
                name: group.into(),
                description: "Group details".into(),
            });
            c.tool.declaration.presentation.rename = Some("read_one".into());
            c.tool.declaration.presentation.prefix = "prefix_".into();
            c
        };
        let left = member("a", "sys_io");
        let right = member("b", "sysio_");
        let surface = freeze(vec![left.clone(), right.clone(), candidate("direct", None)]).unwrap();
        let left_target = surface.member("sys_io".into(), "read_one".into()).unwrap();
        let right_target = surface.member("sysio_".into(), "read_one".into()).unwrap();
        assert_eq!(left_target.name, "prefix_sys_uio__read_one");
        assert_eq!(right_target.name, "prefix_sysio_u__read_one");
        assert!(surface.direct(&left_target.name).is_none());
        assert!(surface.direct("direct").is_some());
        assert_eq!(surface.tools().len(), 6);
        for schema in surface
            .tools()
            .iter()
            .filter(|spec| surface.direct(spec.name()).is_none())
        {
            let encoded = schema.input_schema().unwrap().to_string();
            assert!(!encoded.contains("sys_io"));
            assert!(!encoded.contains("read_one"));
        }
        assert_eq!(
            freeze(vec![left, right, candidate("list_tools", None)])
                .err()
                .unwrap()
                .code,
            "tool_control_conflict"
        );
        assert_eq!(
            freeze(vec![member("a", "bad__group")]).err().unwrap().code,
            "invalid_tool_group"
        );
    }

    #[test]
    fn canonical_identity_preserves_exact_utf8() {
        let source = ToolSource::Named("a/b".into());
        assert_eq!(
            identity(&source, "%*/é", None).unwrap(),
            "tool/a%2Fb/%25%2A%2F%C3%A9"
        );
        assert_eq!(
            identity(&source, "e\u{301}", None).unwrap(),
            "tool/a%2Fb/e%CC%81"
        );
        assert_eq!(identity(&source, "name", Some("m/a.β")).unwrap(), "m/a.β");
    }
}
