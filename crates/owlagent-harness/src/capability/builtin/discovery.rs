use super::{block, decode, encode, error};
use crate::{
    capability::{
        ApprovedCall, Binding, BoundCapability, Call, Capability, CapabilityId, HookFuture,
        HookPhase, Namespace, RunFact, RunView, StateCodec, SurfaceTarget,
    },
    run::{BindContext, ContextContribution},
    tools::{Inventory, ToolGroup, ToolsetLayer},
};
use owlagent_core::{CallDisposition, CallKey, ContextGroup, Message, ResponsePart, SafeFailure};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex},
};

/// Presentation rules use original registration names; saved entries use policy identities.
#[derive(Clone)]
pub struct ToolDiscoveryCapability {
    pub groups: BTreeMap<String, ToolGroup>,
    pub defer_loading: BTreeSet<String>,
    pub max_entries: usize,
    pub max_state_bytes: usize,
    pub max_projection_bytes: usize,
}
impl Default for ToolDiscoveryCapability {
    fn default() -> Self {
        Self {
            groups: BTreeMap::new(),
            defer_loading: BTreeSet::new(),
            max_entries: 32,
            max_state_bytes: 128 * 1024,
            max_projection_bytes: 64 * 1024,
        }
    }
}
impl ToolsetLayer for ToolDiscoveryCapability {
    fn apply<'a>(&'a self, _: RunView<'a>, inventory: &'a mut Inventory) -> HookFuture<'a, ()> {
        Box::pin(async move {
            let rules: Vec<_> = inventory
                .iter()
                .map(|(h, _, d)| {
                    (
                        h,
                        self.groups.get(&d.name),
                        self.defer_loading.contains(&d.name),
                    )
                })
                .collect();
            for (handle, group, defer) in rules {
                if let Some(group) = group {
                    inventory.set_group(handle, Some(group.clone()))?;
                }
                if defer {
                    inventory.set_defer_loading(handle, true)?;
                }
            }
            Ok(())
        })
    }
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Entry {
    owner: CapabilityId,
    identity: String,
    source: Value,
    version: String,
    call: CallKey,
    pending: bool,
}
impl Entry {
    fn matches(&self, t: &SurfaceTarget) -> bool {
        t.owner == self.owner
            && t.identity == self.identity
            && t.declaration.version == self.version
            && json!(t.declaration.source) == self.source
    }
}
impl StateCodec for ToolDiscoveryCapability {
    fn version(&self) -> u32 {
        1
    }
    fn validate(&self, ns: &Namespace) -> Result<(), SafeFailure> {
        if decode::<Vec<Entry>>(ns, self.max_state_bytes)?.len() > self.max_entries {
            return Err(error("discovery_state_limit"));
        }
        Ok(())
    }
}
impl Capability for ToolDiscoveryCapability {
    owner!("tool_discovery");
    fn state_codec(&self) -> Option<Arc<dyn StateCodec>> {
        Some(Arc::new(self.clone()))
    }
    fn bind(self: Arc<Self>, ctx: BindContext<'_>) -> Result<Binding, SafeFailure> {
        if self.max_state_bytes < 2 {
            return Err(error("discovery_state_limit"));
        }
        let entries = ctx
            .state()
            .map(|s| decode(s, self.max_state_bytes))
            .transpose()?
            .unwrap_or_default();
        Ok(Binding::new(Directory {
            layers: [self.clone()],
            policy: self,
            state: Mutex::new(WorkingSet {
                entries,
                ..Default::default()
            }),
        }))
    }
}
struct Directory {
    layers: [Arc<dyn ToolsetLayer>; 1],
    policy: Arc<ToolDiscoveryCapability>,
    state: Mutex<WorkingSet>,
}
#[derive(Default)]
struct WorkingSet {
    entries: Vec<Entry>,
    targets: Arc<[SurfaceTarget]>,
}
impl BoundCapability for Directory {
    fn uses_surface_targets(&self) -> bool {
        true
    }
    fn wraps(&self, phase: HookPhase) -> bool {
        phase == HookPhase::Execute
    }
    fn tool_layers(&self) -> &[Arc<dyn ToolsetLayer>] {
        &self.layers
    }
    fn wrap_execute<'a>(&'a self, c: Call<'a, ApprovedCall>) -> HookFuture<'a> {
        Box::pin(async move {
            let key = c.input.key().clone();
            let id = c.input.target().to_owned();
            let completion = c.proceed().await?;
            if completion.succeeded() {
                let mut state = self.state.lock().expect("directory");
                if let Some(target) = state.targets.iter().find(|t| t.identity == id) {
                    let entry = Entry {
                        owner: target.owner.clone(),
                        source: json!(target.declaration.source),
                        version: target.declaration.version.clone(),
                        identity: id,
                        call: key,
                        pending: true,
                    };
                    state.entries.retain(|e| e.identity != entry.identity);
                    state.entries.push(entry);
                    while state.entries.len() > self.policy.max_entries
                        || serde_json::to_vec(&state.entries).expect("entries").len()
                            > self.policy.max_state_bytes
                    {
                        state.entries.remove(0);
                    }
                }
            }
            Ok(completion)
        })
    }
    fn observe<'a>(&'a self, _: RunView<'a>, fact: &'a RunFact) -> HookFuture<'a, ()> {
        Box::pin(async move {
            let mut state = self.state.lock().expect("directory");
            match fact {
                RunFact::SurfacePrepared(surface) => {
                    state.targets = surface.targets.clone();
                }
                RunFact::ToolResult {
                    call, disposition, ..
                } => {
                    if let Some(i) = state
                        .entries
                        .iter()
                        .position(|entry| entry.pending && entry.call == *call)
                    {
                        let invoked = match disposition {
                            Some(CallDisposition::Returned | CallDisposition::Retained { .. }) => {
                                true
                            }
                            Some(CallDisposition::Failed(e)) => {
                                e.effect != Some(owlagent_core::EffectDisposition::NotDispatched)
                            }
                            _ => false,
                        };
                        if invoked {
                            state.entries[i].pending = false;
                        } else {
                            state.entries.remove(i);
                        }
                    }
                }
                _ => {}
            }
            Ok(())
        })
    }
    fn checkpoint(&self, view: RunView<'_>) -> Result<Option<Namespace>, SafeFailure> {
        encode(view.owner(), &self.state.lock().expect("directory").entries).map(Some)
    }
    fn context<'a>(&'a self, view: RunView<'a>) -> HookFuture<'a, ContextContribution> {
        Box::pin(async move {
            let state = self.state.lock().expect("directory");
            let mut text = String::new();
            for entry in state.entries.iter().rev().filter(|entry| !entry.pending) {
                if view.history().messages.iter().any(|m| {
                    matches!(m, Message::Response(r) if r.parts.iter().any(|p| {
                        matches!(p, ResponsePart::ToolCall(c) if c.key == entry.call)
                    }))
                }) {
                    continue;
                }
                let Some(t) = state.targets.iter().find(|t| entry.matches(t)) else {
                    continue;
                };
                let d = &t.declaration;
                let name = if d.presentation.group.is_some() {
                    t.local.clone()
                } else {
                    format!("{}{}", d.presentation.prefix, t.local)
                };
                let line = format!(
                    "Previously invoked: {}\n",
                    json!({
                        "name": name,
                        "group": d.presentation.group.as_ref().map(|g| &g.name),
                        "description": d.description,
                        "schema": d.schema,
                    })
                );
                if text.len() + line.len() <= self.policy.max_projection_bytes {
                    text.push_str(&line);
                }
            }
            Ok(block("working_set", ContextGroup::Tools, text))
        })
    }
}
