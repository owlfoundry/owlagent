//! An inventory owns the original registrations. Layers can narrow them and edit presentation.
use super::{ToolDeclaration, Toolset, registration::binding, surface::Candidate};
use crate::capability::{CapabilityId, HookFuture, RunView};
use owlagent_core::SafeFailure;
use serde_json::Value;
use uuid::Uuid;

pub trait BoundToolset: Send + Sync + 'static {
    fn id(&self) -> &str;
    fn prepare<'a>(&'a self, view: RunView<'a>) -> HookFuture<'a, Toolset>;
}
pub trait ToolsetLayer: Send + Sync + 'static {
    fn apply<'a>(&'a self, view: RunView<'a>, inventory: &'a mut Inventory) -> HookFuture<'a, ()>;
}
/// A handle belongs to one preparation only. It conveys no execution authority.
/// ```compile_fail
/// use owlagent_harness::tools::TargetHandle;
/// fn forge()->TargetHandle { TargetHandle { index:0, generation:Default::default() } }
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct TargetHandle {
    generation: Uuid,
    index: usize,
}
pub struct Inventory {
    generation: Uuid,
    entries: Vec<Option<Candidate>>,
}
impl Inventory {
    pub(crate) fn new(entries: Vec<Candidate>) -> Self {
        Self {
            generation: Uuid::new_v4(),
            entries: entries.into_iter().map(Some).collect(),
        }
    }
    pub(crate) fn finish(self) -> Vec<Candidate> {
        self.entries.into_iter().flatten().collect()
    }
    pub fn iter(&self) -> impl Iterator<Item = (TargetHandle, &CapabilityId, &ToolDeclaration)> {
        self.entries
            .iter()
            .enumerate()
            .filter_map(|(index, entry)| {
                let item = entry.as_ref()?;
                Some((
                    TargetHandle {
                        generation: self.generation,
                        index,
                    },
                    &item.owner,
                    &item.tool.declaration,
                ))
            })
    }
    fn entry(&mut self, handle: TargetHandle) -> Result<&mut Option<Candidate>, SafeFailure> {
        if handle.generation != self.generation {
            return Err(binding("stale_tool_handle"));
        }
        self.entries
            .get_mut(handle.index)
            .filter(|e| e.is_some())
            .ok_or_else(|| binding("stale_tool_handle"))
    }
    fn declaration(&mut self, h: TargetHandle) -> Result<&mut ToolDeclaration, SafeFailure> {
        Ok(&mut self
            .entry(h)?
            .as_mut()
            .expect("retained target")
            .tool
            .declaration)
    }
    pub fn retain(&mut self, mut keep: impl FnMut(&CapabilityId, &ToolDeclaration) -> bool) {
        for entry in &mut self.entries {
            if entry
                .as_ref()
                .is_some_and(|e| !keep(&e.owner, &e.tool.declaration))
            {
                *entry = None;
            }
        }
    }
    /// # Errors
    /// Rejects a stale handle or an already filtered target.
    pub fn restrict_authority(
        &mut self,
        h: TargetHandle,
        ceiling: super::DefinitionAuthority,
    ) -> Result<(), SafeFailure> {
        let d = self.declaration(h)?;
        d.authority = d.authority.min(ceiling);
        Ok(())
    }
    /// # Errors
    /// Rejects a stale handle.
    pub fn restrict_visibility(&mut self, h: TargetHandle) -> Result<(), SafeFailure> {
        *self.entry(h)? = None;
        Ok(())
    }
    /// # Errors
    /// Rejects a stale handle.
    pub fn prefix(&mut self, h: TargetHandle, prefix: &str) -> Result<(), SafeFailure> {
        self.declaration(h)?
            .presentation
            .prefix
            .insert_str(0, prefix);
        Ok(())
    }
    /// # Errors
    /// Rejects a stale handle.
    pub fn rename(&mut self, h: TargetHandle, name: impl Into<String>) -> Result<(), SafeFailure> {
        self.declaration(h)?.presentation.rename = Some(name.into());
        Ok(())
    }
    /// # Errors
    /// Rejects a stale handle.
    pub fn set_description(
        &mut self,
        h: TargetHandle,
        description: impl Into<String>,
    ) -> Result<(), SafeFailure> {
        self.declaration(h)?.description = Some(description.into());
        Ok(())
    }
    /// # Errors
    /// Rejects a stale handle or a hidden target.
    pub fn set_group(
        &mut self,
        h: TargetHandle,
        group: Option<super::ToolGroup>,
    ) -> Result<(), SafeFailure> {
        self.declaration(h)?.presentation.group = group;
        Ok(())
    }
    /// # Errors
    /// Rejects a stale handle or a hidden target.
    pub fn set_defer_loading(&mut self, h: TargetHandle, defer: bool) -> Result<(), SafeFailure> {
        self.declaration(h)?.defer_loading = defer;
        Ok(())
    }
    /// # Errors
    /// Rejects a stale handle.
    pub fn require_approval(&mut self, h: TargetHandle) -> Result<(), SafeFailure> {
        self.declaration(h)?.approval_required = true;
        Ok(())
    }
    /// # Errors
    /// Rejects a stale handle.
    pub fn set_metadata(
        &mut self,
        h: TargetHandle,
        key: impl Into<String>,
        value: Value,
    ) -> Result<(), SafeFailure> {
        self.declaration(h)?.metadata.insert(key.into(), value);
        Ok(())
    }
    /// # Errors
    /// Rejects a stale handle or a second schema.
    pub fn add_return_schema(&mut self, h: TargetHandle, schema: Value) -> Result<(), SafeFailure> {
        let d = self.declaration(h)?;
        if d.return_schema.is_some() || !schema.is_object() {
            return Err(binding("invalid_return_schema"));
        }
        d.return_schema = Some(schema);
        Ok(())
    }
}
