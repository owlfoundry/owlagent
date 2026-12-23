use std::collections::BTreeSet;

use crate::{OutputRequirement, PartKind};

pub(super) struct OutputKinds {
    outputs: BTreeSet<String>,
    structured: bool,
}

impl OutputKinds {
    pub(super) fn new(requirement: &OutputRequirement) -> Self {
        let outputs = match requirement {
            OutputRequirement::OutputTool { declarations, .. } => declarations
                .iter()
                .map(|declaration| declaration.name.clone())
                .collect(),
            _ => BTreeSet::new(),
        };
        Self {
            outputs,
            structured: matches!(requirement, OutputRequirement::Native { .. }),
        }
    }
    pub(super) fn call(&self, name: &str, id: Option<&str>) -> PartKind {
        let name = name.to_owned();
        let provider_call_id = id.map(str::to_owned);
        if self.outputs.contains(&name) {
            PartKind::OutputCall {
                name,
                provider_call_id,
            }
        } else {
            PartKind::FunctionCall {
                name,
                provider_call_id,
            }
        }
    }
    pub(super) const fn is_native(&self) -> bool {
        self.structured
    }
}
