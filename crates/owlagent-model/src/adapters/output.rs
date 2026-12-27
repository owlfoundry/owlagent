use std::collections::BTreeSet;

use crate::{OutputRequirement, PartKind};

#[derive(serde::Serialize, serde::Deserialize)]
pub(super) struct OutputKinds {
    outputs: BTreeSet<String>,
    structured: bool,
}

impl OutputKinds {
    pub(super) fn new(requirement: &OutputRequirement) -> Self {
        let outputs = match requirement {
            OutputRequirement::OutputTool { declarations, .. } => declarations
                .iter()
                .map(|declaration| declaration.name().to_owned())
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

/// Normalize only once the decoder has a valid terminal event.
pub(super) fn output_json(raw: &str) -> crate::PartValue {
    serde_json::from_str(raw).map_or_else(
        |_| crate::PartValue::InvalidOutputJson(raw.to_owned()),
        crate::PartValue::Json,
    )
}
