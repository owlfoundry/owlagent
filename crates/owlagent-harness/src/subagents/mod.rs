//! Inline child runs and independently owned subagent execution.

#[cfg(feature = "acp")]
pub mod acp;
mod inline;
mod operator;
mod surface;

use std::collections::{BTreeMap, BTreeSet};

use owlagent_core::{Annotations, CanonicalHistory, Content, InputKey, Message, RequestPart};
use serde::{Deserialize, Serialize};

use crate::{
    AgentDefinition,
    checkpoint::CheckpointCompatibility,
    composition::BuildError,
    run::{RunInput, RunLimits},
};

#[cfg(feature = "browser")]
pub use inline::BorrowBrowser;
pub use inline::{
    BorrowEnvironment, InlineApproval, InlineApprovalRequest, InlineApprover, InlineHost,
    InlineInvocation, InlineResources,
};
pub(crate) use inline::{ChildEvent, Children};
pub use operator::*;
pub(crate) use surface::{
    Command, DelegationCapability, DelegationRun, ID as DELEGATION_OWNER, delegation_tools,
};

const MAX_CONTEXT_BYTES: usize = 64 * 1024;
const MAX_TASK_BYTES: usize = 16 * 1024;

/// Only inputs explicitly selected by the author are disclosed from history.
/// Instructions, provider artifacts, tool returns and private reasoning are excluded.
#[derive(Clone, Debug, Default)]
pub enum ContextProjection {
    #[default]
    Task,
    SelectedInputs(BTreeSet<InputKey>),
    Summary(String),
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SelectedInput {
    pub input: InputKey,
    pub annotations: Annotations,
    pub content: Vec<Content>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum AppliedContext {
    Task {
        task: String,
    },
    SelectedInputs {
        task: String,
        inputs: Vec<SelectedInput>,
    },
    Summary {
        summary: String,
    },
}

impl AppliedContext {
    pub(crate) fn apply(
        projection: &ContextProjection,
        task: String,
        history: &CanonicalHistory,
    ) -> Option<Self> {
        if task.len() > MAX_TASK_BYTES || task.trim().is_empty() {
            return None;
        }
        let projected = match projection {
            ContextProjection::Task => Self::Task { task },
            ContextProjection::SelectedInputs(keys) => {
                let inputs = history
                    .messages
                    .iter()
                    .filter_map(|message| {
                        if let Message::Request(request) = message {
                            Some(&request.parts)
                        } else {
                            None
                        }
                    })
                    .flatten()
                    .filter_map(|part| match part {
                        RequestPart::UserInput {
                            input,
                            annotations,
                            content,
                        } if keys.contains(input) => Some(SelectedInput {
                            input: input.clone(),
                            annotations: annotations.clone(),
                            content: content.clone(),
                        }),
                        _ => None,
                    })
                    .collect();
                Self::SelectedInputs { task, inputs }
            }
            ContextProjection::Summary(summary) => Self::Summary {
                summary: summary.clone(),
            },
        };
        crate::json_size::compact_bytes(&projected, MAX_CONTEXT_BYTES).map(|_| projected)
    }

    /// Construct the new child input without granting parent instruction authority.
    ///
    /// # Panics
    /// Panics if the canonical selected input cannot be serialized as JSON.
    #[must_use]
    pub fn into_input(self, key: InputKey) -> RunInput {
        let content = match self {
            Self::Task { task } => vec![Content::Text(task)],
            Self::Summary { summary } => vec![Content::Text(summary)],
            Self::SelectedInputs { task, inputs } => {
                let mut contents = vec![Content::Text(task)];
                contents.extend(inputs.into_iter().map(|input| Content::Structured {
                    role: "owlagent.subagent.selected_input".into(),
                    value: serde_json::to_value(input).expect("serializable selected input"),
                }));
                contents
            }
        };
        RunInput { key, content }
    }
}

#[derive(Clone)]
pub struct ChildEdge {
    pub name: String,
    pub definition: AgentDefinition,
    pub compatibility: CheckpointCompatibility,
    pub authority: String,
    pub projection: ContextProjection,
    pub limits: RunLimits,
}

impl ChildEdge {
    #[must_use]
    pub fn new(
        name: impl Into<String>,
        definition: AgentDefinition,
        compatibility: CheckpointCompatibility,
        authority: impl Into<String>,
    ) -> Self {
        Self {
            name: name.into(),
            definition,
            compatibility,
            authority: authority.into(),
            projection: ContextProjection::Task,
            limits: RunLimits::default(),
        }
    }

    #[must_use]
    pub fn definition_identity(&self) -> DefinitionIdentity {
        DefinitionIdentity {
            id: self.definition.id().into(),
            compatibility: self.compatibility.clone(),
        }
    }
}

pub(crate) fn roster(
    id: &str,
    edges: Vec<ChildEdge>,
) -> Result<BTreeMap<String, ChildEdge>, BuildError> {
    let mut roster = BTreeMap::new();
    for edge in edges {
        if !valid_name(&edge.name)
            || edge.authority.trim().is_empty()
            || !edge.compatibility.valid()
        {
            return Err(BuildError::InvalidChildEdge);
        }
        if roster.insert(edge.name.clone(), edge).is_some() {
            return Err(BuildError::DuplicateChildName);
        }
    }
    // Definitions are immutable, so a builder cannot put its unfinished Arc in
    // the graph. Repeated logical IDs on a path still describe recursive authoring.
    let mut stack = roster
        .values()
        .map(|edge| (&edge.definition, vec![id]))
        .collect::<Vec<_>>();
    let mut checked = BTreeSet::new();
    while let Some((definition, mut path)) = stack.pop() {
        if path.contains(&definition.id()) {
            return Err(BuildError::ChildCycle);
        }
        path.push(definition.id());
        if checked.insert((std::sync::Arc::as_ptr(&definition.0), path.clone())) {
            stack.extend(
                definition
                    .child_edges()
                    .map(|edge| (&edge.definition, path.clone())),
            );
        }
    }
    Ok(roster)
}

fn valid_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 64
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
}
