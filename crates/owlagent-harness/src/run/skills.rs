use std::time::Instant;

use owlagent_core::SafeFailure;
use owlagent_model::ModelFuture;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::{
    ContextData, ContextRetention, RunIdentity, RunUse,
    bindings::{LiveRun, interrupted},
};

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum SkillRevision {
    Revision(String),
    Sha256(String),
}

/// Exact read identity, including the authorized source. Names are display metadata only.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SkillRef {
    pub source: String,
    pub id: String,
    pub revision: SkillRevision,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SkillSelection {
    pub reference: SkillRef,
    pub retention: ContextRetention,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SkillMetadata {
    pub reference: SkillRef,
    pub name: String,
    pub description: String,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SkillContent {
    pub reference: SkillRef,
    pub text: String,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SkillLimits {
    pub entries: usize,
    pub catalog_characters: usize,
    pub read_characters: usize,
}

impl Default for SkillLimits {
    fn default() -> Self {
        Self {
            entries: 32,
            catalog_characters: 4096,
            read_characters: 16_384,
        }
    }
}

pub trait SkillSource: Send + Sync {
    fn source(&self) -> &str;
    fn catalog<'a>(
        &'a self,
        identity: &'a RunIdentity,
        limits: SkillLimits,
        deadline: Instant,
    ) -> ModelFuture<'a, Result<Vec<SkillMetadata>, SafeFailure>>;
    fn read<'a>(
        &'a self,
        identity: &'a RunIdentity,
        reference: &'a SkillRef,
        limits: SkillLimits,
        deadline: Instant,
    ) -> ModelFuture<'a, Result<SkillContent, SafeFailure>>;
}

pub(super) async fn collect(
    run: &LiveRun,
    binding: &super::RequestContext,
    selected: &[SkillSelection],
) -> Result<Vec<ContextData>, SafeFailure> {
    if !selected.iter().all(|selection| selection.reference.valid()) {
        return Err(super::projection::invalid("invalid_skill_reference"));
    }
    let end = tokio::time::Instant::now().into_std() + std::time::Duration::from_secs(5);
    let deadline = run
        .configuration
        .limits()
        .deadline
        .map_or(end, |deadline| deadline.min(end));
    let mut limits = binding.skill_limits;
    let mut data = Vec::new();
    for source in &binding.skill_sources {
        if limits.entries == 0
            || limits.catalog_characters == 0
            || !(run.authority)(&run.identity, RunUse::SkillCatalog(source.source()))
        {
            continue;
        }
        let metadata = tokio::select! {
            biased;
            error = interrupted(&run.cancellation, Some(deadline)) => return Err(error),
            result = source.catalog(&run.identity, limits, deadline) => result?,
        };
        for item in metadata {
            if item.reference.source != source.source() || !item.reference.valid() {
                continue;
            }
            let version = item.reference.version();
            let text = format!("Skill {} ({}): {}", item.name, version, item.description);
            let count = text.chars().count();
            if limits.entries == 0 || count > limits.catalog_characters {
                break;
            }
            limits.entries -= 1;
            limits.catalog_characters -= count;
            data.push(ContextData::Skill {
                version,
                text,
                retention: ContextRetention::Optional { priority: 0 },
            });
        }
    }
    for selection in selected {
        let reference = &selection.reference;
        let source = binding
            .skill_sources
            .iter()
            .find(|source| source.source() == reference.source);
        let content = if let Some(source) = source
            && (run.authority)(&run.identity, RunUse::SkillRead(reference))
        {
            tokio::select! {
                biased;
                error = interrupted(&run.cancellation, Some(deadline)) => return Err(error),
                result = source.read(&run.identity, reference, binding.skill_limits, deadline) => result.ok(),
            }
        } else {
            None
        };
        let version = reference.version();
        let text = match content {
            Some(content)
                if content.reference == *reference
                    && content.text.chars().count() <= binding.skill_limits.read_characters
                    && reference.matches(&content.text)
                    && (run.authority)(&run.identity, RunUse::SkillRead(reference)) =>
            {
                format!("Selected skill {version}:\n{}", content.text)
            }
            _ if selection.retention == ContextRetention::Required => {
                return Err(super::projection::invalid("required_skill_unavailable"));
            }
            _ => format!("Selected skill unavailable; reread exact reference {version}."),
        };
        data.push(ContextData::Skill {
            version,
            text,
            retention: selection.retention,
        });
    }
    Ok(data)
}

impl SkillRef {
    pub(crate) fn valid(&self) -> bool {
        let valid = |value: &str| !value.is_empty() && value.len() <= 256;
        valid(&self.source)
            && valid(&self.id)
            && match &self.revision {
                SkillRevision::Revision(revision) => valid(revision),
                SkillRevision::Sha256(digest) => {
                    digest.len() == 64
                        && digest
                            .bytes()
                            .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
                }
            }
    }

    fn version(&self) -> String {
        serde_json::to_string(self).expect("skill reference contains only strings")
    }

    fn matches(&self, text: &str) -> bool {
        match &self.revision {
            SkillRevision::Revision(_) => true,
            SkillRevision::Sha256(digest) => {
                *digest == hex::encode(Sha256::digest(text.as_bytes()))
            }
        }
    }
}
