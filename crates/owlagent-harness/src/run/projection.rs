use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

use owlagent_core::{
    CanonicalHistory, Content, ContextGroup, ContinuationSource, ErrorKind, Message, ModelRequest,
    RequestPart, SafeFailure,
};
use owlagent_model::{
    InstructionOverlay, InstructionStability, ModelProfile, OutputRequirement,
    PreparedModelRequest, ProjectionOptions, PromptCacheConfig, PromptCacheRetention,
    TransientInstruction, prepare,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::{RunIdentity, SkillLimits, SkillSelection, SkillSource};
use crate::{capability::CapabilityId, failure};

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize)]
pub(crate) enum InstructionAuthority {
    Definition,
    Surface,
    Capability(CapabilityId),
    Host,
}

impl InstructionAuthority {
    fn rank(&self) -> u8 {
        match self {
            Self::Definition => 0,
            Self::Surface => 1,
            Self::Capability(_) => 2,
            Self::Host => 3,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
pub struct InstructionPlacement {
    pub position: i32,
    pub exclusive: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum ContextRetention {
    Required,
    Obsolete { priority: i32 },
    Optional { priority: i32 },
}

impl ContextRetention {
    fn eviction_order(self) -> Option<(bool, i32)> {
        match self {
            Self::Required => None,
            Self::Obsolete { priority } => Some((false, priority)),
            Self::Optional { priority } => Some((true, priority)),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct InstructionBlock {
    pub stable_id: String,
    pub placement: InstructionPlacement,
    pub role: Option<String>,
    pub stability: InstructionStability,
    pub text: String,
    pub retention: ContextRetention,
}

/// Placement of transient context in the final model request.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum ContextPosition {
    /// After correlated replies and before fresh input.
    #[default]
    BeforeInput,
    /// After all existing parts of the trailing request.
    Epilogue,
}

type RenderedData = (
    ContextGroup,
    String,
    String,
    ContextRetention,
    ContextPosition,
);

/// Transient data with no instruction authority.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ContextBlock {
    pub(crate) volatile_binding: Option<String>,
    pub(crate) memory: Option<(crate::capability::memory::MemorySource, usize)>,
    pub key: String,
    pub kind: ContextGroup,
    pub placement: i32,
    pub position: ContextPosition,
    pub retention: ContextRetention,
    pub content: String,
}
impl ContextBlock {
    #[must_use]
    pub fn new(
        key: impl Into<String>,
        kind: ContextGroup,
        content: impl Into<String>,
        retention: ContextRetention,
    ) -> Self {
        Self {
            key: key.into(),
            memory: None,
            volatile_binding: None,
            kind,
            placement: 0,
            position: ContextPosition::default(),
            content: content.into(),
            retention,
        }
    }
    #[must_use]
    pub fn sourced(
        kind: ContextGroup,
        label: &str,
        source: &str,
        revision: &str,
        text: &str,
        retention: ContextRetention,
    ) -> Self {
        let version = format!("{label} {source:?} revision {revision:?}");
        let content = format!("{version}:\n{text}");
        Self::new(version, kind, content, retention)
    }
    #[must_use]
    pub fn with_position(mut self, position: ContextPosition) -> Self {
        self.position = position;
        self
    }

    pub(super) fn owned_by(mut self, owner: &crate::capability::CapabilityId) -> Self {
        // Bind the projection sidecar to the owner, without modifying model-visible text.
        self.key = serde_json::json!([owner.as_str(), self.key]).to_string();
        self
    }

    fn render(&self) -> RenderedData {
        (
            self.kind,
            self.key.clone(),
            self.content.clone(),
            self.retention,
            self.position,
        )
    }
}

#[derive(Clone, Default)]
pub struct ContextContribution {
    pub instructions: Vec<InstructionBlock>,
    pub data: Vec<ContextBlock>,
}

pub type CaptureRequestContext = dyn Fn(&RunIdentity, &super::StepFacts) -> Result<ContextContribution, SafeFailure>
    + Send
    + Sync;
pub type EstimateRequestTokens =
    dyn Fn(&PreparedModelRequest) -> Result<u64, SafeFailure> + Send + Sync;

#[derive(Clone)]
pub enum ContextBudget {
    Tokens {
        estimate: Arc<EstimateRequestTokens>,
        limit: Option<u64>,
        reserve_output: u64,
    },
    Characters {
        input_limit: u64,
    },
}

#[derive(Clone, Default)]
pub struct RequestContext {
    pub capture: Option<Arc<CaptureRequestContext>>,
    pub budget: Option<ContextBudget>,
    pub anthropic_cache: Option<PromptCacheConfig>,
    pub prompt_cache_key: Option<String>,
    pub prompt_cache_retention: Option<PromptCacheRetention>,
    pub skill_sources: Vec<Arc<dyn SkillSource>>,
    pub environment_skills: Vec<Arc<super::EnvironmentSkillSource>>,
    /// `None` keeps selected exact reread references from a compatible cut.
    pub selected_skills: Option<Vec<SkillSelection>>,
    pub skill_limits: SkillLimits,
}

pub(crate) type Sidecar = BTreeMap<(usize, usize), (ContextGroup, String)>;

/// Saved omissions reconstruct the original request; they do not authorize new evictions.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ProjectionSelection {
    omitted_instructions: BTreeSet<usize>,
    pub(super) omitted_data: BTreeSet<usize>,
    source_digest: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) media_digest: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    volatile: BTreeMap<usize, (String, String)>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) files: Vec<super::media::FileDecision>,
}

pub(super) struct RenderedProjection {
    pub(super) request: PreparedModelRequest,
    pub(super) sidecar: Sidecar,
    pub(super) selection: ProjectionSelection,
    instruction_indices: Vec<Option<usize>>,
}

impl RenderedProjection {
    pub(super) fn save_trim(&mut self, removed: &[usize]) -> Result<(), SafeFailure> {
        let mut details = self.sidecar.split_off(&(usize::MAX, 0));
        for &index in removed {
            details.remove(&(usize::MAX, index));
            let original = self
                .instruction_indices
                .get(index)
                .copied()
                .flatten()
                .ok_or_else(|| invalid("trim_instruction_identity_invalid"))?;
            self.selection.omitted_instructions.insert(original);
        }
        for ((_, index), detail) in details {
            let previous_removed = removed.iter().filter(|&&removed| removed < index).count();
            self.sidecar
                .insert((usize::MAX, index - previous_removed), detail);
        }
        self.instruction_indices = self
            .instruction_indices
            .iter()
            .enumerate()
            .filter_map(|(index, original)| (!removed.contains(&index)).then_some(*original))
            .collect();
        Ok(())
    }
}

#[derive(Clone, Copy)]
pub(super) enum ProjectionMode<'a> {
    Fresh,
    Resume(Option<&'a ProjectionSelection>),
}

#[derive(Default, Clone)]
pub(super) struct Snapshot {
    pub(super) messages: crate::capability::MessageProjection,
    pub(super) instructions: Vec<(InstructionAuthority, InstructionBlock)>,
    pub(super) data: Vec<ContextBlock>,
}

impl Snapshot {
    pub(super) fn ordered_instructions(
        &self,
    ) -> Result<Vec<(InstructionAuthority, InstructionBlock)>, SafeFailure> {
        let mut entries = self.instructions.clone();
        entries.sort_by_key(|(source, entry)| {
            (entry.placement.position, source.rank(), entry.stability)
        });
        let mut seen = BTreeSet::new();
        if entries.iter().any(|(source, entry)| {
            entry.stable_id.is_empty() || !seen.insert((source, &entry.stable_id))
        }) || entries
            .chunk_by(|(_, a), (_, b)| a.placement.position == b.placement.position)
            .any(|peers| {
                peers.len() > 1 && peers.iter().any(|(_, entry)| entry.placement.exclusive)
            })
        {
            return Err(invalid("instruction_placement_conflict"));
        }
        Ok(entries)
    }

    #[expect(
        clippy::too_many_lines,
        reason = "render, measure and evict from one immutable snapshot"
    )]
    pub(super) fn render(
        &self,
        original: &CanonicalHistory,
        profile: &ModelProfile,
        mut options: ProjectionOptions,
        fallback: Option<&OutputRequirement>,
        binding: Option<&RequestContext>,
        mode: ProjectionMode<'_>,
    ) -> Result<RenderedProjection, SafeFailure> {
        let entries = self.ordered_instructions()?;
        let mut rendered: Vec<_> = self.data.iter().map(ContextBlock::render).collect();
        let mut volatile = BTreeMap::new();
        for (index, block) in self.data.iter().enumerate() {
            if let Some(binding) = &block.volatile_binding {
                let content = &mut rendered[index].2;
                if let ProjectionMode::Resume(Some(saved)) = mode {
                    let (_, original) = saved
                        .volatile
                        .get(&index)
                        .filter(|(key, _)| key == binding)
                        .ok_or_else(|| invalid("suspended_context_changed"))?;
                    content.clone_from(original);
                }
                if content.len() > 64 * 1024 {
                    return Err(invalid("volatile_context_limit"));
                }
                volatile.insert(index, (binding.clone(), content.clone()));
            }
        }
        let mut keep_instructions = vec![true; entries.len()];
        let mut keep_data = vec![true; rendered.len()];
        let source_digest = source_digest(&entries, &rendered)?;
        if let ProjectionMode::Resume(Some(saved)) = mode {
            if saved.source_digest != source_digest || saved.volatile != volatile {
                return Err(invalid("suspended_context_changed"));
            }
            for index in &saved.omitted_instructions {
                *keep_instructions
                    .get_mut(*index)
                    .ok_or_else(|| invalid("suspended_context_changed"))? = false;
            }
            for index in &saved.omitted_data {
                *keep_data
                    .get_mut(*index)
                    .ok_or_else(|| invalid("suspended_context_changed"))? = false;
            }
        }
        let eviction = entries
            .iter()
            .map(|(_, entry)| entry.retention)
            .chain(rendered.iter().map(|(_, _, _, retention, _)| *retention));
        let mut eviction: Vec<_> = eviction
            .enumerate()
            .filter_map(|(i, retention)| {
                retention
                    .eviction_order()
                    .map(|order| (order, std::cmp::Reverse(i)))
            })
            .collect();
        eviction.sort_unstable();
        let mut eviction = eviction.into_iter();
        if let Some(binding) = binding {
            options.settings.anthropic_cache = binding.anthropic_cache;
            options
                .settings
                .prompt_cache_key
                .clone_from(&binding.prompt_cache_key);
            options.settings.prompt_cache_retention = binding.prompt_cache_retention;
            if let Some(ContextBudget::Tokens { reserve_output, .. }) = &binding.budget {
                options.settings.max_output_tokens = Some(
                    options
                        .settings
                        .max_output_tokens
                        .map_or(*reserve_output, |requested| requested.min(*reserve_output)),
                );
            }
        }
        loop {
            let active: Vec<_> = entries
                .iter()
                .zip(&keep_instructions)
                .filter_map(|((_, entry), keep)| keep.then_some(entry))
                .collect();
            validate_roles(&active, profile)?;
            options.instructions = active
                .iter()
                .map(|block| TransientInstruction {
                    role: block.role.clone(),
                    content: vec![Content::Text(block.text.clone())],
                    stability: block.stability,
                })
                .collect();
            options.overlays = active
                .iter()
                .enumerate()
                .filter_map(|(index, entry)| {
                    entry.retention.eviction_order().map(|(fresh, priority)| {
                        (
                            index,
                            InstructionOverlay {
                                stale: !fresh,
                                replaceable: true,
                                priority,
                            },
                        )
                    })
                })
                .collect();
            let mut sidecar = Sidecar::new();
            let enriched;
            let history = if keep_data.contains(&true) {
                let mut history = original.clone();
                insert_data(&mut history, &rendered, &keep_data, &mut sidecar);
                enriched = history;
                &enriched
            } else {
                original
            };
            let prepared = match prepare(history, profile, options.clone()) {
                Err(error)
                    if matches!(
                        error.code.as_str(),
                        "unsupported_native_json_schema"
                            | "unsupported_schema_dialect"
                            | "unsupported_forced_output_choice"
                    ) =>
                {
                    let Some(output) = fallback else {
                        return Err(error);
                    };
                    prepare(
                        history,
                        profile,
                        ProjectionOptions {
                            output: output.clone(),
                            ..options.clone()
                        },
                    )?
                }
                result => result?,
            };
            if matches!(mode, ProjectionMode::Resume(_))
                || fits(
                    &prepared,
                    &sidecar,
                    binding.and_then(|binding| binding.budget.as_ref()),
                )?
            {
                let instruction_indices =
                    instruction_indices(&prepared, &options, &keep_instructions);
                for (projected, original) in instruction_indices.iter().enumerate() {
                    let Some(original) = original else {
                        continue;
                    };
                    let (source, block) = &entries[*original];
                    let key = match source {
                        InstructionAuthority::Capability(id) => {
                            format!("capability:{}", id.as_str())
                        }
                        InstructionAuthority::Surface => format!("toolset:{}", block.stable_id),
                        InstructionAuthority::Host => format!("host:{}", block.stable_id),
                        InstructionAuthority::Definition => continue,
                    };
                    sidecar.insert((usize::MAX, projected), (ContextGroup::System, key));
                }
                return Ok(RenderedProjection {
                    request: prepared,
                    sidecar,
                    selection: ProjectionSelection {
                        omitted_instructions: omissions(&keep_instructions),
                        omitted_data: omissions(&keep_data),
                        source_digest,
                        media_digest: None,
                        volatile,
                        files: Vec::new(),
                    },
                    instruction_indices,
                });
            }
            let Some((_, std::cmp::Reverse(index))) = eviction.next() else {
                return Err(invalid("request_context_budget_exceeded"));
            };
            if index < entries.len() {
                keep_instructions[index] = false;
            } else {
                keep_data[index - entries.len()] = false;
            }
        }
    }
}

fn omissions(keep: &[bool]) -> BTreeSet<usize> {
    keep.iter()
        .enumerate()
        .filter_map(|(index, kept)| (!kept).then_some(index))
        .collect()
}

fn source_digest(
    entries: &[(InstructionAuthority, InstructionBlock)],
    data: &[RenderedData],
) -> Result<String, SafeFailure> {
    let instructions: Vec<_> = entries
        .iter()
        .map(|(source, entry)| (source, &entry.stable_id, entry.placement, entry.retention))
        .collect();
    let epilogue: Vec<_> = data
        .iter()
        .enumerate()
        .filter_map(|(index, data)| (data.4 == ContextPosition::Epilogue).then_some(index))
        .collect();
    let data: Vec<_> = data
        .iter()
        .map(|(group, version, _, retention, _)| (format!("{group:?}"), version, retention))
        .collect();
    // Preserve the recovery digest of snapshots created before the epilogue existed.
    let encoded = if epilogue.is_empty() {
        serde_json::to_vec(&(instructions, data))
    } else {
        serde_json::to_vec(&(instructions, data, epilogue))
    }
    .map_err(|_| invalid("suspended_context_invalid"))?;
    Ok(hex::encode(Sha256::digest(encoded)))
}

fn default_role(profile: &ModelProfile) -> &'static str {
    if profile.route.origin.adapter == "openai"
        && profile
            .capabilities
            .instruction_roles
            .as_ref()
            .is_some_and(|roles| roles.contains("developer"))
    {
        "developer"
    } else {
        "system"
    }
}

fn instruction_indices(
    prepared: &PreparedModelRequest,
    options: &ProjectionOptions,
    keep: &[bool],
) -> Vec<Option<usize>> {
    let mut used = BTreeSet::new();
    let default_role = default_role(prepared.profile());
    let selected: Vec<_> = keep
        .iter()
        .enumerate()
        .filter_map(|(index, keep)| keep.then_some(index))
        .collect();
    prepared
        .instructions()
        .iter()
        .enumerate()
        .map(|(index, projected)| {
            let original =
                options
                    .instructions
                    .iter()
                    .enumerate()
                    .position(|(source, candidate)| {
                        !used.contains(&source)
                            && projected.role.as_deref()
                                == Some(candidate.role.as_deref().unwrap_or(default_role))
                            && projected.content == candidate.content
                            && projected.stability == candidate.stability
                            && prepared.overlays().get(&index) == options.overlays.get(&source)
                    })?;
            used.insert(original);
            Some(selected[original])
        })
        .collect()
}

fn validate_roles(active: &[&InstructionBlock], profile: &ModelProfile) -> Result<(), SafeFailure> {
    let default_role = default_role(profile);
    // Model sorts each contiguous same-role run by stability. Within a placement and
    // authority rank we already sorted by stability, so any inversion crosses that boundary.
    if active.windows(2).any(|pair| {
        pair[0].role.as_deref().unwrap_or(default_role)
            == pair[1].role.as_deref().unwrap_or(default_role)
            && pair[0].stability > pair[1].stability
    }) {
        return Err(invalid("instruction_role_reorders_placement"));
    }
    Ok(())
}

fn insert_data(
    history: &mut CanonicalHistory,
    data: &[RenderedData],
    keep: &[bool],
    sidecar: &mut Sidecar,
) {
    if !matches!(history.messages.last(), Some(Message::Request(_))) {
        history.messages.push(Message::Request(ModelRequest {
            parts: Vec::new(),
            annotations: BTreeMap::new(),
        }));
    }
    let message_index = history.messages.len() - 1;
    let Message::Request(request) = &mut history.messages[message_index] else {
        unreachable!()
    };
    let index = request
        .parts
        .iter()
        .take_while(|part| {
            matches!(
                part,
                RequestPart::ToolReturn(_) | RequestPart::RetryPrompt { call: Some(_), .. }
            )
        })
        .count();
    for position in [ContextPosition::BeforeInput, ContextPosition::Epilogue] {
        let index = if position == ContextPosition::BeforeInput {
            index
        } else {
            request.parts.len()
        };
        let context = data
            .iter()
            .zip(keep)
            .filter_map(|((group, version, text, _, placement), keep)| {
                (*keep && *placement == position).then_some((group, version, text))
            })
            .enumerate()
            .map(|(offset, (group, version, text))| {
                sidecar.insert((message_index, index + offset), (*group, version.clone()));
                RequestPart::Continuation {
                    source: ContinuationSource::Transformation,
                    reason: "request_context".into(),
                    context: vec![Content::Text(text.clone())],
                    annotations: if *group == ContextGroup::RuntimeState {
                        BTreeMap::from([(
                            "owlagent.cache_ephemeral".into(),
                            serde_json::Value::Bool(true),
                        )])
                    } else {
                        BTreeMap::new()
                    },
                }
            });
        request.parts.splice(index..index, context);
    }
}

fn fits(
    request: &PreparedModelRequest,
    sidecar: &Sidecar,
    budget: Option<&ContextBudget>,
) -> Result<bool, SafeFailure> {
    let Some(budget) = budget else {
        return Ok(true);
    };
    match budget {
        ContextBudget::Tokens {
            estimate,
            limit,
            reserve_output,
        } => {
            let profile = request.profile().capabilities.context_limit;
            let cap = limit
                .iter()
                .copied()
                .chain(profile)
                .min()
                .ok_or_else(|| invalid("request_context_budget_missing"))?;
            Ok(estimate(request)?
                .checked_add(*reserve_output)
                .is_some_and(|size| size <= cap))
        }
        ContextBudget::Characters { input_limit } => {
            let counts = crate::usage::measure(request, sidecar)
                .ok_or_else(|| invalid("request_context_measure_failed"))?;
            Ok(counts.counted_input_characters <= *input_limit)
        }
    }
}

pub(super) fn invalid(code: &str) -> SafeFailure {
    failure(
        ErrorKind::ModelOrTransport,
        code,
        "Request context could not be projected under the current bindings.",
    )
}

/// The Model owns exact provider lowering. At the Harness boundary a trim may only change
/// the projected instruction list, never the route, history, tool surface, or settings.
pub(super) fn effective_trim(
    original: &PreparedModelRequest,
    repaired: &PreparedModelRequest,
) -> Option<Vec<usize>> {
    if original.profile() != repaired.profile()
        || original.requested_id() != repaired.requested_id()
        || original.history() != repaired.history()
        || original.tools() != repaired.tools()
        || original.output() != repaired.output()
        || original.settings() != repaired.settings()
        || original.headers() != repaired.headers()
        || original.instructions().len() <= repaired.instructions().len()
    {
        return None;
    }
    // Responses owns OpenAI input-count repair. The bound API family may be Host-specific.
    let responses = original.profile().route.origin.adapter == "openai";
    let mut surviving: Vec<_> = repaired.instructions().iter().enumerate().collect();
    let order = if responses {
        responses_trim_order(original.instructions())
    } else {
        let mut order: Vec<_> = original.instructions().iter().enumerate().collect();
        let local = |(_, instruction): &(usize, &TransientInstruction)| {
            instruction.stability == InstructionStability::Dynamic
        };
        order.sort_by_key(local);
        surviving.sort_by_key(local);
        order
    };
    let mut surviving = surviving.into_iter().peekable();
    let mut removed = Vec::new();
    for (index, instruction) in order {
        if surviving.peek().is_some_and(|(next, value)| {
            *value == instruction
                && original.overlays().get(&index) == repaired.overlays().get(next)
        }) {
            surviving.next();
        } else if (!responses || responses_emits(instruction))
            && original
                .overlays()
                .get(&index)
                .is_some_and(|overlay| overlay.stale && overlay.replaceable)
        {
            removed.push(index);
        } else {
            return None;
        }
    }
    (surviving.next().is_none() && !removed.is_empty()).then_some(removed)
}

fn responses_trim_order(
    instructions: &[TransientInstruction],
) -> Vec<(usize, &TransientInstruction)> {
    // Match Responses lowering: remove the Dynamic separators before sorting retained
    // same-role runs, then skip empty blocks. Trim appends all unemitted blocks unchanged.
    let mut retained: Vec<_> = instructions
        .iter()
        .enumerate()
        .filter(|(_, instruction)| instruction.stability != InstructionStability::Dynamic)
        .collect();
    for peers in retained.chunk_by_mut(|(_, left), (_, right)| left.role == right.role) {
        peers.sort_by_key(|(_, instruction)| instruction.stability);
    }
    retained.retain(|(_, instruction)| responses_emits(instruction));
    retained.extend(
        instructions
            .iter()
            .enumerate()
            .filter(|(_, instruction)| !responses_emits(instruction)),
    );
    retained
}

fn responses_emits(instruction: &TransientInstruction) -> bool {
    instruction.stability != InstructionStability::Dynamic
        && !instruction
            .content
            .iter()
            .all(|part| matches!(part, Content::Text(text) if text.is_empty()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use owlagent_core::{HistoryScope, InputId, InputKey, InputSource, LineageId, ThreadId};

    #[test]
    fn context_epilogue_follows_input_with_correct_sidecar_and_cache_tag() {
        let mut history = CanonicalHistory {
            scope: HistoryScope {
                thread_id: ThreadId::new("thread"),
                lineage_id: LineageId::new("lineage"),
            },
            messages: vec![Message::Request(ModelRequest {
                parts: vec![RequestPart::UserInput {
                    input: InputKey {
                        source: InputSource::new("test"),
                        input_id: InputId::new("one"),
                    },
                    content: vec![Content::Text("input".into())],
                    annotations: BTreeMap::new(),
                }],
                annotations: BTreeMap::new(),
            })],
        };
        let block = |logical_id, kind| {
            ContextBlock::new(logical_id, kind, logical_id, ContextRetention::Required)
        };
        let rendered = [
            block("trailing", ContextGroup::RuntimeState)
                .with_position(ContextPosition::Epilogue)
                .render(),
            block("leading", ContextGroup::EnvironmentContext).render(),
        ];
        let mut sidecar = Sidecar::new();
        insert_data(&mut history, &rendered, &[true, true], &mut sidecar);
        let [Message::Request(request)] = history.messages.as_slice() else {
            panic!("expected request")
        };
        let [
            RequestPart::Continuation {
                context: before, ..
            },
            RequestPart::UserInput { .. },
            RequestPart::Continuation {
                context: after,
                annotations,
                ..
            },
        ] = request.parts.as_slice()
        else {
            panic!("expected leading context, input, epilogue");
        };
        assert!(matches!(before.as_slice(), [Content::Text(text)] if text.contains("leading")));
        assert!(matches!(after.as_slice(), [Content::Text(text)] if text.contains("trailing")));
        assert_eq!(sidecar[&(0, 0)].0, ContextGroup::EnvironmentContext);
        assert_eq!(sidecar[&(0, 2)].0, ContextGroup::RuntimeState);
        assert_eq!(annotations["owlagent.cache_ephemeral"], true);
    }
}
