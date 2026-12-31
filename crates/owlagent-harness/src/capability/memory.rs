use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex},
};

use owlagent_core::{
    BoxFuture, BytesValue, CanonicalHistory, Content, EffectDisposition, ErrorKind, HistoryScope,
    InputKey, Message, RequestPart, SafeFailure,
};
use owlagent_storage::{
    StoreError,
    memory::{
        MemoryEgress,
        file::{ExpectedFile, FileDependencies, validate_path},
    },
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use super::{CapabilityId, Namespace, StateCodec};
use crate::{
    failure,
    run::{BindContext, EgressPolicy},
    tools::{
        OrderingPolicy, Tool, ToolAdapter, ToolDeclaration, ValidatedInvocation,
        registration::{ToolResult, result_failure, validation_failure},
    },
};

pub(crate) struct MemoryResult {
    pub(crate) content: Vec<Content>,
    pub(crate) error: Option<SafeFailure>,
    pub(crate) evidence: Option<MemoryEvidence>,
}

type MemoryHandler =
    dyn Fn(Value) -> BoxFuture<'static, Result<MemoryResult, SafeFailure>> + Send + Sync;

struct MemoryAdapter {
    schema: Value,
    cap: usize,
    invoke: Arc<MemoryHandler>,
}

pub(super) fn tool(
    declaration: ToolDeclaration,
    invoke: impl Fn(Value) -> BoxFuture<'static, Result<MemoryResult, SafeFailure>>
    + Send
    + Sync
    + 'static,
) -> Tool<()> {
    let adapter = MemoryAdapter {
        schema: declaration.schema.clone(),
        cap: declaration.max_result_bytes,
        invoke: Arc::new(invoke),
    };
    Tool::adapted(declaration, adapter)
}

impl ToolAdapter for MemoryAdapter {
    fn validate(&self, effective: Value) -> Result<ValidatedInvocation, SafeFailure> {
        validate_arguments(&self.schema, &effective)?;
        let args = effective.clone();
        let invoke = self.invoke.clone();
        let cap = self.cap;
        Ok(ValidatedInvocation::handler(effective, move |_| {
            Box::pin(async move {
                ToolResult::Memory(match invoke(args).await {
                    Ok(result) => bound_result(result, cap),
                    Err(error) => MemoryResult {
                        content: Vec::new(),
                        error: Some(error),
                        evidence: None,
                    },
                })
            })
        }))
    }
}

pub(super) fn validate_arguments(schema: &Value, effective: &Value) -> Result<(), SafeFailure> {
    let args = effective.as_object().ok_or_else(validation_failure)?;
    let required = schema["required"]
        .as_array()
        .expect("memory argument schema");
    if required
        .iter()
        .any(|key| !args.contains_key(key.as_str().expect("field name")))
        || args.iter().any(
            |(key, value)| match schema["properties"][key]["type"].as_str() {
                Some("string") => !value.is_string(),
                Some("integer") => value.as_u64().is_none(),
                Some("boolean") => !value.is_boolean(),
                _ => true,
            },
        )
    {
        return Err(validation_failure());
    }
    Ok(())
}

pub(super) fn bound_result(mut result: MemoryResult, cap: usize) -> MemoryResult {
    if crate::json_size::compact_content_bytes(&result.content, cap).is_none() {
        result.error = Some(result_failure());
        result.content.clear();
        if result
            .evidence
            .as_ref()
            .is_some_and(|evidence| !evidence.own_write)
        {
            result.evidence = None;
        }
    }
    result
}

pub(crate) const FILE_OWNER: &str = "owlagent.file_memory";
pub(crate) const RECORD_OWNER: &str = "owlagent.record_memory";
pub(crate) const EVIDENCE: &str = "owlagent.memory_evidence";
pub(crate) const MAX_READ_SET: usize = 2048;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MemoryAccess {
    ReadOnly,
    ReadWrite,
}

#[derive(Clone, Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Guards {
    pub active: FileDependencies,
    pub pending: FileDependencies,
}

impl Guards {
    pub fn accepts(&self, incoming: &FileDependencies) -> bool {
        if self.active.len() + self.pending.len() + incoming.len() <= MAX_READ_SET {
            return true;
        }
        self.active
            .keys()
            .chain(self.pending.keys())
            .chain(incoming.keys())
            .collect::<BTreeSet<_>>()
            .len()
            <= MAX_READ_SET
    }
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct MemoryEvidence {
    // A private issuer token prevents model/adapter annotations from forging read guards.
    issuer: String,
    pub mount: String,
    pub paths: FileDependencies,
    pub own_write: bool,
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct FrozenBlock {
    pub mount: String,
    pub status: MemoryStatus,
    pub text: Option<String>,
    pub cursor: Option<String>,
    pub paths: FileDependencies,
    pub digests: BTreeMap<String, String>,
    pub truncated: bool,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum MemoryStatus {
    Full,
    Changes,
    Unchanged,
    Omitted,
    Unavailable,
    Recalled,
    Failed,
    Timeout,
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct FirstInput {
    key: InputKey,
    // None before the first projection; Some (including empty) freezes the attempt's source.
    blocks: Option<Vec<FrozenBlock>>,
    delivered: BTreeSet<usize>,
}

/// The cursor and separately staged guards share the checkpoint with their visibility scope.
#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct MemoryState {
    issuer: String,
    history: HistoryScope,
    #[serde(default)]
    compaction_generation: usize,
    mounts: BTreeMap<String, String>,
    cursors: BTreeMap<String, String>,
    guards: BTreeMap<String, Guards>,
    #[serde(skip)]
    guard_first_reads: bool,
    input: Option<FirstInput>,
    next_input: Option<InputKey>,
}

impl MemoryState {
    fn decode(namespace: &Namespace) -> Result<Self, SafeFailure> {
        let BytesValue::Inline(bytes) = &namespace.payload else {
            return Err(state_invalid());
        };
        let data: Self = serde_json::from_slice(bytes).map_err(|_| state_invalid())?;
        if !namespace.refs.is_empty()
            || data.guards.iter().any(|(mount, guards)| {
                !data.mounts.contains_key(mount)
                    || !guards.accepts(&FileDependencies::new())
                    || !guards
                        .active
                        .iter()
                        .chain(&guards.pending)
                        .all(valid_observation)
            })
            || data
                .cursors
                .keys()
                .any(|mount| !data.mounts.contains_key(mount))
            || data
                .input
                .as_ref()
                .and_then(|input| input.blocks.as_ref())
                .is_some_and(|blocks| {
                    blocks.iter().any(|block| {
                        (!block.mount.is_empty() && !data.mounts.contains_key(&block.mount))
                            || !block.paths.iter().all(valid_observation)
                    }) || blocks
                        .iter()
                        .filter_map(|block| block.text.as_ref())
                        .map(String::len)
                        .sum::<usize>()
                        > 32 * 1024
                })
        {
            return Err(state_invalid());
        }
        Ok(data)
    }

    fn namespace(&self, id: CapabilityId) -> Namespace {
        Namespace {
            id,
            version: 1,
            payload: BytesValue::Inline(
                serde_json::to_vec(self)
                    .expect("serializable memory state")
                    .into(),
            ),
            refs: Vec::new(),
        }
    }

    fn reset(&mut self) {
        self.cursors.clear();
        self.guards.clear();
        self.input = None;
        self.next_input = None;
    }
}

fn valid_observation((path, observed): (&String, &ExpectedFile)) -> bool {
    validate_path(path).is_ok()
        && match observed {
            ExpectedFile::Absent => true,
            ExpectedFile::Version(version) => {
                version.len() == 64
                    && version
                        .bytes()
                        .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase())
            }
        }
}

pub(crate) struct MemoryCodec;
impl StateCodec for MemoryCodec {
    fn version(&self) -> u32 {
        1
    }
    fn validate(&self, namespace: &Namespace) -> Result<(), SafeFailure> {
        MemoryState::decode(namespace).map(|_| ())
    }
}

fn input<'a>(history: &'a CanonicalHistory, key: &InputKey) -> Option<&'a [Content]> {
    // New ordinary input must be at the request frontier, not in a committed prefix.
    if let Some(Message::Request(request)) = history.messages.last() {
        request.parts.iter().find_map(|part| match part {
            RequestPart::UserInput { input, content, .. } if input == key => {
                Some(content.as_slice())
            }
            _ => None,
        })
    } else {
        None
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum MemorySource {
    File,
    Record,
}

pub(crate) struct MemoryRuntime {
    owner: CapabilityId,
    state: Mutex<MemoryState>,
}

impl MemoryRuntime {
    pub fn bind<'a>(
        context: &BindContext<'_>,
        mounts: impl Iterator<Item = (&'a str, &'a str, MemoryEgress)>,
    ) -> Result<Self, SafeFailure> {
        Self::from_mounts(
            context.owner().clone(),
            &context.identity().history,
            context.state(),
            context.configuration().limits().allowed_hosts.as_ref(),
            mounts,
        )
    }

    pub(super) fn from_mounts<'a>(
        owner: CapabilityId,
        history: &HistoryScope,
        namespace: Option<&Namespace>,
        allowed_hosts: Option<&BTreeSet<String>>,
        mounts: impl Iterator<Item = (&'a str, &'a str, MemoryEgress)>,
    ) -> Result<Self, SafeFailure> {
        let mut identities = BTreeMap::new();
        let mut cursor_keys = BTreeSet::new();
        for (name, cursor_key, egress) in mounts {
            if !valid_identity(name)
                || !valid_identity(cursor_key)
                || identities
                    .insert(name.to_owned(), cursor_key.to_owned())
                    .is_some()
                || !cursor_keys.insert(cursor_key)
            {
                return Err(binding_invalid());
            }
            let policy = match egress {
                MemoryEgress::LocalOnly => EgressPolicy::LocalOnly,
                MemoryEgress::RemoteHost(host) if valid_identity(&host) => {
                    EgressPolicy::AllowedHosts(BTreeSet::from([host]))
                }
                MemoryEgress::RemoteHost(_) => return Err(binding_invalid()),
            };
            if !policy.enforces(allowed_hosts) {
                return Err(failure(
                    ErrorKind::InputOrBinding,
                    "memory_egress_denied",
                    "A memory backend's host falls outside allowed_hosts.",
                ));
            }
        }
        if identities.is_empty() {
            return Err(binding_invalid());
        }
        let data = if let Some(namespace) = namespace {
            let data = MemoryState::decode(namespace)?;
            if data.history != *history || data.mounts != identities {
                return Err(failure(
                    ErrorKind::StateOrIntegrity,
                    "memory_scope_changed",
                    "The checkpoint's memory visibility scope does not match the binding.",
                ));
            }
            data
        } else {
            MemoryState {
                issuer: uuid::Uuid::new_v4().simple().to_string(),
                history: history.clone(),
                compaction_generation: 0,
                mounts: identities,
                guard_first_reads: false,
                cursors: BTreeMap::new(),
                guards: BTreeMap::new(),
                input: None,
                next_input: None,
            }
        };
        Ok(Self {
            owner,
            state: Mutex::new(data),
        })
    }

    pub fn namespace(&self) -> Namespace {
        self.lock().namespace(self.owner.clone())
    }

    pub fn input(&self, key: &InputKey) {
        self.lock().next_input = Some(key.clone());
    }

    pub(super) async fn context<'a, F: Future<Output = Vec<FrozenBlock>>>(
        &self,
        view: &'a super::RunView<'_>,
        source: MemorySource,
        load: impl FnOnce(&'a [Content]) -> F,
    ) -> crate::run::ContextContribution {
        use crate::run::{ContextBlock, ContextContribution, ContextRetention};
        let history = view.history();
        if view.live_overlay {
            return ContextContribution::default();
        }
        let Some(content) = self
            .prepare(|key| input(history, key).is_some())
            .and_then(|key| input(history, &key))
        else {
            return ContextContribution::default();
        };
        let blocks = if let Some(blocks) = self.blocks() {
            blocks
        } else {
            let blocks = load(content).await;
            self.freeze(blocks.clone());
            blocks
        };
        let label = match source {
            MemorySource::File => "file",
            MemorySource::Record => "record",
        };
        let data = blocks
            .into_iter()
            .enumerate()
            .filter_map(|(index, block)| {
                let text = block.text?;
                let mut block = ContextBlock::sourced(
                    owlagent_core::ContextGroup::Memory,
                    "Memory",
                    label,
                    &digest(&text),
                    &text,
                    ContextRetention::Optional { priority: 0 },
                );
                block.memory = Some((source, index));
                Some(block)
            })
            .collect();
        ContextContribution {
            data,
            ..Default::default()
        }
    }

    pub fn prepare(&self, present: impl Fn(&InputKey) -> bool) -> Option<InputKey> {
        let mut state = self.lock();
        // Exact resume leaves new input queued; a cold replacement can include it now.
        if !state.next_input.as_ref().is_some_and(&present) {
            return state
                .input
                .as_ref()
                .filter(|input| present(&input.key))
                .map(|input| input.key.clone());
        }
        let key = state.next_input.take().expect("present ordinary input");
        state.input = Some(FirstInput {
            key: key.clone(),
            blocks: None,
            delivered: BTreeSet::new(),
        });
        Some(key)
    }

    pub fn blocks(&self) -> Option<Vec<FrozenBlock>> {
        self.lock().input.as_ref()?.blocks.clone()
    }

    pub fn freeze(&self, blocks: Vec<FrozenBlock>) {
        if let Some(input) = &mut self.lock().input {
            input.blocks.get_or_insert(blocks);
        }
    }

    pub fn cursor(&self, mount: &str) -> Option<String> {
        self.lock().cursors.get(mount).cloned()
    }

    pub fn guards(&self, mount: &str) -> Guards {
        self.lock().guards.get(mount).cloned().unwrap_or_default()
    }

    pub fn evidence(
        &self,
        mount: &str,
        paths: FileDependencies,
        own_write: bool,
    ) -> MemoryEvidence {
        MemoryEvidence {
            issuer: self.lock().issuer.clone(),
            mount: mount.to_owned(),
            paths,
            own_write,
        }
    }

    pub fn fold(&self, evidence: MemoryEvidence) {
        let mut state = self.lock();
        if evidence.issuer != state.issuer
            || !state.mounts.contains_key(&evidence.mount)
            || !evidence.paths.iter().all(valid_observation)
        {
            return;
        }
        let guard_first_reads = state.guard_first_reads;
        let guards = state.guards.entry(evidence.mount).or_default();
        if evidence.own_write {
            for (path, observed) in evidence.paths {
                if let Some(active) = guards.active.get_mut(&path) {
                    *active = observed.clone();
                }
                if let Some(pending) = guards.pending.get_mut(&path) {
                    *pending = observed;
                }
            }
        } else if guards.accepts(&evidence.paths) {
            if guard_first_reads {
                for (path, observed) in &evidence.paths {
                    guards
                        .active
                        .entry(path.clone())
                        .or_insert_with(|| observed.clone());
                }
            }
            guards.pending.extend(evidence.paths);
        }
    }

    #[cfg(feature = "realtime")]
    pub(super) fn accept_live_opening(
        &self,
        blocks: Vec<FrozenBlock>,
        delivered: &BTreeSet<usize>,
    ) {
        let mut state = self.lock();
        state.input = None;
        state.next_input = None;
        state.guard_first_reads = true;
        Self::deliver_blocks(&mut state, blocks, delivered);
    }

    pub fn select(&self, delivered: BTreeSet<usize>) {
        if let Some(input) = &mut self.lock().input {
            input.delivered = delivered;
        }
    }

    pub fn accept(&self) -> Vec<crate::run::MemoryDelivery> {
        let mut state = self.lock();
        let (blocks, delivered) = state.input.take().map_or_else(Default::default, |input| {
            (input.blocks.unwrap_or_default(), input.delivered)
        });
        Self::deliver_blocks(&mut state, blocks, &delivered)
    }

    pub(super) fn accept_detached(
        &self,
        blocks: Vec<FrozenBlock>,
        delivered: &BTreeSet<usize>,
    ) -> Vec<crate::run::MemoryDelivery> {
        Self::deliver_blocks(&mut self.lock(), blocks, delivered)
    }

    fn deliver_blocks(
        state: &mut MemoryState,
        blocks: Vec<FrozenBlock>,
        delivered: &BTreeSet<usize>,
    ) -> Vec<crate::run::MemoryDelivery> {
        for guards in state.guards.values_mut() {
            guards.active.append(&mut guards.pending);
        }
        blocks
            .into_iter()
            .enumerate()
            .filter(|(_, block)| !block.mount.is_empty())
            .map(|(index, block)| {
                let sent = delivered.contains(&index);
                let guards = state.guards.entry(block.mount.clone()).or_default();
                let trackable = guards.accepts(&block.paths);
                if sent && trackable {
                    guards.active.extend(block.paths);
                    if let Some(cursor) = &block.cursor {
                        state.cursors.insert(block.mount.clone(), cursor.clone());
                    }
                }
                crate::run::MemoryDelivery {
                    mount: block.mount,
                    status: if block.text.is_some() && !sent {
                        MemoryStatus::Omitted
                    } else {
                        block.status
                    },
                    cursor: ((sent && trackable) || block.status == MemoryStatus::Unchanged)
                        .then_some(block.cursor)
                        .flatten(),
                    digests: if sent { block.digests } else { BTreeMap::new() },
                    truncated: block.truncated,
                }
            })
            .collect()
    }

    pub(super) fn reset_detached(&self) {
        self.lock().reset();
    }

    pub fn sync_history(&self, generation: usize) {
        let mut state = self.lock();
        if state.compaction_generation != generation {
            state.reset();
            state.compaction_generation = generation;
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, MemoryState> {
        self.state.lock().expect("memory state lock")
    }
}

fn valid_identity(value: &str) -> bool {
    !value.trim().is_empty() && value.len() <= 256 && !value.chars().any(char::is_control)
}

pub(crate) fn binding_invalid() -> SafeFailure {
    failure(
        ErrorKind::InputOrBinding,
        "memory_mount_invalid",
        "Memory requires unique mount names, visibility keys, and typed store bindings.",
    )
}
fn state_invalid() -> SafeFailure {
    failure(
        ErrorKind::StateOrIntegrity,
        "memory_state_invalid",
        "The checkpoint contains invalid memory state.",
    )
}

pub(crate) fn safe(code: &str, message: &str) -> SafeFailure {
    let mut error = failure(ErrorKind::ToolOrExecution, code, message);
    error.effect = Some(EffectDisposition::NotDispatched);
    error
}

pub(crate) fn store_error(error: StoreError, write: bool) -> SafeFailure {
    match error {
        StoreError::OutcomeUnknown if write => {
            let mut error = safe(
                "write_unconfirmed",
                "The store could not confirm the original write. Reconcile it before attempting another write.",
            );
            error.effect = Some(EffectDisposition::UnknownEffect);
            error
        }
        StoreError::Denied => safe(
            "memory_access_denied",
            "The selected memory operation is not authorized.",
        ),
        StoreError::InvalidRef => safe(
            "memory_invalid_reference",
            "The memory path, cursor, or format is invalid.",
        ),
        StoreError::InvalidLimit | StoreError::Quota => safe(
            "memory_limit",
            "The memory operation exceeded a configured limit.",
        ),
        _ => safe(
            "memory_unavailable",
            "The selected memory data is unavailable.",
        ),
    }
}

pub(crate) fn declaration(
    name: &str,
    description: &str,
    fields: &[(&str, &str, bool)],
    read: bool,
    sequential: bool,
) -> ToolDeclaration {
    let mut properties = serde_json::Map::from_iter([("mount".into(), json!({"type": "string"}))]);
    let mut required = vec!["mount"];
    for &(field, kind, required_field) in fields {
        properties.insert(field.into(), json!({"type": kind}));
        if required_field {
            required.push(field);
        }
    }
    let mut tool = ToolDeclaration::new(
        name,
        json!({"type": "object", "properties": properties, "required": required, "additionalProperties": false}),
    );
    tool.description = Some(description.to_owned());
    tool.max_dispatch_bytes = Some(512 * 1024);
    tool.max_result_bytes = 512 * 1024;
    tool.retry_limit = u32::from(read);
    tool.transferable = false;
    if sequential {
        tool.ordering = OrderingPolicy::BatchSequential;
    }
    tool
}

pub(crate) fn content(value: Value) -> Vec<Content> {
    vec![Content::Structured {
        role: "memory".into(),
        value,
    }]
}

pub(crate) fn digest(text: &str) -> String {
    hex::encode(Sha256::digest(text.as_bytes()))
}

pub(crate) fn escape(text: &str) -> String {
    let mut escaped = String::with_capacity(text.len());
    for ch in text.chars() {
        escaped.push_str(match ch {
            '&' => "&amp;",
            '<' => "&lt;",
            '>' => "&gt;",
            '"' => "&quot;",
            '\'' => "&apos;",
            ch if ch.is_control() && !matches!(ch, '\n' | '\t' | '\r') => "�",
            _ => {
                escaped.push(ch);
                continue;
            }
        });
    }
    escaped
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(feature = "realtime")]
    #[test]
    fn live_opening_commit_and_first_read_guards_do_not_promote_rereads() {
        use owlagent_core::{InputId, InputSource, LineageId, ThreadId};
        let memory = MemoryRuntime::from_mounts(
            CapabilityId::new(FILE_OWNER),
            &HistoryScope {
                thread_id: ThreadId::new("thread"),
                lineage_id: LineageId::new("lineage"),
            },
            None,
            None,
            [("notes", "cursor-key", MemoryEgress::LocalOnly)].into_iter(),
        )
        .unwrap();
        let observation = |path: &str, char: &str| {
            FileDependencies::from([(path.to_owned(), ExpectedFile::Version(char.repeat(64)))])
        };
        let opening = FrozenBlock {
            mount: "notes".into(),
            status: MemoryStatus::Full,
            text: Some("entry".into()),
            cursor: Some("current".into()),
            paths: observation("always.md", "a"),
            digests: BTreeMap::new(),
            truncated: false,
        };
        let input = |id| InputKey {
            source: InputSource::new("fixture"),
            input_id: InputId::new(id),
        };
        let interrupted = input("interrupted");
        let queued = input("queued");
        let older = FrozenBlock {
            cursor: Some("interrupted".into()),
            paths: observation("always.md", "c"),
            ..opening.clone()
        };
        {
            let mut state = memory.lock();
            state.input = Some(FirstInput {
                key: interrupted.clone(),
                blocks: Some(vec![older]),
                delivered: BTreeSet::from([0]),
            });
            state.next_input = Some(queued);
        }
        assert_eq!(memory.cursor("notes"), None);
        assert!(memory.guards("notes").active.is_empty());
        memory.accept_live_opening(vec![opening], &BTreeSet::from([0]));
        assert_eq!(memory.prepare(|_| true), None);
        assert!(memory.blocks().is_none());
        assert_eq!(memory.accept(), [] as [crate::run::MemoryDelivery; 0]);
        assert_eq!(
            memory.guards("notes").active["always.md"],
            ExpectedFile::Version("a".repeat(64))
        );
        memory.fold(memory.evidence("notes", observation("first.md", "a"), false));
        memory.fold(memory.evidence("notes", observation("first.md", "b"), false));
        assert_eq!(memory.cursor("notes").as_deref(), Some("current"));
        let guards = memory.guards("notes");
        assert_eq!(
            guards.active["first.md"],
            ExpectedFile::Version("a".repeat(64))
        );
        assert_eq!(
            guards.pending["first.md"],
            ExpectedFile::Version("b".repeat(64))
        );
        assert!(guards.active.contains_key("always.md"));
    }

    #[test]
    fn queued_input_preserves_frozen_resume_until_it_reaches_the_request() {
        use owlagent_core::{InputId, InputSource, LineageId, ThreadId};
        let runtime = MemoryRuntime {
            owner: CapabilityId::new(FILE_OWNER),
            state: Mutex::new(MemoryState {
                issuer: "test".into(),
                compaction_generation: 0,
                history: HistoryScope {
                    thread_id: ThreadId::new("thread"),
                    lineage_id: LineageId::new("lineage"),
                },
                mounts: BTreeMap::new(),
                guard_first_reads: false,
                cursors: BTreeMap::new(),
                guards: BTreeMap::new(),
                input: None,
                next_input: None,
            }),
        };
        let key = |id| InputKey {
            source: InputSource::new("test"),
            input_id: InputId::new(id),
        };
        let (old, new) = (key("old"), key("new"));
        runtime.input(&old);
        assert_eq!(runtime.prepare(|_| true), Some(old.clone()));
        runtime.freeze(Vec::new());
        runtime.input(&new);
        assert_eq!(runtime.prepare(|key| key == &old), Some(old));
        assert!(runtime.blocks().is_some());
        assert_eq!(runtime.prepare(|_| true), Some(new));
        assert!(runtime.blocks().is_none());
    }

    #[test]
    fn read_set_limit_counts_the_union_without_eviction() {
        let mut guards = Guards {
            active: (0..MAX_READ_SET - 1)
                .map(|i| (format!("{i}.md"), ExpectedFile::Absent))
                .collect(),
            pending: [
                ("0.md".into(), ExpectedFile::Absent),
                ("last.md".into(), ExpectedFile::Absent),
            ]
            .into(),
        };
        assert!(guards.accepts(&FileDependencies::from([(
            "last.md".into(),
            ExpectedFile::Absent
        )])));
        assert!(!guards.accepts(&FileDependencies::from([(
            "overflow.md".into(),
            ExpectedFile::Absent
        )])));
        guards.active.append(&mut guards.pending);
        assert_eq!(guards.active.len(), MAX_READ_SET);
    }
}
