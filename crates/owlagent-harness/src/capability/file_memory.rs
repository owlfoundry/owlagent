//! Run-bound and detached access to Host-authorized UTF-8 trees.

use std::{collections::BTreeSet, sync::Arc};

use owlagent_core::{Content, HistoryScope, SafeFailure};
use owlagent_storage::{
    StoreError,
    memory::file::{
        ExpectedFile, FileConflict, FileConflictKind, FileDependencies, FileEntry, FileMatch,
        FileMemoryStore, FileMutation, FileMutationOutcome, MutationOrigin, text_prefix,
        validate_path,
    },
};
use serde_json::{Value, json};

use super::{
    Binding, Capability, CapabilityId, CapabilityRequirements, ResourceRequirement, StateCodec,
    memory::{
        self, FrozenBlock, Guards, MemoryAccess, MemoryCodec, MemoryResult, MemoryRuntime, safe,
        store_error,
    },
};
use crate::{run::BindContext, tools::Toolset};

const VIEW_BYTES: usize = 16 * 1024;
const WRITE_RETRIES: usize = 3;

#[derive(Clone)]
pub struct FileMemoryMount {
    pub name: String,
    /// A stable identity for this tree and its visible scope. Change it on a scope change.
    pub cursor_key: String,
    pub access: MemoryAccess,
    pub always_load: Vec<String>,
    pub store: Arc<dyn FileMemoryStore>,
}

pub struct FileMemoryMounts(pub Vec<FileMemoryMount>);

#[derive(Clone, Debug)]
pub struct FileMemoryCapability(CapabilityId);

impl Default for FileMemoryCapability {
    fn default() -> Self {
        Self(CapabilityId::new(memory::FILE_OWNER))
    }
}

impl FileMemoryCapability {
    #[must_use]
    pub fn owner(&self) -> &CapabilityId {
        &self.0
    }
}

impl crate::capability::TypedCapabilityInput for FileMemoryCapability {
    type Input = FileMemoryMounts;
}

impl Capability for FileMemoryCapability {
    fn id(&self) -> &CapabilityId {
        self.owner()
    }

    fn requirements(&self) -> CapabilityRequirements {
        CapabilityRequirements {
            host_input: ResourceRequirement::Required,
            ..CapabilityRequirements::default()
        }
    }

    fn state_codec(&self) -> Option<Arc<dyn StateCodec>> {
        Some(Arc::new(MemoryCodec))
    }

    fn bind(self: std::sync::Arc<Self>, context: BindContext<'_>) -> Result<Binding, SafeFailure> {
        let mounts = &context
            .input::<FileMemoryMounts>()
            .ok_or_else(memory::binding_invalid)?
            .0;
        validate_mounts(mounts)?;
        let state = MemoryRuntime::bind(
            &context,
            mounts.iter().map(|mount| {
                (
                    mount.name.as_str(),
                    mount.cursor_key.as_str(),
                    mount.store.egress(),
                )
            }),
        )?;
        Ok(Binding::shared(Arc::new(BoundFiles {
            mounts: mounts.clone(),
            state,
            conversation: context.identity().history.thread_id.as_str().to_owned(),
        }))
        .with_hooks(self))
    }
}
impl crate::capability::BoundCapability for FileMemoryCapability {
    fn context<'a>(
        &'a self,
        view: super::RunView<'a>,
    ) -> super::HookFuture<'a, crate::run::ContextContribution> {
        Box::pin(async move {
            let bound = view.service::<Arc<BoundFiles>>().expect("bound memory");
            Ok(bound
                .state
                .context(&view, super::memory::MemorySource::File, |_| async move {
                    bound.context().await
                })
                .await)
        })
    }
    fn checkpoint(
        &self,
        view: crate::capability::RunView<'_>,
    ) -> Result<Option<crate::capability::Namespace>, SafeFailure> {
        Ok(view
            .peer::<Arc<BoundFiles>>(view.owner())
            .map(|bound| bound.state.namespace()))
    }

    fn wraps(&self, _: crate::capability::HookPhase) -> bool {
        false
    }
    fn toolsets(self: std::sync::Arc<Self>) -> Vec<std::sync::Arc<dyn crate::tools::BoundToolset>> {
        vec![self]
    }
}
impl crate::tools::BoundToolset for FileMemoryCapability {
    fn id(&self) -> &'static str {
        "FileMemoryCapability"
    }
    fn prepare<'a>(
        &'a self,
        context: crate::capability::RunView<'a>,
    ) -> crate::capability::HookFuture<'a, crate::tools::Toolset> {
        Box::pin(async move {
            Ok(context
                .service::<Arc<BoundFiles>>()
                .expect("bound file memory")
                .tools())
        })
    }
}

fn validate_mounts(mounts: &[FileMemoryMount]) -> Result<(), SafeFailure> {
    if mounts
        .iter()
        .flat_map(|mount| &mount.always_load)
        .any(|path| validate_path(path).is_err())
    {
        return Err(memory::binding_invalid());
    }
    Ok(())
}

/// File memory for an independently authorized Host bridge. No Run or checkpoint is needed.
/// The Host owns peer tool authorization and uses one session for one conversation and mount scope.
pub struct FileMemorySession(BoundFiles);

impl FileMemorySession {
    /// # Errors
    /// Rejects invalid mount identities, paths, or backends outside the supplied egress ceiling.
    pub fn new(
        history: &HistoryScope,
        mounts: FileMemoryMounts,
        allowed_hosts: Option<&BTreeSet<String>>,
    ) -> Result<Self, SafeFailure> {
        validate_mounts(&mounts.0)?;
        let state = MemoryRuntime::from_mounts(
            CapabilityId::new(memory::FILE_OWNER),
            history,
            None,
            allowed_hosts,
            mounts.0.iter().map(|mount| {
                (
                    mount.name.as_str(),
                    mount.cursor_key.as_str(),
                    mount.store.egress(),
                )
            }),
        )?;
        Ok(Self(BoundFiles {
            mounts: mounts.0,
            state,
            conversation: history.thread_id.as_str().to_owned(),
        }))
    }

    /// The same schemas and access-filtered tool inventory as the Run capability.
    #[must_use]
    pub fn declarations(&self) -> Vec<crate::tools::ToolDeclaration> {
        self.0.operations().map(Operation::declaration).collect()
    }

    /// Project current memory. Commit only after the peer accepts the corresponding turn.
    pub async fn project_context(&mut self) -> FileMemoryProjection<'_> {
        self.0.project_context().await
    }

    /// Clear cursors and guards when the peer replaces its context or loses it.
    pub fn reset_context(&mut self) {
        self.0.state.reset_detached();
    }

    /// Execute a declared command. Read observations become pending only on confirmed delivery.
    /// Successful mutations update already tracked versions even if reply delivery fails.
    ///
    /// # Errors
    /// Unknown, invalid, disallowed, or unsuccessful store operations fail without a reply.
    pub async fn call(
        &mut self,
        name: &str,
        args: Value,
    ) -> Result<FileMemoryReply<'_>, SafeFailure> {
        let operation = self
            .0
            .operations()
            .find(|op| op.spec().0 == name)
            .ok_or_else(|| store_error(StoreError::Denied, false))?;
        let declaration = operation.declaration();
        if declaration
            .max_dispatch_bytes
            .is_some_and(|limit| crate::json_size::compact_bytes(&args, limit).is_none())
        {
            return Err(store_error(StoreError::InvalidLimit, false));
        }
        memory::validate_arguments(&declaration.schema, &args)?;
        let mut result = memory::bound_result(
            self.0.call(operation, args).await?,
            declaration.max_result_bytes,
        );
        if let Some(evidence) = result.evidence.take_if(|evidence| evidence.own_write) {
            self.0.state.fold(evidence);
        }
        Ok(FileMemoryReply {
            result,
            state: &self.0.state,
        })
    }
}

/// A sampled projection. Dropping it does not acknowledge context or promote pending reads.
pub struct FileMemoryProjection<'a> {
    blocks: Vec<FrozenBlock>,
    state: &'a MemoryRuntime,
}

impl FileMemoryProjection<'_> {
    /// Indices identify only the current projection, plus their logical mounts and escaped text.
    pub fn blocks(&self) -> impl Iterator<Item = (usize, &str, &str)> {
        self.blocks.iter().enumerate().filter_map(|(index, block)| {
            Some((index, block.mount.as_str(), block.text.as_deref()?))
        })
    }

    /// Commit exactly the blocks delivered to the admitted peer turn and promote prior reads.
    #[must_use]
    pub fn confirm_delivery(self, delivered: &BTreeSet<usize>) -> Vec<crate::run::MemoryDelivery> {
        self.state.accept_detached(self.blocks, delivered)
    }

    #[cfg(feature = "realtime")]
    pub(crate) fn confirm_live_opening(self, delivered: &BTreeSet<usize>) {
        self.state.accept_detached(self.blocks, delivered);
        self.state.guard_first_reads();
    }
}

/// A bounded tool result, including an optional conflict snapshot with untrusted content.
pub struct FileMemoryReply<'a> {
    result: MemoryResult,
    state: &'a MemoryRuntime,
}

impl FileMemoryReply<'_> {
    #[must_use]
    pub fn content(&self) -> &[Content] {
        &self.result.content
    }

    #[must_use]
    pub fn error(&self) -> Option<&SafeFailure> {
        self.result.error.as_ref()
    }

    /// Track observations from the exact result the peer received. Dropping it tracks no reads.
    pub fn confirm_delivery(self) {
        if let Some(evidence) = self.result.evidence {
            self.state.fold(evidence);
        }
    }
}

pub(crate) struct BoundFiles {
    pub mounts: Vec<FileMemoryMount>,
    pub state: MemoryRuntime,
    conversation: String,
}

#[derive(Clone, Copy)]
enum Operation {
    View,
    Grep,
    Create,
    Edit,
    Append,
    Move,
    Delete,
}

impl Operation {
    const ALL: [Self; 7] = [
        Self::View,
        Self::Grep,
        Self::Create,
        Self::Edit,
        Self::Append,
        Self::Move,
        Self::Delete,
    ];

    fn declaration(self) -> crate::tools::ToolDeclaration {
        let (name, description, fields) = self.spec();
        memory::declaration(name, description, fields, self.read(), true)
    }

    fn read(self) -> bool {
        matches!(self, Self::View | Self::Grep)
    }

    fn spec(
        self,
    ) -> (
        &'static str,
        &'static str,
        &'static [(&'static str, &'static str, bool)],
    ) {
        match self {
            Self::View => (
                "memory_file_view",
                "View a UTF-8 file (with its version) or list a logical directory.",
                &[
                    ("path", "string", false),
                    ("offset", "integer", false),
                    ("limit", "integer", false),
                ],
            ),
            Self::Grep => (
                "memory_file_grep",
                "Find literal matching lines in a memory tree or path.",
                &[
                    ("query", "string", true),
                    ("path", "string", false),
                    ("case_sensitive", "boolean", false),
                    ("limit", "integer", false),
                ],
            ),
            Self::Create => (
                "memory_file_create",
                "Create a new memory file at an absent path.",
                &[("path", "string", true), ("text", "string", true)],
            ),
            Self::Edit => (
                "memory_file_edit",
                "Replace exactly one literal old_string in a memory file.",
                &[
                    ("path", "string", true),
                    ("old_string", "string", true),
                    ("new_string", "string", true),
                ],
            ),
            Self::Append => (
                "memory_file_append",
                "Append text, adding a separating newline if needed.",
                &[("path", "string", true), ("text", "string", true)],
            ),
            Self::Move => (
                "memory_file_move",
                "Atomically move an existing file to an absent path.",
                &[("path", "string", true), ("destination", "string", true)],
            ),
            Self::Delete => (
                "memory_file_delete",
                "Delete a file using the exact version from view.",
                &[("path", "string", true), ("version", "string", true)],
            ),
        }
    }
}

impl BoundFiles {
    pub(crate) async fn project_context(&self) -> FileMemoryProjection<'_> {
        FileMemoryProjection {
            blocks: self.context().await,
            state: &self.state,
        }
    }

    fn operations(&self) -> impl Iterator<Item = Operation> {
        let writable = self
            .mounts
            .iter()
            .any(|mount| mount.access == MemoryAccess::ReadWrite);
        Operation::ALL
            .into_iter()
            .filter(move |op| op.read() || writable)
    }

    fn tools(self: &Arc<Self>) -> Toolset {
        self.operations().fold(Toolset::default(), |tools, op| {
            let bound = self.clone();
            tools.tool(memory::tool(op.declaration(), move |args| {
                let bound = bound.clone();
                Box::pin(async move { bound.call(op, args).await })
            }))
        })
    }

    async fn call(&self, op: Operation, args: Value) -> Result<MemoryResult, SafeFailure> {
        let mount = self
            .mounts
            .iter()
            .find(|mount| Some(mount.name.as_str()) == args["mount"].as_str())
            .filter(|mount| op.read() || mount.access == MemoryAccess::ReadWrite)
            .ok_or_else(|| store_error(StoreError::Denied, false))?;
        let path = args["path"].as_str().unwrap_or_default();
        if !path.is_empty() || !op.read() {
            validate_path(path).map_err(|error| store_error(error, false))?;
        }
        if matches!(op, Operation::Move) {
            let destination = args["destination"].as_str().expect("validated destination");
            validate_path(destination).map_err(|error| store_error(error, false))?;
        }
        let guards = self.state.guards(&mount.name);
        if op.read() {
            let (value, paths) = if matches!(op, Operation::View) {
                view(mount, path, &args).await?
            } else {
                grep(mount, path, &args).await?
            };
            if !guards.accepts(&paths) {
                return Err(safe(
                    "read_set_full",
                    "This memory already tracks 2048 paths; the new observations were not delivered.",
                ));
            }
            return Ok(success(&self.state, value, mount, paths, false));
        }
        let retry = matches!(op, Operation::Edit | Operation::Append | Operation::Move)
            && !guards.active.contains_key(path);
        for attempt in 0..=WRITE_RETRIES {
            let mutation = prepare_mutation(mount, op, path, &args).await?;
            let result = mount
                .store
                .mutate(
                    MutationOrigin {
                        conversation: &self.conversation,
                        operation: op.spec().0,
                    },
                    &guards.active,
                    mutation,
                )
                .await
                .map_err(|error| store_error(error, true))?;
            match result {
                FileMutationOutcome::Applied { entry, changed } => {
                    let mut paths = FileDependencies::from([(path.into(), ExpectedFile::Absent)]);
                    if let Some(entry) = &entry {
                        paths.insert(
                            entry.path.clone(),
                            ExpectedFile::Version(entry.version.clone()),
                        );
                    }
                    return Ok(success(
                        &self.state,
                        json!({"entry": entry, "changed": changed}),
                        mount,
                        paths,
                        true,
                    ));
                }
                FileMutationOutcome::Conflict(conflict) => {
                    let (code, message) = match conflict.kind {
                        FileConflictKind::ReadConflict => (
                            "read_conflict",
                            "A file observed by this conversation has changed. Review its current value before writing again.",
                        ),
                        FileConflictKind::VersionMismatch if retry && conflict.path == path => {
                            if attempt < WRITE_RETRIES {
                                continue;
                            }
                            (
                                "conflict_retries_exhausted",
                                "The source kept changing during guarded retries.",
                            )
                        }
                        FileConflictKind::VersionMismatch => (
                            "version_mismatch",
                            "The file no longer matches the target precondition.",
                        ),
                        FileConflictKind::DestinationOccupied => {
                            ("version_mismatch", "The move destination already exists.")
                        }
                    };
                    return Ok(conflict_result(
                        &self.state,
                        mount,
                        &guards,
                        &conflict,
                        safe(code, message),
                    ));
                }
            }
        }
        unreachable!("bounded write loop returns its final outcome")
    }
}

fn conflict_result(
    state: &MemoryRuntime,
    mount: &FileMemoryMount,
    guards: &Guards,
    conflict: &FileConflict,
    error: SafeFailure,
) -> MemoryResult {
    let observed = conflict
        .current
        .as_ref()
        .map_or(ExpectedFile::Absent, |view| {
            ExpectedFile::Version(view.entry.version.clone())
        });
    let paths = FileDependencies::from([(conflict.path.clone(), observed)]);
    let (value, evidence) = if guards.accepts(&paths) {
        (
            json!({"path": conflict.path, "current": conflict.current}),
            Some(state.evidence(&mount.name, paths, false)),
        )
    } else {
        // Omitting the snapshot is different from proving absence.
        (json!({"path": conflict.path}), None)
    };
    MemoryResult {
        content: memory::content(value),
        error: Some(error),
        evidence,
    }
}

fn success(
    state: &MemoryRuntime,
    value: Value,
    mount: &FileMemoryMount,
    paths: FileDependencies,
    own_write: bool,
) -> MemoryResult {
    MemoryResult {
        content: memory::content(value),
        error: None,
        evidence: Some(state.evidence(&mount.name, paths, own_write)),
    }
}

fn number(args: &Value, field: &str, default: usize) -> Result<usize, SafeFailure> {
    args[field].as_u64().map_or(Ok(default), |value| {
        usize::try_from(value).map_err(|_| store_error(StoreError::InvalidLimit, false))
    })
}

fn limit(args: &Value, default: usize) -> Result<usize, SafeFailure> {
    let limit = number(args, "limit", default)?;
    if (1..=100).contains(&limit) {
        Ok(limit)
    } else {
        Err(store_error(StoreError::InvalidLimit, false))
    }
}

fn observations(entries: &[FileEntry]) -> FileDependencies {
    entries
        .iter()
        .map(|entry| {
            (
                entry.path.clone(),
                ExpectedFile::Version(entry.version.clone()),
            )
        })
        .collect()
}

fn is_descendant(path: &str, parent: &str) -> bool {
    parent.is_empty()
        || path
            .strip_prefix(parent)
            .is_some_and(|tail| tail.starts_with('/'))
}

async fn view(
    mount: &FileMemoryMount,
    path: &str,
    args: &Value,
) -> Result<(Value, FileDependencies), SafeFailure> {
    let offset = number(args, "offset", 0)?;
    let limit = limit(args, 50)?;
    if !path.is_empty()
        && let Some(view) = mount
            .store
            .read(path, VIEW_BYTES)
            .await
            .map_err(|error| store_error(error, false))?
    {
        let paths = observations(std::slice::from_ref(&view.entry));
        return Ok((json!(view), paths));
    }
    let entries = mount
        .store
        .list()
        .await
        .map_err(|error| store_error(error, false))?;
    let mut entries = entries
        .into_iter()
        .filter(|entry| is_descendant(&entry.path, path))
        .peekable();
    if entries.peek().is_none() && !path.is_empty() {
        // Recheck absence after listing so a concurrent exact-path create can't be reported as absent.
        if let Some(view) = mount
            .store
            .read(path, VIEW_BYTES)
            .await
            .map_err(|error| store_error(error, false))?
        {
            let paths = observations(std::slice::from_ref(&view.entry));
            return Ok((json!(view), paths));
        }
        return Ok((
            json!({"path": path, "current": null}),
            FileDependencies::from([(path.into(), ExpectedFile::Absent)]),
        ));
    }
    let mut entries = entries.skip(offset);
    let page: Vec<_> = entries.by_ref().take(limit).collect();
    let paths = observations(&page);
    Ok((
        json!({"entries": page, "more": entries.next().is_some()}),
        paths,
    ))
}

async fn grep(
    mount: &FileMemoryMount,
    path: &str,
    args: &Value,
) -> Result<(Value, FileDependencies), SafeFailure> {
    let query = args["query"].as_str().unwrap_or_default();
    if query.is_empty() || query.len() > 1024 {
        return Err(store_error(StoreError::InvalidLimit, false));
    }
    let limit = limit(args, 50)?;
    let sensitive = args["case_sensitive"].as_bool().unwrap_or(false);
    let native = if path.is_empty() {
        mount
            .store
            .search(query, sensitive, limit)
            .await
            .map_err(|error| store_error(error, false))?
    } else {
        None
    };
    let (matches, bounded) = if let Some(matches) = native {
        (matches, false)
    } else {
        scan(mount, path, query, sensitive, limit).await?
    };
    let mut paths = FileDependencies::new();
    let mut hits = Vec::new();
    for hit in matches.into_iter().take(limit) {
        let line = text_prefix(&hit.line, 1024);
        let version = ExpectedFile::Version(hit.version.clone());
        if paths.get(&hit.path).is_some_and(|prior| prior != &version) {
            return Err(store_error(StoreError::Integrity, false));
        }
        paths.insert(hit.path.clone(), version);
        hits.push(json!({"path": hit.path, "version": hit.version, "line_number": hit.line_number, "line": line, "truncated": hit.truncated || line.len() < hit.line.len()}));
    }
    Ok((json!({"matches": hits, "bounded": bounded}), paths))
}

async fn scan(
    mount: &FileMemoryMount,
    path: &str,
    query: &str,
    sensitive: bool,
    limit: usize,
) -> Result<(Vec<FileMatch>, bool), SafeFailure> {
    let entries = mount
        .store
        .list()
        .await
        .map_err(|error| store_error(error, false))?;
    let query = if sensitive {
        query.to_owned()
    } else {
        query.to_lowercase()
    };
    let mut hits = Vec::new();
    let mut budget = 256 * 1024;
    let mut bounded = false;
    let entries = entries
        .into_iter()
        .filter(|entry| entry.path == path || is_descendant(&entry.path, path));
    for (i, entry) in entries.enumerate() {
        if i == 128 || budget == 0 || hits.len() == limit {
            return Ok((hits, true));
        }
        let Some(view) = mount
            .store
            .read(&entry.path, budget.min(VIEW_BYTES))
            .await
            .map_err(|error| store_error(error, false))?
        else {
            continue;
        };
        budget = budget.saturating_sub(view.text.len());
        bounded |= view.truncated;
        for (line_index, line) in view.text.lines().enumerate() {
            let matches = if sensitive {
                line.contains(&query)
            } else {
                line.to_lowercase().contains(&query)
            };
            if matches {
                if hits.len() == limit {
                    return Ok((hits, true));
                }
                hits.push(FileMatch {
                    path: entry.path.clone(),
                    version: view.entry.version.clone(),
                    line_number: line_index + 1,
                    line: line.into(),
                    truncated: view.truncated
                        && !view.text.ends_with('\n')
                        && line_index == view.text.bytes().filter(|byte| *byte == b'\n').count(),
                });
            }
        }
    }
    Ok((hits, bounded))
}

async fn prepare_mutation(
    mount: &FileMemoryMount,
    op: Operation,
    path: &str,
    args: &Value,
) -> Result<FileMutation, SafeFailure> {
    let text = || args["text"].as_str().expect("validated text");
    match op {
        Operation::Create => {
            return Ok(FileMutation::Write {
                path: path.into(),
                expected: ExpectedFile::Absent,
                text: text().into(),
            });
        }
        Operation::Delete => {
            return Ok(FileMutation::Delete {
                path: path.into(),
                version: args["version"].as_str().expect("validated version").into(),
            });
        }
        _ => (),
    }
    let Some(view) = mount
        .store
        .read(path, usize::MAX)
        .await
        .map_err(|error| store_error(error, false))?
    else {
        return Err(safe(
            "memory_file_missing",
            "The source file does not exist.",
        ));
    };
    if view.truncated {
        return Err(store_error(StoreError::Integrity, false));
    }
    let mut current = view.text;
    match op {
        Operation::Move => Ok(FileMutation::Move {
            from: path.into(),
            source_version: view.entry.version,
            to: args["destination"]
                .as_str()
                .expect("validated destination")
                .into(),
        }),
        Operation::Append | Operation::Edit => {
            if matches!(op, Operation::Append) {
                if !current.is_empty()
                    && !current.ends_with('\n')
                    && !text().starts_with('\n')
                    && !text().is_empty()
                {
                    current.push('\n');
                }
                current.push_str(text());
            } else {
                let old = args["old_string"].as_str().expect("validated old string");
                let replacement = args["new_string"].as_str().expect("validated new string");
                let found = old
                    .chars()
                    .next()
                    .and_then(|first| {
                        current
                            .find(old)
                            .filter(|&index| !current[index + first.len_utf8()..].contains(old))
                    })
                    .ok_or_else(|| {
                        safe(
                            "memory_edit_match",
                            "old_string must occur exactly once in the source file.",
                        )
                    })?;
                current.replace_range(found..found + old.len(), replacement);
            }
            Ok(FileMutation::Write {
                path: path.into(),
                expected: ExpectedFile::Version(view.entry.version),
                text: current,
            })
        }
        _ => unreachable!("non-RMW operation already resolved"),
    }
}

mod context;
