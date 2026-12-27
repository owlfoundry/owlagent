use std::{
    collections::{BTreeMap, HashSet},
    path::{Path, PathBuf},
    sync::Mutex,
};

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::{
    MemoryPayloads, Payload, Payloads,
    directory::{Directory, DirectoryIndex},
    lower_hex, random_uuid,
    worker::Worker,
};
use crate::{
    StoreError, StoreFuture,
    memory::{
        MemoryEgress,
        file::{
            CONFLICT_SNAPSHOT_BYTES, ChangeSet, DEFAULT_WRITE_BYTES, ExpectedFile, FileChanges,
            FileConflict, FileConflictKind, FileDependencies, FileEntry, FileMemoryStore,
            FileMutation, FileMutationOutcome, FileView, MAX_DESCRIPTION_CHARS,
            MAX_FRONTMATTER_BYTES, MutationOrigin, text_prefix, validate_path,
        },
    },
};

#[derive(Clone, Serialize, Deserialize)]
struct Entry {
    version: String,
    size: u64,
    description: Option<String>,
    payload_id: String,
}

impl Entry {
    fn metadata(&self, path: &str) -> FileEntry {
        FileEntry {
            path: path.into(),
            version: self.version.clone(),
            size: self.size,
            description: self.description.clone(),
        }
    }
}

#[derive(Clone, Default, Serialize, Deserialize)]
#[serde(transparent)]
struct Index(BTreeMap<String, Entry>);

impl DirectoryIndex for Index {
    fn payload_name(name: &str) -> bool {
        random_uuid(name)
    }

    fn retains_payload(&self, name: &str) -> bool {
        self.0.values().any(|entry| entry.payload_id == name)
    }

    fn payload_retention(&self) -> impl Fn(&str) -> bool {
        let ids: HashSet<_> = self
            .0
            .values()
            .map(|entry| entry.payload_id.as_str())
            .collect();
        move |id| ids.contains(id)
    }
}

impl Index {
    fn validate(&self) -> Result<(), StoreError> {
        let mut ids = HashSet::with_capacity(self.0.len());
        for (path, entry) in &self.0 {
            if validate_path(path).is_err()
                || !lower_hex(&entry.version, 64)
                || !random_uuid(&entry.payload_id)
                || !ids.insert(&entry.payload_id)
                || ancestors(path).any(|ancestor| self.0.contains_key(ancestor))
                || entry
                    .description
                    .as_ref()
                    .is_some_and(|s| s.chars().count() > MAX_DESCRIPTION_CHARS)
            {
                return Err(StoreError::Integrity);
            }
        }
        Ok(())
    }

    fn list(&self) -> Vec<FileEntry> {
        self.0
            .iter()
            .map(|(path, entry)| entry.metadata(path))
            .collect()
    }

    fn changes(&self, since: Option<&str>) -> FileChanges {
        let mut digest = Sha256::new();
        for (path, entry) in &self.0 {
            for field in [path.as_str(), &entry.version] {
                digest.update((field.len() as u64).to_be_bytes());
                digest.update(field.as_bytes());
            }
        }
        let cursor = hex::encode(digest.finalize());
        let changes = if Some(cursor.as_str()) == since {
            ChangeSet::Unchanged
        } else {
            ChangeSet::FullResync
        };
        FileChanges { cursor, changes }
    }

    fn read(
        &self,
        payloads: &impl Payloads,
        path: &str,
        limit: usize,
    ) -> Result<Option<FileView>, StoreError> {
        validate_path(path)?;
        self.0
            .get(path)
            .map(|entry| {
                let bytes = payloads.read(&entry.payload_id, entry.size, &entry.version)?;
                let text = std::str::from_utf8(&bytes).map_err(|_| StoreError::Integrity)?;
                let prefix = text_prefix(text, limit);
                Ok(FileView {
                    entry: entry.metadata(path),
                    text: prefix.into(),
                    truncated: prefix.len() < text.len(),
                })
            })
            .transpose()
    }

    fn matches(&self, path: &str, expected: &ExpectedFile) -> bool {
        match expected {
            ExpectedFile::Absent => !self.0.contains_key(path),
            ExpectedFile::Version(version) => self
                .0
                .get(path)
                .is_some_and(|entry| entry.version == *version),
        }
    }

    fn conflict(
        &self,
        payloads: &impl Payloads,
        path: &str,
        kind: FileConflictKind,
    ) -> Result<FileMutationOutcome, StoreError> {
        Ok(FileMutationOutcome::Conflict(FileConflict {
            kind,
            path: path.into(),
            current: self.read(payloads, path, CONFLICT_SNAPSHOT_BYTES)?,
        }))
    }

    fn admit_leaf(&self, path: &str, removed: Option<&str>) -> Result<(), StoreError> {
        let prefix = format!("{path}/");
        if ancestors(path).any(|p| Some(p) != removed && self.0.contains_key(p))
            || self
                .0
                .range(prefix.clone()..)
                .map(|(p, _)| p.as_str())
                .take_while(|p| p.starts_with(&prefix))
                .any(|p| Some(p) != removed)
        {
            return Err(StoreError::InvalidRef);
        }
        Ok(())
    }

    fn mutate(
        &mut self,
        payloads: &mut impl Payloads,
        deps: &FileDependencies,
        mutation: FileMutation,
        limit: usize,
    ) -> Result<FileMutationOutcome, StoreError> {
        use FileConflictKind::{DestinationOccupied, ReadConflict, VersionMismatch};
        for (path, version) in deps {
            validate_path(path)?;
            if !self.matches(path, version) {
                return self.conflict(payloads, path, ReadConflict);
            }
        }
        let entry = match mutation {
            FileMutation::Write {
                path,
                expected,
                text,
            } => {
                validate_path(&path)?;
                if !self.matches(&path, &expected) {
                    return self.conflict(payloads, &path, VersionMismatch);
                }
                self.admit_leaf(&path, None)?;
                if text.len() > limit {
                    return Err(StoreError::Quota);
                }
                let description = description(&text)?;
                let payload = Payload::new(Bytes::from(text));
                let old = self.0.get(&path);
                if let Some(old) = old.filter(|old| old.version == payload.sha256) {
                    payloads.verify(&old.payload_id, old.size, &old.version)?;
                    return Ok(FileMutationOutcome::Applied {
                        entry: Some(old.metadata(&path)),
                        changed: false,
                    });
                }
                let removed = old
                    .map(|old| old.payload_id.clone())
                    .into_iter()
                    .collect::<Vec<_>>();
                let key = uuid::Uuid::new_v4().simple().to_string();
                let entry = Entry {
                    version: payload.sha256.clone(),
                    size: payload.len(),
                    description,
                    payload_id: key.clone(),
                };
                let info = entry.metadata(&path);
                payloads.update(self, Some((&key, payload)), &removed, |index| {
                    index.0.insert(path, entry);
                })?;
                Some(info)
            }
            FileMutation::Move {
                from,
                source_version,
                to,
            } => {
                validate_path(&from)?;
                validate_path(&to)?;
                let Some(entry) = self
                    .0
                    .get(&from)
                    .filter(|entry| entry.version == source_version)
                else {
                    return self.conflict(payloads, &from, VersionMismatch);
                };
                if self.0.contains_key(&to) {
                    return self.conflict(payloads, &to, DestinationOccupied);
                }
                self.admit_leaf(&to, Some(&from))?;
                payloads.verify(&entry.payload_id, entry.size, &entry.version)?;
                let info = entry.metadata(&to);
                payloads.update(self, None, &[], |index| {
                    let entry = index.0.remove(&from).expect("checked source");
                    index.0.insert(to, entry);
                })?;
                Some(info)
            }
            FileMutation::Delete { path, version } => {
                validate_path(&path)?;
                let Some(entry) = self.0.get(&path).filter(|entry| entry.version == version) else {
                    return self.conflict(payloads, &path, VersionMismatch);
                };
                payloads.exists(&entry.payload_id, entry.size)?;
                let removed = entry.payload_id.clone();
                payloads.update(self, None, &[removed], |index| {
                    index.0.remove(&path);
                })?;
                None
            }
        };
        Ok(FileMutationOutcome::Applied {
            entry,
            changed: true,
        })
    }
}

fn ancestors(path: &str) -> impl Iterator<Item = &str> {
    path.match_indices('/').map(|(index, _)| &path[..index])
}

fn description(text: &str) -> Result<Option<String>, StoreError> {
    #[derive(Deserialize)]
    struct Frontmatter {
        description: Option<serde_json::Value>,
    }

    let mut lines = text.split_inclusive('\n');
    if !lines
        .next()
        .is_some_and(|line| matches!(line, "---\n" | "---\r\n"))
    {
        return Ok(body_summary(text));
    }
    let text = &text[text.find('\n').expect("opening marker") + 1..];
    let mut end = 0;
    for line in lines {
        if matches!(line.trim_end_matches(['\r', '\n']), "---" | "...") {
            let Frontmatter { description } =
                serde_saphyr::from_str(&text[..end]).map_err(|_| StoreError::InvalidRef)?;
            let description = match description {
                Some(serde_json::Value::String(text)) => Some(text),
                None => None,
                _ => return Err(StoreError::InvalidRef),
            };
            if description
                .as_ref()
                .is_some_and(|s| s.chars().count() > MAX_DESCRIPTION_CHARS)
            {
                return Err(StoreError::InvalidLimit);
            }
            return Ok(description.or_else(|| body_summary(&text[end + line.len()..])));
        }
        end += line.len();
        if end > MAX_FRONTMATTER_BYTES {
            return Err(StoreError::InvalidLimit);
        }
    }
    Err(StoreError::InvalidRef)
}

fn body_summary(body: &str) -> Option<String> {
    body.lines().find_map(|line| {
        let line = line.trim();
        let mut markers = line.bytes().filter(|&byte| !matches!(byte, b' ' | b'\t'));
        if let Some(marker @ (b'-' | b'*' | b'_')) = markers.next()
            && markers.next() == Some(marker)
            && markers.next() == Some(marker)
            && markers.all(|byte| byte == marker)
        {
            return None;
        }
        let heading = line.trim_start_matches('#');
        let summary = if (1..=6).contains(&(line.len() - heading.len()))
            && (heading.is_empty() || heading.starts_with([' ', '\t']))
        {
            heading.trim_start()
        } else {
            line
        };
        (!summary.is_empty()).then(|| summary.chars().take(MAX_DESCRIPTION_CHARS).collect())
    })
}

/// An independent in-memory UTF-8 tree.
pub struct InMemoryFileStore {
    state: Mutex<(Index, MemoryPayloads)>,
    write_bytes: usize,
}

impl Default for InMemoryFileStore {
    fn default() -> Self {
        Self::new(DEFAULT_WRITE_BYTES)
    }
}

impl InMemoryFileStore {
    #[must_use]
    pub fn new(write_bytes: usize) -> Self {
        Self {
            state: Mutex::default(),
            write_bytes,
        }
    }

    fn call<R>(
        &self,
        op: impl FnOnce(&mut Index, &mut MemoryPayloads) -> Result<R, StoreError>,
    ) -> Result<R, StoreError> {
        let (index, payloads) = &mut *self.state.lock().map_err(|_| StoreError::Io)?;
        op(index, payloads)
    }
}

impl FileMemoryStore for InMemoryFileStore {
    fn egress(&self) -> MemoryEgress {
        MemoryEgress::LocalOnly
    }

    fn list(&self) -> StoreFuture<'_, Vec<FileEntry>> {
        Box::pin(async { self.call(|index, _| Ok(index.list())) })
    }

    fn read<'a>(&'a self, path: &'a str, max_bytes: usize) -> StoreFuture<'a, Option<FileView>> {
        Box::pin(async move { self.call(|index, payloads| index.read(payloads, path, max_bytes)) })
    }

    fn changes<'a>(&'a self, since: Option<&'a str>) -> StoreFuture<'a, FileChanges> {
        Box::pin(async move { self.call(|index, _| Ok(index.changes(since))) })
    }

    fn mutate<'a>(
        &'a self,
        _: MutationOrigin<'a>,
        deps: &'a FileDependencies,
        mutation: FileMutation,
    ) -> StoreFuture<'a, FileMutationOutcome> {
        Box::pin(async move {
            self.call(|index, payloads| index.mutate(payloads, deps, mutation, self.write_bytes))
        })
    }
}

/// A Host-private tree on a local filesystem, shared by cooperating handles/processes.
/// The owner lock covers one synchronous worker transaction, not the lifetime of the handle.
pub struct LocalDirFileStore {
    worker: Worker<PathBuf>,
    write_bytes: usize,
}

impl LocalDirFileStore {
    /// Open a tree under a Host-selected scope. `write_bytes` does not limit existing reads.
    ///
    /// # Errors
    /// Returns a storage failure when the namespace cannot be initialized or verified.
    pub async fn open(
        root: impl AsRef<Path>,
        scope: &str,
        write_bytes: usize,
    ) -> Result<Self, StoreError> {
        if scope.is_empty() {
            return Err(StoreError::InvalidRef);
        }
        let path = Directory::namespace(root.as_ref(), "file-memory", scope)?;
        let worker = Worker::open(move || {
            let mut directory = Directory::lock(path.clone(), true, true)?;
            let index = directory.load_index(Index::default, Index::validate, true)?;
            directory.reap(&index)?;
            for entry in index.0.values() {
                directory.exists(&entry.payload_id, entry.size)?;
            }
            Ok(path)
        })
        .await?;
        Ok(Self {
            worker,
            write_bytes,
        })
    }

    pub async fn close(&self) {
        self.worker.close().await;
    }

    async fn call<R: Send + 'static>(
        &self,
        op: impl FnOnce(&mut Index, &mut Directory) -> Result<R, StoreError> + Send + 'static,
    ) -> Result<R, StoreError> {
        self.worker
            .call(move |path| {
                let mut directory = Directory::lock(path.clone(), false, true)?;
                let mut index = directory.load_index(Index::default, Index::validate, false)?;
                op(&mut index, &mut directory)
            })
            .await
    }
}

impl FileMemoryStore for LocalDirFileStore {
    fn egress(&self) -> MemoryEgress {
        MemoryEgress::LocalOnly
    }

    fn list(&self) -> StoreFuture<'_, Vec<FileEntry>> {
        Box::pin(async { self.call(|index, _| Ok(index.list())).await })
    }

    fn read<'a>(&'a self, path: &'a str, max_bytes: usize) -> StoreFuture<'a, Option<FileView>> {
        Box::pin(async move {
            let path = path.to_owned();
            self.call(move |index, payloads| index.read(payloads, &path, max_bytes))
                .await
        })
    }

    fn changes<'a>(&'a self, since: Option<&'a str>) -> StoreFuture<'a, FileChanges> {
        Box::pin(async move {
            let since = since.map(str::to_owned);
            self.call(move |index, _| Ok(index.changes(since.as_deref())))
                .await
        })
    }

    fn mutate<'a>(
        &'a self,
        _: MutationOrigin<'a>,
        deps: &'a FileDependencies,
        mutation: FileMutation,
    ) -> StoreFuture<'a, FileMutationOutcome> {
        Box::pin(async move {
            let deps = deps.clone();
            let limit = self.write_bytes;
            self.call(move |index, payloads| index.mutate(payloads, &deps, mutation, limit))
                .await
        })
    }
}

#[cfg(test)]
mod description_tests {
    use super::*;

    #[test]
    fn summary_uses_the_first_visible_body_line() {
        for (text, expected) in [
            ("Plain Markdown\nSecond line", Some("Plain Markdown")),
            ("  # Title  \nBody", Some("Title")),
            ("#42: Restore failed", Some("#42: Restore failed")),
            ("\n \t\n---\n* * *\n___\n###\n## Heading", Some("Heading")),
            ("---\r\nother: value\r\n---\r\n# Body", Some("Body")),
            ("---\ndescription: Metadata\n---\n# Body", Some("Metadata")),
            ("---\ndescription: null\n---\nBody", Some("Body")),
            ("\n  \t\n", None),
            ("\n---\n***\n_ _ _\n#", None),
            ("---\nother: value\n---\n", None),
        ] {
            assert_eq!(description(text).unwrap().as_deref(), expected, "{text:?}");
        }
    }

    #[test]
    fn derived_summary_truncates_long_unicode_lines_but_explicit_description_does_not() {
        let visible = "界".repeat(MAX_DESCRIPTION_CHARS);
        let long = format!("{visible}🦉");
        assert_eq!(description(&format!("# {long}")).unwrap(), Some(visible));
        assert_eq!(
            description(&format!("---\ndescription: {long}\n---\nFallback")),
            Err(StoreError::InvalidLimit)
        );
    }

    #[test]
    fn malformed_frontmatter_is_not_treated_as_body() {
        for text in [
            "---\n# No closing marker",
            "---\ndescription: [broken\n---\nBody",
            "---\ndescription: [not, a, string]\n---\nBody",
        ] {
            assert_eq!(description(text), Err(StoreError::InvalidRef), "{text:?}");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::reference::directory::{Fault, INJECTED_EXIT_CODE};

    #[tokio::test]
    async fn interrupted_publication_reaps_payload_and_staging() {
        const CASE: &str =
            "reference::files::tests::interrupted_publication_reaps_payload_and_staging";
        if let Some(root) = std::env::var_os("OWL_FILE_MEMORY_CRASH_ROOT") {
            let store = LocalDirFileStore::open(PathBuf::from(root), "crash", DEFAULT_WRITE_BYTES)
                .await
                .unwrap();
            store
                .call(|index, payloads| {
                    payloads.fault = Some(Fault::ExitBeforeManifestReplace);
                    index.mutate(
                        payloads,
                        &FileDependencies::new(),
                        FileMutation::Write {
                            path: "unpublished".into(),
                            expected: ExpectedFile::Absent,
                            text: "unpublished bytes".into(),
                        },
                        DEFAULT_WRITE_BYTES,
                    )
                })
                .await
                .unwrap();
            panic!("injected crash did not fire");
        }
        let root = tempfile::tempdir().unwrap();
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", CASE])
            .env("OWL_FILE_MEMORY_CRASH_ROOT", root.path())
            .status()
            .unwrap();
        assert_eq!(status.code(), Some(INJECTED_EXIT_CODE));
        let path = Directory::namespace(root.path(), "file-memory", "crash").unwrap();
        assert_eq!(std::fs::read_dir(path.join("payloads")).unwrap().count(), 1);
        let store = LocalDirFileStore::open(root.path(), "crash", DEFAULT_WRITE_BYTES)
            .await
            .unwrap();
        assert_eq!(store.list().await.unwrap(), []);
        assert_eq!(std::fs::read_dir(path.join("payloads")).unwrap().count(), 0);
        assert_eq!(std::fs::read_dir(path).unwrap().count(), 3);
    }
}
