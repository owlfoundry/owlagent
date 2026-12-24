use std::collections::{BTreeMap, BTreeSet};

use owlagent_storage::{
    StoreError,
    memory::file::{ChangeSet, ExpectedFile, FileEntry, text_prefix},
};

use super::{BoundFiles, FileMemoryMount};
use crate::capability::memory::{self, FrozenBlock, Guards, MemoryStatus};

const CONTEXT_BYTES: usize = 32 * 1024;
const ALWAYS_BYTES: usize = 8 * 1024;
const BLOCK_OVERHEAD: usize = 128;
const FOOTER: &str = "</memory-context>";
const VIEW_HINT: &str = "Use memory_file_view to inspect paths and directories.\n";

struct MountContext<'a> {
    mount: &'a FileMemoryMount,
    block: FrozenBlock,
    header: String,
    loaded: String,
    entries: BTreeMap<String, Option<FileEntry>>,
    guards: Guards,
    untrackable: bool,
}

impl BoundFiles {
    pub(crate) async fn context(&self) -> Vec<FrozenBlock> {
        let mut mounts: Vec<_> = self
            .mounts
            .iter()
            .map(|mount| MountContext {
                mount,
                block: FrozenBlock {
                    mount: mount.name.clone(),
                    status: MemoryStatus::Omitted,
                    text: None,
                    cursor: None,
                    paths: BTreeMap::new(),
                    digests: BTreeMap::new(),
                    truncated: false,
                },
                header: format!(
                    "<memory-context mount=\"{}\">\n{VIEW_HINT}",
                    memory::escape(&mount.name)
                ),
                loaded: String::new(),
                entries: BTreeMap::new(),
                guards: self.state.guards(&mount.name),
                untrackable: false,
            })
            .collect();
        let reserved: usize = mounts.iter().map(MountContext::overhead).sum();
        if reserved >= CONTEXT_BYTES {
            let mut blocks: Vec<_> = mounts.into_iter().map(|mount| mount.block).collect();
            blocks.push(FrozenBlock {
                mount: String::new(),
                status: MemoryStatus::Omitted,
                text: Some(VIEW_HINT.to_owned()),
                cursor: None,
                paths: BTreeMap::new(),
                digests: BTreeMap::new(),
                truncated: true,
            });
            return blocks;
        }
        let mut always = ALWAYS_BYTES.min(CONTEXT_BYTES - reserved);
        let mut remaining = CONTEXT_BYTES;
        for context in &mut mounts {
            if context
                .sample(
                    self.state.cursor(&context.mount.name).as_deref(),
                    &mut always,
                )
                .await
                .is_err()
            {
                context.block.status = MemoryStatus::Unavailable;
                context.block.cursor = None;
                context.block.paths.clear();
                context.block.digests.clear();
                continue;
            }
            if context.has_block() {
                remaining -= context.overhead() + context.loaded.len();
            }
        }
        let mut blocks_left = mounts.iter().filter(|mount| mount.has_block()).count();
        let mut blocks = Vec::with_capacity(mounts.len());
        for mut mount in mounts {
            if mount.has_block() {
                let index = mount.index(remaining / blocks_left);
                remaining -= index.len();
                blocks_left -= 1;
                mount.block.text = Some(format!("{}{}{index}{FOOTER}", mount.header, mount.loaded));
                if mount.untrackable {
                    mount.block.cursor = None;
                }
            }
            blocks.push(mount.block);
        }
        blocks
    }
}

impl MountContext<'_> {
    fn overhead(&self) -> usize {
        self.header.len() + FOOTER.len() + BLOCK_OVERHEAD
    }

    fn has_block(&self) -> bool {
        matches!(
            self.block.status,
            MemoryStatus::Full | MemoryStatus::Changes
        )
    }

    async fn sample(&mut self, since: Option<&str>, always: &mut usize) -> Result<(), StoreError> {
        let changes = self.mount.store.changes(since).await?;
        let full = since.is_none() || matches!(changes.changes, ChangeSet::FullResync);
        self.block.cursor = Some(changes.cursor);
        if full {
            self.block.status = MemoryStatus::Full;
            self.entries = self
                .mount
                .store
                .list()
                .await?
                .into_iter()
                .map(|entry| (entry.path.clone(), Some(entry)))
                .collect();
        } else if let ChangeSet::Delta { changed, deleted } = changes.changes {
            self.block.status = MemoryStatus::Changes;
            self.entries.extend(
                changed
                    .into_iter()
                    .map(|entry| (entry.path.clone(), Some(entry))),
            );
            self.entries
                .extend(deleted.into_iter().map(|path| (path, None)));
        } else {
            self.block.status = MemoryStatus::Unchanged;
            return Ok(());
        }
        let mut seen = BTreeSet::new();
        for path in &self.mount.always_load {
            if !seen.insert(path) || !full && !self.entries.contains_key(path) {
                continue;
            }
            if *always == 0 {
                self.block.truncated = true;
                break;
            }
            let view = self.mount.store.read(path, *always).await?;
            if let Some(view) = view {
                let header = format!(
                    "<file path=\"{}\" version=\"{}\">",
                    memory::escape(path),
                    memory::escape(&view.entry.version)
                );
                let footer = "</file>\n";
                let overhead = header.len() + footer.len();
                if overhead > *always {
                    self.block.truncated = true;
                    continue;
                }
                let prefix = escaped_prefix(&view.text, *always - overhead);
                let len = memory::escape(prefix).len();
                if !self.track(path, ExpectedFile::Version(view.entry.version)) {
                    continue;
                }
                self.loaded.push_str(&header);
                self.loaded.push_str(&memory::escape(prefix));
                self.loaded.push_str(footer);
                self.block
                    .digests
                    .insert(path.clone(), memory::digest(prefix));
                self.block.truncated |= view.truncated || prefix.len() != view.text.len();
                *always -= overhead + len;
                self.entries.remove(path);
            } else {
                self.entries.insert(path.clone(), None);
            }
        }
        Ok(())
    }

    fn track(&mut self, path: &str, version: ExpectedFile) -> bool {
        self.block.paths.insert(path.to_owned(), version);
        if self.guards.accepts(&self.block.paths) {
            return true;
        }
        self.block.paths.remove(path);
        self.block.truncated = true;
        self.untrackable = true;
        false
    }

    fn index(&mut self, budget: usize) -> String {
        let entries = std::mem::take(&mut self.entries);
        let max_depth = entries
            .keys()
            .map(|path| path.bytes().filter(|&b| b == b'/').count())
            .max()
            .unwrap_or(0);
        for depth in (0..=max_depth + 1).rev() {
            let mut rendered = String::new();
            let mut lines = Vec::new();
            let mut groups = BTreeSet::new();
            for (path, entry) in &entries {
                let line = if let Some((index, _)) = path.match_indices('/').nth(depth) {
                    let group = &path[..index];
                    if !groups.insert(group) {
                        continue;
                    }
                    (
                        None,
                        format!(
                            "<directory path=\"{}\" collapsed=\"true\" />\n",
                            memory::escape(group)
                        ),
                    )
                } else {
                    let display = memory::escape(path);
                    let line = if let Some(entry) = entry {
                        let desc = memory::escape(entry.description.as_deref().unwrap_or_default());
                        format!(
                            "<entry path=\"{display}\" version=\"{}\" size=\"{}\">{desc}</entry>\n",
                            memory::escape(&entry.version),
                            entry.size
                        )
                    } else {
                        format!("<absent path=\"{display}\" />\n")
                    };
                    (
                        Some((
                            path,
                            entry.as_ref().map_or(ExpectedFile::Absent, |entry| {
                                ExpectedFile::Version(entry.version.clone())
                            }),
                        )),
                        line,
                    )
                };
                lines.push(line);
            }
            let total: usize = lines.iter().map(|(_, line)| line.len()).sum();
            if total > budget && depth > 0 {
                self.block.truncated = true;
                continue;
            }
            self.block.truncated |= !groups.is_empty();
            for (evidence, line) in lines {
                if rendered.len() + line.len() > budget {
                    self.block.truncated = true;
                    break;
                }
                if evidence.is_none_or(|(path, version)| self.track(path, version)) {
                    rendered.push_str(&line);
                }
            }
            // A wrapper with nothing except its view hint cannot acknowledge a nonempty index.
            if rendered.is_empty() && !entries.is_empty() && self.loaded.is_empty() {
                self.block.cursor = None;
            }
            return rendered;
        }
        unreachable!()
    }
}

fn escaped_prefix(text: &str, bytes: usize) -> &str {
    let mut end = 0;
    let mut size = 0;
    for ch in text.chars() {
        size += match ch {
            '&' => 5,
            '<' | '>' => 4,
            '"' | '\'' => 6,
            ch if ch.is_control() && !matches!(ch, '\n' | '\r' | '\t') => 3,
            _ => ch.len_utf8(),
        };
        if size > bytes {
            break;
        }
        end += ch.len_utf8();
    }
    text_prefix(text, end)
}
