use std::{
    collections::VecDeque,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

use bytes::{Bytes, BytesMut};
use owlagent_model::CancellationToken;
use serde_json::{Value, json};

use super::{Execution, authorize, from_eip_path, number, observation_error, string, to_eip_path};
use crate::environment::{
    Action, EffectContext, EnvironmentError, FileEntry, FileKind, FileOperation, FileRequest,
    FileResponse, PathStyle, Result, SearchHit, files::page_limit, path::AbsolutePath,
};
use owlagent_envd_client::{
    protocol::{ReceiptOutcome, ReceiptStage},
    session::{OriginalOperation, ReadySession, fresh_operation},
    transport::{ReaderKind, TransportError as Error},
};

const WALK_PAGES: usize = 4096;
const WALK_ENTRIES: usize = 10_000;
const WALK_QUEUE_BYTES: usize = 1024 * 1024;
const PAGE_ENTRIES: usize = 32;

impl Execution {
    pub(super) async fn file(
        &self,
        request: FileRequest,
        cancel: &CancellationToken,
        effect: EffectContext<'_>,
    ) -> Result<FileResponse> {
        let FileRequest { path, operation } = request;
        authorize(cancel, effect)?;
        match operation {
            FileOperation::Stat => {
                self.require(Action::Stat)?;
                Ok(FileResponse::Stat(self.stat(&path, cancel).await?.entry))
            }
            FileOperation::Read { offset, limit } | FileOperation::Stream { offset, limit } => {
                let actions = &self.descriptor.actions;
                if !actions.iter().any(|action| {
                    matches!(action, Action::Read | Action::Stream | Action::CopySource)
                }) {
                    return Err(EnvironmentError::Unsupported);
                }
                self.read(&path, offset, limit, cancel, effect).await
            }
            FileOperation::List {
                recursive,
                offset,
                limit,
            } => {
                self.require(Action::List)?;
                self.list(&path, recursive, offset, page_limit(limit)?, cancel, effect)
                    .await
            }
            FileOperation::Search {
                literal,
                regex,
                offset,
                limit,
                line_bytes,
            } => {
                self.require(Action::Search)?;
                let limit = page_limit(limit)?;
                if line_bytes == 0 {
                    return Err(EnvironmentError::Limit);
                }
                let path = to_eip_path(self.descriptor.style, &path)?;
                self.search(json!({"root": {"path": path}, "mode": if regex { "regex" } else { "literal" }, "query": literal,
                    "max_line_length": line_bytes, "max_results": limit, "offset": offset, "include_hidden": true,
                    "case_sensitive": true, "respect_git_ignore": false}), offset, line_bytes, cancel).await
            }
            FileOperation::Write { bytes, overwrite } => {
                if !self.descriptor.actions.contains(&Action::Write) {
                    self.require(Action::CopyDestination)?;
                }
                self.write(&path, bytes, overwrite, cancel, effect).await
            }
            FileOperation::Move {
                destination,
                recursive,
            } => {
                self.require(Action::Move)?;
                if !recursive && self.stat(&path, cancel).await?.entry.kind == FileKind::Directory {
                    return Err(EnvironmentError::Unsupported);
                }
                let style = self.descriptor.style;
                let result = self.mutate("file.move", json!({"context": {}, "source": {"path": to_eip_path(style, &path)?}, "destination": {"path": to_eip_path(style, &destination)?}}), cancel, effect).await?;
                self.verify_eip_path(&destination, &result["destination"]["path"])
                    .map_err(|_| EnvironmentError::UnknownEffect)?;
                Ok(FileResponse::Changed {
                    bytes_written: None,
                })
            }
            FileOperation::Remove { recursive } => {
                self.require(Action::Remove)?;
                let kind = self.stat(&path, cancel).await?.kind;
                let mut params = json!({"context": {}, "path": {"path": to_eip_path(self.descriptor.style, &path)?}, "expected_kind": kind});
                if recursive {
                    params["recursive"] = json!(true);
                    params["max_entries"] = json!(10000);
                }
                self.mutate("file.remove", params, cancel, effect).await?;
                Ok(FileResponse::Changed {
                    bytes_written: None,
                })
            }
            FileOperation::Patch { .. } => Err(EnvironmentError::Unsupported),
        }
    }

    async fn stat(&self, path: &str, cancel: &CancellationToken) -> Result<NativeEntry> {
        let result = self
            .observe(
                "file.stat",
                json!({"path": {"path": to_eip_path(self.descriptor.style, path)?}, "follow_symlinks": false}),
                cancel,
            )
            .await?;
        self.verify_eip_path(path, &result["info"]["path"])?;
        let entry = NativeEntry::parse(self.descriptor.style, &result["info"])?;
        Ok(entry)
    }

    fn verify_eip_path(&self, expected: &str, actual: &Value) -> Result<()> {
        let style = self.descriptor.style;
        if AbsolutePath::parse(style, expected)? != from_eip_path(style, string(actual, "path")?)? {
            return Err(EnvironmentError::Unrepresentable);
        }
        Ok(())
    }

    async fn read(
        &self,
        path: &str,
        offset: u64,
        limit: usize,
        cancel: &CancellationToken,
        effect: EffectContext<'_>,
    ) -> Result<FileResponse> {
        let ceiling =
            usize::try_from(self.native_limit("max_file_transfer_bytes")).unwrap_or(usize::MAX);
        if limit == 0 || ceiling == 0 {
            return Err(EnvironmentError::Limit);
        }
        let bound = limit.saturating_add(1).min(ceiling);
        let (mut data, size) = self.read_range(path, offset, bound, cancel).await?;
        let end = offset
            .checked_add(data.len() as u64)
            .ok_or(EnvironmentError::Limit)?;
        let has_more = if data.len() > limit || size.is_some_and(|size| size > end) {
            true
        } else if !data.is_empty() && (data.len() == bound || size.is_none()) {
            // The native ceiling can consume the lookahead byte. An explicit range probe
            // distinguishes a file that fits exactly from a longer or growing source.
            authorize(cancel, effect)?;
            let (probe, size) = self.read_range(path, end, 1, cancel).await?;
            !probe.is_empty() || size.is_some_and(|size| size > end)
        } else {
            false
        };
        data.truncate(limit);
        let next_offset = offset
            .checked_add(data.len() as u64)
            .ok_or(EnvironmentError::Limit)?;
        Ok(FileResponse::Bytes {
            data,
            next_offset,
            has_more,
        })
    }

    async fn read_range(
        &self,
        path: &str,
        offset: u64,
        bound: usize,
        cancel: &CancellationToken,
    ) -> Result<(Bytes, Option<u64>)> {
        let opened = self
            .observe(
                "file.open_reader",
                json!({"path": {"path": to_eip_path(self.descriptor.style, path)?}, "byte_range": {"offset": offset, "length": bound}}),
                cancel,
            )
            .await?;
        let handle = string(&opened, "reader")?;
        let mut claim = ReaderClaim::new(
            self.session.clone(),
            handle.to_owned(),
            self.cleanup_failed.clone(),
        );
        let attach = async {
            self.verify_eip_path(path, &opened["info"]["path"])?;
            tokio::select! {
                biased;
                () = cancel.cancelled() => Err(EnvironmentError::Cancelled),
                reader = self.session.attach_claimed_reader(handle, ReaderKind::File) => reader.map_err(observation_error),
            }
        }.await;
        let mut reader = match attach {
            Ok(reader) => {
                claim.attached();
                reader
            }
            Err(error) => {
                if let Some(cleanup) = claim.discard() {
                    let _ = cleanup.await;
                }
                return Err(error);
            }
        };
        let mut first = Bytes::new();
        let mut aggregate = None::<BytesMut>;
        let received = async {
            loop {
                let chunk = tokio::select! {
                    biased;
                    () = cancel.cancelled() => return Err(EnvironmentError::Cancelled),
                    value = reader.next_chunk() => value.map_err(observation_error)?,
                };
                let Some(chunk) = chunk else {
                    return Ok(());
                };
                let current = aggregate.as_ref().map_or(first.len(), BytesMut::len);
                if chunk.len() > bound - current {
                    return Err(EnvironmentError::Io);
                }
                if current == 0 {
                    first = chunk;
                    continue;
                }
                aggregate
                    .get_or_insert_with(|| {
                        let mut buffer = BytesMut::with_capacity(current + chunk.len());
                        buffer.extend_from_slice(&first);
                        first = Bytes::new();
                        buffer
                    })
                    .extend_from_slice(&chunk);
            }
        }
        .await;
        if let Err(error) = received {
            if reader.abandon().await.is_err() {
                self.cleanup_failed();
            }
            return Err(error);
        }
        reader.close(&fresh_operation()).await.map_err(|error| {
            if !matches!(error, Error::Integrity) {
                self.cleanup_failed();
            }
            observation_error(error)
        })?;
        Ok((
            aggregate.map_or(first, BytesMut::freeze),
            opened["info"]["size_bytes"].as_u64(),
        ))
    }

    async fn list(
        &self,
        path: &str,
        recursive: bool,
        mut offset: usize,
        limit: usize,
        cancel: &CancellationToken,
        effect: EffectContext<'_>,
    ) -> Result<FileResponse> {
        if !recursive {
            let (entries, has_more) = self
                .list_page(path, offset as u64, limit, cancel, effect)
                .await?;
            return Ok(FileResponse::Entries { entries, has_more });
        }
        let mut directories = VecDeque::from([path.to_owned()]);
        let mut entries = Vec::new();
        let mut budget = WALK_PAGES;
        let mut scan = WALK_ENTRIES;
        let mut queued_bytes = path.len();
        while let Some(directory) = directories.pop_front() {
            queued_bytes -= directory.len();
            let mut page = 0_u64;
            loop {
                budget = budget.checked_sub(1).ok_or(EnvironmentError::Limit)?;
                let (batch, has_more) = self
                    .list_page(&directory, page, PAGE_ENTRIES, cancel, effect)
                    .await?;
                scan = scan
                    .checked_sub(batch.len())
                    .ok_or(EnvironmentError::Limit)?;
                page += batch.len() as u64;
                for entry in batch {
                    if offset == 0 && entries.len() == limit {
                        return Ok(FileResponse::Entries {
                            entries,
                            has_more: true,
                        });
                    }
                    if entry.kind == FileKind::Directory {
                        queued_bytes += entry.path.len();
                        if queued_bytes > WALK_QUEUE_BYTES {
                            return Err(EnvironmentError::Limit);
                        }
                        directories.push_back(entry.path.clone());
                    }
                    if offset > 0 {
                        offset -= 1;
                    } else {
                        entries.push(entry);
                    }
                }
                if !has_more {
                    break;
                }
            }
        }
        Ok(FileResponse::Entries {
            entries,
            has_more: false,
        })
    }

    async fn list_page(
        &self,
        directory: &str,
        offset: u64,
        limit: usize,
        cancel: &CancellationToken,
        effect: EffectContext<'_>,
    ) -> Result<(Vec<FileEntry>, bool)> {
        authorize(cancel, effect)?;
        let style = self.descriptor.style;
        let parent = AbsolutePath::parse(style, directory)?;
        let response = self.observe("file.list", json!({"path": {"path": to_eip_path(style, directory)?}, "offset": offset, "max_results": limit, "include_hidden": true}), cancel).await?;
        let batch = response["entries"]
            .as_array()
            .ok_or(EnvironmentError::Unrepresentable)?;
        let has_more = response["has_more"]
            .as_bool()
            .ok_or(EnvironmentError::Unrepresentable)?;
        if number(&response, "offset")? != offset
            || batch.len() > limit
            || number(&response, "omitted_unrepresentable_entries")? != 0
            || (has_more && batch.is_empty())
        {
            return Err(EnvironmentError::Unrepresentable);
        }
        let entries = batch
            .iter()
            .map(|value| {
                let entry = NativeEntry::parse(style, &value["info"])?.entry;
                let child = AbsolutePath::parse(style, &entry.path)?;
                let relative = string(value, "relative_path")?;
                if child.suffix(&parent).is_none_or(|suffix| suffix.len() != 1)
                    || parent.join_component(relative)? != child
                {
                    return Err(EnvironmentError::Unrepresentable);
                }
                Ok(entry)
            })
            .collect::<Result<Vec<_>>>()?;
        Ok((entries, has_more))
    }

    async fn search(
        &self,
        params: Value,
        offset: usize,
        line_bytes: usize,
        cancel: &CancellationToken,
    ) -> Result<FileResponse> {
        let result = self.observe("file.search", params, cancel).await?;
        if number(&result, "offset")? != offset as u64
            || number(&result, "omitted_unrepresentable_entries")? != 0
        {
            return Err(EnvironmentError::Unrepresentable);
        }
        let matches = result["matches"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|item| {
                let preview = string(item, "preview")?;
                let clipped = preview.floor_char_boundary(line_bytes);
                Ok(SearchHit {
                    path: from_eip_path(self.descriptor.style, string(&item["path"], "path")?)?
                        .to_string(),
                    line: number(item, "line_number")?,
                    text: preview[..clipped].to_owned(),
                    truncated: item["preview_truncated"] == true || clipped < preview.len(),
                })
            })
            .collect::<Result<_>>()?;
        Ok(FileResponse::Matches {
            matches,
            has_more: result["has_more"] == true,
        })
    }

    async fn abort_writer(&self, handle: &str) {
        let aborted = self
            .query("file.abort_writer", json!({"writer": handle}))
            .await
            .is_ok_and(|reply| {
                matches!(
                    reply["status"].as_str(),
                    Some("aborted" | "already_aborted")
                )
            });
        if !aborted {
            self.cleanup_failed();
        }
    }

    async fn write(
        &self,
        path: &str,
        data: Bytes,
        overwrite: bool,
        cancel: &CancellationToken,
        effect: EffectContext<'_>,
    ) -> Result<FileResponse> {
        authorize(cancel, effect)?;
        let size = data.len() as u64;
        if size
            > self
                .native_limit("max_file_transfer_bytes")
                .min(self.native_limit("max_file_bytes"))
        {
            return Err(EnvironmentError::Limit);
        }
        let opened = self.observe("file.open_writer", json!({"path": {"path": to_eip_path(self.descriptor.style, path)?}, "mode": if overwrite { "upsert" } else { "create" }}), cancel).await?;
        let handle = string(&opened, "writer")?;
        if size > number(&opened, "max_transfer_bytes")? {
            self.abort_writer(handle).await;
            return Err(EnvironmentError::Limit);
        }
        let mut writer = match self.session.writer(handle).await {
            Ok(writer) => writer,
            Err(error) => {
                self.abort_writer(handle).await;
                return Err(observation_error(error));
            }
        };
        let chunk_limit = writer.chunk_limit();
        for start in (0..data.len()).step_by(chunk_limit) {
            let delivered = tokio::select! {
                biased;
                () = cancel.cancelled() => Err(EnvironmentError::Cancelled),
                result = writer.send(data.slice(start..data.len().min(start + chunk_limit))) => result.map_err(observation_error),
            };
            if let Err(error) = delivered {
                if writer.abandon().await.is_err() {
                    self.cleanup_failed();
                }
                return Err(error);
            }
        }
        let sealed = writer.seal().await.map_err(|error| {
            if matches!(error, Error::CleanupUnconfirmed) {
                self.cleanup_failed();
            }
            EnvironmentError::Io
        })?;
        let digest = sealed
            .request_digest(effect.operation)
            .map_err(observation_error)?;
        let original = OriginalOperation {
            id: effect.operation,
            method: "file.commit_writer",
            digest: Some(&digest),
        };
        if let Err(error) = authorize(cancel, effect) {
            if sealed.abandon().await.is_err() {
                self.cleanup_failed();
            }
            return Err(error);
        }
        match self
            .dispatch_mutation(effect.operation, cancel, sealed.commit(effect.operation))
            .await
        {
            Ok(value) => {
                self.check_receipt(&value, &original, ReceiptStage::Completed)?;
                self.verify_eip_path(path, &value["info"]["path"])
                    .map_err(|_| EnvironmentError::UnknownEffect)?;
            }
            Err(Error::CommitIntegrity(_)) => return Err(EnvironmentError::UnknownEffect),
            Err(error) => {
                let reason = self.mutation_error(&error, &original);
                if reason != EnvironmentError::UnknownEffect {
                    return Err(reason);
                }
                let receipt = self
                    .session
                    .receipt(&original)
                    .await
                    .map_err(|_| EnvironmentError::UnknownEffect)?;
                match (receipt.stage, receipt.outcome) {
                    (ReceiptStage::Completed, Some(ReceiptOutcome::Succeeded)) => (),
                    (
                        ReceiptStage::Completed,
                        Some(
                            ReceiptOutcome::Failed
                            | ReceiptOutcome::Cancelled
                            | ReceiptOutcome::TimedOut,
                        ),
                    ) => return Err(EnvironmentError::EffectFailed),
                    _ => return Err(EnvironmentError::UnknownEffect),
                }
            }
        }
        Ok(FileResponse::Changed {
            bytes_written: Some(size),
        })
    }
}

pub(super) struct ReaderClaim {
    pending: Option<(ReadySession, String)>,
    cleanup_failed: Arc<AtomicBool>,
}

impl ReaderClaim {
    pub(super) fn new(
        session: ReadySession,
        handle: String,
        cleanup_failed: Arc<AtomicBool>,
    ) -> Self {
        Self {
            pending: Some((session, handle)),
            cleanup_failed,
        }
    }

    pub(super) fn attached(&mut self) {
        self.pending = None;
    }

    pub(super) fn discard(&mut self) -> Option<tokio::task::JoinHandle<()>> {
        let (session, handle) = self.pending.take()?;
        let failed = self.cleanup_failed.clone();
        Some(tokio::spawn(async move {
            if session.discard_reader(&handle).await.is_err() {
                failed.store(true, Ordering::Release);
            }
        }))
    }
}

impl Drop for ReaderClaim {
    fn drop(&mut self) {
        self.discard();
    }
}

struct NativeEntry {
    entry: FileEntry,
    kind: String,
}

impl NativeEntry {
    fn parse(style: PathStyle, info: &Value) -> Result<Self> {
        let kind = string(info, "kind")?.to_owned();
        let entry = FileEntry {
            path: from_eip_path(style, string(&info["path"], "path")?)?.to_string(),
            kind: match kind.as_str() {
                "file" => FileKind::File,
                "directory" => FileKind::Directory,
                _ => FileKind::Other,
            },
            size: info["size_bytes"].as_u64().unwrap_or_default(),
        };
        Ok(Self { entry, kind })
    }
}
