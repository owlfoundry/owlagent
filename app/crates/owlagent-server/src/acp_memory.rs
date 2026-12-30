//! A carried ACP session uses the same SDK File Memory commands and version guards as native Runs.
use crate::{
    db::Db,
    http::Shared,
    memory::{Scope, Store},
};
use anyhow::{Context, Result};
use owlagent::{
    LineageId, ThreadId,
    core::HistoryScope,
    harness::{
        capability::{
            MemoryAccess,
            file_memory::{FileMemoryMount, FileMemoryMounts, FileMemorySession},
        },
        subagents::acp::{
            CallbackError,
            bridge::{DispatchTool, ToolSpec},
        },
    },
    storage::{
        StoreError, StoreFuture,
        memory::{
            MemoryEgress,
            file::{
                ChangeSet, FileChanges, FileDependencies, FileEntry, FileMemoryStore, FileMutation,
                FileMutationOutcome, FileView, MutationOrigin,
            },
        },
    },
};
use rusqlite::{OptionalExtension, params};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex},
};
use tokio_util::sync::CancellationToken;

pub(crate) struct Session {
    inner: tokio::sync::Mutex<FileMemorySession>,
    slot: Arc<Mutex<Option<Fence>>>,
    names: Vec<(String, Arc<Store>)>,
}

#[derive(Clone)]
pub(crate) struct Fence {
    pub app: Shared,
    pub thread: String,
    pub writer: String,
    pub epoch: u64,
    pub peer: String,
    pub cancelled: CancellationToken,
    pub revocation: Option<CancellationToken>,
}

impl Fence {
    async fn current(&self) -> Result<(), StoreError> {
        if self.revoked() || !self.app.config.borrow().resolved.root.memory.enabled {
            return Err(StoreError::Denied);
        }
        let (thread, writer, epoch, peer) = (
            self.thread.clone(),
            self.writer.clone(),
            self.epoch,
            self.peer.clone(),
        );
        let valid = self.app.db.read(move |db| Ok(db.query_row(
            "SELECT EXISTS(SELECT 1 FROM runs r JOIN threads t USING(thread_id) JOIN acp_sessions a USING(thread_id)
            WHERE r.run_id=?1 AND r.thread_id=?2 AND r.status='running' AND r.ended_at IS NULL
            AND r.writer_epoch=?3 AND t.writer_epoch=?3 AND a.peer_session_id=?4)", params![writer,thread,epoch,peer], |r| r.get::<_, bool>(0),
        )?)).await.map_err(|_| StoreError::Io)?;
        if !valid || self.revoked() {
            return Err(StoreError::Denied);
        }
        Ok(())
    }
    fn revoked(&self) -> bool {
        self.cancelled.is_cancelled()
            || self
                .revocation
                .as_ref()
                .is_some_and(CancellationToken::is_cancelled)
    }
}

struct FencedStore {
    store: Arc<Store>,
    slot: Arc<Mutex<Option<Fence>>>,
}

impl FileMemoryStore for FencedStore {
    fn egress(&self) -> MemoryEgress {
        self.store.egress()
    }
    fn list(&self) -> StoreFuture<'_, Vec<FileEntry>> {
        self.store.list()
    }
    fn read<'a>(&'a self, path: &'a str, max: usize) -> StoreFuture<'a, Option<FileView>> {
        self.store.read(path, max)
    }
    fn changes<'a>(&'a self, since: Option<&'a str>) -> StoreFuture<'a, FileChanges> {
        self.store.changes(since)
    }
    fn mutate<'a>(
        &'a self,
        origin: MutationOrigin<'a>,
        deps: &'a FileDependencies,
        mutation: FileMutation,
    ) -> StoreFuture<'a, FileMutationOutcome> {
        Box::pin(async move {
            let fence = self
                .slot
                .lock()
                .unwrap()
                .clone()
                .ok_or(StoreError::Denied)?;
            self.store
                .mutate_checked(origin, deps, mutation, async || fence.current().await)
                .await
        })
    }
}

pub(crate) fn specs() -> Vec<ToolSpec> {
    // The SDK owns these declarations. The discovery-only mount never dispatches.
    FileMemorySession::new(
        &HistoryScope {
            thread_id: ThreadId::new("acp-discovery"),
            lineage_id: LineageId::new("acp-discovery"),
        },
        FileMemoryMounts(vec![FileMemoryMount {
            name: "global".into(),
            cursor_key: "global".into(),
            access: MemoryAccess::ReadWrite,
            always_load: Vec::new(),
            store: Arc::new(owlagent::storage::reference::InMemoryFileStore::default()),
        }]),
        None,
    )
    .expect("static ACP File Memory declaration mount")
    .declarations()
    .into_iter()
    .map(|tool| ToolSpec {
        identity: format!("acp/host/{}", tool.name),
        description: tool.description.unwrap_or_default(),
        name: tool.name,
        input_schema: tool.schema,
    })
    .collect()
}

impl Session {
    pub async fn open(
        app: &Shared,
        thread: &str,
        project: Option<&str>,
        peer: &str,
    ) -> Result<Arc<Self>> {
        let (id, peer) = (thread.to_owned(), peer.to_owned());
        let (lineage, saved) = app
            .db
            .read(move |db| {
                Ok(db.query_row(
                    "SELECT t.lineage_id, a.memory_state_json FROM threads t
                     LEFT JOIN acp_sessions a ON a.thread_id=t.thread_id AND a.peer_session_id=?2
                     WHERE t.thread_id=?1",
                    params![id, peer],
                    |r| Ok((r.get::<_, String>(0)?, r.get::<_, Option<String>>(1)?)),
                )?)
            })
            .await?;
        let slot = Arc::new(Mutex::new(None));
        let mut names = Vec::new();
        let mut mounts = Vec::new();
        let scopes = std::iter::once(("global", Scope::Global))
            .chain(project.map(|id| ("project", Scope::Project(id.into()))));
        for (name, scope) in scopes {
            let store = Store::open(app, &scope).await?;
            names.push((name.to_owned(), store.clone()));
            mounts.push(FileMemoryMount {
                name: name.into(),
                cursor_key: scope.store_key(),
                access: MemoryAccess::ReadWrite,
                always_load: vec!["MEMORY.md".into()],
                store: Arc::new(FencedStore {
                    store,
                    slot: slot.clone(),
                }),
            });
        }
        let mut session = FileMemorySession::new(
            &HistoryScope {
                thread_id: ThreadId::new(thread),
                lineage_id: LineageId::new(lineage),
            },
            FileMemoryMounts(mounts),
            None,
        )?;
        if let Some(saved) = saved {
            let saved: Value = serde_json::from_str(&saved)?;
            if saved.as_object().is_some_and(|cursors| !cursors.is_empty()) {
                let projection = session.project_context().await;
                let mut delivered = BTreeSet::new();
                for (id, name, text) in projection.blocks() {
                    let proof = &saved[name];
                    // Cursor equality alone cannot recover version guards. The
                    // rendered projection must match what the peer actually saw,
                    // including the paths and versions that fit its previous budget.
                    if let (Some(cursor), Some(digest)) =
                        (proof["cursor"].as_str(), proof["projection"].as_str())
                        && digest == crate::checkpoint::hash(text.as_bytes())
                        && let Some((_, store)) = names.iter().find(|(mount, _)| mount == name)
                        && store
                            .changes(Some(cursor))
                            .await
                            .is_ok_and(|sample| matches!(sample.changes, ChangeSet::Unchanged))
                    {
                        delivered.insert(id);
                    }
                }
                let _ = projection.confirm_delivery(&delivered);
            }
        }
        Ok(Arc::new(Self {
            inner: tokio::sync::Mutex::new(session),
            slot,
            names,
        }))
    }

    pub async fn reset(&self) {
        self.inner.lock().await.reset_context();
    }

    pub async fn read_compat(
        &self,
        mount: &str,
        path: Option<&str>,
    ) -> Result<Value, CallbackError> {
        let store = self
            .names
            .iter()
            .find(|(name, _)| name == mount)
            .map(|(_, store)| store)
            .ok_or(CallbackError::Denied)?;
        if let Some(path) = path {
            Ok(json!(
                store
                    .read(path, 8192)
                    .await
                    .map_err(|_| CallbackError::Denied)?
            ))
        } else {
            let mut entries = store.list().await.map_err(|_| CallbackError::Denied)?;
            entries.truncate(32);
            Ok(json!(entries))
        }
    }

    pub async fn call(
        &self,
        name: &str,
        tool: &DispatchTool,
        mut fence: Fence,
    ) -> Result<Value, CallbackError> {
        let mut session = self.inner.lock().await;
        let mutating = !matches!(name, "memory_file_view" | "memory_file_grep");
        if !tool.admit() || fence.cancelled.is_cancelled() {
            return Err(CallbackError::Denied);
        }
        fence.current().await.map_err(|_| CallbackError::Denied)?;
        let anchor = if mutating {
            let id = tool
                .anchored_tool_id
                .as_deref()
                .ok_or(CallbackError::Denied)?;
            match claim(&fence.app.db, &fence.writer, id, name, &tool.arguments)
                .await
                .map_err(|_| CallbackError::Denied)?
            {
                Claim::Replay(result) => return Ok(result),
                Claim::Fresh => Some(id.to_owned()),
            }
        } else {
            None
        };
        fence.revocation = Some(tool.revocation());
        *self.slot.lock().unwrap() = Some(fence.clone());
        let _release = Release(&self.slot);
        let reply = session.call(name, tool.arguments.clone()).await;
        let result = match reply {
            Ok(reply) => {
                let value = json!({ "parts": reply.content(), "error": reply.error().map(|error| &error.code) });
                if tool.admit() {
                    reply.confirm_delivery();
                }
                value
            }
            Err(error) => json!({ "error": error.code }),
        };
        let writer = fence.writer.clone();
        if let Some(id) = anchor {
            let serialized = serde_json::to_string(&result).map_err(|_| CallbackError::Denied)?;
            fence.app.db.write(move |db| {
                db.execute("UPDATE acp_memory_effects SET result_json=? WHERE run_id=? AND tool_id=? AND result_json IS NULL", params![serialized,writer,id])?;
                Ok(())
            }).await.map_err(|_| CallbackError::Denied)?;
        }
        Ok(result)
    }

    pub async fn context(&self) -> Result<(Vec<Value>, String)> {
        let mut session = self.inner.lock().await;
        let projection = session.project_context().await;
        let mut ids = BTreeSet::new();
        let mut content = Vec::new();
        let mut digests = BTreeMap::new();
        for (id, name, text) in projection.blocks() {
            ids.insert(id);
            content.push(json!({"type":"text","text": text}));
            digests.insert(name.to_owned(), crate::checkpoint::hash(text.as_bytes()));
        }
        // Install the guards before callbacks can arrive. A prompt failure retires
        // this live session; only a successful prompt persists the sampled cursors.
        let cursors: serde_json::Map<String, Value> = projection
            .confirm_delivery(&ids)
            .into_iter()
            .filter_map(|delivery| {
                let cursor = delivery.cursor?;
                let digest = digests.remove(&delivery.mount)?;
                Some((
                    delivery.mount,
                    json!({"cursor": cursor, "projection": digest}),
                ))
            })
            .collect();
        Ok((content, serde_json::to_string(&cursors)?))
    }
}

pub(crate) async fn record_context_delivery(fence: Fence, cursors: String) -> Result<()> {
    let Fence {
        app,
        thread,
        peer,
        writer,
        epoch,
        ..
    } = fence;
    app.db.write(move |db| {
        db.execute("UPDATE acp_sessions SET memory_state_json=json_patch(memory_state_json,?1) WHERE thread_id=?2 AND peer_session_id=?3
            AND EXISTS (SELECT 1 FROM runs r JOIN threads t USING(thread_id) WHERE r.run_id=?4 AND r.thread_id=?2
                AND r.writer_epoch=?5 AND t.writer_epoch=?5 AND r.ended_at IS NULL)", params![cursors,thread,peer,writer,epoch])?;
        Ok(())
    }).await
}

struct Release<'a>(&'a Mutex<Option<Fence>>);
impl Drop for Release<'_> {
    fn drop(&mut self) {
        *self.0.lock().unwrap() = None;
    }
}

enum Claim {
    Fresh,
    Replay(Value),
}

async fn claim(db: &Db, writer: &str, id: &str, name: &str, args: &Value) -> Result<Claim> {
    let digest = crate::checkpoint::hash(&serde_json::to_vec(&(name, args))?);
    let (writer, id) = (writer.to_owned(), id.to_owned());
    db.write(move |db| {
        let stored = db.query_row("SELECT operands_digest,result_json FROM acp_memory_effects WHERE run_id=? AND tool_id=?",
            params![writer,id], |r| Ok((r.get::<_, String>(0)?, r.get::<_, Option<String>>(1)?))).optional()?;
        if let Some((existing, result)) = stored {
            anyhow::ensure!(existing == digest, "ACP tool operands changed");
            return Ok(Claim::Replay(serde_json::from_str(&result.context("ACP tool outcome is uncertain")?)?));
        }
        db.execute("INSERT INTO acp_memory_effects(run_id,tool_id,operands_digest) VALUES (?,?,?)", params![writer,id,digest])?;
        Ok(Claim::Fresh)
    }).await
}
