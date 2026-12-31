//! Standalone root ACP file callbacks use the same directory-scoped providers as Native.
use crate::{acp::AcpApprovalBroker, checkpoint, http::Shared, threads};
use anyhow::{Context, Result, ensure};
use owlagent::{
    BoxFuture, EnvironmentBinding, EnvironmentMount, EnvironmentSource, LocalEnvironmentSource,
    MountCatalog,
    core::{EffectDisposition, OperationId},
    harness::{
        environment::{Action, EnvironmentFileRef, EnvironmentSession},
        subagents::acp::{
            Callback, CallbackScope, PromptCallbacks,
            environment::{Authorization, EnvironmentCallbacks, EnvironmentHost, PathUse, Permit},
        },
    },
};
use rusqlite::params;
use serde_json::json;
use std::{
    collections::{BTreeMap, BTreeSet},
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};
use tokio_util::sync::CancellationToken;

pub(crate) struct Workspace {
    catalog: MountCatalog,
    roots: Vec<(PathBuf, String)>,
}

impl Workspace {
    pub fn bind(roots: Vec<String>) -> Result<Option<Self>> {
        if roots.is_empty() {
            return Ok(None);
        }
        let mut routes = Vec::new();
        let mut mounts = Vec::new();
        let ceiling = BTreeSet::from([Action::Stat, Action::Read, Action::Write]);
        let mut aliases = BTreeMap::<PathBuf, String>::new();
        for (configured, canonical) in crate::acp_scope::workspace_paths(roots)? {
            // Component matching normalizes separators and interior dots. Keep `..`:
            // collapsing it across a symlink could shadow an unrelated canonical mount.
            if let Some(alias) = aliases.get(&canonical) {
                routes.push((configured, alias.clone()));
                continue;
            }
            let alias = format!("workspace_{}", mounts.len());
            let path = canonical.to_str().context("invalid workspace directory")?;
            let source = Arc::new(LocalEnvironmentSource::new(path, path, None)?);
            let target = source.descriptor().target;
            let granted = ceiling.clone();
            mounts.push(EnvironmentMount {
                alias: alias.clone(),
                working_directory: None,
                ceiling: ceiling.clone(),
                binding: EnvironmentBinding {
                    target: target.clone(),
                    configuration_revision: "acp-workspace-v1".into(),
                    authority_revision: "owner-v1".into(),
                    authority: Arc::new(move |request| {
                        request.target == &target && granted.contains(&request.action)
                    }),
                },
                source,
            });
            routes.push((configured, alias.clone()));
            routes.push((canonical.clone(), alias.clone()));
            aliases.insert(canonical, alias);
        }
        Ok(Some(Self {
            catalog: MountCatalog::new(mounts, None)?,
            roots: routes,
        }))
    }

    pub fn open(
        self,
        host: FileHost,
    ) -> (EnvironmentSession, Arc<dyn PromptCallbacks>, Arc<FileHost>) {
        let session = self.catalog.open_session();
        let host = Arc::new(FileHost {
            roots: self.roots,
            ..host
        });
        let callbacks = Arc::new(EnvironmentCallbacks::new(
            session.environment(),
            host.clone(),
        ));
        (session, callbacks, host)
    }
}

pub(crate) struct FileHost {
    app: Shared,
    broker: Arc<AcpApprovalBroker>,
    thread: String,
    run: String,
    epoch: u64,
    cancel: CancellationToken,
    roots: Vec<(PathBuf, String)>,
    uncertain: AtomicBool,
}

impl FileHost {
    pub fn new(
        app: &Shared,
        broker: Arc<AcpApprovalBroker>,
        thread: String,
        run: String,
        epoch: u64,
        cancel: CancellationToken,
    ) -> Self {
        Self {
            app: app.clone(),
            broker,
            thread,
            run,
            epoch,
            cancel,
            roots: Vec::new(),
            uncertain: false.into(),
        }
    }

    pub fn verify(&self) -> Result<()> {
        ensure!(
            !self.uncertain.load(Ordering::Acquire),
            "ACP file operation outcome is unknown"
        );
        Ok(())
    }
}

impl EnvironmentHost for FileHost {
    fn permission(&self, callback: Callback) -> BoxFuture<'_, Option<String>> {
        self.broker.permission(callback)
    }

    fn map_path(
        &self,
        _scope: &CallbackScope,
        use_: PathUse,
        path: &str,
    ) -> Option<EnvironmentFileRef> {
        if use_ == PathUse::Terminal {
            return None;
        }
        let path = crate::acp_scope::strip_windows_verbatim(path);
        self.roots
            .iter()
            .filter_map(|(root, alias)| {
                let suffix = Path::new(path.as_ref()).strip_prefix(root).ok()?;
                Some((
                    root.components().count(),
                    EnvironmentFileRef {
                        alias: alias.clone(),
                        path: suffix.to_str()?.to_owned(),
                    },
                ))
            })
            .max_by_key(|(depth, _)| *depth)
            .map(|(_, file)| file)
    }

    fn authorize<'a>(&'a self, authorization: Authorization<'a>) -> BoxFuture<'a, Option<Permit>> {
        let generation = self.broker.interaction();
        Box::pin(async move {
            let Authorization {
                callback,
                action,
                target,
                operands,
            } = authorization;
            if !matches!(action, Action::Read | Action::Write) {
                return None;
            }
            let operation = OperationId::new(threads::new_id("acp_file"));
            if !self
                .broker
                .allow_file(operation.as_str(), callback, action.name(), generation)
                .await
                .ok()?
            {
                return None;
            }
            let digest = checkpoint::hash(
                &serde_json::to_vec(&json!({
                    "action": action.name(), "target": target, "operands": operands,
                    "scope": callback.scope.scope_id, "request_id": callback.request_id,
                    "epoch": self.epoch,
                }))
                .ok()?,
            );
            let thread = self.thread.clone();
            let run = self.run.clone();
            let id = operation.clone();
            let epoch = self.epoch;
            let current = self.cancel.clone();
            let intent = self.app.db.write(move |tx| {
                if current.is_cancelled() {
                    return Ok(false);
                }
                Ok(tx.execute(
                    "INSERT INTO effects(thread_id, operation, run_id, intent_digest)
                     SELECT t.thread_id, ?1, r.run_id, ?2 FROM threads t JOIN runs r USING(thread_id)
                     WHERE t.thread_id=?3 AND r.run_id=?4 AND t.writer_epoch=?5 AND r.writer_epoch=?5
                     AND t.kind='root' AND r.status IN ('running','waiting_approval') AND r.ended_at IS NULL",
                    params![id.as_str(), digest, thread, run, epoch],
                )? == 1)
            }).await;
            if !intent.ok()? {
                return None;
            }
            let cancel = self.cancel.clone();
            Some(Permit {
                operation,
                current: Arc::new(move || !cancel.is_cancelled()),
            })
        })
    }

    fn settle(&self, operation: OperationId, disposition: EffectDisposition) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            let thread = self.thread.clone();
            let run = self.run.clone();
            let epoch = self.epoch;
            let recorded = self.app.db.write(move |tx| {
                let evidence = serde_json::to_string(&(disposition, serde_json::Value::Null))?;
                Ok(tx.execute(
                    "UPDATE effects SET evidence_json=?1 WHERE thread_id=?2 AND run_id=?3 AND operation=?4
                     AND EXISTS (SELECT 1 FROM threads WHERE thread_id=?2 AND writer_epoch=?5)",
                    params![evidence, thread, run, operation.as_str(), epoch],
                )? == 1)
            }).await;
            if !recorded.unwrap_or(false) || disposition == EffectDisposition::UnknownEffect {
                self.uncertain.store(true, Ordering::Release);
            }
        })
    }
}
