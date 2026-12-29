//! Native file and process access under the Host process account.

mod files;
mod process;
mod protected_files;

pub use protected_files::{ProtectedFilesGuard, protect_local_dirs, protect_local_files};

use std::{
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use owlagent_core::BoxFuture;
use owlagent_core::OperationId;
use owlagent_model::CancellationToken;
use uuid::Uuid;

use crate::{checkpoint::PortableState, run::EgressPolicy};

use super::{
    Action, EffectContext, EnvironmentBinding, EnvironmentConnector, EnvironmentDescriptor,
    EnvironmentError, EnvironmentExecution, EnvironmentSource, FileRequest, FileResponse,
    PathStyle, ProcessControl, ProcessResult, Result, ShellRequest, TargetEvidence,
    path::AbsolutePath,
};

/// A Host-supplied executable and argv prefix. The command is appended as one argument.
#[derive(Clone, Debug)]
pub struct NativeShell {
    pub executable: PathBuf,
    pub argv: Vec<String>,
}

/// Native filesystem scope for an explicitly configured Direct Local source.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FilesystemScope {
    #[default]
    Directory,
    Host,
}

/// Inert configuration of one local root. Its generation is minted for this source, never
/// inferred from a filesystem path or exported as portable provider state.
#[derive(Clone)]
pub struct LocalEnvironmentSource {
    descriptor: EnvironmentDescriptor,
    shell: Option<NativeShell>,
    filesystem_scope: FilesystemScope,
}

impl LocalEnvironmentSource {
    /// Create a single file-only mount rooted at an existing native directory.
    /// # Errors
    /// Rejects invalid native paths and paths that do not identify a directory.
    pub fn workspace(path: impl AsRef<Path>) -> Result<super::MountCatalog> {
        let root = std::path::absolute(path).map_err(|_| EnvironmentError::InvalidPath)?;
        if !root.is_dir() {
            return Err(EnvironmentError::InvalidPath);
        }
        let root = root.to_str().ok_or(EnvironmentError::InvalidPath)?;
        let source = Arc::new(Self::new(root, root, None)?);
        let descriptor = source.descriptor();
        let target = descriptor.target.clone();
        let actions = descriptor.actions.clone();
        super::MountCatalog::new(
            [super::EnvironmentMount {
                alias: "workspace".into(),
                working_directory: None,
                ceiling: descriptor.actions,
                binding: EnvironmentBinding {
                    target: descriptor.target,
                    configuration_revision: "local-workspace-v1".into(),
                    authority_revision: "local-workspace-v1".into(),
                    authority: Arc::new(move |request| {
                        request.target == &target && actions.contains(&request.action)
                    }),
                },
                source,
            }],
            None,
        )
    }

    /// # Errors
    /// Rejects invalid native paths, a cwd outside the root or a relative executable.
    pub fn new(root: &str, cwd: &str, shell: Option<NativeShell>) -> Result<Self> {
        let style = PathStyle::NATIVE;
        let root = AbsolutePath::parse(style, root)?;
        let cwd = AbsolutePath::parse(style, cwd)?;
        if cwd.suffix(&root).is_none()
            || shell.as_ref().is_some_and(|s| !s.executable.is_absolute())
        {
            return Err(EnvironmentError::InvalidCatalog);
        }
        let mut actions = [
            Action::Stat,
            Action::Read,
            Action::Stream,
            Action::List,
            Action::Search,
            Action::Write,
            Action::Patch,
            Action::Move,
            Action::Remove,
            Action::CopySource,
            Action::CopyDestination,
        ]
        .into_iter()
        .collect::<std::collections::BTreeSet<_>>();
        if shell.is_some() {
            actions.extend([
                Action::Shell,
                Action::Inspect,
                Action::Wait,
                Action::Input,
                Action::Eof,
                Action::Kill,
                Action::Release,
            ]);
        }
        Ok(Self {
            descriptor: EnvironmentDescriptor {
                target: TargetEvidence {
                    namespace: "direct_local".to_owned(),
                    target: Uuid::new_v4().to_string(),
                    generation: Uuid::new_v4().to_string(),
                },
                style,
                root: root.to_string(),
                cwd: cwd.to_string(),
                actions,
                shell_egress: EgressPolicy::Unrestricted,
                hard_deadline: false,
            },
            shell,
            filesystem_scope: FilesystemScope::Directory,
        })
    }

    /// Use Host-native addresses for explicit file tools and shell working directories.
    #[must_use]
    pub const fn with_filesystem_scope(mut self, scope: FilesystemScope) -> Self {
        self.filesystem_scope = scope;
        self
    }
}

impl EnvironmentSource for LocalEnvironmentSource {
    fn filesystem_scope(&self) -> FilesystemScope {
        self.filesystem_scope
    }

    fn descriptor(&self) -> EnvironmentDescriptor {
        self.descriptor.clone()
    }

    fn validate_state(
        &self,
        binding: &EnvironmentBinding,
        state: Option<&PortableState>,
    ) -> Result<()> {
        if binding.target == self.descriptor.target && state.is_none() {
            Ok(())
        } else {
            Err(EnvironmentError::State)
        }
    }

    fn ensure_ready(
        &self,
        restored: Option<PortableState>,
        cancel: CancellationToken,
    ) -> BoxFuture<'_, Result<Box<dyn EnvironmentConnector>>> {
        Box::pin(async move {
            if cancel.is_cancelled() {
                return Err(EnvironmentError::Cancelled);
            }
            if restored.is_some() {
                return Err(EnvironmentError::State);
            }
            Ok(Box::new(self.clone()) as Box<dyn EnvironmentConnector>)
        })
    }
}

impl EnvironmentConnector for LocalEnvironmentSource {
    fn open(
        self: Box<Self>,
        cancel: CancellationToken,
    ) -> BoxFuture<'static, Result<Box<dyn EnvironmentExecution>>> {
        Box::pin(async move {
            let config = *self;
            let root = config.descriptor.root.clone();
            let cwd = config.descriptor.cwd.clone();
            let root = tokio::task::spawn_blocking(move || {
                if cancel.is_cancelled() {
                    return Err(EnvironmentError::Cancelled);
                }
                files::LocalFiles::open(&root, &cwd)
            })
            .await
            .map_err(|_| EnvironmentError::Unavailable)??;
            Ok(Box::new(LocalExecution {
                config,
                root,
                processes: process::Processes::default(),
            }) as Box<dyn EnvironmentExecution>)
        })
    }
}

struct LocalExecution {
    config: LocalEnvironmentSource,
    root: files::LocalFiles,
    processes: process::Processes,
}

impl LocalExecution {
    fn file_job<F>(
        &self,
        request: FileRequest,
        cancel: CancellationToken,
        authorized: F,
        scope: FilesystemScope,
    ) -> impl Future<Output = Result<FileResponse>> + Send + use<F>
    where
        F: Fn() -> bool + Send + Sync + 'static,
    {
        let root = self.root.clone();
        async move {
            let mutation = request.operation.mutates();
            tokio::task::spawn_blocking(move || root.execute(request, &cancel, &authorized, scope))
                .await
                .map_err(|_| {
                    if mutation {
                        EnvironmentError::UnknownEffect
                    } else {
                        EnvironmentError::Io
                    }
                })?
        }
    }

    fn checked_file_job<'a>(
        &'a self,
        request: FileRequest,
        cancel: CancellationToken,
        effect: EffectContext<'a>,
        scope: FilesystemScope,
    ) -> BoxFuture<'a, Result<FileResponse>> {
        // A borrowed callback stays with the caller. If its future is dropped,
        // the worker fails closed at the next check instead of applying a stale decision.
        let (checks, mut requests) = tokio::sync::mpsc::unbounded_channel();
        let job = self.file_job(
            request,
            cancel,
            move || {
                let (reply, checked) = tokio::sync::oneshot::channel();
                checks.send(reply).is_ok() && checked.blocking_recv().unwrap_or(false)
            },
            scope,
        );
        Box::pin(async move {
            tokio::pin!(job);
            loop {
                tokio::select! {
                    result = &mut job => return result,
                    Some(reply) = requests.recv() => { let _ = reply.send((effect.authorized)()); }
                }
            }
        })
    }

    async fn shell_checked(
        &self,
        request: ShellRequest,
        cancel: CancellationToken,
        authorized: &(dyn Fn() -> bool + Send + Sync),
    ) -> Result<ProcessResult> {
        if request.hard_deadline.is_some() {
            return Err(EnvironmentError::Unsupported);
        }
        let Some(shell) = &self.config.shell else {
            return Err(EnvironmentError::Unsupported);
        };
        let root = self.root.clone();
        let cwd = request.cwd.clone();
        let scope = self.config.filesystem_scope;
        let dir = tokio::task::spawn_blocking(move || match scope {
            FilesystemScope::Directory => root.directory(&cwd),
            FilesystemScope::Host => root.host_directory(&cwd),
        })
        .await
        .map_err(|_| EnvironmentError::Io)??;
        self.processes
            .start(shell, dir, request, cancel, authorized)
            .await
    }
}

impl EnvironmentExecution for LocalExecution {
    fn descriptor(&self) -> EnvironmentDescriptor {
        self.config.descriptor.clone()
    }

    fn files(
        &self,
        request: FileRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'_, Result<FileResponse>> {
        Box::pin(self.file_job(request, cancel, || true, self.config.filesystem_scope))
    }

    fn files_for<'a>(
        &'a self,
        request: FileRequest,
        cancel: CancellationToken,
        effect: EffectContext<'a>,
    ) -> BoxFuture<'a, Result<FileResponse>> {
        self.checked_file_job(request, cancel, effect, self.config.filesystem_scope)
    }

    fn files_scoped<'a>(
        &'a self,
        request: FileRequest,
        cancel: CancellationToken,
        effect: EffectContext<'a>,
    ) -> BoxFuture<'a, Result<FileResponse>> {
        self.checked_file_job(request, cancel, effect, FilesystemScope::Directory)
    }

    fn files_for_owned<'a>(
        &'a self,
        request: FileRequest,
        cancel: CancellationToken,
        _operation: &'a OperationId,
        authorized: Arc<dyn Fn() -> bool + Send + Sync>,
    ) -> BoxFuture<'a, Result<FileResponse>> {
        Box::pin(self.file_job(
            request,
            cancel,
            move || authorized(),
            self.config.filesystem_scope,
        ))
    }

    fn shell(
        &self,
        request: ShellRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'_, Result<ProcessResult>> {
        Box::pin(self.shell_checked(request, cancel, &|| true))
    }

    fn shell_for<'a>(
        &'a self,
        request: ShellRequest,
        cancel: CancellationToken,
        effect: EffectContext<'a>,
    ) -> BoxFuture<'a, Result<ProcessResult>> {
        Box::pin(self.shell_checked(request, cancel, effect.authorized))
    }

    fn process(
        &self,
        request: ProcessControl,
        cancel: CancellationToken,
    ) -> BoxFuture<'_, Result<ProcessResult>> {
        Box::pin(self.processes.control(request, cancel, &|| true))
    }

    fn process_for<'a>(
        &'a self,
        request: ProcessControl,
        cancel: CancellationToken,
        effect: EffectContext<'a>,
    ) -> BoxFuture<'a, Result<ProcessResult>> {
        Box::pin(self.processes.control(request, cancel, effect.authorized))
    }

    fn close(&self) -> BoxFuture<'_, Result<()>> {
        Box::pin(self.processes.close())
    }
}

const DRAIN_BUDGET: Duration = Duration::from_secs(1);
