//! Native file and process access under the Host process account.

mod files;
mod process;

use std::{path::PathBuf, time::Duration};

use owlagent_model::{CancellationToken, ModelFuture};
use uuid::Uuid;

use crate::{checkpoint::PortableState, run::EgressPolicy};

use super::{
    Action, EnvironmentBinding, EnvironmentConnector, EnvironmentDescriptor, EnvironmentError,
    EnvironmentExecution, EnvironmentSource, FileRequest, FileResponse, PathStyle, ProcessControl,
    ProcessResult, Result, ShellRequest, TargetEvidence, path::AbsolutePath,
};

/// A Host-supplied executable and argv prefix. The command is appended as one argument.
#[derive(Clone, Debug)]
pub struct NativeShell {
    pub executable: PathBuf,
    pub argv: Vec<String>,
}

/// Inert configuration of one local root. Its generation is minted for this source, never
/// inferred from a filesystem path or exported as portable provider state.
#[derive(Clone)]
pub struct DirectLocal {
    descriptor: EnvironmentDescriptor,
    shell: Option<NativeShell>,
}

impl DirectLocal {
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
        })
    }
}

impl EnvironmentSource for DirectLocal {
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
    ) -> ModelFuture<'_, Result<Box<dyn EnvironmentConnector>>> {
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

impl EnvironmentConnector for DirectLocal {
    fn open(
        self: Box<Self>,
        cancel: CancellationToken,
    ) -> ModelFuture<'static, Result<Box<dyn EnvironmentExecution>>> {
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
    config: DirectLocal,
    root: files::LocalFiles,
    processes: process::Processes,
}

impl EnvironmentExecution for LocalExecution {
    fn descriptor(&self) -> EnvironmentDescriptor {
        self.config.descriptor.clone()
    }

    fn files(
        &self,
        request: FileRequest,
        cancel: CancellationToken,
    ) -> ModelFuture<'_, Result<FileResponse>> {
        let root = self.root.clone();
        Box::pin(async move {
            let mutation = matches!(
                request.operation,
                super::FileOperation::Write { .. }
                    | super::FileOperation::Patch { .. }
                    | super::FileOperation::Move { .. }
                    | super::FileOperation::Remove { .. }
            );
            tokio::task::spawn_blocking(move || root.execute(request, &cancel))
                .await
                .map_err(|_| {
                    if mutation {
                        EnvironmentError::UnknownEffect
                    } else {
                        EnvironmentError::Io
                    }
                })?
        })
    }

    fn shell(
        &self,
        request: ShellRequest,
        cancel: CancellationToken,
    ) -> ModelFuture<'_, Result<ProcessResult>> {
        let root = self.root.clone();
        Box::pin(async move {
            if request.hard_deadline.is_some() {
                return Err(EnvironmentError::Unsupported);
            }
            let Some(shell) = &self.config.shell else {
                return Err(EnvironmentError::Unsupported);
            };
            let cwd = request.cwd.clone();
            let dir = tokio::task::spawn_blocking(move || root.directory(&cwd))
                .await
                .map_err(|_| EnvironmentError::Io)??;
            if cancel.is_cancelled() {
                return Err(EnvironmentError::Cancelled);
            }
            self.processes.start(shell, dir, request, cancel).await
        })
    }

    fn process(
        &self,
        request: ProcessControl,
        cancel: CancellationToken,
    ) -> ModelFuture<'_, Result<ProcessResult>> {
        Box::pin(self.processes.control(request, cancel))
    }

    fn close(&self) -> ModelFuture<'_, Result<()>> {
        Box::pin(self.processes.close())
    }
}

const DRAIN_BUDGET: Duration = Duration::from_secs(1);
