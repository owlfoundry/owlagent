use std::{
    future::Future,
    path::PathBuf,
    sync::{Arc, Mutex},
    time::Duration,
};

use owlagent_core::BoxFuture;
use owlagent_model::CancellationToken;
use reqwest::{ClientBuilder, Response, StatusCode, Url};
use serde::de::DeserializeOwned;
use time::{OffsetDateTime, UtcOffset, format_description::well_known::Rfc3339};

use super::{
    Action, EffectContext, EnvironmentBinding, EnvironmentDescriptor, EnvironmentError as Error,
    EnvironmentExecution, FileRequest, FileResponse, NativeExit, OutputBuffer, PathStyle,
    ProcessObservation, ProcessResult, ProcessTreeCleanup, Result, ShellRequest, TargetEvidence,
    direct_local::NativeShell, path::AbsolutePath, provider::check_effect,
};
use crate::{checkpoint::PortableState, run::EgressPolicy};

mod files;
#[cfg(test)]
mod tests;

pub(super) const MAX_FRAME: usize = 2 * 1024 * 1024;
const INSPECT_LIMIT: usize = 1024 * 1024;
pub(super) const IO_TIMEOUT: Duration = Duration::from_secs(30);
const PAGE_BYTES: usize = 8 * 1024;
const RING_BYTES: usize = 64 * 1024;

#[derive(Clone)]
pub(super) struct Config {
    pub descriptor: EnvironmentDescriptor,
    root: AbsolutePath,
    shell: Option<NativeShell>,
    file_helper: Option<PathBuf>,
}

impl Config {
    pub fn new(
        target: TargetEvidence,
        root: &str,
        cwd: &str,
        shell: Option<NativeShell>,
        file_helper: Option<PathBuf>,
    ) -> Result<Self> {
        let root = AbsolutePath::parse(PathStyle::Posix, root)?;
        let cwd = AbsolutePath::parse(PathStyle::Posix, cwd)?;
        if !target.valid()
            || cwd.suffix(&root).is_none()
            || (shell.is_none() && file_helper.is_none())
        {
            return Err(Error::InvalidCatalog);
        }
        for path in shell.iter().map(|s| &s.executable).chain(&file_helper) {
            let path = path.to_str().ok_or(Error::InvalidPath)?;
            if path == "/" || AbsolutePath::parse(PathStyle::Posix, path)?.to_string() != path {
                return Err(Error::InvalidPath);
            }
        }
        if shell
            .as_ref()
            .is_some_and(|s| s.argv.iter().any(|a| a.contains('\0')))
        {
            return Err(Error::InvalidCatalog);
        }
        let mut actions = std::collections::BTreeSet::new();
        if file_helper.is_some() {
            actions.extend([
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
            ]);
        }
        if shell.is_some() {
            actions.insert(Action::Shell);
        }
        Ok(Self {
            descriptor: EnvironmentDescriptor {
                target,
                style: PathStyle::Posix,
                root: root.to_string(),
                cwd: cwd.to_string(),
                actions,
                shell_egress: EgressPolicy::Unrestricted,
                hard_deadline: false,
            },
            root,
            shell,
            file_helper,
        })
    }

    pub fn validate(
        &self,
        binding: &EnvironmentBinding,
        state: Option<&PortableState>,
    ) -> Result<()> {
        if state.is_some() || binding.target != self.descriptor.target {
            return Err(Error::State);
        }
        Ok(())
    }

    pub fn path(&self, path: &str) -> Result<AbsolutePath> {
        let path = AbsolutePath::parse(PathStyle::Posix, path)?;
        if path.suffix(&self.root).is_none() {
            return Err(Error::InvalidPath);
        }
        Ok(path)
    }

    fn shell_command(&self, cwd: String, command: String) -> Result<Command> {
        let Some(shell) = &self.shell else {
            return Err(Error::Unsupported);
        };
        if command.contains('\0') {
            return Err(Error::InvalidPath);
        }
        let mut argv = shell.argv.clone();
        argv.push(command);
        Ok(Command {
            executable: executable(&shell.executable),
            argv,
            cwd,
            stdin: None,
        })
    }
}

fn executable(path: &std::path::Path) -> String {
    path.to_str().expect("validated POSIX path").to_owned()
}

pub(super) struct Command {
    pub executable: String,
    pub argv: Vec<String>,
    pub cwd: String,
    pub stdin: Option<Vec<u8>>,
}

pub(super) enum Capture {
    Shell {
        stdout: OutputBuffer,
        stderr: OutputBuffer,
    },
    Complete(Vec<u8>),
}

impl Capture {
    pub fn push(&mut self, stdout: bool, data: &[u8]) -> Result<()> {
        match self {
            Self::Shell {
                stdout: out,
                stderr,
            } => {
                if stdout { out } else { stderr }.append(data);
            }
            Self::Complete(out) if stdout => {
                if out.len().saturating_add(data.len()) > MAX_FRAME {
                    return Err(Error::Limit);
                }
                out.extend_from_slice(data);
            }
            Self::Complete(_) => (), // The helper communicates through its stdout frame only.
        }
        Ok(())
    }
}

#[derive(Clone, Copy)]
pub(super) struct Dispatch<'a> {
    pub cancel: &'a CancellationToken,
    authorized: &'a (dyn Fn() -> bool + Send + Sync),
}

impl Dispatch<'_> {
    pub fn check(self) -> Result<()> {
        check_effect(self.cancel, self.authorized)
    }
}

// The backend owns only native admission and wire execution; both share the exact same POSIX
// command, file, and observation contract. No process control escapes this boundary.
pub(super) trait Backend: Send + Sync + 'static {
    fn run(
        &self,
        command: Command,
        output: &mut Capture,
        effectful: bool,
        dispatch: Dispatch<'_>,
    ) -> impl Future<Output = Result<i32>> + Send;
}

pub(super) struct Execution<B> {
    config: Config,
    backend: Mutex<Option<Arc<B>>>,
    mutations: tokio::sync::Mutex<()>,
}

impl<B: Backend> Execution<B> {
    pub async fn open(
        config: Config,
        backend: B,
        cancel: CancellationToken,
    ) -> Result<Box<dyn EnvironmentExecution>> {
        let cwd = config.descriptor.cwd.clone();
        let (probe, expected) = if config.file_helper.is_some() {
            files::probe(&config)?
        } else {
            // POSIX shell is configured by the Host. Native cwd is not interpolated in argv.
            (
                config.shell_command(cwd.clone(), "pwd -P".into())?,
                format!("{cwd}\n").into_bytes(),
            )
        };
        let mut output = Capture::Complete(Vec::new());
        let dispatch = Dispatch {
            cancel: &cancel,
            authorized: &|| true,
        };
        let exit = backend.run(probe, &mut output, false, dispatch).await?;
        if exit != 0 || !matches!(output, Capture::Complete(data) if data == expected) {
            return Err(Error::Unavailable);
        }
        Ok(Box::new(Self {
            config,
            backend: Mutex::new(Some(Arc::new(backend))),
            mutations: tokio::sync::Mutex::new(()),
        }))
    }

    fn backend(&self) -> Result<Arc<B>> {
        self.backend
            .lock()
            .expect("remote execution")
            .clone()
            .ok_or(Error::Unavailable)
    }
}

impl<B: Backend> Execution<B> {
    async fn files_checked(
        &self,
        request: FileRequest,
        dispatch: Dispatch<'_>,
    ) -> Result<FileResponse> {
        let call = files::Call::new(&self.config, &request)?;
        let effectful = call.effectful();
        // Hold the permit across the native helper's read/modify/write sequence.
        let _mutation = if effectful {
            Some(tokio::select! {
                biased;
                () = dispatch.cancel.cancelled() => return Err(Error::Cancelled),
                permit = self.mutations.lock() => permit,
            })
        } else {
            None
        };
        dispatch.check()?;
        let mut output = Capture::Complete(Vec::new());
        let wire_failure = uncertain(effectful);
        let exit = self
            .backend()?
            .run(call.command, &mut output, effectful, dispatch)
            .await?;
        let Capture::Complete(data) = output else {
            unreachable!()
        };
        if exit != 0 {
            return Err(wire_failure);
        }
        files::response(call.response, &data).ok_or(wire_failure)?
    }

    async fn shell_checked(
        &self,
        request: ShellRequest,
        dispatch: Dispatch<'_>,
    ) -> Result<ProcessResult> {
        if request.hard_deadline.is_some() {
            return Err(Error::Unsupported);
        }
        let cwd = self.config.path(&request.cwd)?.to_string();
        let command = self.config.shell_command(cwd, request.command)?;
        dispatch.check()?;
        let mut output = Capture::Shell {
            stdout: OutputBuffer::new(RING_BYTES),
            stderr: OutputBuffer::new(RING_BYTES),
        };
        let exit = self
            .backend()?
            .run(command, &mut output, true, dispatch)
            .await?;
        let Capture::Shell {
            mut stdout,
            mut stderr,
        } = output
        else {
            unreachable!()
        };
        stdout.close(true);
        stderr.close(true);
        Ok(ProcessResult {
            process: None,
            accepted: true,
            observation: Some(ProcessObservation {
                exit: Some(NativeExit {
                    success: exit == 0,
                    code: Some(exit),
                    signal: None,
                    signal_name: None,
                    phase: None,
                    termination_reason: None,
                }),
                stdout: Some(stdout.page(0, PAGE_BYTES)?),
                stderr: Some(stderr.page(0, PAGE_BYTES)?),
                stdin_open: false,
                settled: true,
                child_reaped: false,
                process_tree_cleanup: ProcessTreeCleanup::Unverified,
            }),
        })
    }
}

impl<B: Backend> EnvironmentExecution for Execution<B> {
    fn descriptor(&self) -> EnvironmentDescriptor {
        self.config.descriptor.clone()
    }

    fn files(
        &self,
        request: FileRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'_, Result<FileResponse>> {
        Box::pin(async move {
            self.files_checked(
                request,
                Dispatch {
                    cancel: &cancel,
                    authorized: &|| true,
                },
            )
            .await
        })
    }

    fn files_for<'a>(
        &'a self,
        request: FileRequest,
        cancel: CancellationToken,
        effect: EffectContext<'a>,
    ) -> BoxFuture<'a, Result<FileResponse>> {
        Box::pin(async move {
            self.files_checked(
                request,
                Dispatch {
                    cancel: &cancel,
                    authorized: effect.authorized,
                },
            )
            .await
        })
    }

    fn shell(
        &self,
        request: ShellRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'_, Result<ProcessResult>> {
        Box::pin(async move {
            self.shell_checked(
                request,
                Dispatch {
                    cancel: &cancel,
                    authorized: &|| true,
                },
            )
            .await
        })
    }

    fn shell_for<'a>(
        &'a self,
        request: ShellRequest,
        cancel: CancellationToken,
        effect: EffectContext<'a>,
    ) -> BoxFuture<'a, Result<ProcessResult>> {
        Box::pin(async move {
            self.shell_checked(
                request,
                Dispatch {
                    cancel: &cancel,
                    authorized: effect.authorized,
                },
            )
            .await
        })
    }

    fn close(&self) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move {
            let backend = self.backend.lock().expect("remote execution").take();
            drop(backend);
            Ok(())
        })
    }
}

pub(super) fn uncertain(effectful: bool) -> Error {
    if effectful {
        Error::UnknownEffect
    } else {
        Error::Io
    }
}

pub(super) async fn bounded<T>(
    cancel: &CancellationToken,
    on_cancel: Error,
    on_timeout: Error,
    operation: impl Future<Output = Result<T>>,
) -> Result<T> {
    tokio::select! {
        biased;
        () = cancel.cancelled() => Err(on_cancel),
        result = tokio::time::timeout(IO_TIMEOUT, operation) => result.unwrap_or(Err(on_timeout)),
    }
}

pub(super) fn client() -> ClientBuilder {
    reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .retry(reqwest::retry::never())
        .connect_timeout(IO_TIMEOUT)
        .read_timeout(IO_TIMEOUT)
}

pub(super) fn origin(s: &str) -> Result<Url> {
    let url = Url::parse(s).map_err(|_| Error::InvalidCatalog)?;
    if !matches!(url.scheme(), "http" | "https")
        || !url.has_host()
        || url.path() != "/"
        || url.query().is_some()
        || url.fragment().is_some()
        || !url.username().is_empty()
        || url.password().is_some()
        || s.split_once("://").is_none_or(|(_, rest)| {
            rest.trim_end_matches('/').contains('/') || rest.contains(['@', '\\', '\r', '\n', '\t'])
        })
    {
        return Err(Error::InvalidCatalog);
    }
    Ok(url)
}

pub(super) fn identifier(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 256
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-_:.".contains(&b))
        && s != "."
        && s != ".."
}

pub(super) fn generation(started_at: &str, immutable: &str) -> Result<String> {
    if !identifier(immutable) {
        return Err(Error::InvalidCatalog);
    }
    let instant = OffsetDateTime::parse(started_at, &Rfc3339).map_err(|_| Error::InvalidCatalog)?;
    let started_at = instant
        .checked_to_offset(UtcOffset::UTC)
        .ok_or(Error::InvalidCatalog)?
        .format(&Rfc3339)
        .map_err(|_| Error::InvalidCatalog)?;
    Ok(format!("{started_at}/{immutable}"))
}

pub(super) fn http_error(status: StatusCode) -> Error {
    match status.as_u16() {
        401 | 403 => Error::Denied,
        404 | 409 => Error::Unavailable,
        _ => Error::Io,
    }
}

pub(super) async fn json<T: DeserializeOwned>(mut response: Response) -> Result<T> {
    let mut body = Vec::new();
    if response
        .content_length()
        .is_some_and(|n| n > INSPECT_LIMIT as u64)
    {
        return Err(Error::Io);
    }
    while let Some(chunk) = response.chunk().await.map_err(|_| Error::Io)? {
        if body.len() + chunk.len() > INSPECT_LIMIT {
            return Err(Error::Io);
        }
        body.extend_from_slice(&chunk);
    }
    serde_json::from_slice(&body).map_err(|_| Error::Io)
}
