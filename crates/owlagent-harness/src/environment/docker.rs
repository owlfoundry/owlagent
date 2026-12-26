//! Fixed-target access to an existing Linux Docker container through the Engine API.

#[cfg(any(unix, windows))]
use std::path::PathBuf;
use std::{future::poll_fn, pin::Pin, task::Poll};

use owlagent_core::BoxFuture;
use owlagent_model::CancellationToken;
use reqwest::{Client, RequestBuilder, StatusCode, Url, header};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite};

use super::{
    EnvironmentBinding, EnvironmentConnector, EnvironmentDescriptor, EnvironmentError as Error,
    EnvironmentExecution, EnvironmentSource, Result, TargetEvidence,
    direct_local::NativeShell,
    remote_posix::{self, Backend, Capture, Command, Config, Dispatch, Execution, MAX_FRAME},
};
use crate::checkpoint::PortableState;

pub use reqwest::{Certificate, Identity};

const API: &str = "/v1.47";

/// Host-selected Engine transport. HTTP plaintext is for trusted endpoints only.
#[derive(Clone)]
pub enum DockerEndpoint {
    Http {
        origin: String,
        ca: Option<Certificate>,
        identity: Option<Identity>,
    },
    #[cfg(unix)]
    UnixSocket(PathBuf),
    #[cfg(windows)]
    WindowsNamedPipe(PathBuf),
}

/// Inert, stateless binding to one Engine daemon, container and incarnation.
#[derive(Clone)]
pub struct DockerEnvironmentSource {
    config: Config,
    endpoint: DockerEndpoint,
    origin: Url,
}

impl std::fmt::Debug for DockerEnvironmentSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DockerEnvironmentSource")
            .finish_non_exhaustive()
    }
}

impl DockerEnvironmentSource {
    /// Binds the daemon's `/info` ID and the complete container ID. `target.generation`
    /// must be computed with [`Self::generation`] using the Host's authorized evidence.
    ///
    /// # Errors
    /// Rejects invalid target evidence, paths, shell configuration, or endpoint.
    pub fn new(
        target: TargetEvidence,
        root: &str,
        cwd: &str,
        shell: Option<NativeShell>,
        file_helper: Option<std::path::PathBuf>,
        endpoint: DockerEndpoint,
    ) -> Result<Self> {
        if !remote_posix::identifier(&target.namespace) || !full_id(&target.target) {
            return Err(Error::InvalidCatalog);
        }
        let (started, image) = target
            .generation
            .split_once('/')
            .ok_or(Error::InvalidCatalog)?;
        if Self::generation(started, image)? != target.generation {
            return Err(Error::InvalidCatalog);
        }
        let origin = match &endpoint {
            DockerEndpoint::Http {
                origin,
                ca,
                identity,
            } => {
                let origin = remote_posix::origin(origin)?;
                if origin.scheme() != "https" && (ca.is_some() || identity.is_some()) {
                    return Err(Error::InvalidCatalog);
                }
                origin
            }
            #[cfg(unix)]
            DockerEndpoint::UnixSocket(path) => {
                use std::os::unix::ffi::OsStrExt as _;
                if !path.is_absolute() || path.as_os_str().as_bytes().contains(&0) {
                    return Err(Error::InvalidCatalog);
                }
                remote_posix::origin("http://localhost")?
            }
            #[cfg(windows)]
            DockerEndpoint::WindowsNamedPipe(path) => {
                if !path
                    .to_str()
                    .and_then(|p| p.strip_prefix(r"\\.\pipe\"))
                    .is_some_and(|p| !p.is_empty() && !p.contains(['\0', '/', '\\']))
                {
                    return Err(Error::InvalidCatalog);
                }
                remote_posix::origin("http://localhost")?
            }
        };
        Ok(Self {
            config: Config::new(target, root, cwd, shell, file_helper)?,
            endpoint,
            origin,
        })
    }

    /// Produces target generation evidence from inspect `State.StartedAt` and `Image`.
    ///
    /// # Errors
    /// Rejects invalid timestamps and image tags or shortened image IDs.
    pub fn generation(started_at: &str, image: &str) -> Result<String> {
        let digest = image.strip_prefix("sha256:").unwrap_or(image);
        if !full_id(digest) {
            return Err(Error::InvalidCatalog);
        }
        remote_posix::generation(started_at, &format!("sha256:{digest}"))
    }
}

fn full_id(id: &str) -> bool {
    id.len() == 64
        && id
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

impl EnvironmentSource for DockerEnvironmentSource {
    fn descriptor(&self) -> EnvironmentDescriptor {
        self.config.descriptor.clone()
    }

    fn validate_state(
        &self,
        binding: &EnvironmentBinding,
        state: Option<&PortableState>,
    ) -> Result<()> {
        self.config.validate(binding, state)
    }

    fn ensure_ready(
        &self,
        restored: Option<PortableState>,
        cancel: CancellationToken,
    ) -> BoxFuture<'_, Result<Box<dyn EnvironmentConnector>>> {
        Box::pin(async move {
            if restored.is_some() {
                return Err(Error::State);
            }
            if cancel.is_cancelled() {
                return Err(Error::Cancelled);
            }
            Ok(Box::new(self.clone()) as Box<dyn EnvironmentConnector>)
        })
    }
}

impl EnvironmentConnector for DockerEnvironmentSource {
    fn open(
        self: Box<Self>,
        cancel: CancellationToken,
    ) -> BoxFuture<'static, Result<Box<dyn EnvironmentExecution>>> {
        Box::pin(async move {
            if cancel.is_cancelled() {
                return Err(Error::Cancelled);
            }
            let mut builder = remote_posix::client().http1_only();
            match self.endpoint {
                DockerEndpoint::Http { ca, identity, .. } => {
                    if let Some(ca) = ca {
                        builder = builder.add_root_certificate(ca);
                    }
                    if let Some(identity) = identity {
                        builder = builder.identity(identity);
                    }
                }
                #[cfg(unix)]
                DockerEndpoint::UnixSocket(path) => {
                    builder = builder.unix_socket(path);
                }
                #[cfg(windows)]
                DockerEndpoint::WindowsNamedPipe(path) => {
                    builder = builder.windows_named_pipe(path);
                }
            }
            let backend = Docker {
                client: builder.build().map_err(|_| Error::Unavailable)?,
                origin: self.origin,
                target: self.config.descriptor.target.clone(),
            };
            Execution::open(self.config, backend, cancel).await
        })
    }
}

struct Docker {
    client: Client,
    origin: Url,
    target: TargetEvidence,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Info {
    #[serde(rename = "ID")]
    id: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Container {
    id: String,
    image: String,
    state: State,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
#[allow(clippy::struct_excessive_bools)] // These independent flags are part of Engine inspect.
struct State {
    running: bool,
    paused: bool,
    restarting: bool,
    dead: bool,
    started_at: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Exec {
    id: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct ExecState {
    #[serde(rename = "ContainerID")]
    container_id: String,
    running: bool,
    exit_code: Option<i32>,
}

impl Docker {
    fn url(&self, path: &str) -> Url {
        let mut url = self.origin.clone();
        url.set_path(&format!("{API}{path}"));
        url
    }

    async fn inspect<T: serde::de::DeserializeOwned>(&self, path: &str) -> Result<T> {
        let response = self
            .client
            .get(self.url(path))
            .send()
            .await
            .map_err(|_| Error::Io)?;
        if response.status() != StatusCode::OK {
            return Err(remote_posix::http_error(response.status()));
        }
        remote_posix::json(response).await
    }

    async fn verify(&self) -> Result<()> {
        let daemon: Info = self.inspect("/info").await?;
        if daemon.id != self.target.namespace {
            return Err(Error::Stale);
        }
        let state: Container = self
            .inspect(&format!("/containers/{}/json", self.target.target))
            .await?;
        if state.id != self.target.target {
            return Err(Error::Stale);
        }
        let flags = state.state;
        if !flags.running || flags.paused || flags.restarting || flags.dead {
            return Err(Error::Unavailable);
        }
        if DockerEnvironmentSource::generation(&flags.started_at, &state.image).as_ref()
            != Ok(&self.target.generation)
        {
            return Err(Error::Stale);
        }
        Ok(())
    }

    fn post(&self, path: &str, args: &Value) -> Result<RequestBuilder> {
        let body = serde_json::to_vec(args).map_err(|_| Error::Io)?;
        Ok(self
            .client
            .post(self.url(path))
            .header(header::CONTENT_TYPE, "application/json")
            .body(body))
    }

    async fn create(&self, command: &Command, dispatch: Dispatch<'_>) -> Result<Exec> {
        let argv = std::iter::once(&command.executable)
            .chain(&command.argv)
            .collect::<Vec<_>>();
        let request = self.post(
            &format!("/containers/{}/exec", self.target.target),
            &json!({
                "Privileged":false, "Tty":false, "AttachStdout":true, "AttachStderr":true,
                "AttachStdin":command.stdin.is_some(), "Cmd":argv, "WorkingDir":command.cwd,
            }),
        )?;
        dispatch.check()?;
        let response = request.send().await.map_err(|_| Error::Io)?;
        if response.status() != StatusCode::CREATED {
            return Err(remote_posix::http_error(response.status()));
        }
        let exec: Exec = remote_posix::json(response).await?;
        if !full_id(&exec.id) {
            return Err(Error::Io);
        }
        Ok(exec)
    }

    async fn start(
        &self,
        id: &str,
        input: Option<Vec<u8>>,
        output: &mut Capture,
        unknown: Error,
        dispatch: Dispatch<'_>,
    ) -> Result<i32> {
        let request = self
            .post(
                &format!("/exec/{id}/start"),
                &json!({"Detach":false,"Tty":false}),
            )?
            .header(header::CONNECTION, "Upgrade")
            .header(header::UPGRADE, "tcp");
        dispatch.check()?;
        let response = request.send().await.map_err(|_| unknown.clone())?;
        if response.status() != StatusCode::SWITCHING_PROTOCOLS {
            return Err(match response.status() {
                StatusCode::UNAUTHORIZED
                | StatusCode::FORBIDDEN
                | StatusCode::NOT_FOUND
                | StatusCode::CONFLICT => remote_posix::http_error(response.status()),
                _ => unknown,
            });
        }
        let socket = response.upgrade().await.map_err(|_| unknown.clone())?;
        let (mut reader, mut writer) = tokio::io::split(socket);
        let send = async {
            if let Some(input) = input {
                let mut remaining = input.as_slice();
                while !remaining.is_empty() {
                    let n = poll_fn(|cx| {
                        if let Err(error) = dispatch.check() {
                            return Poll::Ready(Err(error));
                        }
                        Pin::new(&mut writer)
                            .poll_write(cx, remaining)
                            .map(|result| result.ok().filter(|&n| n != 0).ok_or(Error::Io))
                    })
                    .await?;
                    remaining = &remaining[n..];
                }
                poll_fn(|cx| {
                    if let Err(error) = dispatch.check() {
                        return Poll::Ready(Err(error));
                    }
                    Pin::new(&mut writer)
                        .poll_shutdown(cx)
                        .map_err(|_| Error::Io)
                })
                .await?;
            }
            Ok(())
        };
        tokio::try_join!(send, multiplex(&mut reader, output)).map_err(|_| unknown.clone())?;
        let path = format!("/exec/{id}/json");
        let code = loop {
            let exec: ExecState = self.inspect(&path).await.map_err(|_| unknown.clone())?;
            if exec.container_id != self.target.target {
                return Err(unknown);
            }
            if !exec.running {
                break exec.exit_code.ok_or_else(|| unknown.clone())?;
            }
            // A command can close both streams before exiting. Only repeat the status query.
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        };
        self.verify().await.map_err(|_| unknown)?;
        Ok(code)
    }
}

impl Backend for Docker {
    async fn run(
        &self,
        command: Command,
        output: &mut Capture,
        effectful: bool,
        dispatch: Dispatch<'_>,
    ) -> Result<i32> {
        let unknown = remote_posix::uncertain(effectful);
        remote_posix::bounded(dispatch.cancel, Error::Cancelled, Error::Io, self.verify()).await?;
        let exec = remote_posix::bounded(
            dispatch.cancel,
            unknown.clone(),
            unknown.clone(),
            self.create(&command, dispatch),
        )
        .await
        .map_err(|error| {
            if error == Error::Io {
                unknown.clone()
            } else {
                error
            }
        })?;
        // Creating an exec instance does not run the command. Fence the start separately.
        remote_posix::bounded(dispatch.cancel, Error::Cancelled, Error::Io, self.verify()).await?;
        remote_posix::bounded(
            dispatch.cancel,
            unknown.clone(),
            unknown.clone(),
            self.start(&exec.id, command.stdin, output, unknown, dispatch),
        )
        .await
    }
}

async fn multiplex(reader: &mut (impl AsyncRead + Unpin), output: &mut Capture) -> Result<()> {
    let mut header = [0; 8];
    let mut scratch = vec![0; 8192];
    while reader.read(&mut header[..1]).await.map_err(|_| Error::Io)? != 0 {
        reader
            .read_exact(&mut header[1..])
            .await
            .map_err(|_| Error::Io)?;
        let stdout = match header[..4] {
            [1, 0, 0, 0] => true,
            [2, 0, 0, 0] => false,
            _ => return Err(Error::Io),
        };
        let mut count = u32::from_be_bytes(header[4..].try_into().expect("fixed header")) as usize;
        if count > MAX_FRAME {
            return Err(Error::Limit);
        }
        while count > 0 {
            let n = count.min(scratch.len());
            reader
                .read_exact(&mut scratch[..n])
                .await
                .map_err(|_| Error::Io)?;
            output.push(stdout, &scratch[..n])?;
            count -= n;
        }
    }
    Ok(())
}
