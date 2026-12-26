//! Fixed-target access to an existing E2B sandbox through the control plane and guest RPC.

use std::path::PathBuf;

use base64::{Engine as _, engine::general_purpose::STANDARD};
use bytes::Bytes;
use owlagent_core::BoxFuture;
use owlagent_model::CancellationToken;
use reqwest::{
    Client, RequestBuilder, Response, StatusCode, Url,
    header::{self, HeaderValue},
};
use serde::Deserialize;
use serde_json::{Value, json};

use super::{
    EnvironmentBinding, EnvironmentConnector, EnvironmentDescriptor, EnvironmentError as Error,
    EnvironmentExecution, EnvironmentSource, Result, TargetEvidence,
    direct_local::NativeShell,
    remote_posix::{self, Backend, Capture, Command, Config, Dispatch, Execution, MAX_FRAME},
};
use crate::checkpoint::PortableState;

const CONNECT: &str = "application/connect+json";
const KEY: &str = "x-api-key";
const TOKEN: &str = "x-access-token";

/// Explicit trusted origins and private connection credentials for the authorized E2B project.
#[derive(Clone)]
pub struct E2bEndpoint {
    control: Url,
    data: Url,
    key: HeaderValue,
    fixed_token: Option<HeaderValue>,
    default_domain: Option<String>,
}

impl E2bEndpoint {
    /// Origins are fixed independently of URLs or domains supplied by a response.
    ///
    /// # Errors
    /// Rejects invalid origins and malformed credential headers.
    pub fn new(
        control_origin: &str,
        data_origin: &str,
        api_key: &str,
        envd_access_token: Option<&str>,
    ) -> Result<Self> {
        Ok(Self {
            control: remote_posix::origin(control_origin)?,
            data: remote_posix::origin(data_origin)?,
            key: secret(api_key)?,
            fixed_token: envd_access_token.map(secret).transpose()?,
            default_domain: None,
        })
    }

    /// Binds the trusted control origin's default sandbox domain for snapshots that omit `domain`.
    /// An explicit domain in the snapshot still has to match the target namespace.
    ///
    /// # Errors
    /// Rejects an invalid domain name.
    pub fn with_default_domain(mut self, domain_name: &str) -> Result<Self> {
        if !domain(domain_name) {
            return Err(Error::InvalidCatalog);
        }
        self.default_domain = Some(domain_name.to_owned());
        Ok(self)
    }
}

fn secret(value: &str) -> Result<HeaderValue> {
    if value.is_empty() || !value.bytes().all(|b| b.is_ascii_graphic()) {
        return Err(Error::Denied);
    }
    let mut value = HeaderValue::from_str(value).map_err(|_| Error::Denied)?;
    value.set_sensitive(true);
    Ok(value)
}

/// Inert, stateless binding to one E2B sandbox with auto-resume disabled.
#[derive(Clone)]
pub struct E2bEnvironmentSource {
    config: Config,
    endpoint: E2bEndpoint,
}

impl std::fmt::Debug for E2bEnvironmentSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("E2bEnvironmentSource")
            .finish_non_exhaustive()
    }
}

impl E2bEnvironmentSource {
    /// Binds the expected sandbox domain and complete sandbox ID. Compute `target.generation`
    /// with [`Self::generation`] from the Host's authorized sandbox evidence.
    ///
    /// # Errors
    /// Rejects invalid target evidence, paths, and shell configuration.
    pub fn new(
        target: TargetEvidence,
        root: &str,
        cwd: &str,
        shell: Option<NativeShell>,
        file_helper: Option<PathBuf>,
        endpoint: E2bEndpoint,
    ) -> Result<Self> {
        if !domain(&target.namespace) || !sandbox_id(&target.target) {
            return Err(Error::InvalidCatalog);
        }
        let (started, template) = target
            .generation
            .split_once('/')
            .ok_or(Error::InvalidCatalog)?;
        if Self::generation(started, template)? != target.generation {
            return Err(Error::InvalidCatalog);
        }
        Ok(Self {
            config: Config::new(target, root, cwd, shell, file_helper)?,
            endpoint,
        })
    }

    /// Produces target generation evidence from sandbox `startedAt` and `templateID`.
    ///
    /// # Errors
    /// Rejects invalid timestamps or template IDs.
    pub fn generation(started_at: &str, template_id: &str) -> Result<String> {
        remote_posix::generation(started_at, template_id)
    }
}

fn domain(value: &str) -> bool {
    value.len() <= 253
        && value.split('.').all(|label| {
            !label.is_empty()
                && label.len() <= 63
                && !label.starts_with('-')
                && !label.ends_with('-')
                && label
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-')
        })
}

fn sandbox_id(value: &str) -> bool {
    (10..=128).contains(&value.len())
        && value.as_bytes()[0].is_ascii_alphanumeric()
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-')
}

impl EnvironmentSource for E2bEnvironmentSource {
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

impl EnvironmentConnector for E2bEnvironmentSource {
    fn open(
        self: Box<Self>,
        cancel: CancellationToken,
    ) -> BoxFuture<'static, Result<Box<dyn EnvironmentExecution>>> {
        Box::pin(async move {
            if cancel.is_cancelled() {
                return Err(Error::Cancelled);
            }
            let backend = E2b {
                client: remote_posix::client()
                    .build()
                    .map_err(|_| Error::Unavailable)?,
                endpoint: self.endpoint,
                target: self.config.descriptor.target.clone(),
            };
            Execution::open(self.config, backend, cancel).await
        })
    }
}

struct E2b {
    client: Client,
    endpoint: E2bEndpoint,
    target: TargetEvidence,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Sandbox {
    #[serde(rename = "sandboxID")]
    id: String,
    domain: Option<String>,
    #[serde(rename = "templateID")]
    template: String,
    started_at: String,
    state: String,
    lifecycle: Option<Lifecycle>,
    envd_access_token: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Lifecycle {
    auto_resume: Option<bool>,
}

impl E2b {
    async fn verify(&self) -> Result<HeaderValue> {
        let mut url = self.endpoint.control.clone();
        url.set_path(&format!("/sandboxes/{}", self.target.target));
        let response = self
            .client
            .get(url)
            .header(KEY, self.endpoint.key.clone())
            .send()
            .await
            .map_err(|_| Error::Io)?;
        if response.status() != StatusCode::OK {
            return Err(remote_posix::http_error(response.status()));
        }
        let observed: Sandbox = remote_posix::json(response).await?;
        if observed.id != self.target.target {
            return Err(Error::Stale);
        }
        if observed.state != "running"
            || observed.lifecycle.and_then(|l| l.auto_resume) != Some(false)
        {
            return Err(Error::Unavailable);
        }
        if !observed
            .domain
            .as_deref()
            .or(self.endpoint.default_domain.as_deref())
            .is_some_and(|domain| domain.eq_ignore_ascii_case(&self.target.namespace))
            || E2bEnvironmentSource::generation(&observed.started_at, &observed.template).as_ref()
                != Ok(&self.target.generation)
        {
            return Err(Error::Stale);
        }
        let token = secret(observed.envd_access_token.as_deref().ok_or(Error::Denied)?)?;
        if self
            .endpoint
            .fixed_token
            .as_ref()
            .is_some_and(|expected| expected != token)
        {
            return Err(Error::Denied);
        }
        Ok(token)
    }

    fn request(
        &self,
        method: &str,
        content: &'static str,
        token: HeaderValue,
        body: Vec<u8>,
    ) -> RequestBuilder {
        let mut url = self.endpoint.data.clone();
        url.set_path(&format!("/process.Process/{method}"));
        self.client
            .post(url)
            .header(header::CONTENT_TYPE, content)
            .header("connect-protocol-version", "1")
            .header(TOKEN, token)
            .header("e2b-sandbox-id", &self.target.target)
            .header("e2b-sandbox-port", "49983")
            .body(body)
    }

    async fn input(
        &self,
        tag: &str,
        token: &HeaderValue,
        input: Vec<u8>,
        dispatch: Dispatch<'_>,
    ) -> Result<()> {
        let current = self.verify().await?;
        if current != token {
            return Err(Error::Denied);
        }
        let payload = serde_json::to_vec(
            &json!({"process":{"tag":tag}, "input":{"stdin":STANDARD.encode(input)}}),
        )
        .map_err(|_| Error::Io)?;
        let request = self.request("SendInput", "application/json", current, payload);
        dispatch.check()?;
        let response = request.send().await.map_err(|_| Error::Io)?;
        if response.status() != StatusCode::OK {
            return Err(remote_posix::http_error(response.status()));
        }
        // The one-shot file protocol reads exact lengths and does not wait for stdin EOF.
        let _: serde_json::Map<String, Value> = remote_posix::json(response).await?;
        Ok(())
    }

    async fn start(
        &self,
        token: HeaderValue,
        body: Vec<u8>,
        input: Option<(String, Vec<u8>)>,
        output: &mut Capture,
        unknown: Error,
        dispatch: Dispatch<'_>,
    ) -> Result<i32> {
        let mut request = self.request("Start", CONNECT, token.clone(), body);
        if input.is_some() {
            request = request.header(
                "connect-timeout-ms",
                remote_posix::IO_TIMEOUT.as_millis().to_string(),
            );
        }
        dispatch.check()?;
        let response = request.send().await.map_err(|_| unknown.clone())?;
        if response.status() != StatusCode::OK {
            return Err(match response.status() {
                StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN | StatusCode::NOT_FOUND => {
                    remote_posix::http_error(response.status())
                }
                _ => unknown,
            });
        }
        if !response
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .is_some_and(|value| {
                value
                    .split(';')
                    .next()
                    .is_some_and(|mime| mime.trim().eq_ignore_ascii_case(CONNECT))
            })
        {
            return Err(unknown);
        }
        let mut stream = Connect {
            response,
            pending: Bytes::new(),
        };
        let mut started = false;
        let mut exit = None;
        let mut input = input;
        loop {
            let (flag, payload) = stream.frame().await.map_err(|_| unknown.clone())?;
            if flag == 2 {
                let end: EndStream =
                    serde_json::from_slice(&payload).map_err(|_| unknown.clone())?;
                if let Some(error) = end.error {
                    if !started
                        && matches!(error.code.as_str(), "unauthenticated" | "permission_denied")
                    {
                        return Err(Error::Denied);
                    }
                    return Err(unknown);
                }
                let code = exit.ok_or_else(|| unknown.clone())?;
                if stream.has_data().await.map_err(|_| unknown.clone())? {
                    return Err(unknown);
                }
                self.verify().await.map_err(|_| unknown)?;
                return Ok(code);
            }
            let message: EventEnvelope =
                serde_json::from_slice(&payload).map_err(|_| unknown.clone())?;
            match message.event {
                Event::Start { pid } if !started && pid != 0 => {
                    started = true;
                    if let Some((tag, input)) = input.take() {
                        self.input(&tag, &token, input, dispatch)
                            .await
                            .map_err(|_| unknown.clone())?;
                    }
                }
                Event::Data(value) if started && exit.is_none() => {
                    let (stdout, value) = match value {
                        Data::Stdout(data) => (true, data),
                        Data::Stderr(data) => (false, data),
                    };
                    let bytes = STANDARD.decode(value).map_err(|_| unknown.clone())?;
                    output.push(stdout, &bytes).map_err(|_| unknown.clone())?;
                }
                Event::Keepalive {} => (),
                // The guest includes a diagnostic even for ordinary nonzero exits.
                Event::End {
                    exit_code,
                    exited: true,
                } if started && exit.is_none() => {
                    exit = Some(exit_code);
                }
                _ => return Err(unknown),
            }
        }
    }
}

impl Backend for E2b {
    async fn run(
        &self,
        command: Command,
        output: &mut Capture,
        effectful: bool,
        dispatch: Dispatch<'_>,
    ) -> Result<i32> {
        let tag = command
            .stdin
            .as_ref()
            .map(|_| format!("owlagent-{}", uuid::Uuid::new_v4()));
        let mut message = json!({"process":{"cmd":command.executable,"args":command.argv,"cwd":command.cwd}, "stdin":tag.is_some()});
        if let Some(tag) = &tag {
            message["tag"] = json!(tag);
        }
        let body = envelope(&message)?;
        let token =
            remote_posix::bounded(dispatch.cancel, Error::Cancelled, Error::Io, self.verify())
                .await?;
        let unknown = remote_posix::uncertain(effectful);
        remote_posix::bounded(
            dispatch.cancel,
            unknown.clone(),
            unknown.clone(),
            self.start(
                token,
                body,
                tag.zip(command.stdin),
                output,
                unknown,
                dispatch,
            ),
        )
        .await
    }
}

fn envelope(value: &Value) -> Result<Vec<u8>> {
    let payload = serde_json::to_vec(value).map_err(|_| Error::Io)?;
    if payload.len() > MAX_FRAME {
        return Err(Error::Limit);
    }
    let length = u32::try_from(payload.len()).map_err(|_| Error::Limit)?;
    let mut frame = Vec::with_capacity(5 + payload.len());
    frame.push(0);
    frame.extend_from_slice(&length.to_be_bytes());
    frame.extend_from_slice(&payload);
    Ok(frame)
}

struct Connect {
    response: Response,
    pending: Bytes,
}

impl Connect {
    async fn has_data(&mut self) -> Result<bool> {
        while self.pending.is_empty() {
            let Some(chunk) = self.response.chunk().await.map_err(|_| Error::Io)? else {
                return Ok(false);
            };
            self.pending = chunk;
        }
        Ok(true)
    }

    async fn read(&mut self, mut dest: &mut [u8]) -> Result<()> {
        while !dest.is_empty() {
            if !self.has_data().await? {
                return Err(Error::Io);
            }
            let n = dest.len().min(self.pending.len());
            let (left, right) = dest.split_at_mut(n);
            left.copy_from_slice(&self.pending.split_to(n));
            dest = right;
        }
        Ok(())
    }

    async fn frame(&mut self) -> Result<(u8, Vec<u8>)> {
        let mut prefix = [0; 5];
        self.read(&mut prefix).await?;
        let len = u32::from_be_bytes(prefix[1..].try_into().expect("fixed header")) as usize;
        if !matches!(prefix[0], 0 | 2) || len > MAX_FRAME {
            return Err(Error::Io);
        }
        let mut payload = vec![0; len];
        self.read(&mut payload).await?;
        Ok((prefix[0], payload))
    }
}

#[derive(Deserialize)]
struct EventEnvelope {
    event: Event,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
enum Event {
    Start {
        pid: u32,
    },
    Data(Data),
    Keepalive {},
    End {
        #[serde(default, rename = "exitCode")]
        exit_code: i32,
        #[serde(default)]
        exited: bool,
    },
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
enum Data {
    Stdout(String),
    Stderr(String),
}

#[derive(Deserialize)]
struct EndStream {
    error: Option<ConnectError>,
}

#[derive(Deserialize)]
struct ConnectError {
    code: String,
}
