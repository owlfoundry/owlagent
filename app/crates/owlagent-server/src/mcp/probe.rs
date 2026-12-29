//! Only protocol discovery and catalog inspection. The SDK owns all tool calls.
use super::{McpServerConfig, explicit_version};
use anyhow::{Context, Result, ensure};
use hyper_util::client::proxy::matcher::Matcher;
use owlagent::{
    core::PrivateNetworkAccess,
    harness::mcp::{HttpBinding, McpTransport, PROTOCOL_VERSION},
    model::adapters::{GuardedResolver, check_literal},
};
use serde_json::{Value, json};
use std::{sync::Arc, time::Duration};
use url::Url;

const LIMIT: usize = 1024 * 1024;
const LEGACY: [&str; 3] = ["2025-11-25", "2025-06-18", "2025-03-26"];

#[derive(Clone)]
pub struct Discovered {
    pub version: &'static str,
    pub tools: Vec<String>,
    pub skills: bool,
    pub tasks: bool,
}

pub async fn negotiate(
    config: &McpServerConfig,
    binding: &McpTransport,
    access: PrivateNetworkAccess,
    catalog: bool,
) -> Result<Discovered> {
    let probes = explicit_version(config.protocol).map_or_else(
        || std::iter::once(PROTOCOL_VERSION).chain(LEGACY).collect(),
        |version| vec![version],
    );
    for version in probes {
        let mut channel = Channel::open(binding, access)?;
        let discovered = tokio::time::timeout(
            Duration::from_secs(config.init_timeout_secs.unwrap_or(15).clamp(1, 120)),
            discover(&mut channel, version, catalog),
        )
        .await;
        channel.close().await?;
        if let Some(result) = discovered.context("MCP discovery timed out")?? {
            return Ok(result);
        }
    }
    anyhow::bail!("No configured MCP protocol accepted")
}

async fn discover(
    channel: &mut Channel<'_>,
    version: &'static str,
    catalog: bool,
) -> Result<Option<Discovered>> {
    let current = version == PROTOCOL_VERSION;
    let client = json!({"name":"OwlAgent","version":env!("CARGO_PKG_VERSION")});
    let metadata = json!({"_meta":{
        "io.modelcontextprotocol/protocolVersion": version,
        "io.modelcontextprotocol/clientInfo":client,
        "io.modelcontextprotocol/clientCapabilities":{},
    }});
    let (method, params) = if current {
        ("server/discover", metadata.clone())
    } else {
        (
            "initialize",
            json!({"protocolVersion":version,"clientInfo":client,"capabilities":{}}),
        )
    };
    let result = channel.rpc(version, method, params, Some(1)).await?;
    if matches!(result["error"]["code"].as_i64(), Some(-32601 | -32602)) {
        return Ok(None);
    }
    let caps = &result["result"]["capabilities"];
    ensure!(caps.is_object(), "Invalid MCP discovery response");
    if current {
        let versions = result["result"]["supportedVersions"]
            .as_array()
            .context("Missing MCP supported versions")?;
        if !versions.iter().any(|v| v == version) {
            return Ok(None);
        }
        ensure!(
            result["result"]["resultType"] == "complete"
                && result["result"]["ttlMs"].is_u64()
                && matches!(
                    result["result"]["cacheScope"].as_str(),
                    Some("private" | "public")
                ),
            "Invalid MCP discovery result"
        );
    } else {
        let returned = result["result"]["protocolVersion"]
            .as_str()
            .context("Missing MCP initialize version")?;
        if returned != version {
            return Ok(None);
        }
        channel
            .rpc(version, "notifications/initialized", json!({}), None)
            .await?;
    }
    let has_tools = caps["tools"].is_object();
    let mut tools = Vec::new();
    if catalog && has_tools {
        let result = channel
            .rpc(
                version,
                "tools/list",
                if current { metadata } else { json!({}) },
                Some(2),
            )
            .await?;
        let entries = result["result"]["tools"]
            .as_array()
            .context("Invalid MCP tool catalog")?;
        tools.extend(entries.iter().take(128).filter_map(|v| {
            v["name"]
                .as_str()
                .filter(|name| name.len() <= 256)
                .map(str::to_owned)
        }));
    }
    Ok(Some(Discovered {
        version,
        tools,
        skills: current
            && caps["resources"].is_object()
            && caps["extensions"]["io.modelcontextprotocol/skills"].is_object(),
        tasks: current
            && has_tools
            && caps["extensions"]["io.modelcontextprotocol/tasks"].is_object(),
    }))
}

enum Channel<'a> {
    Http(Http<'a>),
    #[cfg(unix)]
    Pipe(Pipe),
}

impl<'a> Channel<'a> {
    fn open(binding: &'a McpTransport, access: PrivateNetworkAccess) -> Result<Self> {
        match binding {
            McpTransport::Http(binding) => Ok(Self::Http(Http::open(binding, access)?)),
            #[cfg(unix)]
            McpTransport::Stdio(binding) => Ok(Self::Pipe(Pipe::open(binding)?)),
            #[cfg(not(unix))]
            McpTransport::Stdio(_) => {
                anyhow::bail!("SDK MCP stdio is unavailable on this platform")
            }
        }
    }

    async fn rpc(
        &mut self,
        version: &str,
        method: &str,
        params: Value,
        id: Option<u32>,
    ) -> Result<Value> {
        let mut body = json!({"jsonrpc":"2.0", "method":method, "params":params});
        if let Some(id) = id {
            body["id"] = json!(id);
        }
        let frame = match self {
            Self::Http(http) => http.rpc(version, method, &body, id).await?,
            #[cfg(unix)]
            Self::Pipe(pipe) => pipe.rpc(&body, id).await?,
        };
        if let Some(id) = id {
            ensure!(
                frame["id"] == id
                    && frame["jsonrpc"] == "2.0"
                    && frame.get("method").is_none()
                    && (frame["result"].is_object() ^ frame["error"].is_object()),
                "Invalid MCP probe response"
            );
        }
        Ok(frame)
    }

    async fn close(&mut self) -> Result<()> {
        match self {
            Self::Http(http) => http.close().await,
            #[cfg(unix)]
            Self::Pipe(pipe) => pipe.close().await?,
        }
        Ok(())
    }
}

struct Http<'a> {
    binding: &'a HttpBinding,
    client: reqwest::Client,
    endpoint: Url,
    session: Option<reqwest::header::HeaderValue>,
    version: Option<String>,
}

impl<'a> Http<'a> {
    fn open(binding: &'a HttpBinding, access: PrivateNetworkAccess) -> Result<Self> {
        let endpoint = Url::parse(&binding.endpoint)?;
        let proxies = &binding.proxies;
        let matcher = Matcher::builder()
            .http(proxies.http.as_ref().map_or("", Url::as_str))
            .https(proxies.https.as_ref().map_or("", Url::as_str))
            .all(proxies.all.as_ref().map_or("", Url::as_str))
            .no(proxies.no_proxy.as_deref().unwrap_or(""))
            .build();
        let proxy = if matcher.intercept(&endpoint.as_str().parse()?).is_some() {
            (if endpoint.scheme() == "https" {
                &proxies.https
            } else {
                &proxies.http
            })
            .as_ref()
            .or(proxies.all.as_ref())
        } else {
            None
        };
        let selected = proxy.into_iter().collect::<Vec<_>>();
        ensure!(
            (binding.allow_hop)(&endpoint, None, &selected, proxy.is_none()),
            "MCP probe destination denied"
        );
        check_literal(
            &endpoint,
            if proxy.is_some() {
                PrivateNetworkAccess::AllowLocal
            } else {
                access
            },
        )?;
        let mut client = reqwest::Client::builder()
            .no_proxy()
            .retry(reqwest::retry::never())
            .redirect(reqwest::redirect::Policy::none())
            .dns_resolver(Arc::new(GuardedResolver(access)));
        if let Some(proxy) = proxy {
            client = client.proxy(reqwest::Proxy::all(proxy.clone())?);
        }
        Ok(Self {
            binding,
            client: client.build()?,
            endpoint,
            session: None,
            version: None,
        })
    }

    async fn rpc(
        &mut self,
        version: &str,
        method: &str,
        body: &Value,
        id: Option<u32>,
    ) -> Result<Value> {
        let mut req = self
            .client
            .post(self.endpoint.clone())
            .headers(self.binding.headers.clone())
            .header("mcp-protocol-version", version)
            .header("mcp-method", method)
            .header("accept", "application/json, text/event-stream")
            .json(body);
        if let Some(session) = &self.session {
            req = req.header("mcp-session-id", session);
        }
        let response = req.send().await.context("MCP probe request failed")?;
        if response.status() == reqwest::StatusCode::UNAUTHORIZED
            || response.status() == reqwest::StatusCode::FORBIDDEN
            || response.status().is_redirection()
        {
            anyhow::bail!("MCP probe authorization or origin refused");
        }
        if method == "initialize"
            && let Some(session) = response.headers().get("mcp-session-id")
        {
            ensure!(
                !session.is_empty()
                    && session.len() <= 1024
                    && session.as_bytes().iter().all(u8::is_ascii_graphic),
                "Invalid MCP Session ID"
            );
            self.session = Some(session.clone());
            self.version = Some(version.into());
        }
        if let Some(id) = id {
            read_response(response, id).await
        } else {
            ensure!(response.status().is_success(), "MCP notification refused");
            Ok(Value::Null)
        }
    }

    async fn close(&self) {
        if let (Some(session), Some(version)) = (&self.session, &self.version) {
            let _ = self
                .client
                .delete(self.endpoint.clone())
                .headers(self.binding.headers.clone())
                .header("mcp-session-id", session)
                .header("mcp-protocol-version", version)
                .timeout(Duration::from_secs(1))
                .send()
                .await;
        }
    }
}

async fn read_response(mut response: reqwest::Response, id: u32) -> Result<Value> {
    let media = response
        .headers()
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.split(';').next())
        .unwrap_or_default()
        .trim();
    let events = media.eq_ignore_ascii_case("text/event-stream");
    ensure!(
        events || media.eq_ignore_ascii_case("application/json"),
        "Unsupported MCP probe response type"
    );
    let mut bytes = Vec::new();
    let mut event = Vec::new();
    let mut received = 0;
    while let Some(chunk) = response.chunk().await? {
        received += chunk.len();
        ensure!(received <= LIMIT, "MCP probe response is too large");
        bytes.extend_from_slice(&chunk);
        if events {
            let mut consumed = 0;
            while let Some(end) = bytes[consumed..].iter().position(|b| *b == b'\n') {
                let end = consumed + end;
                let line = &bytes[consumed..end];
                let line = line.strip_suffix(b"\r").unwrap_or(line);
                consumed = end + 1;
                if let Some(data) = line.strip_prefix(b"data:") {
                    event.extend_from_slice(data.strip_prefix(b" ").unwrap_or(data));
                    event.push(b'\n');
                } else if line.is_empty() && !event.is_empty() {
                    let frame: Value = serde_json::from_slice(&event)?;
                    if frame["id"] == id {
                        return Ok(frame);
                    }
                    event.clear();
                }
            }
            bytes.drain(..consumed);
        }
    }
    ensure!(!events, "MCP probe stream ended before response");
    Ok(serde_json::from_slice(&bytes)?)
}

#[cfg(unix)]
struct Pipe {
    child: tokio::process::Child,
    stdin: tokio::process::ChildStdin,
    stdout: tokio::io::BufReader<tokio::process::ChildStdout>,
    group: Option<nix::unistd::Pid>,
}

#[cfg(unix)]
impl Pipe {
    fn open(binding: &owlagent::harness::mcp::StdioBinding) -> Result<Self> {
        use std::process::Stdio;
        let mut launch = tokio::process::Command::new(&binding.executable);
        launch
            .args(&binding.arguments)
            .env_clear()
            .envs(&binding.environment)
            .kill_on_drop(true)
            .process_group(0)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null());
        if let Some(cwd) = &binding.working_directory {
            launch.current_dir(cwd);
        }
        let mut child = launch.spawn()?;
        let group = child
            .id()
            .and_then(|id| i32::try_from(id).ok())
            .map(nix::unistd::Pid::from_raw);
        let stdin = child.stdin.take().context("Missing MCP probe stdin")?;
        let stdout =
            tokio::io::BufReader::new(child.stdout.take().context("Missing MCP probe stdout")?);
        Ok(Self {
            child,
            stdin,
            stdout,
            group,
        })
    }

    async fn rpc(&mut self, body: &Value, id: Option<u32>) -> Result<Value> {
        use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt};
        let mut bytes = serde_json::to_vec(body)?;
        bytes.push(b'\n');
        self.stdin.write_all(&bytes).await?;
        self.stdin.flush().await?;
        if let Some(id) = id {
            loop {
                bytes.clear();
                let count = (&mut self.stdout)
                    .take(LIMIT as u64)
                    .read_until(b'\n', &mut bytes)
                    .await?;
                ensure!(
                    count > 0 && count < LIMIT && bytes.ends_with(b"\n"),
                    "MCP probe returned no bounded frame"
                );
                let frame: Value = serde_json::from_slice(&bytes)?;
                if frame["id"] == id {
                    return Ok(frame);
                }
                ensure!(
                    frame["id"].is_null() && frame["method"].is_string(),
                    "Unexpected MCP probe frame"
                );
            }
        }
        Ok(Value::Null)
    }

    async fn close(&mut self) -> Result<()> {
        self.kill_group();
        tokio::time::timeout(Duration::from_secs(2), self.child.wait()).await??;
        self.group = None;
        Ok(())
    }

    fn kill_group(&self) {
        if let Some(group) = self.group {
            let _ = nix::sys::signal::killpg(group, nix::sys::signal::Signal::SIGKILL);
        }
    }
}

#[cfg(unix)]
impl Drop for Pipe {
    fn drop(&mut self) {
        self.kill_group();
    }
}
