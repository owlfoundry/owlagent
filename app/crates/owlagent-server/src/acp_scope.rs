//! Host-local scope validation shared by the daemon and the ACP frontend.
use crate::http::{fail, require};
use anyhow::{Context, Result, ensure};
use axum::http::StatusCode as Code;
use owlagent::harness::subagents::acp::Limits;
use std::{collections::HashSet, path::Path};

pub const CHAIN: &str = "OWLAGENT_ACP_CHAIN";
const MAX_DEPTH: usize = 16;

/// Stable same-host identity across daemon restarts and path aliases.
///
/// # Errors
/// Returns path normalization errors.
pub fn root_id(root: &Path) -> Result<String> {
    let path = crate::upgrade::normalize_path(root)?;
    Ok(crate::checkpoint::hash(path.as_os_str().as_encoded_bytes()))
}

/// Read this process's inherited daemon ancestry.
///
/// # Errors
/// Returns an error for a malformed or oversized ancestry.
pub fn connection_chain() -> Result<Vec<String>> {
    match std::env::var(CHAIN) {
        Ok(value) => {
            ensure!(value.len() <= 2048, "invalid ACP daemon chain");
            let ancestry: Vec<String> =
                serde_json::from_str(&value).context("invalid ACP daemon chain")?;
            ensure!(valid_chain(&ancestry), "invalid ACP daemon chain");
            Ok(ancestry)
        }
        Err(std::env::VarError::NotPresent) => Ok(vec![]),
        Err(error) => Err(error.into()),
    }
}

/// Reject an ancestral daemon before local spawn or before remote admission.
///
/// # Errors
/// Returns an error for a recursive, malformed or unidentifiable nested target.
pub fn check_recursion(root_id: Option<&str>) -> Result<()> {
    let chain = connection_chain()?;
    if !chain.is_empty() {
        let target = root_id.context("cannot resolve target daemon for nested ACP")?;
        ensure!(
            !chain.iter().any(|id| id == target),
            "recursive ACP daemon connection refused"
        );
    }
    Ok(())
}

fn valid_chain(chain: &[String]) -> bool {
    chain.len() < MAX_DEPTH
        && chain
            .iter()
            .all(|id| id.len() == 64 && id.bytes().all(|b| b.is_ascii_hexdigit()))
}

pub(crate) fn peer_limits() -> Limits {
    Limits {
        max_frame_bytes: 32 * 1024 * 1024,
        ..Limits::default()
    }
}

/// Read both the ACP steering extension and the OwlAgent compatibility field.
#[must_use]
pub fn steering_outcome(ack: &serde_json::Value) -> Option<&str> {
    ack.get("outcome").or_else(|| ack.get("status"))?.as_str()
}

pub(crate) fn peer_chain(root: &Path, incoming: &[String]) -> Result<String> {
    require(valid_chain(incoming), Code::UNPROCESSABLE_ENTITY)?;
    let mut chain = connection_chain()?;
    let id = root_id(root)?;
    require(!incoming.contains(&id), Code::UNPROCESSABLE_ENTITY)?;
    for ancestor in incoming {
        if !chain.contains(ancestor) {
            chain.push(ancestor.clone());
        }
    }
    if !chain.contains(&id) {
        chain.push(id);
    }
    require(valid_chain(&chain), Code::UNPROCESSABLE_ENTITY)?;
    Ok(serde_json::to_string(&chain)?)
}

/// Workspace roots explicitly retained by the Thread or supplied by its local Project.
#[must_use]
pub fn saved_roots<'a>(
    thread: &'a owlagent_protocol::Thread,
    projects: &'a [owlagent_protocol::Project],
) -> &'a [String] {
    if !thread.config.workspace_roots.is_empty() {
        return &thread.config.workspace_roots;
    }
    projects
        .iter()
        .find(|project| Some(&project.project_id) == thread.project_id.as_ref())
        .map_or(&[], |project| project.roots.as_slice())
}

pub(crate) fn workspace(roots: Vec<String>) -> Result<Vec<String>> {
    require((1..=65).contains(&roots.len()), Code::UNPROCESSABLE_ENTITY)?;
    let mut seen = HashSet::new();
    let mut paths = Vec::new();
    for root in roots {
        let path = Path::new(&root);
        require(
            path.is_absolute() && path.is_dir(),
            Code::UNPROCESSABLE_ENTITY,
        )?;
        let canonical = path
            .canonicalize()
            .map_err(|_| fail(Code::UNPROCESSABLE_ENTITY))?;
        if seen.insert(canonical.clone()) {
            paths.push(
                canonical
                    .into_os_string()
                    .into_string()
                    .map_err(|_| fail(Code::UNPROCESSABLE_ENTITY))?,
            );
        }
    }
    Ok(paths)
}

pub(crate) fn environment(external: bool, profile: &str) -> Result<()> {
    require(
        profile == "local" || (!external && profile == "default"),
        Code::UNPROCESSABLE_ENTITY,
    )
}

/// ACP setup fields the SDK client does not yet expose. Transform only those
/// requests; the SDK still owns versioning, callbacks, turn framing and settlement.
#[derive(Clone, Default, PartialEq, Eq)]
pub(crate) struct PeerScope {
    pub workspace: bool,
    pub ancestry: Vec<String>,
    pub directories: Vec<String>,
    pub system: Option<String>,
}

impl PeerScope {
    pub fn connect(
        &self,
        binding: owlagent::harness::subagents::acp::StdioBinding,
        fork: Option<crate::acp_side_fork::ForkSetup>,
    ) -> Result<owlagent::harness::subagents::acp::Client> {
        use owlagent::harness::subagents::acp::Client;
        use std::process::Stdio;
        let mut command = tokio::process::Command::new(binding.executable);
        command
            .args(binding.arguments)
            .env_clear()
            .envs(binding.environment)
            .current_dir(binding.working_directory)
            .kill_on_drop(true)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null());
        #[cfg(unix)]
        command.process_group(0);
        let mut child = command.spawn()?;
        let stdio = tokio::io::join(
            child.stdout.take().context("peer stdout")?,
            child.stdin.take().context("peer stdin")?,
        );
        let (client, relay) = tokio::io::duplex(64 * 1024);
        let limits = peer_limits();
        let max_frame = limits.max_frame_bytes;
        let scope = self.clone();
        tokio::spawn(async move {
            let _ = scope.relay(relay, stdio, max_frame, fork).await;
            #[cfg(unix)]
            if let Some(group) = child.id().and_then(|id| i32::try_from(id).ok()) {
                let _ = nix::sys::signal::killpg(
                    nix::unistd::Pid::from_raw(group),
                    nix::sys::signal::Signal::SIGKILL,
                );
            }
            let _ = child.kill().await;
        });
        Ok(Client::connected(client, limits))
    }

    async fn relay<A, B>(
        self,
        sdk: A,
        peer: B,
        max_frame: usize,
        mut fork: Option<crate::acp_side_fork::ForkSetup>,
    ) -> Result<()>
    where
        A: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
        B: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
    {
        use futures_util::{SinkExt, StreamExt};
        use serde_json::{Value, json};
        use tokio_util::codec::{Framed, LinesCodec};
        let mut sdk = Framed::new(sdk, LinesCodec::new_with_max_length(max_frame));
        let mut peer = Framed::new(peer, LinesCodec::new_with_max_length(max_frame));
        let mut initialize = None;
        let mut append = self.system;
        let mut supports_append = false;
        let mut supports_roots = false;
        let mut supports_fork = false;
        loop {
            tokio::select! {
                frame = sdk.next() => {
                    let Some(frame) = frame else { break };
                    let line = frame?;
                    let mut frame: Value = serde_json::from_str(&line)?;
                    let outgoing = match frame["method"].as_str() {
                        Some("initialize") => { initialize = frame.get("id").cloned(); line }
                        Some("session/new" | "session/load" | "session/resume" | "session/fork") => {
                            if let Some(fork) = &mut fork { fork.outgoing(&mut frame, supports_fork).await?; }
                            ensure!(supports_roots || self.directories.is_empty(), "ACP peer does not support additional workspace roots");
                            if supports_roots {
                                frame["params"]["additionalDirectories"] = json!(self.directories);
                            }
                            if let Some(text) = append.take() {
                                ensure!(supports_append, "ACP peer does not support system prompt append");
                                frame["params"]["systemPrompt"] = json!({"mode":"append", "content":[{"type":"text", "text":text}]});
                            }
                            frame.to_string()
                        }
                        _ => line,
                    };
                    ensure!(outgoing.len() <= max_frame, "ACP setup exceeds frame limit");
                    peer.send(outgoing).await?;
                }
                frame = peer.next() => {
                    let Some(frame) = frame else { break };
                    let line = frame?;
                    if let Some(id) = &initialize {
                        let frame: Value = serde_json::from_str(&line)?;
                        if frame.get("id") == Some(id) && frame.get("method").is_none() {
                            initialize = None;
                            let caps = &frame["result"]["agentCapabilities"]["sessionCapabilities"];
                            supports_fork = caps["fork"].is_object();
                            supports_roots = caps["additionalDirectories"].is_object();
                            supports_append = caps["systemPrompt"].is_object();
                        }
                    }
                    if let Some(fork) = &mut fork { fork.incoming(&serde_json::from_str(&line)?)?; }
                    sdk.send(line).await?;
                }
            }
        }
        Ok(())
    }
}

#[test]
fn peer_ancestry_rejects_the_current_daemon_before_launch() {
    let root = tempfile::tempdir().unwrap();
    let own = root_id(root.path()).unwrap();
    assert!(peer_chain(root.path(), std::slice::from_ref(&own)).is_err());
    let ancestor = "a".repeat(64);
    let chain: Vec<String> =
        serde_json::from_str(&peer_chain(root.path(), std::slice::from_ref(&ancestor)).unwrap())
            .unwrap();
    assert_eq!(chain[chain.len() - 2..], [ancestor, own]);
    assert_eq!(peer_limits().max_frame_bytes, 32 * 1024 * 1024);
}
