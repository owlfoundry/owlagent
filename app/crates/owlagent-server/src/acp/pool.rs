//! Per-Thread admission gates and asynchronous retirement of idle ACP peers.
use super::{
    Options,
    plan::{Plan, validate_peer_options},
};
use crate::{
    acp_bridge::HttpBridge,
    acp_scope::{PeerScope, peer_limits},
    http::Shared,
};
#[cfg(windows)]
use anyhow::Context;
use anyhow::{Result, ensure};
use owlagent::harness::{
    environment::EnvironmentSession,
    subagents::acp::{Association, Client, StdioBinding},
};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, Weak},
    time::Duration,
};
use tokio::{
    sync::{Mutex as AsyncMutex, OwnedMutexGuard},
    time::Instant,
};

const IDLE_TTL: Duration = Duration::from_mins(15);
const MAX_IDLE: usize = 16;
const MAX_RETIRING: usize = 32;
const MAX_CLOSE_ATTEMPTS: u8 = 3;

pub(super) struct Peer {
    pub(super) client: Client,
    pub(super) association: Option<Association>,
    pub(super) options: Options,
    pub(super) supports_compact: bool,
    pub(super) scope: PeerScope,
    pub(super) bridge: Option<HttpBridge>,
    pub(super) environment: Option<EnvironmentSession>,
    pub(super) file_memory: Option<std::sync::Arc<crate::acp_memory::Session>>,
    #[cfg(windows)]
    child: Option<tokio::process::Child>,
}

impl Peer {
    pub(super) fn spawn(binding: StdioBinding, scope: &PeerScope) -> Result<Self> {
        #[cfg(unix)]
        let client = Client::stdio(binding, peer_limits())?;
        #[cfg(windows)]
        let (client, child) = {
            use std::process::Stdio;
            let mut child = tokio::process::Command::new(binding.executable)
                .args(binding.arguments)
                .env_clear()
                .envs(binding.environment)
                .current_dir(binding.working_directory)
                .kill_on_drop(true)
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::null())
                .spawn()?;
            let stream = tokio::io::join(
                child.stdout.take().context("ACP stdout")?,
                child.stdin.take().context("ACP stdin")?,
            );
            (Client::connected(stream, peer_limits()), child)
        };
        #[cfg(not(any(windows, unix)))]
        let client = Client::stdio(binding, peer_limits())?;
        Ok(Self {
            client,
            association: None,
            options: Options::new(),
            supports_compact: false,
            scope: scope.clone(),
            bridge: None,
            environment: None,
            file_memory: None,
            #[cfg(windows)]
            child: Some(child),
        })
    }

    pub(super) async fn close_environment(&mut self) -> Result<()> {
        if let Some(session) = self.environment.take() {
            let errors = session.close(Instant::now() + peer_limits().cleanup).await;
            ensure!(
                errors.is_empty(),
                "ACP environment cleanup failed: {errors:?}"
            );
        }
        Ok(())
    }

    async fn close(&mut self) -> Result<()> {
        let result = self.client.close().await;
        #[cfg(windows)]
        if let Some(child) = &mut self.child
            && child.try_wait()?.is_none()
        {
            tokio::time::timeout(peer_limits().cleanup, child.kill()).await??;
        }
        let environment = self.close_environment().await;
        result?;
        environment
    }
}

struct Idle {
    generation: String,
    since: Instant,
    peer: Peer,
}

struct Retiring {
    peer: Peer,
    attempts: u8,
}

impl From<Peer> for Retiring {
    fn from(peer: Peer) -> Self {
        Self { peer, attempts: 0 }
    }
}

#[derive(Default)]
struct PoolState {
    idle: Vec<Idle>,
    retiring: Vec<Retiring>,
    closing: BTreeMap<String, usize>,
}

#[derive(Default)]
pub struct AcpSessionPool {
    access: Mutex<BTreeMap<String, Weak<AsyncMutex<()>>>>,
    state: Mutex<PoolState>,
}

impl Peer {
    fn thread(&self) -> Option<&str> {
        self.association.as_ref().map(|a| a.key.thread.as_str())
    }
}

// A tombstone must see a peer even after the pool hands it to an async close.
struct Closing<'a> {
    pool: &'a Mutex<PoolState>,
    thread: Option<String>,
}

impl Drop for Closing<'_> {
    fn drop(&mut self) {
        if let Some(thread) = &self.thread {
            let mut state = self.pool.lock().unwrap();
            let count = state.closing.get_mut(thread).expect("tracked ACP close");
            *count -= 1;
            if *count == 0 {
                state.closing.remove(thread);
            }
        }
    }
}

impl AcpSessionPool {
    pub async fn lock(&self, thread: &str) -> OwnedMutexGuard<()> {
        let gate = {
            let mut gates = self.access.lock().unwrap();
            if let Some(gate) = gates.get(thread).and_then(Weak::upgrade) {
                gate
            } else {
                gates.retain(|_, gate| gate.strong_count() != 0);
                let gate = Arc::new(AsyncMutex::new(()));
                gates.insert(thread.to_owned(), Arc::downgrade(&gate));
                gate
            }
        };
        gate.lock_owned().await
    }

    pub(super) async fn take(
        &self,
        association: Option<&Association>,
        generation: &str,
        scope: &PeerScope,
    ) -> Option<Peer> {
        let association = association?;
        let expired = {
            let mut state = self.state.lock().unwrap();
            let index = state
                .idle
                .iter()
                .position(|entry| entry.peer.thread() == Some(association.key.thread.as_str()))?;
            let entry = state.idle.remove(index);
            if entry.generation == generation
                && &entry.peer.scope == scope
                && entry.peer.association.as_ref() == Some(association)
                && entry.since.elapsed() < IDLE_TTL
            {
                return Some(entry.peer);
            }
            let closing = self.track(&mut state, entry.peer.thread());
            (entry.peer.into(), closing)
        };
        self.close(expired).await;
        None
    }

    pub(super) fn take_for_setup(
        &self,
        plan: &Plan,
        association: Option<&Association>,
        options: &Options,
    ) -> Result<Option<Peer>> {
        if association.is_none() {
            return Ok(None);
        }
        let mut state = self.state.lock().unwrap();
        let Some(index) = state.idle.iter().position(|entry| {
            entry.generation == plan.generation
                && entry.peer.scope == plan.scope
                && entry.peer.association.as_ref() == association
                && entry.since.elapsed() < IDLE_TTL
        }) else {
            return Ok(None);
        };
        validate_peer_options(state.idle[index].peer.client.config_options(), options)?;
        Ok(Some(state.idle.remove(index).peer))
    }

    pub(super) async fn put(&self, peer: Peer, generation: String) {
        let evicted = {
            let mut state = self.state.lock().unwrap();
            let evicted = (state.idle.len() >= MAX_IDLE).then(|| {
                let peer = state.idle.remove(0).peer;
                let closing = self.track(&mut state, peer.thread());
                (peer.into(), closing)
            });
            state.idle.push(Idle {
                generation,
                since: Instant::now(),
                peer,
            });
            evicted
        };
        if let Some(peer) = evicted {
            self.close(peer).await;
        }
    }

    fn track(&self, state: &mut PoolState, thread: Option<&str>) -> Closing<'_> {
        if let Some(thread) = thread {
            *state.closing.entry(thread.to_owned()).or_default() += 1;
        }
        Closing {
            pool: &self.state,
            thread: thread.map(str::to_owned),
        }
    }

    async fn close(&self, (mut item, _closing): (Retiring, Closing<'_>)) {
        if item.peer.close().await.is_ok() {
            return;
        }
        item.attempts += 1;
        let mut state = self.state.lock().unwrap();
        if item.attempts < MAX_CLOSE_ATTEMPTS && state.retiring.len() < MAX_RETIRING {
            state.retiring.push(item);
        } else {
            drop(state);
            eprintln!("owlagent: ACP peer cleanup abandoned after bounded retirement");
        }
    }

    pub(crate) fn counts(&self) -> (usize, usize) {
        let state = self.state.lock().unwrap();
        (state.idle.len(), state.retiring.len())
    }

    pub(super) async fn retire(&self, peer: Peer) {
        let closing = self.track(&mut self.state.lock().unwrap(), peer.thread());
        self.close((peer.into(), closing)).await;
    }

    pub async fn clear(&self, thread: &str) {
        let peers = self.take_for_close(|entry| entry.peer.thread() == Some(thread), |_| false);
        self.close_all(peers).await;
    }

    pub(crate) async fn cleanup_thread(&self, thread: &str) -> bool {
        let peers = self.take_for_close(
            |entry| entry.peer.thread() == Some(thread),
            |item| item.peer.thread() == Some(thread),
        );
        self.close_all(peers).await;
        let state = self.state.lock().unwrap();
        !state.closing.contains_key(thread)
            && !state
                .retiring
                .iter()
                .any(|item| item.peer.thread() == Some(thread))
    }

    fn take_for_close(
        &self,
        idle: impl FnMut(&mut Idle) -> bool,
        retiring: impl FnMut(&mut Retiring) -> bool,
    ) -> Vec<(Retiring, Closing<'_>)> {
        let mut state = self.state.lock().unwrap();
        let mut peers: Vec<_> = state
            .idle
            .extract_if(.., idle)
            .map(|entry| Retiring::from(entry.peer))
            .collect();
        peers.extend(state.retiring.extract_if(.., retiring));
        peers
            .into_iter()
            .map(|peer| {
                let closing = self.track(&mut state, peer.peer.thread());
                (peer, closing)
            })
            .collect()
    }

    async fn close_all(&self, peers: Vec<(Retiring, Closing<'_>)>) {
        futures_util::future::join_all(peers.into_iter().map(|peer| self.close(peer))).await;
    }

    async fn sweep(&self, generation: Option<&str>) {
        let peers = self.take_for_close(
            |entry| {
                generation != Some(entry.generation.as_str()) || entry.since.elapsed() >= IDLE_TTL
            },
            |_| true,
        );
        self.close_all(peers).await;
    }

    pub async fn maintain(app: Shared) {
        let mut config = app.config.clone();
        let mut tick = tokio::time::interval(Duration::from_secs(30));
        loop {
            tokio::select! {
                biased;
                () = app.stop.cancelled() => break,
                changed = config.changed() => { if changed.is_err() { break; } },
                _ = tick.tick() => {},
            }
            let generation = config.borrow().status.generation.clone();
            app.acp.sweep(generation.as_deref()).await;
        }
    }

    pub async fn shutdown(&self) {
        self.sweep(None).await;
    }
}

#[tokio::test]
async fn admission_gates_are_exact_and_distinct_from_retirement() {
    use futures_util::poll;

    let pool = AcpSessionPool::default();
    let first = pool.lock("first").await;
    let mut same = Box::pin(pool.lock("first"));
    assert!(poll!(&mut same).is_pending());
    let mut others = Vec::new();
    for id in 0..32 {
        let name = id.to_string();
        let mut lock = Box::pin(pool.lock(&name));
        let std::task::Poll::Ready(lock) = poll!(&mut lock) else {
            panic!("unrelated Thread shares an ACP admission gate");
        };
        others.push(lock);
    }
    let closing = pool.track(&mut pool.state.lock().unwrap(), Some("first"));
    assert!(!pool.cleanup_thread("first").await);
    assert!(pool.cleanup_thread("other").await);
    drop(closing);
    assert!(pool.cleanup_thread("first").await);
    drop(first);
    drop(same.await);
}
