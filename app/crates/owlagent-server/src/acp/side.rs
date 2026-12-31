//! Ephemeral ACP side conversations use a separate peer and publication domain.
use super::{
    Plan,
    driver::{AcpWindow, root_text},
    pool::Peer,
};
use crate::{
    acp_side_fork::Candidate,
    config::Config,
    http::{Shared, fail},
};
use anyhow::{Context, Result, ensure};
use axum::http::StatusCode as Code;
use owlagent::harness::subagents::acp::{
    ClientCapabilities, ForkOutcome, Observation, Profile, Prompt, PromptControls, SessionFork,
    SessionSetup, StopReason,
};
use owlagent_protocol::Thread;
use serde_json::json;
use std::{path::PathBuf, time::Duration};
use tokio::{sync::mpsc, time::Instant};
use tokio_util::sync::CancellationToken;

/// This connection never enters the main peer pool and does not publish an association.
pub struct SidePeer(Peer);

impl SidePeer {
    pub async fn open(
        app: &Shared,
        snapshot: &Config,
        thread: &Thread,
        cancel: &CancellationToken,
        fork_run: Option<&str>,
        ancestry: &[String],
    ) -> Result<(Self, bool)> {
        let plan = Plan::prepare_scoped(app, snapshot, thread, None, None, ancestry).await?;
        let window = AcpWindow {
            deadline: Instant::now() + Duration::from_secs(45),
            cancel: cancel.clone(),
        };
        let candidate = if let Some(run) = fork_run {
            Candidate::select(app, thread, &plan.key.configuration, &plan.generation)
                .await?
                .filter(|candidate| candidate.is_run(run))
        } else {
            None
        };
        if let Some(candidate) = candidate
            && candidate.valid().await?
        {
            let mut peer = Peer::spawn(plan.stdio(), &plan.scope)?;
            let result = Self::setup(&plan, &window, &mut peer, Some(candidate.setup(true))).await;
            let refused = peer.client.fork_outcome() == ForkOutcome::Refused;
            let error = match result {
                Ok(()) => match candidate.valid().await {
                    Ok(true) => {
                        let forked = peer.client.fork_outcome() == ForkOutcome::Forked;
                        return Ok((Self(peer), forked));
                    }
                    Ok(false) => fail(Code::CONFLICT),
                    Err(error) => error,
                },
                Err(error) => error,
            };
            app.acp.retire(peer).await;
            if !refused || !candidate.valid().await? {
                return Err(error);
            }
        }
        let mut peer = Peer::spawn(plan.stdio(), &plan.scope)?;
        if let Err(error) = Self::setup(&plan, &window, &mut peer, None).await {
            app.acp.retire(peer).await;
            return Err(error);
        }
        Ok((Self(peer), false))
    }

    async fn setup(
        plan: &Plan,
        window: &AcpWindow,
        peer: &mut Peer,
        fork: Option<SessionFork>,
    ) -> Result<()> {
        window
            .wait(async {
                peer.association = Some(
                    peer.client
                        .open(SessionSetup {
                            key: plan.key.clone(),
                            existing: None,
                            cwd: plan.cwd.clone(),
                            additional_directories: plan
                                .scope
                                .directories
                                .iter()
                                .map(PathBuf::from)
                                .collect(),
                            system_prompt_append: None,
                            fork,
                            mcp_servers: Vec::new(),
                            capabilities: ClientCapabilities::default(),
                            authenticate: plan.authenticate.clone(),
                            profile: Profile::default(),
                        })
                        .await?
                        .clone(),
                );
                plan.apply_options(peer).await
            })
            .await
    }

    pub async fn prompt(
        &mut self,
        text: String,
        cancel: &CancellationToken,
        send: &mpsc::Sender<owlagent_protocol::SideEvent>,
    ) -> Result<String> {
        let (controls, _) = PromptControls::new(cancel.clone());
        let (observations, mut receive) = mpsc::channel::<Observation>(32);
        let prompt = Prompt {
            content: vec![json!({"type":"text", "text":text})],
            timeout: Duration::from_mins(5),
            callbacks: None,
            bridge: None,
            observations,
        };
        let session = &self
            .0
            .association
            .as_ref()
            .context("missing side ACP association")?
            .session_id;
        let consume = async {
            let mut answer = String::new();
            while let Some(item) = receive.recv().await {
                if let Some(delta) = root_text(&item, session) {
                    let extra = 8192usize.saturating_sub(answer.len());
                    answer.push_str(&delta[..delta.floor_char_boundary(extra.min(delta.len()))]);
                    send.send(owlagent_protocol::SideEvent::Text {
                        delta: delta.to_owned(),
                    })
                    .await?;
                }
            }
            Ok::<_, anyhow::Error>(answer)
        };
        let (reason, answer) = tokio::join!(self.0.client.prompt(prompt, controls), consume);
        ensure!(
            reason? == StopReason::EndTurn,
            "side ACP turn did not complete"
        );
        answer
    }

    pub async fn close(self, app: &Shared) {
        app.acp.retire(self.0).await;
    }
}
