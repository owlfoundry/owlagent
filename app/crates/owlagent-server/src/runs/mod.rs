//! The supervisor owns the stream, not the request or any attached surface.
use crate::acp;
use crate::http::Shared;
use anyhow::Result;
use axum::Router;
use axum::routing::get;
use axum::routing::post;
use owlagent::harness::steering::SteeringHandle;
use request::approve;
use request::list;
use request::retry;
use request::start;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::Weak;
use tokio_util::sync::CancellationToken;

mod admission;
mod context;
mod control;
mod drive;
pub(crate) mod fork_display;
pub(crate) mod history;
mod native;
pub(crate) mod pending;
mod recovery;
mod request;

use control::steer;
pub(crate) use control::stop_for_delete;
pub(crate) use control::{
    cancel, cancel_exact, persist_acp_steering, require_prompt_owner, steer_child, steer_detached,
    steer_scheduled_bot, steering_receipt,
};
pub use control::{native_steering, steer_mailbox, stop_orphaned_goal};
#[cfg(test)]
pub(crate) use drive::SETTLE_HANDOFFS;
pub(crate) use native::{model_settings, permissions};
pub use recovery::recover;
pub(crate) use request::reserved_run;
pub(crate) use request::{input as prepare_input, start_authorized, start_automation};
pub use request::{start_child, start_mailbox};

pub fn routes() -> Router<Shared> {
    Router::new()
        .route("/threads/{id}/compact", post(context::compact))
        .route("/threads/{id}/context", get(context::breakdown))
        .route("/threads/{id}/branch-points", get(history::branch_points))
        .route("/threads/{id}/edit-message", post(request::edit_message))
        .route("/runs", get(list))
        .route("/threads/{id}/runs", post(start))
        .route("/threads/{id}/runs/{run_id}/steer", post(steer))
        .route(
            "/threads/{id}/runs/{run_id}/steering/{submission}",
            get(control::steering_receipt_route),
        )
        .route("/threads/{id}/runs/{run_id}/retry", post(retry))
        .route(
            "/threads/{id}/pending-prompt/retry",
            post(request::retry_prompt),
        )
        .route("/threads/{id}/runs/{run_id}/cancel", post(cancel))
        .route("/threads/{id}/runs/{run_id}/approvals", post(approve))
}
#[derive(Default)]
pub struct RunSupervisor {
    live: Mutex<HashMap<String, Live>>,
    admissions: Mutex<HashMap<String, CancellationToken>>,
    draft_gate: Mutex<HashMap<String, Weak<tokio::sync::Mutex<()>>>>,
}
#[derive(Clone)]
struct Live {
    run: String,
    control: LiveControl,
    cancel: CancellationToken,
}
#[derive(Clone)]
enum LiveControl {
    Maintenance,
    Native {
        steering: SteeringHandle,
        text: crate::display::SteeringText,
        side: crate::side::Capture,
    },
    Acp {
        steering: acp::Steer,
        approval: Arc<acp::AcpApprovalBroker>,
    },
}
impl RunSupervisor {
    pub async fn lock_draft(&self, scope: &str) -> tokio::sync::OwnedMutexGuard<()> {
        let gate = {
            let mut gates = self.draft_gate.lock().unwrap();
            if let Some(gate) = gates.get(scope).and_then(Weak::upgrade) {
                gate
            } else {
                gates.retain(|_, gate| gate.strong_count() != 0);
                let gate = Arc::new(tokio::sync::Mutex::new(()));
                gates.insert(scope.to_owned(), Arc::downgrade(&gate));
                gate
            }
        };
        gate.lock_owned().await
    }

    pub(crate) fn side_capture(&self, id: &str) -> Option<crate::side::Capture> {
        let live = self.live.lock().unwrap();
        let LiveControl::Native { side, .. } = &live.get(id)?.control else {
            return None;
        };
        Some(side.clone())
    }

    pub fn count(&self) -> u32 {
        u32::try_from(self.live.lock().unwrap().len()).unwrap_or(u32::MAX)
    }
    pub fn shutdown_if_idle(
        &self,
        stop: &CancellationToken,
        prepare: impl FnOnce() -> Result<()>,
    ) -> Result<bool> {
        let live = self.live.lock().unwrap();
        if !live.is_empty() || stop.is_cancelled() {
            return Ok(false);
        }
        prepare()?;
        stop.cancel();
        Ok(true)
    }
    pub fn cancel_all(&self) {
        for live in self.live.lock().unwrap().values() {
            live.cancel.cancel();
        }
    }
    fn active(&self, id: &str, run: &str) -> Option<Live> {
        self.live
            .lock()
            .unwrap()
            .get(id)
            .filter(|l| l.run == run)
            .cloned()
    }
}
impl RunSupervisor {
    fn remove(&self, id: &str, run: &str) {
        let mut live = self.live.lock().unwrap();
        if live.get(id).is_some_and(|v| v.run == run) {
            live.remove(id);
        }
    }
}
#[tokio::test]
async fn a_held_draft_scope_does_not_block_another_editor() {
    let runs = RunSupervisor::default();
    let first = runs.lock_draft("thread:first").await;
    let mut same = Box::pin(runs.lock_draft("thread:first"));
    assert!(futures_util::poll!(&mut same).is_pending());
    let mut other = Box::pin(runs.lock_draft("thread:other"));
    assert!(futures_util::poll!(&mut other).is_ready());
    drop(first);
    drop(same.await);
}
