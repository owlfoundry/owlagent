use std::{collections::BTreeSet, sync::Arc};

use owlagent_model::CancellationToken;
use tokio::sync::watch;

use crate::checkpoint::PortableState;

use super::{
    Action, EnvironmentError, EnvironmentExecution, Result,
    catalog::{EnvironmentOwner, Mount},
    path::AbsolutePath,
};

#[derive(Clone)]
pub(super) struct Flight {
    settlement: watch::Receiver<Option<Result<Arc<Ready>>>>,
    cancellation: CancellationToken,
}

impl Flight {
    pub(super) fn cancel(&self) {
        self.cancellation.cancel();
    }
}

pub(super) enum Status {
    Inert(Option<PortableState>, bool),
    Preparing(Flight, Option<PortableState>),
    Ready(Arc<Ready>),
    Failed(EnvironmentError, Option<PortableState>),
}

pub(super) struct Ready {
    pub(super) execution: Box<dyn EnvironmentExecution>,
    pub(super) actions: BTreeSet<Action>,
    pub(super) hard_deadline: bool,
    pub(super) cwd: AbsolutePath,
    pub(super) sequence: u64,
    leases: watch::Sender<LeaseCount>,
}

#[derive(Clone, Copy, Default)]
struct LeaseCount {
    ordinary: usize,
    runtime: usize,
    phase: LeasePhase,
}

#[derive(Clone, Copy, Default, PartialEq)]
enum LeasePhase {
    #[default]
    Open,
    Retiring,
    RetainedClose,
    Closing,
}

impl Ready {
    pub(super) fn lease(self: &Arc<Self>, runtime: bool) -> Lease {
        self.leases.send_modify(|count| count.increment(runtime));
        Lease {
            ready: self.clone(),
            runtime,
            released: false,
        }
    }

    pub(super) fn cleanup_lease(self: &Arc<Self>) -> Option<Lease> {
        let mut acquired = false;
        self.leases.send_modify(|count| {
            if count.phase != LeasePhase::Closing {
                count.ordinary += 1;
                acquired = true;
            }
        });
        acquired.then(|| Lease {
            ready: self.clone(),
            runtime: false,
            released: false,
        })
    }

    async fn wait_ordinary(&self) {
        let _ = self
            .leases
            .subscribe()
            .wait_for(|count| count.ordinary == 0)
            .await;
    }

    pub(super) async fn retire(&self) -> Result<()> {
        self.leases
            .send_modify(|count| count.phase = LeasePhase::Retiring);
        loop {
            self.wait_ordinary().await;
            let mut close_here = None;
            // A process-scope cleanup can race the wake, but cannot acquire a lease after
            // the closer takes over. Retained invocations never block the Run at this point.
            self.leases.send_modify(|count| {
                if count.ordinary == 0 {
                    close_here = Some(count.runtime == 0);
                    count.phase = if count.runtime == 0 {
                        LeasePhase::Closing
                    } else {
                        LeasePhase::RetainedClose
                    };
                }
            });
            match close_here {
                Some(true) => return self.execution.close().await,
                Some(false) => return Ok(()),
                None => (),
            }
        }
    }
}

impl LeaseCount {
    fn increment(&mut self, runtime: bool) {
        *self.get(runtime) += 1;
    }

    fn get(&mut self, runtime: bool) -> &mut usize {
        if runtime {
            &mut self.runtime
        } else {
            &mut self.ordinary
        }
    }
}

pub(super) struct Lease {
    pub(super) ready: Arc<Ready>,
    runtime: bool,
    released: bool,
}

impl Lease {
    pub(super) async fn finish(mut self) -> Result<()> {
        if self.release() {
            self.ready.wait_ordinary().await;
            self.ready.execution.close().await
        } else {
            Ok(())
        }
    }

    fn release(&mut self) -> bool {
        if self.released {
            return false;
        }
        self.released = true;
        let mut closes = false;
        self.ready.leases.send_modify(|count| {
            *count.get(self.runtime) -= 1;
            closes = self.runtime && count.runtime == 0 && count.phase == LeasePhase::RetainedClose;
            if closes {
                count.phase = LeasePhase::Closing;
            }
        });
        closes
    }
}

impl Clone for Lease {
    fn clone(&self) -> Self {
        self.ready.lease(self.runtime)
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        // The retained invocation keeps an explicit finalization lease until it has
        // observed provider settlement, including a failed or panicking operation.
        let closes = self.release();
        debug_assert!(!closes, "retained close must be observed by its owner");
    }
}

pub(super) fn start(
    owner: EnvironmentOwner,
    mount: Arc<Mount>,
    restored: Option<PortableState>,
) -> Flight {
    let (settlement, handle) = watch::channel(None);
    let cancellation = CancellationToken::new();
    let token = cancellation.clone();
    tokio::spawn(async move {
        let result = acquire(&owner, &mount, restored, token).await;
        settlement.send_replace(Some(result));
    });
    Flight {
        settlement: handle,
        cancellation,
    }
}

async fn acquire(
    owner: &EnvironmentOwner,
    mount: &Mount,
    restored: Option<PortableState>,
    cancellation: CancellationToken,
) -> Result<Arc<Ready>> {
    let acquired = async {
        let connector = mount
            .config
            .source
            .ensure_ready(restored, cancellation.clone())
            .await?;
        connector.open(cancellation).await
    }
    .await;
    let execution = match acquired {
        Ok(execution) => execution,
        Err(error) => {
            owner.failed(mount.id, &error);
            return Err(error);
        }
    };
    let live = execution.descriptor();
    let actions: BTreeSet<_> = mount.actions.intersection(&live.actions).copied().collect();
    let cwd = (|| {
        let cwd = AbsolutePath::parse(live.style, &live.cwd).ok()?;
        if live.target != mount.config.binding.target
            || mount
                .configured_style()
                .is_some_and(|style| style != live.style)
            || mount.native_root.as_ref().map_or_else(
                || !live.root.is_empty(),
                |root| AbsolutePath::parse(live.style, &live.root).as_ref() != Ok(root),
            )
            || cwd.to_string() != live.cwd
            || mount
                .provider_cwd
                .as_ref()
                .is_some_and(|expected| &cwd != expected)
            || live.shell_egress != mount.configured.shell_egress
                && actions.contains(&Action::Shell)
        {
            return None;
        }
        if let Some(root) = &mount.native_root {
            cwd.suffix(root)?;
        }
        Some(cwd)
    })();
    let cleanup = if let Some(cwd) = cwd {
        let ready = Ready {
            execution,
            actions,
            hard_deadline: live.hard_deadline && mount.configured.hard_deadline,
            cwd,
            sequence: 0,
            leases: watch::channel(LeaseCount::default()).0,
        };
        match owner.publish(mount.id, ready) {
            Ok(current) => return Ok(current),
            Err(unpublished) => unpublished.retire().await,
        }
    } else {
        execution.close().await
    };
    if let Err(error) = cleanup {
        owner.record_cleanup(error);
    }
    let error = EnvironmentError::Stale;
    owner.failed(mount.id, &error);
    Err(error)
}

pub(super) async fn wait(mut flight: Flight, cancel: &CancellationToken) -> Result<Arc<Ready>> {
    tokio::select! {
        biased;
        () = cancel.cancelled() => Err(EnvironmentError::Cancelled),
        result = flight.settlement.wait_for(Option::is_some) => {
            result.map_err(|_| EnvironmentError::Unavailable)?.as_ref().expect("settled flight").clone()
        }
    }
}

pub(super) async fn drain(mut flight: Flight) -> Result<()> {
    let _ = flight
        .settlement
        .wait_for(Option::is_some)
        .await
        .map_err(|_| EnvironmentError::Cleanup)?;
    Ok(())
}
