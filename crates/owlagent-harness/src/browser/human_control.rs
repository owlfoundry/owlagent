use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};

use tokio::sync::watch;
use uuid::Uuid;

use super::BrowserError;

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum ControlState {
    #[default]
    Automated,
    Draining,
    Human,
    Handback,
    Retired,
}

/// Outcome of observing the runtime and registering under the same lock.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum HandbackRegistration {
    AlreadyAvailable,
    Registered { control_epoch: u64 },
    Retired,
}

/// Registration is keyed by Host thread, runtime, and the closed control epoch.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct HandbackNotice {
    pub thread_id: String,
    pub runtime_id: Uuid,
    pub control_epoch: u64,
}

#[derive(Clone, Default)]
pub struct HumanControlPolicy {
    pub guidance: Option<String>,
    /// The callback queues an authorized Host notice and should not block.
    pub notify: Option<Arc<dyn Fn(HandbackNotice) + Send + Sync>>,
    /// Maximum opt-in wait (the tool deadline can be shorter).
    pub max_wait: Option<Duration>,
}

#[derive(Clone, Copy, Default, Eq, PartialEq)]
pub(super) struct ControlSnapshot {
    pub state: ControlState,
    pub epoch: u64,
}

type Notice = Arc<dyn Fn(HandbackNotice) + Send + Sync>;

struct State {
    snapshot: ControlSnapshot,
    active: usize,
    recover_human: bool,
    // Entries remain through handback to deduplicate refusals registered at its boundary.
    notices: HashMap<(String, u64), Option<Notice>>,
}

pub(super) struct Control {
    id: Uuid,
    state: Mutex<State>,
    changed: watch::Sender<ControlSnapshot>,
}

pub(super) struct InputHold(Arc<Control>);

impl Drop for InputHold {
    fn drop(&mut self) {
        self.0.finish();
    }
}

impl Control {
    pub fn new(id: Uuid) -> Arc<Self> {
        Arc::new(Self {
            id,
            state: Mutex::new(State {
                snapshot: ControlSnapshot::default(),
                active: 0,
                recover_human: false,
                notices: HashMap::new(),
            }),
            changed: watch::Sender::new(ControlSnapshot::default()),
        })
    }

    pub fn current(&self) -> ControlSnapshot {
        *self.changed.borrow()
    }
    pub fn subscribe(&self) -> watch::Receiver<ControlSnapshot> {
        self.changed.subscribe()
    }

    pub fn local<T>(
        &self,
        epoch: u64,
        work: impl FnOnce() -> Result<T, BrowserError>,
    ) -> Result<T, BrowserError> {
        let state = self.state.lock().expect("browser control lock");
        let result = match state.snapshot.state {
            ControlState::Automated if state.snapshot.epoch == epoch => work(),
            ControlState::Retired => Err(BrowserError::refused("browser_disconnected")),
            _ => Err(BrowserError::refused("human_control")),
        };
        drop(state);
        result
    }

    pub fn admit(
        &self,
        epoch: u64,
        release: bool,
        commit: impl FnOnce() -> Result<(), BrowserError>,
    ) -> Result<(), BrowserError> {
        let mut state = self.state.lock().expect("browser control lock");
        let automated =
            state.snapshot.state == ControlState::Automated && state.snapshot.epoch == epoch;
        let draining_release = release
            && state.snapshot.state == ControlState::Draining
            && epoch.checked_add(1) == Some(state.snapshot.epoch);
        if !automated && !draining_release {
            return Err(BrowserError::refused(
                if state.snapshot.state == ControlState::Retired {
                    "browser_disconnected"
                } else {
                    "human_control"
                },
            ));
        }
        let result = commit();
        if !matches!(result, Err(error) if error.dispatch == super::Dispatch::NotDispatched) {
            state.active += 1;
        }
        result
    }

    pub fn while_human<T>(
        &self,
        work: impl FnOnce() -> Result<T, BrowserError>,
    ) -> Result<T, BrowserError> {
        let state = self.state.lock().expect("browser control lock");
        if state.snapshot.state != ControlState::Human {
            return Err(BrowserError::refused(
                "browser_control_transition_unavailable",
            ));
        }
        let result = work();
        drop(state);
        result
    }

    pub fn hold(self: &Arc<Self>, epoch: u64) -> Result<InputHold, BrowserError> {
        self.admit(epoch, false, || Ok(()))?;
        Ok(InputHold(self.clone()))
    }

    pub fn finish(&self) {
        let mut state = self.state.lock().expect("browser control lock");
        state.active -= 1;
        if state.active == 0 && state.snapshot.state == ControlState::Draining {
            state.snapshot.state = ControlState::Human;
            self.changed.send_replace(state.snapshot);
        }
    }

    pub async fn takeover(&self) -> Result<(), BrowserError> {
        let mut changes = self.subscribe();
        let epoch = {
            let mut state = self.state.lock().expect("browser control lock");
            match state.snapshot.state {
                ControlState::Automated => {
                    let epoch = state.snapshot.epoch + 1;
                    state.notices.clear();
                    state.snapshot = ControlSnapshot {
                        state: if state.active == 0 {
                            ControlState::Human
                        } else {
                            ControlState::Draining
                        },
                        epoch,
                    };
                    self.changed.send_replace(state.snapshot);
                    epoch
                }
                ControlState::Human | ControlState::Draining => state.snapshot.epoch,
                _ => {
                    return Err(BrowserError::refused(
                        "browser_control_transition_unavailable",
                    ));
                }
            }
        };
        loop {
            let current = *changes.borrow_and_update();
            if current.state == ControlState::Human && current.epoch == epoch {
                return Ok(());
            }
            if current.state != ControlState::Draining || current.epoch != epoch {
                return Err(BrowserError::refused(
                    "browser_control_transition_unavailable",
                ));
            }
            let _ = changes.changed().await;
        }
    }

    pub fn handback(&self) -> Result<(), BrowserError> {
        let (epoch, notices) = {
            let mut state = self.state.lock().expect("browser control lock");
            if state.snapshot.state != ControlState::Human {
                return Err(BrowserError::refused(
                    "browser_control_transition_unavailable",
                ));
            }
            state.snapshot.state = ControlState::Handback;
            self.changed.send_replace(state.snapshot);
            let epoch = state.snapshot.epoch;
            state.snapshot = ControlSnapshot {
                state: ControlState::Automated,
                epoch: epoch + 1,
            };
            self.changed.send_replace(state.snapshot);
            let notices = state
                .notices
                .iter_mut()
                .filter_map(|((thread, _), notify)| Some((thread.clone(), notify.take()?)))
                .collect::<Vec<_>>();
            (epoch, notices)
        };
        for (thread, notify) in notices {
            self.deliver(thread, epoch, &notify);
        }
        Ok(())
    }

    pub fn register_current(&self, thread: &str, notify: Notice) -> HandbackRegistration {
        let mut state = self.state.lock().expect("browser control lock");
        match state.snapshot.state {
            ControlState::Automated => HandbackRegistration::AlreadyAvailable,
            ControlState::Retired => HandbackRegistration::Retired,
            ControlState::Draining | ControlState::Human | ControlState::Handback => {
                let control_epoch = state.snapshot.epoch;
                state
                    .notices
                    .entry((thread.to_owned(), control_epoch))
                    .or_insert(Some(notify));
                HandbackRegistration::Registered { control_epoch }
            }
        }
    }

    pub fn register(&self, thread: &str, epoch: u64, notify: &Notice) {
        let immediate = {
            use std::collections::hash_map::Entry;
            let mut state = self.state.lock().expect("browser control lock");
            let already_open = state.snapshot.state == ControlState::Automated
                && state.snapshot.epoch == epoch + 1;
            let still_paused = matches!(
                state.snapshot.state,
                ControlState::Draining | ControlState::Human
            ) && state.snapshot.epoch == epoch;
            if !already_open && !still_paused {
                return;
            }
            match state.notices.entry((thread.to_owned(), epoch)) {
                Entry::Occupied(_) => false,
                Entry::Vacant(entry) => {
                    entry.insert(still_paused.then(|| notify.clone()));
                    already_open
                }
            }
        };
        if immediate {
            self.deliver(thread.to_owned(), epoch, notify);
        }
    }

    fn deliver(&self, thread_id: String, control_epoch: u64, notify: &Notice) {
        notify(HandbackNotice {
            thread_id,
            runtime_id: self.id,
            control_epoch,
        });
    }

    pub fn reconnect(&self) -> Result<(), BrowserError> {
        let mut state = self.state.lock().expect("browser control lock");
        if state.snapshot.state != ControlState::Retired {
            return Err(BrowserError::refused("browser_recovery_unavailable"));
        }
        state.snapshot.epoch += 1;
        state.snapshot.state = match (std::mem::take(&mut state.recover_human), state.active) {
            (false, _) => ControlState::Automated,
            (true, 0) => ControlState::Human,
            (true, _) => ControlState::Draining,
        };
        self.changed.send_replace(state.snapshot);
        Ok(())
    }

    pub fn retire(&self) {
        let mut state = self.state.lock().expect("browser control lock");
        state.notices.clear();
        state.recover_human |= matches!(
            state.snapshot.state,
            ControlState::Human | ControlState::Draining
        );
        state.snapshot.state = ControlState::Retired;
        self.changed.send_replace(state.snapshot);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn replacement_never_transfers_human_control_to_automation() {
        for active in [false, true] {
            let control = Control::new(Uuid::new_v4());
            let held = active.then(|| control.hold(control.current().epoch).unwrap());
            {
                let mut takeover = std::pin::pin!(control.takeover());
                if active {
                    assert!(futures_util::poll!(&mut takeover).is_pending());
                    assert_eq!(control.current().state, ControlState::Draining);
                } else {
                    takeover.await.unwrap();
                }
            }
            control.retire();
            let old_epoch = control.current().epoch;
            control.reconnect().unwrap();
            let current = control.current();
            assert!(current.epoch > old_epoch);
            assert!(control.local(current.epoch, || Ok(())).is_err());
            drop(held);
            assert_eq!(control.current().state, ControlState::Human);
            control.handback().unwrap();
            assert_eq!(control.current().state, ControlState::Automated);
        }
    }
}
