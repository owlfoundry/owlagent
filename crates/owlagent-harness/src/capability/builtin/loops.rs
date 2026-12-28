use super::error;
use crate::{
    capability::{
        Binding, BoundCapability, Capability, DriverAction, HookFuture, HookPhase, RunFact, RunView,
    },
    run::BindContext,
};
use owlagent_core::{CallDisposition, CallKey, Message, RequestPart, SafeFailure};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};

#[derive(Clone, Copy, Debug)]
pub enum LoopAction {
    Nudge,
    Fail,
}

#[derive(Clone, Copy, Debug)]
pub struct DetectLoopsCapability {
    pub threshold: usize,
    pub action: LoopAction,
}
impl Default for DetectLoopsCapability {
    fn default() -> Self {
        Self {
            threshold: 3,
            action: LoopAction::Nudge,
        }
    }
}
impl Capability for DetectLoopsCapability {
    owner!("detect_loops");
    fn bind(self: Arc<Self>, _: BindContext<'_>) -> Result<Binding, SafeFailure> {
        if self.threshold < 2 {
            return Err(error("invalid_loop_threshold"));
        }
        Ok(Binding::new(Detector {
            policy: *self,
            state: Mutex::default(),
        }))
    }
}
struct Detector {
    policy: DetectLoopsCapability,
    state: Mutex<Streaks>,
}
#[derive(Default)]
struct Streaks {
    calls: Streak,
    errors: Streak,
    batch: BTreeMap<CallKey, String>,
    warned: bool,
}
#[derive(Default)]
struct Streak {
    fingerprint: (String, String),
    count: usize,
}
impl Streak {
    fn record(&mut self, name: String, digest: String) -> usize {
        if self.fingerprint != (name.clone(), digest.clone()) {
            self.fingerprint = (name, digest);
            self.count = 0;
        }
        self.count += 1;
        self.count
    }
}
impl BoundCapability for Detector {
    fn requires_driver_actions(&self) -> bool {
        matches!(self.policy.action, LoopAction::Nudge)
    }
    fn wraps(&self, _: HookPhase) -> bool {
        false
    }
    fn observe<'a>(&'a self, view: RunView<'a>, fact: &'a RunFact) -> HookFuture<'a, ()> {
        Box::pin(async move {
            let mut s = self.state.lock().expect("loop detection");
            let count = match fact {
                RunFact::HistoryReplaced => {
                    *s = Streaks::default();
                    return Ok(());
                }
                RunFact::StepStarted(step) => {
                    if matches!(view.history().messages.last(), Some(Message::Request(r))
                        if r.parts.iter().any(|p| matches!(p, RequestPart::UserInput { .. })))
                        || matches!(
                            step.reason,
                            owlagent_model::NewGenerationReason::Recovery
                                | owlagent_model::NewGenerationReason::Fallback
                        )
                    {
                        *s = Streaks::default();
                    }
                    s.batch.clear();
                    s.warned = false;
                    return Ok(());
                }
                RunFact::ToolCall {
                    call,
                    name,
                    arguments_digest,
                } => {
                    s.batch.insert(call.clone(), name.clone());
                    s.calls.record(name.clone(), arguments_digest.clone())
                }
                RunFact::ToolResult {
                    call,
                    disposition,
                    content_digest,
                } => {
                    let Some(name) = s.batch.remove(call) else {
                        return Ok(());
                    };
                    let kind = match disposition {
                        None => "retry",
                        Some(CallDisposition::Failed(e)) => &e.code,
                        Some(CallDisposition::Denied { .. }) => "denied",
                        _ => {
                            s.errors = Streak::default();
                            return Ok(());
                        }
                    };
                    s.errors.record(name, format!("{kind}:{content_digest}"))
                }
                _ => return Ok(()),
            };
            if count >= self.policy.threshold && !s.warned {
                s.warned = true;
                match self.policy.action {
                    LoopAction::Fail => return Err(error("tool_loop_detected")),
                    LoopAction::Nudge => view.propose(DriverAction::Nudge(
                        "Repeated tool call or failure. Change approach or explain the blocker."
                            .into(),
                    )),
                }
            }
            Ok(())
        })
    }
}
