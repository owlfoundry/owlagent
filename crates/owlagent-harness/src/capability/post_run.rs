use owlagent_core::BoxFuture;
use owlagent_core::SafeFailure;
use owlagent_model::CancellationToken;
use serde_json::Value;

use super::CapabilityId;
use crate::run::{RunDisposition, RunIdentity};

/// Host-selected public result and settlement facts. Supplying these values is a disclosure
/// decision made after settlement; no private Run state is captured automatically.
#[derive(Default)]
pub struct SettledFacts {
    pub public_result: Option<Value>,
    pub metadata: Option<Value>,
}

pub struct PostRunContext<'a> {
    pub identity: &'a RunIdentity,
    pub disposition: &'a RunDisposition,
    pub facts: &'a SettledFacts,
    pub cancellation: &'a CancellationToken,
}

/// Independent work that owns no main-Run handles. Any generation it initiates must use
/// separately authorized bindings, admission and accounting.
pub trait PostRunParticipant: Send {
    fn invoke<'a>(
        &'a mut self,
        context: PostRunContext<'a>,
    ) -> BoxFuture<'a, Result<(), SafeFailure>>;
}

#[derive(Debug)]
pub struct PostRunIssue {
    pub owner: CapabilityId,
    pub failure: SafeFailure,
}

#[derive(Debug, Default)]
pub struct PostRunOutcome {
    pub cancelled: bool,
    pub issues: Vec<PostRunIssue>,
}

pub(crate) type PostRunParticipants = Vec<(CapabilityId, Box<dyn PostRunParticipant>)>;

/// One process-local invitation. The Host invokes it once after settlement, or drops it.
///
/// ```compile_fail
/// use owlagent_harness::capability::PostRunSession;
/// fn duplicate(session: &PostRunSession) -> PostRunSession { (*session).clone() }
/// ```
pub struct PostRunSession {
    identity: RunIdentity,
    disposition: RunDisposition,
    participants: PostRunParticipants,
}

impl PostRunSession {
    pub(crate) fn delivered(
        identity: RunIdentity,
        disposition: RunDisposition,
        participants: PostRunParticipants,
    ) -> Option<Self> {
        if matches!(disposition, RunDisposition::Cancelled) || participants.is_empty() {
            return None;
        }
        Some(Self {
            identity,
            disposition,
            participants,
        })
    }

    pub async fn invoke(
        self,
        facts: SettledFacts,
        cancellation: CancellationToken,
    ) -> PostRunOutcome {
        let mut outcome = PostRunOutcome::default();
        for (owner, mut participant) in self.participants.into_iter().rev() {
            if cancellation.is_cancelled() {
                break;
            }
            let context = PostRunContext {
                identity: &self.identity,
                disposition: &self.disposition,
                facts: &facts,
                cancellation: &cancellation,
            };
            let result = tokio::select! {
                biased;
                () = cancellation.cancelled() => break,
                result = participant.invoke(context) => result,
            };
            if let Err(failure) = result {
                outcome.issues.push(PostRunIssue { owner, failure });
            }
        }
        outcome.cancelled = cancellation.is_cancelled();
        outcome
    }
}
