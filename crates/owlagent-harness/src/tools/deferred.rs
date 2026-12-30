use std::{collections::BTreeSet, sync::Arc};

use owlagent_core::{
    BatchId, CallKey, Content, ErrorKind, HistoryScope, OperationId, PendingSlotKind, ResponseId,
    SafeFailure, TargetOccurrence,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use time::OffsetDateTime;

use super::EffectTarget;
use crate::{checkpoint::NextModel, failure, run::RunIdentity};

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExternalDelivery {
    Blocking,
    Asynchronous,
}

type ValidateInput = dyn Fn(Value) -> Result<Value, SafeFailure> + Send + Sync;
type ValidateResult = dyn Fn(&Value, &ExternalResult) -> Result<Value, SafeFailure> + Send + Sync;

/// Host-trusted validation paired with the advertised schemas. Change `version` whenever
/// validation, normalization, or result projection semantics change.
#[derive(Clone)]
pub struct ExternalContract {
    pub(crate) version: String,
    pub(crate) return_schema: Value,
    pub(crate) input: Arc<ValidateInput>,
    pub(crate) result: Arc<ValidateResult>,
    pub(crate) public_input: Arc<dyn Fn(&Value) -> Value + Send + Sync>,
}

impl ExternalContract {
    pub fn new(
        version: impl Into<String>,
        return_schema: Value,
        input: impl Fn(Value) -> Result<Value, SafeFailure> + Send + Sync + 'static,
        result: impl Fn(&Value, &ExternalResult) -> Result<Value, SafeFailure> + Send + Sync + 'static,
    ) -> Self {
        Self {
            version: version.into(),
            return_schema,
            input: Arc::new(input),
            result: Arc::new(result),
            public_input: Arc::new(|_| Value::Null),
        }
    }

    /// Select values safe for the public request projection. The default reveals no arguments.
    #[must_use]
    pub fn with_public_input(
        mut self,
        project: impl Fn(&Value) -> Value + Send + Sync + 'static,
    ) -> Self {
        self.public_input = Arc::new(project);
        self
    }

    pub(crate) fn valid(&self) -> bool {
        !self.version.trim().is_empty() && self.return_schema.is_object()
    }
}

/// A pure, trusted pre-dispatch choice. Returning `External` preserves the local route identity.
#[derive(Clone)]
pub enum DeferWhen {
    Continue,
    Ask,
    External(ExternalContract),
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum DeferredRoute {
    Gate {
        visible_name: String,
        authority: super::DefinitionAuthority,
    },
    Direct {
        name: String,
    },
    Member {
        group: String,
        name: String,
    },
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ApprovalProposal {
    pub requested: Value,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present_value"
    )]
    pub normalized: Option<Value>,
    pub target: EffectTarget,
    pub grant: Option<String>,
    pub objects: Value,
    pub reason: ApprovalReason,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub risk_hint: Option<super::Risk>,
}

fn present_value<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Value>, D::Error> {
    // A trusted typed decoder may normalize to JSON null; only the missing field means None.
    Value::deserialize(deserializer).map(Some)
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ApprovalReason {
    Permission,
    Review,
    Tool,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExternalRequest {
    pub arguments: Value,
    pub result_schema: Value,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum DeferredRequestKind {
    Approval(ApprovalProposal),
    ExternalResult(ExternalRequest),
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeferredRequest {
    pub request_id: String,
    pub occurrence: TargetOccurrence,
    pub route: DeferredRoute,
    pub target: String,
    pub expires_at: OffsetDateTime,
    pub kind: DeferredRequestKind,
}

impl DeferredRequest {
    pub(crate) fn slot(&self) -> PendingSlotKind {
        let request_id = self.request_id.clone();
        match self.kind {
            DeferredRequestKind::Approval(_) => PendingSlotKind::Approval { request_id },
            DeferredRequestKind::ExternalResult(_) => {
                PendingSlotKind::ExternalResult { request_id }
            }
        }
    }
}

/// The actionable, Host-confirmed interrupt. Approval arguments in this projection are redacted.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeferredToolRequests {
    pub scope: HistoryScope,
    pub response_id: ResponseId,
    pub batch_id: BatchId,
    pub requests: Vec<DeferredRequest>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum ApprovalDecision {
    Approve {
        authorized_override: Option<Value>,
        decision_ref: String,
    },
    Deny,
    /// Deny without dispatch and return this untrusted text to the model as a tool result.
    DenyWithReason {
        reason: String,
    },
}

impl ApprovalDecision {
    pub(crate) fn valid(&self) -> bool {
        match self {
            Self::DenyWithReason { reason } => !reason.trim().is_empty() && reason.len() <= 4096,
            _ => true,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum ExternalResult {
    Success {
        value: Value,
        attachments: Vec<Content>,
    },
    Failure,
    Answer(Value),
}

/// Only the execution owner establishes this fact. It never appears in feedback.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ReplayEligibility {
    Eligible,
    ReconcileOriginal,
    Unknown,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum DeferredFeedback {
    Approval(ApprovalDecision),
    External(ExternalResult),
    Cancelled,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeferredToolEntry {
    pub request_id: String,
    pub occurrence: TargetOccurrence,
    pub feedback: DeferredFeedback,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeferredToolResume {
    pub scope: HistoryScope,
    pub response_id: ResponseId,
    pub batch_id: BatchId,
    pub entries: Vec<DeferredToolEntry>,
}

/// The model's original wire input and the frozen input after validation wrappers.
#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct DeferredInput {
    pub model: Option<owlagent_core::CallArguments>,
    pub proposal: Value,
}

/// Private checkpoint companion to the core slot evidence. The Host sees this evidence when
/// authorizing or claiming a batch; it is not the public interrupt projection.
#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeferredTarget {
    pub(crate) input: DeferredInput,
    pub request: DeferredRequest,
    pub(crate) public: DeferredRequestKind,
    pub owner: String,
    pub contract: String,
    pub incarnation: String,
    pub(crate) operation: Option<OperationId>,
    pub(crate) effect: Option<crate::checkpoint::EffectFrontier>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) environment: Option<crate::environment::DurableEnvironmentEvidence>,
}

#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AcceptedFeedback {
    pub(crate) validated_override: Option<Value>,
    pub feedback: DeferredToolEntry,
    pub operation: Option<OperationId>,
}

#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeferredBatch {
    pub scope: HistoryScope,
    /// Run that accepted this response, retained across subsequent settlement cuts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) origin_run: Option<owlagent_core::RunId>,
    pub response_id: ResponseId,
    pub batch_id: BatchId,
    pub reason: NextModel,
    pub ordinal: u32,
    pub targets: Vec<DeferredTarget>,
    pub accepted: Option<Vec<AcceptedFeedback>>,
    pub stop: Option<SafeFailure>,
    pub(crate) output_contract: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) codeact_output: Option<Arc<CodeActOutput>>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) reply_policies: Vec<(CallKey, ReplyPolicy)>,
}

/// A submitted output belongs to its completed function slot, not a new model call.
#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct CodeActOutput {
    pub(crate) call: CallKey,
    pub(crate) name: String,
    pub(crate) contract: String,
    pub(crate) arguments: Value,
}

/// The issuing surface's settlement policy for a sibling that outlives its Run.
#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ReplyPolicy {
    pub(crate) correction_key: String,
    pub(crate) retry_limit: u32,
    pub(crate) required: bool,
}

impl DeferredBatch {
    pub(crate) fn public_requests(&self) -> DeferredToolRequests {
        DeferredToolRequests {
            scope: self.scope.clone(),
            response_id: self.response_id.clone(),
            batch_id: self.batch_id.clone(),
            requests: self
                .targets
                .iter()
                .map(|target| DeferredRequest {
                    kind: target.public.clone(),
                    ..target.request.clone()
                })
                .collect(),
        }
    }

    pub(crate) fn verify_feedback(&self, entries: &[DeferredToolEntry]) -> Result<(), SafeFailure> {
        let invalid = || deferred_failure("deferred_feedback_mismatch");
        let mut ids = BTreeSet::new();
        if entries.len() != self.targets.len() {
            return Err(invalid());
        }
        for entry in entries {
            if !ids.insert(&entry.request_id) {
                return Err(invalid());
            }
            if let DeferredFeedback::Approval(decision) = &entry.feedback
                && !decision.valid()
            {
                return Err(invalid());
            }
            let request = &self
                .targets
                .iter()
                .find(|target| target.request.request_id == entry.request_id)
                .ok_or_else(invalid)?
                .request;
            if request.occurrence != entry.occurrence
                || !matches!(
                    (&request.kind, &entry.feedback),
                    (_, DeferredFeedback::Cancelled)
                        | (
                            DeferredRequestKind::Approval(_),
                            DeferredFeedback::Approval(_)
                        )
                        | (
                            DeferredRequestKind::ExternalResult(_),
                            DeferredFeedback::External(_)
                        )
                )
            {
                return Err(invalid());
            }
        }
        Ok(())
    }

    pub(crate) fn target(&self, call: &CallKey) -> Option<&DeferredTarget> {
        self.targets
            .iter()
            .find(|target| &target.request.occurrence.call == call)
    }
}

/// Resolve a trusted identity for the actual bound resource, including any versioned
/// dependencies that are not described by the schemas. A name alone is not continuity.
pub struct DeferredBinding<'a> {
    pub identity: &'a RunIdentity,
    pub owner: &'a str,
    pub target: &'a str,
    pub arguments: &'a Value,
    pub environment: Option<&'a crate::environment::DurableEnvironmentEvidence>,
}

/// Read-only feedback verification. Implementations check the current authorized responder and
/// decision receipt, exact approved scope/override, and attachment authorization.
pub struct DeferredVerification<'a> {
    pub identity: &'a RunIdentity,
    pub target: &'a DeferredTarget,
    pub feedback: &'a DeferredToolEntry,
    pub operation: Option<&'a OperationId>,
}

pub(crate) fn deferred_failure(code: &str) -> SafeFailure {
    failure(
        ErrorKind::InputOrBinding,
        code,
        "Deferred tool continuation was not admissible.",
    )
}
