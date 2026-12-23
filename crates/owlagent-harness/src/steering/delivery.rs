use owlagent_core::{Content, SafeFailure};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::SteeringReceipt;
use crate::{checkpoint::state_failure, run::RunInput};

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum DeliveryEvidence {
    Accepted(SteeringReceipt),
    Pending(SteeringReceipt),
    Incorporated(SteeringReceipt),
    ConfirmedNotDelivered(Option<SteeringReceipt>),
    Unknown,
}

/// Portable correlation; content stays in the canonical history or pending input queue.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AdmissionRecord {
    pub receipt: SteeringReceipt,
    pub fingerprint: String,
}

pub(crate) fn valid_input(input: &RunInput) -> bool {
    !input.key.source.as_str().is_empty()
        && !input.key.input_id.as_str().is_empty()
        && !input.content.is_empty()
        && input.content.iter().all(|content| {
            !matches!(content, Content::ProviderFile { origin, .. } if !origin.is_compatible_with(origin))
        })
}

pub(crate) fn fingerprint(content: &[Content]) -> Result<String, SafeFailure> {
    // Normalize object order even when an embedding application enables preserve_order.
    let normalized;
    let content = if content
        .iter()
        .any(|part| matches!(part, Content::Structured { .. }))
    {
        normalized = content
            .iter()
            .cloned()
            .map(|mut part| {
                if let Content::Structured { value, .. } = &mut part {
                    value.sort_all_objects();
                }
                part
            })
            .collect::<Vec<_>>();
        &normalized
    } else {
        content
    };
    // Typed, hydrated content keeps exact numeric values and excludes blob locators.
    let bytes =
        serde_json::to_vec(content).map_err(|_| state_failure("steering_content_invalid"))?;
    Ok(hex::encode(Sha256::digest(bytes)))
}
