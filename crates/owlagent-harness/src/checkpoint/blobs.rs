use std::collections::BTreeMap;

use bytes::Bytes;
use owlagent_core::{
    BlobIntegrity, BlobRef, BytesValue, CallReply, Content, CutId, FrontierEvidence, MediaSource,
    Message, RequestPart, ResponsePart, SafeFailure,
};
use owlagent_storage::{
    StoreError,
    state::{PinId, StateBlobStore},
};
use sha2::{Digest, Sha256};

use super::{HarnessState, state_failure};
use crate::{capability::CapabilityId, run::RunInput};

// The same structural walk serves closure verification and byte replacement. An annotation,
// native provider JSON, or ObjectRef is not a private state reference.
macro_rules! visit {
    ($state:expr, $bytes:expr, $values:ident, $($m:tt)*) => {{
        let mut bytes = $bytes;
        visit!(@history ($state).history, bytes, $($m)*);
        if let Some(pending) = &$($m)* ($state).pending_native {
            visit!(@response pending.response, bytes, $($m)*);
        }
        for input in &$($m)* ($state).pending_inputs {
            for part in &$($m)* input.content { visit!(@media, bytes, part); }
        }
        match &$($m)* ($state).history_evidence {
            Some(FrontierEvidence::PendingBatch { completed_replies, .. }
                | FrontierEvidence::Interrupted { completed_replies, .. }) => {
                for reply in completed_replies {
                    let content = match reply {
                        CallReply::Return(part) => &$($m)* part.content,
                        CallReply::Retry { content, .. } => content,
                    };
                    for part in content { visit!(@media, bytes, part); }
                }
            }
            Some(FrontierEvidence::ProviderSuspended { continuation_token_or_ref, .. }) => {
                bytes(continuation_token_or_ref);
            }
            None => {},
        }
        if let Some(deferred) = &$($m)* ($state).deferred
            && let Some(accepted) = &$($m)* deferred.accepted
        {
            for entry in accepted {
                use crate::tools::{DeferredFeedback, ExternalResult};
                if let DeferredFeedback::External(ExternalResult::Success { attachments, .. }) = &$($m)* entry.feedback.feedback {
                    for part in attachments { visit!(@media, bytes, part); }
                }
            }
        }
        for state in ($state).environments.$values() {
            bytes(&$($m)* state.payload);
        }
        for state in &$($m)* ($state).children {
            bytes(&$($m)* state.payload);
        }
    }};
    (@history $history:expr, $bytes:ident, $($m:tt)*) => {{
        for message in &$($m)* ($history).messages {
            match message {
                Message::Request(request) => {
                    for part in &$($m)* request.parts {
                        let content = match part {
                            RequestPart::Instructions { content, .. } | RequestPart::UserInput { content, .. }
                            | RequestPart::RetryPrompt { content, .. } => content,
                            RequestPart::ToolReturn(part) => &$($m)* part.content,
                            RequestPart::Continuation { context, .. } => context,
                        };
                        for part in content { visit!(@media, $bytes, part); }
                    }
                }
                Message::Response(response) => visit!(@response response, $bytes, $($m)*),
            }
        }
    }};
    (@response $response:expr, $bytes:ident, $($m:tt)*) => {{
        for part in &$($m)* ($response).parts {
            match part {
                ResponsePart::Content(content) => visit!(@media, $bytes, content),
                ResponsePart::PrivateReasoning(part) => $bytes(&$($m)* part.payload),
                ResponsePart::ThoughtSignature(part) => $bytes(&$($m)* part.signature),
                ResponsePart::OpaqueReplayArtifact(part) => $bytes(&$($m)* part.payload),
                _ => {},
            }
        }
    }};
    (@media, $bytes:ident, $part:ident) => {
        if let Content::Image { source, .. } | Content::Audio { source, .. }
            | Content::Video { source, .. } | Content::Document { source, .. } = $part
            && let MediaSource::Bytes(value) = source
        { $bytes(value); }
    };
}

pub(crate) fn closure<'a>(state: &'a HarnessState) -> Result<Vec<BlobRef>, SafeFailure> {
    let mut index = BTreeMap::new();
    let mut conflict = false;
    let mut add = |reference: &'a BlobRef| {
        if reference.locator.is_empty()
            || index
                .insert(reference.locator.as_str(), reference)
                .is_some_and(|prior| prior != reference)
        {
            conflict = true;
        }
    };
    visit!(
        state,
        |value: &'a BytesValue| {
            if let BytesValue::Ref(reference) = value {
                add(reference);
            }
        },
        values,
    );
    state
        .capabilities
        .namespaces()
        .flat_map(crate::capability::Namespace::blob_refs)
        .chain(
            state
                .environments
                .values()
                .chain(&state.children)
                .flat_map(|state| &state.refs),
        )
        .chain(&state.companions)
        .for_each(add);
    if conflict {
        Err(state_failure("checkpoint_blob_conflict"))
    } else {
        Ok(index.into_values().cloned().collect())
    }
}

pub(crate) async fn hydrate_input(
    input: &mut RunInput,
    store: Option<&dyn StateBlobStore>,
) -> Result<(), SafeFailure> {
    let mut loaded = BTreeMap::new();
    for part in &mut input.content {
        if let Content::Image { source, .. }
        | Content::Audio { source, .. }
        | Content::Video { source, .. }
        | Content::Document { source, .. } = part
            && let MediaSource::Bytes(value) = source
            && let BytesValue::Ref(reference) = value
        {
            let store = store.ok_or_else(|| state_failure("checkpoint_blob_store_required"))?;
            let invalid = || state_failure("checkpoint_blob_failed");
            if reference.locator.is_empty() {
                return Err(invalid());
            }
            let bytes = match loaded.entry(reference.locator.clone()) {
                std::collections::btree_map::Entry::Occupied(found) => found.into_mut(),
                std::collections::btree_map::Entry::Vacant(entry) => {
                    entry.insert(store.load(reference).await.map_err(|_| invalid())?)
                }
            };
            verify(reference, bytes).map_err(|_| invalid())?;
            *value = BytesValue::Inline(bytes.clone());
        }
    }
    Ok(())
}

pub(crate) fn pin_id(cut: &CutId) -> PinId {
    PinId::new(format!("owlagent.checkpoint:{}", cut.as_str()))
}

pub(crate) enum SealError {
    Definite(SafeFailure),
    Unknown(SafeFailure),
}

impl From<StoreError> for SealError {
    fn from(error: StoreError) -> Self {
        if error == StoreError::OutcomeUnknown {
            Self::Unknown(state_failure("checkpoint_blob_outcome_unknown"))
        } else {
            Self::Definite(state_failure("checkpoint_blob_failed"))
        }
    }
}

pub(crate) async fn seal(
    state: &mut HarnessState,
    pin: &PinId,
    store: Option<&dyn StateBlobStore>,
    active: &[CapabilityId],
    externalize: bool,
    require_store: bool,
) -> Result<Vec<BlobRef>, SealError> {
    let Some(external) = store.filter(|_| externalize) else {
        let refs = closure(state).map_err(SealError::Definite)?;
        if store.is_none() && (require_store || !refs.is_empty()) {
            return Err(SealError::Definite(state_failure(
                "checkpoint_blob_store_required",
            )));
        }
        verify_refs(store, &refs).await?;
        return Ok(refs);
    };
    for value in mutable_values(state, |id| active.contains(id)) {
        if let BytesValue::Inline(bytes) = value {
            let reference = external.put(pin, bytes.clone()).await?;
            verify(&reference, bytes)?;
            *value = BytesValue::Ref(reference);
        }
    }
    let refs = closure(state).map_err(SealError::Definite)?;
    if !refs.is_empty() {
        external.pin(pin, &refs).await?;
        verify_refs(Some(external), &refs).await?;
    }
    Ok(refs)
}

pub(super) fn verify(reference: &BlobRef, bytes: &Bytes) -> Result<(), StoreError> {
    let BlobIntegrity::Sha256(digest) = &reference.integrity;
    if reference.expected_len != bytes.len() as u64 || *digest != hex::encode(Sha256::digest(bytes))
    {
        return Err(StoreError::Integrity);
    }
    Ok(())
}

pub(super) async fn load_verified(
    store: Option<&dyn StateBlobStore>,
    reference: &BlobRef,
) -> Result<Bytes, StoreError> {
    let bytes = store
        .ok_or(StoreError::Unavailable)?
        .load(reference)
        .await?;
    verify(reference, &bytes)?;
    Ok(bytes)
}

pub(crate) async fn verify_refs(
    store: Option<&dyn StateBlobStore>,
    refs: &[BlobRef],
) -> Result<(), StoreError> {
    for reference in refs {
        load_verified(store, reference).await?;
    }
    Ok(())
}

pub(super) fn mutable_values(
    state: &mut HarnessState,
    active: impl Fn(&CapabilityId) -> bool,
) -> Vec<&mut BytesValue> {
    let mut values = Vec::new();
    visit!(state, |value| values.push(value), values_mut, mut);
    values.extend(
        state
            .capabilities
            .namespaces_mut()
            .filter(|namespace| active(&namespace.id))
            .map(|namespace| &mut namespace.payload),
    );
    values
}

pub(crate) async fn hydrate(
    state: &mut HarnessState,
    store: Option<&dyn StateBlobStore>,
    refs: &[BlobRef],
    active: &[CapabilityId],
) -> Result<(), StoreError> {
    let mut targets = BTreeMap::<_, Vec<_>>::new();
    for value in mutable_values(state, |id| active.contains(id)) {
        if let BytesValue::Ref(reference) = value {
            targets
                .entry(reference.locator.clone())
                .or_default()
                .push(value);
        }
    }
    for reference in refs {
        let bytes = load_verified(store, reference).await?;
        if let Some(values) = targets.remove(&reference.locator) {
            for value in values {
                *value = BytesValue::Inline(bytes.clone());
            }
        }
    }
    if targets.is_empty() {
        Ok(())
    } else {
        Err(StoreError::Integrity)
    }
}

/// Walk typed private byte values, never opaque JSON or object handles.
pub(super) fn history_values(
    history: &mut owlagent_core::CanonicalHistory,
) -> Vec<&mut BytesValue> {
    let mut values = Vec::new();
    let mut add = |value| values.push(value);
    visit!(@history *history, add, mut);
    values
}
