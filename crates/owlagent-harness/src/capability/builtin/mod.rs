//! Opt-in policies implemented entirely on the public capability surface.
use super::{CapabilityId, Namespace};
use crate::run::{ContextBlock, ContextContribution, ContextRetention};
use owlagent_core::{BytesValue, ContextGroup, ErrorKind, SafeFailure};
use serde::{Serialize, de::DeserializeOwned};

macro_rules! owner {
    ($name:literal) => {
        fn id(&self) -> &crate::capability::CapabilityId {
            static ID: std::sync::LazyLock<crate::capability::CapabilityId> =
                std::sync::LazyLock::new(|| {
                    crate::capability::CapabilityId::new(concat!("owlagent.", $name))
                });
            &ID
        }
    };
}

mod context;
mod discovery;
mod documents;
mod loops;
mod model;
mod skills;
mod working;

pub use context::{
    FileContextCapability, RuntimeContextCapability, RuntimeMetadata, WorkspaceOutlineCapability,
};
pub use discovery::ToolDiscoveryCapability;
pub use documents::{DocumentConverter, DocumentFormat, DocumentsCapability};
pub use loops::{DetectLoopsCapability, LoopAction};
pub use model::{
    NativeImageGenerationCapability, StructuredOutputAutoToolChoiceCapability, WebCapability,
};
pub use skills::{SkillRule, SkillTrigger, SkillsCapability};
pub use working::{HandoffCapability, WorkingStateCapability};

fn error(code: &str) -> SafeFailure {
    SafeFailure::new(
        ErrorKind::CapabilityOrLifecycle,
        code,
        "The capability could not accept this operation.",
    )
}

fn block(key: &str, kind: ContextGroup, content: String) -> ContextContribution {
    if content.is_empty() {
        return ContextContribution::default();
    }
    ContextContribution {
        data: vec![ContextBlock::new(
            key,
            kind,
            content,
            ContextRetention::Optional { priority: 0 },
        )],
        ..Default::default()
    }
}

fn encode(id: &CapabilityId, state: &impl Serialize) -> Result<Namespace, SafeFailure> {
    let bytes = serde_json::to_vec(state).map_err(|_| error("state_encoding_failed"))?;
    Ok(Namespace {
        id: id.clone(),
        version: 1,
        payload: BytesValue::Inline(bytes.into()),
        refs: vec![],
    })
}

fn decode<T: DeserializeOwned>(ns: &Namespace, limit: usize) -> Result<T, SafeFailure> {
    let invalid = || error("invalid_builtin_state");
    let BytesValue::Inline(bytes) = &ns.payload else {
        return Err(invalid());
    };
    if bytes.len() > limit || !ns.refs.is_empty() {
        return Err(invalid());
    }
    serde_json::from_slice(bytes).map_err(|_| invalid())
}
