use std::{
    collections::{BTreeMap, btree_map::Entry},
    iter::once,
    sync::Arc,
};

use owlagent_core::{BlobRef, BytesValue, ErrorKind, SafeFailure};
use serde::{Deserialize, Deserializer, Serialize, Serializer, de};

use crate::{capability::CapabilityId, failure};

/// Versioned private bytes. Extra references declare dependencies embedded in the payload.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Namespace {
    pub id: CapabilityId,
    pub version: u32,
    pub payload: BytesValue,
    pub refs: Vec<BlobRef>,
}

/// Portable namespace set. The wire form is a sequence so duplicate keys are rejected
/// instead of silently overwriting a previous declaration.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct CapabilityState(BTreeMap<CapabilityId, Namespace>);

#[derive(Debug, thiserror::Error)]
pub enum StateEnvelopeError {
    #[error("capability namespace identity is empty")]
    EmptyOwner,
    #[error("duplicate capability state namespace {0:?}")]
    Duplicate(CapabilityId),
    #[error("state declares an empty blob locator or conflicting references to one locator")]
    InvalidReferences,
}

impl Namespace {
    pub fn blob_refs(&self) -> impl Iterator<Item = &BlobRef> {
        let payload = match &self.payload {
            BytesValue::Ref(reference) => Some(reference),
            BytesValue::Inline(_) => None,
        };
        payload.into_iter().chain(&self.refs)
    }
}

fn check_references<'a>(
    namespaces: impl IntoIterator<Item = &'a Namespace>,
) -> Result<(), StateEnvelopeError> {
    let mut locators = BTreeMap::new();
    for reference in namespaces.into_iter().flat_map(Namespace::blob_refs) {
        if reference.locator.is_empty() {
            return Err(StateEnvelopeError::InvalidReferences);
        }
        if let Some(previous) = locators.insert(reference.locator.as_str(), reference)
            && previous != reference
        {
            return Err(StateEnvelopeError::InvalidReferences);
        }
    }
    Ok(())
}

impl CapabilityState {
    /// # Errors
    /// Rejects duplicate or empty owner identities and inconsistent blob declarations.
    pub fn new(entries: impl IntoIterator<Item = Namespace>) -> Result<Self, StateEnvelopeError> {
        let mut namespaces = BTreeMap::new();
        for namespace in entries {
            if namespace.id.as_str().is_empty() {
                return Err(StateEnvelopeError::EmptyOwner);
            }
            match namespaces.entry(namespace.id.clone()) {
                Entry::Vacant(entry) => {
                    entry.insert(namespace);
                }
                Entry::Occupied(entry) => {
                    return Err(StateEnvelopeError::Duplicate(entry.key().clone()));
                }
            }
        }
        check_references(namespaces.values())?;
        Ok(Self(namespaces))
    }

    #[must_use]
    pub fn get(&self, id: &CapabilityId) -> Option<&Namespace> {
        self.0.get(id)
    }

    pub fn namespaces(&self) -> impl Iterator<Item = &Namespace> {
        self.0.values()
    }

    pub(crate) fn namespaces_mut(&mut self) -> impl Iterator<Item = &mut Namespace> {
        self.0.values_mut()
    }

    pub(crate) fn remove_builtin(&mut self, owner: &str) {
        self.0.remove(&CapabilityId::new(owner));
    }

    /// Replace an already encoded namespace produced by a built-in state owner.
    pub(crate) fn replace_builtin(&mut self, namespace: Namespace) {
        self.0.insert(namespace.id.clone(), namespace);
    }

    /// Validate the whole detached snapshot after every active owner has staged its state.
    pub(crate) fn stage<'a>(
        &self,
        owners: impl IntoIterator<Item = (&'a CapabilityId, &'a FrozenCodec)>,
        check_running: impl Fn() -> Result<(), SafeFailure>,
    ) -> Result<Self, SafeFailure> {
        let mut staged = self.clone();
        for (owner, codec) in owners {
            check_running()?;
            staged.stage_owner(owner, codec)?;
        }
        check_running()?;
        check_references(staged.namespaces()).map_err(reference_failure)?;
        check_running()?;
        Ok(staged)
    }

    fn stage_owner(
        &mut self,
        owner: &CapabilityId,
        codec: &FrozenCodec,
    ) -> Result<(), SafeFailure> {
        let replacement = match self.get(owner) {
            Some(existing) if existing.version == codec.version => {
                return codec.hooks.validate(existing);
            }
            Some(existing) => Some(codec.hooks.migrate(existing)?),
            None => codec.hooks.initialize(owner)?,
        };
        if let Some(value) = replacement {
            check_owner(owner, codec, &value)?;
            check_references(once(&value)).map_err(reference_failure)?;
            codec.hooks.validate(&value)?;
            self.0.insert(value.id.clone(), value);
        }
        Ok(())
    }

    pub(crate) fn write_checked(
        &mut self,
        owner: &CapabilityId,
        codec: &FrozenCodec,
        value: Namespace,
        check: impl FnOnce() -> Result<(), SafeFailure>,
    ) -> Result<(), SafeFailure> {
        check_owner(owner, codec, &value)?;
        let candidate = self
            .namespaces()
            .filter(|namespace| &namespace.id != owner)
            .chain(once(&value));
        check_references(candidate).map_err(reference_failure)?;
        codec.hooks.validate(&value)?;
        check()?;
        self.0.insert(value.id.clone(), value);
        Ok(())
    }
}

fn check_owner(
    owner: &CapabilityId,
    codec: &FrozenCodec,
    value: &Namespace,
) -> Result<(), SafeFailure> {
    if &value.id != owner || value.version != codec.version {
        return Err(state_failure(
            "invalid_state_namespace",
            "The replacement does not match its state owner or version.",
        ));
    }
    Ok(())
}

fn reference_failure(_: StateEnvelopeError) -> SafeFailure {
    state_failure(
        "invalid_state_references",
        "Capability state declares an empty blob locator or conflicting references to one locator.",
    )
}

impl Serialize for CapabilityState {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_seq(self.0.values())
    }
}

impl<'de> Deserialize<'de> for CapabilityState {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        Self::new(Vec::<Namespace>::deserialize(deserializer)?).map_err(de::Error::custom)
    }
}

/// Pure transformations of one owner's portable data. Storage access and live resource
/// acquisition are outside this contract. Initializing an absent namespace is opt-in.
pub trait StateCodec: Send + Sync {
    fn version(&self) -> u32;
    /// # Errors
    /// Reject data that does not satisfy this owner’s current payload contract.
    fn validate(&self, namespace: &Namespace) -> Result<(), SafeFailure>;

    /// # Errors
    /// Reject unsupported source versions and invalid data; the default rejects all migrations.
    fn migrate(&self, _namespace: &Namespace) -> Result<Namespace, SafeFailure> {
        Err(state_failure(
            "unsupported_state_version",
            "The owner does not support this state version.",
        ))
    }

    /// # Errors
    /// Return a safe state failure if initialization cannot produce a valid namespace.
    fn initialize(&self, _owner: &CapabilityId) -> Result<Option<Namespace>, SafeFailure> {
        Ok(None)
    }
}

pub(crate) struct FrozenCodec {
    version: u32,
    hooks: Arc<dyn StateCodec>,
}

impl FrozenCodec {
    pub(crate) fn new(hooks: Arc<dyn StateCodec>) -> Self {
        Self {
            version: hooks.version(),
            hooks,
        }
    }
}

pub(crate) fn state_failure(code: &str, message: &str) -> SafeFailure {
    failure(ErrorKind::StateOrIntegrity, code, message)
}
