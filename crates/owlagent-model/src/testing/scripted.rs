use std::{collections::VecDeque, sync::Mutex};

use crate::{
    CancellationToken, DispatchError, DispatchStream, EstablishError, GenerationAdmission, Model,
    ModelFuture, ModelProfile, ModelStream, ModelStreamRequest, PreparedModelRequest,
    ProviderMetadataUpdate, Transport, establish,
};

use super::{RequestInfo, fixture_dispatch_error, fixture_profile};

/// An explicit script item. Each admitted dispatch takes exactly one item.
#[derive(Debug)]
pub enum Turn {
    Stream {
        steps: Vec<Step>,
        eof_is_success: bool,
    },
    Reject(DispatchError),
}

impl From<Vec<Step>> for Turn {
    fn from(steps: Vec<Step>) -> Self {
        Self::Stream {
            steps,
            eof_is_success: false,
        }
    }
}

#[derive(Debug, Default)]
struct State {
    turns: VecDeque<Turn>,
    received: Vec<(PreparedModelRequest, RequestInfo)>,
}

/// Ordered dispatch fixtures. Pauses and source polls never hold the script lock.
#[derive(Debug)]
pub struct ScriptedModel {
    profile: ModelProfile,
    continuation_metadata: ProviderMetadataUpdate,
    state: Mutex<State>,
}

impl ScriptedModel {
    pub fn new(turns: impl IntoIterator<Item = Turn>) -> Self {
        Self {
            profile: fixture_profile(),
            continuation_metadata: ProviderMetadataUpdate::default(),
            state: Mutex::new(State {
                turns: turns.into_iter().collect(),
                received: Vec::new(),
            }),
        }
    }

    pub fn from_steps(turns: impl IntoIterator<Item = Vec<Step>>) -> Self {
        Self::new(turns.into_iter().map(Turn::from))
    }

    #[must_use]
    pub fn with_profile(mut self, profile: ModelProfile) -> Self {
        self.profile = profile;
        self
    }

    /// Supply explicit observations at establishment of each resumed stream.
    #[must_use]
    pub fn with_continuation_metadata(mut self, metadata: ProviderMetadataUpdate) -> Self {
        self.continuation_metadata = metadata;
        self
    }

    /// Returns the snapshots seen at the admitted dispatch boundary, including exhausted calls.
    ///
    /// # Panics
    /// Panics if the fixture state mutex was poisoned.
    #[must_use]
    pub fn received(&self) -> Vec<(PreparedModelRequest, RequestInfo)> {
        self.state
            .lock()
            .expect("scripted fixture lock")
            .received
            .clone()
    }
}

impl Model for ScriptedModel {
    fn profile(&self) -> &ModelProfile {
        &self.profile
    }

    fn stream<'a>(
        &'a self,
        request: ModelStreamRequest,
        admission: &'a dyn GenerationAdmission,
        cancel: CancellationToken,
    ) -> ModelFuture<'a, Result<ModelStream, EstablishError>> {
        Box::pin(establish(
            &self.profile,
            request,
            admission,
            cancel,
            Transport::InMemory,
            move |dispatch| async move {
                let continued = dispatch.continuation.is_some();
                let served =
                    (!continued).then(|| dispatch.prepared.profile().route.model_id.clone());
                let cancel = dispatch.cancel.clone();
                let turn = {
                    let mut state = self
                        .state
                        .lock()
                        .map_err(|_| fixture_dispatch_error("scripted_model_poisoned"))?;
                    let turn = u64::try_from(state.received.len())
                        .map_err(|_| fixture_dispatch_error("fixture_turn_overflow"))?;
                    let info = RequestInfo::from_dispatch(turn, &dispatch);
                    state.received.push((dispatch.prepared, info));
                    state
                        .turns
                        .pop_front()
                        .ok_or_else(|| fixture_dispatch_error("scripted_model_exhausted"))?
                };
                match turn {
                    Turn::Stream {
                        steps,
                        eof_is_success,
                    } => {
                        let mut stream =
                            DispatchStream::new(super::steps(steps, cancel), Transport::InMemory);
                        stream.served_id = served;
                        if continued {
                            stream.initial_metadata = self.continuation_metadata.clone();
                        }
                        stream.eof_is_success = eof_is_success;
                        Ok(stream)
                    }
                    Turn::Reject(error) => Err(error),
                }
            },
        ))
    }
}

/// One demand-driven action in an in-memory source.
#[derive(Debug)]
#[expect(
    clippy::large_enum_variant,
    reason = "direct construction of typed test-script events"
)]
pub enum Step {
    Emit(crate::ProviderEvent),
    Fail(owlagent_core::SafeFailure),
    Pause(super::StepWaiter),
    Truncate,
}
