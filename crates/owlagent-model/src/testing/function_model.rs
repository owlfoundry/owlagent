use std::{
    fmt,
    sync::atomic::{AtomicU64, Ordering},
};

use futures_core::Stream;

use crate::{
    CancellationToken, DispatchStream, EstablishError, GenerationAdmission, Model, ModelFuture,
    ModelProfile, ModelStream, ModelStreamRequest, PreparedModelRequest, ProviderEvent,
    ProviderEventStream, Transport, establish,
};

use super::{RequestInfo, Step, fixture_dispatch_error, steps};

/// A deterministic Model whose source is supplied by an owned closure after admission.
pub struct FunctionModel {
    profile: ModelProfile,
    turn: AtomicU64,
    function: Box<dyn Fn(PreparedModelRequest, RequestInfo) -> ProviderEventStream + Send + Sync>,
}

impl fmt::Debug for FunctionModel {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FunctionModel")
            .field("profile", &self.profile)
            .finish_non_exhaustive()
    }
}

impl FunctionModel {
    pub fn new<S>(
        function: impl Fn(PreparedModelRequest, RequestInfo) -> S + Send + Sync + 'static,
    ) -> Self
    where
        S: Stream<Item = ProviderEvent> + Send + 'static,
    {
        Self {
            profile: super::fixture_profile(),
            turn: AtomicU64::new(0),
            function: Box::new(move |request, info| Box::pin(function(request, info))),
        }
    }

    pub fn from_steps(
        function: impl Fn(PreparedModelRequest, RequestInfo) -> Vec<Step> + Send + Sync + 'static,
    ) -> Self {
        Self::new(move |request, info| {
            let cancel = info.cancel.clone();
            steps(function(request, info), cancel)
        })
    }

    #[must_use]
    pub fn with_profile(mut self, profile: ModelProfile) -> Self {
        self.profile = profile;
        self
    }
}

impl Model for FunctionModel {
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
                let turn = self
                    .turn
                    .try_update(Ordering::Relaxed, Ordering::Relaxed, |value| {
                        value.checked_add(1)
                    })
                    .map_err(|_| fixture_dispatch_error("fixture_turn_overflow"))?;
                let info = RequestInfo::from_dispatch(turn, &dispatch);
                let served = info.profile.route.model_id.clone();
                let source = (self.function)(dispatch.prepared, info);
                let mut stream = DispatchStream::new(source, Transport::InMemory);
                stream.served_id = Some(served);
                Ok(stream)
            },
        ))
    }
}
