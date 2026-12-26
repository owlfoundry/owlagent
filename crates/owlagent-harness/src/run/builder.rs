use std::{
    any::{Any, TypeId},
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};

use super::{
    HarnessRunResult, HarnessRunStream, LocalHost, RunBindings, RunInput, RunOverrides, RunStart,
    StreamTruncated, stream::start_typed,
};
use crate::{AgentDefinition, checkpoint::RestoreRequest, composition::DependencyValue};

/// One typed invocation. Defaults and dependencies are resolved when the Host is bound.
#[must_use]
pub struct RunBuilder<D, O, I = RunInput> {
    definition: AgentDefinition,
    input: I,
    dependencies: Option<D>,
    overrides: RunOverrides,
    output: std::marker::PhantomData<fn(O) -> O>,
}

impl<D: Any + Send + Sync, O: Any + Send + Sync, I> RunBuilder<D, O, I> {
    pub(crate) fn new(definition: AgentDefinition, input: I) -> Self {
        Self {
            definition,
            input,
            dependencies: None,
            overrides: RunOverrides::default(),
            output: std::marker::PhantomData,
        }
    }

    pub fn deps(mut self, dependencies: D) -> Self {
        self.dependencies = Some(dependencies);
        self
    }

    pub fn overrides(mut self, overrides: RunOverrides) -> Self {
        self.overrides = overrides;
        self
    }

    fn bind(
        self,
        bindings: RunBindings<'_>,
        start: impl FnOnce(I) -> RunStart,
    ) -> BoundInvocation<O> {
        let dependencies = self
            .dependencies
            .map(|deps| Arc::new(deps) as DependencyValue)
            .or_else(|| {
                (TypeId::of::<D>() == TypeId::of::<()>()
                    && self.definition.0.default_dependencies.is_none())
                .then(|| Arc::new(()) as DependencyValue)
            });
        BoundInvocation(start_typed(
            &self.definition,
            start(self.input),
            bindings,
            self.overrides,
            dependencies,
        ))
    }
}

impl<D: Any + Send + Sync, O: Any + Send + Sync> RunBuilder<D, O> {
    pub fn host(self, bindings: RunBindings<'_>) -> BoundInvocation<O> {
        self.bind(bindings, RunStart::Fresh)
    }

    pub fn embedded<'a>(self, host: impl Into<LocalHost<'a>>) -> BoundInvocation<O> {
        let bindings = host.into().bind(&self.definition);
        self.host(bindings)
    }
}

impl<D: Any + Send + Sync, O: Any + Send + Sync> RunBuilder<D, O, RestoreRequest> {
    /// Restore with current Host authority and an explicit predecessor selection.
    pub fn host(self, bindings: RunBindings<'_>) -> BoundInvocation<O> {
        self.bind(bindings, RunStart::Restore)
    }
}

/// A bound invocation can be awaited once or consumed as a stream.
#[must_use]
pub struct BoundInvocation<O>(HarnessRunStream<O>);

impl<O> BoundInvocation<O> {
    #[must_use]
    pub fn stream(self) -> HarnessRunStream<O> {
        self.0
    }
}

impl<O> Future for BoundInvocation<O> {
    type Output = Result<HarnessRunResult<O>, StreamTruncated>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.0.poll_result(cx)
    }
}
