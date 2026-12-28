use std::{
    any::{Any, TypeId},
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};

use super::{
    EmbeddedHost, RunBindings, RunInput, RunOverrides, RunResult, RunStart, RunStream,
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

    pub fn embedded<'a>(self, host: impl Into<EmbeddedHost<'a>>) -> BoundInvocation<O> {
        let bindings = host.into().bind();
        self.host(bindings)
    }
}

impl<D: Any + Send + Sync, O: Any + Send + Sync> RunBuilder<D, O, RestoreRequest> {
    /// Restore with current Host authority and an explicit predecessor selection.
    pub fn host(self, bindings: RunBindings<'_>) -> BoundInvocation<O> {
        self.bind(bindings, RunStart::Restore)
    }
}

/// A duplex invocation that requires explicit Host bindings.
#[cfg(feature = "realtime")]
#[must_use]
pub struct LiveRunBuilder<D, O, I = RunInput> {
    run: RunBuilder<D, O, I>,
    model: Arc<dyn owlagent_model::realtime::RealtimeModel>,
    desktop: Option<crate::realtime::LiveDesktopConfig>,
    options: super::realtime::LiveOptions,
}

#[cfg(feature = "realtime")]
impl<D: Any + Send + Sync, O: Any + Send + Sync> LiveRunBuilder<D, O> {
    pub(crate) fn new(
        definition: AgentDefinition,
        input: RunInput,
        model: Arc<dyn owlagent_model::realtime::RealtimeModel>,
    ) -> Self {
        Self {
            run: RunBuilder::new(definition, input),
            model,
            desktop: None,
            options: super::realtime::LiveOptions::default(),
        }
    }

    /// Start a new socket from an authorized closed continuation.
    pub fn resume(self, request: RestoreRequest) -> LiveRunBuilder<D, O, RestoreRequest> {
        let RunBuilder {
            definition,
            dependencies,
            overrides,
            ..
        } = self.run;
        LiveRunBuilder {
            run: RunBuilder {
                definition,
                input: request,
                dependencies,
                overrides,
                output: std::marker::PhantomData,
            },
            model: self.model,
            desktop: self.desktop,
            options: self.options,
        }
    }
}

#[cfg(feature = "realtime")]
impl<D: Any + Send + Sync, O: Any + Send + Sync, I> LiveRunBuilder<D, O, I> {
    pub fn deps(mut self, dependencies: D) -> Self {
        self.run = self.run.deps(dependencies);
        self
    }

    pub fn overrides(mut self, overrides: RunOverrides) -> Self {
        self.run = self.run.overrides(overrides);
        self
    }

    pub fn input_audio(mut self, value: owlagent_model::realtime::RealtimeAudioFormat) -> Self {
        self.options.input_audio = Some(value);
        self
    }

    pub fn input_transcription(mut self, value: bool) -> Self {
        self.options.input_transcription = Some(value);
        self
    }

    pub fn truncation(mut self, value: owlagent_model::realtime::RealtimeTruncation) -> Self {
        self.options.truncation = Some(value);
        self
    }

    pub fn reconnect(mut self, value: owlagent_model::realtime::ReconnectPolicy) -> Self {
        self.options.reconnect = Some(value);
        self
    }
    pub fn desktop(mut self, config: crate::realtime::LiveDesktopConfig) -> Self {
        self.desktop = Some(config);
        self
    }
}

#[cfg(feature = "realtime")]
impl<D: Any + Send + Sync, O: Any + Send + Sync> LiveRunBuilder<D, O, RestoreRequest> {
    pub fn host(self, bindings: RunBindings<'_>) -> crate::realtime::LiveSession<O> {
        let (start, handle) =
            super::realtime::LiveStart::new(self.model, self.desktop, self.options);
        let invocation = self.run.bind(bindings, |request| {
            RunStart::RealtimeRestore(request, start)
        });
        crate::realtime::LiveSession::new(invocation.stream(), handle)
    }
}

#[cfg(feature = "realtime")]
impl<D: Any + Send + Sync, O: Any + Send + Sync> LiveRunBuilder<D, O> {
    pub fn host(self, bindings: RunBindings<'_>) -> crate::realtime::LiveSession<O> {
        let (start, handle) =
            super::realtime::LiveStart::new(self.model, self.desktop, self.options);
        let invocation = self
            .run
            .bind(bindings, |input| RunStart::Realtime(input, start));
        crate::realtime::LiveSession::new(invocation.stream(), handle)
    }
}

/// A bound invocation can be awaited once or consumed as a stream.
#[must_use]
pub struct BoundInvocation<O>(RunStream<O>);

impl<O> BoundInvocation<O> {
    #[must_use]
    pub fn stream(self) -> RunStream<O> {
        self.0
    }
}

impl<O> Future for BoundInvocation<O> {
    type Output = Result<RunResult<O>, StreamTruncated>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.0.poll_result(cx)
    }
}
