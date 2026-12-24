//! Drive the real composition and execution lifecycle with controlled Host bindings.
#[doc(hidden)]
pub mod benchmarks;
mod checkpoint;
mod execution;
mod host;
pub use checkpoint::{BlobFault, CutFault, TestCheckpointStore, TestCheckpoints};
pub use execution::{
    AdmitFault, ExecutionEvent, GateFault, TestExecution, TestInvocation, prepared_execution,
};
pub use host::{TestHost, TestHostEvidence, TestReporting};

use std::any::Any;

use owlagent_core::SafeFailure;
use owlagent_model::{
    AdmittedGeneration, GenerationAdmission, GenerationAdmissionRequest, ModelProfile,
};

use crate::{
    capability::{CapabilityState, PostRunSession},
    composition::{Agent, AgentDefinition},
    run::{
        BoundRun, BudgetUsage, EnteredRun, RunBindings, RunConfiguration, RunDisposition,
        RunOutcome, RunOverrides, bindings::GenerationGate,
    },
};

/// Staged test invocation. Consuming it enters the same owned binding used by the Run driver.
pub struct TestRunContext(BoundRun);

impl TestRunContext {
    /// # Errors
    /// Returns the binding failure from identity, authority, configuration, owner or state validation.
    pub fn bind(
        definition: &AgentDefinition,
        bindings: RunBindings<'_>,
        overrides: RunOverrides,
        previous: &CapabilityState,
    ) -> Result<Self, SafeFailure> {
        definition.bind(bindings, overrides, previous).map(Self)
    }

    /// # Errors
    /// Returns the same binding failures as [`Self::bind`].
    pub fn bind_typed<D: Any + Send + Sync, O: Any + Send + Sync>(
        agent: &Agent<D, O>,
        dependencies: D,
        bindings: RunBindings<'_>,
        overrides: RunOverrides,
        previous: &CapabilityState,
    ) -> Result<Self, SafeFailure> {
        Self::bind(
            agent.definition(),
            bindings.with_dependencies(dependencies),
            overrides,
            previous,
        )
    }

    #[must_use]
    pub fn configuration(&self) -> &RunConfiguration {
        &self.0.live.configuration
    }
    #[must_use]
    pub fn model_profile(&self) -> &ModelProfile {
        &self.0.live.model.profile
    }
    #[must_use]
    pub fn state(&self) -> &CapabilityState {
        &self.0.state
    }

    /// # Errors
    /// Returns the settled lifecycle, including any cleanup issues, if entry fails or is interrupted.
    pub async fn enter(self) -> Result<TestEnteredRun, TestRunOutcome> {
        self.0
            .enter()
            .await
            .map(TestEnteredRun)
            .map_err(TestRunOutcome)
    }
}

pub struct TestEnteredRun(EnteredRun);

impl TestEnteredRun {
    #[must_use]
    pub fn state(&self) -> &CapabilityState {
        self.0.state()
    }

    /// A recovery attempt borrows the original Run binding. No hook is re-entered.
    #[must_use]
    pub fn attempt(&self) -> TestAttempt<'_> {
        TestAttempt(&self.0)
    }

    pub async fn exit(self, disposition: RunDisposition) -> TestRunOutcome {
        TestRunOutcome(Box::new(self.0.exit(disposition).await))
    }
}

pub struct TestAttempt<'a>(&'a EnteredRun);

impl<'a> TestAttempt<'a> {
    #[must_use]
    pub fn deps<D: Any>(&self) -> Option<&'a D> {
        self.0.live().dependencies.downcast_ref()
    }
    #[must_use]
    pub fn configuration(&self) -> &RunConfiguration {
        &self.0.live().configuration
    }

    /// # Errors
    /// Returns a safe failure when local limits, live authority or the Host check deny the request.
    pub async fn admit_generation(
        &self,
        request: GenerationAdmissionRequest,
        usage: BudgetUsage,
    ) -> Result<AdmittedGeneration, SafeFailure> {
        GenerationGate {
            run: self.0.live(),
            model: &self.0.live().model,
            disclose: None,
            usage,
            expected: None,
        }
        .admit(request)
        .await
    }
}

pub struct TestRunOutcome(Box<RunOutcome>);

impl std::fmt::Debug for TestRunOutcome {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TestRunOutcome")
            .field("disposition", self.0.disposition())
            .field("cleanup_issues", &self.0.cleanup_issues())
            .finish_non_exhaustive()
    }
}

impl TestRunOutcome {
    #[must_use]
    pub fn outcome(&self) -> &RunOutcome {
        &self.0
    }

    /// Simulate terminal delivery. No invitation exists if delivery did not occur.
    #[must_use]
    pub fn settle(mut self, delivered: bool) -> (RunOutcome, Option<PostRunSession>) {
        let session = if delivered {
            self.0.delivered()
        } else {
            self.0.discard_delivery();
            None
        };
        (*self.0, session)
    }
}
