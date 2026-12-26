mod barrier;
mod function_model;
mod schema;
mod scripted;
mod test_model;

use std::{collections::BTreeSet, vec};

use futures_core::Stream;
use owlagent_core::{ErrorKind, ModelAttemptId, ModelCallId, ProviderOrigin, ResponseId};

use crate::{
    CancellationToken, DispatchDisposition, DispatchError, DispatchRequest, ModelProfile,
    ModelProfileOverride, ModelRoute, ProviderEvent, Support, failure,
};

pub use barrier::{StepBarrier, StepWaiter};
pub use function_model::FunctionModel;
pub use schema::{SchemaFixtureError, generate_schema_value};
pub use scripted::{ScriptedModel, Step, Turn};
pub use test_model::{CallTools, TestFault, TestModel};

#[derive(Clone, Debug)]
pub struct RequestInfo {
    pub turn: u64,
    pub profile: ModelProfile,
    pub attempt_id: ModelAttemptId,
    pub call_id: ModelCallId,
    pub response_id: ResponseId,
    pub cancel: CancellationToken,
}

impl RequestInfo {
    fn from_dispatch(turn: u64, request: &DispatchRequest) -> Self {
        Self {
            turn,
            profile: request.prepared.profile().clone(),
            attempt_id: request.binding.attempt.clone(),
            call_id: request.call_id.clone(),
            response_id: request.binding.response.clone(),
            cancel: request.cancel.clone(),
        }
    }
}

/// Deliberately simple in-memory profile. Fixtures can override it to test negative capabilities.
#[must_use]
pub fn fixture_profile() -> ModelProfile {
    let route = ModelRoute {
        scope: "testing".into(),
        dialect: "fixture".into(),
        model_id: "test-model".into(),
        origin: ProviderOrigin {
            adapter: "testing".into(),
            api_family: "fixture".into(),
            endpoint_or_deployment: "in-memory".into(),
            account: None,
            model: Some("test-model".into()),
            session: None,
        },
    };
    ModelProfile::new(
        route,
        &ModelProfileOverride {
            in_memory: Some(Support::Yes),
            instruction_roles: Some(BTreeSet::from(["system".into(), "developer".into()])),
            function_tools: Some(Support::Yes),
            parallel_tools: Some(Support::Yes),
            tool_choice: Some(Support::Yes),
            native_json_object: Some(Support::Yes),
            native_json_schema: Some(Support::Yes),
            output_tool: Some(Support::Yes),
            forced_output_choice: Some(Support::Yes),
            predecessor: Some(Support::Yes),
            reasoning_replay: Some(Support::Yes),
            ..ModelProfileOverride::default()
        },
        &ModelProfileOverride::default(),
    )
}

fn fixture_dispatch_error(code: &str) -> DispatchError {
    DispatchError {
        cause: None,
        failure: Box::new(failure(
            ErrorKind::ModelOrTransport,
            code,
            "In-memory Model fixture could not produce a turn.",
        )),
        disposition: DispatchDisposition::NeverStarted,
    }
}

fn steps(
    steps: Vec<Step>,
    cancel: CancellationToken,
) -> impl Stream<Item = ProviderEvent> + Send + 'static {
    futures_util::stream::unfold(
        Some((steps.into_iter(), cancel)),
        |state: Option<(vec::IntoIter<Step>, CancellationToken)>| async move {
            let (mut steps, cancel) = state?;
            for step in steps.by_ref() {
                match step {
                    Step::Emit(event) => return Some((event, Some((steps, cancel)))),
                    Step::Fail(failure) => {
                        return Some((ProviderEvent::Interrupted(failure), None));
                    }
                    Step::Truncate => return None,
                    Step::Pause(waiter) => {
                        if !waiter.wait(&cancel).await {
                            return Some((
                                ProviderEvent::Interrupted(failure(
                                    ErrorKind::CapabilityOrLifecycle,
                                    "fixture_pause_abandoned",
                                    "In-memory stream pause was abandoned.",
                                )),
                                None,
                            ));
                        }
                    }
                }
            }
            None
        },
    )
}
