use std::num::NonZeroUsize;

use owlagent_core::{CallKey, Message, RequestPart, ResponsePart, SafeFailure, UsageUpdate};
use serde_json::{Value, json};

use crate::{
    CancellationToken, DispatchDisposition, DispatchError, DispatchStream, EstablishError,
    FinishReason, GenerationAdmission, Model, ModelFuture, ModelProfile, ModelProfileOverride,
    ModelStream, ModelStreamRequest, OutputRequirement, PartDelta, PartId, PartKind, PartValue,
    PreparedModelRequest, ProviderEvent, SuspensionRequirements, ToolChoice, ToolDefinition,
    Transport, establish,
};

use super::{Step, fixture_dispatch_error, fixture_profile, generate_schema_value, steps};

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub enum CallTools {
    #[default]
    All,
    Selected(Vec<String>),
    None,
}

#[derive(Clone, Debug)]
pub enum TestFault {
    Refuse(SafeFailure),
    Interrupt {
        after_events: usize,
        failure: SafeFailure,
    },
    Truncate {
        after_events: usize,
    },
    Suspend {
        after_events: usize,
        requirements: SuspensionRequirements,
    },
}

/// Deterministic synthetic Model for testing the same projection and admission path as adapters.
#[derive(Clone, Debug)]
pub struct TestModel {
    profile: ModelProfile,
    call_tools: CallTools,
    seed: u64,
    output: Option<Value>,
    chunk_chars: NonZeroUsize,
    usage: Vec<UsageUpdate>,
    fault: Option<TestFault>,
}

impl Default for TestModel {
    fn default() -> Self {
        Self {
            profile: fixture_profile(),
            call_tools: CallTools::All,
            seed: 0,
            output: None,
            chunk_chars: NonZeroUsize::new(8).expect("nonzero default"),
            usage: Vec::new(),
            fault: None,
        }
    }
}

impl TestModel {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }
    #[must_use]
    pub fn call_tools(mut self, choice: CallTools) -> Self {
        self.call_tools = choice;
        self
    }
    #[must_use]
    pub fn seed(mut self, seed: u64) -> Self {
        self.seed = seed;
        self
    }
    #[must_use]
    pub fn custom_output(mut self, output: Value) -> Self {
        self.output = Some(output);
        self
    }
    #[must_use]
    pub fn chunk_chars(mut self, chunk: NonZeroUsize) -> Self {
        self.chunk_chars = chunk;
        self
    }
    #[must_use]
    pub fn profile_override(mut self, profile: &ModelProfileOverride) -> Self {
        self.profile.capabilities.declare(profile);
        self
    }
    #[must_use]
    pub fn usage(mut self, reports: Vec<UsageUpdate>) -> Self {
        self.usage = reports;
        self
    }
    #[must_use]
    pub fn fault_at(mut self, fault: TestFault) -> Self {
        self.fault = Some(fault);
        self
    }

    fn generate(&self, request: &PreparedModelRequest) -> Result<Vec<Step>, DispatchError> {
        if let Some(TestFault::Refuse(failure)) = &self.fault {
            return Err(DispatchError {
                cause: None,
                failure: Box::new(failure.clone()),
                disposition: DispatchDisposition::NeverStarted,
            });
        }
        let mut events = Vec::new();
        let reason = if let Some(call) = retry_target(request) {
            let (tool, output) = resolve_retry(request, call)?;
            self.call(&mut events, 0, tool, output)?;
            if output {
                FinishReason::Stop
            } else {
                FinishReason::ToolRequest
            }
        } else {
            let tools = self.select_tools(request)?;
            if has_tool_reply(request) || tools.is_empty() {
                self.output(&mut events, request.output())?;
                FinishReason::Stop
            } else {
                for (index, tool) in tools.into_iter().enumerate() {
                    let id = u32::try_from(index)
                        .map_err(|_| fixture_dispatch_error("fixture_part_overflow"))?;
                    self.call(&mut events, id, tool, false)?;
                }
                FinishReason::ToolRequest
            }
        };
        events.extend(
            self.usage
                .iter()
                .cloned()
                .map(|usage| Step::Emit(ProviderEvent::Usage(usage))),
        );
        events.push(Step::Emit(ProviderEvent::Finished {
            reason,
            safe_detail: None,
        }));
        let fault = match self.fault.clone() {
            Some(TestFault::Interrupt {
                after_events,
                failure,
            }) => Some((after_events, Step::Fail(failure))),
            Some(TestFault::Truncate { after_events }) => Some((after_events, Step::Truncate)),
            Some(TestFault::Suspend {
                after_events,
                requirements,
            }) => Some((
                after_events,
                Step::Emit(ProviderEvent::Suspended(requirements)),
            )),
            _ => None,
        };
        if let Some((after, step)) = fault {
            events.truncate(after.min(events.len() - 1));
            events.push(step);
        }
        Ok(events)
    }

    fn select_tools<'a>(
        &self,
        request: &'a PreparedModelRequest,
    ) -> Result<Vec<&'a ToolDefinition>, DispatchError> {
        let forced_output = matches!(
            request.output(),
            OutputRequirement::OutputTool {
                forced_choice: Some(_),
                ..
            }
        );
        let eligible = |tool: &&ToolDefinition| !forced_output && eligible_function(request, tool);
        let visible: Vec<_> = request.tools().iter().filter(eligible).collect();
        match &self.call_tools {
            CallTools::All => Ok(visible),
            CallTools::None => Ok(Vec::new()),
            CallTools::Selected(names) => {
                let mut selected = Vec::with_capacity(names.len());
                for name in names {
                    let tool = visible
                        .iter()
                        .find(|tool| tool.name() == name)
                        .copied()
                        .ok_or_else(|| fixture_dispatch_error("unknown_or_hidden_fixture_tool"))?;
                    if selected.contains(&tool) {
                        return Err(fixture_dispatch_error("duplicate_fixture_tool"));
                    }
                    selected.push(tool);
                }
                Ok(selected)
            }
        }
    }

    fn call(
        &self,
        events: &mut Vec<Step>,
        id: PartId,
        tool: &ToolDefinition,
        output: bool,
    ) -> Result<(), DispatchError> {
        let kind = if output {
            PartKind::OutputCall {
                name: tool.name().to_owned(),
                provider_call_id: None,
            }
        } else {
            PartKind::FunctionCall {
                name: tool.name().to_owned(),
                provider_call_id: None,
            }
        };
        let custom = output.then_some(self.output.as_ref()).flatten();
        let generated = custom.cloned().map_or_else(
            || {
                self.fixture(
                    tool.input_schema()
                        .ok_or_else(|| fixture_dispatch_error("missing_function_schema"))?,
                    id,
                )
            },
            Ok,
        )?;
        let raw = generated.to_string();
        Self::emit(events, ProviderEvent::PartStart { id, kind });
        self.chunks(events, id, &raw, PartDelta::Arguments);
        Self::emit(events, ProviderEvent::PartEnd { id, value: None });
        Ok(())
    }

    fn output(
        &self,
        events: &mut Vec<Step>,
        requirement: &OutputRequirement,
    ) -> Result<(), DispatchError> {
        let id = 0;
        match requirement {
            OutputRequirement::Text => {
                let text = self.output.as_ref().map_or_else(
                    || format!("Test response {}", self.seed),
                    |value| {
                        value
                            .as_str()
                            .map_or_else(|| value.to_string(), str::to_owned)
                    },
                );
                self.text(events, &text);
            }
            OutputRequirement::Prompted { schema } => {
                let value = self
                    .output
                    .clone()
                    .map_or_else(|| self.fixture(schema, id), Ok)?;
                self.text(events, &value.to_string());
            }
            OutputRequirement::Native { schema } => {
                let value = self.output.clone().map_or_else(
                    || {
                        schema
                            .as_ref()
                            .map_or_else(|| Ok(json!({})), |schema| self.fixture(schema, id))
                    },
                    Ok,
                )?;
                Self::emit(
                    events,
                    ProviderEvent::PartStart {
                        id,
                        kind: PartKind::Structured {
                            role: "output".into(),
                        },
                    },
                );
                Self::emit(
                    events,
                    ProviderEvent::PartEnd {
                        id,
                        value: Some(PartValue::Json(value)),
                    },
                );
            }
            OutputRequirement::OutputTool {
                declarations,
                forced_choice,
            } => {
                let tool = if let Some(choice) = forced_choice {
                    declarations.iter().find(|tool| tool.name() == choice)
                } else {
                    declarations.first()
                };
                self.call(
                    events,
                    id,
                    tool.ok_or_else(|| fixture_dispatch_error("missing_fixture_output_tool"))?,
                    true,
                )?;
            }
        }
        Ok(())
    }

    fn fixture(&self, schema: &Value, id: PartId) -> Result<Value, DispatchError> {
        generate_schema_value(schema, self.seed.wrapping_add(u64::from(id)))
            .map_err(|_| fixture_dispatch_error("unsupported_schema_fixture"))
    }

    fn text(&self, events: &mut Vec<Step>, text: &str) {
        let id = 0;
        Self::emit(
            events,
            ProviderEvent::PartStart {
                id,
                kind: PartKind::Text,
            },
        );
        self.chunks(events, id, text, PartDelta::Text);
        Self::emit(events, ProviderEvent::PartEnd { id, value: None });
    }

    fn chunks(
        &self,
        events: &mut Vec<Step>,
        id: PartId,
        text: &str,
        delta: impl Fn(String) -> PartDelta,
    ) {
        let mut start = 0;
        for (index, (byte, _)) in text.char_indices().enumerate().skip(1) {
            if index % self.chunk_chars == 0 {
                Self::emit(
                    events,
                    ProviderEvent::PartDelta {
                        id,
                        delta: delta(text[start..byte].to_owned()),
                    },
                );
                start = byte;
            }
        }
        if !text.is_empty() {
            Self::emit(
                events,
                ProviderEvent::PartDelta {
                    id,
                    delta: delta(text[start..].to_owned()),
                },
            );
        }
    }

    fn emit(events: &mut Vec<Step>, event: ProviderEvent) {
        events.push(Step::Emit(event));
    }
}

impl Model for TestModel {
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
                let events = self.generate(&dispatch.prepared)?;
                let mut stream =
                    DispatchStream::new(steps(events, dispatch.cancel), Transport::InMemory);
                stream.served_id = Some(dispatch.binding.route.model_id);
                Ok(stream)
            },
        ))
    }
}

fn has_tool_reply(request: &PreparedModelRequest) -> bool {
    for message in request.history().messages.iter().rev() {
        if let Message::Request(request) = message {
            for part in request.parts.iter().rev() {
                match part {
                    RequestPart::ToolReturn(_) => return true,
                    RequestPart::UserInput { .. } => return false,
                    _ => (),
                }
            }
        }
    }
    false
}

fn retry_target(request: &PreparedModelRequest) -> Option<&CallKey> {
    let Message::Request(request) = request.history().messages.last()? else {
        return None;
    };
    request.parts.iter().rev().find_map(|part| match part {
        RequestPart::RetryPrompt {
            call: Some(call), ..
        } => Some(call),
        _ => None,
    })
}

fn resolve_retry<'a>(
    request: &'a PreparedModelRequest,
    key: &CallKey,
) -> Result<(&'a ToolDefinition, bool), DispatchError> {
    let missing = || fixture_dispatch_error("unknown_or_hidden_fixture_retry_target");
    let target = request
        .history()
        .messages
        .iter()
        .find_map(|message| match message {
            Message::Response(response) if response.id == key.response_id => {
                response.parts.iter().find_map(|part| match part {
                    ResponsePart::ToolCall(part) if &part.key == key => {
                        Some((&part.tool_name, false))
                    }
                    ResponsePart::OutputCall(part) if &part.key == key => {
                        Some((&part.output_name, true))
                    }
                    _ => None,
                })
            }
            _ => None,
        })
        .ok_or_else(missing)?;
    let tools = if target.1 {
        let OutputRequirement::OutputTool {
            declarations,
            forced_choice,
        } = request.output()
        else {
            return Err(missing());
        };
        if forced_choice
            .as_ref()
            .is_some_and(|choice| choice != target.0)
        {
            return Err(missing());
        }
        declarations
    } else {
        request.tools()
    };
    let tool = tools
        .iter()
        .find(|tool| tool.name() == target.0 && (target.1 || eligible_function(request, tool)))
        .ok_or_else(missing)?;
    Ok((tool, target.1))
}

fn eligible_function(request: &PreparedModelRequest, tool: &ToolDefinition) -> bool {
    matches!(
        tool,
        ToolDefinition::Function {
            defer_loading: false,
            ..
        }
    ) && match &request.settings().tool_choice {
        Some(ToolChoice::None) => false,
        Some(ToolChoice::Named(name)) => name == tool.name(),
        Some(ToolChoice::Auto | ToolChoice::Required) | None => true,
    }
}
