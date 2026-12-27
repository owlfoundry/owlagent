use owlagent_core::SafeFailure;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use super::{
    ExternalContract, ExternalDelivery, ExternalResult, ToolDeclaration, ToolSource, Toolset,
    registration::validation_failure,
};
use crate::capability::{Capability, CapabilityId};

/// Exposes `ask_user_question` and, by default, `ask_user_question_async`.
/// The Host submits a structured reply as [`ExternalResult::Answer`].
pub struct UserInteractionCapability {
    id: CapabilityId,
    asynchronous: bool,
}

impl Default for UserInteractionCapability {
    fn default() -> Self {
        Self {
            id: CapabilityId::new("owlagent.user_interaction"),
            asynchronous: true,
        }
    }
}

impl UserInteractionCapability {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Include the asynchronous tool. Disable it for blocking-only Hosts without a runtime.
    #[must_use]
    pub fn with_async(mut self, enabled: bool) -> Self {
        self.asynchronous = enabled;
        self
    }
}

impl Capability for UserInteractionCapability {
    fn id(&self) -> &CapabilityId {
        &self.id
    }

    fn bind(
        self: std::sync::Arc<Self>,
        _: crate::run::BindContext<'_>,
    ) -> Result<crate::capability::Binding, owlagent_core::SafeFailure> {
        Ok(crate::capability::Binding::default().with_hooks(self))
    }
}
impl crate::capability::BoundCapability for UserInteractionCapability {
    fn wraps(&self, _: crate::capability::HookPhase) -> bool {
        false
    }
    fn toolsets(self: std::sync::Arc<Self>) -> Vec<std::sync::Arc<dyn crate::tools::BoundToolset>> {
        vec![self]
    }
}
impl crate::tools::BoundToolset for UserInteractionCapability {
    fn id(&self) -> &'static str {
        "UserInteractionCapability"
    }
    fn prepare<'a>(
        &'a self,
        _: crate::capability::RunView<'a>,
    ) -> crate::capability::HookFuture<'a, crate::tools::Toolset> {
        let mut tools = Toolset::default().external(
            declaration(
                "ask_user_question",
                "Ask and wait for a structured user answer.",
            ),
            contract(),
            ExternalDelivery::Blocking,
        );
        if self.asynchronous {
            tools = tools.external(
                declaration(
                    "ask_user_question_async",
                    "Ask a structured question and continue without waiting.",
                ),
                contract(),
                ExternalDelivery::Asynchronous,
            );
        }
        Box::pin(std::future::ready(Ok(tools)))
    }
}

fn declaration(name: &str, description: &str) -> ToolDeclaration {
    let mut declaration = ToolDeclaration::new(
        name,
        json!({
            "type": "object", "required": ["question"], "additionalProperties": false,
            "properties": {
                "question": {"type": "string", "maxLength": 4096},
                "options": {"type": "array", "maxItems": 32, "items": {"type": "string", "maxLength": 256}},
                "min_selections": {"type": "integer", "minimum": 0, "maximum": 32},
                "max_selections": {"type": "integer", "minimum": 0, "maximum": 32},
                "allow_free_form": {"type": "boolean"}
            }
        }),
    );
    declaration.version = "1".into();
    declaration.description = Some(description.into());
    declaration.source = ToolSource::Named("owlagent.user_interaction".into());
    declaration
}

fn contract() -> ExternalContract {
    ExternalContract::new("1", json!({
        "type": "object", "additionalProperties": false,
        "properties": {
            "choices": {"type": "array", "maxItems": 32, "items": {"type": "string", "maxLength": 256}},
            "text": {"type": "string", "maxLength": 4096}
        }
    }), question, answer).with_public_input(Value::clone)
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Question {
    #[serde(rename = "question")]
    text: String,
    #[serde(default)]
    options: Vec<String>,
    min_selections: Option<usize>,
    max_selections: Option<usize>,
    #[serde(default)]
    allow_free_form: bool,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Answer {
    #[serde(default)]
    choices: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    text: Option<String>,
}

fn normalize(value: &mut String, limit: usize) -> Result<(), SafeFailure> {
    if value.chars().count() > limit {
        return Err(validation_failure());
    }
    *value = value.split_whitespace().collect::<Vec<_>>().join(" ");
    if value.is_empty() {
        return Err(validation_failure());
    }
    Ok(())
}

fn unique_labels(labels: &mut [String]) -> Result<(), SafeFailure> {
    if labels.len() > 32 {
        return Err(validation_failure());
    }
    let mut unique = std::collections::BTreeSet::new();
    for label in labels {
        normalize(label, 256)?;
        if !unique.insert(label) {
            return Err(validation_failure());
        }
    }
    Ok(())
}

fn question(value: Value) -> Result<Value, SafeFailure> {
    let mut question: Question = serde_json::from_value(value).map_err(|_| validation_failure())?;
    normalize(&mut question.text, 4096)?;
    unique_labels(&mut question.options)?;
    let max = question
        .max_selections
        .unwrap_or(usize::from(!question.options.is_empty()));
    let min = question
        .min_selections
        .unwrap_or(usize::from(!question.allow_free_form));
    if max > question.options.len() || min > max || (!question.allow_free_form && max == 0) {
        return Err(validation_failure());
    }
    question.min_selections = Some(min);
    question.max_selections = Some(max);
    serde_json::to_value(question).map_err(|_| validation_failure())
}

fn answer(arguments: &Value, result: &ExternalResult) -> Result<Value, SafeFailure> {
    let invalid = || super::deferred::deferred_failure("external_result_invalid");
    let ExternalResult::Answer(value) = result else {
        return Err(invalid());
    };
    let question: Question = serde_json::from_value(arguments.clone()).map_err(|_| invalid())?;
    let mut answer: Answer = serde_json::from_value(value.clone()).map_err(|_| invalid())?;
    unique_labels(&mut answer.choices).map_err(|_| invalid())?;
    if let Some(text) = &mut answer.text {
        if !question.allow_free_form || text.chars().count() > 4096 || text.trim().is_empty() {
            return Err(invalid());
        }
        *text = text.trim().to_owned();
    }
    if answer.choices.len() < question.min_selections.unwrap_or_default()
        || answer.choices.len() > question.max_selections.unwrap_or_default()
        || answer
            .choices
            .iter()
            .any(|choice| !question.options.contains(choice))
        || (answer.choices.is_empty() && answer.text.is_none())
    {
        return Err(invalid());
    }
    serde_json::to_value(answer).map_err(|_| invalid())
}
