use owlagent_core::SafeFailure;
use owlagent_model::ModelFuture;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use super::{
    ExternalContract, ExternalDelivery, ExternalResult, ToolDeclaration, ToolSource, Toolset,
    registration::validation_failure,
};
use crate::{
    capability::{Capability, CapabilityId},
    run::{AgentContext, StepFacts},
};

pub struct UserInteraction {
    id: CapabilityId,
}

impl Default for UserInteraction {
    fn default() -> Self {
        Self {
            id: CapabilityId::new("owlagent.user_interaction"),
        }
    }
}

impl UserInteraction {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }
}

impl Capability for UserInteraction {
    fn id(&self) -> &CapabilityId {
        &self.id
    }

    fn prepare_tools<'a>(
        &'a self,
        _context: AgentContext<'a>,
        _facts: &'a StepFacts,
    ) -> ModelFuture<'a, Result<Vec<Toolset>, SafeFailure>> {
        Box::pin(std::future::ready(Ok(vec![
            Toolset::default()
                .external(
                    declaration(
                        "ask_user_question",
                        "Ask and wait for a structured user answer.",
                    ),
                    contract(),
                    ExternalDelivery::Blocking,
                )
                .external(
                    declaration(
                        "ask_user_question_async",
                        "Ask a structured question and continue without waiting.",
                    ),
                    contract(),
                    ExternalDelivery::Asynchronous,
                ),
        ])))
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
    let ExternalResult::Answer(value) = result else {
        return Err(validation_failure());
    };
    let question: Question =
        serde_json::from_value(arguments.clone()).map_err(|_| validation_failure())?;
    let mut answer: Answer =
        serde_json::from_value(value.clone()).map_err(|_| validation_failure())?;
    unique_labels(&mut answer.choices)?;
    if let Some(text) = &mut answer.text {
        if !question.allow_free_form {
            return Err(validation_failure());
        }
        normalize(text, 4096)?;
    }
    if answer.choices.len() < question.min_selections.unwrap_or_default()
        || answer.choices.len() > question.max_selections.unwrap_or_default()
        || answer
            .choices
            .iter()
            .any(|choice| !question.options.contains(choice))
        || (answer.choices.is_empty() && answer.text.is_none())
    {
        return Err(validation_failure());
    }
    serde_json::to_value(answer).map_err(|_| validation_failure())
}
