use std::collections::BTreeSet;

use owlagent_core::{Content, ErrorKind, ResponsePart, RetryHint, SafeFailure};
use owlagent_model::OutputRequirement;
use serde::{
    Deserialize, Deserializer,
    de::{Error, MapAccess, SeqAccess, Visitor},
};

use crate::{
    composition::{AgentDefinition, JsonProjection, OutputCandidate, OutputSchema},
    failure,
};

pub(super) const CORRECTION_PROMPT: &str = "The previous answer did not satisfy the output contract. Return a corrected answer in the required format.";

pub(super) fn requirements(
    definition: &AgentDefinition,
) -> (OutputRequirement, Option<OutputRequirement>) {
    match definition.output_schema() {
        OutputSchema::Text => (OutputRequirement::Text, None),
        OutputSchema::Tools {
            declarations,
            forced_choice,
        } => (
            OutputRequirement::OutputTool {
                declarations: declarations.clone(),
                forced_choice: forced_choice.clone(),
            },
            (forced_choice.is_some() && definition.0.output.allow_auto_output_tool).then(|| {
                OutputRequirement::OutputTool {
                    declarations: declarations.clone(),
                    forced_choice: None,
                }
            }),
        ),
        OutputSchema::Json(schema) => {
            let native = || OutputRequirement::Native {
                schema: Some(schema.clone()),
            };
            let prompted = || OutputRequirement::Prompted {
                schema: schema.clone(),
            };
            match definition.0.output.projection {
                JsonProjection::NativeSchema => (native(), None),
                JsonProjection::Prompted => (prompted(), None),
                JsonProjection::NativeSchemaOrPrompted => (native(), Some(prompted())),
            }
        }
    }
}

pub(super) fn candidate(
    output: &OutputRequirement,
    parts: &[ResponsePart],
) -> Result<Option<OutputCandidate>, SafeFailure> {
    let mut text = parts.iter().filter_map(|part| match part {
        ResponsePart::Content(Content::Text(text)) => Some(text.as_str()),
        _ => None,
    });
    match output {
        OutputRequirement::Text => Ok(text.next().map(|first| {
            let mut value = first.to_owned();
            for part in text {
                value.push_str(part);
            }
            OutputCandidate::Text(value)
        })),
        OutputRequirement::Native { .. } => {
            let mut values = parts.iter().filter_map(|part| match part {
                ResponsePart::Content(Content::Structured { role, value }) if role == "output" => {
                    Some(value)
                }
                _ => None,
            });
            let value = values.next();
            if values.next().is_some() {
                return Err(invalid_output());
            }
            Ok(value.cloned().map(OutputCandidate::Json))
        }
        OutputRequirement::Prompted { .. } => {
            let Some(value) = text.next() else {
                return Ok(None);
            };
            if text.next().is_some() {
                return Err(invalid_output());
            }
            serde_json::from_str::<UniqueJson>(value).map_err(|_| invalid_output())?;
            serde_json::from_str(value)
                .map(|value| Some(OutputCandidate::Json(value)))
                .map_err(|_| invalid_output())
        }
        OutputRequirement::OutputTool { .. } => Ok(None),
    }
}

pub(super) fn correctable(error: &SafeFailure) -> bool {
    error.kind == ErrorKind::OutputOrLimit
        && error
            .effect
            .is_none_or(|effect| effect == owlagent_core::EffectDisposition::NotDispatched)
        && matches!(error.retry_hint, None | Some(RetryHint::Retry))
}

pub(super) fn malformed_native_json() -> SafeFailure {
    failure(
        ErrorKind::OutputOrLimit,
        "invalid_output_representation",
        "The provider completed the response, but the native output was not valid JSON.",
    )
}

fn invalid_output() -> SafeFailure {
    failure(
        ErrorKind::OutputOrLimit,
        "invalid_output_representation",
        "Expected a single complete answer in the declared output representation.",
    )
}

// Value's default decoder silently retains the last occurrence of a repeated object field.
// Check uniqueness separately from parsing the candidate so it uses the same numeric
// representation as native JSON, including if the host enables additional serde_json features.
struct UniqueJson;

impl<'de> Deserialize<'de> for UniqueJson {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct JsonVisitor;
        impl<'de> Visitor<'de> for JsonVisitor {
            type Value = UniqueJson;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("a JSON value without duplicate object fields")
            }

            fn visit_bool<E: Error>(self, _: bool) -> Result<Self::Value, E> {
                Ok(UniqueJson)
            }
            fn visit_i64<E: Error>(self, _: i64) -> Result<Self::Value, E> {
                Ok(UniqueJson)
            }
            fn visit_u64<E: Error>(self, _: u64) -> Result<Self::Value, E> {
                Ok(UniqueJson)
            }
            fn visit_f64<E: Error>(self, _: f64) -> Result<Self::Value, E> {
                Ok(UniqueJson)
            }
            fn visit_str<E: Error>(self, _: &str) -> Result<Self::Value, E> {
                Ok(UniqueJson)
            }
            fn visit_string<E: Error>(self, _: String) -> Result<Self::Value, E> {
                Ok(UniqueJson)
            }
            fn visit_unit<E: Error>(self) -> Result<Self::Value, E> {
                Ok(UniqueJson)
            }

            fn visit_seq<A: SeqAccess<'de>>(self, mut values: A) -> Result<Self::Value, A::Error> {
                while values.next_element::<UniqueJson>()?.is_some() {}
                Ok(UniqueJson)
            }

            fn visit_map<A: MapAccess<'de>>(self, mut fields: A) -> Result<Self::Value, A::Error> {
                let mut names = BTreeSet::new();
                while let Some((name, UniqueJson)) = fields.next_entry::<String, UniqueJson>()? {
                    if !names.insert(name) {
                        return Err(Error::custom("duplicate JSON field"));
                    }
                }
                Ok(UniqueJson)
            }
        }
        deserializer.deserialize_any(JsonVisitor)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::Value;

    #[test]
    fn prompted_output_rejects_ambiguous_documents_and_preserves_json_null() {
        let output = OutputRequirement::Prompted {
            schema: Value::Bool(true),
        };
        let make = |text: &str| ResponsePart::Content(Content::Text(text.into()));
        for invalid in ["null null", "[1]junk", r#"{"a":[{"b":1,"b":2}]}"#] {
            assert!(candidate(&output, &[make(invalid)]).is_err());
        }
        assert!(candidate(&output, &[make("{"), make("}")]).is_err());
        assert_eq!(
            candidate(&output, &[make("null")]).unwrap(),
            Some(OutputCandidate::Json(Value::Null))
        );
    }
}
