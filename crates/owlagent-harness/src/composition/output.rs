use std::{any::Any, marker::PhantomData, sync::Arc};

use owlagent_core::BoxFuture;
use owlagent_core::{ErrorKind, SafeFailure};
use owlagent_model::ToolDefinition;
use serde_json::Value;

use crate::failure;

/// The model-facing declaration for the business output. The registered decoder and
/// validator implement local acceptance independently of the provider's projection.
#[derive(Clone, Debug, PartialEq)]
pub enum OutputSchema {
    Text,
    Json(Value),
    Tools {
        declarations: Vec<ToolDefinition>,
        forced_choice: Option<String>,
    },
}

/// A complete candidate in the selected representation. `Json(Value::Null)` is present.
#[derive(Clone, Debug, PartialEq)]
pub enum OutputCandidate {
    Text(String),
    Json(Value),
    Tool { name: String, arguments: Value },
}

/// An accepted owned business value, optionally accompanied by a public representation.
pub struct AcceptedOutput {
    value: Box<dyn Any + Send + Sync>,
    public_view: Option<Value>,
}

impl AcceptedOutput {
    #[must_use]
    pub fn get<O: Any>(&self) -> Option<&O> {
        self.value.downcast_ref()
    }

    #[must_use]
    pub fn public_view(&self) -> Option<&Value> {
        self.public_view.as_ref()
    }

    /// A mismatched view returns the original result, intact and still validated.
    ///
    /// # Errors
    /// Returns the unchanged accepted value when its type is not `O`.
    pub fn into_typed<O: Any>(self) -> Result<O, Self> {
        match self.value.downcast::<O>() {
            Ok(value) => Ok(*value),
            Err(value) => Err(Self {
                value,
                public_view: self.public_view,
            }),
        }
    }
}

/// Only a closed category, schema location and keyword, or an authorized hint reach the model.
#[derive(Debug)]
pub struct Correction {
    pub(crate) failure: Box<SafeFailure>,
    category: &'static str,
    hint: Option<String>,
}
impl Correction {
    /// The caller authorizes the hint for disclosure to the serving model.
    pub fn model_safe(hint: impl Into<String>) -> Self {
        Self {
            failure: Box::new(failure(
                ErrorKind::OutputOrLimit,
                "output_business_rule",
                "The output did not satisfy a business rule.",
            )),
            category: "business_rule",
            hint: Some(hint.into()),
        }
    }
    pub(crate) fn prompt(&self) -> String {
        serde_json::json!({"error": self.category, "hint": self.hint.as_deref().unwrap_or("Return one corrected answer matching the output contract.")}).to_string()
    }
}
#[derive(Debug)]
pub enum OutputIssue {
    Correct(Correction),
    Fatal(SafeFailure),
}
impl OutputIssue {
    pub(crate) fn validation(error: SafeFailure) -> Self {
        if error.kind != ErrorKind::OutputOrLimit
            || error
                .effect
                .is_some_and(|effect| effect != owlagent_core::EffectDisposition::NotDispatched)
            || !matches!(
                error.retry_hint,
                None | Some(owlagent_core::RetryHint::Retry)
            )
        {
            return Self::Fatal(error);
        }
        let category = match error.code.as_str() {
            "invalid_output_representation" => "invalid_representation",
            "output_missing" => "missing_output",
            _ => "schema_mismatch",
        };
        Self::Correct(Correction {
            failure: Box::new(error),
            category,
            hint: None,
        })
    }
    pub(crate) fn into_failure(self) -> SafeFailure {
        match self {
            Self::Correct(c) => *c.failure,
            Self::Fatal(error) => error,
        }
    }
}
impl From<SafeFailure> for OutputIssue {
    fn from(error: SafeFailure) -> Self {
        Self::Fatal(error)
    }
}

type Accept = dyn Fn(OutputCandidate) -> BoxFuture<'static, Result<AcceptedOutput, OutputIssue>>
    + Send
    + Sync;

/// Structured output projection selected at definition time.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum JsonProjection {
    #[default]
    NativeSchema,
    Prompted,
    NativeSchemaOrPrompted,
}

pub(crate) struct ErasedOutputContract {
    pub(crate) projection: JsonProjection,
    pub(crate) allow_auto_output_tool: bool,
    pub(crate) schema: OutputSchema,
    pub(crate) invalid_schema: bool,
    accept: Box<Accept>,
}

impl ErasedOutputContract {
    pub(crate) async fn accept(
        &self,
        candidate: Option<OutputCandidate>,
    ) -> Result<AcceptedOutput, OutputIssue> {
        let candidate = candidate
            .ok_or_else(|| {
                failure(
                    ErrorKind::OutputOrLimit,
                    "output_missing",
                    "No output candidate was supplied.",
                )
            })
            .map_err(OutputIssue::validation)?;
        let declared_tool = matches!((&self.schema, &candidate),
            (OutputSchema::Tools { declarations, .. }, OutputCandidate::Tool { name, arguments })
                if arguments.is_object() && declarations.iter().any(|tool| tool.name() == name));
        if !declared_tool
            && !matches!(
                (&self.schema, &candidate),
                (OutputSchema::Text, OutputCandidate::Text(_))
                    | (OutputSchema::Json(_), OutputCandidate::Json(_))
            )
        {
            return Err(OutputIssue::validation(failure(
                ErrorKind::OutputOrLimit,
                "output_representation_mismatch",
                "The candidate does not match the output representation.",
            )));
        }
        (self.accept)(candidate).await
    }
}

/// One schema, decoder and validator for both typed and erased callers.
///
/// The erased decoder returns the exact registered type.
///
/// ```compile_fail
/// use owlagent_harness::composition::OutputContract;
/// fn widen_output(value: OutputContract<for<'a> fn(&'a str)>) -> OutputContract<fn(&'static str)> {
///     value
/// }
/// ```
pub struct OutputContract<O> {
    pub(crate) erased: ErasedOutputContract,
    marker: PhantomData<fn(O) -> O>,
}

impl<O: Any + Send + Sync> OutputContract<O> {
    /// Register a custom decoder. The caller owns schema conformance and conversion.
    pub fn new(
        schema: OutputSchema,
        decode: impl Fn(OutputCandidate) -> Result<O, SafeFailure> + Send + Sync + 'static,
        validate: impl Fn(&O) -> Result<(), SafeFailure> + Send + Sync + 'static,
        public_view: impl Fn(&O) -> Option<Value> + Send + Sync + 'static,
    ) -> Self {
        Self::with_async_validator(
            schema,
            decode,
            move |value| {
                let validation = validate(value);
                Box::pin(std::future::ready(validation))
            },
            public_view,
        )
    }

    #[must_use]
    pub fn json_projection(mut self, projection: JsonProjection) -> Self {
        self.erased.projection = projection;
        self
    }

    /// Permit auto-choice when the otherwise compatible provider cannot force an output tool.
    #[must_use]
    pub fn allow_auto_output_tool(mut self) -> Self {
        self.erased.allow_auto_output_tool = true;
        self
    }

    pub fn with_async_validator(
        schema: OutputSchema,
        decode: impl Fn(OutputCandidate) -> Result<O, SafeFailure> + Send + Sync + 'static,
        validate: impl for<'a> Fn(&'a O) -> BoxFuture<'a, Result<(), SafeFailure>>
        + Send
        + Sync
        + 'static,
        public_view: impl Fn(&O) -> Option<Value> + Send + Sync + 'static,
    ) -> Self {
        Self::with_issues(
            schema,
            move |candidate| decode(candidate).map_err(OutputIssue::validation),
            move |value| {
                let check = validate(value);
                Box::pin(async move { check.await.map_err(OutputIssue::validation) })
            },
            public_view,
        )
    }

    /// Register a decoder and validator that explicitly distinguish correction from failure.
    pub fn with_issues(
        schema: OutputSchema,
        decode: impl Fn(OutputCandidate) -> Result<O, OutputIssue> + Send + Sync + 'static,
        validate: impl for<'a> Fn(&'a O) -> BoxFuture<'a, Result<(), OutputIssue>>
        + Send
        + Sync
        + 'static,
        public_view: impl Fn(&O) -> Option<Value> + Send + Sync + 'static,
    ) -> Self {
        let validators = Arc::new((decode, validate, public_view));
        Self {
            erased: ErasedOutputContract {
                schema,
                invalid_schema: false,
                projection: JsonProjection::default(),
                allow_auto_output_tool: false,
                accept: Box::new(move |candidate| {
                    let validators = Arc::clone(&validators);
                    Box::pin(async move {
                        let (decode, validate, public_view) = &*validators;
                        let value = decode(candidate)?;
                        validate(&value).await?;
                        Ok(AcceptedOutput {
                            public_view: public_view(&value),
                            value: Box::new(value),
                        })
                    })
                }),
            },
            marker: PhantomData,
        }
    }
}

impl OutputContract<String> {
    #[must_use]
    pub fn text() -> Self {
        Self::new(
            OutputSchema::Text,
            |candidate| match candidate {
                OutputCandidate::Text(text) => Ok(text),
                _ => unreachable!("representation checked by the contract"),
            },
            |_| Ok(()),
            |text| Some(Value::String(text.clone())),
        )
    }
}

impl<O: serde::de::DeserializeOwned + schemars::JsonSchema + Send + Sync + 'static>
    OutputContract<O>
{
    pub(crate) fn json(public_view: impl Fn(&O) -> Option<Value> + Send + Sync + 'static) -> Self {
        let schema = crate::schema::for_type::<O>();
        let validator = crate::schema::compile_local(&schema);
        let invalid_schema = validator.is_none();
        let mut contract = Self::with_issues(
            OutputSchema::Json(schema),
            move |candidate| {
                let OutputCandidate::Json(value) = candidate else {
                    unreachable!("representation checked by the contract");
                };
                let validator = validator
                    .as_ref()
                    .expect("schema checked when building the agent");
                if let Err(error) = validator.validate(&value) {
                    // Only the schema path and keyword are contract metadata. The instance
                    // path, error message and diagnostic details can contain model input.
                    return Err(OutputIssue::Correct(Correction {
                        failure: Box::new(invalid_json_output()),
                        category: "schema_mismatch",
                        hint: Some(format!(
                            "Correct the {} constraint at schema pointer {}.",
                            error.kind().keyword(),
                            error.schema_path()
                        )),
                    }));
                }
                serde_json::from_value(value)
                    .map_err(|_| OutputIssue::validation(invalid_json_output()))
            },
            |_| Box::pin(std::future::ready(Ok(()))),
            public_view,
        );
        contract.erased.invalid_schema = invalid_schema;
        contract
    }
}

fn invalid_json_output() -> SafeFailure {
    failure(
        ErrorKind::OutputOrLimit,
        "output_validation_failed",
        "The output does not match the declared JSON contract.",
    )
}
