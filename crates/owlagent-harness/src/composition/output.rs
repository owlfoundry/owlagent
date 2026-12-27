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

type Accept = dyn Fn(OutputCandidate) -> BoxFuture<'static, Result<AcceptedOutput, SafeFailure>>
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
    ) -> Result<AcceptedOutput, SafeFailure> {
        let candidate = candidate.ok_or_else(|| {
            failure(
                ErrorKind::OutputOrLimit,
                "output_missing",
                "No output candidate was supplied.",
            )
        })?;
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
            return Err(failure(
                ErrorKind::OutputOrLimit,
                "output_representation_mismatch",
                "The candidate does not match the output representation.",
            ));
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
        let mut contract = Self::new(
            OutputSchema::Json(schema),
            move |candidate| {
                let OutputCandidate::Json(value) = candidate else {
                    unreachable!("representation checked by the contract");
                };
                if !validator.as_ref().is_some_and(|validate| validate(&value)) {
                    return Err(invalid_json_output());
                }
                serde_json::from_value(value).map_err(|_| invalid_json_output())
            },
            |_| Ok(()),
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
