use std::{
    any::{Any, TypeId},
    marker::PhantomData,
    sync::Arc,
    time::Duration,
};

use owlagent_core::BoxFuture;
use owlagent_core::{Content, ErrorKind, SafeFailure};
use owlagent_model::{CancellationToken, Strictness, ToolDefinition};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::Value;

use crate::{composition::DependencyValue, failure};

use super::{
    DeferWhen, ExternalContract, ExternalDelivery, IntoToolOutput, OrderingPolicy, PermissionMode,
    ToolCallContext,
};

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct ToolGroup {
    pub name: String,
    pub description: String,
}

/// Provider presentation does not change policy identity.
#[derive(Clone, Debug, Default, Serialize)]
pub struct ToolPresentation {
    pub rename: Option<String>,
    pub prefix: String,
    pub group: Option<ToolGroup>,
    pub instructions: Option<String>,
}

#[derive(Clone, Debug, Default, Serialize)]
pub enum ToolSource {
    #[default]
    Native,
    Named(String),
    Mcp(String),
}

/// Source of model-facing definitions; independent of permission to execute the target.
#[derive(
    Clone, Copy, Debug, Default, Eq, PartialEq, Ord, PartialOrd, Serialize, serde::Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum DefinitionAuthority {
    None,
    User,
    #[default]
    Operator,
}

/// Only trusted declarations and overrides may provide this metadata.
#[derive(Clone, Debug)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "independent trusted opt-ins are not a state machine"
)]
#[non_exhaustive]
pub struct ToolDeclaration {
    pub name: String,
    pub source: ToolSource,
    pub authority: DefinitionAuthority,
    #[cfg(feature = "codeact")]
    pub codeact: crate::capability::codeact::CodeActToolPolicy,
    pub managed_id: Option<String>,
    pub superseded_by_tool_ids: Vec<String>,
    pub version: String,
    pub schema: Value,
    pub description: Option<String>,
    pub metadata: std::collections::BTreeMap<String, Value>,
    pub return_schema: Option<Value>,
    pub approval_required: bool,
    pub strict: Strictness,
    pub defer_loading: bool,
    pub presentation: ToolPresentation,
    pub permission: PermissionMode,
    pub review: Option<super::ReviewRule>,
    pub grant: Option<String>,
    pub defer: bool,
    pub ordering: OrderingPolicy,
    pub transferable: bool,
    pub release_after: Option<Duration>,
    pub retry_limit: u32,
    pub required: bool,
    pub supports_object_refs: bool,
    pub max_dispatch_bytes: Option<usize>,
    pub max_result_bytes: usize,
}

impl ToolDeclaration {
    #[must_use]
    pub fn new(name: impl Into<String>, schema: Value) -> Self {
        Self {
            name: name.into(),
            source: ToolSource::Native,
            authority: DefinitionAuthority::Operator,
            #[cfg(feature = "codeact")]
            codeact: crate::capability::codeact::CodeActToolPolicy::Excluded,
            managed_id: None,
            superseded_by_tool_ids: Vec::new(),
            version: String::new(),
            schema,
            description: None,
            metadata: std::collections::BTreeMap::default(),
            return_schema: None,
            approval_required: false,
            strict: Strictness::Auto,
            defer_loading: false,
            presentation: ToolPresentation::default(),
            permission: PermissionMode::Inherit,
            review: None,
            grant: None,
            defer: false,
            ordering: OrderingPolicy::Independent,
            transferable: false,
            release_after: None,
            retry_limit: 2,
            required: false,
            supports_object_refs: false,
            max_dispatch_bytes: None,
            max_result_bytes: 64 * 1024,
        }
    }

    #[must_use]
    pub fn description(mut self, description: impl Into<String>) -> Self {
        self.description = Some(description.into());
        self
    }

    #[cfg(feature = "codeact")]
    #[must_use]
    pub fn codeact(mut self, policy: super::CodeActToolPolicy) -> Self {
        self.codeact = policy;
        self
    }

    pub(crate) fn projection(&self, name: String) -> ToolDefinition {
        ToolDefinition::Function {
            name,
            description: self.description.clone(),
            input_schema: self.schema.clone(),
            strict: if matches!(self.source, ToolSource::Mcp(_)) {
                Strictness::Off
            } else {
                self.strict
            },
            defer_loading: self.defer_loading,
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct ToolOverride {
    pub defer: Option<bool>,
    pub presentation: Option<ToolPresentation>,
}

/// A registered typed visitor enumerates only declared string values, never map keys.
/// It must expose the same fields in the same order before and after materialization.
pub type ObjectFields<A> = fn(&mut A, &mut dyn FnMut(&mut String));

type Decode<A> = dyn Fn(Value) -> Result<A, SafeFailure> + Send + Sync;
type Handler<D, A, R> = dyn Fn(Option<Arc<D>>, A, ToolCallContext) -> BoxFuture<'static, Result<R, SafeFailure>>
    + Send
    + Sync;
type Project<R> = dyn Fn(R) -> Result<Vec<Content>, SafeFailure> + Send + Sync;
type Redact = dyn Fn(&Value) -> Value + Send + Sync;
type Validate = dyn Fn(Value, Option<DependencyValue>) -> Result<ValidatedInvocation, SafeFailure>
    + Send
    + Sync;

/// A typed registration. The local decoder owns schema conformance, defaulting and
/// custom validation; the provider schema is the advertised description of that contract.
pub struct Tool<D = ()> {
    pub(crate) erased: RegisteredTool,
    marker: PhantomData<fn(D) -> D>,
}

impl<D: Any + Send + Sync> Tool<D> {
    /// Freeze the adapter and its transport together; layers only receive presentation handles.
    pub fn adapted(declaration: ToolDeclaration, adapter: impl super::ToolAdapter) -> Self {
        let transport = adapter.transport();
        let cap = declaration.max_result_bytes;
        let validate = move |arguments, _: Option<DependencyValue>| {
            let mut plan = adapter.validate(arguments)?;
            if let Some(bind) = plan.bind.take() {
                plan.bind = Some(Box::new(move |encoded| {
                    let invoke = bind(encoded)?;
                    Ok(Box::new(move |context| {
                        Box::pin(async move {
                            match invoke(context).await {
                                ToolResult::Succeeded(Ok(content))
                                    if crate::json_size::compact_content_bytes(&content, cap)
                                        .is_none() =>
                                {
                                    ToolResult::Succeeded(Err(result_failure()))
                                }
                                result => result,
                            }
                        })
                    }))
                }));
            }
            Ok(plan)
        };
        Self {
            erased: RegisteredTool {
                schema_error: None,
                fields: declaration.supports_object_refs,
                declaration,
                dependencies: None,
                validate: Some(Arc::new(validate)),
                defer_when: None,
                external: None,
                transport,
                redact: Arc::new(|_| Value::Null),
            },
            marker: PhantomData,
        }
    }

    pub fn raw<A, R>(
        declaration: ToolDeclaration,
        decode: impl Fn(Value) -> Result<A, SafeFailure> + Send + Sync + 'static,
        invoke: impl Fn(Arc<D>, A, CancellationToken) -> BoxFuture<'static, Result<R, SafeFailure>>
        + Send
        + Sync
        + 'static,
        project: impl Fn(R) -> Result<Vec<Content>, SafeFailure> + Send + Sync + 'static,
    ) -> Self
    where
        A: Serialize + Send + 'static,
        R: Send + 'static,
    {
        Self::raw_with_objects(declaration, decode, None, invoke, project)
    }

    pub fn raw_with_objects<A, R>(
        declaration: ToolDeclaration,
        decode: impl Fn(Value) -> Result<A, SafeFailure> + Send + Sync + 'static,
        fields: Option<ObjectFields<A>>,
        invoke: impl Fn(Arc<D>, A, CancellationToken) -> BoxFuture<'static, Result<R, SafeFailure>>
        + Send
        + Sync
        + 'static,
        project: impl Fn(R) -> Result<Vec<Content>, SafeFailure> + Send + Sync + 'static,
    ) -> Self
    where
        A: Serialize + Send + 'static,
        R: Send + 'static,
    {
        Self::register(
            declaration,
            Some(TypeId::of::<D>()),
            Arc::new(decode),
            fields,
            Arc::new(move |deps, value, context| {
                if let Some(deps) = deps {
                    invoke(deps, value, context.into_cancellation())
                } else {
                    Box::pin(std::future::ready(Err(binding(
                        "tool_dependencies_mismatch",
                    ))))
                }
            }),
            Arc::new(project),
        )
    }

    fn register<A: Serialize + Send + 'static, R: Send + 'static>(
        declaration: ToolDeclaration,
        dependencies: Option<TypeId>,
        decode: Arc<Decode<A>>,
        fields: Option<ObjectFields<A>>,
        invoke: Arc<Handler<D, A, R>>,
        project: Arc<Project<R>>,
    ) -> Self {
        let cap = declaration.max_result_bytes;
        let validate = move |value: Value, deps: Option<DependencyValue>| {
            let deps = deps
                .map(|deps| {
                    Arc::downcast::<D>(deps).map_err(|_| binding("tool_dependencies_mismatch"))
                })
                .transpose()?;
            if dependencies.is_some() != deps.is_some() {
                return Err(binding("tool_dependencies_mismatch"));
            }
            let mut typed = decode(value)?;
            let effective = serde_json::to_value(&typed).map_err(|_| validation_failure())?;
            if !effective.is_object() {
                return Err(validation_failure());
            }
            let mut references = Vec::new();
            if let Some(fields) = fields {
                fields(&mut typed, &mut |value| {
                    if value.parse::<owlagent_storage::object::ObjectUri>().is_ok() {
                        references.push(value.clone());
                    }
                });
            }
            let invoke = invoke.clone();
            let project = project.clone();
            let bind = Box::new(move |encoded: &super::objects::EncodedObjects| {
                if let Some(fields) = fields {
                    encoded.replace(&mut typed, fields)?;
                }
                Ok(Box::new(move |context| {
                    Box::pin(async move {
                        match invoke(deps, typed, context).await {
                            Ok(result) => {
                                ToolResult::Succeeded(project(result).and_then(|content| {
                                    if crate::json_size::compact_content_bytes(&content, cap)
                                        .is_none()
                                    {
                                        return Err(result_failure());
                                    }
                                    Ok(content)
                                }))
                            }
                            Err(error) => ToolResult::Failed(error),
                        }
                    }) as BoxFuture<'static, ToolResult>
                }) as Box<Invoke>)
            });
            Ok(ValidatedInvocation {
                effective,
                references,
                bind: Some(bind),
                #[cfg(feature = "browser")]
                browser: None,
            })
        };
        Self {
            erased: RegisteredTool {
                schema_error: None,
                declaration,
                dependencies,
                fields: fields.is_some(),
                validate: Some(Arc::new(validate)),
                defer_when: None,
                external: None,
                transport: None,
                redact: Arc::new(|_| Value::Null),
            },
            marker: PhantomData,
        }
    }

    /// A zero-argument local tool. The caller must supply an empty JSON object.
    pub fn no_args<F, Fut, R>(
        name: impl Into<String>,
        description: impl Into<String>,
        invoke: F,
    ) -> Self
    where
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: Future<Output = R> + Send + 'static,
        R: IntoToolOutput + 'static,
    {
        Self::from_fn(name, description, move |_: EmptyArgs| invoke())
    }

    /// A local tool with offline schema validation followed by deserialization.
    pub fn from_fn<A, F, Fut, R>(
        name: impl Into<String>,
        description: impl Into<String>,
        invoke: F,
    ) -> Self
    where
        A: DeserializeOwned + Serialize + JsonSchema + Send + 'static,
        F: Fn(A) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = R> + Send + 'static,
        R: IntoToolOutput + 'static,
    {
        Self::typed_registration(name, description, None, move |_, args, _| Ok(invoke(args)))
    }

    pub fn with_deps<A, F, Fut, R>(
        name: impl Into<String>,
        description: impl Into<String>,
        invoke: F,
    ) -> Self
    where
        A: DeserializeOwned + Serialize + JsonSchema + Send + 'static,
        F: Fn(Arc<D>, A) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = R> + Send + 'static,
        R: IntoToolOutput + 'static,
    {
        Self::with_context(name, description, move |deps, args, _| invoke(deps, args))
    }

    pub fn with_context<A, F, Fut, R>(
        name: impl Into<String>,
        description: impl Into<String>,
        invoke: F,
    ) -> Self
    where
        A: DeserializeOwned + Serialize + JsonSchema + Send + 'static,
        F: Fn(Arc<D>, A, ToolCallContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = R> + Send + 'static,
        R: IntoToolOutput + 'static,
    {
        Self::typed_registration(
            name,
            description,
            Some(TypeId::of::<D>()),
            move |deps, args, context| {
                let deps = deps.ok_or_else(|| binding("tool_dependencies_mismatch"))?;
                Ok(invoke(deps, args, context))
            },
        )
    }

    fn typed_registration<A, F, Fut, R>(
        name: impl Into<String>,
        description: impl Into<String>,
        dependencies: Option<TypeId>,
        invoke: F,
    ) -> Self
    where
        A: DeserializeOwned + Serialize + JsonSchema + Send + 'static,
        F: Fn(Option<Arc<D>>, A, ToolCallContext) -> Result<Fut, SafeFailure>
            + Send
            + Sync
            + 'static,
        Fut: Future<Output = R> + Send + 'static,
        R: IntoToolOutput + 'static,
    {
        let schema = crate::schema::for_type::<A>();
        let validator = crate::schema::compile_local(&schema);
        let schema_error = if excludes_object(&schema) {
            Some(TypedSchemaError::ExcludesObject)
        } else if validator.is_none() {
            Some(TypedSchemaError::Invalid)
        } else {
            None
        };
        let mut tool = Self::register(
            ToolDeclaration::new(name, schema).description(description),
            dependencies,
            Arc::new(move |value| {
                if !value.is_object()
                    || !validator
                        .as_ref()
                        .is_some_and(|schema| schema.is_valid(&value))
                {
                    return Err(validation_failure());
                }
                serde_json::from_value(value).map_err(|_| validation_failure())
            }),
            None,
            Arc::new(move |deps, args, context| {
                let future = invoke(deps, args, context);
                Box::pin(async move { future?.await.into_tool_output() })
            }),
            Arc::new(Ok),
        );
        tool.erased.schema_error = schema_error;
        tool
    }

    /// Allow an attached execution runtime to retain this operation after the foreground wait.
    #[must_use]
    pub fn with_release_after(mut self, wait: Duration) -> Self {
        self.erased.declaration.transferable = true;
        self.erased.declaration.release_after = Some(wait);
        self
    }

    /// Stable implementation contract used to rebind a deferred invocation.
    #[must_use]
    pub fn version(mut self, version: impl Into<String>) -> Self {
        self.erased.declaration.version = version.into();
        self
    }

    #[must_use]
    pub fn permission_mode(mut self, mode: PermissionMode) -> Self {
        self.erased.declaration.permission = mode;
        self
    }

    /// Set tool-specific risk defaults when the effective permission calls for review.
    #[must_use]
    pub fn review_rule(mut self, rule: super::ReviewRule) -> Self {
        self.erased.declaration.review = Some(rule);
        self
    }

    #[must_use]
    pub fn ordering(mut self, policy: OrderingPolicy) -> Self {
        self.erased.declaration.ordering = policy;
        self
    }

    #[must_use]
    pub fn redact_review_args(
        mut self,
        redact: impl Fn(&Value) -> Value + Send + Sync + 'static,
    ) -> Self {
        self.erased.redact = Arc::new(redact);
        self
    }

    pub fn raw_standalone<A, R>(
        declaration: ToolDeclaration,
        decode: impl Fn(Value) -> Result<A, SafeFailure> + Send + Sync + 'static,
        fields: Option<ObjectFields<A>>,
        invoke: impl Fn(A, CancellationToken) -> BoxFuture<'static, Result<R, SafeFailure>>
        + Send
        + Sync
        + 'static,
        project: impl Fn(R) -> Result<Vec<Content>, SafeFailure> + Send + Sync + 'static,
    ) -> Self
    where
        A: Serialize + Send + 'static,
        R: Send + 'static,
    {
        Self::register(
            declaration,
            None,
            Arc::new(decode),
            fields,
            Arc::new(move |_, value, context| invoke(value, context.into_cancellation())),
            Arc::new(project),
        )
    }

    /// The callback classifies a proposal before admission and must not perform I/O.
    #[must_use]
    pub fn defer_when(
        mut self,
        classify: impl Fn(&Value) -> DeferWhen + Send + Sync + 'static,
    ) -> Self {
        if self.erased.is_local() {
            self.erased.defer_when = Some(Arc::new(classify));
        }
        self
    }

    #[must_use]
    pub fn external(
        mut declaration: ToolDeclaration,
        contract: ExternalContract,
        delivery: ExternalDelivery,
    ) -> Self {
        declaration.defer |= delivery == ExternalDelivery::Blocking;
        Self {
            erased: RegisteredTool {
                schema_error: None,
                declaration,
                fields: false,
                dependencies: None,
                validate: None,
                defer_when: None,
                external: Some((contract, delivery)),
                transport: None,
                redact: Arc::new(|_| Value::Null),
            },
            marker: PhantomData,
        }
    }
}

#[derive(Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct EmptyArgs {}

/// A group of tools sharing the dependency type of their Agent.
/// A capability emits an erased set using `erase` when its tools require typed dependencies.
#[must_use]
pub struct Toolset<D = ()>(pub(crate) Vec<RegisteredTool>, PhantomData<fn(D) -> D>);

impl<D> Clone for Toolset<D> {
    fn clone(&self) -> Self {
        Self(self.0.clone(), PhantomData)
    }
}

impl<D> FromIterator<Tool<D>> for Toolset<D> {
    fn from_iter<T: IntoIterator<Item = Tool<D>>>(tools: T) -> Self {
        Self(
            tools.into_iter().map(|tool| tool.erased).collect(),
            PhantomData,
        )
    }
}

impl<D> Default for Toolset<D> {
    fn default() -> Self {
        Self(Vec::new(), PhantomData)
    }
}

impl<D: Any + Send + Sync> Toolset<D> {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn erase(self) -> Toolset {
        Toolset(self.0, PhantomData)
    }

    pub fn tool_fn<A, F, Fut, R>(
        self,
        name: impl Into<String>,
        description: impl Into<String>,
        invoke: F,
    ) -> Self
    where
        A: DeserializeOwned + Serialize + JsonSchema + Send + 'static,
        F: Fn(A) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = R> + Send + 'static,
        R: IntoToolOutput + 'static,
    {
        self.tool(Tool::from_fn(name, description, invoke))
    }

    pub fn tool(mut self, tool: Tool<D>) -> Self {
        self.0.push(tool.erased);
        self
    }

    pub fn raw_standalone<A, R>(
        self,
        declaration: ToolDeclaration,
        decode: impl Fn(Value) -> Result<A, SafeFailure> + Send + Sync + 'static,
        fields: Option<ObjectFields<A>>,
        invoke: impl Fn(A, CancellationToken) -> BoxFuture<'static, Result<R, SafeFailure>>
        + Send
        + Sync
        + 'static,
        project: impl Fn(R) -> Result<Vec<Content>, SafeFailure> + Send + Sync + 'static,
    ) -> Self
    where
        A: Serialize + Send + 'static,
        R: Send + 'static,
    {
        self.tool(Tool::<D>::raw_standalone(
            declaration,
            decode,
            fields,
            invoke,
            project,
        ))
    }

    pub fn external(
        self,
        declaration: ToolDeclaration,
        contract: ExternalContract,
        delivery: ExternalDelivery,
    ) -> Self {
        self.tool(Tool::<D>::external(declaration, contract, delivery))
    }
}

#[derive(Clone, Copy)]
enum TypedSchemaError {
    ExcludesObject,
    Invalid,
}

#[derive(Clone)]
pub(crate) struct RegisteredTool {
    schema_error: Option<TypedSchemaError>,
    pub(crate) declaration: ToolDeclaration,
    pub(crate) dependencies: Option<TypeId>,
    pub(crate) fields: bool,
    validate: Option<Arc<Validate>>,
    defer_when: Option<Arc<Classify>>,
    external: Option<(ExternalContract, ExternalDelivery)>,
    pub(super) transport: Option<super::ToolTransport>,
    pub(crate) redact: Arc<Redact>,
}

type Classify = dyn Fn(&Value) -> DeferWhen + Send + Sync;

impl RegisteredTool {
    pub(crate) fn is_local(&self) -> bool {
        self.external.is_none()
    }
    pub(crate) fn validator(&self) -> Option<&Validate> {
        self.validate.as_deref()
    }
    pub(crate) fn classify(&self, requested: &Value) -> DeferWhen {
        self.defer_when
            .as_ref()
            .map_or(DeferWhen::Continue, |classify| classify(requested))
    }
    pub(crate) fn external_contract(&self) -> Option<(&ExternalContract, ExternalDelivery)> {
        self.external
            .as_ref()
            .map(|(contract, delivery)| (contract, *delivery))
    }
    pub(crate) fn is_embedded_local(&self) -> bool {
        self.is_handler()
            && !matches!(self.declaration.source, ToolSource::Mcp(_))
            && !self.declaration.transferable
            && self.declaration.grant.is_none()
    }

    pub(crate) fn check(&self) -> Result<(), SafeFailure> {
        let d = &self.declaration;
        if d.name.is_empty() {
            return Err(binding("tool_name_missing"));
        }
        match self.schema_error {
            Some(TypedSchemaError::ExcludesObject) => {
                return Err(failure(
                    ErrorKind::InputOrBinding,
                    "tool_arguments_schema_excludes_object",
                    "A typed tool's argument schema must allow a JSON object at the root.",
                ));
            }
            Some(TypedSchemaError::Invalid) => return Err(binding("invalid_tool_registration")),
            None => (),
        }
        if !d.schema.is_object()
            || d.supports_object_refs && !self.fields
            || d.transferable != d.release_after.is_some()
        {
            return Err(binding("invalid_tool_registration"));
        }
        if let Some((contract, _)) = self.external_contract()
            && (d.schema.get("type").and_then(Value::as_str) != Some("object") || !contract.valid())
        {
            return Err(binding("external_tool_contract_invalid"));
        }
        Ok(())
    }

    pub(crate) fn check_dependencies(&self, actual: TypeId) -> Result<(), SafeFailure> {
        self.check()?;
        if self.dependencies.is_some_and(|expected| expected != actual) {
            return Err(binding("tool_dependencies_mismatch"));
        }
        Ok(())
    }
}

type Invoke = dyn FnOnce(ToolCallContext) -> BoxFuture<'static, ToolResult> + Send;
type Bind = dyn FnOnce(&super::objects::EncodedObjects) -> Result<Box<Invoke>, SafeFailure> + Send;

/// Normalized arguments and their one-shot, still unauthorized handler.
pub struct ValidatedInvocation {
    pub(crate) effective: Value,
    pub(crate) references: Vec<String>,
    pub(crate) bind: Option<Box<Bind>>,
    #[cfg(feature = "browser")]
    pub(crate) browser: Option<crate::capability::browser::BrowserInvocation>,
}

pub(crate) enum ToolResult {
    Memory(crate::capability::memory::MemoryResult),
    #[cfg(feature = "browser")]
    Browser(crate::browser::BrowserOutput, usize),
    Succeeded(Result<Vec<Content>, SafeFailure>),
    Partial(SafeFailure, Vec<Content>),
    Failed(SafeFailure),
}

pub(crate) fn binding(code: &str) -> SafeFailure {
    failure(
        ErrorKind::InputOrBinding,
        code,
        "The tool surface has an invalid or missing binding.",
    )
}

fn excludes_object(schema: &Value) -> bool {
    match schema.get("type") {
        Some(Value::String(kind)) => kind != "object",
        Some(Value::Array(kinds)) => !kinds.iter().any(|kind| kind.as_str() == Some("object")),
        _ => false,
    }
}

pub(crate) fn validation_failure() -> SafeFailure {
    failure(
        ErrorKind::ToolOrExecution,
        "tool_arguments_invalid",
        "The tool arguments do not match the registered contract.",
    )
}

pub(crate) fn result_failure() -> SafeFailure {
    failure(
        ErrorKind::ToolOrExecution,
        "tool_result_projection_failed",
        "The target completed but its result could not be disclosed.",
    )
}
