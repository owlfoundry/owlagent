use std::{
    any::{Any, TypeId},
    marker::PhantomData,
    sync::Arc,
    time::Duration,
};

use owlagent_core::{Content, ErrorKind, SafeFailure};
use owlagent_model::{CancellationToken, ModelFuture, ToolKind, ToolSchemaSpec};
use serde::Serialize;
use serde_json::Value;

use crate::{composition::DependencyValue, failure};

use super::{DeferWhen, ExternalContract, ExternalDelivery, OrderingPolicy, PermissionMode};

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

/// Only trusted declarations and overrides may provide this metadata.
#[derive(Clone, Debug)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "independent trusted opt-ins are not a state machine"
)]
pub struct ToolDeclaration {
    pub name: String,
    pub source: ToolSource,
    #[cfg(feature = "codeact")]
    pub codeact: crate::capability::codeact::CodeActToolPolicy,
    pub managed_id: Option<String>,
    pub superseded_by_tool_ids: Vec<String>,
    pub version: String,
    pub schema: Value,
    pub description: Option<String>,
    pub presentation: ToolPresentation,
    pub permission: PermissionMode,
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
            #[cfg(feature = "codeact")]
            codeact: crate::capability::codeact::CodeActToolPolicy::Excluded,
            managed_id: None,
            superseded_by_tool_ids: Vec::new(),
            version: String::new(),
            schema,
            description: None,
            presentation: ToolPresentation::default(),
            permission: PermissionMode::Inherit,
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

    pub(crate) fn projection(&self, name: String) -> ToolSchemaSpec {
        let mut schema = self.schema.clone();
        if !matches!(self.source, ToolSource::Mcp(_))
            && let (Some(description), Some(object)) = (&self.description, schema.as_object_mut())
        {
            object.insert("description".into(), Value::String(description.clone()));
        }
        ToolSchemaSpec {
            name,
            schema,
            kind: if matches!(self.source, ToolSource::Mcp(_)) {
                ToolKind::NonStrictFunction
            } else {
                ToolKind::Function
            },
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
type Handler<D, A, R> = dyn Fn(Option<Arc<D>>, A, CancellationToken) -> ModelFuture<'static, Result<R, SafeFailure>>
    + Send
    + Sync;
type Project<R> = dyn Fn(R) -> Result<Vec<Content>, SafeFailure> + Send + Sync;
type Redact = dyn Fn(&Value) -> Value + Send + Sync;
type Validate = dyn Fn(Value, Option<DependencyValue>) -> Result<ValidatedInvocation, SafeFailure>
    + Send
    + Sync;

/// A typed registration. The local decoder owns schema conformance, defaulting and
/// custom validation; the provider schema is the advertised description of that contract.
pub struct Tool<D> {
    pub(crate) erased: RegisteredTool,
    marker: PhantomData<fn(D) -> D>,
}

impl<D: Any + Send + Sync> Tool<D> {
    pub fn new<A, R>(
        declaration: ToolDeclaration,
        decode: impl Fn(Value) -> Result<A, SafeFailure> + Send + Sync + 'static,
        invoke: impl Fn(Arc<D>, A, CancellationToken) -> ModelFuture<'static, Result<R, SafeFailure>>
        + Send
        + Sync
        + 'static,
        project: impl Fn(R) -> Result<Vec<Content>, SafeFailure> + Send + Sync + 'static,
    ) -> Self
    where
        A: Serialize + Send + 'static,
        R: Send + 'static,
    {
        Self::with_objects(declaration, decode, None, invoke, project)
    }

    pub fn with_objects<A, R>(
        declaration: ToolDeclaration,
        decode: impl Fn(Value) -> Result<A, SafeFailure> + Send + Sync + 'static,
        fields: Option<ObjectFields<A>>,
        invoke: impl Fn(Arc<D>, A, CancellationToken) -> ModelFuture<'static, Result<R, SafeFailure>>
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
            Arc::new(move |deps, value, cancel| {
                if let Some(deps) = deps {
                    invoke(deps, value, cancel)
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
                Ok(Box::new(move |cancel| {
                    Box::pin(async move {
                        match invoke(deps, typed, cancel).await {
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
                    }) as ModelFuture<'static, ToolResult>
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
                declaration,
                dependencies,
                fields: fields.is_some(),
                object_import: None,
                implementation: Implementation::Local {
                    validate: Arc::new(validate),
                    defer_when: None,
                },
                redact: Arc::new(|_| Value::Null),
            },
            marker: PhantomData,
        }
    }

    #[must_use]
    pub fn review_arguments(
        mut self,
        redact: impl Fn(&Value) -> Value + Send + Sync + 'static,
    ) -> Self {
        self.erased.redact = Arc::new(redact);
        self
    }

    pub fn standalone<A, R>(
        declaration: ToolDeclaration,
        decode: impl Fn(Value) -> Result<A, SafeFailure> + Send + Sync + 'static,
        fields: Option<ObjectFields<A>>,
        invoke: impl Fn(A, CancellationToken) -> ModelFuture<'static, Result<R, SafeFailure>>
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
            Arc::new(move |_, value, cancel| invoke(value, cancel)),
            Arc::new(project),
        )
    }

    /// The callback classifies a proposal before admission and must not perform I/O.
    #[must_use]
    pub fn defer_when(
        mut self,
        classify: impl Fn(&Value) -> DeferWhen + Send + Sync + 'static,
    ) -> Self {
        if let Implementation::Local { defer_when, .. } = &mut self.erased.implementation {
            *defer_when = Some(Arc::new(classify));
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
                declaration,
                fields: false,
                object_import: None,
                dependencies: None,
                implementation: Implementation::External { contract, delivery },
                redact: Arc::new(|_| Value::Null),
            },
            marker: PhantomData,
        }
    }
}

/// Owned contributions from one entered Capability, before presentation or supersession.
#[derive(Default)]
pub struct Toolset(pub(crate) Vec<RegisteredTool>);

impl Toolset {
    #[cfg(feature = "mcp")]
    pub(crate) fn mcp(
        mut self,
        declaration: ToolDeclaration,
        registration: Arc<crate::mcp::Registration>,
    ) -> Self {
        self.0.push(RegisteredTool {
            fields: declaration.supports_object_refs,
            declaration,
            dependencies: None,
            object_import: None,
            implementation: Implementation::Mcp(registration),
            redact: Arc::new(|_| Value::Null),
        });
        self
    }

    #[cfg(feature = "browser")]
    pub(crate) fn browser(
        mut self,
        declaration: ToolDeclaration,
        browser: crate::capability::browser::BrowserRegistration,
    ) -> Self {
        self.0.push(RegisteredTool {
            declaration,
            dependencies: None,
            fields: false,
            object_import: None,
            implementation: Implementation::Browser(browser),
            redact: Arc::new(crate::capability::browser::review_arguments),
        });
        self
    }

    pub(crate) fn memory(
        mut self,
        declaration: ToolDeclaration,
        invoke: impl Fn(Value) -> ModelFuture<'static, Result<MemoryResult, SafeFailure>>
        + Send
        + Sync
        + 'static,
    ) -> Self {
        let invoke = Arc::new(invoke);
        let schema = declaration.schema.clone();
        let cap = declaration.max_result_bytes;
        let validate = move |effective: Value, _: Option<DependencyValue>| {
            let args = effective.as_object().ok_or_else(validation_failure)?;
            let required = schema["required"]
                .as_array()
                .expect("memory argument schema");
            if required
                .iter()
                .any(|key| !args.contains_key(key.as_str().expect("field name")))
                || args.iter().any(|(key, value)| {
                    match schema["properties"][key]["type"].as_str() {
                        Some("string") => !value.is_string(),
                        Some("integer") => value.as_u64().is_none(),
                        Some("boolean") => !value.is_boolean(),
                        _ => true,
                    }
                })
            {
                return Err(validation_failure());
            }
            let args = effective.clone();
            let invoke = invoke.clone();
            let bind = Box::new(move |_: &super::objects::EncodedObjects| {
                Ok(Box::new(move |_| {
                    Box::pin(async move {
                        match invoke(args).await {
                            Ok(mut result) => {
                                if crate::json_size::compact_content_bytes(&result.content, cap)
                                    .is_none()
                                {
                                    result.error = Some(result_failure());
                                    result.content.clear();
                                    if result
                                        .evidence
                                        .as_ref()
                                        .is_some_and(|evidence| !evidence.own_write)
                                    {
                                        result.evidence = None;
                                    }
                                }
                                ToolResult::Memory(result)
                            }
                            Err(error) => ToolResult::Memory(MemoryResult {
                                content: Vec::new(),
                                error: Some(error),
                                evidence: None,
                            }),
                        }
                    }) as ModelFuture<'static, ToolResult>
                }) as Box<Invoke>)
            });
            Ok(ValidatedInvocation {
                effective,
                references: Vec::new(),
                bind: Some(bind),
                #[cfg(feature = "browser")]
                browser: None,
            })
        };
        self.0.push(RegisteredTool {
            declaration,
            dependencies: None,
            fields: false,
            object_import: None,
            implementation: Implementation::Local {
                validate: Arc::new(validate),
                defer_when: None,
            },
            redact: Arc::new(|_| Value::Null),
        });
        self
    }

    #[must_use]
    pub fn tool<D>(mut self, tool: Tool<D>) -> Self {
        self.0.push(tool.erased);
        self
    }

    #[must_use]
    pub fn standalone<A, R>(
        self,
        declaration: ToolDeclaration,
        decode: impl Fn(Value) -> Result<A, SafeFailure> + Send + Sync + 'static,
        fields: Option<ObjectFields<A>>,
        invoke: impl Fn(A, CancellationToken) -> ModelFuture<'static, Result<R, SafeFailure>>
        + Send
        + Sync
        + 'static,
        project: impl Fn(R) -> Result<Vec<Content>, SafeFailure> + Send + Sync + 'static,
    ) -> Self
    where
        A: Serialize + Send + 'static,
        R: Send + 'static,
    {
        self.tool(Tool::<()>::standalone(
            declaration,
            decode,
            fields,
            invoke,
            project,
        ))
    }

    #[must_use]
    pub fn external(
        self,
        declaration: ToolDeclaration,
        contract: ExternalContract,
        delivery: ExternalDelivery,
    ) -> Self {
        self.tool(Tool::<()>::external(declaration, contract, delivery))
    }
}

#[derive(Clone)]
pub(crate) struct RegisteredTool {
    pub(crate) declaration: ToolDeclaration,
    pub(crate) dependencies: Option<TypeId>,
    pub(crate) fields: bool,
    pub(crate) object_import: Option<crate::capability::objects::ObjectImport>,
    implementation: Implementation,
    pub(crate) redact: Arc<Redact>,
}

type Classify = dyn Fn(&Value) -> DeferWhen + Send + Sync;

#[derive(Clone)]
enum Implementation {
    #[cfg(feature = "mcp")]
    Mcp(Arc<crate::mcp::Registration>),
    #[cfg(feature = "codeact")]
    CodeAct(crate::capability::codeact::Registration),
    #[cfg(feature = "browser")]
    Browser(crate::capability::browser::BrowserRegistration),
    Local {
        validate: Arc<Validate>,
        defer_when: Option<Arc<Classify>>,
    },
    #[cfg(feature = "realtime")]
    LiveOverlay,
    External {
        contract: ExternalContract,
        delivery: ExternalDelivery,
    },
    Accessibility {
        facet: crate::environment::accessibility::Facet,
        coordinates: crate::environment::desktop::CoordinateSpace,
    },
    Environment {
        action: crate::environment::Action,
        shell_review: Option<Arc<crate::environment::ShellReviewProjection>>,
        coordinates: Option<crate::environment::desktop::CoordinateSpace>,
    },
}

impl RegisteredTool {
    #[cfg(feature = "realtime")]
    pub(crate) fn live_overlay(declaration: ToolDeclaration) -> Self {
        Self {
            declaration,
            dependencies: None,
            fields: false,
            object_import: None,
            implementation: Implementation::LiveOverlay,
            redact: Arc::new(|_| Value::Null),
        }
    }

    #[cfg_attr(
        not(feature = "realtime"),
        expect(clippy::unused_self, reason = "disabled live adapter")
    )]
    pub(crate) fn is_live_overlay(&self) -> bool {
        #[cfg(feature = "realtime")]
        return matches!(self.implementation, Implementation::LiveOverlay);
        #[cfg(not(feature = "realtime"))]
        false
    }

    #[cfg(feature = "mcp")]
    pub(crate) fn mcp(&self) -> Option<&Arc<crate::mcp::Registration>> {
        match &self.implementation {
            Implementation::Mcp(tool) => Some(tool),
            _ => None,
        }
    }

    #[cfg(feature = "codeact")]
    pub(crate) fn codeact(
        declaration: ToolDeclaration,
        registration: crate::capability::codeact::Registration,
    ) -> Self {
        Self {
            declaration,
            dependencies: None,
            fields: false,
            object_import: None,
            implementation: Implementation::CodeAct(registration),
            redact: Arc::new(|_| Value::Null),
        }
    }

    #[cfg(feature = "codeact")]
    pub(crate) fn codeact_runner(&self) -> Option<&crate::capability::codeact::Registration> {
        match &self.implementation {
            Implementation::CodeAct(registration) => Some(registration),
            _ => None,
        }
    }

    #[cfg_attr(
        not(feature = "mcp"),
        expect(clippy::unused_self, reason = "feature-disabled hint is constant")
    )]
    pub(crate) fn risk_hint(&self) -> Option<super::Risk> {
        #[cfg(feature = "mcp")]
        {
            self.mcp().and_then(|tool| tool.risk)
        }
        #[cfg(not(feature = "mcp"))]
        {
            None
        }
    }

    #[cfg(feature = "codeact")]
    pub(crate) fn codeact_eligible(&self) -> bool {
        use crate::capability::codeact::CodeActToolPolicy;
        self.declaration.codeact == CodeActToolPolicy::Inline
            && !self.declaration.defer
            && self.dependencies.is_none()
            && !matches!(self.declaration.ordering, OrderingPolicy::Control)
            && (matches!(
                self.implementation,
                Implementation::Local { .. }
                    | Implementation::Environment { .. }
                    | Implementation::Accessibility { .. }
            ) || self.is_browser()
                || self.is_live_overlay())
    }

    pub(crate) fn environment(
        declaration: ToolDeclaration,
        action: crate::environment::Action,
        shell_review: Option<Arc<crate::environment::ShellReviewProjection>>,
        redact: impl Fn(&Value) -> Value + Send + Sync + 'static,
    ) -> Self {
        Self {
            declaration,
            dependencies: None,
            fields: false,
            object_import: None,
            implementation: Implementation::Environment {
                action,
                shell_review,
                coordinates: None,
            },
            redact: Arc::new(redact),
        }
    }

    #[cfg_attr(
        not(feature = "browser"),
        expect(
            clippy::unused_self,
            reason = "feature-disabled tool classification is constant"
        )
    )]
    pub(crate) fn is_browser(&self) -> bool {
        #[cfg(feature = "browser")]
        {
            self.browser().is_some()
        }
        #[cfg(not(feature = "browser"))]
        {
            false
        }
    }

    #[cfg(feature = "browser")]
    pub(crate) fn browser(&self) -> Option<&crate::capability::browser::BrowserRegistration> {
        match &self.implementation {
            Implementation::Browser(browser) => Some(browser),
            _ => None,
        }
    }

    pub(crate) fn accessibility(
        declaration: ToolDeclaration,
        facet: crate::environment::accessibility::Facet,
        coordinates: crate::environment::desktop::CoordinateSpace,
    ) -> Self {
        Self {
            declaration,
            dependencies: None,
            fields: false,
            object_import: None,
            implementation: Implementation::Accessibility { facet, coordinates },
            redact: Arc::new(|_| Value::Null),
        }
    }

    pub(crate) fn accessibility_facet(&self) -> Option<crate::environment::accessibility::Facet> {
        match self.implementation {
            Implementation::Accessibility { facet, .. } => Some(facet),
            _ => None,
        }
    }

    pub(crate) fn environment_action(&self) -> Option<crate::environment::Action> {
        match self.implementation {
            Implementation::Environment { action, .. } => Some(action),
            _ => None,
        }
    }

    pub(crate) fn computer(
        declaration: ToolDeclaration,
        action: crate::environment::Action,
        coordinates: crate::environment::desktop::CoordinateSpace,
    ) -> Self {
        let mut tool = Self::environment(declaration, action, None, |_| Value::Null);
        tool.implementation = Implementation::Environment {
            action,
            shell_review: None,
            coordinates: Some(coordinates),
        };
        tool
    }

    pub(crate) fn computer_coordinates(
        &self,
    ) -> Option<crate::environment::desktop::CoordinateSpace> {
        match self.implementation {
            Implementation::Accessibility { coordinates, .. } => Some(coordinates),
            Implementation::Environment { coordinates, .. } => coordinates,
            _ => None,
        }
    }

    pub(crate) fn shell_review(&self) -> Option<&crate::environment::ShellReviewProjection> {
        match &self.implementation {
            Implementation::Environment { shell_review, .. } => shell_review.as_deref(),
            _ => None,
        }
    }

    pub(crate) fn is_local(&self) -> bool {
        #[cfg(feature = "mcp")]
        if self.mcp().is_some() {
            return true;
        }
        #[cfg(feature = "codeact")]
        if self.codeact_runner().is_some() {
            return true;
        }
        if self.is_browser() || self.is_live_overlay() {
            return true;
        }
        matches!(
            self.implementation,
            Implementation::Local { .. }
                | Implementation::Environment { .. }
                | Implementation::Accessibility { .. }
        )
    }

    pub(crate) fn validator(&self) -> Option<&Validate> {
        match &self.implementation {
            Implementation::Local { validate, .. } => Some(validate.as_ref()),
            _ => None,
        }
    }

    pub(crate) fn classify(&self, requested: &Value) -> DeferWhen {
        match &self.implementation {
            Implementation::Local {
                defer_when: Some(classify),
                ..
            } => classify(requested),
            _ => DeferWhen::Continue,
        }
    }

    pub(crate) fn external_contract(&self) -> Option<(&ExternalContract, ExternalDelivery)> {
        match &self.implementation {
            Implementation::External { contract, delivery } => Some((contract, *delivery)),
            _ => None,
        }
    }

    pub(crate) fn check(&self) -> Result<(), SafeFailure> {
        let d = &self.declaration;
        if !d.schema.is_object() || d.supports_object_refs && !self.fields {
            return Err(binding("invalid_tool_registration"));
        }
        if let Some((contract, _)) = self.external_contract()
            && (d.schema.get("type").and_then(Value::as_str) != Some("object") || !contract.valid())
        {
            return Err(binding("external_tool_contract_invalid"));
        }
        Ok(())
    }
}

type Invoke = dyn FnOnce(CancellationToken) -> ModelFuture<'static, ToolResult> + Send;
type Bind = dyn FnOnce(&super::objects::EncodedObjects) -> Result<Box<Invoke>, SafeFailure> + Send;

pub(crate) struct ValidatedInvocation {
    pub(crate) effective: Value,
    pub(crate) references: Vec<String>,
    pub(crate) bind: Option<Box<Bind>>,
    #[cfg(feature = "browser")]
    pub(crate) browser: Option<crate::capability::browser::BrowserInvocation>,
}

pub(crate) struct MemoryResult {
    pub(crate) content: Vec<Content>,
    pub(crate) error: Option<SafeFailure>,
    pub(crate) evidence: Option<crate::capability::memory::MemoryEvidence>,
}

pub(crate) enum ToolResult {
    Memory(MemoryResult),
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

pub(crate) fn validation_failure() -> SafeFailure {
    failure(
        ErrorKind::ToolOrExecution,
        "tool_arguments_invalid",
        "The tool arguments do not match the registered contract.",
    )
}

fn result_failure() -> SafeFailure {
    failure(
        ErrorKind::ToolOrExecution,
        "tool_result_projection_failed",
        "The target completed but its result could not be disclosed.",
    )
}
