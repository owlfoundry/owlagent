use std::sync::Arc;

use bytes::Bytes;
use owlagent_core::{Content, EffectDisposition, ErrorKind, ObjectRef, SafeFailure};
use owlagent_storage::{
    StoreError,
    object::{DEFAULT_MAX_OBJECT_BYTES, MAX_OBJECT_BYTES, ObjectInfo, ObjectRetention, ObjectUri},
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Value, json};

use crate::{
    failure,
    run::{BindContext, bindings::ObjectCatalog},
    tools::{
        Tool, ToolDeclaration, Toolset, ValidatedInvocation,
        adapter::Transport,
        registration::{ToolResult, validation_failure},
    },
};

use super::{Binding, Capability, CapabilityId, CapabilityRequirements, ResourceRequirement};

pub(crate) const ID: &str = "owlagent.objects";

/// Run-bound management of immutable objects in a Host catalog.
#[derive(Clone, Debug)]
pub struct ObjectStoreCapability {
    id: CapabilityId,
    pub capture_media: bool,
    pub max_object_bytes: u64,
}

impl Default for ObjectStoreCapability {
    fn default() -> Self {
        Self {
            id: CapabilityId::new(ID),
            capture_media: false,
            max_object_bytes: DEFAULT_MAX_OBJECT_BYTES,
        }
    }
}

impl ObjectStoreCapability {
    #[must_use]
    pub fn owner(&self) -> &CapabilityId {
        &self.id
    }
}

impl Capability for ObjectStoreCapability {
    fn id(&self) -> &CapabilityId {
        self.owner()
    }

    fn requirements(&self) -> CapabilityRequirements {
        CapabilityRequirements {
            object_store: ResourceRequirement::Required,
            environment: ResourceRequirement::Optional,
            ..CapabilityRequirements::default()
        }
    }

    fn object_capture_limit(&self) -> Option<u64> {
        self.capture_media.then_some(self.max_object_bytes)
    }

    fn bind(self: std::sync::Arc<Self>, context: BindContext<'_>) -> Result<Binding, SafeFailure> {
        let catalog = context
            .object_catalog()
            .ok_or_else(|| object_error("capability_object_store_missing"))?;
        Ok(
            Binding::shared(Arc::new(BoundObjects::new(catalog, self.max_object_bytes)?))
                .with_hooks(self),
        )
    }
}
impl crate::capability::BoundCapability for ObjectStoreCapability {
    fn wraps(&self, _: crate::capability::HookPhase) -> bool {
        false
    }
    fn toolsets(self: std::sync::Arc<Self>) -> Vec<std::sync::Arc<dyn crate::tools::BoundToolset>> {
        vec![self]
    }
}
impl crate::tools::BoundToolset for ObjectStoreCapability {
    fn id(&self) -> &'static str {
        "ObjectStoreCapability"
    }
    fn prepare<'a>(
        &'a self,
        context: crate::capability::RunView<'a>,
    ) -> crate::capability::HookFuture<'a, crate::tools::Toolset> {
        Box::pin(async move {
            let files = context.environment().is_some();
            let bound = context
                .service::<Arc<BoundObjects>>()
                .expect("bound object capability")
                .clone();
            Ok(bound.tools(files))
        })
    }
}

pub(crate) struct BoundObjects {
    catalog: ObjectCatalog,
    pub(crate) limit: u64,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct RefArgs {
    r#ref: ObjectUri,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct ListArgs {
    #[serde(default)]
    offset: usize,
    #[serde(default = "default_page")]
    limit: usize,
}

const fn default_page() -> usize {
    50
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct StoreArgs {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    r#ref: Option<ObjectUri>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    alias: Option<String>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ImportArgs {
    pub(crate) path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) alias: Option<String>,
    #[serde(default)]
    media_type: Option<String>,
}

#[derive(Clone)]
pub(crate) struct ObjectImport {
    pub(crate) bound: Arc<BoundObjects>,
    promote: bool,
    files: bool,
    cap: usize,
}

fn decode<T: DeserializeOwned>(value: Value) -> Result<T, SafeFailure> {
    serde_json::from_value(value).map_err(|_| validation_failure())
}

#[expect(
    clippy::needless_pass_by_value,
    reason = "take each generated schema by value"
)]
fn declaration(name: &str, properties: Value, required: &[&str]) -> ToolDeclaration {
    let mut declaration = ToolDeclaration::new(
        name,
        json!({"type":"object", "properties":properties, "required":required, "additionalProperties":false}),
    );
    declaration.max_dispatch_bytes = Some(8192);
    declaration.retry_limit = 0;
    declaration
}

#[expect(
    clippy::unnecessary_wraps,
    reason = "standalone result projector contract"
)]
fn content(value: Value) -> Result<Vec<Content>, SafeFailure> {
    Ok(vec![Content::Structured {
        role: "asset".into(),
        value,
    }])
}

impl BoundObjects {
    pub(crate) fn new(catalog: ObjectCatalog, limit: u64) -> Result<Self, SafeFailure> {
        if !(1..=MAX_OBJECT_BYTES).contains(&limit) {
            return Err(object_error("object_limit_invalid"));
        }
        Ok(Self { catalog, limit })
    }

    fn tools(self: &Arc<Self>, files: bool) -> Toolset {
        let reference = json!({"ref":{"type":"string", "pattern":"^owlagent-object://obj_"}});
        let mut tools = Toolset::default()
            .raw_standalone(declaration("asset_info", reference.clone(), &["ref"]), decode::<RefArgs>, None, {
                let bound = self.clone();
                move |args, _| {
                    let bound = bound.clone();
                    Box::pin(async move {
                        let reference = bound.resolve(&args.r#ref)?;
                        let info = bound.catalog.store.info(&reference).await.map_err(store_error)?;
                        BoundObjects::existing(&reference, &info)
                    })
                }
            }, content)
            .raw_standalone(declaration("asset_delete", reference.clone(), &["ref"]), decode::<RefArgs>, None, {
                let bound = self.clone();
                move |args, _| {
                    let bound = bound.clone();
                    Box::pin(async move {
                        let reference = bound.resolve(&args.r#ref)?;
                        bound.catalog.store.delete(&reference).await.map_err(store_error)?;
                        Ok(json!({"ref": args.r#ref, "deleted": true}))
                    })
                }
            }, content)
            .raw_standalone(declaration("asset_list", json!({"offset":{"type":"integer", "minimum":0}, "limit":{"type":"integer", "minimum":1,"maximum":100}}), &[]), |value| {
                let args: ListArgs = decode(value)?;
                if !(1..=100).contains(&args.limit) { return Err(validation_failure()); }
                Ok::<_, SafeFailure>(args)
            }, None, {
                let bound = self.clone();
                move |args: ListArgs, _| {
                    let bound = bound.clone();
                    Box::pin(async move {
                        let page = bound.catalog.store.list(args.offset, Some(args.limit)).await.map_err(store_error)?;
                        if page.len() > args.limit { return Err(object_error("object_page_invalid")); }
                        let items = page.iter().map(|info| bound.publish(info)).collect::<Result<Vec<_>, _>>()?;
                        Ok(json!({"offset":args.offset,"items":items}))
                    })
                }
            }, content);
        let mut store = if files {
            let mut properties = reference.clone();
            properties["path"] = json!({"type":"string", "minLength":1});
            properties["alias"] = json!({"type":["string", "null"]});
            let mut d = declaration("asset_store", properties, &[]);
            d.version = "2".into();
            d.schema["oneOf"] = json!([
                {"required":["ref"],"not":{"anyOf":[{"required":["alias"]},{"required":["path"]}]}},
                {"required":["path"],"not":{"required":["ref"]}},
            ]);
            d
        } else {
            declaration("asset_store", reference, &["ref"])
        };
        store.description = Some(
            "Promote one temporary object reference or import and promote an Environment file."
                .into(),
        );
        let register = |declaration: ToolDeclaration, promote| {
            let import = ObjectImport {
                bound: self.clone(),
                promote,
                files,
                cap: declaration.max_result_bytes,
            };
            Tool::adapted(declaration, Transport::ObjectImport(import))
        };
        tools = tools.tool(register(store, true));
        if files {
            let mut d = declaration(
                "asset_ref",
                json!({"path":{"type":"string", "minLength":1}, "alias":{"type":["string", "null"]}, "media_type":{"type":"string"}}),
                &["path"],
            );
            d.version = "2".into();
            tools = tools.tool(register(d, false));
        }
        tools
    }

    fn resolve(&self, uri: &ObjectUri) -> Result<ObjectRef, SafeFailure> {
        self.catalog
            .export
            .as_ref()
            .and_then(|export| (export.resolve)(uri))
            .filter(|reference| reference.object_id == uri.object_id())
            .ok_or_else(|| object_error("object_reference_unresolved"))
    }

    fn existing(expected: &ObjectRef, info: &ObjectInfo) -> Result<Value, SafeFailure> {
        if &info.reference != expected {
            return Err(object_error("object_reference_mismatch"));
        }
        let uri = ObjectUri::from_reference(expected).map_err(store_error)?;
        Ok(metadata(&uri, info))
    }

    pub(crate) fn publish(&self, info: &ObjectInfo) -> Result<Value, SafeFailure> {
        let reference = &info.reference;
        let uri = ObjectUri::from_reference(reference).map_err(store_error)?;
        let export = self
            .catalog
            .export
            .as_ref()
            .ok_or_else(|| object_error("object_reference_unbound"))?;
        if (export.resolve)(&uri).as_ref() != Some(reference)
            && !export.publish.as_ref().is_some_and(|publish| {
                publish(&uri, reference) && (export.resolve)(&uri).as_ref() == Some(reference)
            })
        {
            return Err(object_error("object_reference_unbound"));
        }
        Ok(metadata(&uri, info))
    }

    async fn promote(&self, reference: &ObjectRef) -> Result<ObjectInfo, StoreError> {
        let store = &self.catalog.store;
        match store.store(reference).await {
            Err(StoreError::OutcomeUnknown) => {
                // Reads cannot prove a late promotion was not dispatched.
                match store.info(reference).await {
                    Ok(info)
                        if info.reference == *reference
                            && info.retention == ObjectRetention::Stored =>
                    {
                        Ok(info)
                    }
                    _ => Err(StoreError::OutcomeUnknown),
                }
            }
            result => result,
        }
    }

    fn can_publish(&self) -> bool {
        self.catalog
            .export
            .as_ref()
            .is_some_and(|export| export.publish.is_some())
    }

    pub(crate) async fn put(
        &self,
        bytes: Bytes,
        mime: &str,
        name: Option<&str>,
    ) -> Result<ObjectInfo, SafeFailure> {
        if !self.can_publish() {
            return Err(object_error("object_reference_unbound"));
        }
        if bytes.len() as u64 > self.limit {
            return Err(object_error("object_size_limit"));
        }
        self.catalog
            .store
            .put(bytes, mime, name)
            .await
            .map_err(store_error)
    }
}

impl ObjectImport {
    pub(crate) fn validate(&self, value: Value) -> Result<ValidatedInvocation, SafeFailure> {
        if !self.promote {
            let args: ImportArgs = decode(value)?;
            return Ok(ValidatedInvocation::operands(
                serde_json::to_value(args).map_err(|_| validation_failure())?,
            ));
        }
        let has_alias = value.get("alias").is_some();
        let args: StoreArgs = decode(value)?;
        if args.r#ref.is_some() == args.path.is_some()
            || (!self.files && args.path.is_some())
            || (has_alias && args.path.is_none())
        {
            return Err(validation_failure());
        }
        let effective = serde_json::to_value(&args).map_err(|_| validation_failure())?;
        let Some(uri) = args.r#ref else {
            return Ok(ValidatedInvocation::operands(effective));
        };
        let bound = self.bound.clone();
        Ok(ValidatedInvocation::local(effective, move |_| {
            Box::pin(async move {
                let reference = bound.resolve(&uri)?;
                let info = bound.promote(&reference).await.map_err(store_error)?;
                content(BoundObjects::existing(&reference, &info)?)
            })
        }))
    }

    pub(crate) fn arguments(&self, value: &Value) -> Result<Option<ImportArgs>, SafeFailure> {
        if !self.promote {
            let args: ImportArgs = decode(value.clone())?;
            check_import(&args)?;
            return Ok(Some(args));
        }
        let args: StoreArgs = decode(value.clone())?;
        match (args.r#ref, args.path) {
            (Some(_), None) if value.get("alias").is_none() => Ok(None),
            (None, Some(path)) => {
                let args = ImportArgs {
                    path,
                    alias: args.alias,
                    media_type: None,
                };
                check_import(&args)?;
                Ok(Some(args))
            }
            _ => Err(validation_failure()),
        }
    }

    pub(crate) async fn finish(
        &self,
        args: &ImportArgs,
        bytes: Bytes,
        source: &crate::environment::EnvironmentFileRef,
        authorize: &(dyn Fn() -> bool + Send + Sync),
    ) -> ToolResult {
        let bounded = |mut value: Value| {
            value["alias"] = json!(source.alias);
            value["path"] = json!(source.path);
            let content = content(value)?;
            crate::json_size::compact_bytes(&content, self.cap)
                .ok_or_else(|| object_error("tool_result_too_large"))?;
            Ok(content)
        };
        match self.import(args, bytes, authorize).await {
            Ok((value, None)) => ToolResult::Succeeded(bounded(value)),
            Ok((value, Some(error))) => {
                ToolResult::Partial(error, bounded(value).unwrap_or_default())
            }
            Err(error) => ToolResult::Failed(error),
        }
    }

    async fn import(
        &self,
        args: &ImportArgs,
        bytes: Bytes,
        authorize: &(dyn Fn() -> bool + Send + Sync),
    ) -> Result<(Value, Option<SafeFailure>), SafeFailure> {
        let mime = args
            .media_type
            .as_deref()
            .unwrap_or("application/octet-stream");
        let info = self.bound.put(bytes, mime, None).await?;
        let reference = &info.reference;
        let imported = self.bound.publish(&info)?;
        if !self.promote {
            return Ok((imported, None));
        }
        let attempted = if authorize() {
            self.bound.promote(reference).await
        } else {
            Err(StoreError::Denied)
        };
        let error = match attempted {
            Ok(stored) => {
                return Ok((
                    json!({"import":"temporary", "promotion":"stored", "object":self.bound.publish(&stored)?}),
                    None,
                ));
            }
            Err(error) => error,
        };
        if error == StoreError::OutcomeUnknown {
            return Err(store_error(error));
        }
        // A successful put is already visible to the catalog. Another caller may
        // have promoted it. Without conditional deletion, defer reclamation to TTL.
        Ok((
            json!({"import":"temporary", "promotion":"failed", "object":imported}),
            Some(store_error(error)),
        ))
    }
}

fn check_import(args: &ImportArgs) -> Result<(), SafeFailure> {
    if args.path.is_empty()
        || args.path.len() > 4096
        || args.path.chars().any(char::is_control)
        || args.media_type.as_ref().is_some_and(|mime| {
            mime.len() > 128
                || !mime.split_once('/').is_some_and(|(kind, subtype)| {
                    !kind.is_empty()
                        && !subtype.is_empty()
                        && mime
                            .bytes()
                            .all(|b| b.is_ascii_alphanumeric() || b"!#$&-^_.+/".contains(&b))
                })
        })
    {
        return Err(validation_failure());
    }
    Ok(())
}

fn metadata(uri: &ObjectUri, info: &ObjectInfo) -> Value {
    json!({"ref":uri, "media_type":info.media_type, "byte_size":info.byte_size, "sha256":info.sha256, "name":info.name, "retention":info.retention})
}

fn object_error(code: &str) -> SafeFailure {
    failure(
        ErrorKind::ToolOrExecution,
        code,
        "The requested object operation could not be completed.",
    )
}

fn store_error(error: StoreError) -> SafeFailure {
    let code = match error {
        StoreError::Denied => "object_access_denied",
        StoreError::InvalidRef => "object_reference_invalid",
        StoreError::Unavailable => "object_unavailable",
        StoreError::Integrity => "object_integrity_failed",
        StoreError::InvalidLimit => "object_limit_invalid",
        StoreError::Quota => "object_quota_exceeded",
        StoreError::Io | StoreError::Busy => "object_store_failed",
        StoreError::OutcomeUnknown => "object_outcome_unknown",
    };
    let mut failure = object_error(code);
    if error == StoreError::OutcomeUnknown {
        failure.effect = Some(EffectDisposition::UnknownEffect);
    }
    failure
}
