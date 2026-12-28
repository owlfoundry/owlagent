use super::error;
use crate::{
    capability::{
        Binding, BoundCapability, Capability, CapabilityRequirements, HookFuture, HookPhase,
        ResourceRequirement, RunView, TypedCapabilityInput,
    },
    environment::{ReadScope, Selector},
    run::BindContext,
    tools::{BoundToolset, ToolDeclaration, Toolset},
};
use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::Bytes;
use owlagent_core::{BoxFuture, Content, SafeFailure};
use owlagent_model::CancellationToken;
use owlagent_storage::object::ObjectUri;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::sync::Arc;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DocumentFormat {
    Pdf,
    Office,
}
/// A Host converter receives only the authorized bytes, never ambient path access.
pub trait DocumentConverter: Send + Sync {
    fn convert(
        &self,
        format: DocumentFormat,
        bytes: Bytes,
        max_output_bytes: usize,
        cancel: CancellationToken,
    ) -> BoxFuture<'_, Result<String, SafeFailure>>;
}
#[derive(Clone, Copy)]
pub struct DocumentsCapability {
    pub max_input_bytes: usize,
    pub max_output_bytes: usize,
}
impl Default for DocumentsCapability {
    fn default() -> Self {
        Self {
            max_input_bytes: 8 * 1024 * 1024,
            max_output_bytes: 64 * 1024,
        }
    }
}
impl TypedCapabilityInput for DocumentsCapability {
    type Input = Arc<dyn DocumentConverter>;
}
impl Capability for DocumentsCapability {
    owner!("documents");
    fn requirements(&self) -> CapabilityRequirements {
        CapabilityRequirements {
            host_input: ResourceRequirement::Required,
            environment: ResourceRequirement::Optional,
            object_store: ResourceRequirement::Optional,
            ..Default::default()
        }
    }
    fn bind(self: Arc<Self>, c: BindContext<'_>) -> Result<Binding, SafeFailure> {
        if c.input::<Arc<dyn DocumentConverter>>().is_none() {
            return Err(error("document_converter_required"));
        }
        Ok(Binding::default().with_hooks(self))
    }
}
impl BoundCapability for DocumentsCapability {
    fn wraps(&self, _: HookPhase) -> bool {
        false
    }
    fn toolsets(self: Arc<Self>) -> Vec<Arc<dyn BoundToolset>> {
        vec![self]
    }
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Input {
    #[serde(skip_serializing_if = "Option::is_none")]
    alias: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    path: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    object: Option<String>,
}
impl Input {
    fn parse(raw: serde_json::Value) -> Result<Self, SafeFailure> {
        let bad = || error("invalid_document_input");
        let args: Self = serde_json::from_value(raw).map_err(|_| bad())?;
        match (&args.path, &args.object) {
            (Some(p), None) if !p.is_empty() => Ok(args),
            (None, Some(uri)) if args.alias.is_none() && uri.parse::<ObjectUri>().is_ok() => {
                Ok(args)
            }
            _ => Err(bad()),
        }
    }
}
impl BoundToolset for DocumentsCapability {
    fn id(&self) -> &'static str {
        "documents"
    }
    fn prepare<'a>(&'a self, v: RunView<'a>) -> HookFuture<'a, Toolset> {
        Box::pin(async move {
            let mut tools = Toolset::new();
            for (name, format) in [
                ("pdf_convert", DocumentFormat::Pdf),
                ("office_to_markdown", DocumentFormat::Office),
            ] {
                let converter = v
                    .input::<Arc<dyn DocumentConverter>>()
                    .expect("required converter")
                    .clone();
                let limits = *self;
                let env = v.environment().cloned();
                let mounts = env.as_ref().map(crate::environment::Environment::outline);
                let schema = json!({
                    "type": "object",
                    "properties": {
                        "alias": {"type": "string"},
                        "path": {"type": "string"},
                        "object": {"type": "string"},
                    },
                    "additionalProperties": false,
                });
                let mut d = ToolDeclaration::new(name, schema).description(
                    "Convert one document to Markdown. Supply a path and optional alias, or a published object URI.",
                );
                d.supports_object_refs = true;
                d.max_dispatch_bytes = Some(
                    limits
                        .max_input_bytes
                        .div_ceil(3)
                        .saturating_mul(4)
                        .saturating_add(4096),
                );
                d.version = "1".into();
                d.max_result_bytes = limits
                    .max_output_bytes
                    .saturating_mul(6)
                    .saturating_add(256);
                tools = tools.raw_standalone(
                    d,
                    Input::parse,
                    Some(|a: &mut Input, visit| {
                        if let Some(uri) = &mut a.object {
                            visit(uri);
                        }
                    }),
                    move |a, cancel| {
                        let converter = converter.clone();
                        let env = env.clone();
                        let mounts = mounts.clone();
                        Box::pin(async move {
                            let denied = || error("document_unavailable");
                            let bytes = if let Some(encoded) = a.object {
                                Bytes::from(STANDARD.decode(encoded).map_err(|_| denied())?)
                            } else {
                                let env = env.ok_or_else(denied)?;
                                let mounts = mounts.ok_or_else(denied)?;
                                let alias = a.alias.or(mounts.default_mount).ok_or_else(denied)?;
                                let mount = mounts
                                    .mounts
                                    .iter()
                                    .find(|m| m.alias == alias)
                                    .ok_or_else(denied)?;
                                let selector = Selector {
                                    alias: Some(alias),
                                    path: a.path,
                                    ..Default::default()
                                };
                                env.read(
                                    selector,
                                    mount.id,
                                    limits.max_input_bytes,
                                    ReadScope::Mount,
                                    &cancel,
                                )
                                .await
                                .map_err(|_| denied())?
                            };
                            if bytes.len() > limits.max_input_bytes {
                                return Err(error("document_input_limit"));
                            }
                            let text = converter
                                .convert(format, bytes, limits.max_output_bytes, cancel)
                                .await?;
                            if text.len() > limits.max_output_bytes {
                                return Err(error("document_output_limit"));
                            }
                            Ok(text)
                        })
                    },
                    |text| Ok(vec![Content::Text(text)]),
                );
            }
            Ok(tools)
        })
    }
}
