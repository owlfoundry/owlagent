use super::{block, error};
use crate::{
    capability::{
        AttemptProjection, Binding, BoundCapability, Capability, CapabilityRequirements,
        HookFuture, HookPhase, ResourceRequirement, RunView, TypedCapabilityInput,
    },
    run::{BindContext, ContextContribution, RunLimits},
    tools::{BoundToolset, ToolDeclaration, Toolset},
    web::{WebAccess, WebProvider},
};
use owlagent_core::{Content, ContextGroup, SafeFailure};
use owlagent_model::{OutputRequirement, Support, ToolChoice, ToolDefinition};
use serde_json::{Value, json};
use std::sync::Arc;

fn native(kind: &str) -> ToolDefinition {
    ToolDefinition::Native {
        name: kind.into(),
        kind: kind.into(),
        options: json!({}),
    }
}

/// Supply an optional `Arc<dyn WebProvider>` in the Run's typed capability input.
#[derive(Default)]
pub struct WebCapability;
impl TypedCapabilityInput for WebCapability {
    type Input = Arc<dyn WebProvider>;
}
impl Capability for WebCapability {
    owner!("web");
    fn requirements(&self) -> CapabilityRequirements {
        CapabilityRequirements {
            host_input: ResourceRequirement::Optional,
            ..Default::default()
        }
    }
    fn bind(self: Arc<Self>, c: BindContext<'_>) -> Result<Binding, SafeFailure> {
        Ok(Binding::new(Web {
            limits: c.configuration().limits().clone(),
        }))
    }
}
struct Web {
    limits: RunLimits,
}
fn web_routes(v: &RunView<'_>, limits: &RunLimits) -> [Option<&'static str>; 2] {
    if limits.allowed_hosts.is_some() || v.profile().route.origin.api_family == "anthropic-messages"
    {
        return [None, None];
    }
    let caps = &v.profile().capabilities;
    let supported = |kind: &&str| {
        caps.native_tools == Support::Yes
            && caps
                .native_tool_kinds
                .as_ref()
                .is_some_and(|k| k.contains(*kind))
            && v.native_allowed(kind)
    };
    [
        ["web_search", "web_search_preview", "google_search"]
            .into_iter()
            .find(supported),
        Some("url_context").filter(supported),
    ]
}
impl BoundCapability for Web {
    fn wraps(&self, _: HookPhase) -> bool {
        false
    }
    fn native_tools(&self, view: RunView<'_>) -> Vec<ToolDefinition> {
        web_routes(&view, &self.limits)
            .into_iter()
            .flatten()
            .map(native)
            .collect()
    }
    fn toolsets(self: Arc<Self>) -> Vec<Arc<dyn BoundToolset>> {
        vec![self]
    }
}
impl BoundToolset for Web {
    fn id(&self) -> &'static str {
        "web"
    }
    fn prepare<'a>(&'a self, v: RunView<'a>) -> HookFuture<'a, Toolset> {
        Box::pin(async move {
            let mut tools = Toolset::new();
            let Some(provider) = v.input::<Arc<dyn WebProvider>>() else {
                return Ok(tools);
            };
            let [search, scrape] = web_routes(&v, &self.limits);
            for (name, field, description, enabled) in [
                (
                    "web_search",
                    "query",
                    "Search the web for a query.",
                    self.limits.allowed_hosts.is_none()
                        && search.is_none()
                        && provider.search_endpoint().is_some(),
                ),
                (
                    "web_scrape",
                    "url",
                    "Read a web page as untrusted text.",
                    scrape.is_none() && provider.scrape_route().is_some(),
                ),
            ] {
                if !enabled {
                    continue;
                }
                let provider = provider.clone();
                let limits = self.limits.clone();
                let schema = json!({
                    "type": "object",
                    "properties": {(field): {"type": "string", "minLength": 1, "maxLength": 4096}},
                    "required": [field],
                    "additionalProperties": false,
                });
                let mut d = ToolDeclaration::new(name, schema).description(description);
                d.version = "1".into();
                d.max_result_bytes = 1024 * 1024;
                tools = tools.raw_standalone(
                    d,
                    move |value: Value| {
                        if value[field]
                            .as_str()
                            .is_none_or(|s| s.trim().is_empty() || s.len() > 4096)
                        {
                            return Err(error("invalid_web_request"));
                        }
                        Ok(value)
                    },
                    None,
                    move |args, cancel| {
                        let provider = provider.clone();
                        let limits = limits.clone();
                        Box::pin(async move {
                            let web = WebAccess::new(provider.as_ref(), &limits);
                            let input = args[field].as_str().expect("validated");
                            if field == "query" {
                                return Ok(json!(web.search(input, cancel).await?));
                            }
                            let page = web.scrape(input, cancel).await?;
                            let text = std::str::from_utf8(&page.data)
                                .map_err(|_| error("web_text_required"))?;
                            Ok(json!({"source":page.source,"untrusted":true,"data":text}))
                        })
                    },
                    |value| {
                        Ok(vec![Content::Structured {
                            role: "web_result".into(),
                            value,
                        }])
                    },
                );
            }
            Ok(tools)
        })
    }
}

#[derive(Default)]
pub struct NativeImageGenerationCapability;
impl Capability for NativeImageGenerationCapability {
    owner!("native_image_generation");
    fn native_tools(&self) -> Vec<ToolDefinition> {
        vec![native("image_generation")]
    }
    fn bind(self: Arc<Self>, _: BindContext<'_>) -> Result<Binding, SafeFailure> {
        Ok(Binding::default().with_hooks(self))
    }
}
impl BoundCapability for NativeImageGenerationCapability {
    fn wraps(&self, _: HookPhase) -> bool {
        false
    }
    fn context<'a>(&'a self, _: RunView<'a>) -> HookFuture<'a, ContextContribution> {
        Box::pin(async {
            Ok(block(
                "image_generation",
                ContextGroup::Tools,
                "Use image_generation for requested images. Report only confirmed saved image references.".into(),
            ))
        })
    }
}

#[derive(Default)]
pub struct StructuredOutputAutoToolChoiceCapability;
impl Capability for StructuredOutputAutoToolChoiceCapability {
    owner!("structured_output_auto_tool_choice");
    fn bind(self: Arc<Self>, _: BindContext<'_>) -> Result<Binding, SafeFailure> {
        Ok(Binding::default().with_hooks(self))
    }
}
impl BoundCapability for StructuredOutputAutoToolChoiceCapability {
    fn wraps(&self, _: HookPhase) -> bool {
        false
    }
    fn project<'a>(
        &'a self,
        _: RunView<'a>,
        mut p: AttemptProjection,
    ) -> HookFuture<'a, AttemptProjection> {
        Box::pin(async move {
            if matches!(
                p.output(),
                OutputRequirement::OutputTool {
                    forced_choice: None,
                    ..
                }
            ) && p.tool_choice().is_none()
                && p.profile().capabilities.tool_choice == Support::Yes
            {
                p.settings.tool_choice = Some(ToolChoice::Auto);
            }
            Ok(p)
        })
    }
}
