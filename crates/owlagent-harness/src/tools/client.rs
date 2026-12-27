use std::{collections::BTreeSet, sync::Arc};

use owlagent_core::SafeFailure;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::{
    ExternalContract, ExternalDelivery, ToolDeclaration, ToolSource, Toolset, registration::binding,
};
use crate::{
    capability::{Binding, Capability, CapabilityId, CapabilityRequirements, ResourceRequirement},
    run::BindContext,
};

pub(crate) const CLIENT_TOOLS_OWNER: &str = "owlagent.client_tools";

/// Data-only client declarations. The Host's resolver supplies executable validation.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClientTool {
    pub source: String,
    pub name: String,
    pub description: String,
    pub schema: Value,
    pub delivery: ExternalDelivery,
    #[serde(default)]
    pub metadata: std::collections::BTreeMap<String, String>,
}

#[derive(Clone, Debug)]
pub struct ClientToolsInput(pub Vec<ClientTool>);

type ResolveContract = dyn Fn(&ClientTool) -> Option<ExternalContract> + Send + Sync;

pub struct ClientToolsCapability {
    id: CapabilityId,
    defaults: Vec<ClientTool>,
    allow_override: bool,
    resolve: Arc<ResolveContract>,
}

impl ClientToolsCapability {
    /// `resolve` authenticates and validates the complete advertised contract. Return `None`
    /// for unsupported declarations; do not supply a permissive fallback validator.
    pub fn new(
        defaults: Vec<ClientTool>,
        allow_override: bool,
        resolve: impl Fn(&ClientTool) -> Option<ExternalContract> + Send + Sync + 'static,
    ) -> Self {
        Self {
            id: Self::owner(),
            defaults,
            allow_override,
            resolve: Arc::new(resolve),
        }
    }

    #[must_use]
    pub fn owner() -> CapabilityId {
        CapabilityId::new(CLIENT_TOOLS_OWNER)
    }
}

impl crate::capability::TypedCapabilityInput for ClientToolsCapability {
    type Input = ClientToolsInput;
}

impl Capability for ClientToolsCapability {
    fn id(&self) -> &CapabilityId {
        &self.id
    }

    fn requirements(&self) -> CapabilityRequirements {
        CapabilityRequirements {
            host_input: ResourceRequirement::Optional,
            ..Default::default()
        }
    }

    fn bind(self: std::sync::Arc<Self>, context: BindContext<'_>) -> Result<Binding, SafeFailure> {
        let tools = if context.has_input() {
            if !self.allow_override {
                return Err(binding("client_tools_override_denied"));
            }
            &context
                .input::<ClientToolsInput>()
                .ok_or_else(|| binding("client_tools_input_invalid"))?
                .0
        } else {
            &self.defaults
        };
        let mut ids = BTreeSet::new();
        let mut registrations = Toolset::<()>::default();
        for tool in tools {
            if tool.source.trim().is_empty()
                || tool.name.trim().is_empty()
                || tool.description.trim().is_empty()
                || tool.schema.get("type").and_then(Value::as_str) != Some("object")
                || !ids.insert((&tool.source, &tool.name))
                || crate::json_size::compact_bytes(&tool.metadata, 4096).is_none()
            {
                return Err(binding("client_tool_declaration_invalid"));
            }
            let contract = (self.resolve)(tool)
                .filter(ExternalContract::valid)
                .ok_or_else(|| binding("client_tool_contract_unverified"))?;
            let mut declaration = ToolDeclaration::new(&tool.name, tool.schema.clone());
            declaration.description = Some(tool.description.clone());
            declaration.source = ToolSource::Named(tool.source.clone());
            declaration.version.clone_from(&contract.version);
            registrations = registrations.external(declaration, contract, tool.delivery);
        }
        Ok(Binding::shared(registrations).with_hooks(self))
    }
}
impl crate::capability::BoundCapability for ClientToolsCapability {
    fn wraps(&self, _: crate::capability::HookPhase) -> bool {
        false
    }
    fn toolsets(self: std::sync::Arc<Self>) -> Vec<std::sync::Arc<dyn crate::tools::BoundToolset>> {
        vec![self]
    }
}
impl crate::tools::BoundToolset for ClientToolsCapability {
    fn id(&self) -> &'static str {
        "ClientToolsCapability"
    }
    fn prepare<'a>(
        &'a self,
        context: crate::capability::RunView<'a>,
    ) -> crate::capability::HookFuture<'a, crate::tools::Toolset> {
        let registrations = context
            .service::<Toolset>()
            .expect("ClientToolsCapability owns its binding scratch")
            .clone();
        Box::pin(std::future::ready(Ok(registrations)))
    }
}
