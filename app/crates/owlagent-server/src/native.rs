//! Native Run resources owned by the Daemon rather than by the SDK definition.
use crate::{
    config::{AgentConfig, CapabilitiesConfig, Mem0BackendConfig, ModelPreset, ResolvedConfig},
    http::{Shared, fail},
};
use anyhow::Result;
use axum::http::StatusCode;
use owlagent::{
    BoxFuture,
    core::SafeFailure,
    harness::{
        capability::{
            MemoryAccess,
            file_memory::{FileMemoryMount, FileMemoryMounts},
            record_memory::{RecordMemoryMount, RecordMemoryMounts},
        },
        run::{
            ContextContribution, ContextRetention, InstructionBlock, InstructionPlacement,
            RequestContext,
        },
    },
    model::{InstructionStability, PromptCacheRetention},
    storage::memory::mem0::{Mem0Backend, Mem0RecordStore},
};
use std::sync::Arc;

pub(crate) fn memory_enabled(root: &crate::config::RootConfig, agent: &AgentConfig) -> bool {
    root.memory.enabled
        && root.capabilities.file_memory
        && agent
            .capabilities
            .as_ref()
            .and_then(|a| a.file_memory)
            .unwrap_or(true)
}

pub async fn file_memory(
    app: &crate::http::Shared,
    project: Option<&str>,
    root: &crate::config::RootConfig,
    agent: &AgentConfig,
    bot: bool,
) -> Result<Option<FileMemoryMounts>> {
    use crate::memory::Scope;
    if !memory_enabled(root, agent) {
        return Ok(None);
    }
    let mounts = if bot {
        vec![
            memory_mount(app, "global", &Scope::Global).await?,
            memory_mount(app, "bot", &Scope::Bot).await?,
        ]
    } else {
        let mut mounts = vec![memory_mount(app, "global", &Scope::Global).await?];
        if let Some(project) = project {
            mounts.push(memory_mount(app, "project", &Scope::Project(project.into())).await?);
        }
        mounts
    };
    Ok(Some(FileMemoryMounts(mounts)))
}

pub(crate) async fn memory_mount(
    app: &crate::http::Shared,
    name: &str,
    scope: &crate::memory::Scope,
) -> Result<FileMemoryMount> {
    Ok(FileMemoryMount {
        name: name.into(),
        cursor_key: scope.store_key(),
        access: MemoryAccess::ReadWrite,
        always_load: vec!["MEMORY.md".into()],
        store: crate::memory::Store::open(app, scope).await?,
    })
}

pub fn request_context(
    generation: &ResolvedConfig,
    agent: &AgentConfig,
    preset: Option<&ModelPreset>,
) -> Result<RequestContext> {
    let patch = agent.capabilities.as_ref();
    let global = &generation.root.capabilities;
    let mut context = RequestContext::default();
    if patch
        .and_then(|a| a.file_context)
        .unwrap_or(global.file_context)
        && let Some(instructions) = &generation.instructions
    {
        let block = InstructionBlock {
            stable_id: "host:global-agents-md".into(),
            placement: InstructionPlacement {
                position: 0,
                exclusive: false,
            },
            role: None,
            stability: InstructionStability::Static,
            text: instructions.clone(),
            retention: ContextRetention::Required,
        };
        context.capture = Some(Arc::new(move |_, _| {
            Ok(ContextContribution {
                instructions: vec![block.clone()],
                data: Vec::new(),
            })
        }));
    }
    if let Some(retained) = preset
        .and_then(|p| p.prompt_cache.as_ref())
        .and_then(|p| p.retained.as_deref())
    {
        context.prompt_cache_retention = Some(match retained {
            "in_memory" => PromptCacheRetention::InMemory,
            "24h" => PromptCacheRetention::Hours24,
            _ => return Err(fail(StatusCode::UNPROCESSABLE_ENTITY)),
        });
    }
    Ok(context)
}

pub fn record_memory(
    app: &Shared,
    root: &CapabilitiesConfig,
    agent: &AgentConfig,
    project: Option<&str>,
) -> Result<Option<RecordMemoryMounts>> {
    if agent
        .capabilities
        .as_ref()
        .and_then(|patch| patch.record_memory)
        == Some(false)
    {
        return Ok(None);
    }
    let Some(config) = &root.record_memory else {
        return Ok(None);
    };
    let token = app.credentials.secret(&config.auth)?;
    let backend = match config.backend {
        Mem0BackendConfig::Platform => Mem0Backend::Platform,
        Mem0BackendConfig::Oss => Mem0Backend::Oss,
    };
    let scope = project.map_or_else(|| "personal".into(), |id| format!("project/{id}"));
    let store = Mem0RecordStore::new_with_access(
        backend,
        &config.endpoint,
        &scope,
        &token,
        agent.private_network_access.unwrap_or_default(),
    )?;
    let cursor_key = format!(
        "mem0/{scope}/{}",
        crate::checkpoint::hash(config.endpoint.as_bytes())
    );
    Ok(Some(RecordMemoryMounts(vec![RecordMemoryMount {
        name: "mem0".into(),
        cursor_key,
        access: MemoryAccess::ReadWrite,
        recall: true,
        store: Arc::new(store),
    }])))
}

/// Drop disallowed registrations before direct dispatch, `CodeAct`, or lazy discovery.
pub struct ToolAllowlist(pub Vec<String>);

impl owlagent::harness::tools::ToolsetLayer for ToolAllowlist {
    fn apply<'a>(
        &'a self,
        _: owlagent::harness::capability::RunView<'a>,
        inventory: &'a mut owlagent::harness::tools::Inventory,
    ) -> BoxFuture<'a, Result<(), SafeFailure>> {
        use owlagent::harness::tools::ToolSource;
        Box::pin(async move {
            inventory.retain(|_, tool| {
                self.0.contains(&tool.name)
                    || tool
                        .presentation
                        .rename
                        .as_ref()
                        .is_some_and(|name| self.0.contains(name))
                    || match &tool.source {
                        ToolSource::Mcp(server) => {
                            self.0.contains(&crate::mcp::tool_id(server, &tool.name))
                        }
                        ToolSource::Named(group) => {
                            self.0.contains(&format!("tool/{group}/{}", tool.name))
                        }
                        ToolSource::Native => false,
                    }
            });
            Ok(())
        })
    }
}

pub fn allows_tool(agent: &AgentConfig, name: &str) -> bool {
    agent
        .tools
        .as_ref()
        .is_none_or(|tools| tools.iter().any(|item| item == name))
}
