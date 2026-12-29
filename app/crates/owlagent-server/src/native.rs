//! Native Run resources owned by the Daemon rather than by the SDK definition.
use crate::{
    config::{
        AgentConfig, CapabilitiesConfig, Config, Mem0BackendConfig, ModelPreset, ResolvedConfig,
    },
    files,
    http::{Shared, fail},
};
use anyhow::Result;
use axum::http::StatusCode;
use owlagent::{
    BoxFuture,
    core::{ErrorKind, SafeFailure},
    harness::{
        capability::{
            MemoryAccess,
            file_memory::{FileMemoryMount, FileMemoryMounts},
            record_memory::{RecordMemoryMount, RecordMemoryMounts},
        },
        environment::EnvironmentFileRef,
        run::{
            ContextContribution, ContextRetention, EnvironmentSkillSource, InstructionBlock,
            InstructionPlacement, RequestContext, RunIdentity, SkillContent, SkillLimits,
            SkillMetadata, SkillRef, SkillRevision, SkillSource,
        },
    },
    model::{InstructionStability, PromptCacheRetention},
    storage::{
        memory::{
            file::DEFAULT_WRITE_BYTES,
            mem0::{Mem0Backend, Mem0RecordStore},
        },
        reference::LocalDirFileStore,
    },
};
use owlagent_protocol::Thread;
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    fs,
    io::Read,
    path::{Path, PathBuf},
    sync::Arc,
    time::Instant,
};

pub async fn file_memory(
    root: &Path,
    project: Option<&str>,
    global: &CapabilitiesConfig,
    agent: &AgentConfig,
) -> Result<Option<FileMemoryMounts>> {
    if !agent
        .capabilities
        .as_ref()
        .and_then(|a| a.file_memory)
        .unwrap_or(global.file_memory)
    {
        return Ok(None);
    }
    let memory = root.join("memory");
    let mut mounts = vec![memory_mount("global", "global", memory.join("global")).await?];
    if let Some(project) = project {
        let scope = format!("project/{project}");
        mounts.push(memory_mount("project", &scope, memory.join("projects").join(project)).await?);
    }
    Ok(Some(FileMemoryMounts(mounts)))
}

async fn memory_mount(name: &str, scope: &str, path: PathBuf) -> Result<FileMemoryMount> {
    files::private_dir(&path)?;
    let store = LocalDirFileStore::open(path, scope, DEFAULT_WRITE_BYTES).await?;
    Ok(FileMemoryMount {
        name: name.into(),
        cursor_key: scope.into(),
        access: MemoryAccess::ReadWrite,
        always_load: vec!["MEMORY.md".into()],
        store: Arc::new(store),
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
    if patch.and_then(|a| a.skills).unwrap_or(global.skills) {
        let catalog = InstalledSkills::new(&generation.skills, agent);
        if !catalog.entries.is_empty() {
            context.skill_sources.push(Arc::new(catalog));
        }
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

#[expect(
    clippy::too_many_lines,
    reason = "keep precedence and mount discovery together"
)]
pub async fn project_skills(
    config: &Config,
    thread: &Thread,
    agent: &AgentConfig,
    workspace: Option<&[String]>,
) -> Result<Vec<Arc<EnvironmentSkillSource>>> {
    if !matches!(
        thread.config.environment_profile_id.as_str(),
        "default" | "local"
    ) || !agent
        .capabilities
        .as_ref()
        .and_then(|p| p.skills)
        .unwrap_or(config.resolved.root.capabilities.skills)
    {
        return Ok(Vec::new());
    }
    let roots = if let Some(workspace) = workspace {
        workspace.to_vec()
    } else if !thread.config.workspace_roots.is_empty() {
        thread.config.workspace_roots.clone()
    } else if let Some(project) = thread
        .project_id
        .as_ref()
        .and_then(|id| config.projects.iter().find(|p| &p.project_id == id))
    {
        project.roots.clone()
    } else {
        return Ok(Vec::new());
    };
    let rules = agent.skill_rules.clone();
    tokio::task::spawn_blocking(move || {
        let addresses = roots
            .iter()
            .enumerate()
            .map(|(index, _)| EnvironmentFileRef {
                alias: if index == 0 {
                    "workspace".into()
                } else {
                    format!("workspace_{index}")
                },
                path: ".agents/skills".into(),
            })
            .collect::<Vec<_>>();
        let mut source = EnvironmentSkillSource::new("project", addresses.clone());
        let mut count = 0;
        for (root, address) in roots.iter().zip(addresses) {
            let Ok(root) = fs::canonicalize(root) else {
                continue;
            };
            let Ok(dir) = fs::canonicalize(root.join(&address.path)) else {
                continue;
            };
            if !dir.starts_with(&root) {
                continue;
            }
            for entry in fs::read_dir(&dir)?.take(256) {
                let entry = entry?;
                let Some(id) = entry
                    .file_name()
                    .into_string()
                    .ok()
                    .filter(|id| crate::config::valid_id(id))
                else {
                    continue;
                };
                if !entry.file_type()?.is_dir()
                    || rules
                        .iter()
                        .rev()
                        .find(|rule| rule.pattern == id || rule.pattern == "*")
                        .is_some_and(|rule| !rule.enabled)
                {
                    continue;
                }
                let file = entry.path().join("SKILL.md");
                if !fs::symlink_metadata(&file).is_ok_and(|m| m.is_file()) {
                    continue;
                }
                let Ok(file) = fs::canonicalize(file) else {
                    continue;
                };
                if !file.starts_with(&root) {
                    continue;
                }
                let mut bytes = Vec::new();
                fs::File::open(&file)?
                    .take(128 * 1024 + 1)
                    .read_to_end(&mut bytes)?;
                if bytes.len() > 128 * 1024 {
                    continue;
                }
                let Some(path) = file.to_str() else {
                    continue;
                };
                source = source.with_content_digest(
                    EnvironmentFileRef {
                        alias: address.alias.clone(),
                        path: path.to_owned(),
                    },
                    Sha256::digest(bytes).into(),
                );
                count += 1;
            }
        }
        Ok(if count == 0 {
            Vec::new()
        } else {
            vec![Arc::new(source)]
        })
    })
    .await?
}

const GLOBAL_SKILLS: &str = "global";

#[derive(Deserialize)]
struct SkillHeader {
    name: String,
    description: String,
}

struct InstalledSkills {
    entries: BTreeMap<String, (SkillMetadata, String)>,
}

impl InstalledSkills {
    fn new(skills: &BTreeMap<String, String>, agent: &AgentConfig) -> Self {
        let entries = skills
            .iter()
            .filter_map(|(id, text)| {
                if agent
                    .skill_rules
                    .iter()
                    .rev()
                    .find(|rule| rule.pattern == *id || rule.pattern == "*")
                    .is_some_and(|rule| !rule.enabled)
                {
                    return None;
                }
                let metadata = frontmatter(text)?;
                let reference = SkillRef {
                    source: GLOBAL_SKILLS.into(),
                    id: id.clone(),
                    revision: SkillRevision::Sha256(hex::encode(Sha256::digest(text.as_bytes()))),
                };
                Some((
                    id.clone(),
                    (
                        SkillMetadata {
                            reference,
                            name: metadata.name,
                            description: metadata.description,
                            location: None,
                        },
                        text.clone(),
                    ),
                ))
            })
            .collect();
        Self { entries }
    }
}

fn frontmatter(text: &str) -> Option<SkillHeader> {
    let mut lines = text.lines();
    (lines.next()? == "---").then_some(())?;
    let mut header = String::new();
    for line in lines {
        if line == "---" {
            let header: SkillHeader = yaml_serde::from_str(&header).ok()?;
            return (!header.name.trim().is_empty() && !header.description.trim().is_empty())
                .then_some(header);
        }
        header.push_str(line);
        header.push('\n');
    }
    None
}

impl SkillSource for InstalledSkills {
    fn source(&self) -> &str {
        GLOBAL_SKILLS
    }

    fn catalog<'a>(
        &'a self,
        _: &'a RunIdentity,
        limits: SkillLimits,
        _: Instant,
    ) -> BoxFuture<'a, Result<Vec<SkillMetadata>, SafeFailure>> {
        Box::pin(async move {
            Ok(self
                .entries
                .values()
                .take(limits.entries)
                .map(|(item, _)| item.clone())
                .collect())
        })
    }

    fn read<'a>(
        &'a self,
        _: &'a RunIdentity,
        reference: &'a SkillRef,
        limits: SkillLimits,
        _: Instant,
    ) -> BoxFuture<'a, Result<SkillContent, SafeFailure>> {
        Box::pin(async move {
            let (_, text) = self
                .entries
                .get(&reference.id)
                .filter(|(item, text)| {
                    &item.reference == reference && text.chars().count() <= limits.read_characters
                })
                .ok_or_else(|| {
                    SafeFailure::new(
                        ErrorKind::CapabilityOrLifecycle,
                        "skill_revision_unavailable",
                        "The exact skill revision is unavailable.",
                    )
                })?;
            Ok(SkillContent {
                reference: reference.clone(),
                text: text.clone(),
            })
        })
    }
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
