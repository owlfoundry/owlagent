use super::block;
use crate::{
    capability::{
        Binding, BoundCapability, Capability, CapabilityRequirements, HookFuture, HookPhase,
        ResourceRequirement, RunView, TypedCapabilityInput,
    },
    environment::{
        Action, Environment, EnvironmentFileRef, FileKind, MountId, ReadScope, Selector,
    },
    run::{BindContext, ContextContribution},
};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use owlagent_core::{Content, ContextGroup, Message, RequestPart, SafeFailure};
use serde_json::json;
use sha2::{Digest as _, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    sync::Arc,
    time::Duration,
};
use time::{OffsetDateTime, format_description::well_known::Rfc3339};
use tokio::sync::{Mutex, OnceCell};

pub type RuntimeMetadata = BTreeMap<String, String>;
#[derive(Clone)]
pub struct RuntimeContextCapability {
    pub clock: Arc<dyn Fn() -> OffsetDateTime + Send + Sync>,
    pub include_time: bool,
    pub include_elapsed: bool,
    pub include_usage: bool,
    pub metadata_keys: BTreeSet<String>,
    pub max_bytes: usize,
}
impl Default for RuntimeContextCapability {
    fn default() -> Self {
        Self {
            clock: Arc::new(OffsetDateTime::now_utc),
            include_time: true,
            include_elapsed: true,
            include_usage: true,
            metadata_keys: BTreeSet::new(),
            max_bytes: 4096,
        }
    }
}
impl TypedCapabilityInput for RuntimeContextCapability {
    type Input = RuntimeMetadata;
}
impl Capability for RuntimeContextCapability {
    owner!("runtime_context");
    fn requirements(&self) -> CapabilityRequirements {
        CapabilityRequirements {
            host_input: ResourceRequirement::Optional,
            ..Default::default()
        }
    }
    fn bind(self: Arc<Self>, _: BindContext<'_>) -> Result<Binding, SafeFailure> {
        Ok(Binding::new(Runtime {
            start: (self.clock)(),
            config: self,
        }))
    }
}
struct Runtime {
    config: Arc<RuntimeContextCapability>,
    start: OffsetDateTime,
}
impl BoundCapability for Runtime {
    fn wraps(&self, _: HookPhase) -> bool {
        false
    }
    fn context<'a>(&'a self, v: RunView<'a>) -> HookFuture<'a, ContextContribution> {
        Box::pin(async move {
            let c = &self.config;
            let now = (c.clock)();
            let mut text = String::new();
            let mut add = |line: String| {
                if text.len() + line.len() <= c.max_bytes {
                    text.push_str(&line);
                }
            };
            if c.include_time
                && let Ok(utc) = now.format(&Rfc3339)
            {
                add(format!("Time: {utc}\n"));
            }
            if c.include_elapsed {
                let elapsed = Duration::try_from(now - self.start).unwrap_or_default();
                add(format!("Elapsed: {}s\n", elapsed.as_secs()));
            }
            if c.include_usage {
                let s = v.summary();
                add(format!(
                    "Usage: {}\n",
                    json!({"step":s.step,"input_tokens":s.last_input_tokens,"context_window":s.context_window})
                ));
            }
            if let Some(input) = v.input::<RuntimeMetadata>() {
                for k in &c.metadata_keys {
                    if let Some(x) = input.get(k)
                        && x.len() <= c.max_bytes
                    {
                        add(format!("Metadata: {}\n", json!({(k):x})));
                    }
                }
            }
            // Bind the saved time/elapsed/usage snapshot to the current disclosure policy
            // and authorized metadata. A successor must not revive removed metadata.
            let metadata: BTreeMap<_, _> = c
                .metadata_keys
                .iter()
                .map(|key| {
                    (
                        key,
                        v.input::<RuntimeMetadata>()
                            .and_then(|values| values.get(key)),
                    )
                })
                .collect();
            let binding = json!([
                c.include_time,
                c.include_elapsed,
                c.include_usage,
                c.max_bytes,
                metadata
            ]);
            let mut contribution = block("runtime", ContextGroup::RuntimeState, text);
            if let Some(data) = contribution.data.first_mut() {
                data.volatile_binding = Some(hex::encode(Sha256::digest(binding.to_string())));
            }
            Ok(contribution)
        })
    }
}

fn environment() -> CapabilityRequirements {
    CapabilityRequirements {
        environment: ResourceRequirement::Required,
        ..Default::default()
    }
}
fn selector(alias: &str, path: &str) -> Selector {
    Selector {
        alias: Some(alias.into()),
        path: Some(path.into()),
        ..Default::default()
    }
}
#[derive(Clone)]
pub struct FileContextCapability {
    pub discover_agents: bool,
    pub paths: Vec<EnvironmentFileRef>,
    pub max_file_bytes: usize,
    pub max_bytes: usize,
}
impl Default for FileContextCapability {
    fn default() -> Self {
        Self {
            discover_agents: true,
            paths: Vec::new(),
            max_file_bytes: 16 * 1024,
            max_bytes: 64 * 1024,
        }
    }
}
impl Capability for FileContextCapability {
    owner!("file_context");
    fn requirements(&self) -> CapabilityRequirements {
        environment()
    }
    fn bind(self: Arc<Self>, _: BindContext<'_>) -> Result<Binding, SafeFailure> {
        Ok(Binding::new(Guidance {
            config: self,
            files: OnceCell::new(),
        }))
    }
}
struct File {
    mount: MountId,
    selector: Selector,
    content: String,
    text: String,
}
impl File {
    fn present(&self, part: &RequestPart) -> bool {
        // Environment file_read returns bounded bytes, not the rendered guidance.
        #[derive(serde::Deserialize)]
        struct Read<'a> {
            base64: &'a str,
        }
        let content = match part {
            RequestPart::Instructions { content, .. } | RequestPart::UserInput { content, .. } => {
                content
            }
            RequestPart::ToolReturn(t) => &t.content,
            _ => return false,
        };
        content.iter().any(|c| {
            let Content::Text(s) = c else {
                return false;
            };
            s.contains(&self.content)
                || (matches!(part, RequestPart::ToolReturn(_))
                    && serde_json::from_str::<Read<'_>>(s)
                        .is_ok_and(|r| r.base64 == STANDARD.encode(&self.content)))
        })
    }
}
struct Guidance {
    config: Arc<FileContextCapability>,
    files: OnceCell<Vec<File>>,
}
impl Guidance {
    async fn capture(&self, env: &Environment, v: &RunView<'_>) -> Vec<File> {
        let c = &self.config;
        let outline = env.outline();
        let mut paths = c.paths.clone();
        if c.discover_agents {
            paths.extend(outline.mounts.iter().map(|m| EnvironmentFileRef {
                alias: m.alias.clone(),
                path: "AGENTS.md".into(),
            }));
        }
        let mut remaining = c.max_bytes;
        let mut files = Vec::new();
        let mut seen = BTreeSet::new();
        for f in paths {
            if remaining == 0 {
                break;
            }
            let Some(mount) = outline.mounts.iter().find(|m| m.alias == f.alias) else {
                continue;
            };
            if !seen.insert((mount.id, f.path.clone())) {
                continue;
            }
            let route = selector(&f.alias, &f.path);
            let header = format!("Project guidance {}:\n", json!(f));
            let limit = remaining
                .saturating_sub(header.len() + 1)
                .min(c.max_file_bytes);
            if limit == 0 {
                continue;
            }
            if let Ok(bytes) = env
                .read(
                    route.clone(),
                    mount.id,
                    limit,
                    ReadScope::Confined,
                    &v.child_token(),
                )
                .await
                && let Ok(content) = std::str::from_utf8(&bytes)
                && !content.trim().is_empty()
            {
                let text = format!("{header}{content}\n");
                remaining -= text.len();
                files.push(File {
                    mount: mount.id,
                    selector: route,
                    content: content.to_owned(),
                    text,
                });
            }
        }
        files
    }
}
impl BoundCapability for Guidance {
    fn wraps(&self, _: HookPhase) -> bool {
        false
    }
    fn context<'a>(&'a self, v: RunView<'a>) -> HookFuture<'a, ContextContribution> {
        Box::pin(async move {
            let env = v.environment().expect("required environment");
            let files = self.files.get_or_init(|| self.capture(env, &v)).await;
            let mut text = String::new();
            for f in files {
                if [Action::Read, Action::Stat]
                    .iter()
                    .any(|a| env.check_read(f.selector.clone(), f.mount, *a).is_err())
                {
                    continue;
                }
                let present = v.history().messages.iter().any(|m| {
                    let Message::Request(request) = m else {
                        return false;
                    };
                    request.parts.iter().any(|part| f.present(part))
                });
                if !present {
                    text.push_str(&f.text);
                }
            }
            Ok(block("guidance", ContextGroup::EnvironmentContext, text))
        })
    }
}

#[derive(Clone, Copy)]
pub struct WorkspaceOutlineCapability {
    pub max_depth: usize,
    pub max_entries: usize,
    pub max_bytes: usize,
    pub max_provider_calls: usize,
}
impl Default for WorkspaceOutlineCapability {
    fn default() -> Self {
        Self {
            max_depth: 2,
            max_entries: 128,
            max_bytes: 8192,
            max_provider_calls: 16,
        }
    }
}
impl Capability for WorkspaceOutlineCapability {
    owner!("workspace_outline");
    fn requirements(&self) -> CapabilityRequirements {
        environment()
    }
    fn bind(self: Arc<Self>, _: BindContext<'_>) -> Result<Binding, SafeFailure> {
        Ok(Binding::new(Outline {
            limits: *self,
            cache: Mutex::default(),
        }))
    }
}
#[derive(Default)]
struct Scan {
    mounts: Vec<MountId>,
    revision: String,
    paths: Vec<(MountId, Selector)>,
    text: String,
}
struct Outline {
    limits: WorkspaceOutlineCapability,
    cache: Mutex<Scan>,
}
impl Outline {
    async fn scan(&self, env: &Environment, v: &RunView<'_>) -> Scan {
        let c = self.limits;
        let mut scan = Scan::default();
        let mut queue: VecDeque<_> = env
            .outline()
            .mounts
            .into_iter()
            .filter(|m| m.actions.contains(&Action::List))
            .map(|m| (m.id, m.alias, ".".to_owned(), 1, 0))
            .collect();
        let mut remaining = c.max_entries;
        for _ in 0..c.max_provider_calls {
            let Some((id, alias, path, depth, offset)) = queue.pop_front() else {
                break;
            };
            if remaining == 0 || depth > c.max_depth {
                break;
            }
            let route = selector(&alias, &path);
            let Ok((entries, more)) = env
                .list(
                    route.clone(),
                    id,
                    offset,
                    remaining.min(256),
                    ReadScope::Confined,
                    &v.child_token(),
                )
                .await
            else {
                continue;
            };
            scan.paths.push((id, route));
            if more && !entries.is_empty() {
                queue.push_front((id, alias.clone(), path, depth, offset + entries.len()));
            }
            for entry in entries {
                let line = format!("{}\n", json!({"alias":alias,"file":entry}));
                if scan.text.len() + line.len() > c.max_bytes {
                    remaining = 0;
                    break;
                }
                scan.text.push_str(&line);
                remaining -= 1;
                if depth < c.max_depth && entry.kind == FileKind::Directory {
                    queue.push_back((id, alias.clone(), entry.path, depth + 1, 0));
                }
            }
        }
        scan
    }
}
impl BoundCapability for Outline {
    fn wraps(&self, _: HookPhase) -> bool {
        false
    }
    fn context<'a>(&'a self, v: RunView<'a>) -> HookFuture<'a, ContextContribution> {
        Box::pin(async move {
            let env = v.environment().expect("required environment");
            let mut cache = self.cache.lock().await;
            let outline = env.outline();
            let mounts = outline.mounts.iter().map(|m| m.id).collect::<Vec<_>>();
            if cache.mounts != mounts || cache.revision != outline.revision {
                let mut scan = self.scan(env, &v).await;
                scan.mounts = mounts;
                scan.revision = env.outline().revision;
                *cache = scan;
            }
            if cache
                .paths
                .iter()
                .any(|(id, s)| env.check_read(s.clone(), *id, Action::List).is_err())
            {
                return Ok(ContextContribution::default());
            }
            Ok(block(
                "outline",
                ContextGroup::EnvironmentContext,
                cache.text.clone(),
            ))
        })
    }
}
