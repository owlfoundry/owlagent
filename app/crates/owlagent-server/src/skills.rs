//! Snapshot the authorized skill catalog once; display and invocation share its precedence.
use crate::{
    config::Config,
    http::{ApiResult, Shared, fail, require},
    threads,
};
use anyhow::Result;
use axum::{
    Json, Router,
    extract::{Query, State},
    http::StatusCode as Code,
    routing::get,
};
use owlagent::{
    BoxFuture,
    core::{ErrorKind, SafeFailure},
    harness::run::{
        ContextRetention, RequestContext, RunIdentity, SkillContent, SkillLimits, SkillMetadata,
        SkillRef, SkillRevision, SkillSelection, SkillSource,
    },
};
use owlagent_protocol::{SkillInfo, SkillMention, Thread, ThreadRole};
use serde::Deserialize;
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    io::Read,
    path::{Path, PathBuf},
    sync::Arc,
    time::Instant,
};

const MAX_FILE: usize = 16 * 1024;
const MAX_DIRECTORY: usize = 256;
const MAX_REFERENCES: usize = 32;
const MAX_ACTIVATED_BYTES: usize = 64 * 1024;
const COORDINATION: [(&str, &str); 4] = [
    (
        "coordinate-pair-design",
        "Choose independent design questions, send each Worker the shared constraints and expected artifact, compare alternatives, and report the selected contract and trade-offs before implementation.",
    ),
    (
        "coordinate-pair-review",
        "Give a Worker the acceptance criteria and current diff. Ask for concrete defects and reproduction evidence. Verify findings yourself, fix confirmed in-scope defects, and accept a clean review.",
    ),
    (
        "coordinate-parallel",
        "Partition work into independent tasks with explicit ownership and non-overlapping writes. Give each Worker the relevant constraints. Integrate and verify outcomes in the Coordinator.",
    ),
    (
        "coordinate-worktree-pr",
        "Use a dedicated worktree from the verified base. Keep project roots out of cleanup. Separate implementation and validation from commit, push, and pull request, then perform only the publication steps the owner authorized.",
    ),
];

#[derive(Clone)]
struct Entry {
    info: SkillInfo,
    text: String,
}
#[derive(Clone, Default)]
pub(crate) struct Catalog(BTreeMap<String, Entry>);

#[derive(Deserialize)]
struct Header {
    name: String,
    description: String,
}

fn header(text: &str) -> Option<Header> {
    let mut lines = text.lines();
    if lines.next()? != "---" {
        return None;
    }
    let mut frontmatter = String::new();
    for line in lines {
        if line == "---" {
            let value: Header = yaml_serde::from_str(&frontmatter).ok()?;
            return (!value.name.trim().is_empty() && !value.description.trim().is_empty())
                .then_some(value);
        }
        frontmatter.push_str(line);
        frontmatter.push('\n');
    }
    None
}

impl Catalog {
    fn add(&mut self, id: &str, source: &str, text: String) {
        if text.len() > MAX_FILE {
            return;
        }
        let Some(header) = header(&text) else {
            return;
        };
        if let Some(existing) = self.0.get_mut(id) {
            if !existing.info.shadowed_sources.iter().any(|s| s == source) {
                existing.info.shadowed_sources.push(source.into());
            }
            return;
        }
        let revision = crate::checkpoint::hash(text.as_bytes());
        self.0.insert(
            id.into(),
            Entry {
                info: SkillInfo {
                    id: id.into(),
                    source: source.into(),
                    revision,
                    name: header.name,
                    description: header.description,
                    shadowed_sources: vec![],
                },
                text,
            },
        );
    }

    pub(crate) fn bind(&self, context: &mut RequestContext, selected: Option<&[SkillMention]>) {
        let mut sources: BTreeMap<String, BTreeMap<String, Entry>> = BTreeMap::new();
        for (id, entry) in &self.0 {
            sources
                .entry(entry.info.source.clone())
                .or_default()
                .insert(id.clone(), entry.clone());
        }
        context
            .skill_sources
            .extend(sources.into_iter().map(|(source, entries)| {
                Arc::new(Snapshot { source, entries }) as Arc<dyn SkillSource>
            }));
        context.selected_skills = selected.map(|references| {
            let mut seen = BTreeSet::new();
            references
                .iter()
                .filter(|r| seen.insert((&r.source, &r.id)))
                .map(|r| SkillSelection {
                    reference: SkillRef {
                        source: r.source.clone(),
                        id: r.id.clone(),
                        revision: SkillRevision::Sha256(r.revision.clone()),
                    },
                    retention: ContextRetention::Required,
                })
                .collect()
        });
    }

    pub(crate) fn guidance(&self, selected: &[SkillMention]) -> Vec<String> {
        let mut seen = BTreeSet::new();
        selected
            .iter()
            .filter(|r| seen.insert(&r.id))
            .filter_map(|r| self.0.get(&r.id))
            .map(|e| format!("Selected skill {}:\n{}", e.info.id, e.text))
            .collect()
    }

    pub(crate) fn mentions(
        &self,
        parts: &[Value],
        explicit: Option<&[SkillMention]>,
    ) -> Result<Vec<SkillMention>> {
        let mut found = Vec::new();
        let mut activated = BTreeSet::new();
        let mut bytes = 0;
        for (part, text) in parts
            .iter()
            .enumerate()
            .filter_map(|(i, p)| p.as_str().or_else(|| p["text"].as_str()).map(|t| (i, t)))
        {
            if text.trim_start().starts_with('/') {
                continue;
            }
            for (start, word) in words(text) {
                let Some(id) = word
                    .strip_prefix('$')
                    .filter(|id| id.as_bytes().first().is_some_and(u8::is_ascii_lowercase))
                else {
                    continue;
                };
                let Some(entry) = self.0.get(id) else {
                    continue;
                };
                if activated.insert(id) {
                    bytes += entry.text.len();
                }
                found.push(SkillMention {
                    part,
                    start,
                    end: start + word.len(),
                    id: id.into(),
                    source: entry.info.source.clone(),
                    revision: entry.info.revision.clone(),
                });
                require(
                    found.len() <= MAX_REFERENCES && bytes <= MAX_ACTIVATED_BYTES,
                    Code::PAYLOAD_TOO_LARGE,
                )?;
            }
        }
        if let Some(explicit) = explicit {
            require(
                explicit.len() <= MAX_REFERENCES
                    && explicit.iter().all(|reference| found.contains(reference)),
                Code::CONFLICT,
            )?;
        }
        Ok(found)
    }
}

fn words(text: &str) -> impl Iterator<Item = (usize, &str)> {
    text.split_whitespace()
        .map(move |word| (word.as_ptr() as usize - text.as_ptr() as usize, word))
}

struct Snapshot {
    source: String,
    entries: BTreeMap<String, Entry>,
}
impl Snapshot {
    fn reference(entry: &Entry) -> SkillRef {
        SkillRef {
            source: entry.info.source.clone(),
            id: entry.info.id.clone(),
            revision: SkillRevision::Sha256(entry.info.revision.clone()),
        }
    }
}
impl SkillSource for Snapshot {
    fn source(&self) -> &str {
        &self.source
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
                .map(|entry| SkillMetadata {
                    reference: Self::reference(entry),
                    name: entry.info.name.clone(),
                    description: entry.info.description.clone(),
                    location: None,
                })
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
            let entry = self
                .entries
                .get(&reference.id)
                .filter(|e| {
                    &Self::reference(e) == reference && e.text.len() <= limits.read_characters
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
                text: entry.text.clone(),
            })
        })
    }
}

fn directories(dir: &Path) -> Vec<PathBuf> {
    let Ok(entries) = fs::read_dir(dir) else {
        return vec![];
    };
    let mut paths: Vec<_> = entries
        .take(MAX_DIRECTORY)
        .filter_map(std::result::Result::ok)
        .filter(|p| p.file_type().is_ok_and(|t| t.is_dir()))
        .map(|entry| entry.path())
        .collect();
    paths.sort();
    paths
}

fn scan(out: &mut Catalog, allowed: &Path, relative: &str, source: &str) {
    let Ok(root) = fs::canonicalize(allowed) else {
        return;
    };
    let Ok(dir) = fs::canonicalize(root.join(relative)) else {
        return;
    };
    if !dir.starts_with(&root) {
        return;
    }
    for entry in directories(&dir) {
        let file = entry.join("SKILL.md");
        let Some(id) = entry
            .file_name()
            .and_then(|name| name.to_str())
            .filter(|id| crate::config::valid_id(id))
        else {
            continue;
        };
        if !fs::symlink_metadata(&file).is_ok_and(|m| m.is_file()) {
            continue;
        }
        let Ok(file) = fs::canonicalize(file) else {
            continue;
        };
        if !file.starts_with(&root) {
            continue;
        }
        let mut text = String::new();
        if fs::File::open(file)
            .and_then(|f| f.take((MAX_FILE + 1) as u64).read_to_string(&mut text))
            .is_ok()
        {
            out.add(id, source, text);
        }
    }
}

pub(crate) async fn resolve(
    app: &Shared,
    snapshot: &Config,
    thread: &Thread,
    workspace: Option<&[String]>,
) -> Result<Catalog> {
    let root = &snapshot.resolved.root;
    let agent = root
        .agents
        .get(&thread.config.agent_id)
        .ok_or_else(|| fail(Code::UNPROCESSABLE_ENTITY))?;
    if !agent
        .capabilities
        .as_ref()
        .and_then(|p| p.skills)
        .unwrap_or(root.capabilities.skills)
    {
        return Ok(Catalog::default());
    }
    let roots = if matches!(
        thread.config.environment_profile_id.as_str(),
        "local" | "default"
    ) {
        workspace
            .map(<[String]>::to_vec)
            .or_else(|| {
                (!thread.config.workspace_roots.is_empty())
                    .then(|| thread.config.workspace_roots.clone())
            })
            .or_else(|| {
                snapshot
                    .projects
                    .iter()
                    .find(|p| Some(&p.project_id) == thread.project_id.as_ref())
                    .map(|p| p.roots.clone())
            })
    } else {
        None
    };
    let local = matches!(
        thread.config.environment_profile_id.as_str(),
        "local" | "default"
    );
    let coordinator = thread.role == ThreadRole::Coordinator;
    let snapshot = snapshot.resolved.clone();
    let rules = agent.skill_rules.clone();
    let plugins = app.root.join("content-plugins");
    tokio::task::spawn_blocking(move || {
        let mut out = Catalog::default();
        if coordinator {
            for (id, body) in COORDINATION {
                out.add(
                    id,
                    "builtin",
                    format!(
                        "---\nname: {id}\ndescription: Coordinator workflow for {id}\n---\n{body}\n"
                    ),
                );
            }
        }
        for (id, text) in &snapshot.skills {
            out.add(id, "global", text.clone());
        }
        if local {
            for (i, root) in roots.into_iter().flatten().enumerate() {
                scan(
                    &mut out,
                    Path::new(&root),
                    ".agents/skills",
                    &format!("project:{i}"),
                );
            }
            if let Some(home) = std::env::home_dir() {
                scan(&mut out, &home, ".agents/skills", "home");
            }
            for plugin in directories(&plugins) {
                if let Some(id) = plugin
                    .file_name()
                    .and_then(|name| name.to_str())
                    .filter(|id| crate::config::valid_id(id))
                {
                    scan(&mut out, &plugin, "skills", &format!("plugin:{id}"));
                }
            }
        }
        out.0.retain(|id, entry| {
            let reserved = COORDINATION.iter().any(|(name, _)| name == id);
            (!reserved || entry.info.source == "builtin")
                && rules
                    .iter()
                    .rev()
                    .find(|rule| rule.pattern == *id || rule.pattern == "*")
                    .is_none_or(|rule| rule.enabled)
        });
        out
    })
    .await
    .map_err(Into::into)
}

#[derive(Deserialize)]
struct Filter {
    thread_id: String,
}

pub(crate) fn routes() -> Router<Shared> {
    Router::new().route("/skills", get(list))
}
async fn list(
    State(app): State<Shared>,
    Query(filter): Query<Filter>,
) -> ApiResult<Json<Vec<SkillInfo>>> {
    let thread = app
        .db
        .read(move |db| threads::find_visible(db, &filter.thread_id))
        .await?;
    let config = app.config.borrow().clone();
    let catalog = resolve(&app, &config, &thread, None).await?;
    Ok(Json(catalog.0.into_values().map(|e| e.info).collect()))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn mentions_are_exact_bytes_and_reject_stale_explicit_refs() {
        let mut catalog = Catalog::default();
        catalog.add(
            "sample",
            "global",
            "---\nname: Sample\ndescription: Example\n---\nBody".into(),
        );
        catalog.add(
            "sample",
            "project:0",
            "---\nname: Override\ndescription: Example\n---\nBody".into(),
        );
        assert_eq!(catalog.0["sample"].info.shadowed_sources, ["project:0"]);
        let parts = [
            Value::from("字 $sample\n$PATH $sample, x$sample"),
            Value::from("/help $sample"),
        ];
        let refs = catalog.mentions(&parts, None).unwrap();
        assert_eq!(refs.len(), 1);
        assert_eq!((refs[0].part, refs[0].start, refs[0].end), (0, 4, 11));
        let mut stale = refs;
        stale[0].revision.clear();
        assert!(catalog.mentions(&parts, Some(&stale)).is_err());
    }
}
