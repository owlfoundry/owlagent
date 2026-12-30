//! Preview and apply declarative subagent imports against the editable configuration tree.
use crate::{
    checkpoint::hash,
    config::{AgentConfig, Config},
    http::{ApiResult, Shared, fail, require},
};
use anyhow::{Context, Result};
use axum::{Json, Router, extract::State, http::StatusCode as Code, routing::post};
use owlagent_protocol::{
    ApplySubagentImport, ImportProduct, ImportScope, ImportSubagents, ImportedSubagent,
    SubagentImportPreview,
};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    io::{ErrorKind, Read},
    path::{Component, Path, PathBuf},
};

const FILE_LIMIT: u64 = 1024 * 1024;
const COUNT_LIMIT: usize = 1024;
const TOTAL_LIMIT: usize = 16 * 1024 * 1024;

pub(crate) fn routes() -> Router<Shared> {
    Router::new()
        .route("/subagents/import/preview", post(preview))
        .route("/subagents/import/apply", post(apply))
}

async fn preview(
    State(app): State<Shared>,
    Json(input): Json<ImportSubagents>,
) -> ApiResult<Json<SubagentImportPreview>> {
    Ok(Json(run(app, input, None).await?))
}

async fn apply(
    State(app): State<Shared>,
    Json(input): Json<ApplySubagentImport>,
) -> ApiResult<Json<SubagentImportPreview>> {
    Ok(Json(
        run(app, input.source, Some(input.preview_digest)).await?,
    ))
}

async fn run(
    app: Shared,
    input: ImportSubagents,
    expected: Option<String>,
) -> Result<SubagentImportPreview> {
    let config = app.config.borrow().clone();
    tokio::task::spawn_blocking(move || {
        let location = app
            .sources
            .lock()
            .map_err(|_| fail(Code::INTERNAL_SERVER_ERROR))?;
        let plan = plan(&config, &location, &input)?;
        if let Some(expected) = expected {
            require(expected == plan.preview.preview_digest, Code::CONFLICT)?;
            for (dest, bytes) in plan.writes {
                fs::create_dir_all(dest.parent().context("agent directory")?)?;
                crate::files::publish(&dest, bytes.as_bytes())?;
            }
        }
        Ok(plan.preview)
    })
    .await?
}

struct Plan {
    preview: SubagentImportPreview,
    writes: Vec<(PathBuf, String)>,
}

fn source_root(config: &Config, project: Option<&str>) -> Result<PathBuf> {
    let source = if let Some(id) = project {
        config
            .projects
            .iter()
            .find(|p| p.project_id == id)
            .and_then(|p| p.roots.first())
            .map(PathBuf::from)
    } else {
        std::env::home_dir()
    }
    .ok_or_else(|| fail(Code::NOT_FOUND))?;
    require(
        source.is_absolute() && !source.is_symlink() && source.is_dir(),
        Code::BAD_REQUEST,
    )?;
    Ok(crate::acp_scope::canonical_workspace_path(&source)?)
}

fn enrolled_children(root: &crate::config::RootConfig, parent: &str) -> Result<BTreeSet<String>> {
    require(
        root.agents.get(parent).is_some_and(|a| {
            a.runtime() == owlagent_protocol::AgentRuntime::Native && a.imported_from.is_none()
        }),
        Code::UNPROCESSABLE_ENTITY,
    )?;
    Ok(crate::config::enrolled_child_ids(root, parent)
        .into_iter()
        .map(str::to_owned)
        .collect())
}

fn plan(config: &Config, location: &Path, input: &ImportSubagents) -> Result<Plan> {
    let project = match (input.scope, input.project_id.as_deref()) {
        (ImportScope::User, None) => None,
        (ImportScope::Project, Some(id)) => Some(id),
        _ => return Err(fail(Code::BAD_REQUEST)),
    };
    let source = source_root(config, project)?;
    let root = &config.resolved.root;
    let mut enrolled = input
        .enroll_in
        .as_deref()
        .map(|parent| enrolled_children(root, parent))
        .transpose()?;
    let definitions = load(&source, input.product)?;
    let mut items = Vec::new();
    let mut writes = Vec::new();
    let mut ids = BTreeSet::new();
    for (name, mut agent) in definitions {
        require(crate::config::valid_id(&name), Code::UNPROCESSABLE_ENTITY)?;
        let id = project.map_or_else(|| name.clone(), |id| format!("{id}--{name}"));
        require(
            crate::config::valid_id(&id) && ids.insert(id.clone()),
            Code::CONFLICT,
        )?;
        require(input.enroll_in.as_deref() != Some(&id), Code::CONFLICT)?;
        if let Some(enrolled) = &mut enrolled {
            require(
                crate::config::valid_child_id(&id),
                Code::UNPROCESSABLE_ENTITY,
            )?;
            enrolled.insert(id.clone());
            require(enrolled.len() <= 64, Code::UNPROCESSABLE_ENTITY)?;
        }
        let target = format!("agents/{id}.yaml");
        let dest = crate::sources::path(location, &target)?;
        let prior = read_optional(&dest)?;
        // Never replace an authored or built-in definition or create a second format for one ID.
        if let Some(existing) = root.agents.get(&id) {
            require(
                existing.imported_from.is_some()
                    && existing.import_project.as_deref() == project
                    && prior.is_some(),
                Code::CONFLICT,
            )?;
        }
        for extension in ["yml", "md"] {
            require(
                !crate::sources::path(location, &format!("agents/{id}.{extension}"))?
                    .try_exists()?,
                Code::CONFLICT,
            )?;
        }
        if let Some(bytes) = &prior {
            let authored: AgentConfig =
                yaml_serde::from_str(bytes).map_err(|_| fail(Code::CONFLICT))?;
            require(
                authored.imported_from.is_some() && authored.import_project.as_deref() == project,
                Code::CONFLICT,
            )?;
        }
        agent.import_project = project.map(str::to_owned);
        agent.import_parent.clone_from(&input.enroll_in);
        if !input.inherit_runtime {
            agent.model = None;
            agent.model_controls = owlagent_protocol::ModelControls::default();
        } else if let Some(model) = &agent.model {
            root.route(model)
                .map_err(|_| fail(Code::UNPROCESSABLE_ENTITY))?;
        }
        crate::model_controls::validate_layer(&agent.model_controls)
            .map_err(|_| fail(Code::UNPROCESSABLE_ENTITY))?;
        let bytes = yaml_serde::to_string(&agent)?;
        crate::config::text_source(&target, &dest, &bytes)?;
        items.push(ImportedSubagent {
            id,
            target_digest: prior.map(|s| hash(s.as_bytes())),
            definition_digest: hash(bytes.as_bytes()),
        });
        writes.push((dest, bytes));
    }
    let preview_digest = hash(&serde_json::to_vec(&(input, &items))?);
    Ok(Plan {
        preview: SubagentImportPreview {
            items,
            preview_digest,
        },
        writes,
    })
}

fn contained(root: &Path, rel: &Path) -> Result<PathBuf> {
    let mut path = root.to_owned();
    for piece in rel.components() {
        let Component::Normal(piece) = piece else {
            return Err(fail(Code::BAD_REQUEST));
        };
        path.push(piece);
        require(!path.is_symlink(), Code::BAD_REQUEST)?;
    }
    Ok(path)
}

fn read_optional(path: &Path) -> Result<Option<String>> {
    let meta = match path.symlink_metadata() {
        Ok(meta) => meta,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    require(
        meta.is_file() && meta.len() <= FILE_LIMIT,
        Code::UNPROCESSABLE_ENTITY,
    )?;
    let mut bytes = Vec::new();
    fs::File::open(path)?
        .take(FILE_LIMIT + 1)
        .read_to_end(&mut bytes)?;
    require(bytes.len() as u64 <= FILE_LIMIT, Code::UNPROCESSABLE_ENTITY)?;
    Ok(Some(
        String::from_utf8(bytes).map_err(|_| fail(Code::UNPROCESSABLE_ENTITY))?,
    ))
}

fn files(root: &Path, folder: &str, extension: &str) -> Result<BTreeMap<String, PathBuf>> {
    let folder = contained(root, Path::new(folder))?;
    if !folder.try_exists()? {
        return Ok(BTreeMap::new());
    }
    let mut paths = BTreeMap::new();
    for (count, entry) in fs::read_dir(folder)?.enumerate() {
        require(count < COUNT_LIMIT, Code::UNPROCESSABLE_ENTITY)?;
        let path = entry?.path();
        if path.extension().and_then(|s| s.to_str()) != Some(extension) {
            continue;
        }
        require(path.symlink_metadata()?.is_file(), Code::BAD_REQUEST)?;
        let name = path
            .file_stem()
            .and_then(|s| s.to_str())
            .ok_or_else(|| fail(Code::UNPROCESSABLE_ENTITY))?;
        paths.insert(name.to_owned(), path);
    }
    Ok(paths)
}

fn load(root: &Path, product: ImportProduct) -> Result<BTreeMap<String, AgentConfig>> {
    let (folder, extension, label) = match product {
        ImportProduct::ClaudeCode => (".claude/agents", "md", "claude-code"),
        ImportProduct::Cursor => (".cursor/agents", "md", "cursor"),
        ImportProduct::Codex => (".codex/agents", "toml", "codex"),
        ImportProduct::Markdown => (".agents/agents", "md", "markdown"),
    };
    let mut candidates = files(root, folder, extension)?;
    if matches!(product, ImportProduct::Codex)
        && let Some(config) = read_optional(&contained(root, Path::new(".codex/config.toml"))?)?
    {
        let parsed = document(&config)?;
        if let Some(table) = parsed
            .get("agents")
            .and_then(toml_edit::Item::as_table_like)
        {
            for (name, definition) in table.iter() {
                let Some(file) = definition
                    .get("config_file")
                    .and_then(toml_edit::Item::as_str)
                else {
                    continue;
                };
                let path = contained(&root.join(".codex"), Path::new(file))?;
                require(
                    path.extension().and_then(|s| s.to_str()) == Some("toml"),
                    Code::UNPROCESSABLE_ENTITY,
                )?;
                candidates.retain(|alias, saved| alias == name || saved != &path);
                candidates.insert(name.to_owned(), path);
            }
        }
    }
    require(candidates.len() <= COUNT_LIMIT, Code::UNPROCESSABLE_ENTITY)?;
    let mut total = 0;
    let mut out = BTreeMap::new();
    for (name, path) in candidates {
        let text = read_optional(&path)?.ok_or_else(|| fail(Code::NOT_FOUND))?;
        total += text.len();
        require(total <= TOTAL_LIMIT, Code::UNPROCESSABLE_ENTITY)?;
        let mut agent = if extension == "toml" {
            parse_codex(&text)?
        } else {
            parse_markdown(&text)?
        };
        agent.imported_from = Some(label.into());
        out.insert(name, agent);
    }
    Ok(out)
}

fn document(text: &str) -> Result<toml_edit::DocumentMut> {
    text.parse().map_err(|_| fail(Code::UNPROCESSABLE_ENTITY))
}

fn parse_codex(text: &str) -> Result<AgentConfig> {
    let config = document(text)?;
    let string = |field| {
        config
            .get(field)
            .and_then(toml_edit::Item::as_str)
            .map(str::to_owned)
    };
    Ok(AgentConfig {
        name: string("name"),
        description: string("description"),
        model: string("model"),
        instructions: string("developer_instructions")
            .ok_or_else(|| fail(Code::UNPROCESSABLE_ENTITY))?,
        ..Default::default()
    })
}

fn parse_markdown(text: &str) -> Result<AgentConfig> {
    #[derive(serde::Deserialize)]
    struct Header {
        name: Option<String>,
        description: Option<String>,
        model: Option<String>,
    }
    let text = text.replace("\r\n", "\n");
    let (header, body) = text
        .strip_prefix("---\n")
        .and_then(|text| text.split_once("\n---\n"))
        .ok_or_else(|| fail(Code::UNPROCESSABLE_ENTITY))?;
    let header: Header =
        yaml_serde::from_str(header).map_err(|_| fail(Code::UNPROCESSABLE_ENTITY))?;
    require(!body.trim().is_empty(), Code::UNPROCESSABLE_ENTITY)?;
    Ok(AgentConfig {
        name: header.name,
        description: header.description,
        model: header.model.filter(|name| name != "inherit"),
        instructions: body.into(),
        ..Default::default()
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn project_import_accepts_native_workspace_paths_but_rejects_invalid_enrolled_ids()
    -> Result<()> {
        let dir = tempfile::tempdir()?;
        let folder = dir.path().join(".agents/agents");
        fs::create_dir_all(&folder)?;
        let path = dir.path().join("owlagent.yaml");
        fs::write(
            &path,
            serde_json::to_vec(&serde_json::json!({
                "projects":{"sample":{"roots":[dir.path()]}}
            }))?,
        )?;
        let (server, app) = crate::tests::Server::inspected(dir.path()).await;
        let input = ImportSubagents {
            product: ImportProduct::Markdown,
            scope: ImportScope::Project,
            project_id: Some("sample".into()),
            inherit_runtime: false,
            enroll_in: Some("default".into()),
        };
        let agent = "---\nname: Fixture\n---\nReview the change.\n";
        let accepted = folder.join("valid.md");
        fs::write(&accepted, agent)?;
        assert_eq!(plan(&app.config.borrow(), &path, &input)?.writes.len(), 1);
        fs::remove_file(accepted)?;
        for id in ["bad.id".to_owned(), "x".repeat(65)] {
            let invalid = folder.join(format!("{id}.md"));
            fs::write(&invalid, agent)?;
            assert!(plan(&app.config.borrow(), &path, &input).is_err());
            fs::remove_file(invalid)?;
        }
        for n in 0..65 {
            fs::write(folder.join(format!("child-{n}.md")), agent)?;
        }
        assert!(plan(&app.config.borrow(), &path, &input).is_err());
        drop(app);
        server.stop().await;
        Ok(())
    }

    #[test]
    fn import_copies_instructions_without_external_tool_authority() {
        let agent = parse_markdown("---\nname: Triage\nmodel: inherit\ncommand: secret-command\ntools: Bash\n---\nReview regressions.\n").unwrap();
        assert_eq!(agent.instructions, "Review regressions.\n");
        assert!(agent.command.is_none() && agent.model.is_none() && agent.tools.is_none());
        let codex =
            parse_codex("name='Triage'\ndeveloper_instructions='Review'\nmodel='provider/model'\n")
                .unwrap();
        assert_eq!(codex.model.as_deref(), Some("provider/model"));
        assert_eq!(codex.instructions, "Review");
    }
}
