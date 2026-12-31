//! Source CAS operates only on the editable configuration tree, never data files.
use crate::{
    checkpoint::hash,
    files,
    http::{ApiResult, Shared, fail, require},
};
use anyhow::{Context, Result};
use axum::{
    Json, Router,
    extract::{Path, Query, State},
    http::StatusCode as Code,
    routing::{get, post},
};
use owlagent_protocol::{
    AgentRuntime, AgentSummary, ModelPresetSummary, Project, ProviderSummary, PutSource,
    ResolveCwd, Selectors, Source,
};
use serde::Deserialize;
use std::{
    fs,
    path::{Path as FsPath, PathBuf},
};

pub fn routes() -> Router<Shared> {
    Router::new()
        .route("/config/sources", get(list))
        .route(
            "/config/sources/file",
            get(read_query).put(put_query).delete(remove_query),
        )
        .route("/config/sources/{*path}", get(read).put(put).delete(remove))
        .route("/projects/resolve-cwd", post(resolve))
        .route("/projects/workspace", post(workspace))
        .route("/selectors", get(selectors))
        .route("/auth/model-status", get(model_auth_status))
}
#[derive(Deserialize)]
struct SelectorScope {
    project_id: Option<String>,
    #[serde(default)]
    global: bool,
}

async fn selectors(
    State(app): State<Shared>,
    Query(scope): Query<SelectorScope>,
) -> ApiResult<Json<Selectors>> {
    let c = app.config.borrow().clone();
    let root = &c.resolved.root;
    let project_id = scope.project_id.or_else(|| {
        if scope.global {
            None
        } else {
            root.defaults.project.clone()
        }
    });
    let project = project_id.as_ref().and_then(|id| root.projects.get(id));
    let default_agent = project
        .and_then(|p| p.agent.as_deref())
        .unwrap_or(&root.defaults.agent);
    let default_model_id = if root.agents[default_agent].runtime() == AgentRuntime::Native {
        c.default_model(default_agent, project_id.as_deref())
            .map(str::to_owned)
    } else {
        None
    };
    let mcp_servers = crate::mcp::summaries(&app, &c, project_id.clone(), true).await?;
    Ok(Json(Selectors {
        default_model_id,
        default_agent_id: Some(default_agent.to_owned()),
        default_environment_profile_id: Some(
            project
                .and_then(|p| p.environment_profile.as_ref())
                .unwrap_or(&root.defaults.environment_profile)
                .clone(),
        ),
        projects: c.projects.clone(),
        agents: root
            .agents
            .iter()
            .filter(|(_, agent)| {
                agent
                    .import_project
                    .as_ref()
                    .is_none_or(|id| project_id.as_ref() == Some(id))
            })
            .map(|(id, agent)| AgentSummary {
                id: id.clone(),
                name: agent.name.clone().unwrap_or_else(|| id.clone()),
                runtime: agent.runtime(),
                default_model: if agent.runtime() == AgentRuntime::Native {
                    c.default_model(id, None).map(str::to_owned)
                } else {
                    None
                },
                preset: agent.preset,
            })
            .collect(),
        providers: root
            .providers
            .iter()
            .map(|(id, config)| ProviderSummary {
                id: id.clone(),
                ready: app.credentials.provider_ready(id, config),
            })
            .collect(),
        model_presets: root
            .models
            .iter()
            .map(|(id, model)| ModelPresetSummary {
                id: id.clone(),
                name: model
                    .display_name
                    .clone()
                    .unwrap_or_else(|| model.route.clone()),
                route: model.route.clone(),
            })
            .collect(),
        mcp_servers,
        dictation_incremental: crate::dictation::incremental(&app, &c),
        devices: root.devices.keys().cloned().collect(),
        environment_profiles: ["default", "local", "envd", "sandbox"]
            .map(String::from)
            .into_iter()
            .chain(
                root.devices
                    .iter()
                    .filter(|(_, device)| !device.revoked())
                    .map(|(id, _)| id.clone()),
            )
            .collect(),
        browsers: app.browsers.keys(&app),
    }))
}
async fn resolve(
    State(app): State<Shared>,
    Json(r): Json<ResolveCwd>,
) -> ApiResult<Json<Option<Project>>> {
    let cwd = FsPath::new(&r.cwd);
    let canonical = crate::acp_scope::canonical_workspace_path(cwd).ok();
    let config = app.config.borrow();
    let mut matches = config.projects.iter().filter(|p| {
        p.roots.first().is_some_and(|root| {
            FsPath::new(root) == cwd
                || canonical.as_ref().is_some_and(|cwd| {
                    crate::acp_scope::canonical_workspace_path(FsPath::new(root))
                        .as_ref()
                        .is_ok_and(|root| root == cwd)
                })
        })
    });
    let first = matches.next().cloned();
    require(matches.next().is_none(), Code::UNPROCESSABLE_ENTITY)?;
    Ok(Json(first))
}
#[derive(Deserialize)]
struct ModelAuthQuery {
    model: String,
}

async fn model_auth_status(
    State(app): State<Shared>,
    Query(query): Query<ModelAuthQuery>,
) -> Json<owlagent_protocol::ModelAuthStatus> {
    use owlagent_protocol::ModelAuthStatus;
    let config = app.config.borrow();
    let root = &config.resolved.root;
    Json(match root.route(&query.model) {
        Ok((id, model, preset)) if app.credentials.model_ready(root, id, model, preset) => {
            ModelAuthStatus::Authenticated
        }
        Ok(_) => ModelAuthStatus::Unauthenticated,
        Err(_) if query.model == "default" => ModelAuthStatus::Unauthenticated,
        Err(_) => ModelAuthStatus::Unknown,
    })
}

async fn workspace(Json(roots): Json<Vec<String>>) -> ApiResult<Json<Vec<String>>> {
    Ok(Json(crate::acp_scope::workspace(roots)?))
}

fn ext(name: &str) -> Option<&str> {
    FsPath::new(name).extension()?.to_str()
}
pub(crate) fn path(config: &FsPath, relative: &str) -> Result<PathBuf> {
    let parts = relative.split('/').collect::<Vec<_>>();
    for p in &parts {
        require(
            !p.is_empty() && *p != "." && *p != ".." && !p.contains(['\\', ':', '\0']),
            Code::BAD_REQUEST,
        )?;
    }
    let ok = match parts.as_slice() {
        ["owlagent.yaml"] => return Ok(config.into()),
        ["AGENTS.md"]
        | ["skills", _, "SKILL.md"]
        | ["bot", "AGENTS.md" | "HEARTBEAT.md"]
        | ["computer", "AGENTS.md"] => true,
        [kind, name] => crate::config::source_extension(kind, ext(name)),
        _ => false,
    };
    require(ok, Code::BAD_REQUEST)?;
    let mut dest = config.parent().context("config directory")?.to_owned();
    for part in parts {
        dest.push(part);
        require(!dest.is_symlink(), Code::BAD_REQUEST)?;
    }
    Ok(dest)
}
enum Edit {
    Read,
    Put(PutSource),
    Delete(Option<String>),
}
async fn edit(app: Shared, key: String, edit: Edit) -> ApiResult<Source> {
    Ok(tokio::task::spawn_blocking(move || -> Result<Source> {
        let guard = app
            .sources
            .lock()
            .map_err(|_| fail(Code::INTERNAL_SERVER_ERROR))?;
        let dest = path(&guard, &key)?;
        require(!dest.is_symlink(), Code::BAD_REQUEST)?;
        let old = if dest.try_exists()? {
            Some(fs::read_to_string(&dest)?)
        } else {
            None
        };
        let expected = match &edit {
            Edit::Put(p) => p.expected_source_digest.as_ref(),
            Edit::Delete(v) => v.as_ref(),
            Edit::Read => None,
        };
        if let Some(expected) = expected {
            require(
                old.as_ref().map(|s| hash(s.as_bytes())).as_ref() == Some(expected),
                Code::CONFLICT,
            )?;
        }
        let content = match edit {
            Edit::Put(p) => {
                crate::config::text_source(&key, &dest, &p.content)
                    .map_err(|_| fail(Code::UNPROCESSABLE_ENTITY))?;
                fs::create_dir_all(dest.parent().context("parent")?)?;
                files::publish(&dest, p.content.as_bytes())?;
                p.content
            }
            Edit::Read => {
                let text = old.ok_or_else(|| fail(Code::NOT_FOUND))?;
                crate::config::text_source(&key, &dest, &text)
                    .map_err(|_| fail(Code::UNPROCESSABLE_ENTITY))?;
                text
            }
            Edit::Delete(_) => {
                require(old.is_some(), Code::NOT_FOUND)?;
                fs::remove_file(dest)?;
                String::new()
            }
        };
        Ok(Source {
            digest: hash(content.as_bytes()),
            content,
        })
    })
    .await
    .context("configuration")??)
}
async fn list(State(app): State<Shared>) -> ApiResult<Json<Vec<String>>> {
    Ok(Json(
        tokio::task::spawn_blocking(move || -> Result<_> {
            let config = app
                .sources
                .lock()
                .map_err(|_| fail(Code::INTERNAL_SERVER_ERROR))?;
            let root = config.parent().context("config directory")?;
            let mut sources = Vec::new();
            let mut add = |key: String| {
                if path(&config, &key).is_ok_and(|file| file.is_file() && !file.is_symlink()) {
                    sources.push(key);
                }
            };
            for key in [
                "owlagent.yaml",
                "AGENTS.md",
                "bot/HEARTBEAT.md",
                "bot/AGENTS.md",
                "computer/AGENTS.md",
            ] {
                add(key.to_owned());
            }
            for kind in [
                "providers",
                "agents",
                "mcp",
                "projects",
                "subscription_groups",
                "devices",
                "skills",
            ] {
                let dir = root.join(kind);
                if dir.is_symlink() {
                    continue;
                }
                let entries = match fs::read_dir(dir) {
                    Ok(entries) => entries,
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                    Err(error) => return Err(error.into()),
                };
                for entry in entries {
                    let entry = entry?;
                    if let Ok(name) = entry.file_name().into_string() {
                        add(if kind == "skills" {
                            format!("skills/{name}/SKILL.md")
                        } else {
                            format!("{kind}/{name}")
                        });
                    }
                }
            }
            sources.sort_unstable();
            Ok(sources)
        })
        .await
        .context("configuration sources")??,
    ))
}

#[derive(Deserialize)]
struct SourceQuery {
    path: String,
    expected_source_digest: Option<String>,
}

async fn read_query(
    State(app): State<Shared>,
    Query(query): Query<SourceQuery>,
) -> ApiResult<Json<Source>> {
    edit(app, query.path, Edit::Read).await.map(Json)
}

async fn put_query(
    State(app): State<Shared>,
    Query(query): Query<SourceQuery>,
    Json(input): Json<PutSource>,
) -> ApiResult<Json<Source>> {
    edit(app, query.path, Edit::Put(input)).await.map(Json)
}

async fn remove_query(
    State(app): State<Shared>,
    Query(query): Query<SourceQuery>,
) -> ApiResult<Code> {
    edit(app, query.path, Edit::Delete(query.expected_source_digest)).await?;
    Ok(Code::NO_CONTENT)
}

async fn read(State(app): State<Shared>, Path(key): Path<String>) -> ApiResult<Json<Source>> {
    edit(app, key, Edit::Read).await.map(Json)
}
async fn put(
    State(app): State<Shared>,
    Path(key): Path<String>,
    Json(input): Json<PutSource>,
) -> ApiResult<Json<Source>> {
    edit(app, key, Edit::Put(input)).await.map(Json)
}
#[derive(Deserialize)]
struct Delete {
    expected_source_digest: Option<String>,
}
async fn remove(
    State(app): State<Shared>,
    Path(key): Path<String>,
    Query(input): Query<Delete>,
) -> ApiResult<Code> {
    edit(app, key, Edit::Delete(input.expected_source_digest)).await?;
    Ok(Code::NO_CONTENT)
}
