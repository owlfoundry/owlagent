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
use owlagent_protocol::{Project, PutSource, ResolveCwd, Source};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    fs,
    path::{Path as FsPath, PathBuf},
};

pub fn routes() -> Router<Shared> {
    Router::new()
        .route("/config/sources/{*path}", get(read).put(put).delete(remove))
        .route("/projects/resolve-cwd", post(resolve))
        .route("/selectors", get(selectors))
}
async fn selectors(State(app): State<Shared>) -> Json<Value> {
    let c = app.config.borrow();
    let ids = |prefix: &str| {
        c.tree
            .keys()
            .filter_map(|s| s.strip_prefix(prefix))
            .collect::<Vec<_>>()
    };
    let agent_models: std::collections::BTreeMap<_, _> = ids("agents/")
        .into_iter()
        .map(|id| (id, c.default_model(id)))
        .collect();
    let model_names: std::collections::BTreeMap<_, _> = ids("models/")
        .into_iter()
        .filter_map(|id| {
            let model = &c.tree[&format!("models/{id}")];
            let name = model["model"]
                .as_str()
                .or_else(|| model["model_id"].as_str())?;
            Some((id, name))
        })
        .collect();
    Json(json!({
        "model_names":model_names,
        "default_model_id": c.default_model("default"), "agent_models": agent_models,
        "default_environment_profile_id": "default",
        "projects": c.projects, "agents": ids("agents/"), "models": ids("models/"),
        "mcp": ids("mcp/"), "devices": ids("devices/"),
        "subscription_groups": ids("subscription_groups/"),
        "environment_profiles": ["default", "local", "envd"], "browsers": app.browsers.keys(),
    }))
}
async fn resolve(State(app): State<Shared>, Json(r): Json<ResolveCwd>) -> Json<Option<Project>> {
    Json(
        app.config
            .borrow()
            .projects
            .iter()
            .find(|p| p.roots.first() == Some(&r.cwd))
            .cloned(),
    )
}
fn ext(name: &str) -> Option<&str> {
    FsPath::new(name).extension()?.to_str()
}
fn path(config: &FsPath, relative: &str) -> Result<PathBuf> {
    let parts = relative.split('/').collect::<Vec<_>>();
    for p in &parts {
        require(
            !p.is_empty() && *p != "." && *p != ".." && !p.contains(['\\', ':', '\0']),
            Code::BAD_REQUEST,
        )?;
    }
    let ok = match parts.as_slice() {
        ["owlagent.yaml"] => return Ok(config.into()),
        ["AGENTS.md"] | ["skills", _, "SKILL.md"] => true,
        ["subagents", p] => ext(p) == Some("md"),
        ["mcp", p] if ext(p) == Some("json") => true,
        [
            "models"
            | "agents"
            | "projects"
            | "devices"
            | "acp_agents"
            | "mcp"
            | "subscription_groups",
            p,
        ] => matches!(ext(p), Some("yaml" | "yml")),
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
                crate::config::text_source(&dest, &p.content)
                    .map_err(|_| fail(Code::UNPROCESSABLE_ENTITY))?;
                fs::create_dir_all(dest.parent().context("parent")?)?;
                files::publish(&dest, p.content.as_bytes())?;
                p.content
            }
            Edit::Read => {
                let text = old.ok_or_else(|| fail(Code::NOT_FOUND))?;
                crate::config::text_source(&dest, &text)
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
