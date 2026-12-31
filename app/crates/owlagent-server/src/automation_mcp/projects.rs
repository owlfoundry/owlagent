use super::{
    Mcp, api_error, segment, success,
    threads::{cursor, decode_cursor},
};
use crate::{
    config::{self, ProjectConfig},
    http::{ApiError, fail, require},
};
use anyhow::Result;
use axum::http::{Method, StatusCode as Code};
use serde_json::{Value, json};
use std::{fs, path::Path, time::Duration};

pub(super) async fn call(mcp: &Mcp, name: &str, a: &Value) -> (Value, Option<String>) {
    (
        execute(mcp, name, a)
            .await
            .unwrap_or_else(|e| api_error(ApiError::from(e).0)),
        None,
    )
}

fn defaults(project: &ProjectConfig) -> Value {
    let mut value = serde_json::Map::new();
    for (key, selected) in [
        ("agent", &project.agent),
        ("model", &project.model),
        ("environment_profile", &project.environment_profile),
        ("environment", &project.default_environment),
    ] {
        if let Some(selected) = selected {
            value.insert(key.to_owned(), json!(selected));
        }
    }
    Value::Object(value)
}

fn resource(id: &str, project: &ProjectConfig, position: usize) -> Value {
    let aliases = project.mount_aliases();
    let roots = project
        .roots
        .iter()
        .enumerate()
        .map(|(i, path)| json!({"path":path,"alias":aliases[i]}))
        .collect::<Vec<_>>();
    let remote=project.remote_roots.iter().enumerate().map(|(i,root)|json!({"device_id":root.device_id,"working_directory":root.working_directory,"alias":aliases[roots.len()+i]})).collect::<Vec<_>>();
    let mut resource = json!({"schema_version":"1","kind":"project","id":id,"name":project.name.as_deref().unwrap_or(id),"position":position,"roots":roots});
    if !remote.is_empty() {
        resource["remote_roots"] = json!(remote);
    }
    let defaults = defaults(project);
    if defaults.as_object().is_some_and(|v| !v.is_empty()) {
        resource["defaults"] = defaults;
    }
    resource
}

#[expect(
    clippy::too_many_lines,
    reason = "accepted Project discovery and mutation dispatch"
)]
async fn execute(mcp: &Mcp, name: &str, args: &Value) -> Result<Value> {
    let accepted = mcp.app.config.borrow().clone();
    let projects = &accepted.resolved.root.projects;
    match name {
        "list_projects" => {
            let query = args["query"]
                .as_str()
                .unwrap_or_default()
                .trim()
                .to_lowercase();
            let tag = json!([accepted.status.generation, query]);
            let start = decode_cursor(&tag, &args["cursor"])?
                .map(|v| {
                    v.as_u64()
                        .and_then(|n| usize::try_from(n).ok())
                        .ok_or_else(|| fail(Code::BAD_REQUEST))
                })
                .transpose()?
                .unwrap_or(0);
            let limit = usize::try_from(args["limit"].as_u64().unwrap_or(20))?;
            let found = projects
                .iter()
                .filter(|(id, p)| {
                    id.to_lowercase().contains(&query)
                        || p.name
                            .as_ref()
                            .is_some_and(|name| name.to_lowercase().contains(&query))
                })
                .collect::<Vec<_>>();
            require(start <= found.len(), Code::BAD_REQUEST)?;
            let total = found.len();
            let page=found.into_iter().skip(start).take(limit).map(|(id,p)|json!({"id":id,"name":p.name.as_deref().unwrap_or(id),"root_count":p.roots.len()+p.remote_roots.len(),"default_agent_id":p.agent})).collect::<Vec<_>>();
            let end = start + page.len();
            Ok(
                json!({"ok":true,"generation_digest":accepted.status.generation,"projects":page,"total":total,"next_cursor":(end<total).then(||cursor(&tag,&json!(end)))}),
            )
        }
        "get_project" => {
            let id = segment(args, "project_id").map_err(fail)?;
            let project = projects.get(&id).ok_or_else(|| fail(Code::NOT_FOUND))?;
            let roots = project
                .roots
                .iter()
                .cloned()
                .chain(
                    project
                        .remote_roots
                        .iter()
                        .map(|r| r.working_directory.clone()),
                )
                .collect::<Vec<_>>();
            Ok(
                json!({"ok":true,"generation_digest":accepted.status.generation,"project":{"id":id,"name":project.name.as_ref().unwrap_or(&id),"roots":roots,"defaults":defaults(project)}}),
            )
        }
        "create_project" => {
            let id = crate::threads::new_id("project");
            let project = selection(ProjectConfig::default(), args, true)?;
            let (config, position) = change(mcp, id.clone(), None, Some(project)).await?;
            Ok(
                json!({"status":"created","project":resource(&id,config.as_ref().expect("create requires Project"),position)}),
            )
        }
        "manage_project" => {
            let action = args["action"].as_str().unwrap_or_default();
            if action == "resolve_cwd" {
                let body = args
                    .get("input")
                    .cloned()
                    .unwrap_or_else(|| json!({"cwd":args["cwd"]}));
                return Ok(success(
                    mcp.rest(Method::POST, "/projects/resolve-cwd", &[], Some(body))
                        .await
                        .map_err(fail)?,
                ));
            }
            let id = segment(args, "project_id").map_err(fail)?;
            let old = projects.get(&id).ok_or_else(|| fail(Code::NOT_FOUND))?;
            match action {
                "update" => {
                    let data = args.get("input").unwrap_or(args);
                    let project = selection(old.clone(), data, false)?;
                    let (config, position) =
                        change(mcp, id.clone(), Some(old.clone()), Some(project)).await?;
                    Ok(
                        json!({"ok":true,"project":resource(&id,config.as_ref().expect("update requires Project"),position)}),
                    )
                }
                "delete" => {
                    change(mcp, id.clone(), Some(old.clone()), None).await?;
                    Ok(json!({"ok":true,"project_id":id}))
                }
                "trust_mcp" | "revoke_mcp" => {
                    let server = segment(args, "server_id").map_err(fail)?;
                    let path = format!("/projects/{id}/mcp/{server}/trust");
                    let method = if action == "trust_mcp" {
                        Method::POST
                    } else {
                        Method::DELETE
                    };
                    let body = args.get("input").cloned().or_else(|| {
                        (action == "trust_mcp")
                            .then(|| json!({"expected_sha256":args["expected_sha256"]}))
                    });
                    Ok(success(
                        mcp.rest(method, &path, &[], body).await.map_err(fail)?,
                    ))
                }
                _ => Err(fail(Code::BAD_REQUEST)),
            }
        }
        _ => Err(fail(Code::BAD_REQUEST)),
    }
}

fn selection(mut project: ProjectConfig, data: &Value, create: bool) -> Result<ProjectConfig> {
    if let Some(roots) = data.get("roots").filter(|v| !v.is_null()) {
        project.roots =
            serde_json::from_value(roots.clone()).map_err(|_| fail(Code::BAD_REQUEST))?;
        require(
            project
                .roots
                .iter()
                .all(|root| Path::new(root).is_absolute() && !root.contains('\0')),
            Code::BAD_REQUEST,
        )?;
    }
    if let Some(roots) = data.get("remote_roots").filter(|v| !v.is_null()) {
        project.remote_roots =
            serde_json::from_value(roots.clone()).map_err(|_| fail(Code::BAD_REQUEST))?;
    }
    if !create {
        for (key, target) in [
            ("agent_id", &mut project.agent),
            ("model_id", &mut project.model),
        ] {
            if let Some(value) = data.get(key) {
                *target =
                    serde_json::from_value(value.clone()).map_err(|_| fail(Code::BAD_REQUEST))?;
            }
        }
    }
    for (key, target) in [
        ("name", &mut project.name),
        ("environment_profile_id", &mut project.environment_profile),
        ("default_environment", &mut project.default_environment),
    ] {
        if let Some(value) = data.get(key) {
            *target = serde_json::from_value(value.clone()).map_err(|_| fail(Code::BAD_REQUEST))?;
        }
    }
    if project.default_environment.is_none() {
        project.default_environment = project.mount_aliases().into_iter().next();
    }
    require(
        !project.roots.is_empty() || !project.remote_roots.is_empty(),
        Code::BAD_REQUEST,
    )?;
    Ok(project)
}

async fn change(
    mcp: &Mcp,
    id: String,
    old: Option<ProjectConfig>,
    next: Option<ProjectConfig>,
) -> Result<(Option<ProjectConfig>, usize)> {
    if old == next {
        let position = mcp
            .app
            .config
            .borrow()
            .resolved
            .root
            .projects
            .keys()
            .position(|key| key == &id)
            .unwrap_or_default();
        return Ok((next, position));
    }
    let app = mcp.app.clone();
    let key = id.clone();
    let wanted = next.clone();
    let mut accepted = app.config.clone();
    tokio::task::spawn_blocking(move || {
        let path = app
            .sources
            .lock()
            .map_err(|_| fail(Code::INTERNAL_SERVER_ERROR))?;
        let mut candidate = config::read(&path).map_err(|_| fail(Code::CONFLICT))?;
        require(
            candidate.root.projects.get(&key) == old.as_ref(),
            Code::CONFLICT,
        )?;
        if let Some(item) = &wanted {
            candidate.root.projects.insert(key.clone(), item.clone());
        } else {
            candidate.root.projects.remove(&key);
        }
        config::finish(candidate).map_err(|_| fail(Code::UNPROCESSABLE_ENTITY))?;
        publish(&path, &key, wanted.as_ref())
    })
    .await??;
    // The watcher is the generation owner. Success means selectors and future
    // Runs will see this exact Project, not just that bytes reached the disk.
    let snapshot = tokio::time::timeout(
        Duration::from_secs(5),
        accepted.wait_for(|config| config.resolved.root.projects.get(&id) == next.as_ref()),
    )
    .await
    .map_err(|_| fail(Code::SERVICE_UNAVAILABLE))??;
    let position = snapshot
        .resolved
        .root
        .projects
        .keys()
        .position(|key| key == &id)
        .unwrap_or_default();
    Ok((next, position))
}

fn publish(config: &Path, id: &str, next: Option<&ProjectConfig>) -> Result<()> {
    let key = yaml_serde::Value::String(id.into());
    if config.try_exists()? {
        let mut doc: yaml_serde::Value = yaml_serde::from_str(&fs::read_to_string(config)?)?;
        if let Some(projects) = doc
            .get_mut("projects")
            .and_then(yaml_serde::Value::as_mapping_mut)
            && projects.contains_key(&key)
        {
            if let Some(next) = next {
                projects.insert(key, yaml_serde::to_value(next)?);
            } else {
                projects.remove(&key);
            }
            let text = yaml_serde::to_string(&doc)?;
            config::text_source("owlagent.yaml", config, &text)?;
            return Ok(crate::files::publish(config, text.as_bytes())?);
        }
    }
    let mut dest = crate::sources::path(config, &format!("projects/{id}.yaml"))?;
    let alternate = crate::sources::path(config, &format!("projects/{id}.yml"))?;
    if alternate.try_exists()? {
        dest = alternate;
    }
    if let Some(next) = next {
        fs::create_dir_all(dest.parent().ok_or_else(|| fail(Code::BAD_REQUEST))?)?;
        Ok(crate::files::publish(
            &dest,
            yaml_serde::to_string(next)?.as_bytes(),
        )?)
    } else {
        Ok(fs::remove_file(dest)?)
    }
}
