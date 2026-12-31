//! Owner-installed presentation extensions, separate from agent content plugins.
use std::{
    collections::BTreeSet,
    path::{Component, Path as FsPath, PathBuf},
};

use anyhow::{Context, Result};
use axum::{
    Json, Router,
    extract::{Path, Query, State},
    http::{HeaderMap, HeaderValue, StatusCode as Code, header},
    response::{IntoResponse, Response},
    routing::get,
};
use rusqlite::{OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::io::AsyncReadExt;

use crate::http::{ApiResult, Shared, fail, require};

const THEME_LIMIT: u64 = 256 * 1024;
const ASSET_LIMIT: u64 = 8 * 1024 * 1024;
const SETTINGS_LIMIT: usize = 64 * 1024;
const SLOTS: &[&str] = &[
    "composer-action",
    "dock-panel",
    "message-renderer",
    "status-bar",
    "overlay-companion",
];

pub(crate) fn routes() -> Router<Shared> {
    Router::new()
        .route("/themes", get(themes))
        .route("/themes/{id}", get(theme))
        .route("/plugins", get(plugins))
        .route("/plugins/{id}/assets", get(asset_query))
        .route("/plugins/{id}/assets/{*path}", get(asset))
        .route("/plugins/{id}/settings", get(settings).put(set_settings))
}

fn root(app: &Shared, name: &str) -> Result<PathBuf> {
    Ok(app
        .sources
        .lock()
        .unwrap()
        .parent()
        .context("config directory")?
        .join(name))
}

async fn safe_path(root: &FsPath, relative: &FsPath) -> Result<PathBuf> {
    require(
        relative
            .components()
            .all(|c| matches!(c, Component::Normal(_))),
        Code::BAD_REQUEST,
    )?;
    let mut path = root.to_path_buf();
    require(
        tokio::fs::symlink_metadata(&path)
            .await
            .is_ok_and(|m| m.is_dir()),
        Code::NOT_FOUND,
    )?;
    for component in relative.components() {
        let Component::Normal(name) = component else {
            unreachable!()
        };
        path.push(name);
        let metadata = tokio::fs::symlink_metadata(&path)
            .await
            .map_err(|_| fail(Code::NOT_FOUND))?;
        require(!metadata.file_type().is_symlink(), Code::NOT_FOUND)?;
    }
    Ok(path)
}

async fn bounded(root: &FsPath, relative: &FsPath, limit: u64) -> Result<Vec<u8>> {
    let path = safe_path(root, relative).await?;
    let metadata = tokio::fs::symlink_metadata(&path).await?;
    require(metadata.is_file(), Code::NOT_FOUND)?;
    require(metadata.len() <= limit, Code::PAYLOAD_TOO_LARGE)?;
    let file = tokio::fs::File::open(path).await?;
    let mut bytes = Vec::with_capacity(usize::try_from(metadata.len())?);
    file.take(limit + 1).read_to_end(&mut bytes).await?;
    require(bytes.len() as u64 <= limit, Code::PAYLOAD_TOO_LARGE)?;
    Ok(bytes)
}

async fn names(root: &FsPath) -> Result<Vec<String>> {
    if !tokio::fs::symlink_metadata(root)
        .await
        .is_ok_and(|m| m.is_dir())
    {
        return Ok(vec![]);
    }
    let mut read = tokio::fs::read_dir(root).await?;
    let mut names = Vec::new();
    while let Some(entry) = read.next_entry().await? {
        if let Ok(name) = entry.file_name().into_string() {
            names.push(name);
        }
    }
    names.sort_unstable();
    Ok(names)
}

fn strip_css_comments(mut css: &str) -> Option<String> {
    let mut result = String::with_capacity(css.len());
    while let Some((head, comment)) = css.split_once("/*") {
        result.push_str(head);
        let (_, rest) = comment.split_once("*/")?;
        result.push(' ');
        css = rest;
    }
    result.push_str(css);
    Some(result)
}

fn theme_css(id: &str, css: &str) -> bool {
    let Some(css) = strip_css_comments(css) else {
        return false;
    };
    let theme = format!(":root[data-theme=\"{id}\"]");
    let selector = format!("[data-theme=\"{id}\"]");
    let mut css = css.trim();
    let mut rules = 0;
    while !css.is_empty() {
        let Some((head, rest)) = css.split_once('{') else {
            return false;
        };
        if !matches!(head.trim(), ":root") && head.trim() != theme && head.trim() != selector {
            return false;
        }
        let Some((body, rest)) = rest.split_once('}') else {
            return false;
        };
        for declaration in body.trim().trim_end_matches(';').split(';') {
            let Some((property, value)) = declaration.split_once(':') else {
                return false;
            };
            let Some(property) = property.trim().strip_prefix("--") else {
                return false;
            };
            if property.is_empty()
                || !property
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
            {
                return false;
            }
            let value = value.trim();
            if value.is_empty()
                || value.contains(['@', '<', '>', '\\', '"', '\'', '{', '}', ':'])
                || value.contains("/*")
            {
                return false;
            }
            let lower = value.to_ascii_lowercase();
            if lower.contains("url(") || lower.contains("expression(") {
                return false;
            }
        }
        rules += 1;
        css = rest.trim();
    }
    rules > 0
}

async fn load_theme(root: &FsPath, id: &str) -> Result<Vec<u8>> {
    require(crate::config::valid_id(id), Code::BAD_REQUEST)?;
    let bytes = bounded(root, FsPath::new(&format!("{id}.css")), THEME_LIMIT).await?;
    let css = std::str::from_utf8(&bytes).map_err(|_| fail(Code::UNPROCESSABLE_ENTITY))?;
    require(theme_css(id, css), Code::UNPROCESSABLE_ENTITY)?;
    // Serve the exact tokens that passed validation, not commented source.
    Ok(strip_css_comments(css)
        .context("validated theme comments")?
        .into_bytes())
}

async fn themes(State(app): State<Shared>) -> ApiResult<Json<Value>> {
    let root = root(&app, "themes")?;
    let mut items = vec![json!({"id":"core:light"}), json!({"id":"core:dark"})];
    for name in names(&root).await? {
        if let Some(id) = name.strip_suffix(".css")
            && load_theme(&root, id).await.is_ok()
        {
            items.push(json!({"id":id,"stylesheet":format!("/api/v1/themes/{id}")}));
        }
    }
    let root_theme = app.config.borrow().resolved.root.webui.theme.clone();
    Ok(Json(json!({"themes":items,"default":root_theme})))
}

async fn theme(
    State(app): State<Shared>,
    Path(id): Path<String>,
    headers: HeaderMap,
) -> ApiResult<Response> {
    let bytes = load_theme(&root(&app, "themes")?, &id).await?;
    Ok(response(&headers, "text/css; charset=utf-8", bytes, None)?)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Manifest {
    name: String,
    version: String,
    entry: String,
    slots: BTreeSet<String>,
    settings_schema: Option<String>,
}

#[derive(Serialize)]
struct Plugin {
    id: String,
    name: String,
    version: String,
    entry_url: String,
    slots: BTreeSet<String>,
    has_settings: bool,
}

fn plugins_allow(app: &Shared, id: &str) -> bool {
    let config = app.config.borrow();
    let config = &config.resolved.root.webui.plugins;
    !config.disabled.contains(id) && config.enabled.as_ref().is_none_or(|ids| ids.contains(id))
}

async fn manifest(root: &FsPath, id: &str) -> Result<(PathBuf, Manifest)> {
    require(crate::config::valid_id(id), Code::BAD_REQUEST)?;
    let plugin = safe_path(root, FsPath::new(id)).await?;
    let bytes = bounded(&plugin, FsPath::new("plugin.toml"), THEME_LIMIT).await?;
    let manifest: Manifest = toml::from_str(std::str::from_utf8(&bytes)?)
        .map_err(|_| fail(Code::UNPROCESSABLE_ENTITY))?;
    require(
        !manifest.name.trim().is_empty()
            && !manifest.version.trim().is_empty()
            && !manifest.slots.is_empty()
            && manifest
                .slots
                .iter()
                .all(|slot| SLOTS.contains(&slot.as_str()))
            && matches!(
                asset_type(&manifest.entry),
                Some("text/javascript; charset=utf-8")
            )
            && manifest.entry.split('/').all(asset_segment),
        Code::UNPROCESSABLE_ENTITY,
    )?;
    Ok((plugin, manifest))
}

async fn plugins(State(app): State<Shared>) -> ApiResult<Json<Value>> {
    let root = root(&app, "plugins")?;
    let mut items = Vec::new();
    for id in names(&root).await? {
        if !plugins_allow(&app, &id) {
            continue;
        }
        let Ok((path, manifest)) = manifest(&root, &id).await else {
            continue;
        };
        let Ok(bytes) = bounded(&path, FsPath::new(&manifest.entry), ASSET_LIMIT).await else {
            continue;
        };
        items.push(Plugin {
            entry_url: format!(
                "/api/v1/plugins/{id}/assets/{}?v={}",
                manifest.entry,
                crate::checkpoint::hash(&bytes)
            ),
            id,
            name: manifest.name,
            version: manifest.version,
            slots: manifest.slots,
            has_settings: manifest.settings_schema.is_some(),
        });
    }
    Ok(Json(json!({"plugins":items})))
}

fn asset_segment(part: &str) -> bool {
    part.as_bytes()
        .first()
        .is_some_and(u8::is_ascii_alphanumeric)
        && part.len() <= 128
        && part
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
}

fn asset_type(path: &str) -> Option<&'static str> {
    Some(match FsPath::new(path).extension()?.to_str()? {
        "mjs" | "js" => "text/javascript; charset=utf-8",
        "css" => "text/css; charset=utf-8",
        "json" => "application/json",
        "png" => "image/png",
        "jpeg" | "jpg" => "image/jpeg",
        "webp" => "image/webp",
        "gif" => "image/gif",
        "woff2" => "font/woff2",
        "wasm" => "application/wasm",
        _ => return None,
    })
}

#[derive(Deserialize)]
struct Version {
    v: Option<String>,
}

async fn asset(
    State(app): State<Shared>,
    Path((id, path)): Path<(String, String)>,
    Query(version): Query<Version>,
    headers: HeaderMap,
) -> ApiResult<Response> {
    read_asset(&app, &id, &path, version.v.as_deref(), &headers).await
}

#[derive(Deserialize)]
struct AssetQuery {
    path: String,
    v: Option<String>,
}

async fn asset_query(
    State(app): State<Shared>,
    Path(id): Path<String>,
    Query(query): Query<AssetQuery>,
    headers: HeaderMap,
) -> ApiResult<Response> {
    read_asset(&app, &id, &query.path, query.v.as_deref(), &headers).await
}

async fn read_asset(
    app: &Shared,
    id: &str,
    path: &str,
    version: Option<&str>,
    headers: &HeaderMap,
) -> ApiResult<Response> {
    require(plugins_allow(app, id), Code::NOT_FOUND)?;
    let (root, manifest) = manifest(&root(app, "plugins")?, id).await?;
    require(
        path.split('/').all(asset_segment) && manifest.settings_schema.as_deref() != Some(path),
        Code::NOT_FOUND,
    )?;
    let mime = asset_type(path).ok_or_else(|| fail(Code::NOT_FOUND))?;
    let bytes = bounded(&root, FsPath::new(path), ASSET_LIMIT).await?;
    Ok(response(headers, mime, bytes, version)?)
}

fn response(
    headers: &HeaderMap,
    mime: &'static str,
    bytes: Vec<u8>,
    version: Option<&str>,
) -> Result<Response> {
    let digest = crate::checkpoint::hash(&bytes);
    require(
        version.is_none_or(|version| version == digest),
        Code::NOT_FOUND,
    )?;
    let tag = format!("\"{digest}\"");
    let mut result = if headers
        .get(header::IF_NONE_MATCH)
        .is_some_and(|value| value.to_str().ok() == Some(tag.as_str()))
    {
        Code::NOT_MODIFIED.into_response()
    } else {
        ([(header::CONTENT_TYPE, mime)], bytes).into_response()
    };
    result
        .headers_mut()
        .insert(header::ETAG, HeaderValue::from_str(&tag)?);
    result.headers_mut().insert(
        header::VARY,
        HeaderValue::from_static("Cookie, Authorization"),
    );
    result.headers_mut().insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static(if version.is_some() {
            "private, max-age=31536000, immutable"
        } else {
            "private, no-cache"
        }),
    );
    Ok(result)
}

async fn schema(app: &Shared, id: &str) -> Result<(String, Value)> {
    require(plugins_allow(app, id), Code::NOT_FOUND)?;
    let (dir, manifest) = manifest(&root(app, "plugins")?, id).await?;
    let path = manifest
        .settings_schema
        .ok_or_else(|| fail(Code::NOT_FOUND))?;
    require(path.split('/').all(asset_segment), Code::BAD_REQUEST)?;
    let bytes = bounded(&dir, FsPath::new(&path), THEME_LIMIT).await?;
    let schema = serde_json::from_slice(&bytes).map_err(|_| fail(Code::UNPROCESSABLE_ENTITY))?;
    Ok((crate::checkpoint::hash(&bytes), schema))
}

async fn settings(State(app): State<Shared>, Path(id): Path<String>) -> ApiResult<Json<Value>> {
    let (digest, schema) = schema(&app, &id).await?;
    let (revision, value) = app.db.read(move |db| {
        let row = db.query_row("SELECT revision,settings_json FROM plugin_settings WHERE plugin_id=?1 AND schema_digest=?2", params![id,digest], |r| Ok((r.get::<_,u64>(0)?,r.get::<_,String>(1)?))).optional()?;
        row.map(|(revision, value)| Ok((revision,serde_json::from_str::<Value>(&value)?))).transpose().map(|r| r.unwrap_or((0,json!({}))))
    }).await?;
    Ok(Json(
        json!({"revision":revision,"settings":value,"schema":schema}),
    ))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PluginSettings {
    expected_revision: u64,
    settings: Value,
}

async fn set_settings(
    State(app): State<Shared>,
    Path(id): Path<String>,
    Json(input): Json<PluginSettings>,
) -> ApiResult<Json<Value>> {
    let (digest, schema) = schema(&app, &id).await?;
    let raw = serde_json::to_string(&input.settings).context("plugin settings")?;
    require(raw.len() <= SETTINGS_LIMIT, Code::PAYLOAD_TOO_LARGE)?;
    let validator = jsonschema::options()
        .offline()
        .build(&schema)
        .map_err(|_| fail(Code::UNPROCESSABLE_ENTITY))?;
    require(
        validator.is_valid(&input.settings),
        Code::UNPROCESSABLE_ENTITY,
    )?;
    let revision = app.db.write(move |db| {
        let current = db.query_row("SELECT schema_digest,revision FROM plugin_settings WHERE plugin_id=?1", [&id], |r| Ok((r.get::<_,String>(0)?,r.get::<_,u64>(1)?))).optional()?;
        require(current.as_ref().filter(|(old,_)| old == &digest).map_or(0,|(_,v)| *v) == input.expected_revision, Code::CONFLICT)?;
        let version = current.map_or(1,|(_,v)| v + 1);
        db.execute("INSERT INTO plugin_settings(plugin_id,schema_digest,settings_json,revision,updated_at) VALUES(?1,?2,?3,?4,?5) ON CONFLICT(plugin_id) DO UPDATE SET schema_digest=excluded.schema_digest,settings_json=excluded.settings_json,revision=excluded.revision,updated_at=excluded.updated_at",params![id,digest,raw,version,crate::now()?])?;
        Ok(version)
    }).await?;
    Ok(Json(json!({"revision":revision})))
}

#[cfg(test)]
#[test]
fn custom_properties_are_the_only_theme_rules() {
    assert!(theme_css(
        "night",
        ":root { --background: #123; --border: rgb(0 10 20 / 50%); }[data-theme=\"night\"]{--panel:var(--background);}"
    ));
    for invalid in [
        "body { --x:red }",
        ":root { color:red }",
        "@import 'theme.css';",
        ":root { --x:UrL(//host) }",
        ":root { --x:u\\72l(foo) }",
        ":root { --x:expression(foo) }",
        ":root { --x:<script> }",
        ":root { --x: red; } body { --y: blue }",
        "[data-theme=\"other\"]{--x:red}",
    ] {
        assert!(!theme_css("night", invalid), "{invalid}");
    }
}
