//! Owner-installed, declarative content from a pinned Git checkout.
use crate::http::{ApiResult, Shared, fail, require};
use anyhow::{Context, Result};
use axum::{
    Json, Router,
    extract::{Path as RoutePath, State},
    http::StatusCode as Code,
    routing::{delete, get, post},
};
use owlagent_protocol::{ContentPlugin, InstallContentPlugin};
use serde::{Deserialize, Serialize};
use std::{
    fs::{self, OpenOptions},
    io::{Read, Write},
    path::{Component, Path, PathBuf},
    process::Stdio,
    time::Duration,
};

const MAX_FILES: usize = 2048;
const MAX_BYTES: u64 = 32 * 1024 * 1024;
const MANIFEST: &str = ".a13n-plugin/plugin.yaml";
const ORIGIN: &str = ".a13n-plugin/origin.json";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Marketplace {
    schema_version: String,
    #[serde(rename = "name")]
    _name: String,
    plugins: Vec<MarketplaceEntry>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct MarketplaceEntry {
    path: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Manifest {
    schema_version: String,
    kind: String,
    id: String,
    #[serde(rename = "name")]
    _name: String,
    #[serde(rename = "version")]
    _version: String,
    #[serde(rename = "description")]
    _description: Option<String>,
    skills: Option<String>,
    subagents: Option<String>,
}

#[derive(Default, Serialize, Deserialize)]
struct Origin {
    repository: String,
    commit: String,
}

pub(crate) fn routes() -> Router<Shared> {
    Router::new()
        .route("/content-plugins", get(list))
        .route("/content-plugins/install", post(install))
        .route("/content-plugins/{id}", delete(remove))
}

async fn list(State(app): State<Shared>) -> ApiResult<Json<Vec<ContentPlugin>>> {
    let root = app.root.join("content-plugins");
    let config = app.config.borrow().resolved.clone();
    Ok(Json(
        tokio::task::spawn_blocking(move || -> Result<_> {
            if !root.try_exists()? {
                return Ok(Vec::new());
            }
            require(root.symlink_metadata()?.is_dir(), Code::BAD_REQUEST)?;
            let mut list = Vec::new();
            for entry in fs::read_dir(&root)? {
                let entry = entry?;
                let Some(id) = entry
                    .file_name()
                    .to_str()
                    .filter(|id| crate::config::valid_id(id))
                    .map(str::to_owned)
                else {
                    continue;
                };
                if !entry.file_type()?.is_dir() {
                    continue;
                }
                let origin = contained(&entry.path(), Path::new(ORIGIN))
                    .and_then(|path| read(&path))
                    .ok()
                    .and_then(|raw| serde_json::from_str::<Origin>(&raw).ok())
                    .unwrap_or_default();
                list.push(ContentPlugin {
                    repository: origin.repository,
                    commit: origin.commit,
                    enabled: config.root.content_plugins.contains(&id),
                    id,
                });
            }
            list.sort_by(|a, b| a.id.cmp(&b.id));
            Ok(list)
        })
        .await
        .context("list content plugins")??,
    ))
}

async fn install(
    State(app): State<Shared>,
    Json(input): Json<InstallContentPlugin>,
) -> ApiResult<(Code, Json<ContentPlugin>)> {
    let plugin = install_at(app.root.join("content-plugins"), input).await?;
    Ok((Code::CREATED, Json(plugin)))
}

async fn remove(State(app): State<Shared>, RoutePath(id): RoutePath<String>) -> ApiResult<Code> {
    require(crate::config::valid_id(&id), Code::BAD_REQUEST)?;
    let root = app.root.join("content-plugins");
    tokio::task::spawn_blocking(move || -> Result<_> {
        require(
            root.symlink_metadata().is_ok_and(|m| m.is_dir()),
            Code::NOT_FOUND,
        )?;
        let _lock = lock(&root)?;
        let destination = root.join(id);
        require(
            destination.symlink_metadata().is_ok_and(|m| m.is_dir()),
            Code::NOT_FOUND,
        )?;
        fs::remove_dir_all(destination)?;
        Ok(())
    })
    .await
    .context("remove content plugin")??;
    Ok(Code::NO_CONTENT)
}

fn lock(root: &Path) -> Result<fs::File> {
    let file = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(root.join(".publish.lock"))?;
    file.try_lock().map_err(|_| fail(Code::CONFLICT))?;
    Ok(file)
}

fn repository(value: &str) -> Result<url::Url> {
    let value = url::Url::parse(value).map_err(|_| fail(Code::BAD_REQUEST))?;
    require(
        value.scheme() == "https"
            && value.host().is_some()
            && value.username().is_empty()
            && value.password().is_none()
            && value.query().is_none()
            && value.fragment().is_none()
            && value.path() != "/",
        Code::BAD_REQUEST,
    )?;
    Ok(value)
}

fn git_ref(value: &str) -> Result<&str> {
    require(
        !value.is_empty()
            && value.len() <= 256
            && value.as_bytes()[0].is_ascii_alphanumeric()
            && !value.contains("..")
            && value
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'/' | b'.')),
        Code::BAD_REQUEST,
    )?;
    Ok(value)
}

async fn install_at(root: PathBuf, input: InstallContentPlugin) -> Result<ContentPlugin> {
    let repository = repository(&input.repository)?;
    let git_ref = git_ref(input.git_ref.as_deref().unwrap_or("HEAD"))?;
    require(
        input
            .plugin_id
            .as_deref()
            .is_none_or(crate::config::valid_id),
        Code::BAD_REQUEST,
    )?;
    require(!root.is_symlink(), Code::BAD_REQUEST)?;
    crate::files::private_dir(&root)?;
    let staging = tempfile::Builder::new()
        .prefix(".stage-")
        .tempdir_in(&root)?;
    let home = staging.path().join("home");
    let tree = staging.path().join("checkout");
    fs::create_dir(&home)?;
    fs::create_dir(&tree)?;
    let commit = tokio::time::timeout(Duration::from_secs(60), async {
        git(&tree, &home, &["init", "--template="], false).await?;
        git(
            &tree,
            &home,
            &[
                "fetch",
                "--depth=1",
                "--no-tags",
                "--no-recurse-submodules",
                "--",
                repository.as_str(),
                git_ref,
            ],
            false,
        )
        .await?;
        git(
            &tree,
            &home,
            &[
                "checkout",
                "--detach",
                "--no-recurse-submodules",
                "FETCH_HEAD",
            ],
            false,
        )
        .await?;
        git(
            &tree,
            &home,
            &["rev-parse", "--verify", "HEAD^{commit}"],
            true,
        )
        .await
    })
    .await
    .map_err(|_| fail(Code::GATEWAY_TIMEOUT))?
    .and_then(|commit| {
        let commit = commit.trim();
        require(
            matches!(commit.len(), 40 | 64) && commit.bytes().all(|b| b.is_ascii_hexdigit()),
            Code::BAD_GATEWAY,
        )?;
        Ok(commit.to_owned())
    })?;
    tokio::task::spawn_blocking(move || {
        // Staging is private and Git has settled before reading any payload.
        let (plugin, manifest) = select(&tree, input.plugin_id.as_deref())?;
        let payload = staging.path().join("payload");
        let (mut count, mut bytes) = (0, 0);
        copy(&plugin, &payload, &mut count, &mut bytes, 0)?;
        let origin = Origin {
            repository: repository.to_string(),
            commit,
        };
        crate::files::publish(&payload.join(ORIGIN), &serde_json::to_vec(&origin)?)?;
        let _lock = lock(&root)?;
        let destination = root.join(&manifest.id);
        require(
            destination
                .symlink_metadata()
                .is_err_and(|error| error.kind() == std::io::ErrorKind::NotFound),
            Code::CONFLICT,
        )?;
        fs::rename(payload, destination)?;
        #[cfg(unix)]
        fs::File::open(&root)?.sync_all()?;
        Ok(ContentPlugin {
            id: manifest.id,
            repository: origin.repository,
            commit: origin.commit,
            enabled: false,
        })
    })
    .await
    .context("publish content plugin")?
}

async fn git(tree: &Path, home: &Path, args: &[&str], capture: bool) -> Result<String> {
    let mut command = tokio::process::Command::new("git");
    command
        .current_dir(tree)
        .env_clear()
        .env("HOME", home)
        .env("USERPROFILE", home)
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env(
            "GIT_CONFIG_GLOBAL",
            if cfg!(windows) { "NUL" } else { "/dev/null" },
        )
        .env("GIT_TERMINAL_PROMPT", "0")
        .env("GIT_ALLOW_PROTOCOL", "https")
        .env("GIT_LFS_SKIP_SMUDGE", "1")
        .args([
            "-c",
            "core.hooksPath=",
            "-c",
            "credential.helper=",
            "-c",
            "http.followRedirects=false",
            "-c",
            "submodule.recurse=false",
        ])
        .args(args)
        .stdin(Stdio::null())
        .stderr(Stdio::null())
        .stdout(if capture {
            Stdio::piped()
        } else {
            Stdio::null()
        })
        .kill_on_drop(true);
    for key in ["PATH", "SystemRoot", "WINDIR"] {
        if let Some(value) = std::env::var_os(key) {
            command.env(key, value);
        }
    }
    let output = command
        .output()
        .await
        .map_err(|_| fail(Code::BAD_GATEWAY))?;
    require(
        output.status.success() && output.stdout.len() <= 128,
        Code::BAD_GATEWAY,
    )?;
    String::from_utf8(output.stdout).map_err(|_| fail(Code::BAD_GATEWAY))
}

fn contained(root: &Path, relative: &Path) -> Result<PathBuf> {
    let mut path = root.to_owned();
    for part in relative.components() {
        let Component::Normal(part) = part else {
            return Err(fail(Code::BAD_REQUEST));
        };
        require(part != ".git", Code::BAD_REQUEST)?;
        path.push(part);
        require(!path.is_symlink(), Code::BAD_REQUEST)?;
    }
    Ok(path)
}

fn relative(root: &Path, path: &str) -> Result<PathBuf> {
    let relative = path
        .strip_prefix("./")
        .filter(|path| !path.is_empty())
        .ok_or_else(|| fail(Code::BAD_REQUEST))?;
    contained(root, Path::new(relative))
}

fn read(path: &Path) -> Result<String> {
    const LIMIT: u64 = 64 * 1024;
    require(path.symlink_metadata()?.is_file(), Code::BAD_REQUEST)?;
    let mut content = String::new();
    fs::File::open(path)?
        .take(LIMIT + 1)
        .read_to_string(&mut content)?;
    require(content.len() as u64 <= LIMIT, Code::UNPROCESSABLE_ENTITY)?;
    Ok(content)
}

fn manifest(root: &Path) -> Result<Manifest> {
    require(root.symlink_metadata()?.is_dir(), Code::BAD_REQUEST)?;
    let value: Manifest = yaml_serde::from_str(&read(&contained(root, Path::new(MANIFEST))?)?)
        .map_err(|_| fail(Code::UNPROCESSABLE_ENTITY))?;
    require(
        value.schema_version == "1"
            && value.kind == "content_plugin"
            && crate::config::valid_id(&value.id)
            && (value.skills.is_some() || value.subagents.is_some()),
        Code::UNPROCESSABLE_ENTITY,
    )?;
    for path in [&value.skills, &value.subagents].into_iter().flatten() {
        relative(root, path)?;
    }
    Ok(value)
}

fn select(tree: &Path, expected: Option<&str>) -> Result<(PathBuf, Manifest)> {
    let index: Marketplace = yaml_serde::from_str(&read(&contained(
        tree,
        Path::new(".agents/plugins/marketplace.yaml"),
    )?)?)
    .map_err(|_| fail(Code::UNPROCESSABLE_ENTITY))?;
    require(
        index.schema_version == "1" && index.plugins.len() <= 256,
        Code::UNPROCESSABLE_ENTITY,
    )?;
    let mut found = None;
    for entry in index.plugins {
        let Ok(path) = relative(tree, &entry.path) else {
            continue;
        };
        let Ok(manifest) = manifest(&path) else {
            continue;
        };
        if expected.is_none_or(|id| id == manifest.id) {
            require(found.is_none(), Code::CONFLICT)?;
            found = Some((path, manifest));
        }
    }
    found.ok_or_else(|| fail(Code::NOT_FOUND))
}

fn copy(
    source: &Path,
    target: &Path,
    count: &mut usize,
    bytes: &mut u64,
    depth: usize,
) -> Result<()> {
    require(depth <= 16, Code::UNPROCESSABLE_ENTITY)?;
    let meta = source.symlink_metadata()?;
    *count += 1;
    require(*count <= MAX_FILES, Code::UNPROCESSABLE_ENTITY)?;
    if meta.is_dir() {
        fs::create_dir(target)?;
        for entry in fs::read_dir(source)? {
            let entry = entry?;
            require(entry.file_name() != ".git", Code::BAD_REQUEST)?;
            copy(
                &entry.path(),
                &target.join(entry.file_name()),
                count,
                bytes,
                depth + 1,
            )?;
        }
    } else {
        require(meta.is_file(), Code::BAD_REQUEST)?;
        let remaining = MAX_BYTES.saturating_sub(*bytes);
        require(meta.len() <= remaining, Code::UNPROCESSABLE_ENTITY)?;
        let mut output = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(target)?;
        let copied = std::io::copy(
            &mut fs::File::open(source)?.take(remaining + 1),
            &mut output,
        )?;
        require(copied <= remaining, Code::UNPROCESSABLE_ENTITY)?;
        *bytes += copied;
        output.flush()?;
    }
    Ok(())
}

pub(crate) fn skill_folder(root: &Path, id: &str) -> Option<(PathBuf, String)> {
    let path = root.join(id);
    let manifest = manifest(&path).ok()?;
    if manifest.id != id {
        return None;
    }
    let skills = manifest.skills?.strip_prefix("./")?.to_owned();
    Some((path, skills))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn network_source_and_reference_reject_credential_and_option_syntax() {
        assert!(repository("https://example.test/repo").is_ok());
        for url in [
            "https://token@example.test/repo",
            "https://example.test/repo?token=x",
            "ssh://example.test/repo",
            "file:///tmp/repo",
        ] {
            assert!(repository(url).is_err(), "{url}");
        }
        for value in ["--upload-pack=x", "refs/../other", "x:y"] {
            assert!(git_ref(value).is_err(), "{value}");
        }
    }
}
