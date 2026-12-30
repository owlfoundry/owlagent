use super::Source;
use crate::{
    checkpoint,
    config::{Config, McpServerConfig},
    http::{Shared, fail},
    now,
};
use anyhow::{Context, Result, ensure};
use axum::http::StatusCode as Code;
use rusqlite::{OptionalExtension, params};
use serde::Deserialize;
use std::{
    collections::BTreeMap,
    fs,
    io::Read,
    path::{Path, PathBuf},
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct File {
    #[serde(rename = "mcpServers")]
    servers: BTreeMap<String, serde_json::Map<String, serde_json::Value>>,
}

pub fn root(snapshot: &Config, project: &str) -> Result<PathBuf> {
    snapshot
        .projects
        .iter()
        .find(|p| p.project_id == project)
        .and_then(|p| p.roots.first())
        .map(PathBuf::from)
        .ok_or_else(|| fail(Code::NOT_FOUND))
}

pub async fn read(root: PathBuf) -> Result<BTreeMap<String, Source>> {
    tokio::task::spawn_blocking(move || read_file(&root)).await?
}

fn read_file(root: &Path) -> Result<BTreeMap<String, Source>> {
    const LIMIT: u64 = 256 * 1024;
    let root = match crate::acp_scope::canonical_workspace_path(root) {
        Ok(root) => root,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(BTreeMap::new()),
        Err(error) => return Err(error.into()),
    };
    let path = root.join(".mcp.json");
    match fs::symlink_metadata(&path) {
        Ok(meta) => ensure!(meta.is_file(), ".mcp.json must be a regular file"),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(BTreeMap::new()),
        Err(error) => return Err(error.into()),
    }
    let mut bytes = Vec::new();
    fs::File::open(path)?
        .take(LIMIT + 1)
        .read_to_end(&mut bytes)?;
    ensure!(bytes.len() as u64 <= LIMIT, ".mcp.json exceeds 256 KiB");
    let raw: serde_json::Value = serde_json::from_slice(&bytes).context("invalid .mcp.json")?;
    crate::config::check_public(&raw)?;
    let file: File = serde_json::from_value(raw).context("invalid .mcp.json server definition")?;
    file.servers
        .into_iter()
        .map(|(id, mut fields)| {
            ensure!(crate::config::valid_id(&id), "invalid .mcp.json server ID");
            let transport = fields.remove("type");
            let config: McpServerConfig = serde_json::from_value(fields.into())
                .context("invalid .mcp.json server definition")?;
            if let Some(transport) = transport {
                let actual = if config.command.is_some() {
                    "stdio"
                } else {
                    "http"
                };
                ensure!(transport == actual, "invalid .mcp.json transport type");
            }
            ensure!(
                config.env_refs.is_empty()
                    && config.header_refs.is_empty()
                    && config.oauth.is_none(),
                "project MCP cannot reference Host credentials"
            );
            super::validate_transport(&config)?;
            let digest = checkpoint::hash(&serde_json::to_vec(&(&root, &config))?);
            Ok((
                id,
                Source {
                    config,
                    digest,
                    project_root: Some(root.clone()),
                },
            ))
        })
        .collect()
}

pub async fn approved(app: &Shared, project: String) -> Result<BTreeMap<String, String>> {
    app.db
        .read(move |db| {
            let mut read = db.prepare(
                "SELECT server_id,config_sha256 FROM project_mcp_trust WHERE project_id=?",
            )?;
            Ok(read
                .query_map([project], |r| Ok((r.get(0)?, r.get(1)?)))?
                .collect::<rusqlite::Result<_>>()?)
        })
        .await
}

pub async fn trust(app: &Shared, project: String, server: String, expected: String) -> Result<()> {
    let snapshot = app.config.borrow().clone();
    let source = read(root(&snapshot, &project)?)
        .await?
        .remove(&server)
        .ok_or_else(|| fail(Code::NOT_FOUND))?;
    if source.digest != expected || snapshot.resolved.root.mcp.contains_key(&server) {
        return Err(fail(Code::CONFLICT));
    }
    let changed = project.clone();
    app.db.write(move |tx| {
        tx.execute("INSERT INTO project_mcp_trust(project_id,server_id,config_sha256,approved_at) VALUES (?,?,?,?)
            ON CONFLICT(project_id,server_id) DO UPDATE SET config_sha256=excluded.config_sha256,approved_at=excluded.approved_at",
            params![project,server,expected,now()?])?;
        Ok(())
    }).await?;
    app.hub.invalidate("mcp", &changed);
    Ok(())
}

pub async fn revoke(app: &Shared, project: String, server: String) -> Result<()> {
    let changed = project.clone();
    app.db.write(move |tx| {
        let row: Option<String> = tx.query_row("DELETE FROM project_mcp_trust WHERE project_id=? AND server_id=? RETURNING server_id",
            params![project,server], |r| r.get(0)).optional()?;
        row.ok_or_else(|| fail(Code::NOT_FOUND))?;
        Ok(())
    }).await?;
    app.hub.invalidate("mcp", &changed);
    Ok(())
}

#[tokio::test]
async fn project_values_are_literal_and_preview_omits_them() -> Result<()> {
    let dir = tempfile::tempdir()?;
    fs::write(dir.path().join(".mcp.json"), serde_json::json!({"mcpServers": {
        "local":{"command":"test-command","args":["--fixture"],"env":{"NOT_FOR_PREVIEW":"${PATH}"}},
        "remote":{"url":"https://example.com/mcp","headers":{"X-Fixture":"${PATH}"}}
    }}).to_string())?;
    let servers = read(dir.path().to_path_buf()).await?;
    for (id, value) in [
        ("local", &servers["local"].config.env["NOT_FOR_PREVIEW"]),
        ("remote", &servers["remote"].config.headers["X-Fixture"]),
    ] {
        assert_eq!(servers[id].configured_value(value)?, "${PATH}");
        let preview = serde_json::to_string(&servers[id].preview())?;
        assert!(!preview.contains("${PATH}"));
        assert!(!preview.contains("X-Fixture"));
        assert!(!preview.contains("NOT_FOR_PREVIEW"));
    }
    assert_eq!(
        serde_json::to_value(servers["local"].preview())?["command"],
        "test-command"
    );
    Ok(())
}
