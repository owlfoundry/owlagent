//! Source files are editable; SQLite selects one immutable, validated snapshot.
use super::{db::Db, files};
use anyhow::{Context, Result, ensure};
use notify::{RecursiveMode, Watcher};
use owlagent_protocol::{ConfigStatus, Project};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::{Path, PathBuf},
    time::Duration,
};
use tokio::sync::{mpsc, watch};
use tokio_util::sync::CancellationToken;
use url::Url;

const DIRS: [&str; 9] = [
    "models",
    "agents",
    "projects",
    "subscription_groups",
    "acp_agents",
    "devices",
    "mcp",
    "skills",
    "subagents",
];
type Tree = BTreeMap<String, Value>;
#[derive(Clone, Default)]
pub struct Config {
    pub tree: std::sync::Arc<Tree>,
    pub status: ConfigStatus,
    pub origins: Vec<Url>,
    pub projects: Vec<Project>,
}

impl Config {
    pub fn default_model(&self, agent_id: &str) -> &str {
        let agent = self
            .tree
            .get(&format!("agents/{agent_id}"))
            .unwrap_or(&Value::Null);
        agent["model"]
            .as_str()
            .or_else(|| agent["model_id"].as_str())
            .or_else(|| self.tree.get("root")?["defaults"]["model"].as_str())
            .unwrap_or("default")
    }
}

fn source(path: &Path) -> Result<Value> {
    text_source(path, &fs::read_to_string(path)?)
}

pub fn text_source(path: &Path, text: &str) -> Result<Value> {
    let text = if path.extension().is_some_and(|e| e == "md") {
        let normalized = text.replace("\r\n", "\n");
        if let Some((header, body)) = normalized
            .strip_prefix("---\n")
            .and_then(|s| s.split_once("\n---\n"))
        {
            let mut value = parse(path, header)?;
            value["instructions"] = Value::String(body.into());
            return Ok(value);
        }
        ensure!(
            !normalized.starts_with("---\n"),
            "{}: unterminated front matter",
            path.display()
        );
        return Ok(Value::String(text.into()));
    } else {
        text
    };
    parse(path, text)
}

fn parse(path: &Path, text: &str) -> Result<Value> {
    let value: Value = yaml_serde::from_str(text).map_err(|e| {
        anyhow::anyhow!(
            "{}:{}: invalid configuration",
            path.display(),
            e.location().map_or(0, |l| l.line())
        )
    })?;
    ensure!(value.is_object(), "{}: expected a mapping", path.display());
    check_public(&value)?;
    Ok(value)
}

// Config generations are durable and editable over HTTP. Keep provider secrets in the vault.
fn check_public(value: &Value) -> Result<()> {
    match value {
        Value::Object(entries) => {
            for (key, child) in entries {
                let field = key.to_ascii_lowercase().replace('-', "_");
                ensure!(
                    !matches!(
                        field.as_str(),
                        "api_key"
                            | "access_token"
                            | "refresh_token"
                            | "client_secret"
                            | "id_token"
                            | "token"
                            | "authorization"
                            | "password"
                            | "private_key"
                            | "x_api_key"
                    ),
                    "inline secret: use a credential reference"
                );
                if field == "base_url"
                    && let Some(raw) = child.as_str()
                {
                    let url = Url::parse(raw).context("invalid base URL")?;
                    ensure!(
                        url.username().is_empty()
                            && url.password().is_none()
                            && url.query().is_none()
                            && url.fragment().is_none(),
                        "base URL must not include credentials, query or fragment"
                    );
                }
                check_public(child)?;
            }
        }
        Value::Array(values) => {
            for child in values {
                check_public(child)?;
            }
        }
        _ => (),
    }
    Ok(())
}

fn read(path: &Path) -> Result<Tree> {
    let dir = path.parent().context("missing config directory")?;
    let mut values = Tree::new();
    if path.try_exists()? {
        values.insert("root".into(), source(path)?);
    }
    if dir.join("AGENTS.md").try_exists()? {
        values.insert(
            "AGENTS.md".into(),
            Value::String(fs::read_to_string(dir.join("AGENTS.md"))?),
        );
    }
    for kind in DIRS {
        let folder = dir.join(kind);
        if !folder.try_exists()? {
            continue;
        }
        for entry in fs::read_dir(folder)? {
            let entry = entry?;
            let file = entry.path();
            let ext = file.extension().and_then(|e| e.to_str());
            let (file, id) = if kind == "skills" {
                let skill = file.join("SKILL.md");
                if !skill.is_file() {
                    continue;
                }
                (skill, entry.file_name())
            } else {
                let supported = match kind {
                    "subagents" => ext == Some("md"),
                    "mcp" => matches!(ext, Some("json" | "yaml" | "yml")),
                    _ => matches!(ext, Some("yaml" | "yml")),
                };
                if !supported || !entry.file_type()?.is_file() {
                    continue;
                }
                let id = file.file_stem().context("missing resource id")?.to_owned();
                (file, id)
            };
            let name = format!("{kind}/{}", id.to_str().context("non UTF-8 resource id")?);
            ensure!(
                values.insert(name.clone(), source(&file)?).is_none(),
                "duplicate resource {name}"
            );
        }
    }
    Ok(values)
}

fn validate(tree: &Tree) -> Result<Config> {
    let mut config = Config {
        tree: std::sync::Arc::new(tree.clone()),
        ..Config::default()
    };
    if let Some(web) = tree.get("root").and_then(|r| r.get("webui")) {
        ensure!(web.is_object(), "webui: expected a mapping");
        if let Some(list) = web.get("allowed_origins") {
            for origin in list
                .as_array()
                .context("webui.allowed_origins: expected list")?
            {
                let raw = origin.as_str().context("invalid origin")?;
                let url = Url::parse(raw)?;
                ensure!(
                    matches!(url.scheme(), "http" | "https")
                        && url.origin().ascii_serialization() == raw,
                    "expected an HTTP(S) origin"
                );
                config.origins.push(url);
            }
        }
    }
    let mut edges = BTreeMap::new();
    for (name, value) in tree {
        if let Some(project_id) = name.strip_prefix("projects/") {
            let roots: Vec<String> = serde_json::from_value(value["roots"].clone())
                .with_context(|| format!("{name}: expected roots"))?;
            ensure!(
                !roots.is_empty() && roots.iter().all(|r| !r.trim().is_empty()),
                "{name}: empty roots"
            );
            config.projects.push(Project {
                project_id: project_id.into(),
                roots,
            });
        }
        if name.starts_with("agents/") || name.starts_with("subagents/") {
            if let Some(model) = value.get("model").or_else(|| value.get("model_id")) {
                ensure!(
                    model
                        .as_str()
                        .is_some_and(|id| tree.contains_key(&format!("models/{id}"))),
                    "{name}: unknown model"
                );
            }
            let mut children = Vec::new();
            if let Some(list) = value.get("subagents") {
                for child in list.as_array().context("expected subagent list")? {
                    let id = child.as_str().context("expected subagent id")?;
                    children.push(
                        [format!("subagents/{id}"), format!("agents/{id}")]
                            .into_iter()
                            .find(|key| tree.contains_key(key))
                            .with_context(|| format!("{name}: unknown subagent"))?,
                    );
                }
            }
            edges.insert(name.clone(), children);
        }
    }
    let mut checked = BTreeSet::new();
    while !edges.is_empty() {
        let before = edges.len();
        edges.retain(|name, children| {
            if children.iter().all(|k| checked.contains(k)) {
                checked.insert(name.clone());
                false
            } else {
                true
            }
        });
        ensure!(edges.len() < before, "cyclic subagent references");
    }
    Ok(config)
}

fn candidate(path: &Path, dir: &Path) -> Result<Config> {
    let tree = read(path)?;
    let mut config = validate(&tree)?;
    ensure!(read(path)? == tree, "configuration changed while reading");
    let bytes = serde_json::to_vec(&tree)?;
    let digest = hex::encode(Sha256::digest(&bytes));
    let file = dir.join(format!("{digest}.json"));
    if file.try_exists()? {
        ensure!(fs::read(file)? == bytes, "corrupt configuration snapshot");
    } else {
        files::publish(&file, &bytes)?;
    }
    config.status.generation = Some(digest);
    Ok(config)
}

async fn refresh(db: &Db, path: &Path, dir: &Path) -> Result<Config> {
    let (path, dir) = (path.to_owned(), dir.to_owned());
    let current = db.current().await?;
    let (next, dir) = tokio::task::spawn_blocking(move || (candidate(&path, &dir), dir)).await?;
    match next {
        Ok(config) => {
            if config.status.generation != current {
                db.accept(config.status.generation.clone().context("missing digest")?)
                    .await?;
            }
            Ok(config)
        }
        Err(error) => {
            let mut config = if let Some(digest) = &current {
                let bytes = fs::read(dir.join(format!("{digest}.json")))?;
                ensure!(
                    hex::encode(Sha256::digest(&bytes)) == *digest,
                    "invalid configuration digest"
                );
                validate(&serde_json::from_slice(&bytes)?)?
            } else {
                Config::default()
            };
            config.status = ConfigStatus {
                generation: current,
                diagnostics: vec![error.to_string()],
            };
            Ok(config)
        }
    }
}

pub async fn start(
    db: Db,
    path: PathBuf,
    root: &Path,
    stop: CancellationToken,
) -> Result<(watch::Receiver<Config>, tokio::task::JoinHandle<()>)> {
    let dir = root.join("cas/generations");
    files::private_dir(&dir)?;
    let parent = path.parent().context("invalid config path")?.to_owned();
    fs::create_dir_all(&parent)?;
    let (tx, mut events) = mpsc::channel(1);
    let source_path = path.clone();
    let base = parent.clone();
    let watcher = notify::recommended_watcher(move |event: notify::Result<notify::Event>| {
        if let Ok(event) = event
            && !event.kind.is_access()
            && event.paths.iter().any(|p| {
                p == &source_path
                    || p == &base.join("AGENTS.md")
                    || DIRS.iter().any(|d| p.starts_with(base.join(d)))
            })
        {
            let _ = tx.try_send(());
        }
    })
    .and_then(|mut watcher| {
        watcher.watch(&parent, RecursiveMode::Recursive)?;
        Ok(watcher)
    });
    // Native watch quotas are shared with editors and other daemons. Keep discovery
    // and config reload available without polling the entire data directory.
    if let Err(error) = &watcher {
        eprintln!("Config watcher unavailable ({error}); checking sources every two seconds");
    }
    let (send, receive) = watch::channel(refresh(&db, &path, &dir).await?);
    let task = tokio::spawn(async move {
        loop {
            tokio::select! {
                biased;
                () = stop.cancelled() => break,
                Some(()) = events.recv(), if watcher.is_ok() => {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                () = tokio::time::sleep(Duration::from_secs(2)), if watcher.is_err() => (),
            }
            match refresh(&db, &path, &dir).await {
                Ok(config) => {
                    send.send_replace(config);
                }
                Err(e) => {
                    send.send_modify(|config| config.status.diagnostics = vec![e.to_string()]);
                }
            }
        }
        drop(watcher);
    });
    Ok((receive, task))
}

#[tokio::test]
async fn invalid_edits_retain_the_persisted_head() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path();
    let file = dir.join("owlagent.yaml");
    fs::write(&file, "webui: {allowed_origins: []}").unwrap();
    fs::create_dir(dir.join("projects")).unwrap();
    fs::write(dir.join("projects/p.yaml"), "roots: [/work]").unwrap();
    let (db, writer) = Db::open(&dir.join("state.db")).unwrap();
    let stop = CancellationToken::new();
    let (mut config, watcher) = start(db.clone(), file.clone(), dir, stop.clone())
        .await
        .unwrap();
    let digest = config.borrow().status.generation.clone().unwrap();
    assert!(dir.join(format!("cas/generations/{digest}.json")).is_file());
    fs::write(&file, "webui: [").unwrap();
    tokio::time::timeout(
        Duration::from_secs(5),
        config.wait_for(|c| !c.status.diagnostics.is_empty()),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(
        config.borrow().status.generation.as_deref(),
        Some(digest.as_str())
    );
    stop.cancel();
    watcher.await.unwrap();
    fs::write(&file, "webui: {allowed_origins: [invalid]}").unwrap();
    let restored = refresh(&db, &file, &dir.join("cas/generations"))
        .await
        .unwrap();
    assert_eq!(restored.status.diagnostics.len(), 1);
    assert_eq!(restored.projects[0].project_id, "p");
    assert_eq!(restored.status.generation, Some(digest));
    drop(db);
    writer.join().await.unwrap();
}
