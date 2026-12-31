//! Bounded Git commands against an authorized worktree.
use super::AuthorizedHostRoots;
use crate::http::{ApiResult, Shared, fail, require};
use anyhow::{Context, Result};
use axum::{
    Json, Router,
    extract::{Query, State},
    http::StatusCode as Code,
    routing::{get, post},
};
use owlagent_protocol::host::{
    GitAction, GitChange, GitDiff, GitDiffAxis, GitDiffQuery, GitMutation, GitStatus,
    GitStatusQuery, HostRevision,
};
use sha2::{Digest, Sha256};
use std::{
    path::{Component, Path, PathBuf},
    process::Stdio,
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWriteExt},
    process::Command,
};

const OUTPUT: u64 = 2 * 1024 * 1024;
const ERRORS: u64 = 64 * 1024;

pub(super) fn routes() -> Router<Shared> {
    Router::new()
        .route("/host/git/status", get(status))
        .route("/host/git/diff", get(diff))
        .route("/host/git/mutate", post(mutate))
}

async fn command(
    root: &Path,
    args: &[&str],
    write: bool,
    input: Option<&[u8]>,
    allow_diff: bool,
) -> Result<Vec<u8>> {
    let mut git = Command::new("git");
    git.current_dir(root)
        .args(["--literal-pathspecs", "-c", "core.fsmonitor=false"])
        .args(args)
        .env("GIT_TERMINAL_PROMPT", "0")
        .env("GIT_NO_LAZY_FETCH", "1")
        .env("LC_ALL", "C")
        .kill_on_drop(true)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .stdin(if input.is_some() {
            Stdio::piped()
        } else {
            Stdio::null()
        });
    for (name, _) in std::env::vars_os() {
        if name
            .to_string_lossy()
            .to_ascii_uppercase()
            .starts_with("GIT_")
            && !matches!(
                name.to_str(),
                Some("GIT_TERMINAL_PROMPT" | "GIT_NO_LAZY_FETCH")
            )
        {
            git.env_remove(name);
        }
    }
    if !write {
        git.env("GIT_OPTIONAL_LOCKS", "0");
    }
    let mut child = git.spawn().map_err(|_| fail(Code::SERVICE_UNAVAILABLE))?;
    let stdout = child.stdout.take().context("Git stdout")?;
    let stderr = child.stderr.take().context("Git stderr")?;
    let stdin = child.stdin.take();
    let send = async move {
        if let (Some(mut stdin), Some(input)) = (stdin, input) {
            stdin.write_all(input).await?;
        }
        Ok::<_, anyhow::Error>(())
    };
    let wait = async { Ok::<_, anyhow::Error>(child.wait().await?) };
    let (out, _, (), status) = tokio::time::timeout(Duration::from_secs(15), async {
        tokio::try_join!(bounded(stdout, OUTPUT), bounded(stderr, ERRORS), send, wait)
    })
    .await
    .map_err(|_| fail(Code::GATEWAY_TIMEOUT))??;
    require(
        status.success() || (allow_diff && status.code() == Some(1)),
        Code::CONFLICT,
    )?;
    Ok(out)
}

async fn bounded(reader: impl AsyncRead + Unpin, max: u64) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    let limit = reader.take(max + 1).read_to_end(&mut bytes).await? as u64;
    require(limit <= max, Code::PAYLOAD_TOO_LARGE)?;
    Ok(bytes)
}

async fn worktree(app: &Shared, path: &str) -> Result<(AuthorizedHostRoots, PathBuf)> {
    let roots = AuthorizedHostRoots::load(app).await?;
    let root = resolve_worktree(&roots, path).await?;
    Ok((roots, root))
}

pub(super) async fn resolve_worktree(roots: &AuthorizedHostRoots, path: &str) -> Result<PathBuf> {
    let dir = roots.resolve(Path::new(path))?;
    require(dir.is_dir(), Code::BAD_REQUEST)?;
    let output = command(&dir, &["rev-parse", "--show-toplevel"], false, None, false).await?;
    let path = std::str::from_utf8(&output)
        .map_err(|_| fail(Code::BAD_REQUEST))?
        .trim_end_matches(['\r', '\n']);
    let root = roots.resolve(Path::new(path))?;
    require(!roots.private.starts_with(&root), Code::FORBIDDEN)?;
    Ok(root)
}

fn repo_path(root: &Path, name: &str) -> Result<PathBuf> {
    let path = Path::new(name);
    require(!name.is_empty() && !name.chars().any(char::is_control) && path.components().all(|part| matches!(part, Component::Normal(name) if !name.eq_ignore_ascii_case(".git"))), Code::BAD_REQUEST)?;
    Ok(root.join(path))
}

pub(super) async fn branch_snapshot(root: &Path) -> Result<owlagent_protocol::GitBranchSnapshot> {
    let raw = command(
        root,
        &[
            "status",
            "--porcelain=v2",
            "-z",
            "--branch",
            "--untracked-files=normal",
            "--no-renames",
        ],
        false,
        None,
        false,
    )
    .await?;
    let mut snapshot = owlagent_protocol::GitBranchSnapshot {
        branch: None,
        head_oid: None,
        dirty: false,
        observed_at: crate::now()?,
    };
    for item in raw.split(|byte| *byte == 0).filter(|item| !item.is_empty()) {
        if let Some(head) = item
            .strip_prefix(b"# branch.oid ")
            .filter(|oid| *oid != b"(initial)")
        {
            snapshot.head_oid = Some(std::str::from_utf8(head)?.to_owned());
        } else if let Some(branch) = item
            .strip_prefix(b"# branch.head ")
            .filter(|branch| *branch != b"(detached)")
        {
            snapshot.branch = Some(std::str::from_utf8(branch)?.to_owned());
        } else if !item.starts_with(b"# ") {
            snapshot.dirty = true;
            break;
        }
    }
    Ok(snapshot)
}

pub(super) async fn view(root: &Path) -> Result<GitStatus> {
    let raw = command(
        root,
        &[
            "status",
            "--porcelain=v2",
            "-z",
            "--branch",
            "--untracked-files=all",
        ],
        false,
        None,
        false,
    )
    .await?;
    let mut digest = Sha256::new();
    digest.update(root.as_os_str().as_encoded_bytes());
    digest.update(&raw);
    let mut status = GitStatus {
        root: root.to_str().context("worktree path not UTF-8")?.into(),
        ..GitStatus::default()
    };
    let mut records = std::str::from_utf8(&raw)
        .map_err(|_| fail(Code::UNPROCESSABLE_ENTITY))?
        .split_terminator('\0');
    while let Some(item) = records.next() {
        if let Some(head) = item
            .strip_prefix("# branch.oid ")
            .filter(|oid| *oid != "(initial)")
        {
            status.head_oid = Some(head.into());
        } else if let Some(branch) = item
            .strip_prefix("# branch.head ")
            .filter(|name| *name != "(detached)")
        {
            status.branch = Some(branch.into());
        } else if !item.starts_with("# ") {
            let mode = item.as_bytes().first().copied();
            let num = match mode {
                Some(b'1') => 9,
                Some(b'2') => 10,
                Some(b'u') => 11,
                Some(b'?') => 2,
                _ => return Err(fail(Code::BAD_GATEWAY)),
            };
            let path = item.splitn(num, ' ').last().context("Git status path")?;
            let flags = if mode == Some(b'?') {
                "??"
            } else {
                item.get(2..4).context("Git status flags")?
            };
            let from = if mode == Some(b'2') {
                Some(records.next().context("Git rename source")?.to_owned())
            } else {
                None
            };
            require(status.changes.len() < 10_000, Code::PAYLOAD_TOO_LARGE)?;
            let member = root.join(path);
            if let Ok(meta) = std::fs::symlink_metadata(member) {
                digest.update(super::revision(&meta));
            }
            status.changes.push(GitChange {
                path: path.to_owned(),
                from,
                flags: flags.into(),
            });
        }
    }
    status.dirty = !status.changes.is_empty();
    status.revision = hex::encode(digest.finalize());
    Ok(status)
}

async fn status(
    State(app): State<Shared>,
    Query(query): Query<GitStatusQuery>,
) -> ApiResult<Json<GitStatus>> {
    let (_, root) = worktree(&app, &query.root).await?;
    let mut status = view(&root).await?;
    let offset = query.offset.unwrap_or_default();
    let limit = query.limit.unwrap_or(500).clamp(1, 500);
    let end = offset.saturating_add(limit);
    status.next_offset = (end < status.changes.len()).then_some(end);
    status.changes = status
        .changes
        .into_iter()
        .skip(offset)
        .take(limit)
        .collect();
    Ok(Json(status))
}

async fn resolve_commit(root: &Path, base: &str) -> Result<String> {
    require(
        !base.is_empty() && base.len() <= 256 && !base.chars().any(char::is_control),
        Code::BAD_REQUEST,
    )?;
    let commit = format!("{base}^{{commit}}");
    let stdout = command(
        root,
        &["rev-parse", "--verify", "--end-of-options", &commit],
        false,
        None,
        false,
    )
    .await?;
    let hex = std::str::from_utf8(&stdout).context("Git revision")?.trim();
    require(
        matches!(hex.len(), 40 | 64) && hex.bytes().all(|b| b.is_ascii_hexdigit()),
        Code::BAD_GATEWAY,
    )?;
    Ok(hex.into())
}

async fn commit_base(root: &Path, base: Option<&str>) -> Result<String> {
    if let Some(base) = base {
        return resolve_commit(root, base).await;
    }
    for reference in ["origin/HEAD", "origin/main", "main"] {
        if let Ok(base) = resolve_commit(root, reference).await {
            let raw = command(root, &["merge-base", "HEAD", &base], false, None, false).await?;
            return Ok(std::str::from_utf8(&raw)
                .context("Git merge base")?
                .trim()
                .into());
        }
    }
    Err(fail(Code::CONFLICT))
}

async fn diff(
    State(app): State<Shared>,
    Query(query): Query<GitDiffQuery>,
) -> ApiResult<Json<GitDiff>> {
    let (roots, root) = worktree(&app, &query.root).await?;
    if let Some(member) = &query.path {
        repo_path(&root, member)?;
    }
    let mut args = vec!["diff", "--no-ext-diff", "--no-textconv", "--no-color"];
    let base;
    let body;
    let mut stdin = None;
    let diff_code = query.axis == GitDiffAxis::Untracked;
    if diff_code {
        let member = query
            .path
            .as_deref()
            .ok_or_else(|| fail(Code::BAD_REQUEST))?;
        let listed = view(&root).await?;
        require(
            listed
                .changes
                .iter()
                .any(|entry| entry.path == member && entry.flags == "??"),
            Code::BAD_REQUEST,
        )?;
        let path = repo_path(&root, member)?;
        body = tokio::task::spawn_blocking(move || -> Result<Vec<u8>> {
            use std::io::Read as _;
            let (file, revision) = roots.open(&path)?;
            let mut input = Vec::new();
            (&file).take(OUTPUT + 1).read_to_end(&mut input)?;
            require(
                u64::try_from(input.len())? <= OUTPUT,
                Code::PAYLOAD_TOO_LARGE,
            )?;
            require(
                revision == super::revision(&file.metadata()?),
                Code::CONFLICT,
            )?;
            Ok(input)
        })
        .await
        .context("read untracked Git input")??;
        stdin = Some(body.as_slice());
        args.extend(["--no-index", "--", "/dev/null", "-"]);
    } else {
        match query.axis {
            GitDiffAxis::Staged => args.push("--cached"),
            GitDiffAxis::Committed => {
                base = commit_base(&root, query.base.as_deref()).await?;
                args.extend([base.as_str(), "HEAD"]);
            }
            GitDiffAxis::Unstaged | GitDiffAxis::Untracked => (),
        }
        args.push("--");
        args.extend(query.path.as_deref());
    }
    let bytes = command(&root, &args, false, stdin, diff_code).await?;
    Ok(Json(GitDiff {
        text: String::from_utf8_lossy(&bytes).into_owned(),
    }))
}

async fn mutate(
    State(app): State<Shared>,
    Json(input): Json<GitMutation>,
) -> ApiResult<Json<HostRevision>> {
    let (roots, root) = worktree(&app, &input.root).await?;
    let _serial = app.host.git_write.lock().await;
    let old = view(&root).await?;
    require(old.revision == input.expected_revision, Code::CONFLICT)?;
    require(input.paths.len() <= 500, Code::BAD_REQUEST)?;
    for path in &input.paths {
        let absolute = repo_path(&root, path)?;
        if input.action == GitAction::Stage
            && let Some(metadata) = super::maybe_meta(&absolute)?
        {
            // Git stages a symlink's link text, but follows hard links to regular files.
            if !metadata.is_symlink() {
                roots.open(&absolute)?;
            }
        }
        require(
            old.changes
                .iter()
                .any(|entry| entry.path == *path || entry.from.as_ref() == Some(path)),
            Code::BAD_REQUEST,
        )?;
    }
    let mut args = match input.action {
        GitAction::Stage => vec!["add", "-A"],
        GitAction::Unstage if old.head_oid.is_none() => vec!["rm", "--cached"],
        GitAction::Unstage => vec!["reset", "-q", "HEAD"],
        GitAction::Discard => {
            require(input.confirm == Some(true), Code::BAD_REQUEST)?;
            vec!["restore", "--worktree"]
        }
        GitAction::Commit => vec!["commit", "--file=-"],
    };
    let message = if input.action == GitAction::Commit {
        let message = input
            .message
            .as_deref()
            .ok_or_else(|| fail(Code::BAD_REQUEST))?;
        require(
            input.paths.is_empty()
                && !message.trim().is_empty()
                && !message.contains('\0')
                && message.len() <= 64 * 1024,
            Code::BAD_REQUEST,
        )?;
        Some(message.as_bytes())
    } else {
        require(!input.paths.is_empty(), Code::BAD_REQUEST)?;
        args.push("--");
        args.extend(input.paths.iter().map(String::as_str));
        None
    };
    command(&root, &args, true, message, false).await?;
    Ok(Json(HostRevision {
        revision: view(&root).await?.revision,
    }))
}
