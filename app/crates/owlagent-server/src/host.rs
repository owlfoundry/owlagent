//! Owner-facing views of authorized Host workspaces.
mod git;
mod pty;
pub(crate) mod snapshots;
mod transfer;
pub(crate) use transfer::TransferHeaders;

pub(crate) async fn worktree_mode_available(
    app: &Shared,
    thread: &owlagent_protocol::Thread,
    projects: &[owlagent_protocol::Project],
    override_roots: Option<&[String]>,
) -> bool {
    if !app.share_computer
        || !crate::acp::local_profile(&thread.config.environment_profile_id)
        || thread.kind != owlagent_protocol::ThreadKind::Root
        || thread.archived
    {
        return false;
    }
    let Some(path) = override_roots
        .unwrap_or_else(|| crate::acp_scope::saved_roots(thread, projects))
        .first()
    else {
        return false;
    };
    let Ok(roots) = AuthorizedHostRoots::load(app).await else {
        return false;
    };
    git::resolve_worktree(&roots, path).await.is_ok()
}

use crate::http::{ApiResult, Shared, fail, require};
use anyhow::{Context, Result};
use axum::{
    Json, Router,
    extract::{DefaultBodyLimit, Query, State},
    http::StatusCode as Code,
    routing::get,
};
use owlagent_protocol::host::{
    HostDirectory, HostEntry, HostEntryKind, HostFile, HostList, HostPath, HostRevision, HostWrite,
};
use ring::hmac;
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeSet, HashMap},
    fs::{self, File, Metadata, OpenOptions},
    io::{self, Read},
    path::{Path, PathBuf},
    sync::Mutex,
};
use uuid::Uuid;

const MAX_TEXT: usize = 512 * 1024;
const MAX_ENTRIES: usize = 10_000;

pub(crate) struct HostSharing {
    mutation: Mutex<()>,
    git_write: tokio::sync::Mutex<()>,
    pty: pty::Registry,
    signing: hmac::Key,
    consumed: Mutex<HashMap<Uuid, u64>>,
    transfer_epoch: std::time::Instant,
}

impl HostSharing {
    pub(crate) fn terminal_counts(&self) -> (usize, usize) {
        self.pty.counts()
    }

    pub(crate) fn reap_terminals(&self) {
        self.pty.reap(std::time::Instant::now());
    }

    pub(crate) async fn shutdown(&self) {
        self.pty.close_all().await;
    }

    pub(crate) fn new() -> Result<Self> {
        let mut key = [0u8; 32];
        getrandom::fill(&mut key).map_err(|_| anyhow::anyhow!("transfer entropy unavailable"))?;
        Ok(Self {
            mutation: Mutex::new(()),
            git_write: tokio::sync::Mutex::new(()),
            pty: pty::Registry::default(),
            signing: hmac::Key::new(hmac::HMAC_SHA256, &key),
            consumed: Mutex::default(),
            transfer_epoch: std::time::Instant::now(),
        })
    }
}

pub(crate) fn routes() -> Router<Shared> {
    Router::new()
        .route("/host/files", get(list))
        .route(
            "/host/files/content",
            get(read)
                .put(write)
                .layer(DefaultBodyLimit::max(MAX_TEXT * 6 + 8192)),
        )
        .merge(transfer::routes())
        .merge(git::routes())
        .merge(pty::routes())
}

pub(super) struct AuthorizedHostRoots {
    directories: BTreeSet<PathBuf>,
    private: PathBuf,
}

impl AuthorizedHostRoots {
    pub(super) async fn load(app: &Shared) -> Result<Self> {
        let mut paths = app
            .config
            .borrow()
            .projects
            .iter()
            .flat_map(|project| project.roots.iter().cloned())
            .collect::<Vec<_>>();
        paths.extend(app.db.read(|db| {
            let mut paths = Vec::new();
            {
                let mut statement = db.prepare("SELECT DISTINCT mounts_json FROM thread_configs JOIN threads USING (thread_id) WHERE kind = 'root' AND mounts_json != '[]'")?;
                for roots in statement.query_map([], |row| row.get::<_, String>(0))? {
                    paths.extend(serde_json::from_str::<Vec<String>>(&roots?)?);
                }
            }
            let mut statement = db.prepare("SELECT DISTINCT target FROM thread_links JOIN threads USING (thread_id) WHERE thread_links.kind='worktree' AND threads.kind='root'")?;
            for root in statement.query_map([], |row| row.get::<_, String>(0))? {
                paths.push(root?);
            }
            Ok(paths)
        }).await?);
        let private = app.root.clone();
        tokio::task::spawn_blocking(move || {
            let private = private.canonicalize()?;
            let directories = paths
                .into_iter()
                .filter_map(|path| PathBuf::from(path).canonicalize().ok())
                .filter(|path| path.is_dir() && !crate::files::private_path(&private, path))
                .collect();
            Ok(Self {
                directories,
                private,
            })
        })
        .await?
    }

    fn permits(&self, path: &Path) -> bool {
        self.directories.iter().any(|root| path.starts_with(root))
            && !crate::files::private_path(&self.private, path)
    }

    pub(super) fn resolve(&self, input: &Path) -> Result<PathBuf> {
        require(input.is_absolute(), Code::BAD_REQUEST)?;
        let path = input.canonicalize().map_err(fs_error)?;
        require(self.permits(&path), Code::FORBIDDEN)?;
        Ok(path)
    }

    fn destination(&self, requested: &Path) -> Result<PathBuf> {
        let leaf = requested
            .file_name()
            .ok_or_else(|| fail(Code::BAD_REQUEST))?;
        let parent = self.resolve(requested.parent().ok_or_else(|| fail(Code::BAD_REQUEST))?)?;
        let target = parent.join(leaf);
        require(self.permits(&target), Code::FORBIDDEN)?;
        if let Some(meta) = maybe_meta(&target)? {
            require(meta.is_file() && !meta.is_symlink(), Code::FORBIDDEN)?;
        }
        Ok(target)
    }

    fn open(&self, path: &Path) -> Result<(File, String)> {
        let meta = fs::symlink_metadata(path).map_err(fs_error)?;
        require(meta.is_file() && !meta.is_symlink(), Code::FORBIDDEN)?;
        let mut options = OpenOptions::new();
        options.read(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.custom_flags(nix::libc::O_NOFOLLOW | nix::libc::O_NONBLOCK);
        }
        let file = options.open(path).map_err(fs_error)?;
        let opened = file.metadata().map_err(fs_error)?;
        // A workspace hard link must not alias protected bytes or bypass path authority.
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            require(opened.nlink() == 1, Code::FORBIDDEN)?;
        }
        #[cfg(target_os = "linux")]
        {
            use std::os::fd::AsRawFd;
            let actual =
                fs::read_link(format!("/proc/self/fd/{}", file.as_raw_fd())).map_err(fs_error)?;
            require(actual == path && self.permits(&actual), Code::FORBIDDEN)?;
        }
        let snapshot = revision(&opened);
        require(
            opened.is_file() && snapshot == revision(&meta) && self.resolve(path)? == path,
            Code::CONFLICT,
        )?;
        Ok((file, snapshot))
    }

    fn require_revision(&self, path: &Path, expected: Option<&str>) -> Result<()> {
        self.checked_destination(path, expected).map(|_| ())
    }

    fn checked_destination(&self, path: &Path, expected: Option<&str>) -> Result<Option<File>> {
        require(self.destination(path)? == path, Code::CONFLICT)?;
        let actual = maybe_meta(path)?.map(|_| self.open(path)).transpose()?;
        require(
            actual.as_ref().map(|(_, revision)| revision.as_str()) == expected,
            Code::CONFLICT,
        )?;
        Ok(actual.map(|(file, _)| file))
    }
}

fn fs_error(error: io::Error) -> anyhow::Error {
    let code = match error.kind() {
        io::ErrorKind::NotFound => Code::NOT_FOUND,
        io::ErrorKind::PermissionDenied => Code::FORBIDDEN,
        io::ErrorKind::InvalidInput | io::ErrorKind::NotADirectory => Code::BAD_REQUEST,
        _ => Code::INTERNAL_SERVER_ERROR,
    };
    anyhow::Error::new(error).context(code)
}

fn maybe_meta(path: &Path) -> Result<Option<Metadata>> {
    match fs::symlink_metadata(path) {
        Ok(meta) => Ok(Some(meta)),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(fs_error(error)),
    }
}

fn revision(meta: &Metadata) -> String {
    let mut digest = Sha256::new();
    digest.update(meta.len().to_le_bytes());
    digest.update(format!(
        "{:?}:{:?}",
        meta.created().ok(),
        meta.modified().ok()
    ));
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        digest.update(meta.dev().to_le_bytes());
        digest.update(meta.ino().to_le_bytes());
        digest.update(meta.ctime().to_le_bytes());
        digest.update(meta.ctime_nsec().to_le_bytes());
    }
    hex::encode(digest.finalize())
}

async fn list(
    State(app): State<Shared>,
    Query(input): Query<HostList>,
) -> ApiResult<Json<HostDirectory>> {
    let roots = AuthorizedHostRoots::load(&app).await?;
    let (path, entries) = tokio::task::spawn_blocking(move || -> Result<_> {
        let Some(path) = input.path else {
            return Ok((
                None,
                roots
                    .directories
                    .into_iter()
                    .filter_map(|p| {
                        p.to_str().map(|path| HostEntry {
                            path: path.into(),
                            kind: HostEntryKind::Directory,
                        })
                    })
                    .collect::<Vec<_>>(),
            ));
        };
        let path = roots.resolve(Path::new(&path))?;
        let mut entries = Vec::new();
        for (index, entry) in fs::read_dir(&path).map_err(fs_error)?.enumerate() {
            require(index < MAX_ENTRIES, Code::PAYLOAD_TOO_LARGE)?;
            let entry = entry.map_err(fs_error)?;
            let candidate = entry.path();
            if !roots.permits(&candidate) || roots.resolve(&candidate).is_err() {
                continue;
            }
            let kind = entry.file_type().map_err(fs_error)?;
            let kind = if kind.is_dir() {
                HostEntryKind::Directory
            } else if kind.is_file() {
                HostEntryKind::File
            } else if kind.is_symlink() {
                HostEntryKind::Symlink
            } else {
                continue;
            };
            if let Some(path) = candidate.to_str() {
                entries.push(HostEntry {
                    path: path.into(),
                    kind,
                });
            }
        }
        entries.sort_unstable_by(|a, b| a.path.cmp(&b.path));
        Ok((
            Some(path.to_str().context("workspace path not UTF-8")?.into()),
            entries,
        ))
    })
    .await
    .context("list host directory")??;
    let limit = input.limit.unwrap_or(100).clamp(1, 500);
    let offset = input.offset.unwrap_or_default();
    let end = offset.saturating_add(limit);
    let next_offset = (end < entries.len()).then_some(end);
    let entries = entries.into_iter().skip(offset).take(limit).collect();
    Ok(Json(HostDirectory {
        path,
        entries,
        next_offset,
    }))
}

async fn read(
    State(app): State<Shared>,
    Query(input): Query<HostPath>,
) -> ApiResult<Json<HostFile>> {
    let roots = AuthorizedHostRoots::load(&app).await?;
    Ok(Json(
        tokio::task::spawn_blocking(move || -> Result<_> {
            let path = roots.resolve(Path::new(&input.path))?;
            let (file, revision) = roots.open(&path)?;
            let mut bytes = Vec::new();
            file.take((MAX_TEXT + 1) as u64)
                .read_to_end(&mut bytes)
                .map_err(fs_error)?;
            require(bytes.len() <= MAX_TEXT, Code::PAYLOAD_TOO_LARGE)?;
            require(!bytes.contains(&0), Code::UNSUPPORTED_MEDIA_TYPE)?;
            let text = String::from_utf8(bytes).map_err(|_| fail(Code::UNSUPPORTED_MEDIA_TYPE))?;
            roots.require_revision(&path, Some(&revision))?;
            Ok(HostFile { text, revision })
        })
        .await
        .context("read host file")??,
    ))
}

#[cfg_attr(not(unix), allow(clippy::unnecessary_wraps))] // Only Unix copies permission bits.
fn preserve_host_mode(stage: &File, existing: Option<File>) -> io::Result<()> {
    #[cfg(unix)]
    if let Some(file) = existing {
        use std::os::unix::fs::PermissionsExt;
        let mode = file.metadata()?.permissions().mode() & 0o777;
        stage.set_permissions(fs::Permissions::from_mode(mode))?;
    }
    #[cfg(not(unix))]
    let _ = (stage, existing);
    Ok(())
}

async fn write(
    State(app): State<Shared>,
    Json(input): Json<HostWrite>,
) -> ApiResult<Json<HostRevision>> {
    require(input.text.len() <= MAX_TEXT, Code::PAYLOAD_TOO_LARGE)?;
    require(!input.text.contains('\0'), Code::UNSUPPORTED_MEDIA_TYPE)?;
    let roots = AuthorizedHostRoots::load(&app).await?;
    Ok(Json(
        tokio::task::spawn_blocking(move || -> Result<_> {
            let path = roots.destination(Path::new(&input.path))?;
            let _lock = app.host.mutation.lock().unwrap();
            let expected = input.expected_revision.as_deref();
            let existing = roots.checked_destination(&path, expected)?;
            let mut rejected = None;
            let result = crate::files::publish_prepared(
                &path,
                input.text.as_bytes(),
                |stage| preserve_host_mode(stage, existing),
                || {
                    roots.require_revision(&path, expected).map_err(|error| {
                        rejected = Some(error);
                        io::ErrorKind::PermissionDenied.into()
                    })
                },
            );
            if let Some(error) = rejected {
                return Err(error);
            }
            result.map_err(fs_error)?;
            let revision = roots.open(&path)?.1;
            Ok(HostRevision { revision })
        })
        .await
        .context("write host file")??,
    ))
}
