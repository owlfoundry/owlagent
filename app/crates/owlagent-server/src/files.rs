use owlagent::harness::environment::direct_local::{
    ProtectedFilesGuard, protect_local_dirs, protect_local_files,
};
use std::{
    fs::{self, File, OpenOptions},
    io::{self, Write},
    path::Path,
};
use uuid::Uuid;

pub struct DaemonLock(File);
impl DaemonLock {
    pub(crate) fn held(root: &Path) -> io::Result<bool> {
        let file = match OpenOptions::new()
            .read(true)
            .write(true)
            .open(root.join("daemon.lock"))
        {
            Ok(file) => file,
            Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(false),
            Err(err) => return Err(err),
        };
        match file.try_lock() {
            Ok(()) => Ok(false),
            Err(fs::TryLockError::WouldBlock) => Ok(true),
            Err(fs::TryLockError::Error(err)) => Err(err),
        }
    }

    pub fn acquire(root: &Path) -> io::Result<Option<Self>> {
        let file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(root.join("daemon.lock"))?;
        match file.try_lock() {
            Ok(()) => Ok(Some(Self(file))),
            Err(fs::TryLockError::WouldBlock) => Ok(None),
            Err(fs::TryLockError::Error(e)) => Err(e),
        }
    }
}

impl Drop for DaemonLock {
    fn drop(&mut self) {
        let _ = self.0.unlock();
    }
}

pub fn private_dir(root: &Path) -> io::Result<()> {
    let mut builder = fs::DirBuilder::new();
    builder.recursive(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    builder.create(root)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if fs::metadata(root)?.permissions().mode() & 0o077 != 0 {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "data directory must be private (0700)",
            ));
        }
    }
    Ok(())
}

pub fn publish(path: &Path, bytes: &[u8]) -> io::Result<()> {
    publish_checked(path, bytes, || Ok(()))
}

pub(crate) fn publish_checked(
    path: &Path,
    bytes: &[u8],
    check: impl FnOnce() -> io::Result<()>,
) -> io::Result<()> {
    publish_prepared(path, bytes, |_| Ok(()), check)
}

pub(crate) fn publish_prepared(
    path: &Path,
    bytes: &[u8],
    prepare: impl FnOnce(&File) -> io::Result<()>,
    check: impl FnOnce() -> io::Result<()>,
) -> io::Result<()> {
    let dir = path.parent().ok_or(io::ErrorKind::InvalidInput)?;
    let tmp = dir.join(format!(".tmp-{}", Uuid::new_v4()));
    let _guard = protect_local_files([tmp.clone()]);
    let mut options = OpenOptions::new();
    options.create_new(true).write(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options.open(&tmp)?;
    let write = file
        .write_all(bytes)
        .and_then(|()| prepare(&file))
        .and_then(|()| file.sync_all());
    drop(file);
    if let Err(e) = write
        .and_then(|()| check())
        .and_then(|()| fs::rename(&tmp, path))
    {
        let _ = fs::remove_file(tmp);
        return Err(e);
    }
    #[cfg(unix)]
    File::open(dir)?.sync_all()?;
    Ok(())
}

const PRIVATE_FILES: &[&str] = &[
    "state.db",
    "state.db-wal",
    "state.db-shm",
    "state.db-journal",
    "runtime.json",
    "planned-restart",
    "service.json",
    "daemon.lock",
];
const PRIVATE_DIRS: &[&str] = &[
    "auth",
    "blobs",
    "memory",
    "objects",
    "cas",
    "threads",
    "updates",
    "content-plugins",
    "runtimes",
];

pub(crate) fn private_path(root: &Path, path: &Path) -> bool {
    path.strip_prefix(root).is_ok_and(|relative| {
        PRIVATE_FILES.iter().any(|name| relative == Path::new(name))
            || PRIVATE_DIRS.iter().any(|name| relative.starts_with(name))
    })
}

pub fn protect(root: &Path) -> io::Result<[ProtectedFilesGuard; 2]> {
    let files = PRIVATE_FILES.iter().map(|name| root.join(name));
    let dirs = PRIVATE_DIRS
        .iter()
        .map(|name| root.join(name))
        .collect::<Vec<_>>();
    for dir in &dirs {
        private_dir(dir)?;
    }
    Ok([protect_local_files(files), protect_local_dirs(dirs)])
}

#[cfg(test)]
#[tokio::test]
async fn direct_local_does_not_read_later_thread_uploads() {
    use owlagent::harness::environment::{
        EnvironmentConnector, EnvironmentError, FileOperation, FileRequest,
        direct_local::LocalEnvironmentSource,
    };
    use tokio_util::sync::CancellationToken;
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().to_str().unwrap();
    let execution = Box::new(LocalEnvironmentSource::new(root, root, None).unwrap())
        .open(CancellationToken::new())
        .await
        .unwrap();
    let _protected = protect(dir.path()).unwrap();
    let relative = "threads/another-thread/attachments/input.txt";
    let stored = dir.path().join(relative);
    fs::create_dir_all(stored.parent().unwrap()).unwrap();
    publish(&stored, b"owner upload").unwrap();
    fs::write(dir.path().join("ordinary.txt"), "workspace file").unwrap();
    let read = |path: &str| {
        execution.files(
            FileRequest {
                path: dir.path().join(path).to_str().unwrap().into(),
                operation: FileOperation::Read {
                    offset: 0,
                    limit: 64,
                },
            },
            CancellationToken::new(),
        )
    };
    assert!(read("ordinary.txt").await.is_ok());
    assert!(matches!(
        read(relative).await,
        Err(EnvironmentError::Denied)
    ));
    assert_eq!(fs::read(stored).unwrap(), b"owner upload");
}
