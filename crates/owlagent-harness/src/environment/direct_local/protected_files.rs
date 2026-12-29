use std::{
    fs::{self, Metadata},
    path::{Path, PathBuf},
    sync::{Arc, RwLock},
};

static REGISTRATIONS: RwLock<Vec<Arc<[PathBuf]>>> = RwLock::new(Vec::new());

/// One independent registration. Drop it only after closing the owner's native handles.
#[must_use = "dropping the guard immediately unregisters its files"]
pub struct ProtectedFilesGuard(Arc<[PathBuf]>);

impl Drop for ProtectedFilesGuard {
    fn drop(&mut self) {
        REGISTRATIONS
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .retain(|paths| !Arc::ptr_eq(paths, &self.0));
    }
}

/// Protect exact native files from content reads by every Direct Local mount in this process.
/// Register before opening a database, including the names of any future sidecars. On Unix,
/// even closing a read-only descriptor for a hard link can release the process's record locks.
/// Other platforms match canonical paths. This does not restrict writes or shell commands.
pub fn protect_local_files(paths: impl IntoIterator<Item = PathBuf>) -> ProtectedFilesGuard {
    let paths: Arc<[_]> = paths.into_iter().map(resolve).collect();
    REGISTRATIONS
        .write()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .push(paths.clone());
    ProtectedFilesGuard(paths)
}

fn resolve(path: PathBuf) -> PathBuf {
    if let Ok(resolved) = fs::canonicalize(&path) {
        return resolved;
    }
    // A database may create a sidecar after the owner registers its name.
    if let Some(name) = path.file_name()
        && let Some(parent) = path.parent().and_then(|p| fs::canonicalize(p).ok())
    {
        return parent.join(name);
    }
    std::path::absolute(&path).unwrap_or(path)
}

/// Hold the shared permit through descriptor close so registration also fences in-flight reads.
pub(super) fn read_permit(path: &Path, metadata: &Metadata) -> Option<impl Drop> {
    let registrations = REGISTRATIONS
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if !registrations.is_empty() {
        let resolved = fs::canonicalize(path).unwrap_or_else(|_| path.to_owned());
        for registered in registrations.iter().flat_map(|paths| paths.iter()) {
            if registered == &resolved || same_file(registered, &resolved, metadata) {
                return None;
            }
        }
    }
    Some(registrations)
}

#[cfg(unix)]
fn same_file(registered: &Path, _: &Path, metadata: &Metadata) -> bool {
    use std::os::unix::fs::MetadataExt as _;

    // Refresh identities on every check: files may appear or be replaced while registered.
    metadata.ino() != 0
        && fs::metadata(registered)
            .is_ok_and(|other| (metadata.dev(), metadata.ino()) == (other.dev(), other.ino()))
}

#[cfg(not(unix))]
fn same_file(registered: &Path, resolved: &Path, _: &Metadata) -> bool {
    // Stable Windows MetadataExt lacks file indices. Resolve late-created aliases again.
    fs::canonicalize(registered).is_ok_and(|other| other == resolved)
}
