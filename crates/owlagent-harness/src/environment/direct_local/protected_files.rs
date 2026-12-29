use std::{
    fs::{self, Metadata},
    path::{Path, PathBuf},
    sync::{Arc, RwLock},
};

static REGISTRATIONS: RwLock<Vec<Arc<Registration>>> = RwLock::new(Vec::new());

enum Registration {
    Files(Vec<PathBuf>),
    Directories(Vec<PathBuf>),
}

/// One independent registration. Drop it only after closing the owner's native handles.
#[must_use = "dropping the guard immediately unregisters its paths"]
pub struct ProtectedFilesGuard(Arc<Registration>);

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
    register(Registration::Files(
        paths.into_iter().map(resolve).collect(),
    ))
}

/// Protect native directory trees from content reads by every Direct Local mount in this process.
/// Matches resolved paths, including files created later and symlinks into a protected tree.
/// This does not restrict metadata, writes or shell commands, or track hard links outside the tree.
pub fn protect_local_dirs(paths: impl IntoIterator<Item = PathBuf>) -> ProtectedFilesGuard {
    register(Registration::Directories(
        paths.into_iter().map(resolve_tree).collect(),
    ))
}

fn register(registration: Registration) -> ProtectedFilesGuard {
    let registration = Arc::new(registration);
    REGISTRATIONS
        .write()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .push(registration.clone());
    ProtectedFilesGuard(registration)
}

fn resolve_tree(path: PathBuf) -> PathBuf {
    // Resolve the closest existing ancestor even when several directories are not yet created.
    for ancestor in path.ancestors() {
        if let Ok(resolved) = fs::canonicalize(if ancestor.as_os_str().is_empty() {
            Path::new(".")
        } else {
            ancestor
        }) {
            return resolved.join(path.strip_prefix(ancestor).expect("ancestor is a prefix"));
        }
    }
    std::path::absolute(&path).unwrap_or(path)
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
        if registrations
            .iter()
            .any(|registered| match registered.as_ref() {
                Registration::Files(paths) => paths
                    .iter()
                    .any(|file| file == &resolved || same_file(file, &resolved, metadata)),
                Registration::Directories(paths) => paths.iter().any(|dir| {
                    resolved.starts_with(dir)
                        || fs::canonicalize(dir).is_ok_and(|dir| resolved.starts_with(dir))
                }),
            })
        {
            return None;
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
