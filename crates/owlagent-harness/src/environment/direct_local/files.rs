use std::{
    fs::{self, File, Metadata},
    io::{self, Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};

use owlagent_model::CancellationToken;

use super::super::{
    EnvironmentError, FileEntry, FileKind, FileOperation, FileRequest, FileResponse,
    FilesystemScope, PathStyle, Result, SearchHit, path::AbsolutePath, provider::check_effect,
};

const MAX_IO: usize = 1024 * 1024;
const MAX_ENTRIES: usize = 10_000;
const MAX_DEPTH: usize = 128;
const MAX_PAGE: usize = 256;

#[derive(Clone)]
pub(super) struct LocalFiles {
    root: AbsolutePath,
    mutations: Arc<Mutex<()>>,
}

impl LocalFiles {
    pub(super) fn open(root: &str, cwd: &str) -> Result<Self> {
        let root = Self {
            root: AbsolutePath::parse(PathStyle::NATIVE, root)?,
            mutations: Arc::default(),
        };
        root.directory(cwd)?;
        Ok(root)
    }

    pub(super) fn directory(&self, input: &str) -> Result<PathBuf> {
        let (path, meta) = self.checked(input, false)?;
        if !meta.is_some_and(|meta| meta.is_dir()) {
            return Err(EnvironmentError::InvalidPath);
        }
        Ok(path)
    }

    pub(super) fn host_directory(&self, input: &str) -> Result<PathBuf> {
        let (path, meta) = self.host_path(input, false, false)?;
        if !meta.is_some_and(|meta| meta.is_dir()) {
            return Err(EnvironmentError::InvalidPath);
        }
        Ok(path)
    }

    fn checked(&self, input: &str, new: bool) -> Result<(PathBuf, Option<Metadata>)> {
        let path = AbsolutePath::parse(PathStyle::NATIVE, input)?;
        let parts = path
            .suffix(&self.root)
            .ok_or(EnvironmentError::InvalidPath)?;
        let mut native = PathBuf::from(self.root.to_string());
        let mut current = checked_metadata(&native)?;
        if !current.is_dir() {
            return Err(EnvironmentError::InvalidPath);
        }
        for (index, part) in parts.iter().enumerate() {
            if !current.is_dir() {
                return Err(EnvironmentError::InvalidPath);
            }
            if let Some(name) = named_child(&native, part)? {
                native.push(name);
                current = checked_metadata(&native)?;
            } else {
                native.push(part);
                // A lookup that succeeds under another spelling is not the routed entry.
                match checked_metadata(&native) {
                    Err(EnvironmentError::NotFound) if new && index + 1 == parts.len() => {
                        return Ok((native, None));
                    }
                    Err(error) => return Err(error),
                    Ok(_) => return Err(EnvironmentError::InvalidPath),
                }
            }
        }
        Ok((native, Some(current)))
    }

    pub(super) fn execute(
        &self,
        request: FileRequest,
        cancel: &CancellationToken,
        authorized: &(dyn Fn() -> bool + Send + Sync),
        scope: FilesystemScope,
    ) -> Result<FileResponse> {
        let mutates = request.operation.mutates();
        let _mutation = mutates.then(|| self.mutations.lock().expect("local file mutations"));
        check_effect(cancel, authorized)?;
        let expand = matches!(request.operation, FileOperation::Write { .. });
        let lookup = |input, create| {
            if scope == FilesystemScope::Host {
                self.host_path(input, mutates, create)
            } else {
                self.checked(input, create)
            }
        };
        if matches!(
            request.operation,
            FileOperation::Write { .. } | FileOperation::Patch { .. }
        ) {
            PathStyle::NATIVE.file_operand(&request.path)?;
        }
        let (path, meta) = lookup(&request.path, expand)?;
        match request.operation {
            FileOperation::Stat => Ok(FileResponse::Stat(entry(
                &path,
                &meta.expect("checked entry"),
            )?)),
            FileOperation::Read { offset, limit } | FileOperation::Stream { offset, limit } => {
                if limit == 0 {
                    return Err(EnvironmentError::Limit);
                }
                read(&path, meta.as_ref(), offset, limit)
            }
            FileOperation::List {
                recursive,
                offset,
                limit,
            } => list(&path, cancel, recursive, offset, limit),
            FileOperation::Search {
                literal,
                regex,
                offset,
                limit,
                line_bytes,
            } => {
                if regex {
                    return Err(EnvironmentError::Unsupported);
                }
                search(&path, cancel, &literal, offset, limit, line_bytes)
            }
            FileOperation::Write { bytes, overwrite } => {
                write(&path, meta.as_ref(), &bytes, overwrite, cancel, authorized)
            }
            FileOperation::Patch { old, new } => {
                patch(&path, meta.as_ref(), &old, &new, cancel, authorized)
            }
            FileOperation::Move {
                destination,
                recursive,
            } => {
                self.not_root(&path, scope)?;
                let (destination, present) = lookup(&destination, true)?;
                if present.is_some() {
                    return Err(EnvironmentError::Conflict);
                }
                if meta.as_ref().is_some_and(Metadata::is_dir) && destination.starts_with(&path) {
                    return Err(EnvironmentError::InvalidPath);
                }
                prepare_tree(&path, cancel, recursive, meta.as_ref())?;
                check_effect(cancel, authorized)?;
                fs::rename(path, destination).map_err(|_| EnvironmentError::UnknownEffect)?;
                Ok(FileResponse::Changed {
                    bytes_written: None,
                })
            }
            FileOperation::Remove { recursive } => {
                self.not_root(&path, scope)?;
                let tree = prepare_tree(&path, cancel, recursive, meta.as_ref())?;
                for (index, (path, metadata)) in tree.into_iter().rev().enumerate() {
                    check_effect(cancel, authorized).map_err(|error| {
                        if index == 0 {
                            error
                        } else {
                            EnvironmentError::PartialRemoval
                        }
                    })?;
                    let change = if metadata.is_dir() {
                        fs::remove_dir(path)
                    } else {
                        fs::remove_file(path)
                    };
                    change.map_err(|_| {
                        if index > 0 {
                            EnvironmentError::PartialRemoval
                        } else {
                            EnvironmentError::UnknownEffect
                        }
                    })?;
                }
                Ok(FileResponse::Changed {
                    bytes_written: None,
                })
            }
        }
    }

    fn host_path(
        &self,
        input: &str,
        mutation: bool,
        create: bool,
    ) -> Result<(PathBuf, Option<Metadata>)> {
        if mutation && PathStyle::NATIVE.ends_in_dot_segment(input) {
            return Err(EnvironmentError::InvalidPath);
        }
        let absolute = AbsolutePath::parse_host(PathStyle::NATIVE, input)?;
        let mut path = PathBuf::from(absolute.to_string());
        let found = if mutation {
            if absolute.is_root() || self.root.suffix(&absolute).is_some() {
                return Err(EnvironmentError::Denied);
            }
            // Resolve the parent with the OS, then inspect the final entry without
            // following a symlink (including when the input has a trailing separator).
            let name = path.file_name().ok_or(EnvironmentError::InvalidPath)?;
            let parent = path.parent().ok_or(EnvironmentError::InvalidPath)?;
            path = fs::canonicalize(parent)
                .map_err(|e| io_error(&e))?
                .join(name);
            let found = checked_metadata(&path);
            if let Ok(metadata) = &found
                && metadata.is_dir()
                && names_root_or_ancestor(Path::new(&self.root.to_string()), &path, metadata)?
            {
                return Err(EnvironmentError::Denied);
            }
            found
        } else {
            fs::metadata(&path).map_err(|e| io_error(&e))
        };
        match found {
            Ok(meta) if absolute.directory_required() && !meta.is_dir() => {
                Err(EnvironmentError::InvalidPath)
            }
            Ok(meta) => Ok((path, Some(meta))),
            Err(EnvironmentError::NotFound) if create && !absolute.directory_required() => {
                Ok((path, None))
            }
            Err(error) => Err(error),
        }
    }

    fn not_root(&self, path: &Path, scope: FilesystemScope) -> Result<()> {
        if scope == FilesystemScope::Directory
            && AbsolutePath::parse(
                PathStyle::NATIVE,
                path.to_str().ok_or(EnvironmentError::Unrepresentable)?,
            )? == self.root
        {
            return Err(EnvironmentError::Denied);
        }
        Ok(())
    }
}

#[cfg(unix)]
fn names_root_or_ancestor(root: &Path, _: &Path, target: &Metadata) -> Result<bool> {
    use std::os::unix::fs::MetadataExt as _;
    let root = fs::canonicalize(root).map_err(|e| io_error(&e))?;
    for ancestor in root.ancestors() {
        let metadata = fs::metadata(ancestor).map_err(|e| io_error(&e))?;
        if (metadata.dev(), metadata.ino()) == (target.dev(), target.ino()) {
            return Ok(true);
        }
    }
    Ok(false)
}

#[cfg(not(unix))]
fn names_root_or_ancestor(root: &Path, target: &Path, _: &Metadata) -> Result<bool> {
    let root = fs::canonicalize(root).map_err(|e| io_error(&e))?;
    let target = fs::canonicalize(target).map_err(|e| io_error(&e))?;
    Ok(root.starts_with(target))
}

// Native lookup can recognize additional aliases (such as a Windows short name or a
// case-insensitive lookup on a POSIX volume). Route only through directory entry names.
fn named_child(parent: &Path, requested: &str) -> Result<Option<String>> {
    let style = PathStyle::NATIVE;
    let key = style.key(requested);
    let mut matched = None;
    for (index, entry) in fs::read_dir(parent)
        .map_err(|error| io_error(&error))?
        .enumerate()
    {
        if index >= MAX_ENTRIES {
            return Err(EnvironmentError::Limit);
        }
        let name = entry.map_err(|error| io_error(&error))?.file_name();
        let Some(name) = name.to_str() else { continue };
        if style.key(name) == key {
            if style == PathStyle::Posix {
                return Ok(Some(name.to_owned()));
            }
            if matched.replace(name.to_owned()).is_some() {
                return Err(EnvironmentError::InvalidPath);
            }
        }
    }
    Ok(matched)
}

fn native_metadata(path: &Path) -> Result<Metadata> {
    fs::symlink_metadata(path).map_err(|error| io_error(&error))
}

fn checked_metadata(path: &Path) -> Result<Metadata> {
    let metadata = native_metadata(path)?;
    if is_link(&metadata) {
        Err(EnvironmentError::InvalidPath)
    } else {
        Ok(metadata)
    }
}

fn is_link(metadata: &Metadata) -> bool {
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        // FILE_ATTRIBUTE_REPARSE_POINT includes junctions, not just symbolic links.
        if metadata.file_attributes() & 0x0400 != 0 {
            return true;
        }
    }
    metadata.file_type().is_symlink()
}

fn io_error(error: &io::Error) -> EnvironmentError {
    match error.kind() {
        io::ErrorKind::NotFound => EnvironmentError::NotFound,
        io::ErrorKind::NotADirectory => EnvironmentError::InvalidPath,
        io::ErrorKind::AlreadyExists => EnvironmentError::Conflict,
        io::ErrorKind::PermissionDenied => EnvironmentError::Denied,
        _ => EnvironmentError::Io,
    }
}

fn entry(path: &Path, meta: &Metadata) -> Result<FileEntry> {
    let kind = if is_link(meta) {
        FileKind::Other
    } else if meta.is_dir() {
        FileKind::Directory
    } else if meta.is_file() {
        FileKind::File
    } else {
        FileKind::Other
    };
    Ok(FileEntry {
        path: path
            .to_str()
            .ok_or(EnvironmentError::Unrepresentable)?
            .to_owned(),
        kind,
        size: meta.len(),
    })
}

fn read(path: &Path, meta: Option<&Metadata>, offset: u64, limit: usize) -> Result<FileResponse> {
    read_candidate(path, meta, offset, limit)?.ok_or(EnvironmentError::Denied)
}

// Only an active registration may skip a search candidate. Propagate ordinary I/O errors.
fn read_candidate(
    path: &Path,
    meta: Option<&Metadata>,
    offset: u64,
    limit: usize,
) -> Result<Option<FileResponse>> {
    let Some(meta) = meta.filter(|meta| meta.is_file()) else {
        return Err(EnvironmentError::InvalidPath);
    };
    if limit > MAX_IO {
        return Err(EnvironmentError::Limit);
    }
    if offset > meta.len() {
        return Err(EnvironmentError::InvalidOffset);
    }
    let Some(_permit) = super::protected_files::read_permit(path, meta) else {
        return Ok(None);
    };
    let mut file = File::open(path).map_err(|error| io_error(&error))?;
    file.seek(SeekFrom::Start(offset))
        .map_err(|error| io_error(&error))?;
    let mut data = Vec::new();
    file.take(limit as u64 + 1)
        .read_to_end(&mut data)
        .map_err(|error| io_error(&error))?;
    let has_more = data.len() > limit;
    data.truncate(limit);
    Ok(Some(FileResponse::Bytes {
        next_offset: offset + data.len() as u64,
        data: data.into(),
        has_more,
    }))
}

fn write(
    path: &Path,
    meta: Option<&Metadata>,
    data: &[u8],
    overwrite: bool,
    cancel: &CancellationToken,
    authorized: &(dyn Fn() -> bool + Send + Sync),
) -> Result<FileResponse> {
    if meta.is_some_and(|entry| !entry.is_file()) {
        return Err(EnvironmentError::InvalidPath);
    }
    if data.len() > MAX_IO {
        return Err(EnvironmentError::Limit);
    }
    if meta.is_some() && !overwrite {
        return Err(EnvironmentError::Conflict);
    }
    let parent = path.parent().ok_or(EnvironmentError::InvalidPath)?;
    check_effect(cancel, authorized)?;
    let mut stage = StagedFile::create(parent, meta.is_some()).map_err(|e| io_error(&e))?;
    let file = stage.file.as_mut().expect("open stage");
    for chunk in data.chunks(64 * 1024) {
        check_effect(cancel, authorized)?;
        file.write_all(chunk).map_err(|error| io_error(&error))?;
    }
    if let Some(existing) = meta {
        file.set_permissions(existing.permissions())
            .map_err(|error| io_error(&error))?;
    }
    file.sync_all().map_err(|error| io_error(&error))?;
    drop(stage.file.take());
    check_effect(cancel, authorized)?;
    if overwrite {
        match checked_metadata(path) {
            Ok(current) if current.is_file() => (),
            Err(EnvironmentError::NotFound) if meta.is_none() => (),
            Ok(_) => return Err(EnvironmentError::InvalidPath),
            Err(error) => return Err(error),
        }
    }
    stage.publish(path, overwrite).map_err(|e| io_error(&e))?;
    Ok(FileResponse::Changed {
        bytes_written: Some(data.len() as u64),
    })
}

struct StagedFile {
    #[cfg(unix)]
    directory: File,
    #[cfg(unix)]
    name: String,
    #[cfg(windows)]
    _directory: File,
    #[cfg(not(unix))]
    path: PathBuf,
    file: Option<File>,
}

impl StagedFile {
    #[cfg(unix)]
    fn create(parent: &Path, replaces: bool) -> io::Result<Self> {
        use rustix::fs::{Mode, OFlags, open, openat};

        #[cfg(target_os = "linux")]
        let access = OFlags::PATH;
        #[cfg(not(target_os = "linux"))]
        let access = OFlags::RDONLY;
        let directory = File::from(open(
            parent,
            access | OFlags::DIRECTORY | OFlags::CLOEXEC,
            Mode::empty(),
        )?);
        let name = format!(".owlagent-stage-{}", uuid::Uuid::new_v4());
        let permissions = if replaces { 0o600 } else { 0o666 };
        let file = File::from(openat(
            &directory,
            name.as_str(),
            OFlags::CREATE | OFlags::EXCL | OFlags::WRONLY | OFlags::CLOEXEC,
            Mode::from_bits_truncate(permissions),
        )?);
        Ok(Self {
            directory,
            name,
            file: Some(file),
        })
    }

    #[cfg(not(unix))]
    fn create(parent: &Path, _: bool) -> io::Result<Self> {
        #[cfg(windows)]
        let directory = {
            use std::os::windows::fs::OpenOptionsExt as _;
            // Keep the parent open without FILE_SHARE_DELETE until publication or cleanup.
            fs::OpenOptions::new()
                .read(true)
                .share_mode(3)
                .custom_flags(0x0200_0000)
                .open(parent)?
        };
        let path = parent.join(format!(".owlagent-stage-{}", uuid::Uuid::new_v4()));
        let file = fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)?;
        Ok(Self {
            #[cfg(windows)]
            _directory: directory,
            path,
            file: Some(file),
        })
    }

    #[cfg(unix)]
    fn publish(&self, destination: &Path, overwrite: bool) -> io::Result<()> {
        use rustix::fs::{AtFlags, linkat, renameat};
        use std::os::unix::fs::MetadataExt as _;

        let parent = destination.parent().ok_or(io::ErrorKind::InvalidInput)?;
        let name = destination.file_name().ok_or(io::ErrorKind::InvalidInput)?;
        let current = fs::metadata(parent)?;
        let staged = self.directory.metadata()?;
        if (current.dev(), current.ino()) != (staged.dev(), staged.ino()) {
            return Err(io::ErrorKind::NotFound.into());
        }
        if overwrite {
            renameat(&self.directory, self.name.as_str(), &self.directory, name)?;
        } else {
            // A hard link publishes the completed inode without clobbering a racing creator.
            linkat(
                &self.directory,
                self.name.as_str(),
                &self.directory,
                name,
                AtFlags::empty(),
            )?;
        }
        Ok(())
    }

    #[cfg(not(unix))]
    fn publish(&self, destination: &Path, overwrite: bool) -> io::Result<()> {
        if overwrite {
            fs::rename(&self.path, destination)
        } else {
            fs::hard_link(&self.path, destination)
        }
    }
}

impl Drop for StagedFile {
    fn drop(&mut self) {
        drop(self.file.take());
        #[cfg(unix)]
        let _ = rustix::fs::unlinkat(
            &self.directory,
            self.name.as_str(),
            rustix::fs::AtFlags::empty(),
        );
        #[cfg(not(unix))]
        let _ = fs::remove_file(&self.path);
        #[cfg(windows)]
        if let Ok(meta) = fs::metadata(&self.path) {
            // Only replacement stages inherit read-only permissions. A no-clobber
            // publication has a writable inode shared with the destination.
            let mut permissions = meta.permissions();
            if permissions.readonly() {
                permissions.set_readonly(false);
                if fs::set_permissions(&self.path, permissions).is_ok() {
                    let _ = fs::remove_file(&self.path);
                }
            }
        }
    }
}

fn patch(
    path: &Path,
    meta: Option<&Metadata>,
    old: &str,
    new: &str,
    cancel: &CancellationToken,
    authorized: &(dyn Fn() -> bool + Send + Sync),
) -> Result<FileResponse> {
    if old.is_empty() {
        return Err(EnvironmentError::Conflict);
    }
    let FileResponse::Bytes {
        data,
        has_more: false,
        ..
    } = read(path, meta, 0, MAX_IO)?
    else {
        return Err(EnvironmentError::Limit);
    };
    let text = std::str::from_utf8(&data).map_err(|_| EnvironmentError::Unrepresentable)?;
    let start = text.find(old).ok_or(EnvironmentError::Conflict)?;
    // Check overlapping matches too: replacing one of two possible spans is ambiguous.
    let next_boundary = start + old.chars().next().expect("nonempty patch").len_utf8();
    if text[next_boundary..].contains(old) {
        return Err(EnvironmentError::Conflict);
    }
    if text.len() - old.len() + new.len() > MAX_IO {
        return Err(EnvironmentError::Limit);
    }
    if old == new {
        return Ok(FileResponse::Unchanged);
    }
    let mut changed = text.to_owned();
    changed.replace_range(start..start + old.len(), new);
    write(path, meta, changed.as_bytes(), true, cancel, authorized)
}

fn descendants(
    path: &Path,
    recursive: bool,
    cancel: &CancellationToken,
    mut visit: impl FnMut(PathBuf, Metadata) -> Result<bool>,
) -> Result<()> {
    let mut stack = vec![(path.to_path_buf(), 0)];
    let mut enumerated = 0;
    while let Some((path, depth)) = stack.pop() {
        if cancel.is_cancelled() {
            return Err(EnvironmentError::Cancelled);
        }
        if depth > MAX_DEPTH {
            return Err(EnvironmentError::Limit);
        }
        let meta = native_metadata(&path)?;
        let recurse = !is_link(&meta) && meta.is_dir() && (depth == 0 || recursive);
        if depth > 0 && !visit(path.clone(), meta)? {
            return Ok(());
        }
        if !recurse {
            continue;
        }
        let mut children = Vec::new();
        for entry in fs::read_dir(path).map_err(|error| io_error(&error))? {
            enumerated += 1;
            if enumerated > MAX_ENTRIES {
                return Err(EnvironmentError::Limit);
            }
            let entry = entry.map_err(|error| io_error(&error))?;
            let name = entry.file_name();
            let name = name.to_str().ok_or(EnvironmentError::Unrepresentable)?;
            PathStyle::NATIVE
                .component(name)
                .map_err(|_| EnvironmentError::Unrepresentable)?;
            children.push(entry.path());
        }
        children.sort_unstable();
        stack.extend(children.into_iter().rev().map(|path| (path, depth + 1)));
    }
    Ok(())
}

fn prepare_tree(
    path: &Path,
    cancel: &CancellationToken,
    recursive: bool,
    meta: Option<&Metadata>,
) -> Result<Vec<(PathBuf, Metadata)>> {
    let meta = meta.ok_or(EnvironmentError::NotFound)?;
    let mut tree = vec![(path.to_path_buf(), meta.clone())];
    if meta.is_dir() {
        descendants(path, recursive, cancel, |path, child| {
            if !recursive {
                return Err(EnvironmentError::Unsupported);
            }
            if is_link(&child) {
                return Err(EnvironmentError::InvalidPath);
            }
            tree.push((path, child));
            Ok(true)
        })?;
    }
    Ok(tree)
}

fn list(
    path: &Path,
    cancel: &CancellationToken,
    recursive: bool,
    offset: usize,
    limit: usize,
) -> Result<FileResponse> {
    if limit == 0 || limit > MAX_PAGE || offset > MAX_ENTRIES {
        return Err(EnvironmentError::Limit);
    }
    if !checked_metadata(path)?.is_dir() {
        return Err(EnvironmentError::InvalidPath);
    }
    let mut entries = Vec::new();
    let mut skipped = 0;
    let mut has_more = false;
    descendants(path, recursive, cancel, |path, meta| {
        if skipped < offset {
            skipped += 1;
        } else if entries.len() == limit {
            has_more = true;
            return Ok(false);
        } else {
            entries.push(entry(&path, &meta)?);
        }
        Ok(true)
    })?;
    Ok(FileResponse::Entries { entries, has_more })
}

fn search(
    path: &Path,
    cancel: &CancellationToken,
    literal: &str,
    offset: usize,
    limit: usize,
    line_bytes: usize,
) -> Result<FileResponse> {
    if literal.is_empty()
        || limit == 0
        || limit > MAX_PAGE
        || line_bytes == 0
        || line_bytes > MAX_IO
        || offset > MAX_IO
    {
        return Err(EnvironmentError::Limit);
    }
    let mut remaining = MAX_IO;
    let mut skipped = 0;
    let mut has_more = false;
    let mut matches = Vec::new();
    let root_meta = checked_metadata(path)?;
    let recursive = root_meta.is_dir();
    let mut check = |path: PathBuf, meta: Metadata| -> Result<bool> {
        if is_link(&meta) || !meta.is_file() {
            return Ok(true);
        }
        let Some(response) = read_candidate(&path, Some(&meta), 0, remaining)? else {
            return if recursive {
                Ok(true)
            } else {
                Err(EnvironmentError::Denied)
            };
        };
        let FileResponse::Bytes {
            data,
            has_more: false,
            ..
        } = response
        else {
            return Err(EnvironmentError::Limit);
        };
        remaining -= data.len();
        if data.contains(&0) {
            return Ok(true);
        }
        let Ok(text) = std::str::from_utf8(&data) else {
            return Ok(true);
        };
        for (index, line) in text
            .lines()
            .enumerate()
            .filter(|(_, line)| line.contains(literal))
        {
            if skipped < offset {
                skipped += 1;
                continue;
            }
            if matches.len() == limit {
                has_more = true;
                return Ok(false);
            }
            let len = line.floor_char_boundary(line_bytes.min(line.len()));
            matches.push(SearchHit {
                path: path
                    .to_str()
                    .ok_or(EnvironmentError::Unrepresentable)?
                    .to_owned(),
                line: index as u64 + 1,
                text: line[..len].to_owned(),
                truncated: len < line.len(),
            });
        }
        Ok(true)
    };
    if recursive {
        descendants(path, true, cancel, check)?;
    } else {
        check(path.to_path_buf(), root_meta)?;
    }
    Ok(FileResponse::Matches { matches, has_more })
}

#[test]
fn search_excludes_binary_candidates_before_paging_and_bounds_eof_probe() {
    let root = tempfile::tempdir().unwrap();
    super::super::tests::assert_search_boundaries(root.path(), |offset| {
        search(
            root.path(),
            &CancellationToken::new(),
            "needle",
            offset,
            1,
            64,
        )
    });
}

#[cfg(test)]
mod staged_tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;

    #[test]
    fn cancellation_and_unwind_leave_previous_bytes_without_stages() {
        for unwind in [false, true] {
            let directory = tempfile::tempdir().unwrap();
            let target = directory.path().join("file");
            fs::write(&target, b"old").unwrap();
            let metadata = fs::metadata(&target).unwrap();
            let cancel = CancellationToken::new();
            let calls = AtomicUsize::new(0);
            let guarded = || {
                if calls.fetch_add(1, Ordering::Relaxed) == 2 {
                    assert!(!unwind, "unwind after stage has data");
                    cancel.cancel();
                    return false;
                }
                true
            };
            let written = std::panic::catch_unwind(|| {
                write(
                    &target,
                    Some(&metadata),
                    &vec![42; 2 * 64 * 1024],
                    true,
                    &cancel,
                    &guarded,
                )
            });
            assert_eq!(written.is_err(), unwind);
            if let Ok(result) = written {
                assert!(result.is_err());
            }
            assert_eq!(fs::read(&target).unwrap(), b"old");
            assert_eq!(fs::read_dir(directory.path()).unwrap().count(), 1);
        }
    }

    #[cfg(unix)]
    #[test]
    fn stage_cleanup_follows_original_directory_and_replace_keeps_mode() {
        use std::os::unix::fs::PermissionsExt as _;

        let base = tempfile::tempdir().unwrap();
        let parent = base.path().join("start");
        let moved = base.path().join("moved");
        fs::create_dir(&parent).unwrap();
        let stage = StagedFile::create(&parent, false).unwrap();
        fs::rename(&parent, &moved).unwrap();
        fs::create_dir(&parent).unwrap();
        assert!(stage.publish(&parent.join("file"), false).is_err());
        drop(stage);
        assert_eq!(fs::read_dir(&moved).unwrap().count(), 0);
        let target = parent.join("file");
        fs::write(&target, b"old").unwrap();
        fs::set_permissions(&target, fs::Permissions::from_mode(0o640)).unwrap();
        write(
            &target,
            Some(&fs::metadata(&target).unwrap()),
            b"new",
            true,
            &CancellationToken::new(),
            &|| true,
        )
        .unwrap();
        assert_eq!(fs::read(&target).unwrap(), b"new");
        assert_eq!(
            fs::metadata(&target).unwrap().permissions().mode() & 0o777,
            0o640
        );
    }
}
