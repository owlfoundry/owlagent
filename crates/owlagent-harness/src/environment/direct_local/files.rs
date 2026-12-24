use std::{
    fs::{self, File, Metadata, OpenOptions},
    io::{self, Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};

use owlagent_model::CancellationToken;

use super::super::{
    EnvironmentError, FileEntry, FileKind, FileOperation, FileRequest, FileResponse, PathStyle,
    Result, SearchHit, path::AbsolutePath, provider::check_effect,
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
    ) -> Result<FileResponse> {
        let mutates = request.operation.mutates();
        let _mutation = mutates.then(|| self.mutations.lock().expect("local file mutations"));
        check_effect(cancel, authorized)?;
        let expand = matches!(request.operation, FileOperation::Write { .. });
        let (path, meta) = self.checked(&request.path, expand)?;
        let excluded = request
            .excluded
            .iter()
            .map(|p| AbsolutePath::parse(PathStyle::NATIVE, p))
            .collect::<Result<Vec<_>>>()?;
        match request.operation {
            FileOperation::Stat => Ok(FileResponse::Stat(entry(
                &path,
                &meta.expect("checked entry"),
            )?)),
            FileOperation::Read { offset, limit } | FileOperation::Stream { offset, limit } => {
                read(&path, meta.as_ref(), offset, limit)
            }
            FileOperation::List {
                recursive,
                offset,
                limit,
            } => list(&path, &excluded, cancel, recursive, offset, limit),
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
                search(
                    &path, &excluded, cancel, &literal, offset, limit, line_bytes,
                )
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
                self.not_root(&path)?;
                let (destination, present) = self.checked(&destination, true)?;
                if present.is_some() {
                    return Err(EnvironmentError::Conflict);
                }
                if meta.as_ref().is_some_and(Metadata::is_dir) && destination.starts_with(&path) {
                    return Err(EnvironmentError::InvalidPath);
                }
                prepare_tree(&path, &excluded, cancel, recursive, meta.as_ref())?;
                check_effect(cancel, authorized)?;
                fs::rename(path, destination).map_err(|_| EnvironmentError::UnknownEffect)?;
                Ok(FileResponse::Changed {
                    bytes_written: None,
                })
            }
            FileOperation::Remove { recursive } => {
                self.not_root(&path)?;
                let tree = prepare_tree(&path, &excluded, cancel, recursive, meta.as_ref())?;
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

    fn not_root(&self, path: &Path) -> Result<()> {
        if AbsolutePath::parse(
            PathStyle::NATIVE,
            path.to_str().ok_or(EnvironmentError::Unrepresentable)?,
        )? == self.root
        {
            return Err(EnvironmentError::Denied);
        }
        Ok(())
    }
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
    let Some(meta) = meta.filter(|meta| meta.is_file()) else {
        return Err(EnvironmentError::InvalidPath);
    };
    if limit == 0 || limit > MAX_IO {
        return Err(EnvironmentError::Limit);
    }
    if offset > meta.len() {
        return Err(EnvironmentError::InvalidOffset);
    }
    let mut file = File::open(path).map_err(|error| io_error(&error))?;
    file.seek(SeekFrom::Start(offset))
        .map_err(|error| io_error(&error))?;
    let mut data = Vec::new();
    file.take(limit as u64 + 1)
        .read_to_end(&mut data)
        .map_err(|error| io_error(&error))?;
    let has_more = data.len() > limit;
    data.truncate(limit);
    Ok(FileResponse::Bytes {
        next_offset: offset + data.len() as u64,
        data: data.into(),
        has_more,
    })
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
    check_effect(cancel, authorized)?;
    let mut file = OpenOptions::new()
        .write(true)
        .create(overwrite)
        .truncate(overwrite)
        .create_new(!overwrite)
        .open(path)
        .map_err(|error| io_error(&error))?;
    let mut remaining = data;
    while !remaining.is_empty() {
        // Opening already created or truncated the file. Every later failure is partial.
        check_effect(cancel, authorized).map_err(|_| EnvironmentError::PartialWrite)?;
        match file.write(remaining) {
            Ok(0) => return Err(EnvironmentError::PartialWrite),
            Ok(n) => remaining = &remaining[n..],
            Err(error) if error.kind() == io::ErrorKind::Interrupted => (),
            Err(_) => return Err(EnvironmentError::PartialWrite),
        }
    }
    Ok(FileResponse::Changed {
        bytes_written: Some(data.len() as u64),
    })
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
    let mut changed = text.to_owned();
    changed.replace_range(start..start + old.len(), new);
    write(path, meta, changed.as_bytes(), true, cancel, authorized)
}

fn descendants(
    path: &Path,
    excluded: &[AbsolutePath],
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
            let child = entry.path();
            let lexical = AbsolutePath::parse(
                PathStyle::NATIVE,
                child.to_str().ok_or(EnvironmentError::Unrepresentable)?,
            )?;
            if !excluded.iter().any(|root| lexical.suffix(root).is_some()) {
                children.push(child);
            }
        }
        children.sort_unstable();
        stack.extend(children.into_iter().rev().map(|path| (path, depth + 1)));
    }
    Ok(())
}

fn prepare_tree(
    path: &Path,
    excluded: &[AbsolutePath],
    cancel: &CancellationToken,
    recursive: bool,
    meta: Option<&Metadata>,
) -> Result<Vec<(PathBuf, Metadata)>> {
    if !excluded.is_empty() {
        return Err(EnvironmentError::Denied);
    }
    let meta = meta.ok_or(EnvironmentError::NotFound)?;
    let mut tree = vec![(path.to_path_buf(), meta.clone())];
    if meta.is_dir() {
        descendants(path, excluded, recursive, cancel, |path, child| {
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
    excluded: &[AbsolutePath],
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
    descendants(path, excluded, recursive, cancel, |path, meta| {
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
    excluded: &[AbsolutePath],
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
    let mut check = |path: PathBuf, meta: Metadata| -> Result<bool> {
        if is_link(&meta) || !meta.is_file() {
            return Ok(true);
        }
        let FileResponse::Bytes {
            data,
            has_more: false,
            ..
        } = read(&path, Some(&meta), 0, remaining)?
        else {
            return Err(EnvironmentError::Limit);
        };
        remaining -= data.len();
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
    let meta = checked_metadata(path)?;
    if meta.is_dir() {
        descendants(path, excluded, true, cancel, check)?;
    } else {
        check(path.to_path_buf(), meta)?;
    }
    Ok(FileResponse::Matches { matches, has_more })
}
