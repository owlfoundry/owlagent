use std::{
    fs::{self, File, Metadata, OpenOptions, TryLockError},
    io::{self, BufReader, BufWriter, Read, Write},
    path::{Component, Path, PathBuf},
};

use bytes::Bytes;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use super::{Payload, Payloads, digest, random_uuid};
use crate::StoreError;

const MANIFEST: &str = "manifest.json";
const OWNER: &str = ".owner";
const PAYLOADS: &str = "payloads";
const TEMP_PREFIX: &str = ".tmp-";
const VERSION: u32 = 1;

pub(super) trait DirectoryIndex: Serialize + DeserializeOwned {
    fn payload_name(name: &str) -> bool;
    fn retains_payload(&self, name: &str) -> bool;

    fn payload_retention(&self) -> impl Fn(&str) -> bool {
        |name| self.retains_payload(name)
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Manifest<I> {
    version: u32,
    index: I,
    index_sha256: String,
}

pub(super) struct Directory {
    namespace: PathBuf,
    payloads: PathBuf,
    owner: File,
    uncertain: bool,
    #[cfg(test)]
    pub(super) fault: Option<Fault>,
    #[cfg(test)]
    pub(super) payload_reads: std::cell::Cell<usize>,
}

#[cfg(test)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Fault {
    BeforePayloadPublish,
    BeforeManifestReplace,
    ExitBeforeManifestReplace,
    AfterManifestReplace,
    Cleanup,
}

#[cfg(test)]
pub(super) const INJECTED_EXIT_CODE: i32 = 91;

impl Directory {
    pub(super) fn open<I: DirectoryIndex>(
        root: &Path,
        kind: &str,
        key: &str,
        initialize: impl FnOnce() -> I,
        validate: impl FnOnce(&I) -> Result<(), StoreError>,
    ) -> Result<(Self, I), StoreError> {
        let path = Self::namespace(root, kind, key)?;
        let mut directory = Self::lock(path, true, false)?;
        let index = directory.load_index(initialize, validate, true)?;
        directory.reap::<I>(&index)?;
        Ok((directory, index))
    }

    pub(super) fn namespace(root: &Path, kind: &str, key: &str) -> Result<PathBuf, StoreError> {
        if root.components().any(|part| match part {
            Component::ParentDir => true,
            // A verbatim Windows path can retain `/` inside a normal component.
            // Check both separators without a Unicode conversion before joining paths.
            Component::Normal(segment) if cfg!(windows) => segment
                .as_encoded_bytes()
                .split(|byte| matches!(byte, b'/' | b'\\'))
                .any(|segment| segment == b".."),
            _ => false,
        }) {
            return Err(StoreError::InvalidRef);
        }
        Ok(std::path::absolute(root)
            .map_err(io_failure)?
            .join(kind)
            .join(digest(key.as_bytes())))
    }

    pub(super) fn remove_unowned(namespace: &Path) -> Result<(), StoreError> {
        if checked_metadata(namespace, Metadata::is_dir)?.is_none() {
            return Ok(());
        }
        // Verify the directory chain and reject a live owner before removing the namespace.
        // The caller excludes new opens until removal completes.
        check_directories(namespace, false)?;
        drop(Self::lock(namespace.to_owned(), true, false)?);
        match fs::remove_dir_all(namespace) {
            Ok(()) => sync_dir(namespace.parent().ok_or(StoreError::InvalidRef)?),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(io_failure(error)),
        }
    }

    pub(super) fn lock(namespace: PathBuf, create: bool, wait: bool) -> Result<Self, StoreError> {
        check_directories(&namespace, create)?;
        let owner_path = namespace.join(OWNER);
        let owner = if create {
            match OpenOptions::new()
                .read(true)
                .write(true)
                .create_new(true)
                .open(&owner_path)
            {
                Ok(file) => file,
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                    open_owner(&owner_path)?
                }
                Err(_) => return Err(StoreError::Io),
            }
        } else {
            open_owner(&owner_path)?
        };
        if wait {
            owner.lock().map_err(io_failure)?;
        } else {
            match owner.try_lock() {
                Ok(()) => (),
                Err(TryLockError::WouldBlock) => return Err(StoreError::Busy),
                Err(_) => return Err(StoreError::Io),
            }
        }
        Ok(Self {
            payloads: namespace.join(PAYLOADS),
            namespace,
            owner,
            uncertain: false,
            #[cfg(test)]
            fault: None,
            #[cfg(test)]
            payload_reads: std::cell::Cell::new(0),
        })
    }

    pub(super) fn reap<I: DirectoryIndex>(&self, index: &I) -> Result<(), StoreError> {
        Self::reap_orphans(&self.namespace, is_temp_file, |_| false)?;
        Self::reap_orphans(
            &self.payloads,
            |id| is_temp_file(id) || I::payload_name(id),
            index.payload_retention(),
        )
    }

    pub(super) fn load_index<I: Serialize + DeserializeOwned>(
        &mut self,
        initialize: impl FnOnce() -> I,
        validate: impl FnOnce(&I) -> Result<(), StoreError>,
        create: bool,
    ) -> Result<I, StoreError> {
        let manifest_path = self.namespace.join(MANIFEST);
        let payload_dir_exists = checked_metadata(&self.payloads, Metadata::is_dir)?.is_some();
        let index = if regular_file(&manifest_path)?.is_some() {
            let file = File::open(&manifest_path).map_err(io_failure)?;
            let manifest: Manifest<I> =
                serde_json::from_reader(BufReader::new(file)).map_err(|_| StoreError::Integrity)?;
            if manifest.version != VERSION
                || index_digest(&manifest.index)? != manifest.index_sha256
            {
                return Err(StoreError::Integrity);
            }
            validate(&manifest.index)?;
            // Reconcile a prior owner that may have stopped immediately after replace.
            sync_published(&self.namespace, &manifest_path)?;
            manifest.index
        } else {
            // The payload directory is created only after the first manifest commits.
            // A missing manifest in an initialized store cannot reset issuance or pins.
            if !create || payload_dir_exists {
                return Err(StoreError::Integrity);
            }
            let index = initialize();
            self.write_index(&index)?;
            index
        };
        if !payload_dir_exists {
            if !create {
                return Err(StoreError::Integrity);
            }
            fs::create_dir(&self.payloads).map_err(io_failure)?;
            sync_dir(&self.namespace)?;
        }
        Ok(index)
    }

    fn reap_orphans(
        path: &Path,
        managed: impl Fn(&str) -> bool,
        retained: impl Fn(&str) -> bool,
    ) -> Result<(), StoreError> {
        for entry in fs::read_dir(path).map_err(io_failure)? {
            let entry = entry.map_err(io_failure)?;
            let file_name = entry.file_name();
            let Some(name) = file_name.to_str() else {
                continue;
            };
            if managed(name) {
                regular_file(&entry.path())?;
                if !retained(name) {
                    let _ = fs::remove_file(entry.path());
                }
            }
        }
        Ok(())
    }

    /// Initialize a log before the first snapshot. An initialized namespace must keep both.
    pub(super) fn open_log(&self, name: &str) -> Result<File, StoreError> {
        let path = self.namespace.join(name);
        let initialized = regular_file(&self.namespace.join(MANIFEST))?.is_some();
        match regular_file(&path)? {
            Some(metadata) if !initialized && metadata.len() != 0 => {
                return Err(StoreError::Integrity);
            }
            Some(_) => (),
            None if initialized => return Err(StoreError::Integrity),
            None => {
                let staged = stage_file(&self.namespace, |_| Ok(()))?;
                rename_staged(&staged, &path)?;
                sync_published(&self.namespace, &path)?;
            }
        }
        // Windows needs write access to truncate this handle after checkpointing.
        OpenOptions::new()
            .read(true)
            .write(true)
            .open(path)
            .map_err(io_failure)
    }

    pub(super) fn mark_uncertain(&mut self) -> StoreError {
        self.uncertain = true;
        StoreError::OutcomeUnknown
    }

    pub(super) fn write_index<I: Serialize>(&mut self, index: &I) -> Result<(), StoreError> {
        let destination = self.namespace.join(MANIFEST);
        regular_file(&destination)?;
        let staged = stage_file(&self.namespace, |file| {
            let mut writer = BufWriter::new(file);
            write!(&mut writer, "{{\"version\":{VERSION},\"index\":").map_err(io_failure)?;
            let index_sha256 = write_index_digest(&mut writer, index)?;
            write!(&mut writer, ",\"index_sha256\":\"{index_sha256}\"}}").map_err(io_failure)?;
            writer.flush().map_err(io_failure)
        })?;
        #[cfg(test)]
        {
            if self.take_fault(Fault::ExitBeforeManifestReplace) {
                // Exit the test subprocess without unwinding the owner or cleaning staging files.
                std::process::exit(INJECTED_EXIT_CODE);
            }
            if self.take_fault(Fault::BeforeManifestReplace) {
                let _ = fs::remove_file(&staged);
                return Err(StoreError::Io);
            }
        }
        rename_staged(&staged, &destination)?;
        #[cfg(test)]
        if self.take_fault(Fault::AfterManifestReplace) {
            return Err(self.mark_uncertain());
        }
        if sync_published(&self.namespace, &destination).is_err() {
            return Err(self.mark_uncertain());
        }
        Ok(())
    }

    fn open_payload(&self, key: &str, len: u64) -> Result<File, StoreError> {
        self.exists(key, len)?;
        let file = File::open(self.payloads.join(key)).map_err(io_failure)?;
        check_len(&file.metadata().map_err(io_failure)?, len)?;
        #[cfg(test)]
        self.payload_reads.set(self.payload_reads.get() + 1);
        Ok(file)
    }

    #[cfg(test)]
    fn take_fault(&mut self, expected: Fault) -> bool {
        if self.fault == Some(expected) {
            self.fault = None;
            true
        } else {
            false
        }
    }
}

impl Drop for Directory {
    fn drop(&mut self) {
        // A forked child can retain the descriptor until exec, so closing our copy is not enough.
        let _ = self.owner.unlock();
    }
}

impl Payloads for Directory {
    fn available(&self) -> Result<(), StoreError> {
        if self.uncertain {
            return Err(StoreError::OutcomeUnknown);
        }
        check_directories(&self.payloads, false)?;
        regular_file(&self.namespace.join(OWNER))?.ok_or(StoreError::Integrity)?;
        regular_file(&self.namespace.join(MANIFEST))?.ok_or(StoreError::Integrity)?;
        Ok(())
    }

    fn exists(&self, key: &str, len: u64) -> Result<(), StoreError> {
        check_len(
            &regular_file(&self.payloads.join(key))?.ok_or(StoreError::Unavailable)?,
            len,
        )
    }

    fn read(&self, key: &str, len: u64, sha256: &str) -> Result<Bytes, StoreError> {
        let file = self.open_payload(key, len)?;
        let mut bytes = Vec::new();
        bytes
            .try_reserve_exact(usize::try_from(len).map_err(|_| StoreError::Io)?)
            .map_err(|_| StoreError::Io)?;
        (&file)
            .take(len)
            .read_to_end(&mut bytes)
            .map_err(io_failure)?;
        check_len(&file.metadata().map_err(io_failure)?, len)?;
        if bytes.len() as u64 != len || digest(&bytes) != sha256 {
            return Err(StoreError::Integrity);
        }
        Ok(Bytes::from(bytes))
    }

    fn verify(&self, key: &str, len: u64, sha256: &str) -> Result<(), StoreError> {
        let file = self.open_payload(key, len)?;
        let mut stream = (&file).take(len);
        let mut hasher = Sha256::new();
        let mut buffer = [0; 8192];
        loop {
            let count = stream.read(&mut buffer).map_err(io_failure)?;
            if count == 0 {
                break;
            }
            hasher.update(&buffer[..count]);
        }
        check_len(&file.metadata().map_err(io_failure)?, len)?;
        if stream.limit() != 0 || hex::encode(hasher.finalize()) != sha256 {
            return Err(StoreError::Integrity);
        }
        Ok(())
    }

    fn update<I: Clone + Serialize>(
        &mut self,
        index: &mut I,
        added: Option<(&str, Payload)>,
        removed: &[String],
        apply: impl FnOnce(&mut I),
    ) -> Result<(), StoreError> {
        let mut next = index.clone();
        apply(&mut next);
        self.commit(&next, added, removed)?;
        *index = next;
        Ok(())
    }
}

impl Directory {
    pub(super) fn publish_payload(
        &mut self,
        key: &str,
        payload: &Payload,
        replace_orphan: bool,
    ) -> Result<(), StoreError> {
        let destination = self.payloads.join(key);
        if regular_file(&destination)?.is_some() && !replace_orphan {
            return Err(StoreError::Integrity);
        }
        let staged = stage_file(&self.payloads, |file| {
            file.write_all(&payload.bytes).map_err(io_failure)
        })?;
        #[cfg(test)]
        if self.take_fault(Fault::BeforePayloadPublish) {
            let _ = fs::remove_file(&staged);
            return Err(StoreError::Io);
        }
        rename_staged(&staged, &destination)?;
        let result = sync_published(&self.payloads, &destination)
            .and_then(|()| self.verify(key, payload.len(), &payload.sha256));
        if result.is_err() {
            let _ = fs::remove_file(&destination);
        }
        result
    }

    fn commit<I: Serialize>(
        &mut self,
        index: &I,
        added: Option<(&str, Payload)>,
        removed: &[String],
    ) -> Result<(), StoreError> {
        if let Some((key, payload)) = added {
            self.publish_payload(key, &payload, false)?;
            if let Err(error) = self.write_index(index) {
                // A replaced manifest may already reference the fresh file.
                if error != StoreError::OutcomeUnknown {
                    let _ = fs::remove_file(self.payloads.join(key));
                }
                return Err(error);
            }
        } else {
            self.write_index(index)?;
        }
        #[cfg(test)]
        if self.take_fault(Fault::Cleanup) {
            return Ok(());
        }
        for key in removed {
            let path = self.payloads.join(key);
            if matches!(regular_file(&path), Ok(Some(_))) {
                let _ = fs::remove_file(path);
            }
        }
        Ok(())
    }
}

// Canonical indexes use ordered maps and sets. The checksum catches accidental
// damage to valid JSON as well as parse failures, including changes to pin and
// issuance counters. Directory ownership still supplies the trust boundary.
fn index_digest(index: &impl Serialize) -> Result<String, StoreError> {
    write_index_digest(io::sink(), index)
}

fn write_index_digest(writer: impl Write, index: &impl Serialize) -> Result<String, StoreError> {
    struct DigestWriter<W> {
        writer: W,
        digest: Sha256,
    }

    impl<W: Write> Write for DigestWriter<W> {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            let written = self.writer.write(bytes)?;
            self.digest.update(&bytes[..written]);
            Ok(written)
        }

        fn flush(&mut self) -> io::Result<()> {
            self.writer.flush()
        }
    }

    let mut writer = DigestWriter {
        writer,
        digest: Sha256::new(),
    };
    serde_json::to_writer(&mut writer, index).map_err(|error| {
        if error.is_io() {
            StoreError::Io
        } else {
            StoreError::Integrity
        }
    })?;
    Ok(hex::encode(writer.digest.finalize()))
}

fn check_directories(path: &Path, create: bool) -> Result<(), StoreError> {
    let mut prefix = PathBuf::new();
    for component in path.components() {
        match component {
            Component::Prefix(_) | Component::RootDir => prefix.push(component.as_os_str()),
            Component::Normal(name) => {
                let parent = prefix.clone();
                prefix.push(name);
                if checked_metadata(&prefix, Metadata::is_dir)?.is_none() {
                    if !create {
                        return Err(StoreError::Integrity);
                    }
                    match fs::create_dir(&prefix) {
                        Ok(()) => sync_dir(&parent)?,
                        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                            checked_metadata(&prefix, Metadata::is_dir)?.ok_or(StoreError::Io)?;
                        }
                        Err(_) => return Err(StoreError::Io),
                    }
                }
            }
            Component::CurDir | Component::ParentDir => return Err(StoreError::InvalidRef),
        }
    }
    Ok(())
}

fn open_owner(path: &Path) -> Result<File, StoreError> {
    regular_file(path)?.ok_or(StoreError::Integrity)?;
    OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .map_err(io_failure)
}

fn regular_file(path: &Path) -> Result<Option<Metadata>, StoreError> {
    checked_metadata(path, Metadata::is_file)
}

fn checked_metadata(
    path: &Path,
    check: impl FnOnce(&Metadata) -> bool,
) -> Result<Option<Metadata>, StoreError> {
    match fs::symlink_metadata(path) {
        Ok(meta) if check(&meta) && !is_link(&meta) => Ok(Some(meta)),
        Ok(_) => Err(StoreError::Integrity),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(_) => Err(StoreError::Io),
    }
}

fn is_link(metadata: &Metadata) -> bool {
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x400;
        if metadata.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
            return true;
        }
    }
    metadata.is_symlink()
}

fn is_temp_file(name: &str) -> bool {
    name.strip_prefix(TEMP_PREFIX).is_some_and(random_uuid)
}

fn stage_file(
    directory: &Path,
    write: impl FnOnce(&mut File) -> Result<(), StoreError>,
) -> Result<PathBuf, StoreError> {
    let path = directory.join(format!("{TEMP_PREFIX}{}", Uuid::new_v4().simple()));
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&path)
        .map_err(io_failure)?;
    let result = write(&mut file).and_then(|()| file.sync_all().map_err(io_failure));
    drop(file);
    if result.is_err() {
        let _ = fs::remove_file(&path);
    }
    result.map(|()| path)
}

fn rename_staged(source: &Path, destination: &Path) -> Result<(), StoreError> {
    // Staging and read handles are closed before atomic replacement, including on Windows.
    fs::rename(source, destination).map_err(|_| {
        let _ = fs::remove_file(source);
        StoreError::Io
    })
}

fn check_len(metadata: &Metadata, len: u64) -> Result<(), StoreError> {
    if !metadata.is_file() || is_link(metadata) || metadata.len() != len {
        return Err(StoreError::Integrity);
    }
    Ok(())
}

#[cfg(unix)]
fn sync_dir(directory: &Path) -> Result<(), StoreError> {
    File::open(directory)
        .and_then(|file| file.sync_all())
        .map_err(io_failure)
}

#[cfg(not(unix))]
#[allow(
    clippy::unnecessary_wraps,
    reason = "keep the same commit flow across platforms"
)]
fn sync_dir(_: &Path) -> Result<(), StoreError> {
    // Use the staged file's sync and native replacement on platforms without directory sync here.
    Ok(())
}

#[cfg(windows)]
fn sync_published(_: &Path, destination: &Path) -> Result<(), StoreError> {
    // Flush the published file's data and metadata. This is not a guarantee that
    // Windows persists the parent's directory entry across a system power loss.
    OpenOptions::new()
        .write(true)
        .open(destination)
        .and_then(|file| file.sync_all())
        .map_err(io_failure)
}

#[cfg(not(windows))]
fn sync_published(directory: &Path, _: &Path) -> Result<(), StoreError> {
    sync_dir(directory)
}

fn io_failure(_: io::Error) -> StoreError {
    StoreError::Io
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    #[derive(Deserialize, Serialize)]
    struct EmptyIndex;

    impl DirectoryIndex for EmptyIndex {
        fn payload_name(_: &str) -> bool {
            false
        }

        fn retains_payload(&self, _: &str) -> bool {
            false
        }
    }

    #[test]
    fn drop_releases_lease_while_duplicate_is_open() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().canonicalize().unwrap();
        let open = || Directory::open(&path, "state", "scope", || EmptyIndex, |_| Ok(()));
        let (directory, _) = open().unwrap();
        // Model a child retaining the same open file description between fork and exec.
        let duplicate = directory.owner.try_clone().unwrap();
        assert_eq!(open().err(), Some(StoreError::Busy));

        drop(directory);
        let (_reopened, _) = open().unwrap();
        drop(duplicate);
    }
}
