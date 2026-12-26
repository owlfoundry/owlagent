use std::{
    fs::File,
    io::{BufRead, BufReader, Read, Write},
    path::Path,
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};

use serde::{Deserialize, Serialize};
use tokio::time::Instant;

use super::{
    HttpPriceSource, PriceSourceKind, PricingSnapshot, RefreshError, State,
    http::{MAX_BODY, Validator},
};
use crate::{VersionedOverlay, from_json};

const MAX_HEADER: u64 = 64 * 1024;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Header<'a> {
    version: u8,
    source: std::borrow::Cow<'a, str>,
    etag: Option<Vec<u8>>,
    checked_at: SystemTime,
    sha256: std::borrow::Cow<'a, str>,
}

pub(super) fn load(
    path: &Path,
    source: &HttpPriceSource,
    overlay: Arc<VersionedOverlay>,
) -> Result<State, RefreshError> {
    let file = File::open(path).map_err(RefreshError::disk)?;
    let mut reader = BufReader::new(file);
    let mut header = Vec::new();
    reader
        .by_ref()
        .take(MAX_HEADER)
        .read_until(b'\n', &mut header)
        .map_err(RefreshError::disk)?;
    if header.pop() != Some(b'\n') {
        return Err(RefreshError::InvalidDiskCache);
    }
    let header: Header<'_> =
        serde_json::from_slice(&header).map_err(|_| RefreshError::InvalidDiskCache)?;
    if header.version != 1 || header.source != source.identity() || header.checked_at < UNIX_EPOCH {
        return Err(RefreshError::InvalidDiskCache);
    }
    let mut body = Vec::new();
    reader
        .take(MAX_BODY as u64 + 1)
        .read_to_end(&mut body)
        .map_err(RefreshError::disk)?;
    if body.len() > MAX_BODY {
        return Err(RefreshError::TooLarge);
    }
    let loaded = from_json(&body)?;
    if *loaded.source_revision != header.sha256 {
        return Err(RefreshError::InvalidDiskCache);
    }
    let validator = header
        .etag
        .as_deref()
        .map(|etag| source.restore_validator(etag))
        .transpose()?;
    let checked_at = header
        .checked_at
        .elapsed()
        .ok()
        .and_then(|age| Instant::now().checked_sub(age));
    Ok(State {
        snapshot: PricingSnapshot::new(loaded.replace_overlay(overlay), PriceSourceKind::Disk),
        validator,
        disk_body: Some(body.into()),
        checked_at,
        retry_after: None,
        attempt: 0,
        last_error: None,
    })
}

pub(super) fn save(
    path: &Path,
    source: &HttpPriceSource,
    body: &[u8],
    revision: &str,
    validator: Option<&Validator>,
    checked_at: SystemTime,
) -> Result<(), RefreshError> {
    let header = Header {
        version: 1,
        source: source.identity().into(),
        etag: validator.map(|tag| tag.bytes().to_vec()),
        checked_at,
        sha256: revision.into(),
    };
    let header = serde_json::to_vec(&header).map_err(|_| RefreshError::InvalidDiskCache)?;
    if header.len() as u64 >= MAX_HEADER {
        return Err(RefreshError::InvalidDiskCache);
    }
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let mut temporary = tempfile::NamedTempFile::new_in(parent).map_err(RefreshError::disk)?;
    temporary
        .write_all(&header)
        .and_then(|()| temporary.write_all(b"\n"))
        .and_then(|()| temporary.write_all(body))
        .map_err(RefreshError::disk)?;
    temporary.as_file().sync_all().map_err(RefreshError::disk)?;
    temporary
        .persist(path)
        .map_err(|error| RefreshError::disk(error.error))?;
    Ok(())
}
