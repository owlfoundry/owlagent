use bytes::Bytes;
use serde::{Deserialize, Serialize};

use super::{EnvironmentError, Result};

pub(super) fn page_limit(limit: usize) -> Result<usize> {
    if !(1..=256).contains(&limit) {
        return Err(EnvironmentError::Limit);
    }
    Ok(limit)
}

/// A file address in an authorized Environment view.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct EnvironmentFileRef {
    pub alias: String,
    pub path: String,
}

/// Native operands within one provider execution scope.
#[derive(Clone, Debug)]
pub struct FileRequest {
    pub path: String,
    pub operation: FileOperation,
}

#[derive(Clone, Debug)]
pub enum FileOperation {
    Stat,
    Read {
        offset: u64,
        limit: usize,
    },
    Stream {
        offset: u64,
        limit: usize,
    },
    List {
        recursive: bool,
        offset: usize,
        limit: usize,
    },
    Search {
        literal: String,
        regex: bool,
        offset: usize,
        limit: usize,
        line_bytes: usize,
    },
    Write {
        bytes: Bytes,
        overwrite: bool,
    },
    Patch {
        old: String,
        new: String,
    },
    Move {
        destination: String,
        recursive: bool,
    },
    Remove {
        recursive: bool,
    },
}

impl FileOperation {
    pub(super) fn mutates(&self) -> bool {
        matches!(
            self,
            Self::Write { .. } | Self::Patch { .. } | Self::Move { .. } | Self::Remove { .. }
        )
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum FileKind {
    File,
    Directory,
    Other,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct FileEntry {
    pub path: String,
    pub kind: FileKind,
    pub size: u64,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct SearchHit {
    pub path: String,
    pub line: u64,
    pub text: String,
    pub truncated: bool,
}

#[derive(Debug)]
pub enum FileResponse {
    Stat(FileEntry),
    Bytes {
        data: Bytes,
        next_offset: u64,
        has_more: bool,
    },
    Entries {
        entries: Vec<FileEntry>,
        has_more: bool,
    },
    Matches {
        matches: Vec<SearchHit>,
        has_more: bool,
    },
    Changed {
        bytes_written: Option<u64>,
    },
    Unchanged,
}

/// Bounded metadata about an applied change. It contains no file content.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct AppliedFileChange {
    pub action: FileChangeAction,
    pub alias: String,
    pub path: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub destination_alias: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub destination: Option<String>,
    pub bytes_written: Option<u64>,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum FileChangeAction {
    Write,
    Patch,
    Move,
    Copy,
    Remove,
}
