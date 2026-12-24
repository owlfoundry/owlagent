use bytes::Bytes;
use serde::{Deserialize, Serialize};

/// Native, already scoped operands. Providers must prune `excluded` before descending.
#[derive(Clone, Debug)]
pub struct FileRequest {
    pub path: String,
    pub excluded: Vec<String>,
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

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum FileKind {
    File,
    Directory,
    Other,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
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
}
