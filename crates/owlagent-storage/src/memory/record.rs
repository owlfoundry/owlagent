//! Scoped record collections with optional scoped update and delete operations.

use serde::Serialize;

use super::MemoryEgress;
use crate::{StoreError, StoreFuture};

#[derive(Clone, Eq, PartialEq, Serialize)]
pub struct MemoryRecord {
    pub id: String,
    pub text: String,
}

pub struct RecordPage {
    pub records: Vec<MemoryRecord>,
    pub next: Option<String>,
}

pub struct RecordSupport {
    pub update: bool,
    pub delete: bool,
}

pub const MAX_RECORD_SEARCH_LIMIT: usize = 20;
pub const MAX_RECORD_PAGE_LIMIT: usize = 100;
pub const MAX_RECORD_CHARS: usize = 8000;

/// # Errors
/// Returns `InvalidLimit` for blank text or more than 8,000 characters.
pub fn validate_record_text(text: &str) -> Result<(), StoreError> {
    if text.trim().is_empty() || text.chars().take(MAX_RECORD_CHARS + 1).count() > MAX_RECORD_CHARS
    {
        return Err(StoreError::InvalidLimit);
    }
    Ok(())
}

/// All methods use the instance's fixed scope. A successful write confirms the accepted
/// effect. An indeterminate effect is `StoreError::OutcomeUnknown`, never a retryable error.
pub trait RecordMemoryStore: Send + Sync {
    fn egress(&self) -> MemoryEgress;

    fn support(&self) -> RecordSupport;

    fn search<'a>(&'a self, query: &'a str, limit: usize) -> StoreFuture<'a, Vec<MemoryRecord>>;

    fn list<'a>(&'a self, cursor: Option<&'a str>, limit: usize) -> StoreFuture<'a, RecordPage>;

    fn add<'a>(&'a self, text: &'a str) -> StoreFuture<'a, MemoryRecord>;

    fn update<'a>(&'a self, _id: &'a str, _text: &'a str) -> StoreFuture<'a, MemoryRecord> {
        Box::pin(async { Err(StoreError::Denied) })
    }

    fn delete<'a>(&'a self, _id: &'a str) -> StoreFuture<'a, ()> {
        Box::pin(async { Err(StoreError::Denied) })
    }
}
