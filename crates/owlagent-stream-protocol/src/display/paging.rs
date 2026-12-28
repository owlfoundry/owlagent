use std::{fmt::Write as _, sync::Arc};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::{
    CONTINUATION_VERSION, ContentBinding, DisplayContinuation, DisplayError, DisplayFold,
    DisplayIdentity, DisplaySnapshot, Item, ItemChange, ItemKind, ItemPatch, ItemStatus, ItemValue,
    ResumeExpected, snapshot::references,
};

/// Number of items in each complete sealed page.
pub const DISPLAY_PAGE_ITEMS: usize = 64;

/// One immutable, zero-based page of the contiguous sealed prefix. Ordinals are one-based.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SealedDisplayPage {
    pub page_index: usize,
    pub first_ordinal: u64,
    pub last_ordinal: u64,
    pub digest_sha256: String,
    pub items: Vec<Item>,
    pub content_bindings: Vec<ContentBinding>,
}

impl SealedDisplayPage {
    fn new(page_index: usize, items: Vec<Item>) -> Self {
        let mut page = Self {
            page_index,
            first_ordinal: items[0].ordinal,
            last_ordinal: items[DISPLAY_PAGE_ITEMS - 1].ordinal,
            digest_sha256: String::new(),
            content_bindings: references(&items),
            items,
        };
        page.digest_sha256 = page.digest();
        page
    }

    /// Check a page independently of the Host's journal and the rest of its snapshot.
    ///
    /// # Errors
    /// Rejects invalid ordinal ranges, digests or content manifests.
    pub fn verify(&self) -> Result<(), DisplayError> {
        let end = self
            .page_index
            .checked_add(1)
            .and_then(|n| n.checked_mul(DISPLAY_PAGE_ITEMS))
            .ok_or(DisplayError::Cut("invalid sealed display page"))? as u64;
        let first = end - DISPLAY_PAGE_ITEMS as u64 + 1;
        if self.first_ordinal != first
            || self.last_ordinal != end
            || self.items.len() != DISPLAY_PAGE_ITEMS
            || self
                .items
                .iter()
                .zip(first..=end)
                .any(|(item, ordinal)| item.ordinal != ordinal)
            || self.digest_sha256 != self.digest()
        {
            return Err(DisplayError::Cut("invalid sealed display page"));
        }
        if references(&self.items) != self.content_bindings {
            return Err(DisplayError::Content(
                "sealed page reference manifest disagrees",
            ));
        }
        Ok(())
    }

    fn digest(&self) -> String {
        let payload = (
            self.page_index,
            self.first_ordinal,
            self.last_ordinal,
            &self.items,
            &self.content_bindings,
        );
        let mut hash = DigestWriter(Sha256::new());
        serde_json::to_writer(&mut hash, &payload).expect("display page has a JSON representation");
        let mut digest = String::with_capacity(64);
        for byte in hash.0.finalize() {
            write!(&mut digest, "{byte:02x}").expect("writing to String cannot fail");
        }
        digest
    }
}

struct DigestWriter(Sha256);

impl std::io::Write for DigestWriter {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.update(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// A detached cut with shared sealed pages and a mutable-suffix copy at one watermark.
/// The page and tail manifests replace the flat `continuation.content_refs` manifest.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PagedDisplaySnapshot {
    pub version: u32,
    pub identity: DisplayIdentity,
    pub watermark: Option<u64>,
    pub sealed_pages: Vec<Arc<SealedDisplayPage>>,
    pub active_tail: Vec<Item>,
    pub tail_bindings: Vec<ContentBinding>,
    pub continuation: DisplayContinuation,
}

impl PagedDisplaySnapshot {
    /// Flatten a cut for a consumer that needs the full item list and reference manifest.
    /// Use `DisplayFold::from_paged_snapshot` to validate a received paged cut before resuming it.
    #[must_use]
    pub fn into_snapshot(self) -> DisplaySnapshot {
        self.split().0
    }

    fn split(self) -> (DisplaySnapshot, Vec<Arc<SealedDisplayPage>>) {
        let mut continuation = self.continuation;
        let mut items = Vec::with_capacity(
            self.sealed_pages.len() * DISPLAY_PAGE_ITEMS + self.active_tail.len(),
        );
        let mut bindings = Vec::new();
        for page in &self.sealed_pages {
            items.extend_from_slice(&page.items);
            bindings.extend_from_slice(&page.content_bindings);
        }
        items.extend(self.active_tail);
        bindings.extend(self.tail_bindings);
        continuation.content_refs = bindings;
        (
            DisplaySnapshot {
                items,
                continuation,
            },
            self.sealed_pages,
        )
    }
}

impl DisplayFold {
    /// Export at the current watermark without copying or rescanning cached page payloads.
    #[must_use]
    pub fn export_paged_snapshot(&mut self) -> PagedDisplaySnapshot {
        let mut start = self.sealed_pages.len() * DISPLAY_PAGE_ITEMS;
        while let Some(items) = self.items().get(start..start + DISPLAY_PAGE_ITEMS) {
            if !items.iter().all(|item| self.sealable(item)) {
                break;
            }
            self.sealed_pages.push(Arc::new(SealedDisplayPage::new(
                self.sealed_pages.len(),
                items.to_vec(),
            )));
            start += DISPLAY_PAGE_ITEMS;
        }
        let active_tail = self.items()[start..].to_vec();
        PagedDisplaySnapshot {
            version: CONTINUATION_VERSION,
            identity: self.identity.clone(),
            watermark: self.watermark,
            sealed_pages: self.sealed_pages.clone(),
            tail_bindings: references(&active_tail),
            active_tail,
            continuation: self.continuation(Vec::new()),
        }
    }

    /// Validate a paged cut, then construct a fold at its watermark. The Host still verifies
    /// the journal and checks each retained reference under the current audience and policy.
    ///
    /// # Errors
    /// Rejects invalid pages, manifests, or continuations, and unavailable required content.
    pub fn from_paged_snapshot(
        snapshot: PagedDisplaySnapshot,
        expected: ResumeExpected<'_>,
    ) -> Result<Self, DisplayError> {
        if snapshot.version != CONTINUATION_VERSION
            || snapshot.version != snapshot.continuation.version
            || &snapshot.identity != expected.identity
            || snapshot.identity != snapshot.continuation.identity
            || snapshot.watermark != expected.watermark
            || snapshot.watermark != snapshot.continuation.watermark
            || !snapshot.continuation.content_refs.is_empty()
        {
            return Err(DisplayError::Cut("inconsistent paged snapshot envelope"));
        }
        for (index, page) in snapshot.sealed_pages.iter().enumerate() {
            if page.page_index != index {
                return Err(DisplayError::Cut("invalid sealed display page order"));
            }
            page.verify()?;
        }
        if references(&snapshot.active_tail) != snapshot.tail_bindings {
            return Err(DisplayError::Content(
                "active tail reference manifest disagrees",
            ));
        }
        let (flat, pages) = snapshot.split();
        let mut fold = Self::from_snapshot(flat, expected)?;
        let mut reuse = true;
        let (blocks, _) = fold.items.items().as_chunks::<DISPLAY_PAGE_ITEMS>();
        for (page, items) in pages.into_iter().zip(blocks) {
            if !items.iter().all(|item| fold.sealable(item)) {
                return Err(DisplayError::Cut("sealed page contains a revisable item"));
            }
            // Restore can mark optional references unavailable under current Host retention.
            // From that page onward regenerate the cached payloads and manifests on export.
            reuse &= page.items.as_slice() == items;
            if reuse {
                fold.sealed_pages.push(page);
            }
        }
        Ok(fold)
    }

    fn sealable(&self, item: &Item) -> bool {
        item.status != ItemStatus::InProgress
            && !self
                .active
                .get(&item.owner)
                .and_then(|owner| owner.get(&item.request))
                .is_some_and(|request| request.contains(&item.ordinal))
            && self.tails.get(&(item.owner.clone(), item.request.clone())) != Some(&item.id)
            && (item.id.kind != ItemKind::ToolCall
                || (matches!(item.status, ItemStatus::Completed | ItemStatus::Failed)
                    && item.data.get("args_complete") == Some(&ItemValue::Json(true.into()))
                    && self.grammar.tool_reply(&item.id.id).is_some()))
    }

    pub(super) fn invalidate_pages(&mut self, patch: &ItemPatch) {
        if self.sealed_pages.is_empty() {
            return;
        }
        let first_changed = patch
            .changes
            .iter()
            .filter_map(|change| {
                let ItemChange::Update { id, .. } = change else {
                    return None;
                };
                // An item created and updated in this patch is not in a sealed page.
                self.items.get(id).map(|item| item.ordinal)
            })
            .min();
        if let Some(ordinal) = first_changed {
            let index = usize::try_from(ordinal - 1).expect("ordinal indexed by usize");
            self.sealed_pages.truncate(index / DISPLAY_PAGE_ITEMS);
        }
    }
}
