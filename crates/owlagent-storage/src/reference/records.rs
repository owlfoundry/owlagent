use std::{
    collections::{BTreeMap, BTreeSet},
    ops::Bound,
    sync::Mutex,
};

use crate::{
    StoreError, StoreFuture,
    memory::{
        MemoryEgress,
        record::{
            MAX_RECORD_PAGE_LIMIT, MAX_RECORD_SEARCH_LIMIT, MemoryRecord, RecordMemoryStore,
            RecordPage, RecordSupport, validate_record_text,
        },
    },
};

const SEARCH_BATCH: usize = 16;

/// An independent in-memory record namespace, with stable ID ordering.
pub struct InMemoryRecordStore {
    identity: String,
    records: Mutex<BTreeMap<String, String>>,
}

impl Default for InMemoryRecordStore {
    fn default() -> Self {
        Self {
            identity: uuid::Uuid::new_v4().simple().to_string(),
            records: Mutex::default(),
        }
    }
}

fn terms(text: &str) -> BTreeSet<String> {
    let text = text.to_lowercase();
    text.split(|c: char| !c.is_alphanumeric())
        .filter(|word| !word.is_empty())
        .flat_map(|word| {
            let chars = word.chars().collect::<Vec<_>>();
            std::iter::once(format!("w:{word}"))
                .chain(chars.windows(2).map(|pair| pair.iter().collect::<String>()))
                .collect::<Vec<_>>()
        })
        .collect()
}

impl RecordMemoryStore for InMemoryRecordStore {
    fn egress(&self) -> MemoryEgress {
        MemoryEgress::LocalOnly
    }

    fn support(&self) -> RecordSupport {
        RecordSupport {
            update: true,
            delete: true,
        }
    }

    fn search<'a>(&'a self, query: &'a str, limit: usize) -> StoreFuture<'a, Vec<MemoryRecord>> {
        Box::pin(async move {
            if query.trim().is_empty() || !(1..=MAX_RECORD_SEARCH_LIMIT).contains(&limit) {
                return Err(StoreError::InvalidLimit);
            }
            let query = terms(query);
            let mut after: Option<String> = None;
            let mut best = Vec::new();
            loop {
                let more = {
                    let records = self.records.lock().map_err(|_| StoreError::Io)?;
                    let start = after.as_deref().map_or(Bound::Unbounded, Bound::Excluded);
                    let mut iter = records.range::<str, _>((start, Bound::Unbounded));
                    for (id, text) in iter.by_ref().take(SEARCH_BATCH) {
                        after = Some(id.clone());
                        let terms = terms(text);
                        let shared = terms.intersection(&query).count();
                        if shared != 0 {
                            let record = MemoryRecord {
                                id: id.clone(),
                                text: text.clone(),
                            };
                            best.push((record, shared, terms.len() + query.len() - shared));
                        }
                    }
                    iter.next().is_some()
                };
                best.sort_unstable_by(|a, b| {
                    (b.1 * a.2)
                        .cmp(&(a.1 * b.2))
                        .then_with(|| a.0.id.cmp(&b.0.id))
                });
                best.truncate(limit);
                if !more {
                    break;
                }
                // Do not hold the store lock across a deadline/cancellation checkpoint.
                tokio::task::yield_now().await;
            }
            Ok(best.into_iter().map(|(record, _, _)| record).collect())
        })
    }

    fn list<'a>(&'a self, cursor: Option<&'a str>, limit: usize) -> StoreFuture<'a, RecordPage> {
        Box::pin(async move {
            if !(1..=MAX_RECORD_PAGE_LIMIT).contains(&limit) {
                return Err(StoreError::InvalidLimit);
            }
            let start = if let Some(cursor) = cursor {
                let (scope, id) = cursor.split_once(':').ok_or(StoreError::InvalidRef)?;
                if scope != self.identity || !super::random_uuid(id) {
                    return Err(StoreError::InvalidRef);
                }
                Bound::Excluded(id)
            } else {
                Bound::Unbounded
            };
            let records = self.records.lock().map_err(|_| StoreError::Io)?;
            let mut iter = records.range::<str, _>((start, Bound::Unbounded));
            let records: Vec<_> = iter
                .by_ref()
                .take(limit)
                .map(|(id, text)| MemoryRecord {
                    id: id.clone(),
                    text: text.clone(),
                })
                .collect();
            let next = if iter.next().is_some() {
                records
                    .last()
                    .map(|record| format!("{}:{}", self.identity, record.id))
            } else {
                None
            };
            Ok(RecordPage { records, next })
        })
    }

    fn add<'a>(&'a self, text: &'a str) -> StoreFuture<'a, MemoryRecord> {
        Box::pin(async move {
            validate_record_text(text)?;
            let mut records = self.records.lock().map_err(|_| StoreError::Io)?;
            let id = loop {
                let id = uuid::Uuid::new_v4().simple().to_string();
                if let std::collections::btree_map::Entry::Vacant(entry) = records.entry(id.clone())
                {
                    entry.insert(text.to_owned());
                    break id;
                }
            };
            Ok(MemoryRecord {
                id,
                text: text.to_owned(),
            })
        })
    }

    fn update<'a>(&'a self, id: &'a str, text: &'a str) -> StoreFuture<'a, MemoryRecord> {
        Box::pin(async move {
            validate_record_text(text)?;
            let mut records = self.records.lock().map_err(|_| StoreError::Io)?;
            text.clone_into(records.get_mut(id).ok_or(StoreError::Unavailable)?);
            Ok(MemoryRecord {
                id: id.to_owned(),
                text: text.to_owned(),
            })
        })
    }

    fn delete<'a>(&'a self, id: &'a str) -> StoreFuture<'a, ()> {
        Box::pin(async move {
            self.records
                .lock()
                .map_err(|_| StoreError::Io)?
                .remove(id)
                .map(|_| ())
                .ok_or(StoreError::Unavailable)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn multi_batch_search_yields_and_retains_the_stable_top_results() {
        let store = InMemoryRecordStore::default();
        let mut ids = Vec::new();
        for _ in 0..=SEARCH_BATCH {
            ids.push(store.add("related topic").await.unwrap().id);
        }
        ids.sort_unstable();
        let mut search = store.search("related topic", 2);
        std::future::poll_fn(|cx| {
            assert!(search.as_mut().poll(cx).is_pending());
            // The yielding search no longer owns the store lock.
            assert!(store.records.try_lock().is_ok());
            std::task::Poll::Ready(())
        })
        .await;
        let records = search.await.unwrap();
        assert_eq!(
            records
                .iter()
                .map(|record| record.id.as_str())
                .collect::<Vec<_>>(),
            ids[..2]
        );
    }
}
