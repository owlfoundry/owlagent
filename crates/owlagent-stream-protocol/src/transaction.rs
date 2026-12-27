use std::{collections::BTreeMap, sync::Arc};

use serde::ser::SerializeSeq;

const PAGE_SIZE: usize = 64;

/// An undo journal for the keys touched by one input batch. Clones share unchanged index pages.
#[derive(Clone, Debug)]
pub(crate) struct Journal<K: Ord + Clone, V: Clone> {
    values: Vec<Arc<BTreeMap<K, V>>>,
    undo: BTreeMap<K, Option<V>>,
}

impl<K: Ord + Clone, V: Clone + PartialEq> PartialEq for Journal<K, V> {
    fn eq(&self, other: &Self) -> bool {
        self.iter().eq(other.iter()) && self.undo == other.undo
    }
}

impl<K: Ord + Clone, V: Clone + Eq> Eq for Journal<K, V> {}

impl<K: Ord + Clone, V: Clone> Default for Journal<K, V> {
    fn default() -> Self {
        Self {
            values: Vec::new(),
            undo: BTreeMap::new(),
        }
    }
}

impl<K: Ord + Clone, V: Clone> Journal<K, V> {
    // Pages are nonempty, in key order, and have disjoint key ranges.
    fn page_for(&self, key: &K) -> usize {
        self.values
            .partition_point(|page| page.last_key_value().expect("nonempty page").0 < key)
            .min(self.values.len().saturating_sub(1))
    }

    pub(crate) fn get(&self, key: &K) -> Option<&V> {
        self.values.get(self.page_for(key))?.get(key)
    }

    pub(crate) fn iter(&self) -> impl Iterator<Item = (&K, &V)> {
        self.values.iter().flat_map(|page| page.iter())
    }

    fn remember(&mut self, key: &K) {
        if !self.undo.contains_key(key) {
            let original = self.get(key).cloned();
            self.undo.insert(key.clone(), original);
        }
    }

    pub(crate) fn get_mut(&mut self, key: &K) -> Option<&mut V> {
        self.get(key)?;
        self.remember(key);
        let index = self.page_for(key);
        Arc::make_mut(&mut self.values[index]).get_mut(key)
    }

    pub(crate) fn insert(&mut self, key: K, value: V) -> Option<V> {
        self.remember(&key);
        self.put(key, value)
    }

    fn put(&mut self, key: K, value: V) -> Option<V> {
        let index = self.page_for(&key);
        if self.values.is_empty() {
            self.values.push(Arc::new(BTreeMap::new()));
        }
        let page = Arc::make_mut(&mut self.values[index]);
        let previous = page.insert(key, value);
        if page.len() > PAGE_SIZE {
            let split = page.keys().nth(PAGE_SIZE / 2).expect("full page").clone();
            let next = page.split_off(&split);
            self.values.insert(index + 1, Arc::new(next));
        }
        previous
    }

    pub(crate) fn remove(&mut self, key: &K) -> Option<V> {
        self.get(key)?;
        self.remember(key);
        self.delete(key)
    }

    fn delete(&mut self, key: &K) -> Option<V> {
        let index = self.page_for(key);
        let page = Arc::make_mut(self.values.get_mut(index)?);
        let previous = page.remove(key);
        if page.is_empty() {
            self.values.remove(index);
        }
        previous
    }

    pub(crate) fn commit(&mut self) {
        self.undo.clear();
    }

    pub(crate) fn rollback(&mut self) {
        for (key, previous) in std::mem::take(&mut self.undo) {
            if let Some(previous) = previous {
                self.put(key, previous);
            } else {
                self.delete(&key);
            }
        }
    }
}

// The wire representation is the ordered entries, independent of how they were paged.
impl<K: Ord + Clone + serde::Serialize, V: Clone + serde::Serialize> serde::Serialize
    for Journal<K, V>
{
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut sequence =
            serializer.serialize_seq(Some(self.values.iter().map(|page| page.len()).sum()))?;
        for entry in self.iter() {
            sequence.serialize_element(&entry)?;
        }
        sequence.end()
    }
}

impl<'de, K, V> serde::Deserialize<'de> for Journal<K, V>
where
    K: Ord + Clone + serde::Deserialize<'de>,
    V: Clone + serde::Deserialize<'de>,
{
    fn deserialize<D: serde::Deserializer<'de>>(reader: D) -> Result<Self, D::Error> {
        let entries = Vec::<(K, V)>::deserialize(reader)?;
        let mut result = Self::default();
        for (key, value) in entries {
            if result.put(key, value).is_some() {
                return Err(serde::de::Error::custom("duplicate journal key"));
            }
        }
        Ok(result)
    }
}

/// Growing message order. Like the journal, its wire representation hides page boundaries.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) struct MessageOrder {
    pages: Vec<Arc<Vec<String>>>,
    len: usize,
}

impl MessageOrder {
    pub(crate) const fn len(&self) -> usize {
        self.len
    }

    pub(crate) fn iter(&self) -> impl Iterator<Item = &String> {
        self.pages.iter().flat_map(|page| page.iter())
    }

    pub(crate) fn push(&mut self, id: String) {
        if self.len.is_multiple_of(PAGE_SIZE) {
            self.pages.push(Arc::new(Vec::new()));
        }
        Arc::make_mut(self.pages.last_mut().expect("append page")).push(id);
        self.len += 1;
    }

    pub(crate) fn retain(&mut self, keep: impl Fn(&String) -> bool) {
        let mut next = Self::default();
        for id in self.iter().filter(|id| keep(id)) {
            next.push(id.clone());
        }
        *self = next;
    }

    pub(crate) fn truncate(&mut self, len: usize) {
        if len >= self.len {
            return;
        }
        self.pages.truncate(len.div_ceil(PAGE_SIZE));
        if !len.is_multiple_of(PAGE_SIZE) {
            Arc::make_mut(self.pages.last_mut().expect("remaining page")).truncate(len % PAGE_SIZE);
        }
        self.len = len;
    }
}

impl serde::Serialize for MessageOrder {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut sequence = serializer.serialize_seq(Some(self.len))?;
        for id in self.iter() {
            sequence.serialize_element(id)?;
        }
        sequence.end()
    }
}

impl<'de> serde::Deserialize<'de> for MessageOrder {
    fn deserialize<D: serde::Deserializer<'de>>(reader: D) -> Result<Self, D::Error> {
        let mut order = Self::default();
        for id in Vec::<String>::deserialize(reader)? {
            order.push(id);
        }
        Ok(order)
    }
}
