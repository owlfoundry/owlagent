use std::collections::BTreeMap;

/// An undo journal for the keys touched by one input batch. Large untouched state stays put.
pub(crate) struct Journal<K, V> {
    values: BTreeMap<K, V>,
    undo: BTreeMap<K, Option<V>>,
}

impl<K, V> Default for Journal<K, V> {
    fn default() -> Self {
        Self {
            values: BTreeMap::new(),
            undo: BTreeMap::new(),
        }
    }
}

impl<K: Ord + Clone, V: Clone> Journal<K, V> {
    pub(crate) fn get(&self, key: &K) -> Option<&V> {
        self.values.get(key)
    }
    pub(crate) fn iter(&self) -> impl Iterator<Item = (&K, &V)> {
        self.values.iter()
    }
    fn remember(&mut self, key: &K) {
        self.undo
            .entry(key.clone())
            .or_insert_with(|| self.values.get(key).cloned());
    }
    pub(crate) fn get_mut(&mut self, key: &K) -> Option<&mut V> {
        self.remember(key);
        self.values.get_mut(key)
    }
    pub(crate) fn insert(&mut self, key: K, value: V) {
        self.remember(&key);
        self.values.insert(key, value);
    }
    pub(crate) fn remove(&mut self, key: &K) -> Option<V> {
        self.remember(key);
        self.values.remove(key)
    }
    pub(crate) fn commit(&mut self) {
        self.undo.clear();
    }
    pub(crate) fn rollback(&mut self) {
        for (key, previous) in std::mem::take(&mut self.undo) {
            if let Some(previous) = previous {
                self.values.insert(key, previous);
            } else {
                self.values.remove(&key);
            }
        }
    }
}
