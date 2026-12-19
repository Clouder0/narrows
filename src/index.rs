//! All lookups, including exact reads for COPY, are tenant-scoped.
//! Use ordered indexes with one node per live key (no lazy eviction log
//! growing with request count). Sequence breaks checkpoint ties by recency.
use crate::dedup::{Name, Points};
use std::{
    collections::{BTreeMap, BTreeSet},
    time::{SystemTime, UNIX_EPOCH},
};

type Key = (i64, Name);
pub type Volume = [u8; 16];

pub fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

pub struct Entry<T> {
    pub points: Points,
    pub value: T,
    pub used: u64,
    pub order: u64,
    cost: usize,
}

pub struct Index<T> {
    pub entries: BTreeMap<Key, Entry<T>>,
    by_age: BTreeSet<(u64, u64, Key)>,
    prefixes: BTreeMap<(i64, u64, u64), Name>,
    next: u64,
    charged: usize,
    limit: usize,
}

impl<T: Clone> Index<T> {
    pub fn new(limit: usize) -> Self {
        Self {
            entries: BTreeMap::new(),
            by_age: BTreeSet::new(),
            prefixes: BTreeMap::new(),
            next: 0,
            charged: 0,
            limit,
        }
    }

    pub fn expire(&mut self, time: u64) {
        while let Some(&(used, _, key)) = self.by_age.first() {
            if time.saturating_sub(used) < 3600 {
                break;
            }
            self.remove(key);
        }
    }

    pub fn evict(&mut self) -> bool {
        if let Some(&(_, _, key)) = self.by_age.first() {
            self.remove(key);
            true
        } else {
            false
        }
    }

    fn remove(&mut self, key: Key) {
        if let Some(entry) = self.entries.remove(&key) {
            self.charged -= entry.cost;
            self.by_age.remove(&(entry.used, entry.order, key));
            for &hash in entry.points.iter() {
                self.prefixes.remove(&(key.0, hash, entry.order));
            }
        }
    }

    pub fn retire(&mut self, key: Key, keep_named: bool) {
        if !keep_named {
            self.remove(key);
            return;
        }
        if let Some(entry) = self.entries.get_mut(&key) {
            for &hash in entry.points.iter() {
                self.prefixes.remove(&(key.0, hash, entry.order));
            }
            entry.points = Points::default();
        }
    }

    /// Entries displaced by capacity only, excluding expiry and replacement.
    pub fn insert(&mut self, key: Key, points: Points, value: T, bytes: usize, time: u64) -> u64 {
        // Charge both trees, Arc headers and partially filled B-tree nodes.
        let cost = 512 + points.len() * 160 + bytes;
        self.remove(key);
        self.expire(time);
        if cost > self.limit {
            return 0;
        }
        let mut evictions = 0;
        while self.charged + cost > self.limit {
            self.evict();
            evictions += 1;
        }
        self.next += 1;
        let order = self.next;
        self.charged += cost;
        for &hash in points.iter() {
            self.prefixes.insert((key.0, hash, order), key.1);
        }
        self.by_age.insert((time, order, key));
        self.entries.insert(
            key,
            Entry {
                points,
                value,
                used: time,
                order,
                cost,
            },
        );
        evictions
    }

    pub fn named(&mut self, key: Key, time: u64) -> Option<T> {
        self.expire(time);
        let entry = self.entries.get_mut(&key)?;
        if entry.used != time {
            self.by_age.remove(&(entry.used, entry.order, key));
            self.by_age.insert((time, entry.order, key));
            entry.used = time;
        }
        Some(entry.value.clone())
    }

    pub fn best(&mut self, tenant: i64, points: &[u64], time: u64) -> Option<(Name, T)> {
        self.expire(time);
        for &hash in points.iter().rev() {
            if let Some((_, &name)) = self
                .prefixes
                .range((tenant, hash, 0)..=(tenant, hash, u64::MAX))
                .next_back()
            {
                return Some((name, self.named((tenant, name), time)?));
            }
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn scoped_name_retirement_age_and_bounded_churn() {
        let mut index = Index::new(3 * 900);
        let a = [1; 32];
        let b = [2; 32];
        index.insert((1, a), vec![1, 2].into(), 0, 1, 0);
        index.insert((2, a), vec![1, 2].into(), 1, 1, 0);
        index.insert((1, b), vec![1, 3].into(), 2, 1, 0);
        assert_eq!(index.best(1, &[1, 2], 1), Some((a, 0)));
        assert_eq!(index.best(1, &[1], 1), Some((b, 2)));
        assert_eq!(index.best(2, &[1, 3], 1), Some((a, 1)));
        assert_eq!(index.named((2, b), 1), None);
        index.retire((1, b), true);
        assert_eq!(index.best(1, &[1, 3], 2), Some((a, 0)));
        assert_eq!(index.named((1, b), 3599), Some(2));
        assert_eq!(index.named((1, b), 7198), Some(2));
        assert_eq!(index.named((1, b), 10798), None);
        for i in 0..1000 {
            let evicted = index.insert((i, b), vec![1, i as u64].into(), 1, 1, 11000);
            assert_eq!(evicted, u64::from(i >= 3));
            index.named((i, b), 11001);
            assert!(index.charged <= index.limit && index.entries.len() <= 3);
            assert_eq!(index.by_age.len(), index.entries.len());
            assert!(index.prefixes.len() <= 6);
        }
        index.expire(14601);
        assert_eq!(index.charged, 0);
        assert!(index.prefixes.is_empty());
    }
}
