//! Compact exact-name table. Superseded versions retain only their
//! address, file membership mask and last-use time. Prefix ties use the
//! order in the journal and are independent of snapshot iteration order.
use super::*;
use std::collections::{BTreeMap, HashMap};

const NAMES: usize = 1_300_000;
const PREFIXES: usize = 250_000;

#[derive(Clone, Copy)]
pub(super) struct Entry {
    pub addr: Address,
    pub used: u64,
    pub files: u64,
    pub order: u64,
}

#[derive(Default)]
pub(super) struct Catalog {
    pub entries: BTreeMap<Key, Entry>,
    frozen: Option<Frozen>,
    pub points: HashMap<Key, Points>,
    slots: usize,
    prefixes: BTreeMap<(i64, u64, u64), Name>,
}

// The sequence lock excludes removal and expiry for the duration of a
// snapshot. Only publish (including prefix retirement) and touch can
// race the cursor. Keep the first preimage of each unseen key, including
// absence for new names. A publication can change at most two keys.
#[derive(Default)]
struct Frozen {
    through: Option<Key>,
    before: BTreeMap<Key, Option<(Entry, Option<Points>)>>,
}

impl Catalog {
    pub fn can_edit(&self) -> bool {
        self.frozen
            .as_ref()
            .is_none_or(|f| f.before.len() <= 4096 - 2)
    }

    fn preserve(&mut self, key: Key) {
        let Some(frozen) = &mut self.frozen else {
            return;
        };
        if frozen.through.is_some_and(|k| key <= k) || frozen.before.contains_key(&key) {
            return;
        }
        let old = self
            .entries
            .get(&key)
            .map(|&e| (e, self.points.get(&key).cloned()));
        frozen.before.insert(key, old);
    }

    pub fn touch(&mut self, key: Key, time: u64) {
        self.preserve(key);
        self.entries.get_mut(&key).unwrap().used = time;
    }

    pub fn expire(&mut self, time: u64) {
        self.entries.retain(|_, e| is_fresh(e.used, time));
        self.points.retain(|k, _| self.entries.contains_key(k));
        self.slots = self.points.values().map(|p| p.len()).sum();
        self.prefixes
            .retain(|(tenant, _, _), name| self.entries.contains_key(&(*tenant, *name)));
    }

    pub fn lookup(&self, tenant: i64, points: &[u64], time: u64) -> Option<Key> {
        for &hash in points.iter().rev() {
            let lower = (tenant, hash, 0);
            let upper = (tenant, hash, u64::MAX);
            for (_, &name) in self.prefixes.range(lower..=upper).rev() {
                let key = (tenant, name);
                if is_fresh(self.entries[&key].used, time) {
                    return Some(key);
                }
            }
        }
        None
    }

    fn retire(&mut self, key: Key) {
        self.preserve(key);
        if let Some(points) = self.points.remove(&key) {
            self.slots -= points.len();
            let order = self.entries[&key].order;
            for &hash in points.iter() {
                self.prefixes.remove(&(key.0, hash, order));
            }
        }
    }

    pub fn remove(&mut self, key: Key) {
        self.retire(key);
        self.entries.remove(&key);
    }

    pub fn room(&self, v: &Version) -> bool {
        let retired = v
            .base
            .replaced()
            .filter(|n| *n != v.key.1)
            .filter(|&n| {
                v.moved.is_none_or(|m| {
                    self.entries
                        .get(&(v.key.0, n))
                        .is_some_and(|e| e.order < m.order)
                })
            })
            .and_then(|n| self.points.get(&(v.key.0, n)))
            .map_or(0, |p| p.len());
        (self.entries.len() < NAMES || self.entries.contains_key(&v.key))
            && self.slots
                + if v.moved.is_some_and(|m| m.retired) {
                    0
                } else {
                    v.points.len()
                }
                <= PREFIXES + retired + self.points.get(&v.key).map_or(0, |p| p.len())
    }

    pub fn publish(&mut self, addr: Address, v: Version) {
        let order = v.moved.map_or(addr.order(), |m| m.order);
        let mut files = addr.bit();
        for span in v.spans {
            files |= span.addr.bit();
        }
        if let Some(old) = v.base.replaced()
            && self
                .entries
                .get(&(v.key.0, old))
                .is_some_and(|e| e.order < order)
        {
            self.retire((v.key.0, old));
        }
        self.retire(v.key);
        self.insert(
            v.key,
            Entry {
                addr,
                used: v.time,
                files,
                order,
            },
            if v.moved.is_some_and(|m| m.retired) {
                Default::default()
            } else {
                v.points
            },
        );
    }

    fn insert(&mut self, key: Key, e: Entry, p: Points) {
        if !p.is_empty() {
            self.slots += p.len();
            for &hash in p.iter() {
                self.prefixes.insert((key.0, hash, e.order), key.1);
            }
            self.points.insert(key, p);
        }
        self.entries.insert(key, e);
    }

    pub fn freeze(&mut self) {
        self.frozen = Some(Frozen::default());
    }

    pub fn thaw(&mut self) {
        self.frozen = None;
    }

    // The caller flushes the segment outside the log lock. Stop before
    // the next complete row would grow the buffer.
    pub fn save_chunk(&mut self, out: &mut Vec<u8>) -> io::Result<bool> {
        use bytes::BufMut;
        use std::ops::Bound::{Excluded, Unbounded};
        let frozen = self
            .frozen
            .as_mut()
            .ok_or_else(|| invalid("snapshot invalidated"))?;
        let start = frozen.through.map_or(Unbounded, Excluded);
        for (&key, &live) in self.entries.range((start, Unbounded)) {
            let (entry, points) = match frozen.before.get(&key) {
                Some(None) => {
                    frozen.before.remove(&key);
                    frozen.through = Some(key);
                    continue;
                }
                Some(Some((old, p))) => (*old, p.as_deref()),
                None => (live, self.points.get(&key).map(AsRef::as_ref)),
            };
            let points = points.unwrap_or_default();
            if out.len() + 80 + points.len() * 8 > out.capacity() {
                return Ok(false);
            }
            out.put_i64_le(key.0);
            out.extend_from_slice(&key.1);
            out.put_u64_le(entry.used);
            entry.addr.put(out);
            out.put_u64_le(entry.files);
            out.put_u64_le(entry.order);
            out.put_u32_le(points.len() as u32);
            for &hash in points {
                out.put_u64_le(hash);
            }
            frozen.before.remove(&key);
            frozen.through = Some(key);
        }
        Ok(true)
    }

    pub fn load(
        mut read: impl FnMut(&mut [u8]) -> io::Result<()>,
        ends: &log::Ends,
    ) -> io::Result<Self> {
        use bytes::Buf;
        let mut count = [0; 4];
        read(&mut count)?;
        let n = u32::from_le_bytes(count) as usize;
        ensure(n <= NAMES, "invalid catalog entry count")?;
        let mut this = Self::default();
        let mut row = [0; 80];
        let mut hashes = Vec::new();
        for _ in 0..n {
            read(&mut row)?;
            let mut data = &row[..];
            let (key, used) = read_touch(&mut data)?;
            let addr = Address::get(&mut data);
            let files = data.get_u64_le();
            let order = data.get_u64_le();
            let count = data.get_u32_le() as usize;
            ensure(
                count <= point_count(MAX_BODY)
                    && this.slots + count <= PREFIXES
                    && files & addr.bit() != 0
                    && !this.entries.contains_key(&key),
                "invalid catalog key, file mask or checkpoints",
            )?;
            hashes.resize(8 * count, 0);
            read(&mut hashes)?;
            let mut input = hashes.as_slice();
            let points = (0..count).map(|_| input.get_u64_le()).collect();
            if addr.valid(ends) {
                this.insert(
                    key,
                    Entry {
                        addr,
                        used,
                        files,
                        order,
                    },
                    points,
                );
            }
        }
        Ok(this)
    }
}

#[cfg(test)]
mod tests;
