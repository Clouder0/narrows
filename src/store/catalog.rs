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
    pub entries: HashMap<Key, Entry>,
    pub points: HashMap<Key, Points>,
    slots: usize,
    prefixes: BTreeMap<(i64, u64, u64), Name>,
}

impl Catalog {
    pub fn expire(&mut self, time: u64) {
        self.entries
            .retain(|_, e| time.saturating_sub(e.used) < 3600);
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
                if time.saturating_sub(self.entries[&key].used) < 3600 {
                    return Some(key);
                }
            }
        }
        None
    }

    fn retire(&mut self, key: Key) {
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

    pub fn encoded_size(&self) -> usize {
        4 + self.entries.len() * 80 + self.slots * 8
    }

    pub fn save(&self, out: &mut Vec<u8>) {
        use bytes::BufMut;
        out.put_u32_le(self.entries.len() as u32);
        for (&key, &entry) in &self.entries {
            out.put_i64_le(key.0);
            out.extend_from_slice(&key.1);
            out.put_u64_le(entry.used);
            entry.addr.put(out);
            out.put_u64_le(entry.files);
            out.put_u64_le(entry.order);
            let points = self.points.get(&key).map_or(&[][..], |p| p.as_ref());
            out.put_u32_le(points.len() as u32);
            for &hash in points {
                out.put_u64_le(hash);
            }
        }
    }

    pub fn load(mut data: &[u8], ends: &log::Ends) -> io::Result<Self> {
        use bytes::Buf;
        ensure(data.len() >= 4)?;
        let n = data.get_u32_le() as usize;
        ensure(n <= NAMES && data.len() >= n * 80)?;
        let mut this = Self {
            entries: HashMap::with_capacity(n),
            ..Default::default()
        };
        for _ in 0..n {
            ensure(data.len() >= 80)?;
            let (key, used) = read_touch(&mut data)?;
            let addr = Address::get(&mut data);
            let files = data.get_u64_le();
            let order = data.get_u64_le();
            let count = data.get_u32_le() as usize;
            ensure(
                count <= point_count(MAX_BODY)
                    && data.len() >= 8 * count
                    && this.slots + count <= PREFIXES
                    && files & addr.bit() != 0
                    && !this.entries.contains_key(&key),
            )?;
            let points = (0..count).map(|_| data.get_u64_le()).collect();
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
        ensure(data.is_empty())?;
        Ok(this)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn bounded_candidate_slots_released_by_retirement_and_expiry() {
        let mut index = Catalog::default();
        let mut v = Version {
            moved: None,
            key: (1, [0; 32]),
            size: MAX_BODY,
            base: Base::None,
            points: vec![0; point_count(MAX_BODY)].into(),
            time: 1,
            spans: vec![],
        };
        let mut serial = 0;
        while index.room(&v) {
            let next = Version {
                key: (v.key.0 + 1, v.key.1),
                points: v.points.clone(),
                spans: vec![],
                ..v
            };
            serial += 1;
            index.publish(
                Address {
                    file: 0,
                    offset: serial,
                    bytes: 64,
                },
                v,
            );
            v = next;
            assert!(index.slots <= PREFIXES);
        }
        let count = index.entries.len();
        assert_eq!(count, PREFIXES / point_count(MAX_BODY));
        v.key = (1, [1; 32]);
        assert!(!index.room(&v));
        v.base = Base::Named {
            name: [0; 32],
            replace: true,
            selected: false,
        };
        assert!(index.room(&v));
        index.publish(
            Address {
                file: 0,
                offset: serial + 1,
                bytes: 64,
            },
            v,
        );
        assert_eq!(index.points.len(), count);
        assert_eq!(index.entries.len(), count + 1);
        assert_eq!(index.slots, count * point_count(MAX_BODY));
        index.expire(3601);
        assert_eq!(index.slots, 0);
        assert!(index.entries.is_empty() && index.points.is_empty() && index.prefixes.is_empty());
    }
}
