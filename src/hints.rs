//! A lost, outdated or unreadable snapshot is equivalent to an empty cache.
//! The only payloads here are fingerprints, lengths and index metadata.
use crate::{
    Volume,
    dedup::{Name, Part, Parts, Points, point_count, read_parts, write_parts},
    ensure, is_fresh, now,
    wire::take,
};
use bytes::Buf;
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, OpenOptions},
    io::{self, Read, Write},
    os::unix::fs::OpenOptionsExt,
    path::Path,
    sync::Mutex,
};

pub const LIMIT: usize = 128 << 20;
const MAGIC: &[u8] = b"NR1H";

type Key = (i64, Name);

// One age node per live key. Insertion order breaks ties between
// candidates with the same tenant and prefix checkpoint.
struct Entry {
    points: Points,
    parts: Parts,
    used: u64,
    order: u64,
    cost: usize,
}

pub struct Hints {
    pub volume: Volume,
    entries: BTreeMap<Key, Entry>,
    by_age: BTreeSet<(u64, u64, Key)>,
    prefixes: BTreeMap<(i64, u64, u64), Name>,
    next: u64,
    charged: usize,
    limit: usize,
}

impl Default for Hints {
    fn default() -> Self {
        Self::new(LIMIT)
    }
}

impl Hints {
    pub fn new(limit: usize) -> Self {
        Self {
            volume: [0; 16],
            entries: BTreeMap::new(),
            by_age: BTreeSet::new(),
            prefixes: BTreeMap::new(),
            next: 0,
            charged: 0,
            limit,
        }
    }

    pub fn usage(&self) -> (usize, usize, usize) {
        (self.charged, self.limit, self.entries.len())
    }
    pub fn resize(&mut self, limit: usize) {
        self.limit = limit;
        while self.charged > limit {
            let key = self.by_age.first().unwrap().2;
            self.remove(key);
        }
    }
    fn expire(&mut self, time: u64) {
        while let Some(&(used, _, key)) = self.by_age.first() {
            if is_fresh(used, time) {
                break;
            }
            self.remove(key);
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

    /// Entries displaced by capacity only, excluding expiry and replacement.
    fn insert(&mut self, key: Key, points: Points, parts: Parts, time: u64) -> u64 {
        // Charge both trees, Arc headers and partially filled B-tree nodes.
        let cost = 512 + points.len() * 160 + parts.len() * size_of::<Part>();
        self.remove(key);
        self.expire(time);
        if cost > self.limit {
            return 0;
        }
        let mut evictions = 0;
        while self.charged + cost > self.limit {
            let &(_, _, oldest) = self.by_age.first().unwrap();
            self.remove(oldest);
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
                parts,
                used: time,
                order,
                cost,
            },
        );
        evictions
    }

    pub fn best(&mut self, tenant: i64, points: &[u64], time: u64) -> Option<(Name, Parts)> {
        self.expire(time);
        for &hash in points.iter().rev() {
            if let Some((_, &name)) = self
                .prefixes
                .range((tenant, hash, 0)..=(tenant, hash, u64::MAX))
                .next_back()
            {
                let key = (tenant, name);
                let entry = self.entries.get_mut(&key)?;
                if entry.used != time {
                    self.by_age.remove(&(entry.used, entry.order, key));
                    self.by_age.insert((time, entry.order, key));
                    entry.used = time;
                }
                return Some((name, entry.parts.clone()));
            }
        }
        None
    }

    #[cfg(test)]
    pub fn parts_mut(&mut self, tenant: i64, name: Name) -> &mut Parts {
        &mut self.entries.get_mut(&(tenant, name)).unwrap().parts
    }

    #[cfg(test)]
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn bind(&mut self, volume: Volume) {
        if self.volume != volume {
            *self = Self {
                volume,
                ..Self::new(self.limit)
            };
        }
    }
    pub fn stored(
        &mut self,
        tenant: i64,
        name: Name,
        points: Points,
        parts: Parts,
        replaced: Option<Name>,
        clock: impl FnOnce() -> u64,
    ) -> u64 {
        if let Some(old) = replaced {
            self.remove((tenant, old));
        }
        if points.is_empty() {
            return 0;
        }
        self.insert((tenant, name), points, parts, clock())
    }

    pub fn save(cache: &Mutex<Self>, path: &Path) -> io::Result<()> {
        Self::save_at(cache, path, now)
    }

    fn save_at(cache: &Mutex<Self>, path: &Path, now: impl FnOnce() -> u64) -> io::Result<()> {
        // Hold the lock only to pin immutable metadata, never during I/O.
        let (volume, mut rows) = {
            let mut hints = cache.lock().unwrap();
            hints.expire(now());
            let rows = hints
                .entries
                .iter()
                .map(|(&(tenant, name), e)| {
                    (
                        e.order,
                        e.used,
                        tenant,
                        name,
                        e.points.clone(),
                        e.parts.clone(),
                    )
                })
                .collect::<Vec<_>>();
            (hints.volume, rows)
        };
        rows.sort_unstable_by_key(|row| row.0);
        let mut tmp = path.as_os_str().to_owned();
        tmp.push(format!(".{}.tmp", std::process::id()));
        let file = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .mode(0o600)
            .open(&tmp)?;
        let mut writer = io::BufWriter::with_capacity(256 << 10, file);
        let mut checksum = blake3::Hasher::new();
        let mut buf = MAGIC.to_vec();
        buf.extend_from_slice(&volume);
        for (_, used, tenant, name, points, parts) in rows {
            buf.extend_from_slice(&used.to_le_bytes());
            buf.extend_from_slice(&tenant.to_le_bytes());
            buf.extend_from_slice(&name);
            buf.extend_from_slice(&(points.len() as u32).to_le_bytes());
            for p in points.iter() {
                buf.extend_from_slice(&p.to_le_bytes());
            }
            crate::wire::varint((parts.len() * 12) as u64, &mut buf);
            write_parts(&parts, &mut buf);
            checksum.update(&buf);
            writer.write_all(&buf)?;
            buf.clear();
        }
        checksum.update(&buf);
        writer.write_all(&buf)?;
        writer.write_all(checksum.finalize().as_bytes())?;
        writer.flush()?;
        fs::rename(tmp, path)
    }

    #[cfg(test)]
    pub fn load(path: &Path) -> io::Result<Self> {
        Self::read(path, LIMIT)
    }
    pub fn read(path: &Path, limit: usize) -> io::Result<Self> {
        Self::read_at(path, limit, now)
    }

    fn read_at(path: &Path, limit: usize, now: impl FnOnce() -> u64) -> io::Result<Self> {
        let mut bytes = Vec::new();
        fs::File::open(path)?
            .take(limit as u64 + 1)
            .read_to_end(&mut bytes)?;
        ensure(
            bytes.len() <= limit && bytes.len() >= 52,
            "invalid hint snapshot size",
        )?;
        let (mut data, digest) = bytes.split_at(bytes.len() - 32);
        ensure(
            blake3::hash(data).as_bytes() == digest && data.starts_with(MAGIC),
            "invalid hint snapshot checksum or magic",
        )?;
        data.advance(4);
        let mut hints = Self::new(limit);
        data.copy_to_slice(&mut hints.volume);
        let time = now();
        while !data.is_empty() {
            ensure(data.len() >= 52, "truncated hint entry")?;
            let used = data.get_u64_le();
            let tenant = data.get_i64_le();
            let mut name = [0; 32];
            data.copy_to_slice(&mut name);
            let count = data.get_u32_le() as usize;
            ensure(
                count > 0
                    && count <= point_count(crate::dedup::MAX_BODY)
                    && data.len() >= count * 8,
                "invalid hint checkpoint count",
            )?;
            let points: Points = (0..count).map(|_| data.get_u64_le()).collect();
            let parts = read_parts(take(&mut data, "invalid hint parts length")?)?;
            let size = parts.iter().map(|part| part.len as usize).sum();
            ensure(
                count == point_count(size),
                "hint checkpoints disagree with parts",
            )?;
            // Unlike a live entry, a snapshot from the future is untrusted.
            if used <= time && is_fresh(used, time) {
                hints.insert((tenant, name), points, parts, used);
            }
        }
        Ok(hints)
    }
}

#[cfg(test)]
mod tests;
